"""Chạy SUMO thật, ≤ 300 s sim (`make test-int`)."""

import itertools
import json
from pathlib import Path

import polars as pl
import pytest

from smartflow.control.controllers import ALL_CONTROLLERS
from smartflow.sim.runner import run
from smartflow.sim.scenario import load_scenario

pytestmark = pytest.mark.integration

SHORT = {"duration_s": 300, "warmup_s": 60}


@pytest.mark.parametrize("controller", ALL_CONTROLLERS)
def test_short_run_produces_outputs(controller: str, tmp_path: Path) -> None:
    cfg = load_scenario("rush_hour", SHORT)
    result = run(cfg, controller, 1, out_root=tmp_path)
    for name in (
        "tripinfo.xml",
        "statistics.xml",
        "summary.xml",
        "obs.parquet",
        "run.json",
        "metrics.json",
    ):
        assert (result.run_dir / name).exists(), name
    meta = json.loads((result.run_dir / "run.json").read_text(encoding="utf-8"))
    assert meta["status"] == "ok" and meta["controller"] == controller
    assert meta["tripinfo_sha256"] == result.tripinfo_sha256
    assert result.metrics["inserted"] > 0
    obs = pl.read_parquet(result.run_dir / "obs.parquet")
    # 300 step × 9 nút × 4 approach.
    assert obs.height == 300 * 9 * 4
    # So sánh qua epoch: đổi datetime tz-aware sang Python cần `tzdata` (Windows không có sẵn).
    first_ms = obs.select(pl.col("event_time").min().dt.epoch("ms")).item()
    assert first_ms == int(cfg.start_clock.timestamp() * 1000)


def test_same_seed_same_tripinfo_digest(tmp_path: Path) -> None:
    """AC 1a.2 (bản ngắn)."""
    cfg = load_scenario("rush_hour", SHORT)
    a = run(cfg, "maxpressure", 7, out_root=tmp_path / "a", run_id="r")
    b = run(cfg, "maxpressure", 7, out_root=tmp_path / "b", run_id="r")
    c = run(cfg, "maxpressure", 8, out_root=tmp_path / "c", run_id="r")
    assert a.tripinfo_sha256 == b.tripinfo_sha256
    assert a.tripinfo_sha256 != c.tripinfo_sha256


def test_maxpressure_states_respect_phase_manager(tmp_path: Path) -> None:
    cfg = load_scenario("rush_hour", SHORT)
    result = run(cfg, "maxpressure", 1, out_root=tmp_path)
    events = pl.read_parquet(result.run_dir / "signal_events.parquet")
    switches = events.filter(pl.col("kind") == "switch").sort("tls_id", "sim_time")
    timing = cfg.control.timing
    for _, group in switches.group_by("tls_id"):
        times = group["sim_time"].to_list()
        # Giữa 2 lần switch: Y + R + green (≥ min_green).
        gaps = [b - a for a, b in itertools.pairwise(times)]
        assert all(
            g >= timing.yellow_s + timing.all_red_s + timing.min_green_s - 1e-6 for g in gaps
        )


def test_incident_closes_and_reopens_lane(tmp_path: Path) -> None:
    cfg = load_scenario(
        "incident",
        {
            "duration_s": 300,
            "warmup_s": 60,
            "incidents": [{"lane": "B1C1_0", "start_s": 100, "end_s": 200, "action": "close"}],
        },
    )
    result = run(cfg, "fixed", 1, out_root=tmp_path)
    meta = json.loads((result.run_dir / "run.json").read_text(encoding="utf-8"))
    assert [(e["sim_time"], e["action"]) for e in meta["incidents"]] == [
        (100.0, "close"),
        (200.0, "reopen"),
    ]
