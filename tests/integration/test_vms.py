"""VMS trên SUMO thật (≤ 300 s sim). Ngưỡng congestion hạ thấp để có HIGH trong thời gian ngắn."""

import json
from pathlib import Path

import polars as pl
import pytest

from smartflow.sim.runner import run
from smartflow.sim.scenario import load_scenario

pytestmark = pytest.mark.integration

SHORT = {
    "duration_s": 300,
    "warmup_s": 60,
    "incidents": [{"lane": "B1C1_0", "start_s": 30, "end_s": 250, "action": "close"}],
    "observation": {"congestion_thresholds": {"medium": 0.01, "high": 0.02}},
    "vms_policy": {"trigger": "current", "compliance_p": 1.0},
}


def test_vms_reroutes_and_is_deterministic(tmp_path: Path) -> None:
    cfg = load_scenario("vms_test", SHORT)
    a = run(cfg, "maxpressure", 1, out_root=tmp_path / "a", run_id="r")
    b = run(cfg, "maxpressure", 1, out_root=tmp_path / "b", run_id="r")
    assert a.tripinfo_sha256 == b.tripinfo_sha256
    vms = json.loads((a.run_dir / "run.json").read_text(encoding="utf-8"))["vms"]
    assert vms["activations"] >= 1 and vms["vms_rerouted"] > 0
    assert a.metrics["vms_rerouted"] == vms["vms_rerouted"]
    events = pl.read_parquet(a.run_dir / "vms_events.parquet")
    assert set(events["kind"]) <= {"activate", "deactivate"}
    assert events.filter(pl.col("kind") == "deactivate")["rerouted"].sum() == vms["vms_rerouted"]


def test_vms_p0_never_reroutes(tmp_path: Path) -> None:
    cfg = load_scenario(
        "vms_test", {**SHORT, "vms_policy": {"trigger": "current", "compliance_p": 0.0}}
    )
    r = run(cfg, "maxpressure", 1, out_root=tmp_path)
    assert r.metrics["vms_rerouted"] == 0 and r.metrics["vms_declined"] > 0
