import math
from pathlib import Path

import pytest

from smartflow.eval.metrics import parse_statistics, parse_tripinfo, tripinfo_digest
from smartflow.eval.report import RunRecord, improvement_pct, summarize
from smartflow.eval.stats import bootstrap_ci, wilcoxon_signed_rank
from smartflow.schemas.config import EvaluationConfig

TRIPINFO_BODY = """<tripinfos>
    <tripinfo id="a" depart="10.00" departDelay="1.00" arrival="50.00" duration="40.00" waitingTime="5.00" timeLoss="8.00"/>
    <tripinfo id="b" depart="120.00" departDelay="2.00" arrival="200.00" duration="80.00" waitingTime="20.00" timeLoss="30.00"/>
    <tripinfo id="c" depart="130.00" departDelay="4.00" arrival="-1.00" duration="70.00" waitingTime="9.00" timeLoss="9.00"/>
</tripinfos>
"""


def _tripinfo(tmp_path: Path, stamp: str) -> Path:
    path = tmp_path / f"tripinfo_{len(list(tmp_path.iterdir()))}.xml"
    path.write_text(
        f'<?xml version="1.0" encoding="UTF-8"?>\n\n<!-- generated on {stamp} by Eclipse SUMO\n-->\n\n'
        + TRIPINFO_BODY,
        encoding="utf-8",
    )
    return path


def test_digest_ignores_generated_header(tmp_path: Path) -> None:
    a = _tripinfo(tmp_path, "2026-01-01T00:00:00")
    b = _tripinfo(tmp_path, "2026-12-31T23:59:59")
    assert a.read_bytes() != b.read_bytes()
    assert tripinfo_digest(a) == tripinfo_digest(b)


def test_parse_tripinfo_filters_warmup(tmp_path: Path) -> None:
    m = parse_tripinfo(_tripinfo(tmp_path, "x"), warmup_s=100, duration_s=300)
    assert m["trips"] == 1
    assert m["mean_waiting_time_s"] == 20.0
    assert m["mean_travel_time_s"] == 80.0
    assert m["mean_depart_delay_s"] == 3.0  # b và c (c chưa tới đích)
    assert m["unfinished"] == 1
    assert m["throughput"] == 1  # chỉ b arrive trong [100, 300]


def test_parse_statistics(tmp_path: Path) -> None:
    path = tmp_path / "statistics.xml"
    path.write_text(
        '<statistics><vehicles loaded="10" inserted="9" running="1" waiting="1"/>'
        '<teleports total="2" jam="2" yield="0" wrongLane="0"/></statistics>',
        encoding="utf-8",
    )
    assert parse_statistics(path) == {
        "loaded": 10,
        "inserted": 9,
        "waiting_to_insert": 1,
        "teleports": 2,
    }


def test_wilcoxon_exact_small_samples() -> None:
    w, p = wilcoxon_signed_rank([1.0, 2.0, 3.0, 4.0, 5.0])
    assert w == 15 and p == pytest.approx(2 / 32)
    # W+ = 9; P(W ∈ {7, 8}) = 6/32 → p = 26/32.
    _, p_mixed = wilcoxon_signed_rank([1.0, -2.0, 3.0, -4.0, 5.0])
    assert p_mixed == pytest.approx(26 / 32)
    assert wilcoxon_signed_rank([0.0, 0.0]) == (0.0, 1.0)


def test_wilcoxon_with_ties() -> None:
    # |d| = 1,1,2 → rank 1.5,1.5,3; W+ = 4.5, tâm 3, |4.5 − 3| = 1.5.
    # 8 tổ hợp dấu cho W+ ∈ {0,1.5,1.5,3,3,4.5,4.5,6}; |W − 3| ≥ 1.5 ở 6/8.
    w, p = wilcoxon_signed_rank([1.0, -1.0, 2.0])
    assert w == 4.5 and p == pytest.approx(6 / 8)


def test_bootstrap_ci_contains_mean_and_is_deterministic() -> None:
    vals = [1.0, 2.0, 3.0, 4.0, 5.0]
    lo, hi = bootstrap_ci(vals, resamples=2000, level=0.95, seed=0)
    assert lo <= 3.0 <= hi
    assert (lo, hi) == bootstrap_ci(vals, resamples=2000, level=0.95, seed=0)


def test_improvement_sign() -> None:
    assert improvement_pct(100, 80, "lower") == pytest.approx(20)
    assert improvement_pct(100, 120, "higher") == pytest.approx(20)
    assert math.isnan(improvement_pct(0, 1, "lower"))


def test_summarize_pairs_by_seed_and_drops_invalid() -> None:
    cfg = EvaluationConfig(
        max_teleport_ratio=0.01,
        baseline_controller="webster",
        bootstrap_resamples=200,
        ci_level=0.95,
        bootstrap_seed=0,
    )

    def rec(ctrl: str, seed: int, wait: float, valid: bool = True) -> RunRecord:
        metrics = {
            "mean_waiting_time_s": wait,
            "mean_time_loss_s": wait,
            "mean_travel_time_s": wait,
            "throughput": 100,
            "mean_depart_delay_s": 0.0,
            "teleports": 0,
            "mean_queue_veh": 1.0,
            "valid": valid,
        }
        return RunRecord(f"{ctrl}{seed}", "s", ctrl, seed, metrics, "h")

    records = [
        rec("webster", 1, 50),
        rec("webster", 2, 60),
        rec("webster", 3, 70),
        rec("maxpressure", 1, 40),
        rec("maxpressure", 2, 45),
        rec("maxpressure", 3, 10, valid=False),
    ]
    rows = summarize(records, ["webster", "maxpressure"], cfg)
    mp = next(
        r for r in rows if r["controller"] == "maxpressure" and r["metric"] == "mean_waiting_time_s"
    )
    assert mp["n_valid"] == 2 and mp["n_pairs"] == 2
    assert mp["diff_mean"] == pytest.approx(-12.5)
    assert mp["improvement_pct"] == pytest.approx((55 - 42.5) / 55 * 100)


def test_parse_ps_and_variant_label() -> None:
    from smartflow.eval.batch import parse_ps, variant_label

    assert parse_ps("0.4,0,0.2,0.2") == [0.0, 0.2, 0.4]
    assert variant_label("maxpressure", 0.2) == "maxpressure@p=0.2"
    assert variant_label("maxpressure", None) == "maxpressure"
    with pytest.raises(ValueError):
        parse_ps("0,1.5")
