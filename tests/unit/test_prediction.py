import json
import math
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl
import pytest

from smartflow.control.phase_table import phase_tables_from_net
from smartflow.prediction.aggregate import AggRow, WindowAggregator
from smartflow.prediction.dataset import select_runs
from smartflow.prediction.features import FeatureBuilder, feature_names, time_of_day
from smartflow.prediction.model import Predictor, resolve_model_dir
from smartflow.prediction.provider import InProcessProvider
from smartflow.prediction.service import PredictionService
from smartflow.prediction.topology import upstream_map
from smartflow.prediction.train import f1_high, levels, train
from smartflow.schemas.config import (
    CongestionThresholds,
    PredictionConfig,
    XGBoostConfig,
)
from smartflow.schemas.events import EventEnvelope
from smartflow.schemas.observation import ApproachObs, IntersectionObs, NetworkObs
from smartflow.sim.scenario import load_scenario
from smartflow.stream.offline import per_second, windowed

TH = CongestionThresholds(medium=0.3, high=0.7)
TZ = timezone(timedelta(hours=7))
START = datetime(2026, 1, 5, 6, 30, tzinfo=TZ)
CFG = PredictionConfig(
    agg_window_s=10,
    horizons_s=(30, 60),
    default_horizon_s=30,
    lags_s=(0, 10, 30),
    rolling_s=(20,),
    train_scenarios=("a",),
    holdout_scenarios=("b",),
    cv_folds=2,
    model="latest",
    xgboost=XGBoostConfig(
        n_estimators=20, max_depth=3, learning_rate=0.3, subsample=1, colsample_bytree=1, seed=0
    ),
)


def _approach(edge: str, q: int, wt: float = 0.0) -> ApproachObs:
    return ApproachObs(edge, q + 1, q, q, 5.0 + q, 1.0, wt, 1)


def _obs(t: float, queues: dict[str, tuple[int, int]]) -> NetworkObs:
    inters = {
        iid: IntersectionObs(
            iid, iid, t, (_approach("a", qa, qa * 2.0), _approach("b", qb)), {}, None, 0.0
        )
        for iid, (qa, qb) in queues.items()
    }
    return NetworkObs(t, inters)


def _agg(iid: str, t: float, q: float, cap: int = 10, thr: int = 1) -> AggRow:
    return AggRow(iid, START + timedelta(seconds=t), t, q + 1, q, int(q), 5.0, thr, 0.5, cap, "LOW")


# ---------------------------------------------------------------- aggregate


def test_online_aggregator_matches_offline_polars() -> None:
    caps = {"X": 10, "Y": 20}
    agg = WindowAggregator(START, caps, TH, 10)
    online: list[AggRow] = []
    rows: list[dict[str, Any]] = []
    for s in range(35):
        q = {"X": (s % 7, 1), "Y": (s % 3, s % 5)}
        obs = _obs(float(s), q)
        online += agg.push(obs)
        for iid, inter in obs.intersections.items():
            for a in inter.approaches:
                rows.append(
                    {
                        "intersection_id": iid,
                        "event_time": START + timedelta(seconds=s),
                        "vehicle_count": a.vehicle_count,
                        "queue_veh": a.queue_veh,
                        "mean_speed": a.mean_speed,
                        "throughput": a.throughput,
                        "waiting_time_s": a.waiting_time_s,
                        "storage_capacity_veh": caps[iid],
                    }
                )
    online += agg.flush()
    off = windowed(per_second(pl.DataFrame(rows)), 10, 10, TH).sort("start_ms", "intersection_id")
    assert len(online) == off.height == 8  # 4 cửa sổ (cuối cùng 5 giây) × 2 intersection
    for row, ref in zip(online, off.iter_rows(named=True), strict=True):
        assert row.intersection_id == ref["intersection_id"]
        assert int(row.window_end.timestamp() * 1000) == ref["start_ms"] + 10_000
        assert row.queue_avg == pytest.approx(ref["queue_avg"])
        assert row.queue_max == ref["queue_max"]
        assert row.vehicle_count_avg == pytest.approx(ref["vehicle_count_avg"])
        assert row.speed_avg == pytest.approx(ref["speed_avg"])
        assert row.throughput_sum == ref["throughput_sum"]
        assert row.waiting_time_avg == pytest.approx(ref["waiting_time_avg"])
        assert row.congestion_level == ref["congestion_level"]
    assert online[0].sim_time == 10.0


# ---------------------------------------------------------------- features


def test_feature_lags_rolling_upstream() -> None:
    fb = FeatureBuilder({"X": ("Y",), "Y": ()}, "maxpressure", CFG, TZ)
    assert fb.depth == 4  # lag 30 s = 3 cửa sổ trước
    out = []
    for k in range(1, 6):
        out = fb.push([_agg("X", 10.0 * k, float(k)), _agg("Y", 10.0 * k, 10.0 * k)])
        if k < 4:
            assert out == []
    names = feature_names(CFG)
    x = dict(zip(names, out[0].values, strict=True))
    assert out[0].intersection_id == "X" and out[0].sim_time == 50.0
    assert (x["queue_lag0"], x["queue_lag10"], x["queue_lag30"]) == (5.0, 4.0, 2.0)
    assert x["queue_mean20"] == pytest.approx(4.5)
    assert x["queue_std20"] == pytest.approx(0.5)
    assert x["thr_sum20"] == 2.0
    assert (x["up_queue_sum"], x["up_queue_max"]) == (50.0, 50.0)
    assert x["ctrl_maxpressure"] == 1.0 and x["ctrl_fixed"] == 0.0
    y = dict(zip(names, out[1].values, strict=True))
    assert (y["up_queue_sum"], y["up_queue_max"]) == (0.0, 0.0)  # không có upstream


def test_feature_upstream_missing_is_nan_and_gap_resets_history() -> None:
    fb = FeatureBuilder({"X": ("Y",)}, "fixed", CFG, TZ)
    for k in range(1, 5):
        out = fb.push([_agg("X", 10.0 * k, 1.0)])
    x = dict(zip(feature_names(CFG), out[0].values, strict=True))
    assert math.isnan(x["up_queue_sum"])
    assert fb.push([_agg("X", 70.0, 1.0)]) == []  # nhảy cửa sổ → khởi động lại lịch sử
    with pytest.raises(ValueError):
        fb.push([_agg("X", 70.0, 1.0)])


def test_time_of_day() -> None:
    s, c = time_of_day(datetime(2026, 1, 5, 6, 0, tzinfo=TZ))
    assert s == pytest.approx(1.0) and c == pytest.approx(0.0, abs=1e-12)


def test_upstream_map_grid(grid_net: Any) -> None:
    up = upstream_map(grid_net, phase_tables_from_net(grid_net))
    assert up["B1"] == ("A1", "B0", "B2", "C1")
    assert up["A0"] == ("A1", "B0")


# ---------------------------------------------------------------- metrics / train


def test_levels_and_f1() -> None:
    lv = levels(np.array([1.0, 4.0, 8.0]), np.array([10.0, 10.0, 10.0]), TH)
    assert lv.tolist() == ["LOW", "MEDIUM", "HIGH"]
    p, r, f1, n = f1_high(np.array(["HIGH", "HIGH", "LOW"]), np.array(["HIGH", "LOW", "HIGH"]))
    assert (p, r, f1, n) == (0.5, 0.5, 0.5, 2)
    assert math.isnan(f1_high(np.array(["LOW"]), np.array(["LOW"]))[2])


def _synthetic_dataset(path: Path) -> Path:
    """queue(t + 30) = queue(t) + 3 khi ctrl_fixed, còn lại = queue(t) − 1 → model học được, persistence sai."""
    names = feature_names(CFG)
    rng = np.random.default_rng(0)
    rows: list[dict[str, Any]] = []
    for scenario in ("a", "b"):
        for seed in (1, 2, 3):
            for ctrl in ("fixed", "maxpressure"):
                for i in range(60):
                    q = float(rng.uniform(2, 8))
                    feats = dict.fromkeys(names, 0.0)
                    feats["queue_lag0"] = q
                    feats[f"ctrl_{ctrl}"] = 1.0
                    y = q + (3.0 if ctrl == "fixed" else -1.0)
                    rows.append(
                        {
                            "run_id": f"{scenario}_{ctrl}_{seed}",
                            "scenario_id": scenario,
                            "controller": ctrl,
                            "seed": seed,
                            "intersection_id": "X",
                            "sim_time": 40.0 + 10 * i,
                            "storage_capacity_veh": 10,
                            "queue_now": q,
                            **feats,
                            "y_30": y,
                            "level_30": "HIGH" if y >= 7 else ("MEDIUM" if y >= 3 else "LOW"),
                        }
                    )
    path.mkdir(parents=True)
    pl.DataFrame(rows).write_parquet(path / "dataset.parquet")
    (path / "metadata.json").write_text(json.dumps({"features": names}), encoding="utf-8")
    return path / "dataset.parquet"


@pytest.fixture(scope="module")
def trained(tmp_path_factory: pytest.TempPathFactory) -> Any:
    root = tmp_path_factory.mktemp("train")
    ds = _synthetic_dataset(root / "ds")
    return train(ds, CFG, TH, 30, root / "models", root / "reports")


def test_train_beats_persistence_and_writes_artifacts(trained: Any) -> None:
    assert trained.accepted
    assert trained.holdout["b"]["model"]["mae"] < trained.holdout["b"]["persistence"]["mae"]
    meta = json.loads((trained.model_dir / "metadata.json").read_text(encoding="utf-8"))
    assert meta["features"] == feature_names(CFG) and meta["horizon_s"] == 30
    assert meta["holdout_scenarios"] == ["b"] and len(meta["train_run_ids"]) == 6
    report = (trained.report_dir / "report.md").read_text(encoding="utf-8")
    assert "AC 3.1" in report and "| b | maxpressure | model |" in report
    assert resolve_model_dir("latest", trained.model_dir.parent) == trained.model_dir


def test_train_rejects_unknown_horizon(tmp_path: Path) -> None:
    ds = _synthetic_dataset(tmp_path / "ds")
    with pytest.raises(ValueError):
        train(ds, CFG, TH, 45, tmp_path / "m", tmp_path / "r")


def _history(builder_rows: int) -> list[list[AggRow]]:
    return [
        [_agg("X", 10.0 * k, 5.0), _agg("Y", 10.0 * k, 1.0)] for k in range(1, builder_rows + 1)
    ]


def test_inprocess_provider_latest_respects_time(trained: Any) -> None:
    predictor = Predictor(trained.model_dir, TH)
    provider = InProcessProvider(predictor, FeatureBuilder({"X": ("Y",)}, "fixed", CFG, TZ))
    for rows in _history(3):
        provider.on_window(rows)
    assert provider.latest("X", 1e9) is None  # chưa đủ lịch sử
    provider.on_window(_history(4)[-1])
    p = provider.latest("X", 40.0)
    assert p is not None and p.sim_time == 40.0 and p.horizon_s == 30
    assert p.queue_pred > 5.0  # ctrl_fixed → +3
    assert provider.latest("X", 39.0) is None


def test_predictor_rejects_feature_mismatch(trained: Any) -> None:
    predictor = Predictor(trained.model_dir, TH)
    other = CFG.model_copy(update={"lags_s": (0, 10)})
    with pytest.raises(ValueError):
        InProcessProvider(predictor, FeatureBuilder({}, "fixed", other, TZ))


def _agg_env(iid: str, end_s: float, q: float) -> EventEnvelope:
    window_start = START + timedelta(seconds=end_s - 10)
    return EventEnvelope.model_validate(
        {
            "event_id": "00000000-0000-0000-0000-000000000001",
            "event_type": "traffic_agg",
            "run_id": "r1",
            "scenario_id": "rush_hour",
            "controller": "fixed",
            "seed": 1,
            "sim_time": end_s - 1,
            "event_time": START + timedelta(seconds=end_s),
            "produced_at": datetime.now(UTC),
            "payload": {
                "intersection_id": iid,
                "window_s": 10,
                "window_start": window_start,
                "vehicle_count_avg": q,
                "queue_avg": q,
                "queue_max": int(q),
                "speed_avg": 5.0,
                "throughput_sum": 1,
                "waiting_time_avg": 0.0,
                "storage_capacity_veh": 10,
                "congestion_level": "LOW",
            },
        }
    )


def test_prediction_service_waits_for_complete_windows(trained: Any) -> None:
    cfg = load_scenario("rush_hour").model_copy(update={"prediction": CFG})
    published: list[EventEnvelope] = []
    stored: list[dict[str, Any]] = []
    svc = PredictionService(
        Predictor(trained.model_dir, TH),
        lambda _: cfg,
        publish=published.append,
        store=stored.extend,
    )
    iids = [f"{c}{r}" for c in "ABC" for r in "012"]  # 9 TLS của grid3x3
    for k in range(1, 5):
        for iid in iids[:-1]:
            svc.handle(_agg_env(iid, 10.0 * k, 3.0))
    # Chưa cửa sổ nào đủ intersection → chưa xử lý.
    assert svc.predictions == 0
    for k in range(5, 9):
        for iid in iids:
            svc.handle(_agg_env(iid, 10.0 * k, 3.0))
    assert svc.predictions > 0 and len(published) == len(stored) == svc.predictions
    env = published[-1]
    assert env.event_type == "prediction" and env.run_id == "r1"
    assert env.payload_model().model_dump()["horizon_s"] == 30
    assert stored[-1]["target_time"] - stored[-1]["event_time"] == timedelta(seconds=30)
    # Cửa sổ đến muộn (đã xử lý qua) bị bỏ.
    svc.handle(_agg_env(iids[0], 10.0, 3.0))
    assert svc.runs["r1"].late == 1


# ---------------------------------------------------------------- dataset selection


def _fake_run(root: Path, run_id: str, mode: str = "eval", duration: float = 7200) -> Path:
    d = root / run_id
    d.mkdir()
    cfg = load_scenario("rush_hour", {"duration_s": duration}).model_dump(mode="json")
    sc, ctrl, s, _ = run_id.split("__")
    meta = {
        "run_id": run_id,
        "scenario_id": sc,
        "controller": ctrl,
        "seed": int(s[1:]),
        "mode": mode,
        "status": "ok",
        "config": cfg,
    }
    (d / "run.json").write_text(json.dumps(meta), encoding="utf-8")
    (d / "obs.parquet").write_bytes(b"")
    return d


def test_select_runs_dedupes_longest_then_latest(tmp_path: Path) -> None:
    dirs = [
        _fake_run(tmp_path, "rush_hour__fixed__s1__20260101000000"),
        _fake_run(tmp_path, "rush_hour__fixed__s1__20260102000000"),
        _fake_run(tmp_path, "rush_hour__fixed__s1__20260103000000", duration=1800),
        _fake_run(tmp_path, "rush_hour__fixed__s2__20260101000000", mode="live"),
    ]
    picked = select_runs(dirs)
    assert [r.run_id for r in picked] == ["rush_hour__fixed__s1__20260102000000"]
