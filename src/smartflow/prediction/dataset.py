"""`smartflow dataset build` (§7.3): obs.parquet của các eval run → bảng feature + target.

- Agg 10 s tính lại bằng `smartflow.stream.offline` (định nghĩa đã đối chiếu với Flink ở AC 2.1),
  capacity tính lại từ network (ADR-009) thay vì đọc từ obs.parquet (run cũ dùng capacity cả làn).
- Feature bằng `FeatureBuilder` (cùng code với InProcess/prediction-service).
- Target `y_<H>` = queue_avg của cửa sổ kết thúc tại `t + H` cùng intersection; null nếu vượt cuối run.
- Mỗi (scenario, controller, seed) giữ 1 run: mode eval, status ok, phủ đủ duration của config;
  nhiều run trùng → run dài nhất, rồi mới nhất (run_id chứa timestamp).
"""

import json
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import polars as pl
import sumolib
import yaml

from smartflow.control.phase_table import phase_tables_from_net
from smartflow.log import get_logger
from smartflow.paths import config_dir
from smartflow.prediction.aggregate import AggRow
from smartflow.prediction.features import FeatureBuilder, feature_names
from smartflow.prediction.topology import upstream_map
from smartflow.schemas.config import ScenarioConfig
from smartflow.sim.netbuild import build_network
from smartflow.sim.observer import build_layouts
from smartflow.sim.scenario import deep_merge
from smartflow.stream.offline import per_second, windowed

log = get_logger(__name__)

META_COLUMNS = (
    "run_id",
    "scenario_id",
    "controller",
    "seed",
    "intersection_id",
    "sim_time",
    "storage_capacity_veh",
    "queue_now",
)


@dataclass(frozen=True, slots=True)
class RunInfo:
    run_dir: Path
    run_id: str
    scenario_id: str
    controller: str
    seed: int
    duration_s: float
    cfg: ScenarioConfig


def _load_info(run_dir: Path) -> RunInfo | None:
    meta_path = run_dir / "run.json"
    if not meta_path.exists() or not (run_dir / "obs.parquet").exists():
        return None
    meta = json.loads(meta_path.read_text(encoding="utf-8"))
    if meta.get("mode") != "eval" or meta.get("status") != "ok":
        return None
    try:
        cfg = ScenarioConfig.model_validate(_with_phase3_defaults(meta["config"]))
    except ValueError as exc:
        log.warning("dataset.skip_config", run_id=meta.get("run_id"), error=str(exc))
        return None
    if cfg.vms:
        return None  # run có VMS reroute: không trộn vào dataset huấn luyện
    return RunInfo(
        run_dir,
        meta["run_id"],
        meta["scenario_id"],
        meta["controller"],
        int(meta["seed"]),
        float(cfg.duration_s),
        cfg,
    )


def _with_phase3_defaults(config: dict[str, Any]) -> dict[str, Any]:
    """Run cũ thiếu key mới (`prediction`, `vms_policy`, `sumo.ignore_route_errors`): bù từ defaults.yaml.
    Chỉ thêm key thiếu, không đổi giá trị đã ghi trong run.json."""
    defaults = yaml.safe_load((config_dir() / "defaults.yaml").read_text(encoding="utf-8"))
    # `prediction` của run không ảnh hưởng dataset (feature/horizon lấy từ config hiện hành) và có thể
    # theo schema cũ (ADR-011: holdout_scenario → holdout_scenarios) → dùng defaults hiện hành.
    config = {k: v for k, v in config.items() if k != "prediction"}
    return deep_merge(defaults, config)


def select_runs(run_dirs: Iterable[Path]) -> list[RunInfo]:
    best: dict[tuple[str, str, int], RunInfo] = {}
    for d in sorted(run_dirs):
        info = _load_info(d)
        if info is None:
            continue
        key = (info.scenario_id, info.controller, info.seed)
        cur = best.get(key)
        if cur is None or (info.duration_s, info.run_id) > (cur.duration_s, cur.run_id):
            best[key] = info
    return [best[k] for k in sorted(best)]


def agg_rows(obs: pl.DataFrame, capacities: dict[str, int], cfg: ScenarioConfig) -> pl.DataFrame:
    obs = obs.with_columns(
        pl.col("intersection_id")
        .replace_strict(capacities, return_dtype=pl.Int64)
        .alias("storage_capacity_veh")
    )
    w = cfg.prediction.agg_window_s
    agg = windowed(per_second(obs), w, w, cfg.observation.congestion_thresholds)
    start_ms = int(cfg.start_clock.timestamp() * 1000)
    return agg.with_columns(
        ((pl.col("start_ms") + w * 1000 - start_ms) / 1000).alias("sim_time"),
        (pl.col("start_ms") + w * 1000).alias("end_ms"),
    ).sort("start_ms", "intersection_id")


def run_features(info: RunInfo, cfg: ScenarioConfig) -> pl.DataFrame:
    """Feature + target cho 1 run. `cfg` = config hiện hành (feature/horizon), không phải của run."""
    files = build_network(info.cfg.network)
    net = sumolib.net.readNet(str(files.net), withPrograms=True)
    tables = phase_tables_from_net(net)
    layouts = build_layouts(net, tables, cfg.observation.vehicle_length_m)
    capacities = {k: v.storage_capacity_veh for k, v in layouts.items()}
    agg = agg_rows(pl.read_parquet(info.run_dir / "obs.parquet"), capacities, cfg)
    builder = FeatureBuilder(
        upstream_map(net, tables), info.controller, cfg.prediction, cfg.start_clock.tzinfo
    )
    names = builder.names
    cols: dict[str, list[Any]] = {c: [] for c in (*META_COLUMNS, *names)}
    # Không đổi cột datetime tz-aware của polars sang Python (cần `tzdata`, Windows không có sẵn).
    cols_needed = [c for c in agg.columns if c not in ("window_start",)]
    for _, group in agg.select(cols_needed).group_by("start_ms", maintain_order=True):
        rows = [
            AggRow(
                intersection_id=r["intersection_id"],
                window_end=datetime.fromtimestamp(r["end_ms"] / 1000, tz=UTC),
                sim_time=float(r["sim_time"]),
                vehicle_count_avg=r["vehicle_count_avg"],
                queue_avg=r["queue_avg"],
                queue_max=r["queue_max"],
                speed_avg=r["speed_avg"],
                throughput_sum=r["throughput_sum"],
                waiting_time_avg=r["waiting_time_avg"],
                storage_capacity_veh=r["cap"],
                congestion_level=r["congestion_level"],
            )
            for r in group.iter_rows(named=True)
        ]
        for f in builder.push(rows):
            for c, v in zip(
                META_COLUMNS,
                (
                    info.run_id,
                    info.scenario_id,
                    info.controller,
                    info.seed,
                    f.intersection_id,
                    f.sim_time,
                    f.storage_capacity_veh,
                    f.queue_now,
                ),
                strict=True,
            ):
                cols[c].append(v)
            for name, v in zip(names, f.values, strict=True):
                cols[name].append(v)
    feats = pl.DataFrame(cols, schema_overrides={n: pl.Float64 for n in names})
    target = agg.select("intersection_id", "sim_time", "queue_avg", "congestion_level")
    for h in cfg.prediction.horizons_s:
        feats = feats.join(
            target.with_columns((pl.col("sim_time") - h).alias("sim_time")).rename(
                {"queue_avg": f"y_{h}", "congestion_level": f"level_{h}"}
            ),
            on=["intersection_id", "sim_time"],
            how="left",
        )
    return feats


def build_dataset(run_dirs: Iterable[Path], cfg: ScenarioConfig, out_dir: Path) -> Path:
    runs = select_runs(run_dirs)
    if not runs:
        raise ValueError("no eligible runs (mode eval, status ok, no VMS)")
    frames = []
    for info in runs:
        log.info("dataset.run", run_id=info.run_id)
        frames.append(run_features(info, cfg))
    df = pl.concat(frames)
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / "dataset.parquet"
    df.write_parquet(path)
    meta = {
        "created_at": datetime.now().isoformat(timespec="seconds"),
        "rows": df.height,
        "features": feature_names(cfg.prediction),
        "horizons_s": list(cfg.prediction.horizons_s),
        "prediction_config": cfg.prediction.model_dump(mode="json"),
        "congestion_thresholds": cfg.observation.congestion_thresholds.model_dump(),
        "runs": [
            {
                "run_id": r.run_id,
                "scenario_id": r.scenario_id,
                "controller": r.controller,
                "seed": r.seed,
            }
            for r in runs
        ],
    }
    (out_dir / "metadata.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
    return path
