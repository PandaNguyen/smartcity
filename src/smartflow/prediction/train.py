"""`smartflow train` (§7.3): XGBoost regressor dự báo queue_total(t + H).

- Train = `prediction.train_scenarios`, test = `prediction.holdout_scenarios` (ADR-009; ADR-011: 1 model
  chung cho grid + OSM, mỗi network 1 scenario hold-out, AC phải đạt trên từng hold-out).
- CV: GroupKFold theo `seed` trên tập train (báo cáo, không chọn hyper-parameter theo hold-out).
- Baseline: persistence `ŷ(t+H) = y(t)`; trung bình theo time-of-day (mean y_H của tập train theo
  intersection × thời điểm đích — mọi scenario cùng `start_clock` nên sim_time ≡ time of day).
- Metric: MAE, RMSE; F1 lớp HIGH (level dẫn xuất từ ŷ / capacity theo ngưỡng §5). Theo từng
  scenario hold-out × controller.
- AC 3.1: MAE model < MAE persistence trên từng scenario hold-out.
"""

import csv
import json
import math
import subprocess
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl
import xgboost as xgb
from sklearn.model_selection import GroupKFold

from smartflow.log import get_logger
from smartflow.paths import project_root
from smartflow.schemas.config import CongestionThresholds, PredictionConfig

log = get_logger(__name__)

PREDICTORS = ("model", "persistence", "tod_mean")


@dataclass(frozen=True, slots=True)
class TrainResult:
    version: str
    model_dir: Path
    report_dir: Path
    holdout: dict[str, dict[str, dict[str, float]]]  # scenario -> predictor -> metric -> value
    accepted: bool


def levels(pred: np.ndarray, cap: np.ndarray, th: CongestionThresholds) -> np.ndarray:
    ratio = np.divide(pred, cap, out=np.zeros_like(pred, dtype=float), where=cap > 0)
    return np.where(ratio >= th.high, "HIGH", np.where(ratio >= th.medium, "MEDIUM", "LOW"))


def f1_high(true_level: np.ndarray, pred_level: np.ndarray) -> tuple[float, float, float, int]:
    """(precision, recall, F1, số mẫu HIGH thật); NaN khi không xác định (mẫu số 0)."""
    t = true_level == "HIGH"
    p = pred_level == "HIGH"
    tp = int(np.sum(t & p))
    n_pred, n_true = int(p.sum()), int(t.sum())
    precision = tp / n_pred if n_pred else math.nan
    recall = tp / n_true if n_true else math.nan
    f1 = math.nan if n_pred == 0 and n_true == 0 else 2 * tp / (n_pred + n_true)
    return precision, recall, f1, n_true


def metrics(
    y: np.ndarray,
    pred: np.ndarray,
    cap: np.ndarray,
    true_level: np.ndarray,
    th: CongestionThresholds,
) -> dict[str, float]:
    err = pred - y
    precision, recall, f1, n_high = f1_high(true_level, levels(pred, cap, th))
    return {
        "n": float(len(y)),
        "mae": float(np.mean(np.abs(err))),
        "rmse": float(np.sqrt(np.mean(err**2))),
        "high_precision": precision,
        "high_recall": recall,
        "high_f1": f1,
        "n_high": float(n_high),
    }


def _fit(x: np.ndarray, y: np.ndarray, names: list[str], cfg: PredictionConfig) -> xgb.Booster:
    p = cfg.xgboost
    params = {
        "objective": "reg:squarederror",
        "max_depth": p.max_depth,
        "eta": p.learning_rate,
        "subsample": p.subsample,
        "colsample_bytree": p.colsample_bytree,
        "seed": p.seed,
        "nthread": 0,
        "tree_method": "hist",
    }
    return xgb.train(
        params, xgb.DMatrix(x, label=y, feature_names=names), num_boost_round=p.n_estimators
    )


def _predict(booster: xgb.Booster, x: np.ndarray, names: list[str]) -> np.ndarray:
    return np.clip(booster.predict(xgb.DMatrix(x, feature_names=names)), 0.0, None)


def _tod_mean(train: pl.DataFrame, test: pl.DataFrame, target: str) -> np.ndarray:
    table = train.group_by("intersection_id", "sim_time").agg(pl.col(target).mean().alias("_tod"))
    fallback = float(train[target].mean())  # type: ignore[arg-type]
    joined = test.join(table, on=["intersection_id", "sim_time"], how="left")
    return joined["_tod"].fill_null(fallback).to_numpy()


def _evaluate(
    df: pl.DataFrame,
    preds: dict[str, np.ndarray],
    target: str,
    level_col: str,
    th: CongestionThresholds,
    *,
    by_scenario: bool = True,
) -> list[dict[str, Any]]:
    """Metric theo (scenario, controller); `controller = "ALL"` gộp mọi controller của scenario.
    `by_scenario=False`: gộp mọi scenario thành `scenario = "ALL"` (dùng cho CV)."""
    y = df[target].to_numpy()
    cap = df["storage_capacity_veh"].to_numpy().astype(float)
    true_level = df[level_col].to_numpy()
    ctrl = df["controller"].to_numpy()
    scen = df["scenario_id"].to_numpy() if by_scenario else np.full(len(y), "ALL")
    rows: list[dict[str, Any]] = []
    for scenario in sorted(set(scen.tolist())):
        for group in ["ALL", *sorted(set(ctrl.tolist()))]:
            mask = scen == scenario
            if group != "ALL":
                mask = mask & (ctrl == group)
            if not mask.any():
                continue
            for name, pred in preds.items():
                m = metrics(y[mask], pred[mask], cap[mask], true_level[mask], th)
                rows.append({"scenario": scenario, "controller": group, "predictor": name, **m})
    return rows


def _git_commit() -> str | None:
    try:
        out = subprocess.run(
            ["git", "rev-parse", "HEAD"],
            cwd=project_root(),
            capture_output=True,
            text=True,
            check=True,
        )
    except (OSError, subprocess.CalledProcessError):
        return None
    return out.stdout.strip() or None


def train(
    dataset_path: Path,
    cfg: PredictionConfig,
    thresholds: CongestionThresholds,
    horizon_s: int,
    models_root: Path,
    reports_root: Path,
) -> TrainResult:
    if horizon_s not in cfg.horizons_s:
        raise ValueError(f"horizon {horizon_s} not in prediction.horizons_s {cfg.horizons_s}")
    ds_meta = json.loads((dataset_path.parent / "metadata.json").read_text(encoding="utf-8"))
    names: list[str] = list(ds_meta["features"])
    target, level_col = f"y_{horizon_s}", f"level_{horizon_s}"
    df = pl.read_parquet(dataset_path).filter(pl.col(target).is_not_null())
    train_df = df.filter(pl.col("scenario_id").is_in(list(cfg.train_scenarios)))
    test_df = df.filter(pl.col("scenario_id").is_in(list(cfg.holdout_scenarios)))
    if train_df.is_empty() or test_df.is_empty():
        raise ValueError(
            f"empty split: train {train_df.height} rows {cfg.train_scenarios}, "
            f"hold-out {test_df.height} rows ({cfg.holdout_scenarios})"
        )
    x_train = train_df.select(names).to_numpy().astype(np.float32)
    y_train = train_df[target].to_numpy()

    # ---- CV theo seed (chỉ báo cáo)
    seeds = train_df["seed"].to_numpy()
    n_splits = min(cfg.cv_folds, len(set(seeds.tolist())))
    cv_rows: list[dict[str, Any]] = []
    for fold, (tr, va) in enumerate(GroupKFold(n_splits=n_splits).split(x_train, groups=seeds)):
        booster = _fit(x_train[tr], y_train[tr], names, cfg)
        va_df = train_df[va.tolist()]
        preds = {
            "model": _predict(booster, x_train[va], names),
            "persistence": va_df["queue_now"].to_numpy(),
            "tod_mean": _tod_mean(train_df[tr.tolist()], va_df, target),
        }
        for row in _evaluate(va_df, preds, target, level_col, thresholds, by_scenario=False):
            if row["controller"] == "ALL":
                cv_rows.append({"fold": fold, **row})
        log.info("train.cv_fold", fold=fold, mae=cv_rows[-3]["mae"])

    # ---- model cuối + hold-out
    booster = _fit(x_train, y_train, names, cfg)
    x_test = test_df.select(names).to_numpy().astype(np.float32)
    preds = {
        "model": _predict(booster, x_test, names),
        "persistence": test_df["queue_now"].to_numpy(),
        "tod_mean": _tod_mean(train_df, test_df, target),
    }
    holdout_rows = _evaluate(test_df, preds, target, level_col, thresholds)
    per_scenario: dict[str, dict[str, dict[str, Any]]] = {}
    for r in holdout_rows:
        if r["controller"] == "ALL":
            per_scenario.setdefault(r["scenario"], {})[r["predictor"]] = r
    missing = set(cfg.holdout_scenarios) - set(per_scenario)
    if missing:
        raise ValueError(f"no hold-out rows for {sorted(missing)}")
    accepted = all(p["model"]["mae"] < p["persistence"]["mae"] for p in per_scenario.values())

    version = f"h{horizon_s}-{datetime.now().strftime('%Y%m%d%H%M%S')}"
    model_dir = models_root / version
    model_dir.mkdir(parents=True, exist_ok=False)
    booster.save_model(str(model_dir / "model.json"))
    importance = {
        k: float(v) if not isinstance(v, list) else float(sum(v))
        for k, v in booster.get_score(importance_type="gain").items()
    }
    cv_summary = {
        p: {
            k: float(np.mean([r[k] for r in cv_rows if r["predictor"] == p]))
            for k in ("mae", "rmse")
        }
        for p in PREDICTORS
    }
    holdout_meta = {
        s: {
            p: {k: v for k, v in r.items() if k not in ("predictor", "scenario")}
            for p, r in ps.items()
        }
        for s, ps in per_scenario.items()
    }
    metadata = {
        "version": version,
        "target": "queue_total",
        "horizon_s": horizon_s,
        "features": names,
        "agg_window_s": cfg.agg_window_s,
        "train_scenarios": list(cfg.train_scenarios),
        "holdout_scenarios": list(cfg.holdout_scenarios),
        "train_run_ids": sorted(set(train_df["run_id"].to_list())),
        "holdout_run_ids": sorted(set(test_df["run_id"].to_list())),
        "dataset": str(dataset_path),
        "rows": {"train": train_df.height, "holdout": test_df.height},
        "xgboost": cfg.xgboost.model_dump(),
        "xgboost_version": xgb.__version__,
        "congestion_thresholds": thresholds.model_dump(),
        "metrics": {"cv_mean": cv_summary, "holdout": holdout_meta},
        "accepted_mae_lt_persistence": accepted,
        "git_commit": _git_commit(),
        "created_at": datetime.now().isoformat(timespec="seconds"),
    }
    (model_dir / "metadata.json").write_text(json.dumps(metadata, indent=2), encoding="utf-8")

    report_dir = reports_root / version
    report_dir.mkdir(parents=True, exist_ok=True)
    _write_csv(report_dir / "holdout_metrics.csv", holdout_rows)
    _write_csv(report_dir / "cv_metrics.csv", cv_rows)
    _write_markdown(report_dir / "report.md", metadata, holdout_rows, cv_rows, importance, accepted)
    log.info("train.done", version=version, accepted=accepted)
    return TrainResult(
        version,
        model_dir,
        report_dir,
        {
            s: {p: {k: r[k] for k in ("mae", "rmse", "high_f1")} for p, r in ps.items()}
            for s, ps in per_scenario.items()
        },
        accepted,
    )


def _write_csv(path: Path, rows: list[dict[str, Any]]) -> None:
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def _fmt(v: float, digits: int = 3) -> str:
    return "—" if v is None or (isinstance(v, float) and math.isnan(v)) else f"{v:.{digits}f}"


def _write_markdown(
    path: Path,
    meta: dict[str, Any],
    holdout: list[dict[str, Any]],
    cv: list[dict[str, Any]],
    importance: dict[str, float],
    accepted: bool,
) -> None:
    holdouts = ", ".join(f"`{s}`" for s in meta["holdout_scenarios"])
    lines = [
        f"# Congestion prediction — `{meta['version']}`",
        "",
        f"- Target: `queue_total(t + {meta['horizon_s']} s)` "
        f"(queue_avg cửa sổ {meta['agg_window_s']} s, veh)",
        f"- Train: {', '.join(meta['train_scenarios'])} ({meta['rows']['train']} mẫu, "
        f"{len(meta['train_run_ids'])} run); hold-out: {holdouts} "
        f"({meta['rows']['holdout']} mẫu, {len(meta['holdout_run_ids'])} run)",
        f"- Dataset: `{meta['dataset']}`",
        f"- XGBoost {meta['xgboost_version']}: {meta['xgboost']}",
        f"- Ngưỡng level: {meta['congestion_thresholds']} (queue / capacity)",
        "- **AC 3.1 (MAE model < MAE persistence trên từng hold-out): "
        f"{'PASS' if accepted else 'FAIL'}**",
        "",
        "## Hold-out theo scenario × controller",
        "",
        "| Scenario | Controller | Predictor | n | MAE | RMSE | HIGH precision | HIGH recall "
        "| HIGH F1 | n HIGH |",
        "|---|---|---|---|---|---|---|---|---|---|",
    ]
    for r in holdout:
        lines.append(
            f"| {r['scenario']} | {r['controller']} | {r['predictor']} | {int(r['n'])} | "
            f"{_fmt(r['mae'])} | {_fmt(r['rmse'])} | {_fmt(r['high_precision'])} | "
            f"{_fmt(r['high_recall'])} | {_fmt(r['high_f1'])} | {int(r['n_high'])} |"
        )
    lines += [
        "",
        "## CV GroupKFold theo seed (tập train)",
        "",
        "| Fold | Predictor | MAE | RMSE |",
        "|---|---|---|---|",
    ]
    for r in cv:
        lines.append(f"| {r['fold']} | {r['predictor']} | {_fmt(r['mae'])} | {_fmt(r['rmse'])} |")
    lines += ["", "## Feature importance (gain, top 15)", "", "| Feature | Gain |", "|---|---|"]
    for name, gain in sorted(importance.items(), key=lambda kv: -kv[1])[:15]:
        lines.append(f"| `{name}` | {gain:.1f} |")
    lines.append("")
    path.write_text("\n".join(lines), encoding="utf-8")
