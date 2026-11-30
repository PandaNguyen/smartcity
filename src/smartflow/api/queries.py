"""Truy vấn TimescaleDB cho API (psycopg v3, chạy trong threadpool của FastAPI)."""

from collections import defaultdict
from typing import Any

from smartflow.storage.repository import fetch

RUN_COLUMNS = (
    "run_id",
    "scenario_id",
    "controller",
    "seed",
    "mode",
    "started_at",
    "finished_at",
    "status",
)


def list_runs(db_url: str, limit: int = 500) -> list[dict[str, Any]]:
    rows = fetch(
        db_url,
        f"SELECT {', '.join(RUN_COLUMNS)} FROM runs "
        "ORDER BY started_at DESC NULLS LAST, run_id DESC LIMIT %s",
        (limit,),
    )
    out = [dict(zip(RUN_COLUMNS, r, strict=True)) for r in rows]
    metric_rows = fetch(
        db_url,
        "SELECT run_id, metric, value FROM run_metrics WHERE run_id = ANY(%s) AND metric = ANY(%s)",
        ([r["run_id"] for r in out], ["valid", "mean_waiting_time_s"]),
    )
    metrics: dict[str, dict[str, float]] = defaultdict(dict)
    for run_id, metric, value in metric_rows:
        metrics[run_id][metric] = value
    for r in out:
        r["has_metrics"] = r["run_id"] in metrics
        r["valid"] = bool(metrics[r["run_id"]].get("valid", 0)) if r["has_metrics"] else None
    return out


def get_run(db_url: str, run_id: str) -> dict[str, Any] | None:
    rows = fetch(
        db_url,
        f"SELECT {', '.join(RUN_COLUMNS)}, config FROM runs WHERE run_id = %s",
        (run_id,),
    )
    if not rows:
        return None
    run = dict(zip((*RUN_COLUMNS, "config"), rows[0], strict=True))
    run["metrics"] = run_metrics(db_url, [run_id]).get(run_id, {})
    return run


def run_metrics(db_url: str, run_ids: list[str]) -> dict[str, dict[str, float]]:
    rows = fetch(
        db_url,
        "SELECT run_id, metric, value FROM run_metrics WHERE run_id = ANY(%s)",
        (run_ids,),
    )
    out: dict[str, dict[str, float]] = defaultdict(dict)
    for run_id, metric, value in rows:
        out[run_id][metric] = value
    return dict(out)


def traffic_series(db_url: str, run_id: str, window_s: int) -> list[dict[str, Any]]:
    cols = (
        "intersection_id",
        "window_start",
        "vehicle_count_avg",
        "queue_avg",
        "queue_max",
        "speed_avg",
        "throughput_sum",
        "waiting_time_avg",
        "congestion_level",
    )
    rows = fetch(
        db_url,
        f"SELECT {', '.join(cols)} FROM traffic_agg WHERE run_id = %s AND window_s = %s "
        "ORDER BY window_start, intersection_id",
        (run_id, window_s),
    )
    return [dict(zip(cols, r, strict=True)) for r in rows]


def latest_predictions(db_url: str, run_id: str) -> list[dict[str, Any]]:
    cols = (
        "intersection_id",
        "event_time",
        "sim_time",
        "horizon_s",
        "target_time",
        "queue_pred",
        "congestion_level",
        "model_version",
    )
    rows = fetch(
        db_url,
        f"SELECT DISTINCT ON (intersection_id, horizon_s) {', '.join(cols)} FROM predictions "
        "WHERE run_id = %s ORDER BY intersection_id, horizon_s, event_time DESC",
        (run_id,),
    )
    return [dict(zip(cols, r, strict=True)) for r in rows]


def vms_events(db_url: str, run_id: str) -> list[dict[str, Any]]:
    cols = (
        "event_time",
        "sim_time",
        "vms_id",
        "kind",
        "edge_id",
        "trigger_source",
        "intersections",
        "rerouted",
        "declined",
        "guard_rejected",
    )
    rows = fetch(
        db_url,
        f"SELECT {', '.join(cols)} FROM vms_events WHERE run_id = %s ORDER BY event_time",
        (run_id,),
    )
    return [dict(zip(cols, r, strict=True)) for r in rows]
