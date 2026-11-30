"""AC 2.1: so `traffic_agg` (Flink → TimescaleDB) với aggregation offline từ `obs.parquet`."""

from pathlib import Path
from typing import Any

import polars as pl

from smartflow.schemas.config import CongestionThresholds
from smartflow.storage.repository import fetch
from smartflow.stream.offline import compare, offline_agg


def stream_agg(db_url: str, run_id: str, window_s: int) -> pl.DataFrame:
    rows = fetch(
        db_url,
        """
        SELECT intersection_id, window_start, vehicle_count_avg, queue_avg, queue_max, speed_avg,
               throughput_sum, waiting_time_avg, congestion_level
        FROM traffic_agg WHERE run_id = %s AND window_s = %s
        """,
        (run_id, window_s),
    )
    schema = pl.Schema(
        {
            "intersection_id": pl.String(),
            "window_start": pl.Datetime("us", "UTC"),
            "vehicle_count_avg": pl.Float64(),
            "queue_avg": pl.Float64(),
            "queue_max": pl.Int64(),
            "speed_avg": pl.Float64(),
            "throughput_sum": pl.Int64(),
            "waiting_time_avg": pl.Float64(),
            "congestion_level": pl.String(),
        }
    )
    return pl.DataFrame(rows, schema=schema, orient="row")


def verify_run(
    db_url: str,
    run_dir: Path,
    window_s: int,
    thresholds: CongestionThresholds,
    rel_tol: float = 0.01,
) -> dict[str, Any]:
    run_id = run_dir.name
    offline = offline_agg(run_dir / "obs.parquet", window_s, thresholds).with_columns(
        pl.col("window_start").cast(pl.Datetime("us", "UTC"))
    )
    # Job được stop với drain (ADR-008) → mọi cửa sổ, kể cả cửa sổ cuối run, phải có trong DB.
    stream = stream_agg(db_url, run_id, window_s)
    result = compare(offline, stream, rel_tol)
    result["run_id"] = run_id
    result["window_s"] = window_s
    result["expected_windows"] = offline.height
    matched = int(result["matched_windows"])  # type: ignore[call-overload]
    result["coverage"] = matched / offline.height if offline.height else 0.0
    result["pass"] = (
        result["values_over_tolerance"] == 0
        and matched == offline.height == stream.height
        and result["congestion_level_mismatch"] == 0
    )
    return result
