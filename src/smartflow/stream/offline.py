"""Aggregation offline từ `obs.parquet`, cùng định nghĩa với job Flink (job.sql.tmpl), dùng cho AC 2.1.

1. Mỗi giây: gộp approach → intersection (Σ vehicle_count, Σ queue_veh, avg mean_speed, Σ throughput,
   Σ waiting_time_s).
2. Cửa sổ event-time căn theo epoch (như Flink TUMBLE/HOP offset 0):
   vehicle_count_avg, queue_avg, waiting_time_avg = trung bình theo giây; queue_max = max theo giây;
   speed_avg = trung bình theo giây; throughput_sum = tổng.
"""

from pathlib import Path

import polars as pl

from smartflow.schemas.config import CongestionThresholds


def per_second(obs: pl.DataFrame) -> pl.DataFrame:
    return (
        obs.group_by("intersection_id", "event_time")
        .agg(
            pl.col("vehicle_count").sum().alias("vc"),
            pl.col("queue_veh").sum().alias("q"),
            pl.col("mean_speed").mean().alias("spd"),
            pl.col("throughput").sum().alias("thr"),
            pl.col("waiting_time_s").sum().alias("wt"),
            pl.col("storage_capacity_veh").max().alias("cap"),
        )
        .with_columns(pl.col("event_time").dt.epoch("ms").alias("t_ms"))
    )


def windowed(
    sec: pl.DataFrame, size_s: int, slide_s: int, thresholds: CongestionThresholds
) -> pl.DataFrame:
    if size_s % slide_s != 0:
        raise ValueError("size must be a multiple of slide")
    size, slide = size_s * 1000, slide_s * 1000
    parts = [
        sec.with_columns(((pl.col("t_ms") // slide) * slide - k * slide).alias("start_ms"))
        for k in range(size // slide)
    ]
    out = (
        pl.concat(parts)
        .group_by("intersection_id", "start_ms")
        .agg(
            pl.col("vc").cast(pl.Float64).mean().alias("vehicle_count_avg"),
            pl.col("q").cast(pl.Float64).mean().alias("queue_avg"),
            pl.col("q").max().alias("queue_max"),
            pl.col("spd").mean().alias("speed_avg"),
            pl.col("thr").sum().alias("throughput_sum"),
            pl.col("wt").mean().alias("waiting_time_avg"),
            pl.col("cap").max().alias("cap"),
        )
        .with_columns(
            pl.lit(size_s).alias("window_s"),
            pl.from_epoch("start_ms", time_unit="ms")
            .dt.replace_time_zone("UTC")
            .alias("window_start"),
            pl.when((pl.col("cap") > 0) & (pl.col("queue_avg") / pl.col("cap") >= thresholds.high))
            .then(pl.lit("HIGH"))
            .when((pl.col("cap") > 0) & (pl.col("queue_avg") / pl.col("cap") >= thresholds.medium))
            .then(pl.lit("MEDIUM"))
            .otherwise(pl.lit("LOW"))
            .alias("congestion_level"),
        )
    )
    return out.sort("intersection_id", "start_ms")


WINDOWS = {10: (10, 10), 60: (60, 10), 300: (300, 300)}


def offline_agg(obs_path: Path, window_s: int, thresholds: CongestionThresholds) -> pl.DataFrame:
    size, slide = WINDOWS[window_s]
    obs = pl.read_parquet(obs_path)
    return windowed(per_second(obs), size, slide, thresholds)


NUMERIC = (
    "vehicle_count_avg",
    "queue_avg",
    "queue_max",
    "speed_avg",
    "throughput_sum",
    "waiting_time_avg",
)


def compare(offline: pl.DataFrame, stream: pl.DataFrame, rel_tol: float) -> dict[str, object]:
    """So khớp theo (intersection_id, window_start). Sai lệch tương đối = |a−b| / max(|a|, |b|)."""
    joined = offline.join(
        stream, on=["intersection_id", "window_start"], how="inner", suffix="_stream"
    )
    worst: dict[str, float] = {}
    bad_rows = 0
    for col in NUMERIC:
        a = joined[col].cast(pl.Float64)
        b = joined[f"{col}_stream"].cast(pl.Float64)
        denom = pl.select(pl.max_horizontal(a.abs(), b.abs())).to_series()
        rel = ((a - b).abs() / denom).fill_nan(0.0).fill_null(0.0)  # 0/0 (cả hai bằng 0) → khớp
        worst[col] = max((float(v) for v in rel.to_list()), default=0.0)
        bad_rows += int((rel > rel_tol).sum())
    level_mismatch = int((joined["congestion_level"] != joined["congestion_level_stream"]).sum())
    return {
        "offline_windows": offline.height,
        "stream_windows": stream.height,
        "matched_windows": joined.height,
        "max_rel_error": worst,
        "values_over_tolerance": bad_rows,
        "congestion_level_mismatch": level_mismatch,
    }
