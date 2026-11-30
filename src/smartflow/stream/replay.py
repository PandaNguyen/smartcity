"""`smartflow replay` (§10): phát lại `obs.parquet` lên `sim.traffic.raw`, nhân bản intersection ảo.

- `speedup`: số giây sim phát trong 1 giây wall-clock.
- `clone_intersections = N`: mỗi intersection gốc thành N bản `<id>~000 … <id>~{N-1}` (N = 1: giữ id gốc).
- Giữ nguyên `run_id` nguồn → replay lặp lại ghi đè cùng khóa (sink idempotent, AC 2.2).
- Sau mỗi giây sim gửi heartbeat tới mọi partition (ADR-008); `events` không tính heartbeat.
"""

import time
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path

import polars as pl

from smartflow.messaging import topics
from smartflow.messaging.producer import EventProducer, make_envelope
from smartflow.sim.publisher import RunMeta, send_heartbeats, traffic_partitions


@dataclass(frozen=True, slots=True)
class ReplayStats:
    run_id: str
    events: int
    sim_seconds: int
    wall_s: float
    target_events_per_s: float
    achieved_events_per_s: float
    delivery_errors: int


def clone_ids(intersection_id: str, n: int) -> list[str]:
    return [intersection_id] if n <= 1 else [f"{intersection_id}~{k:03d}" for k in range(n)]


def replay(
    run_dir: Path,
    bootstrap: str,
    *,
    speedup: float,
    clone_intersections: int = 1,
    max_sim_seconds: float | None = None,
) -> ReplayStats:
    obs = pl.read_parquet(run_dir / "obs.parquet").sort("sim_time", "intersection_id", "approach")
    if max_sim_seconds is not None:
        obs = obs.filter(pl.col("sim_time") < pl.col("sim_time").min() + max_sim_seconds)
    first = obs.row(0, named=True)
    meta = RunMeta(first["run_id"], first["scenario_id"], first["controller"], int(first["seed"]))
    start_clock = first["event_time"] - timedelta(seconds=first["sim_time"])
    producer = EventProducer(bootstrap)
    partitions = traffic_partitions()
    t0_sim = float(first["sim_time"])
    rows_per_second = int(obs.group_by("sim_time").len().select(pl.col("len").max()).item())
    sim_seconds = obs["sim_time"].n_unique()
    wall_start = time.perf_counter()
    sent = 0
    for (sim_time,), group in obs.group_by("sim_time", maintain_order=True):
        sim_t = float(sim_time)
        event_time = start_clock + timedelta(seconds=sim_t)
        for row in group.iter_rows(named=True):
            base = {
                "tls_id": row["tls_id"],
                "approach": row["approach"],
                "vehicle_count": row["vehicle_count"],
                "queue_veh": row["queue_veh"],
                "halting": row["halting"],
                "mean_speed": row["mean_speed"],
                "occupancy": row["occupancy"],
                "waiting_time_s": row["waiting_time_s"],
                "throughput": row["throughput"],
                "storage_capacity_veh": row.get("storage_capacity_veh") or 0,
            }
            for iid in clone_ids(row["intersection_id"], clone_intersections):
                env = make_envelope(
                    meta, "traffic_obs", sim_t, event_time, {**base, "intersection_id": iid}
                )
                producer.send(topics.TRAFFIC_RAW, iid, env)
                sent += 1
        send_heartbeats(producer, meta, sim_t, event_time, partitions)
        ahead = wall_start + (sim_t - t0_sim + 1) / speedup - time.perf_counter()
        if ahead > 0:
            time.sleep(ahead)
    producer.flush(120)
    wall = time.perf_counter() - wall_start
    return ReplayStats(
        run_id=meta.run_id,
        events=sent,
        sim_seconds=sim_seconds,
        wall_s=wall,
        target_events_per_s=rows_per_second * clone_intersections * speedup,
        achieved_events_per_s=sent / wall if wall > 0 else 0.0,
        delivery_errors=producer.errors,
    )
