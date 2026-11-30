"""Gộp batch dữ liệu thật theo thời gian và publish lên analytics path (ADR-014).

- `sim_time` = giây kể từ batch đầu tiên; `event_time` = thời điểm thật của dữ liệu.
- `run_id = real_<site>__external__s0__<yyyymmddHHMMSS>` (cùng định dạng §9.1).
- Sau mỗi batch gửi heartbeat tới mọi partition `sim.traffic.raw` (ADR-008).
- Một nguồn thật mới (API, MQTT…) chỉ cần sinh `RealBatch` theo thời gian không giảm.
"""

import heapq
import time
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from smartflow.messaging import topics
from smartflow.messaging.producer import Sender, make_envelope
from smartflow.schemas.events import EdgeObsPayload, TrafficObsPayload
from smartflow.sim.publisher import RunMeta, send_heartbeats

REAL_CONTROLLER = "external"  # đèn thật không do SmartFlow điều khiển


@dataclass(frozen=True, slots=True)
class RealBatch:
    event_time: datetime
    traffic: tuple[TrafficObsPayload, ...] = ()
    edges: tuple[EdgeObsPayload, ...] = ()


class RealDataSource(Protocol):
    """Hợp đồng cho mọi nguồn thật: batch có `event_time` không giảm."""

    def batches(self) -> Iterable[RealBatch]: ...


@dataclass(frozen=True, slots=True)
class PublishStats:
    run_id: str
    batches: int
    traffic_events: int
    edge_events: int
    first_event_time: datetime | None
    last_event_time: datetime | None
    data_seconds: float
    wall_s: float


def real_meta(site: str, now: datetime) -> RunMeta:
    scenario_id = f"real_{site}"
    run_id = f"{scenario_id}__{REAL_CONTROLLER}__s0__{now:%Y%m%d%H%M%S}"
    return RunMeta(run_id, scenario_id, REAL_CONTROLLER, 0)


def merge_batches(*streams: Iterable[RealBatch]) -> Iterator[RealBatch]:
    """Gộp các nguồn đã sắp xếp; kiểm tra thứ tự để giữ event time không giảm mỗi partition."""
    last: datetime | None = None
    for batch in heapq.merge(*streams, key=lambda b: b.event_time):
        if last is not None and batch.event_time < last:
            raise ValueError(f"nguồn không sắp theo thời gian: {batch.event_time} < {last}")
        last = batch.event_time
        yield batch


def publish_batches(
    batches: Iterable[RealBatch],
    sender: Sender,
    meta: RunMeta,
    *,
    partitions: int,
    speedup: float = 0.0,
) -> PublishStats:
    """`speedup` = giây dữ liệu phát trong 1 giây wall-clock; 0 = nhanh nhất có thể."""
    first: datetime | None = None
    last: datetime | None = None
    n_batches = n_traffic = n_edges = 0
    wall_start = time.perf_counter()
    for batch in batches:
        first = first or batch.event_time
        last = batch.event_time
        sim_time = (batch.event_time - first).total_seconds()
        for t in batch.traffic:
            env = make_envelope(
                meta, "traffic_obs", sim_time, batch.event_time, t.model_dump(), source="real"
            )
            sender.send(topics.TRAFFIC_RAW, t.intersection_id, env)
            n_traffic += 1
        for e in batch.edges:
            env = make_envelope(
                meta, "edge_obs", sim_time, batch.event_time, e.model_dump(), source="real"
            )
            sender.send(topics.EDGE_RAW, e.edge_id, env)
            n_edges += 1
        send_heartbeats(sender, meta, sim_time, batch.event_time, partitions, source="real")
        n_batches += 1
        if speedup > 0:
            ahead = wall_start + sim_time / speedup - time.perf_counter()
            if ahead > 0:
                time.sleep(ahead)
    return PublishStats(
        run_id=meta.run_id,
        batches=n_batches,
        traffic_events=n_traffic,
        edge_events=n_edges,
        first_event_time=first,
        last_event_time=last,
        data_seconds=(last - first).total_seconds() if first and last else 0.0,
        wall_s=time.perf_counter() - wall_start,
    )
