"""Aggregation online cửa sổ TUMBLE (mặc định 10 s) trong sim-runner, cùng định nghĩa job Flink và
`smartflow.stream.offline` (ADR-007, ADR-009):

1. Mỗi giây obs: gộp approach → intersection (Σ vehicle_count, Σ queue_veh, avg mean_speed,
   Σ throughput, Σ waiting_time_s).
2. Cửa sổ căn theo epoch của `event_time`: trung bình theo giây (vehicle_count, queue, speed, waiting),
   max theo giây (queue_max), tổng (throughput).
"""

from dataclasses import dataclass, field
from datetime import datetime, timedelta

from smartflow.schemas.config import CongestionThresholds
from smartflow.schemas.observation import NetworkObs
from smartflow.sim.observer import congestion_level


@dataclass(frozen=True, slots=True)
class AggRow:
    intersection_id: str
    window_end: datetime  # event time, timezone-aware
    sim_time: float  # sim time tại window_end
    vehicle_count_avg: float
    queue_avg: float
    queue_max: int
    speed_avg: float
    throughput_sum: int
    waiting_time_avg: float
    storage_capacity_veh: int
    congestion_level: str


@dataclass(slots=True)
class _Acc:
    n: int = 0
    vc: float = 0.0
    q: float = 0.0
    q_max: int = 0
    spd: float = 0.0
    thr: int = 0
    wt: float = 0.0

    def add(self, vc: int, q: int, spd: float, thr: int, wt: float) -> None:
        self.n += 1
        self.vc += vc
        self.q += q
        self.q_max = max(self.q_max, q)
        self.spd += spd
        self.thr += thr
        self.wt += wt


@dataclass
class WindowAggregator:
    start_clock: datetime
    capacities: dict[str, int]
    thresholds: CongestionThresholds
    window_s: int = 10
    _window: int | None = None
    _acc: dict[str, _Acc] = field(default_factory=dict)

    def _index(self, sim_time: float) -> int:
        event = self.start_clock + timedelta(seconds=sim_time)
        return int(event.timestamp() * 1000) // (self.window_s * 1000)

    def push(self, obs: NetworkObs) -> list[AggRow]:
        """Thêm 1 snapshot obs; trả về các dòng của cửa sổ vừa đóng (nếu snapshot sang cửa sổ mới)."""
        idx = self._index(obs.sim_time)
        closed: list[AggRow] = []
        if self._window is not None and idx != self._window:
            closed = self._close()
        self._window = idx
        for inter in obs.intersections.values():
            apps = inter.approaches
            acc = self._acc.setdefault(inter.intersection_id, _Acc())
            acc.add(
                sum(a.vehicle_count for a in apps),
                sum(a.queue_veh for a in apps),
                sum(a.mean_speed for a in apps) / len(apps) if apps else 0.0,
                sum(a.throughput for a in apps),
                sum(a.waiting_time_s for a in apps),
            )
        return closed

    def flush(self) -> list[AggRow]:
        return self._close() if self._window is not None else []

    def _close(self) -> list[AggRow]:
        assert self._window is not None
        end_ms = (self._window + 1) * self.window_s * 1000
        window_end = datetime.fromtimestamp(end_ms / 1000, tz=self.start_clock.tzinfo)
        sim_end = (window_end - self.start_clock).total_seconds()
        rows: list[AggRow] = []
        for iid in sorted(self._acc):
            a = self._acc[iid]
            cap = self.capacities[iid]
            queue_avg = a.q / a.n
            rows.append(
                AggRow(
                    intersection_id=iid,
                    window_end=window_end,
                    sim_time=sim_end,
                    vehicle_count_avg=a.vc / a.n,
                    queue_avg=queue_avg,
                    queue_max=a.q_max,
                    speed_avg=a.spd / a.n,
                    throughput_sum=a.thr,
                    waiting_time_avg=a.wt / a.n,
                    storage_capacity_veh=cap,
                    congestion_level=congestion_level(queue_avg, cap, self.thresholds),
                )
            )
        self._acc = {}
        self._window = None
        return rows
