"""Observation types (§5). Thêm `current_green`, `green_elapsed_s` theo ADR-005."""

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class ApproachObs:
    approach: str  # incoming edge id
    vehicle_count: int
    queue_veh: int
    halting: int
    mean_speed: float
    occupancy: float
    waiting_time_s: float
    throughput: int


@dataclass(frozen=True, slots=True)
class IntersectionObs:
    intersection_id: str
    tls_id: str
    sim_time: float
    approaches: tuple[ApproachObs, ...]
    movement_queues: dict[tuple[str, str], tuple[int, int]]  # (in_lane, out_lane) -> (q_in, q_out)
    current_green: int | None  # None khi TLS không do PhaseManager điều khiển
    green_elapsed_s: float

    @property
    def queue_total(self) -> int:
        return sum(a.queue_veh for a in self.approaches)


@dataclass(frozen=True, slots=True)
class NetworkObs:
    sim_time: float
    intersections: dict[str, IntersectionObs]
