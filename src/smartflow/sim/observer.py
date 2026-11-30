"""Observer (§5): đọc detector/lane qua TraCI subscription, sinh `NetworkObs` và dòng `obs.parquet`."""

import math
from collections import defaultdict
from dataclasses import dataclass
from typing import Any

import traci.constants as tc

from smartflow.control.phase_table import PhaseTable
from smartflow.schemas.config import CongestionThresholds
from smartflow.schemas.observation import ApproachObs, IntersectionObs, NetworkObs
from smartflow.sim.detectors import E2_MAX_LENGTH_M, e1_in_id, e2_id

E2_VARS = [
    tc.LAST_STEP_VEHICLE_NUMBER,
    tc.JAM_LENGTH_VEHICLE,
    tc.LAST_STEP_MEAN_SPEED,
    tc.LAST_STEP_OCCUPANCY,
]
LANE_VARS = [tc.LAST_STEP_VEHICLE_HALTING_NUMBER, tc.VAR_WAITING_TIME]
E1_VARS = [tc.LAST_STEP_VEHICLE_ID_LIST]

OBS_COLUMNS = (
    "sim_time",
    "intersection_id",
    "tls_id",
    "approach",
    "vehicle_count",
    "queue_veh",
    "halting",
    "mean_speed",
    "occupancy",
    "waiting_time_s",
    "throughput",
)


@dataclass(frozen=True, slots=True)
class IntersectionLayout:
    intersection_id: str
    tls_id: str
    approaches: dict[str, tuple[str, ...]]  # incoming edge -> lanes
    lane_max_speed: dict[str, float]
    storage_capacity_veh: int
    movements: tuple[tuple[str, str], ...]
    approach_capacity_veh: dict[str, float]  # incoming edge -> Σ E2 length / vehicle_length


def e2_length(lane: Any) -> float:
    """Độ dài vùng đo E2 của làn (§4.2): `min(lane_length, 100 m)`."""
    return float(min(lane.getLength(), E2_MAX_LENGTH_M))


def build_layouts(
    net: Any, tables: dict[str, PhaseTable], vehicle_length_m: float
) -> dict[str, IntersectionLayout]:
    """`storage_capacity_veh = Σ E2 length / vehicle_length_m` (ADR-009): capacity theo vùng đo được,
    để `queue / capacity` (queue đo bằng E2) đạt được ngưỡng HIGH."""
    layouts: dict[str, IntersectionLayout] = {}
    for tls_id, table in tables.items():
        movements = tuple(sorted({m for links in table.links for m in links}))
        approaches: dict[str, set[str]] = defaultdict(set)
        speeds: dict[str, float] = {}
        edge_len: dict[str, float] = defaultdict(float)
        length = 0.0
        for in_lane, _ in movements:
            lane = net.getLane(in_lane)
            edge_id = lane.getEdge().getID()
            if in_lane not in approaches[edge_id]:
                approaches[edge_id].add(in_lane)
                speeds[in_lane] = lane.getSpeed()
                length += e2_length(lane)
                edge_len[edge_id] += e2_length(lane)
        layouts[tls_id] = IntersectionLayout(
            intersection_id=tls_id,
            tls_id=tls_id,
            approaches={e: tuple(sorted(ls)) for e, ls in sorted(approaches.items())},
            lane_max_speed=speeds,
            storage_capacity_veh=int(length // vehicle_length_m),
            movements=movements,
            approach_capacity_veh={e: edge_len[e] / vehicle_length_m for e in sorted(approaches)},
        )
    return layouts


EDGE_VARS = [tc.LAST_STEP_MEAN_SPEED, tc.LAST_STEP_VEHICLE_NUMBER]


class EdgeObserver:
    """Edge-level (speed, density) cho dashboard (§3.3 `edge_obs_interval`). Chỉ dùng khi publish."""

    def __init__(self, conn: Any, net: Any) -> None:
        self.conn = conn
        self.edges = {
            e.getID(): (e.getLength(), e.getSpeed())
            for e in net.getEdges()
            if e.getFunction() != "internal"
        }

    def subscribe(self) -> None:
        for edge_id in self.edges:
            self.conn.edge.subscribe(edge_id, EDGE_VARS)

    def read(self) -> list[dict[str, Any]]:
        results = self.conn.edge.getAllSubscriptionResults()
        rows: list[dict[str, Any]] = []
        for edge_id, (length, max_speed) in self.edges.items():
            values = results.get(edge_id, {})
            n = int(values.get(tc.LAST_STEP_VEHICLE_NUMBER, 0))
            speed = float(values.get(tc.LAST_STEP_MEAN_SPEED, max_speed))
            rows.append(
                {
                    "edge_id": edge_id,
                    "mean_speed": speed if n > 0 else max_speed,
                    "max_speed": max_speed,
                    "vehicle_count": n,
                    "density_veh_per_km": n / (length / 1000.0) if length > 0 else 0.0,
                }
            )
        return rows


def congestion_level(queue: float, capacity: float, thresholds: CongestionThresholds) -> str:
    ratio = queue / capacity if capacity > 0 else 0.0
    if ratio >= thresholds.high:
        return "HIGH"
    if ratio >= thresholds.medium:
        return "MEDIUM"
    return "LOW"


class Observer:
    def __init__(self, conn: Any, layouts: dict[str, IntersectionLayout]) -> None:
        self.conn = conn
        self.layouts = layouts
        self.in_lanes = sorted(
            {lane for lay in layouts.values() for ls in lay.approaches.values() for lane in ls}
        )
        self.out_lanes = sorted({out for lay in layouts.values() for _, out in lay.movements})
        self._e2: dict[str, dict[int, Any]] = {}
        self._lane: dict[str, dict[int, Any]] = {}
        self._prev_ids: dict[str, set[str]] = {lane: set() for lane in self.in_lanes}
        self._throughput: dict[str, int] = dict.fromkeys(self.in_lanes, 0)
        self.rows: dict[str, list[Any]] = {c: [] for c in OBS_COLUMNS}

    def subscribe(self) -> None:
        for lane in self.in_lanes:
            self.conn.lanearea.subscribe(e2_id(lane), E2_VARS)
            self.conn.inductionloop.subscribe(e1_in_id(lane), E1_VARS)
        for lane in sorted({*self.in_lanes, *self.out_lanes}):
            self.conn.lane.subscribe(lane, LANE_VARS)

    def update(self) -> None:
        """Gọi mỗi step: đọc subscription, cộng dồn throughput (xe mới qua E1 stop line)."""
        self._e2 = self.conn.lanearea.getAllSubscriptionResults()
        self._lane = self.conn.lane.getAllSubscriptionResults()
        e1 = self.conn.inductionloop.getAllSubscriptionResults()
        for lane in self.in_lanes:
            ids = set(e1.get(e1_in_id(lane), {}).get(tc.LAST_STEP_VEHICLE_ID_LIST, ()))
            self._throughput[lane] += len(ids - self._prev_ids[lane])
            self._prev_ids[lane] = ids

    def _e2_val(self, lane: str, var: int) -> Any:
        return self._e2.get(e2_id(lane), {}).get(var, 0)

    def _lane_val(self, lane: str, var: int) -> Any:
        return self._lane.get(lane, {}).get(var, 0)

    def lane_vehicle_count(self, lane: str) -> int:
        return int(self._e2_val(lane, tc.LAST_STEP_VEHICLE_NUMBER))

    def phase_demand(self, table: PhaseTable) -> list[bool]:
        return [
            any(self.lane_vehicle_count(lane) > 0 for lane in table.phase_in_lanes(p))
            for p in range(table.n_phases)
        ]

    def _approach(
        self, layout: IntersectionLayout, edge: str, lanes: tuple[str, ...]
    ) -> ApproachObs:
        counts = [self.lane_vehicle_count(lane) for lane in lanes]
        speed_num = 0.0
        for lane, n in zip(lanes, counts, strict=True):
            if n > 0:
                speed_num += n * float(self._e2_val(lane, tc.LAST_STEP_MEAN_SPEED))
        total = sum(counts)
        mean_speed = (
            speed_num / total if total > 0 else max(layout.lane_max_speed[lane] for lane in lanes)
        )
        return ApproachObs(
            approach=edge,
            vehicle_count=total,
            queue_veh=sum(int(self._e2_val(lane, tc.JAM_LENGTH_VEHICLE)) for lane in lanes),
            halting=sum(
                int(self._lane_val(lane, tc.LAST_STEP_VEHICLE_HALTING_NUMBER)) for lane in lanes
            ),
            mean_speed=mean_speed,
            occupancy=sum(float(self._e2_val(lane, tc.LAST_STEP_OCCUPANCY)) for lane in lanes)
            / len(lanes),
            waiting_time_s=sum(float(self._lane_val(lane, tc.VAR_WAITING_TIME)) for lane in lanes),
            throughput=sum(self._throughput[lane] for lane in lanes),
        )

    def observe(self, sim_time: float, signal: dict[str, tuple[int | None, float]]) -> NetworkObs:
        """`signal`: tls_id → (current_green, green_elapsed_s)."""
        inters: dict[str, IntersectionObs] = {}
        for tls_id, layout in self.layouts.items():
            approaches = tuple(self._approach(layout, e, ls) for e, ls in layout.approaches.items())
            movement_queues = {
                (i, o): (
                    int(self._e2_val(i, tc.JAM_LENGTH_VEHICLE)),
                    int(self._lane_val(o, tc.LAST_STEP_VEHICLE_HALTING_NUMBER)),
                )
                for i, o in layout.movements
            }
            current, elapsed = signal.get(tls_id, (None, 0.0))
            inters[tls_id] = IntersectionObs(
                intersection_id=layout.intersection_id,
                tls_id=tls_id,
                sim_time=sim_time,
                approaches=approaches,
                movement_queues=movement_queues,
                current_green=current,
                green_elapsed_s=elapsed,
            )
        return NetworkObs(sim_time=sim_time, intersections=inters)

    def record(self, obs: NetworkObs) -> None:
        """Ghi 1 dòng/approach vào buffer và reset throughput của interval."""
        for inter in obs.intersections.values():
            for a in inter.approaches:
                row = (
                    obs.sim_time,
                    inter.intersection_id,
                    inter.tls_id,
                    a.approach,
                    a.vehicle_count,
                    a.queue_veh,
                    a.halting,
                    a.mean_speed if math.isfinite(a.mean_speed) else float("nan"),
                    a.occupancy,
                    a.waiting_time_s,
                    a.throughput,
                )
                for col, value in zip(OBS_COLUMNS, row, strict=True):
                    self.rows[col].append(value)
        for lane in self._throughput:
            self._throughput[lane] = 0
