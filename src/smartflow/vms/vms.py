"""VMS + rerouting (§8, ADR-009). Chạy trong sim-runner, không nằm trên control path đèn.

- `trigger = either` (ADR-013): level hiệu dụng = mức nặng hơn giữa dự báo và hiện tại.
- Mỗi khi cửa sổ agg đóng: level hiệu dụng của từng intersection = dự báo (nếu `trigger = predicted` và
  có dự báo) hoặc level hiện tại của cửa sổ vừa đóng. VMS active khi có intersection `downstream` của nó
  ở mức HIGH; giữ thêm `hold_s` sau lần cuối thấy HIGH. Khi có VMS active: cập nhật effort mọi edge.
- Mỗi step: xe **mới đi vào** edge VMS đang active, có route còn lại đi qua approach của intersection
  HIGH → với xác suất `p` (RNG seed dẫn xuất từ run seed) reroute theo effort; mỗi xe tối đa 1 lần/VMS.
- Capacity guard: route thay thế đã nhận ≥ `max_reroute_per_min` xe trong 60 s gần nhất → trả xe về
  route cũ.
"""

import random
from collections import deque
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import Any

from smartflow.prediction.aggregate import AggRow
from smartflow.prediction.provider import PredictionProvider
from smartflow.schemas.config import VmsPolicyConfig, VmsSign
from smartflow.schemas.observation import NetworkObs
from smartflow.sim.observer import IntersectionLayout
from smartflow.vms.routing_cost import edge_costs

GUARD_WINDOW_S = 60.0
SEVERITY = {"LOW": 0, "MEDIUM": 1, "HIGH": 2}
COUNTERS = ("rerouted", "declined", "guard_rejected", "unchanged")


@dataclass
class _SignState:
    active: bool = False
    active_until: float = 0.0
    affected: set[str] = field(default_factory=set)
    high: list[str] = field(default_factory=list)
    source: str = "current"
    prev_ids: set[str] = field(default_factory=set)
    seen: set[str] = field(default_factory=set)
    counts: dict[str, int] = field(default_factory=lambda: dict.fromkeys(COUNTERS, 0))
    totals: dict[str, int] = field(default_factory=lambda: dict.fromkeys(COUNTERS, 0))
    activations: int = 0


def compliance_rng(seed: int) -> random.Random:
    """RNG riêng cho compliance, dẫn xuất từ run seed (str seed của `random` là deterministic)."""
    return random.Random(f"smartflow-vms:{seed}")


class VmsManager:
    def __init__(
        self,
        conn: Any,
        signs: Sequence[VmsSign],
        policy: VmsPolicyConfig,
        layouts: dict[str, IntersectionLayout],
        edges: Sequence[str],
        seed: int,
        provider: PredictionProvider | None = None,
        on_event: Callable[[dict[str, Any]], None] | None = None,
    ) -> None:
        self.conn = conn
        self.signs = list(signs)
        self.policy = policy
        self.layouts = layouts
        self.edges = list(edges)
        self.provider = provider
        self.on_event = on_event
        self.rng = compliance_rng(seed)
        self.edge_to_inter = {e: iid for iid, lay in layouts.items() for e in lay.approaches}
        self.inter_edges = {iid: set(lay.approaches) for iid, lay in layouts.items()}
        for s in self.signs:
            if s.edge not in self.edges:
                raise ValueError(f"VMS {s.vms_id}: edge {s.edge!r} not in network")
            unknown = [i for i in s.downstream if i not in layouts]
            if unknown:
                raise ValueError(f"VMS {s.vms_id}: unknown downstream intersections {unknown}")
        self.state = {s.vms_id: _SignState() for s in self.signs}
        self.guard: dict[tuple[str, ...], deque[float]] = {}
        self.events: list[dict[str, Any]] = []
        self.effort_updates = 0
        self.predicted_used = 0
        self.current_used = 0

    def set_compliance(self, p: float) -> None:
        """Lệnh operator `set_vms_p` (Phase 4): áp cho xe đi vào VMS từ step sau."""
        self.policy = self.policy.model_copy(update={"compliance_p": p})

    # ------------------------------------------------------------------ levels
    def _effective_levels(
        self, sim_time: float, rows: Sequence[AggRow]
    ) -> tuple[dict[str, str], dict[str, str]]:
        levels: dict[str, str] = {}
        source: dict[str, str] = {}
        for r in rows:
            pred = None
            if self.policy.trigger != "current" and self.provider is not None:
                pred = self.provider.latest(r.intersection_id, sim_time)
            if (
                pred is not None
                and self.policy.trigger == "either"
                and SEVERITY[r.congestion_level] > SEVERITY[pred.congestion_level]
            ):
                pred = None  # `either`: level hiện tại nặng hơn dự báo → dùng hiện tại (ADR-013)
            if pred is not None:
                levels[r.intersection_id] = pred.congestion_level
                source[r.intersection_id] = "predicted"
                self.predicted_used += 1
            else:
                levels[r.intersection_id] = r.congestion_level
                source[r.intersection_id] = "current"
                self.current_used += 1
        return levels, source

    def on_window(self, sim_time: float, rows: Sequence[AggRow], obs: NetworkObs | None) -> None:
        levels, source = self._effective_levels(sim_time, rows)
        for sign in self.signs:
            st = self.state[sign.vms_id]
            high = [i for i in sign.downstream if levels.get(i) == "HIGH"]
            if high:
                st.active_until = sim_time + self.policy.hold_s
                st.high = high
                st.affected = set().union(*(self.inter_edges[i] for i in high))
                if not st.active:
                    st.active = True
                    st.activations += 1
                    st.source = "predicted" if source.get(high[0]) == "predicted" else "current"
                    self._emit(sim_time, sign, "activate")
            elif st.active and sim_time >= st.active_until:
                self._emit(sim_time, sign, "deactivate")
                st.active = False
                st.affected = set()
                st.counts = dict.fromkeys(COUNTERS, 0)
        if any(st.active for st in self.state.values()):
            self._set_efforts(levels, obs)

    def _set_efforts(self, levels: dict[str, str], obs: NetworkObs | None) -> None:
        travel = {e: float(self.conn.edge.getTraveltime(e)) for e in self.edges}
        queue_norm: dict[str, float] = {}
        if obs is not None:
            for iid, inter in obs.intersections.items():
                caps = self.layouts[iid].approach_capacity_veh
                for a in inter.approaches:
                    cap = caps.get(a.approach, 0.0)
                    queue_norm[a.approach] = a.queue_veh / cap if cap > 0 else 0.0
        weights = {
            e: self.policy.level_weight.get(levels.get(iid, "LOW"), 0.0)  # type: ignore[call-overload]
            for e, iid in self.edge_to_inter.items()
        }
        for e, c in edge_costs(travel, queue_norm, weights, self.policy.cost).items():
            self.conn.edge.setEffort(e, c)
        self.effort_updates += 1

    # ------------------------------------------------------------------ vehicles
    def step(self, sim_time: float) -> None:
        p = self.policy.compliance_p
        for sign in self.signs:
            st = self.state[sign.vms_id]
            ids = set(self.conn.edge.getLastStepVehicleIDs(sign.edge))
            entered = sorted(ids - st.prev_ids)
            st.prev_ids = ids
            if not st.active:
                continue
            for veh in entered:
                if veh in st.seen:
                    continue
                st.seen.add(veh)
                route = self.conn.vehicle.getRoute(veh)
                remaining = tuple(route[self.conn.vehicle.getRouteIndex(veh) :])
                if not any(e in st.affected for e in remaining[1:]):
                    continue
                if self.rng.random() >= p:
                    self._count(st, "declined")
                    continue
                self.conn.vehicle.rerouteEffort(veh)
                new_route = self.conn.vehicle.getRoute(veh)
                new = tuple(new_route[self.conn.vehicle.getRouteIndex(veh) :])
                if new == remaining:
                    self._count(st, "unchanged")
                    continue
                window = self.guard.setdefault(new, deque())
                while window and window[0] <= sim_time - GUARD_WINDOW_S:
                    window.popleft()
                if len(window) >= self.policy.max_reroute_per_min:
                    self.conn.vehicle.setRoute(veh, list(remaining))
                    self._count(st, "guard_rejected")
                    continue
                window.append(sim_time)
                self._count(st, "rerouted")

    @staticmethod
    def _count(st: _SignState, key: str) -> None:
        st.counts[key] += 1
        st.totals[key] += 1

    def finish(self, sim_time: float) -> None:
        """Cuối run: đóng các VMS còn active (ghi deactivate để counter đầy đủ)."""
        for sign in self.signs:
            st = self.state[sign.vms_id]
            if st.active:
                self._emit(sim_time, sign, "deactivate")
                st.active = False

    def _emit(self, sim_time: float, sign: VmsSign, kind: str) -> None:
        st = self.state[sign.vms_id]
        event = {
            "sim_time": sim_time,
            "vms_id": sign.vms_id,
            "kind": kind,
            "edge_id": sign.edge,
            "trigger_source": st.source,
            "intersections": list(st.high),
            **st.counts,
        }
        self.events.append(event)
        if self.on_event is not None:
            self.on_event(event)

    def summary(self) -> dict[str, Any]:
        totals = dict.fromkeys(COUNTERS, 0)
        for st in self.state.values():
            for k in COUNTERS:
                totals[k] += st.totals[k]
        return {
            "compliance_p": self.policy.compliance_p,
            "trigger": self.policy.trigger,
            "activations": sum(st.activations for st in self.state.values()),
            "effort_updates": self.effort_updates,
            "levels_predicted": self.predicted_used,
            "levels_current": self.current_used,
            **{f"vms_{k}": v for k, v in totals.items()},
            "per_sign": {
                vid: {"activations": st.activations, **st.totals} for vid, st in self.state.items()
            },
        }
