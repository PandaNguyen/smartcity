from datetime import UTC, datetime
from typing import Any

import pytest

from smartflow.prediction.aggregate import AggRow
from smartflow.prediction.model import Prediction
from smartflow.schemas.config import VmsCost, VmsPolicyConfig, VmsSign
from smartflow.schemas.events import EventEnvelope
from smartflow.schemas.observation import ApproachObs, IntersectionObs, NetworkObs
from smartflow.sim.observer import IntersectionLayout
from smartflow.vms.routing_cost import edge_costs
from smartflow.vms.vms import VmsManager, compliance_rng

# VMS trên edge "in"; tuyến gốc in → a → X (approach "a" của intersection X); tuyến thay thế in → b.
ROUTES = {"orig": ["in", "a", "out"], "alt": ["in", "b", "out"]}
LAYOUTS = {
    "X": IntersectionLayout("X", "X", {"a": ("a_0",)}, {"a_0": 13.9}, 13, (), {"a": 13.0}),
    "Y": IntersectionLayout("Y", "Y", {"b": ("b_0",)}, {"b_0": 13.9}, 13, (), {"b": 13.0}),
}
EDGES = ["a", "b", "in", "out"]
SIGN = VmsSign(vms_id="V1", edge="in", downstream=("X",))


class FakeConn:
    def __init__(self) -> None:
        self.on_edge: dict[str, list[str]] = {"in": []}
        self.routes: dict[str, list[str]] = {}
        self.efforts: dict[str, float] = {}
        self.rerouted: list[str] = []
        self.edge = self
        self.vehicle = _Vehicle(self)

    def getLastStepVehicleIDs(self, edge: str) -> list[str]:
        return list(self.on_edge.get(edge, []))

    def getTraveltime(self, edge: str) -> float:
        return {"a": 10.0, "b": 30.0}.get(edge, 5.0)

    def setEffort(self, edge: str, effort: float) -> None:
        self.efforts[edge] = effort


class _Vehicle:
    def __init__(self, conn: FakeConn) -> None:
        self.conn = conn

    def getRoute(self, veh: str) -> list[str]:
        return self.conn.routes[veh]

    def getRouteIndex(self, veh: str) -> int:
        return 0

    def rerouteEffort(self, veh: str) -> None:
        e = self.conn.efforts
        if e.get("b", 0) < e.get("a", 0):
            self.conn.routes[veh] = list(ROUTES["alt"])
        self.conn.rerouted.append(veh)

    def setRoute(self, veh: str, edges: list[str]) -> None:
        self.conn.routes[veh] = list(edges)


def policy(p: float, max_per_min: int = 10, trigger: str = "current") -> VmsPolicyConfig:
    return VmsPolicyConfig(
        trigger=trigger,  # type: ignore[arg-type]
        compliance_p=p,
        max_reroute_per_min=max_per_min,
        cost=VmsCost(alpha=1.0, beta_s=60.0, gamma_s=120.0),
        level_weight={"LOW": 0.0, "MEDIUM": 0.5, "HIGH": 1.0},
        hold_s=30,
    )


def agg(level: str, t: float, iid: str = "X") -> AggRow:
    return AggRow(iid, datetime(2026, 1, 1, tzinfo=UTC), t, 1, 10, 10, 1, 1, 1, 13, level)


def obs(t: float, q: int) -> NetworkObs:
    a = ApproachObs("a", q, q, q, 1.0, 1.0, 0.0, 0)
    return NetworkObs(t, {"X": IntersectionObs("X", "X", t, (a,), {}, None, 0.0)})


def enter(conn: FakeConn, mgr: VmsManager, t: float, vehs: list[str]) -> None:
    for v in vehs:
        conn.routes.setdefault(v, list(ROUTES["orig"]))
    conn.on_edge["in"] = vehs
    mgr.step(t)


def make(p: float, **kw: Any) -> tuple[FakeConn, VmsManager, list[dict[str, Any]]]:
    conn = FakeConn()
    events: list[dict[str, Any]] = []
    provider = kw.pop("provider", None)
    mgr = VmsManager(
        conn, [SIGN], policy(p, **kw), LAYOUTS, EDGES, 1, provider, on_event=events.append
    )
    return conn, mgr, events


def test_edge_costs_formula() -> None:
    c = edge_costs(
        {"a": 10.0, "b": 20.0}, {"a": 0.5}, {"a": 1.0}, VmsCost(alpha=2, beta_s=10, gamma_s=100)
    )
    assert c == {"a": 2 * 10 + 10 * 0.5 + 100 * 1.0, "b": 40.0}


def test_inactive_vms_does_nothing() -> None:
    conn, mgr, events = make(1.0)
    mgr.on_window(10, [agg("MEDIUM", 10)], obs(10, 5))
    enter(conn, mgr, 10, ["v1"])
    assert conn.rerouted == [] and events == [] and conn.efforts == {}


def test_activation_reroute_once_per_vehicle_and_deactivation() -> None:
    conn, mgr, events = make(1.0)
    mgr.on_window(10, [agg("HIGH", 10)], obs(10, 12))
    assert [e["kind"] for e in events] == ["activate"]
    assert conn.efforts["a"] == pytest.approx(10 + 60 * 12 / 13 + 120)
    enter(conn, mgr, 10, ["v1"])
    assert conn.routes["v1"] == ROUTES["alt"]
    enter(conn, mgr, 11, ["v1"])  # vẫn trên edge: không tính lại
    enter(conn, mgr, 12, [])
    enter(conn, mgr, 13, ["v1"])  # đi vào lại: đã reroute 1 lần cho VMS này
    assert conn.rerouted == ["v1"]
    mgr.on_window(20, [agg("LOW", 20)], obs(20, 0))  # chưa hết hold_s
    mgr.on_window(40, [agg("LOW", 40)], obs(40, 0))
    assert [e["kind"] for e in events] == ["activate", "deactivate"]
    assert events[-1]["rerouted"] == 1
    assert mgr.summary()["vms_rerouted"] == 1


def test_compliance_zero_declines_everyone() -> None:
    conn, mgr, _ = make(0.0)
    mgr.on_window(10, [agg("HIGH", 10)], obs(10, 12))
    enter(conn, mgr, 10, ["v1", "v2"])
    assert conn.rerouted == [] and mgr.summary()["vms_declined"] == 2


def test_vehicle_not_passing_affected_edges_is_ignored() -> None:
    conn, mgr, _ = make(1.0)
    mgr.on_window(10, [agg("HIGH", 10)], obs(10, 12))
    conn.routes["v1"] = ["in", "b", "out"]
    enter(conn, mgr, 10, ["v1"])
    s = mgr.summary()
    assert conn.rerouted == [] and s["vms_declined"] == s["vms_rerouted"] == 0


def test_capacity_guard_restores_route() -> None:
    conn, mgr, _ = make(1.0, max_per_min=2)
    mgr.on_window(10, [agg("HIGH", 10)], obs(10, 12))
    enter(conn, mgr, 10, ["v1", "v2", "v3"])
    assert conn.routes["v3"] == ROUTES["orig"]
    s = mgr.summary()
    assert (s["vms_rerouted"], s["vms_guard_rejected"]) == (2, 1)
    mgr.on_window(70, [agg("HIGH", 70)], obs(70, 12))
    enter(conn, mgr, 71, ["v4"])  # cửa sổ 60 s đã trôi qua
    assert conn.routes["v4"] == ROUTES["alt"]


def test_compliance_is_deterministic_per_seed() -> None:
    def decisions() -> list[str]:
        conn, mgr, _ = make(0.5)
        mgr.on_window(10, [agg("HIGH", 10)], obs(10, 12))
        enter(conn, mgr, 10, [f"v{i}" for i in range(40)])
        return conn.rerouted

    a, b = decisions(), decisions()
    assert a == b and 5 < len(a) < 35
    assert compliance_rng(1).random() != compliance_rng(2).random()


class _Provider:
    def __init__(self, level: str) -> None:
        self.level = level

    def on_window(self, rows: list[AggRow]) -> None:
        return None

    def latest(self, intersection_id: str, sim_time: float) -> Prediction | None:
        return Prediction(intersection_id, sim_time, 300, 12.0, self.level, "m", 13)


def test_predicted_trigger_uses_provider_level() -> None:
    _conn, mgr, events = make(1.0, trigger="predicted", provider=_Provider("HIGH"))
    mgr.on_window(10, [agg("LOW", 10)], obs(10, 0))
    assert events[0]["kind"] == "activate" and events[0]["trigger_source"] == "predicted"
    _conn2, mgr2, events2 = make(1.0, trigger="current", provider=_Provider("HIGH"))
    mgr2.on_window(10, [agg("LOW", 10)], obs(10, 0))
    assert events2 == []


def test_unknown_vms_edge_rejected() -> None:
    with pytest.raises(ValueError):
        VmsManager(
            FakeConn(),
            [VmsSign(vms_id="V", edge="nope", downstream=("X",))],
            policy(1.0),
            LAYOUTS,
            EDGES,
            1,
        )


def test_vms_event_payload_validates() -> None:
    env = EventEnvelope.model_validate(
        {
            "event_id": "00000000-0000-0000-0000-000000000002",
            "event_type": "vms_event",
            "run_id": "r",
            "scenario_id": "vms_test",
            "controller": "maxpressure",
            "seed": 1,
            "sim_time": 10.0,
            "event_time": datetime(2026, 1, 1, tzinfo=UTC),
            "produced_at": datetime(2026, 1, 1, tzinfo=UTC),
            "payload": {
                "vms_id": "V1",
                "kind": "activate",
                "edge_id": "in",
                "trigger_source": "current",
                "intersections": ["X"],
                "rerouted": 0,
                "declined": 0,
                "guard_rejected": 0,
                "unchanged": 0,
            },
        }
    )
    assert env.payload_model().model_dump()["vms_id"] == "V1"


def test_either_trigger_uses_more_severe_level() -> None:
    # Dự báo LOW nhưng hiện tại HIGH → vẫn kích hoạt, nguồn = current.
    _c, mgr, events = make(1.0, trigger="either", provider=_Provider("LOW"))
    mgr.on_window(10, [agg("HIGH", 10)], obs(10, 12))
    assert events[0]["kind"] == "activate" and events[0]["trigger_source"] == "current"
    # Dự báo HIGH, hiện tại LOW → kích hoạt, nguồn = predicted.
    _c2, mgr2, events2 = make(1.0, trigger="either", provider=_Provider("HIGH"))
    mgr2.on_window(10, [agg("LOW", 10)], obs(10, 0))
    assert events2[0]["trigger_source"] == "predicted"
    # `predicted` thuần: dự báo LOW che mất HIGH hiện tại.
    _c3, mgr3, events3 = make(1.0, trigger="predicted", provider=_Provider("LOW"))
    mgr3.on_window(10, [agg("HIGH", 10)], obs(10, 12))
    assert events3 == []
