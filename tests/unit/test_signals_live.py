import itertools
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from smartflow.api.live import LiveState
from smartflow.control.phase_table import PhaseTable, is_green
from smartflow.schemas.config import CongestionThresholds, ControlConfig, TimingConfig
from smartflow.schemas.events import EventEnvelope, SimControlPayload
from smartflow.sim.live import ListControlSource, LiveControl
from smartflow.sim.signals import SignalSwitcher

TABLE = PhaseTable("T", ((("n_0", "s_0"),), (("e_0", "w_0"),)), ("Gr", "rG"), frozenset({(0, 1)}))
TIMING = TimingConfig(yellow_s=3, all_red_s=2, min_green_s=10, max_green_s=60, max_red_s=120)
CONTROL = ControlConfig(decision_interval_s=5, timing=TIMING)
PROGRAMS = {
    "0": ["Gr", "yr", "rG", "ry"],
    "webster": ["Gr", "yr", "rr", "rG", "ry", "rr"],
    "actuated": ["Gr", "yr", "rr", "rG", "ry", "rr"],
}


class FakeTL:
    """Program SUMO: state theo (program, phase); setRedYellowGreenState → program 'online'."""

    def __init__(self) -> None:
        self.program = "actuated"  # program nạp cuối thành active (đã kiểm chứng SUMO 1.28)
        self.phase = 0
        self.online = ""
        self.calls: list[tuple[str, Any]] = []
        self.history: list[str] = []

    def getAllProgramLogics(self, tls: str) -> list[Any]:
        return [
            SimpleNamespace(programID=k, phases=[SimpleNamespace(state=s) for s in v])
            for k, v in PROGRAMS.items()
        ]

    def getRedYellowGreenState(self, tls: str) -> str:
        return self.online if self.program == "online" else PROGRAMS[self.program][self.phase]

    def setRedYellowGreenState(self, tls: str, state: str) -> None:
        self.calls.append(("ryg", state))
        self.program, self.online = "online", state

    def setProgram(self, tls: str, program: str) -> None:
        self.calls.append(("program", program))
        self.program, self.phase = program, 0

    def setPhase(self, tls: str, idx: int) -> None:
        self.calls.append(("phase", idx))
        self.phase = idx

    def advance(self) -> None:
        if self.program != "online":
            self.phase = (self.phase + 1) % len(PROGRAMS[self.program])
        self.history.append(self.getRedYellowGreenState("T"))


def make(controller: str, live: bool = True) -> tuple[FakeTL, SignalSwitcher]:
    tl = FakeTL()
    sw = SignalSwitcher(
        SimpleNamespace(trafficlight=tl),
        {"T": TABLE},
        CONTROL,
        controller,
        set_initial_program=live,
    )
    return tl, sw


def no_demand(_: PhaseTable) -> list[bool]:
    return [False, False]


def test_initial_program_set_explicitly_in_live_only() -> None:
    tl, _ = make("fixed", live=True)
    assert tl.calls == [("program", "0")]
    tl, _ = make("fixed", live=False)
    assert tl.calls == []
    tl, sw = make("maxpressure")
    assert tl.calls == [("ryg", "Gr")] and sw.states() == {"T": "Gr"}


def test_program_to_program_waits_for_green_and_keeps_state() -> None:
    tl, sw = make("webster")
    tl.phase = 1  # vàng
    sw.request("actuated")
    assert sw.step(0, None, False, no_demand) == [] and sw.pending == ["T"]
    tl.phase = 3  # xanh "rG"
    ev = sw.step(1, None, False, no_demand)
    assert sw.pending == [] and ev[0].reason == "set_controller:actuated"
    assert tl.program == "actuated" and tl.getRedYellowGreenState("T") == "rG"


def test_program_to_maxpressure_starts_phase_manager_from_current_green() -> None:
    tl, sw = make("fixed")
    tl.phase = 2  # "rG" = pha xanh 1 của PhaseTable
    sw.request("maxpressure")
    sw.step(5, None, False, no_demand)
    assert sw.tls_controller["T"] == "maxpressure"
    assert sw.signal_info(5) == {"T": (1, 0.0)}
    assert tl.getRedYellowGreenState("T") == "rG"


def test_maxpressure_to_program_only_after_transition_finishes() -> None:
    tl, sw = make("maxpressure")
    # Ép chuyển pha bằng max_green: t = 60 → vàng.
    for t in range(0, 61):
        sw.step(float(t), None, False, lambda _: [True, True])
    assert tl.getRedYellowGreenState("T") == "yr"
    sw.request("webster")
    # Vàng 60–63, đỏ toàn phần 63–65, xanh từ 65 (pm.step) → switcher thấy xanh ở step 66.
    for t in range(61, 67):
        sw.step(float(t), None, False, lambda _: [True, True])
        if t < 66:
            assert sw.pending == ["T"]  # vàng/đỏ toàn phần: chưa chuyển
    assert sw.pending == [] and tl.program == "webster"
    assert tl.getRedYellowGreenState("T") == "rG"


def test_switch_never_cuts_green_without_yellow() -> None:
    """Chuỗi state qua nhiều lần đổi controller: link xanh chỉ thành đỏ sau vàng."""
    tl, sw = make("fixed")
    seq: list[str] = []
    order = ["maxpressure", "webster", "maxpressure", "actuated", "fixed"]
    for t in range(400):
        if t % 80 == 7:
            sw.request(order[(t // 80) % len(order)])
        sw.step(float(t), None, t % 5 == 0, lambda _: [True, True])
        seq.append(tl.getRedYellowGreenState("T"))
        tl.advance()
    for a, b in itertools.pairwise(seq):
        for ca, cb in zip(a, b, strict=True):
            assert not (is_green(ca) and cb == "r"), (a, b)


# ---------------------------------------------------------------- LiveControl


def test_live_control_applies_and_rejects() -> None:
    applied: list[Any] = []

    def bad_incident(lane: str, dur: float) -> None:
        raise ValueError("no such lane")

    src = ListControlSource(
        {
            0: [SimControlPayload(command="pause")],
            1: [
                SimControlPayload(command="resume"),
                SimControlPayload(command="set_controller", controller="webster"),
            ],
            2: [
                SimControlPayload(command="trigger_incident", lane="x", duration_s=60),
                SimControlPayload(command="set_vms_p", vms_p=0.4),
            ],
        }
    )
    lc = LiveControl(src, applied.append, bad_incident, None)
    lc.apply(0)
    assert lc.paused
    lc.apply(1)
    assert not lc.paused and applied == ["webster"]
    lc.apply(2)
    assert [e["status"] for e in lc.log] == [
        "applied",
        "applied",
        "applied",
        "rejected",
        "rejected",
    ]
    assert "no such lane" in lc.log[3]["error"]


def test_sim_control_payload_requires_args() -> None:
    with pytest.raises(ValueError):
        SimControlPayload(command="set_controller")
    with pytest.raises(ValueError):
        SimControlPayload(command="set_vms_p", vms_p=1.5)
    with pytest.raises(ValueError):
        SimControlPayload(command="trigger_incident", lane="a", duration_s=0)


# ---------------------------------------------------------------- LiveState

T0 = datetime(2026, 1, 5, tzinfo=UTC)


def env(kind: str, payload: dict[str, Any], sim_time: float = 10.0) -> EventEnvelope:
    return EventEnvelope.model_validate(
        {
            "event_id": "00000000-0000-0000-0000-000000000003",
            "event_type": kind,
            "run_id": "r",
            "scenario_id": "rush_hour",
            "controller": "fixed",
            "seed": 1,
            "sim_time": sim_time,
            "event_time": T0 + timedelta(seconds=sim_time),
            "produced_at": T0,
            "payload": payload,
        }
    )


def obs(approach: str, q: int) -> dict[str, Any]:
    return {
        "intersection_id": "B1",
        "tls_id": "B1",
        "approach": approach,
        "vehicle_count": q + 2,
        "queue_veh": q,
        "halting": q,
        "mean_speed": 4.0,
        "occupancy": 10.0,
        "waiting_time_s": 1.0,
        "throughput": 1,
        "storage_capacity_veh": 10,
    }


def test_live_state_snapshot() -> None:
    st = LiveState(CongestionThresholds(medium=0.3, high=0.7))
    assert st.snapshot("r") is None
    st.handle(env("traffic_obs", obs("a", 4)))
    st.handle(env("traffic_obs", obs("b", 4)))
    st.handle(
        env(
            "edge_obs",
            {
                "edge_id": "e",
                "mean_speed": 5.0,
                "max_speed": 10.0,
                "vehicle_count": 3,
                "density_veh_per_km": 1.0,
            },
        )
    )
    st.handle(
        env(
            "tls_state",
            {
                "tls": {"B1": {"state": "Gr", "controller": "fixed"}},
                "controller": "webster",
                "pending_tls": ["B1"],
                "paused": False,
                "vms_p": None,
                "active_incidents": ["B1C1_0"],
            },
        )
    )
    snap = st.snapshot("r", now=T0 + timedelta(seconds=1.5))
    assert snap is not None
    inter = snap["intersections"][0]
    assert (inter["queue"], inter["level"], inter["vehicle_count"]) == (8, "HIGH", 12)
    assert snap["edges"] == [{"id": "e", "speed_ratio": 0.5, "vehicle_count": 3}]
    assert snap["controller"] == "webster" and snap["pending_tls"] == ["B1"]
    assert snap["latency_s"] == pytest.approx(1.5)
    assert snap["kpis"]["high_intersections"] == 1


def test_incident_add_rejects_only_overlapping_intervals() -> None:
    from smartflow.schemas.config import Incident
    from smartflow.sim.incidents import IncidentManager

    conn = SimpleNamespace(lane=SimpleNamespace(getLength=lambda lane: 100.0))
    im = IncidentManager(conn, (Incident(lane="L_0", start_s=2400, end_s=3600, action="close"),))
    im.add("L_0", 400, 300)  # không giao với 2400–3600
    with pytest.raises(ValueError):
        im.add("L_0", 600, 100)  # giao với 400–700
    with pytest.raises(ValueError):
        im.add("L_0", 3000, 100)
