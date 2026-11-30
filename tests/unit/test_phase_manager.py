from smartflow.control.base import PhaseRequest
from smartflow.control.phase_manager import Mode, PhaseManager, SignalEvent, SignalStatus
from smartflow.control.phase_table import PhaseTable
from smartflow.schemas.config import TimingConfig

TABLE = PhaseTable(
    "T",
    ((("n_0", "s_0"),), (("s_0", "n_0"),), (("e_0", "w_0"),), (("w_0", "e_0"),)),
    ("GGrr", "rrGG"),
    frozenset({(0, 2), (0, 3), (1, 2), (1, 3)}),
)
TIMING = TimingConfig(yellow_s=3, all_red_s=2, min_green_s=10, max_green_s=60, max_red_s=120)
BOTH = [True, True]


def run(
    pm: PhaseManager, until: int, request_at: dict[int, int], demand: list[bool]
) -> tuple[list[SignalStatus], list[SignalEvent]]:
    statuses: list[SignalStatus] = []
    events: list[SignalEvent] = []
    for t in range(until):
        req = PhaseRequest("T", request_at[t], "test") if t in request_at else None
        st, ev = pm.step(float(t), req, demand)
        statuses.append(st)
        events.extend(ev)
    return statuses, events


def test_request_before_min_green_is_rejected() -> None:
    _, events = run(PhaseManager(TABLE, TIMING), 5, {3: 1}, BOTH)
    assert [(e.kind, e.reason) for e in events] == [("rejected", "min_green")]


def test_switch_sequence_yellow_red_green() -> None:
    statuses, events = run(PhaseManager(TABLE, TIMING), 20, {10: 1}, BOTH)
    assert [e.kind for e in events] == ["switch"]
    states = [s.state for s in statuses]
    assert states[9] == "GGrr"
    assert states[10:13] == ["yyrr"] * 3
    assert states[13:15] == ["rrrr"] * 2
    assert states[15] == "rrGG"
    assert statuses[15].mode is Mode.GREEN and statuses[15].green_phase == 1


def test_request_during_transition_is_rejected() -> None:
    _, events = run(PhaseManager(TABLE, TIMING), 14, {10: 1, 12: 0}, BOTH)
    assert [(e.kind, e.reason) for e in events] == [
        ("switch", "test"),
        ("rejected", "in_transition"),
    ]


def test_max_green_forces_switch() -> None:
    statuses, events = run(PhaseManager(TABLE, TIMING), 62, {}, BOTH)
    assert [(e.sim_time, e.kind, e.reason) for e in events] == [(60.0, "switch", "max_green")]
    assert statuses[59].state == "GGrr" and statuses[60].state == "yyrr"


def test_max_green_without_other_demand_moves_to_next_phase() -> None:
    _, events = run(PhaseManager(TABLE, TIMING), 61, {}, [True, False])
    assert [(e.to_phase, e.reason) for e in events] == [(1, "max_green")]


def test_max_red_overrides_controller_request() -> None:
    three = PhaseTable(
        "T",
        ((("a_0", "b_0"),), (("c_0", "d_0"),), (("e_0", "f_0"),)),
        ("Grr", "rGr", "rrG"),
        frozenset(),
    )
    timing = TimingConfig(yellow_s=3, all_red_s=2, min_green_s=10, max_green_s=100, max_red_s=30)
    pm = PhaseManager(three, timing)
    # Controller luân phiên 0 ↔ 1; pha 2 có demand, đỏ từ t=0.
    _, events = run(pm, 60, {10: 1, 25: 0, 40: 1}, [True, True, True])
    kinds = [(e.sim_time, e.kind, e.to_phase, e.reason) for e in events]
    assert kinds[:2] == [(10.0, "switch", 1, "test"), (25.0, "switch", 0, "test")]
    # t=30..39: pha 0 chưa đủ min_green (ADR-005). t=40: pha 2 đỏ 40 s ≥ max_red → ép, override request.
    assert kinds[2:4] == [(40.0, "override", 1, "max_red"), (40.0, "switch", 2, "max_red")]
