import pytest

from smartflow.control.controllers.maxpressure import MaxPressureController, phase_pressures
from smartflow.control.controllers.webster import critical_flow_ratios, webster_plan
from smartflow.control.phase_table import PhaseTable
from smartflow.control.program import cyclic_program
from smartflow.schemas.config import (
    ControlConfig,
    TimingConfig,
    WebsterConfig,
)
from smartflow.schemas.observation import IntersectionObs, NetworkObs

TABLE = PhaseTable(
    "T",
    ((("n_0", "s_0"),), (("e_0", "w_0"),)),
    ("Gr", "rG"),
    frozenset({(0, 1)}),
)
TIMING = TimingConfig(yellow_s=3, all_red_s=2, min_green_s=10, max_green_s=60, max_red_s=120)
CONTROL = ControlConfig(decision_interval_s=5, timing=TIMING)
WEBSTER = WebsterConfig(
    saturation_flow_pcu_per_lane_h=1800,
    pcu={"car": 1.0, "motorcycle": 0.3, "bus": 2.0, "truck": 2.0},
    lost_time_per_phase_s=5,
    cycle_min_s=40,
    cycle_max_s=150,
    max_flow_ratio=0.9,
)


def obs(
    queues: dict[tuple[str, str], tuple[int, int]], current: int | None, elapsed: float
) -> NetworkObs:
    inter = IntersectionObs("T", "T", 0.0, (), queues, current, elapsed)
    return NetworkObs(0.0, {"T": inter})


def test_pressure_is_sum_of_in_minus_out() -> None:
    o = obs({("n_0", "s_0"): (5, 1), ("e_0", "w_0"): (3, 0)}, 0, 20).intersections["T"]
    assert phase_pressures(TABLE, o) == [4.0, 3.0]


def test_maxpressure_picks_argmax_after_min_green() -> None:
    c = MaxPressureController()
    c.reset({"T": TABLE}, CONTROL)
    reqs = c.decide(obs({("n_0", "s_0"): (1, 0), ("e_0", "w_0"): (6, 0)}, 0, 12))
    assert [(r.tls_id, r.green_phase, r.reason) for r in reqs] == [("T", 1, "max_pressure")]


def test_maxpressure_tie_keeps_current_phase() -> None:
    c = MaxPressureController()
    c.reset({"T": TABLE}, CONTROL)
    reqs = c.decide(obs({("n_0", "s_0"): (2, 0), ("e_0", "w_0"): (2, 0)}, 1, 30))
    assert reqs[0].green_phase == 1


def test_maxpressure_silent_before_min_green_or_in_transition() -> None:
    c = MaxPressureController()
    c.reset({"T": TABLE}, CONTROL)
    q = {("n_0", "s_0"): (0, 0), ("e_0", "w_0"): (9, 0)}
    assert c.decide(obs(q, 0, 5)) == []
    assert c.decide(obs(q, None, 0)) == []


def test_critical_flow_ratio_per_lane() -> None:
    ratios = critical_flow_ratios(TABLE, {("n_0", "s_0"): 900.0, ("e_0", "w_0"): 360.0}, 1800)
    assert ratios == pytest.approx([0.5, 0.2])


def test_webster_cycle_formula() -> None:
    plan = webster_plan([0.3, 0.2], WEBSTER, TIMING)
    # L = 2 × 5 = 10; C0 = (1.5·10 + 5) / (1 − 0.5) = 40; green = 30 chia 3:2.
    assert plan.greens_s == (18.0, 12.0)
    assert plan.cycle_s == 18 + 12 + 2 * (3 + 2)
    assert not plan.capped


def test_webster_caps_oversaturated_flow_ratio() -> None:
    plan = webster_plan([0.6, 0.5], WEBSTER, TIMING)
    assert plan.capped
    assert all(TIMING.min_green_s <= g <= TIMING.max_green_s for g in plan.greens_s)


def test_cyclic_program_inserts_yellow_and_all_red() -> None:
    phases = cyclic_program(TABLE, [20, 15], TIMING)
    assert [(p.duration, p.state) for p in phases] == [
        (20, "Gr"),
        (3, "yr"),
        (2, "rr"),
        (15, "rG"),
        (3, "ry"),
        (2, "rr"),
    ]
    actuated = cyclic_program(TABLE, [10, 10], TIMING, actuated=True)
    assert (actuated[0].min_dur, actuated[0].max_dur) == (10, 60)
