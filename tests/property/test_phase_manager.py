"""Invariant §6.2 của PhaseManager với chuỗi request/demand ngẫu nhiên (AC 1a.3: ≥ 1000 example)."""

from dataclasses import dataclass

from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from smartflow.control.base import PhaseRequest
from smartflow.control.phase_manager import Mode, PhaseManager, SignalStatus
from smartflow.control.phase_table import PhaseTable, is_green
from smartflow.schemas.config import TimingConfig

DT = 1.0
EPS = 1e-6


@st.composite
def phase_tables(draw: st.DrawFn) -> PhaseTable:
    n_links = draw(st.integers(2, 10))
    pairs = [(i, j) for i in range(n_links) for j in range(i + 1, n_links)]
    foes = frozenset(p for p in pairs if draw(st.booleans()))
    n_phases = draw(st.integers(2, 4))
    phases: list[str] = []
    for _ in range(n_phases):
        members = draw(st.sets(st.integers(0, n_links - 1), min_size=1))
        state = ["r"] * n_links
        priority: list[int] = []
        for i in sorted(members):
            # G chỉ khi không xung đột với G khác trong pha; còn lại là permissive g.
            if all((min(i, j), max(i, j)) not in foes for j in priority):
                priority.append(i)
                state[i] = "G"
            else:
                state[i] = "g"
        phases.append("".join(state))
    links = tuple(((f"in{i}", f"out{i}"),) for i in range(n_links))
    return PhaseTable("T", links, tuple(phases), foes)


@st.composite
def timings(draw: st.DrawFn) -> TimingConfig:
    min_green = draw(st.integers(1, 15))
    return TimingConfig(
        yellow_s=draw(st.integers(1, 4)),
        all_red_s=draw(st.integers(0, 3)),
        min_green_s=min_green,
        max_green_s=draw(st.integers(min_green, 40)),
        max_red_s=draw(st.integers(5, 80)),
    )


@dataclass
class Scenario:
    table: PhaseTable
    timing: TimingConfig
    steps: list[tuple[int | None, list[bool]]]


@st.composite
def scenarios(draw: st.DrawFn) -> Scenario:
    table = draw(phase_tables())
    timing = draw(timings())
    n = table.n_phases
    step = st.tuples(
        st.one_of(st.none(), st.integers(0, n - 1)),
        st.lists(st.booleans(), min_size=n, max_size=n),
    )
    return Scenario(table, timing, draw(st.lists(step, min_size=1, max_size=300)))


def simulate(sc: Scenario) -> list[SignalStatus]:
    pm = PhaseManager(sc.table, sc.timing)
    out: list[SignalStatus] = []
    for k, (req, demand) in enumerate(sc.steps):
        request = PhaseRequest("T", req, "test") if req is not None else None
        status, _ = pm.step(k * DT, request, demand)
        out.append(status)
    return out


def check_invariants(sc: Scenario, statuses: list[SignalStatus]) -> None:
    table, timing = sc.table, sc.timing
    n_links = table.n_links
    yellow_run = [0] * n_links
    red_since: list[float | None] = [None] * n_links  # thời điểm link chuyển y → r
    green_start = 0.0
    prev_mode = Mode.GREEN
    prev_phase = statuses[0].green_phase
    prev_state = table.green_phases[0]

    for k, s in enumerate(statuses):
        t = k * DT
        state = s.state
        assert len(state) == n_links

        # Invariant 3: không có 2 link xung đột cùng G.
        g_links = [i for i, c in enumerate(state) if c == "G"]
        for a in g_links:
            for b in g_links:
                assert a >= b or not table.are_foes(a, b), f"t={t}: foes {a},{b} both G in {state}"

        for i, (before, now) in enumerate(zip(prev_state, state, strict=True)):
            # Invariant 1: G/g không chuyển thẳng sang r; y kéo dài đủ Y; không y → xanh.
            assert not (is_green(before) and now == "r"), f"t={t}: link {i} {before}->r"
            assert not (before == "y" and is_green(now)), f"t={t}: link {i} y->{now}"
            if before == "y" and now == "r":
                assert yellow_run[i] * DT >= timing.yellow_s - EPS, (
                    f"t={t}: link {i} yellow too short"
                )
                red_since[i] = t
            yellow_run[i] = yellow_run[i] + 1 if now == "y" else 0
            # All-red: link chỉ xanh lại khi mọi foe đang đỏ đã đỏ đủ R.
            if not is_green(before) and is_green(now) and k > 0:
                for j in range(n_links):
                    rs = red_since[j]
                    if j != i and table.are_foes(i, j) and state[j] == "r" and rs is not None:
                        assert t - rs >= timing.all_red_s - EPS, (
                            f"t={t}: link {i} green before clearance"
                        )

        # Invariant 2: mỗi pha xanh kéo dài trong [min_green, max_green].
        left_green = prev_mode is Mode.GREEN and (
            s.mode is not Mode.GREEN or s.green_phase != prev_phase
        )
        if k > 0 and left_green:
            duration = t - green_start
            assert timing.min_green_s - EPS <= duration <= timing.max_green_s + EPS, (
                f"t={t}: green {prev_phase} lasted {duration}"
            )
        if s.mode is Mode.GREEN and (
            prev_mode is not Mode.GREEN or s.green_phase != prev_phase or k == 0
        ):
            green_start = t if k > 0 else 0.0
        if s.mode is Mode.GREEN:
            assert t - green_start <= timing.max_green_s + EPS, f"t={t}: green exceeds max_green"

        prev_mode, prev_phase, prev_state = s.mode, s.green_phase, state


@settings(max_examples=1000, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(scenarios())
def test_phase_manager_invariants(sc: Scenario) -> None:
    check_invariants(sc, simulate(sc))
