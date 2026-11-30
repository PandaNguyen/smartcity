"""Sinh danh sách phase cho program SUMO (webster, actuated) với chuỗi chuyển pha Y + R (ADR-005)."""

from collections.abc import Sequence
from dataclasses import dataclass

from smartflow.control.phase_table import PhaseTable, transition_states
from smartflow.schemas.config import TimingConfig


@dataclass(frozen=True, slots=True)
class ProgramPhase:
    duration: float
    state: str
    min_dur: float | None = None
    max_dur: float | None = None


def cyclic_program(
    table: PhaseTable,
    greens_s: Sequence[float],
    timing: TimingConfig,
    *,
    actuated: bool = False,
) -> list[ProgramPhase]:
    """Green_0, (Y, R), green_1, (Y, R), ... quay vòng về green_0."""
    if len(greens_s) != table.n_phases:
        raise ValueError("one green duration per green phase required")
    phases: list[ProgramPhase] = []
    n = table.n_phases
    for p in range(n):
        state = table.green_phases[p]
        if actuated:
            phases.append(ProgramPhase(greens_s[p], state, timing.min_green_s, timing.max_green_s))
        else:
            phases.append(ProgramPhase(greens_s[p], state))
        trans = transition_states(state, table.green_phases[(p + 1) % n])
        if trans is None:
            continue
        yellow, red = trans
        phases.append(ProgramPhase(timing.yellow_s, yellow))
        if timing.all_red_s > 0:
            phases.append(ProgramPhase(timing.all_red_s, red))
    return phases
