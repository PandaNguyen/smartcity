"""Safety layer: thành phần duy nhất quyết định state đèn ghi vào SUMO (§6.2, ADR-005).

Không gọi TraCI. Runner gọi `step()` mỗi simulation step rồi ghi `status.state` nếu đổi.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from enum import StrEnum
from typing import Literal

from smartflow.control.base import PhaseRequest
from smartflow.control.phase_table import PhaseTable, transition_states
from smartflow.schemas.config import TimingConfig

EPS = 1e-6


class Mode(StrEnum):
    GREEN = "green"
    YELLOW = "yellow"
    ALL_RED = "all_red"


@dataclass(frozen=True, slots=True)
class SignalStatus:
    state: str
    mode: Mode
    green_phase: int  # pha xanh hiện tại, hoặc pha đang rời khỏi khi đang chuyển
    target_phase: int | None
    green_elapsed_s: float


@dataclass(frozen=True, slots=True)
class SignalEvent:
    sim_time: float
    tls_id: str
    kind: Literal["switch", "rejected", "override"]
    from_phase: int
    to_phase: int | None
    reason: str


class PhaseManager:
    def __init__(
        self,
        table: PhaseTable,
        timing: TimingConfig,
        *,
        initial_phase: int = 0,
        start_time: float = 0.0,
    ) -> None:
        if not 0 <= initial_phase < table.n_phases:
            raise ValueError(f"initial_phase {initial_phase} out of range")
        self.table = table
        self.timing = timing
        self._phase = initial_phase
        self._green_start = start_time
        self._mode = Mode.GREEN
        self._mode_until = start_time
        self._target: int | None = None
        self._red_state = ""
        self._state = table.green_phases[initial_phase]
        self._red_since = [start_time] * table.n_phases

    @property
    def tls_id(self) -> str:
        return self.table.tls_id

    def status(self, sim_time: float) -> SignalStatus:
        return SignalStatus(
            state=self._state,
            mode=self._mode,
            green_phase=self._phase,
            target_phase=self._target,
            green_elapsed_s=sim_time - self._green_start if self._mode is Mode.GREEN else 0.0,
        )

    def step(
        self,
        sim_time: float,
        request: PhaseRequest | None,
        demand: Sequence[bool],
    ) -> tuple[SignalStatus, list[SignalEvent]]:
        """`demand[p]`: pha p có xe đang chờ. `request`: yêu cầu của controller (có thể None)."""
        if len(demand) != self.table.n_phases:
            raise ValueError("demand length must equal number of green phases")
        if request is not None and not 0 <= request.green_phase < self.table.n_phases:
            raise ValueError(f"requested phase {request.green_phase} out of range")
        events: list[SignalEvent] = []

        if self._mode is Mode.YELLOW and sim_time >= self._mode_until - EPS:
            if self.timing.all_red_s > 0:
                self._mode = Mode.ALL_RED
                self._mode_until += self.timing.all_red_s
                self._state = self._red_state
            else:
                self._enter_green(sim_time)
        if self._mode is Mode.ALL_RED and sim_time >= self._mode_until - EPS:
            self._enter_green(sim_time)

        if self._mode is Mode.GREEN:
            choice = self._choose(sim_time, request, demand, events)
            if choice is not None:
                target, reason = choice
                events.append(
                    SignalEvent(sim_time, self.tls_id, "switch", self._phase, target, reason)
                )
                self._start_transition(sim_time, target)
        elif request is not None and request.green_phase != self._target:
            events.append(
                SignalEvent(
                    sim_time,
                    self.tls_id,
                    "rejected",
                    self._phase,
                    request.green_phase,
                    "in_transition",
                )
            )
        return self.status(sim_time), events

    def _choose(
        self,
        t: float,
        request: PhaseRequest | None,
        demand: Sequence[bool],
        events: list[SignalEvent],
    ) -> tuple[int, str] | None:
        n = self.table.n_phases
        current = self._phase
        wants = (
            request.green_phase if request is not None and request.green_phase != current else None
        )
        if n < 2:
            return None
        elapsed = t - self._green_start
        if elapsed < self.timing.min_green_s - EPS:
            if wants is not None:
                events.append(SignalEvent(t, self.tls_id, "rejected", current, wants, "min_green"))
            return None

        starving = [
            p
            for p in range(n)
            if p != current and demand[p] and t - self._red_since[p] >= self.timing.max_red_s - EPS
        ]
        forced: tuple[int, str] | None = None
        if starving:
            forced = (min(starving, key=lambda p: (self._red_since[p], p)), "max_red")
        elif elapsed >= self.timing.max_green_s - EPS:
            order = [(current + k) % n for k in range(1, n)]
            forced = (next((p for p in order if demand[p]), order[0]), "max_green")

        if forced is not None:
            if wants is not None and wants != forced[0]:
                events.append(SignalEvent(t, self.tls_id, "override", current, wants, forced[1]))
            return forced
        if wants is not None and request is not None:
            return wants, request.reason
        return None

    def _start_transition(self, t: float, target: int) -> None:
        self._red_since[self._phase] = t
        trans = transition_states(self._state, self.table.green_phases[target])
        self._target = target
        if trans is None:
            self._enter_green(t)
            return
        yellow, red = trans
        self._mode = Mode.YELLOW
        self._mode_until = t + self.timing.yellow_s
        self._state = yellow
        self._red_state = red

    def _enter_green(self, t: float) -> None:
        if self._target is None:
            raise RuntimeError("no target phase")
        self._phase = self._target
        self._target = None
        self._mode = Mode.GREEN
        self._green_start = t
        self._state = self.table.green_phases[self._phase]
