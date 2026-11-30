"""Controller hiện hành của từng TLS và chuyển controller khi đang chạy (ADR-010).

- Program SUMO (`fixed` = program "0" của netconvert/netgenerate, `webster`, `actuated`): SUMO tự chạy.
- `maxpressure`: PhaseManager là thành phần duy nhất ghi state (§3.1, §6.2).
- Chuyển controller (live): mỗi TLS chỉ chuyển khi đang ở một pha xanh của PhaseTable (không giữa
  vàng/đỏ toàn phần) → không có link nào mất quyền đi mà không qua vàng.
  * → program P: `setProgram(P)` + `setPhase(i)` với i là phase của P có state trùng state hiện tại.
  * → maxpressure: PhaseManager bắt đầu từ pha xanh hiện tại, `green_elapsed = 0` (min_green giữ lại).
  * maxpressure → program: khi PhaseManager ở GREEN (không đang chuyển pha).
  Thời gian xanh đã chạy trước khi chuyển không được tính vào min/max green của controller mới.
"""

from collections.abc import Callable
from typing import Any

from smartflow.control.base import PhaseRequest, SignalController
from smartflow.control.controllers import ALL_CONTROLLERS, make_adaptive
from smartflow.control.phase_manager import Mode, PhaseManager, SignalEvent
from smartflow.control.phase_table import PhaseTable
from smartflow.schemas.config import ControlConfig
from smartflow.schemas.observation import NetworkObs

PROGRAM_IDS = {"fixed": "0", "webster": "webster", "actuated": "actuated"}
ADAPTIVE = "maxpressure"


class SignalSwitcher:
    def __init__(
        self,
        conn: Any,
        tables: dict[str, PhaseTable],
        control: ControlConfig,
        controller: str,
        *,
        set_initial_program: bool,
    ) -> None:
        """`set_initial_program`: live nạp sẵn mọi program (program nạp cuối thành active) → phải
        `setProgram` tường minh. Eval chỉ nạp program cần dùng; giữ đúng thứ tự gọi TraCI như Phase 1."""
        if controller not in ALL_CONTROLLERS:
            raise ValueError(f"unknown controller {controller!r}")
        self.conn = conn
        self.tables = tables
        self.control = control
        self.controller = controller
        self.tls_controller: dict[str, str] = dict.fromkeys(tables, controller)
        self.managers: dict[str, PhaseManager] = {}
        self.last_state: dict[str, str] = {}
        self._adaptive: SignalController | None = None
        self._program_states: dict[str, dict[str, list[str]]] = {}
        if controller == ADAPTIVE:
            for tls_id, table in tables.items():
                self.managers[tls_id] = PhaseManager(table, control.timing)
                self.last_state[tls_id] = table.green_phases[0]
                conn.trafficlight.setRedYellowGreenState(tls_id, self.last_state[tls_id])
        elif controller != "fixed" or set_initial_program:
            for tls_id in tables:
                conn.trafficlight.setProgram(tls_id, PROGRAM_IDS[controller])

    # ------------------------------------------------------------------ queries
    @property
    def adaptive(self) -> SignalController:
        if self._adaptive is None:
            self._adaptive = make_adaptive(ADAPTIVE)
            self._adaptive.reset(self.tables, self.control)
        return self._adaptive

    @property
    def pending(self) -> list[str]:
        return sorted(t for t, c in self.tls_controller.items() if c != self.controller)

    def signal_info(self, t: float) -> dict[str, tuple[int | None, float]]:
        """(current_green, green_elapsed_s) cho Observer; đang chuyển pha → (None, 0)."""
        out: dict[str, tuple[int | None, float]] = {}
        for tls_id, pm in self.managers.items():
            st = pm.status(t)
            out[tls_id] = (
                (st.green_phase, st.green_elapsed_s) if st.target_phase is None else (None, 0.0)
            )
        return out

    def states(self) -> dict[str, str]:
        return {
            tls_id: self.last_state[tls_id]
            if tls_id in self.managers
            else str(self.conn.trafficlight.getRedYellowGreenState(tls_id))
            for tls_id in self.tables
        }

    # ------------------------------------------------------------------ control
    def request(self, controller: str) -> None:
        if controller not in ALL_CONTROLLERS:
            raise ValueError(f"unknown controller {controller!r}")
        self.controller = controller

    def step(
        self,
        t: float,
        obs: NetworkObs | None,
        decision_tick: bool,
        demand: Callable[[PhaseTable], list[bool]],
    ) -> list[SignalEvent]:
        events: list[SignalEvent] = []
        if self.pending:
            events += self._switch_pending(t)
        if self.managers:
            requests: dict[str, PhaseRequest] = {}
            if decision_tick and obs is not None:
                requests = {
                    r.tls_id: r for r in self.adaptive.decide(obs) if r.tls_id in self.managers
                }
            for tls_id, pm in self.managers.items():
                st, ev = pm.step(t, requests.get(tls_id), demand(pm.table))
                events.extend(ev)
                if st.state != self.last_state[tls_id]:
                    self.conn.trafficlight.setRedYellowGreenState(tls_id, st.state)
                    self.last_state[tls_id] = st.state
        return events

    def _program_phases(self, tls_id: str) -> dict[str, list[str]]:
        if tls_id not in self._program_states:
            self._program_states[tls_id] = {
                lg.programID: [p.state for p in lg.phases]
                for lg in self.conn.trafficlight.getAllProgramLogics(tls_id)
            }
        return self._program_states[tls_id]

    def _switch_pending(self, t: float) -> list[SignalEvent]:
        events: list[SignalEvent] = []
        target = self.controller
        for tls_id in self.pending:
            table = self.tables[tls_id]
            pm = self.managers.get(tls_id)
            if pm is not None:
                st = pm.status(t)
                if st.mode is not Mode.GREEN or st.target_phase is not None:
                    continue
                state = st.state
            else:
                state = str(self.conn.trafficlight.getRedYellowGreenState(tls_id))
            if state not in table.green_phases:
                continue  # đang vàng / đỏ toàn phần: chờ pha xanh
            green = table.green_phases.index(state)
            if target == ADAPTIVE:
                self.managers[tls_id] = PhaseManager(
                    table, self.control.timing, initial_phase=green, start_time=t
                )
                self.conn.trafficlight.setRedYellowGreenState(tls_id, state)
                self.last_state[tls_id] = state
            else:
                program = PROGRAM_IDS[target]
                phases = self._program_phases(tls_id).get(program)
                if phases is None:
                    raise RuntimeError(f"{tls_id}: program {program!r} not loaded")
                if state not in phases:
                    continue
                self.conn.trafficlight.setProgram(tls_id, program)
                self.conn.trafficlight.setPhase(tls_id, phases.index(state))
                self.managers.pop(tls_id, None)
                self.last_state.pop(tls_id, None)
            events.append(
                SignalEvent(t, tls_id, "switch", green, green, f"set_controller:{target}")
            )
            self.tls_controller[tls_id] = target
        return events
