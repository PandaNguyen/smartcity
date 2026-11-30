"""Controller interface (§6.1)."""

from dataclasses import dataclass
from typing import Protocol

from smartflow.control.phase_table import PhaseTable
from smartflow.schemas.config import ControlConfig
from smartflow.schemas.observation import NetworkObs


@dataclass(frozen=True, slots=True)
class PhaseRequest:
    tls_id: str
    green_phase: int  # index trong PhaseTable.green_phases
    reason: str  # "max_pressure", "webster_cycle", ...


class SignalController(Protocol):
    name: str

    def reset(self, phase_tables: dict[str, PhaseTable], config: ControlConfig) -> None: ...

    def decide(self, obs: NetworkObs) -> list[PhaseRequest]:
        """Gọi mỗi decision_interval. Trả về green phase mong muốn cho từng TLS.
        Không được gọi TraCI."""
        ...
