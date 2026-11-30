"""Max-Pressure (§6.3, ADR-004): chọn pha `argmax Σ_{(l,m)∈phase} (q_l − q_m)`; tie → giữ pha hiện tại."""

from smartflow.control.base import PhaseRequest
from smartflow.control.phase_table import PhaseTable
from smartflow.schemas.config import ControlConfig
from smartflow.schemas.observation import IntersectionObs, NetworkObs

EPS = 1e-9


def phase_pressures(table: PhaseTable, obs: IntersectionObs) -> list[float]:
    pressures: list[float] = []
    for links in table.phase_links:
        total = 0.0
        for i in links:
            for movement in table.links[i]:
                q_in, q_out = obs.movement_queues.get(movement, (0, 0))
                total += q_in - q_out
        pressures.append(total)
    return pressures


class MaxPressureController:
    name = "maxpressure"

    def __init__(self) -> None:
        self._tables: dict[str, PhaseTable] = {}
        self._min_green_s = 0.0

    def reset(self, phase_tables: dict[str, PhaseTable], config: ControlConfig) -> None:
        self._tables = dict(phase_tables)
        self._min_green_s = config.timing.min_green_s

    def decide(self, obs: NetworkObs) -> list[PhaseRequest]:
        requests: list[PhaseRequest] = []
        for tls_id, table in self._tables.items():
            inter = obs.intersections.get(tls_id)
            if inter is None or inter.current_green is None:
                continue
            if inter.green_elapsed_s < self._min_green_s - EPS:
                continue
            pressures = phase_pressures(table, inter)
            best = max(pressures)
            current = inter.current_green
            choice = current if pressures[current] >= best - EPS else pressures.index(best)
            requests.append(PhaseRequest(tls_id, choice, "max_pressure"))
        return requests
