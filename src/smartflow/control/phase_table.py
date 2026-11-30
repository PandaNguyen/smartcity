"""Green phases and link conflicts of a TLS (§6.2)."""

from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Any

GREEN_CHARS = frozenset("Gg")


def is_green(c: str) -> bool:
    return c in GREEN_CHARS


def is_green_phase(state: str) -> bool:
    return any(is_green(c) for c in state) and "y" not in state.lower()


@dataclass(frozen=True, slots=True)
class PhaseTable:
    tls_id: str
    links: tuple[tuple[tuple[str, str], ...], ...]
    """Link index -> các (in_lane, out_lane) dùng chung link index đó."""
    green_phases: tuple[str, ...]
    foes: frozenset[tuple[int, int]]
    """Cặp link index xung đột, lưu dạng (i, j) với i < j."""
    phase_links: tuple[tuple[int, ...], ...] = field(init=False)
    """Phase index -> link index có G/g trong phase đó."""

    def __post_init__(self) -> None:
        if not self.green_phases:
            raise ValueError(f"{self.tls_id}: no green phase")
        n = len(self.links)
        for state in self.green_phases:
            if len(state) != n:
                raise ValueError(
                    f"{self.tls_id}: state {state!r} has {len(state)} links, expected {n}"
                )
            if not is_green_phase(state):
                raise ValueError(f"{self.tls_id}: {state!r} is not a green phase")
        for i, j in self.foes:
            if not 0 <= i < j < n:
                raise ValueError(f"{self.tls_id}: invalid foe pair {(i, j)}")
        object.__setattr__(
            self,
            "phase_links",
            tuple(tuple(i for i, c in enumerate(s) if is_green(c)) for s in self.green_phases),
        )

    @property
    def n_links(self) -> int:
        return len(self.links)

    @property
    def n_phases(self) -> int:
        return len(self.green_phases)

    def are_foes(self, i: int, j: int) -> bool:
        return (min(i, j), max(i, j)) in self.foes

    def phase_in_lanes(self, phase: int) -> tuple[str, ...]:
        lanes = {in_lane for i in self.phase_links[phase] for in_lane, _ in self.links[i]}
        return tuple(sorted(lanes))


def transition_states(from_state: str, to_state: str) -> tuple[str, str] | None:
    """(yellow_state, all_red_state) để đi từ `from_state` sang `to_state`.

    Link mất quyền đi (G/g → không xanh) chuyển `y` rồi `r`. Link xanh ở cả hai pha giữ xanh, lấy mức
    ưu tiên thấp hơn (`g` nếu một trong hai là `g`). Link khác giữ `r`. Trả về None nếu không link nào
    mất quyền đi (có thể chuyển thẳng).
    """
    if len(from_state) != len(to_state):
        raise ValueError("states must have the same length")
    yellow: list[str] = []
    red: list[str] = []
    losing = False
    for a, b in zip(from_state, to_state, strict=True):
        if is_green(a) and is_green(b):
            keep = "g" if "g" in (a, b) else "G"
            yellow.append(keep)
            red.append(keep)
        elif is_green(a):
            losing = True
            yellow.append("y")
            red.append("r")
        else:
            yellow.append("r")
            red.append("r")
    if not losing:
        return None
    return "".join(yellow), "".join(red)


def _foes_from_net(tls: Any, links: list[list[Any]]) -> frozenset[tuple[int, int]]:
    """Foes theo `<request foes>` của junction (sumolib `Node.areFoes`)."""
    junction_links: list[list[tuple[Any, int]]] = []
    for conns in links:
        entries: list[tuple[Any, int]] = []
        for conn in conns:
            node = conn.getFrom().getToNode()
            entries.append((node, node.getLinkIndex(conn)))
        junction_links.append(entries)
    foes: set[tuple[int, int]] = set()
    n = len(links)
    for i in range(n):
        for j in range(i + 1, n):
            if any(
                ni is nj and ii >= 0 and jj >= 0 and ni.areFoes(ii, jj)
                for ni, ii in junction_links[i]
                for nj, jj in junction_links[j]
            ):
                foes.add((i, j))
    return frozenset(foes)


def phase_table_from_net(net: Any, tls_id: str, program_id: str | None = None) -> PhaseTable:
    tls = net.getTLS(tls_id)
    programs = tls.getPrograms()
    program = programs[program_id] if program_id is not None else programs[sorted(programs)[0]]
    states: list[str] = [ph.state for ph in program.getPhases()]
    n = len(states[0])
    link_conns: list[list[Any]] = [[] for _ in range(n)]
    link_lanes: list[list[tuple[str, str]]] = [[] for _ in range(n)]
    for in_lane, out_lane, index in tls.getConnections():
        if 0 <= index < n:
            link_lanes[index].append((in_lane.getID(), out_lane.getID()))
            conn = next(
                c
                for c in in_lane.getOutgoing()
                if c.getToLane().getID() == out_lane.getID() and c.getTLLinkIndex() == index
            )
            link_conns[index].append(conn)
    greens = _unique(s for s in states if is_green_phase(s))
    return PhaseTable(
        tls_id=tls_id,
        links=tuple(tuple(lanes) for lanes in link_lanes),
        green_phases=tuple(greens),
        foes=_foes_from_net(tls, link_conns),
    )


def phase_tables_from_net(net: Any) -> dict[str, PhaseTable]:
    return {
        tls.getID(): phase_table_from_net(net, tls.getID())
        for tls in sorted(net.getTrafficLights(), key=lambda t: t.getID())
    }


def _unique(states: Iterable[str]) -> list[str]:
    seen: list[str] = []
    for s in states:
        if s not in seen:
            seen.append(s)
    return seen
