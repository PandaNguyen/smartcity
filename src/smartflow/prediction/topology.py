"""Quan hệ upstream giữa các intersection (feature spatial §7.2)."""

from typing import Any

from smartflow.control.phase_table import PhaseTable


def intersection_edges(net: Any, tables: dict[str, PhaseTable]) -> dict[str, set[str]]:
    """intersection_id (= tls_id, ADR-005) → id các incoming edge có link do TLS điều khiển."""
    out: dict[str, set[str]] = {}
    for tls_id, table in tables.items():
        out[tls_id] = {
            net.getLane(in_lane).getEdge().getID() for links in table.links for in_lane, _ in links
        }
    return out


def upstream_map(net: Any, tables: dict[str, PhaseTable]) -> dict[str, tuple[str, ...]]:
    """X → các intersection Y ≠ X có một incoming edge của X xuất phát từ junction của Y (1 bước)."""
    in_edges = intersection_edges(net, tables)
    nodes = {
        iid: {net.getEdge(e).getToNode().getID() for e in edges} for iid, edges in in_edges.items()
    }
    owner = {node: iid for iid, ns in nodes.items() for node in ns}
    result: dict[str, tuple[str, ...]] = {}
    for iid, edges in in_edges.items():
        ups = {owner.get(net.getEdge(e).getFromNode().getID()) for e in edges}
        result[iid] = tuple(sorted(u for u in ups if u is not None and u != iid))
    return result
