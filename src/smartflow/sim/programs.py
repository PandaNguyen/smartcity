"""Additional file chứa program `webster` / `actuated` cho mọi TLS (§6.3, ADR-005)."""

import itertools
import xml.etree.ElementTree as ET
from collections import defaultdict
from pathlib import Path
from typing import Any

from smartflow.control.controllers.webster import WebsterPlan, critical_flow_ratios, webster_plan
from smartflow.control.phase_table import PhaseTable
from smartflow.control.program import ProgramPhase, cyclic_program
from smartflow.schemas.config import ScenarioConfig
from smartflow.sim.demand import peak_k


def flow_routes(routes_path: Path) -> dict[str, tuple[str, ...]]:
    """Base-flow index (`f<i>_<j>` → `<i>`) → edges, đọc từ output của duarouter."""
    routes: dict[str, tuple[str, ...]] = {}
    for _, el in ET.iterparse(routes_path):
        if el.tag not in ("vehicle", "flow"):
            continue
        base = el.get("id", "").split("_", 1)[0]
        route = el.find("route")
        if base not in routes and route is not None:
            routes[base] = tuple(route.get("edges", "").split())
        el.clear()
    return routes


def peak_movement_flows(
    cfg: ScenarioConfig, net: Any, routes_path: Path, tables: dict[str, PhaseTable]
) -> dict[str, dict[tuple[str, str], float]]:
    """TLS → (in_lane, out_lane) → flow pcu/h tại demand peak. Flow edge→edge chia đều cho các link."""
    k = peak_k(cfg.demand.profile, cfg.duration_s)
    pcu = sum(share * cfg.webster.pcu[v] for v, share in cfg.vehicle_mix.items())
    edge_flow: dict[tuple[str, str], float] = defaultdict(float)
    routes = flow_routes(routes_path)
    for i, flow in enumerate(cfg.demand.base_flows):
        edges = routes.get(f"f{i}")
        if edges is None:
            continue
        for a, b in itertools.pairwise(edges):
            edge_flow[(a, b)] += flow.vph * k * pcu

    out: dict[str, dict[tuple[str, str], float]] = {}
    for tls_id, table in tables.items():
        movements = [m for links in table.links for m in links]
        by_edge: dict[tuple[str, str], list[tuple[str, str]]] = defaultdict(list)
        for m in movements:
            by_edge[
                (net.getLane(m[0]).getEdge().getID(), net.getLane(m[1]).getEdge().getID())
            ].append(m)
        flows: dict[tuple[str, str], float] = {}
        for edge_pair, ms in by_edge.items():
            for m in ms:
                flows[m] = edge_flow.get(edge_pair, 0.0) / len(ms)
        out[tls_id] = flows
    return out


def _write_programs(
    path: Path, programs: dict[str, tuple[str, list[ProgramPhase]]], program_id: str
) -> None:
    root = ET.Element("additional")
    for tls_id, (tl_type, phases) in programs.items():
        logic = ET.SubElement(
            root, "tlLogic", id=tls_id, type=tl_type, programID=program_id, offset="0"
        )
        for ph in phases:
            attrs = {"duration": f"{ph.duration:g}", "state": ph.state}
            if ph.min_dur is not None:
                attrs["minDur"] = f"{ph.min_dur:g}"
            if ph.max_dur is not None:
                attrs["maxDur"] = f"{ph.max_dur:g}"
            ET.SubElement(logic, "phase", attrs)
    ET.indent(root)
    ET.ElementTree(root).write(path, encoding="UTF-8", xml_declaration=True)


def write_webster(
    cfg: ScenarioConfig, net: Any, routes_path: Path, tables: dict[str, PhaseTable], path: Path
) -> dict[str, WebsterPlan]:
    flows = peak_movement_flows(cfg, net, routes_path, tables)
    plans: dict[str, WebsterPlan] = {}
    programs: dict[str, tuple[str, list[ProgramPhase]]] = {}
    for tls_id, table in tables.items():
        ratios = critical_flow_ratios(
            table, flows[tls_id], cfg.webster.saturation_flow_pcu_per_lane_h
        )
        plan = webster_plan(ratios, cfg.webster, cfg.control.timing)
        plans[tls_id] = plan
        programs[tls_id] = ("static", cyclic_program(table, plan.greens_s, cfg.control.timing))
    _write_programs(path, programs, "webster")
    return plans


def write_actuated(cfg: ScenarioConfig, tables: dict[str, PhaseTable], path: Path) -> None:
    timing = cfg.control.timing
    programs = {
        tls_id: (
            "actuated",
            cyclic_program(table, [timing.min_green_s] * table.n_phases, timing, actuated=True),
        )
        for tls_id, table in tables.items()
    }
    _write_programs(path, programs, "actuated")
