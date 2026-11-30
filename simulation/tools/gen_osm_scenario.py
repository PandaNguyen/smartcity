"""Sinh scenario YAML cho network OSM (ADR-006): OD giữa các edge biên, vph theo số làn.

Mỗi edge nguồn phát `vph_per_lane × số làn` veh/h tại k = 1, chia cho các edge đích đi tới được
(bỏ OD quay đầu) theo trọng số số làn của đích.

Dùng: python simulation/tools/gen_osm_scenario.py osm_badinh normal_osm --vph-per-lane 200 --k 0.8 --duration 3600
      python simulation/tools/gen_osm_scenario.py osm_badinh rush_hour_osm --vph-per-lane 200 --profile rush           --max-source-lanes 2 --duration 7200 --warmup 900   (ADR-011)
"""

import argparse
from pathlib import Path
from typing import Any

import sumolib

from smartflow.paths import scenarios_dir
from smartflow.sim.netbuild import build_network


def fringe_edges(net: Any) -> tuple[list[Any], list[Any]]:
    """Edge nguồn: from-node không có edge vào nào khác ngoài chiều ngược. Edge đích: tương tự."""
    sources = [
        e
        for e in net.getEdges()
        if all(i.getFromNode() == e.getToNode() for i in e.getFromNode().getIncoming())
    ]
    sinks = [
        e
        for e in net.getEdges()
        if all(o.getToNode() == e.getFromNode() for o in e.getToNode().getOutgoing())
    ]
    return sorted(sources, key=lambda e: e.getID()), sorted(sinks, key=lambda e: e.getID())


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("network")
    parser.add_argument("scenario_id")
    parser.add_argument("--vph-per-lane", type=float, required=True)
    parser.add_argument("--k", type=float, default=None, help="multiplier hằng (profile const)")
    parser.add_argument(
        "--profile",
        choices=["const", "rush"],
        default="const",
        help="rush = profile của rush_hour grid (0.6→1.0→1.4→1.0→0.7 theo 0/1800/3600/5400/7200 s)",
    )
    parser.add_argument(
        "--max-source-lanes",
        type=int,
        default=None,
        help="ADR-011: số làn tối đa của edge nguồn khi tính budget (Hào Nam 23 m / 5 làn)",
    )
    parser.add_argument("--out", type=Path, default=None, help="ghi YAML ra đường dẫn khác")
    parser.add_argument("--duration", type=float, required=True)
    parser.add_argument("--warmup", type=float, required=True)
    parser.add_argument("--min-vph", type=float, default=5.0, help="bỏ OD nhỏ hơn ngưỡng")
    args = parser.parse_args()

    net = sumolib.net.readNet(str(build_network(args.network).net))
    sources, sinks = fringe_edges(net)
    flows: list[tuple[str, str, float]] = []
    for src in sources:
        dests = []
        for dst in sinks:
            if dst.getFromNode() == src.getToNode() and dst.getToNode() == src.getFromNode():
                continue  # quay đầu
            path, _ = net.getShortestPath(src, dst)
            if path is not None and len(path) >= 2:
                dests.append(dst)
        total_w = sum(d.getLaneNumber() for d in dests)
        lanes = src.getLaneNumber()
        if args.max_source_lanes is not None:
            lanes = min(lanes, args.max_source_lanes)
        budget = args.vph_per_lane * lanes
        for dst in dests:
            vph = round(budget * dst.getLaneNumber() / total_w, 1)
            if vph >= args.min_vph:
                flows.append((src.getID(), dst.getID(), vph))

    if args.profile == "rush":
        profile = [(0, 0.6), (1800, 1.0), (3600, 1.4), (5400, 1.0), (args.duration, 0.7)]
        desc = "profile rush (như rush_hour grid)"
    else:
        if args.k is None:
            parser.error("--k is required with --profile const")
        profile = [(0, args.k), (args.duration, args.k)]
        desc = f"k = {args.k:g} không đổi"
    cap = f", số làn nguồn ≤ {args.max_source_lanes}" if args.max_source_lanes else ""
    lines = [
        f"# Sinh bởi simulation/tools/gen_osm_scenario.py (ADR-006/011): {len(sources)} edge nguồn,",
        f"# {len(sinks)} edge đích, {args.vph_per_lane:g} veh/h/làn tại k = 1{cap}, {desc}.",
        f"scenario_id: {args.scenario_id}",
        f"network: {args.network}",
        'start_clock: "2026-01-05T06:30:00+07:00"',
        f"duration_s: {args.duration:g}",
        f"warmup_s: {args.warmup:g}",
        "step_length_s: 1.0",
        "vehicle_mix: {car: 0.45, motorcycle: 0.40, bus: 0.05, truck: 0.10}",
        "demand:",
        "  profile:",
        *(f"    - {{t: {t:g}, k: {k:g}}}" for t, k in profile),
        "  base_flows:",
        *(f'    - {{from_edge: "{a}", to_edge: "{b}", vph: {v:g}}}' for a, b, v in flows),
        "incidents: []",
        "vms: []",
        "seeds: [1, 2, 3, 4, 5]",
        "",
    ]
    out = args.out or scenarios_dir() / f"{args.scenario_id}.yaml"
    Path(out).write_text("\n".join(lines), encoding="utf-8", newline="\n")
    print(f"{out}: {len(flows)} flows, total {sum(v for *_, v in flows):g} veh/h at k=1")


if __name__ == "__main__":
    main()
