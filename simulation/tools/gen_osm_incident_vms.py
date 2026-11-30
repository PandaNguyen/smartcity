"""ADR-011: sinh `incident_osm` và `vms_test_osm` từ `rush_hour_osm` theo quy tắc cố định.

- Incident: làn phải (`_0`) của approach (≥ 2 làn) có queue trung bình lớn nhất sau warm-up trong các
  run `fixed` của `rush_hour_osm` (không dùng kết quả maxpressure/VMS). Đóng 2400–3600 s như `incident`.
- VMS: 2 edge nguồn có tổng vph lớn nhất của các base flow có route (duarouter, seed của run tham chiếu)
  đi qua edge bị đóng; downstream = các intersection có approach nằm trên các route đó, sau edge VMS.

Dùng: python simulation/tools/gen_osm_incident_vms.py --runs <dir chứa run fixed> --routes <routes.rou.xml>
"""

import argparse
from collections import defaultdict
from pathlib import Path

import polars as pl
import sumolib
import yaml

from smartflow.control.phase_table import phase_tables_from_net
from smartflow.paths import scenarios_dir
from smartflow.sim.netbuild import build_network
from smartflow.sim.observer import build_layouts
from smartflow.sim.programs import flow_routes


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--runs", type=Path, nargs="+", required=True, help="thư mục run fixed")
    ap.add_argument(
        "--routes", type=Path, required=True, help="routes.rou.xml của 1 run tham chiếu"
    )
    ap.add_argument("--base", default="rush_hour_osm")
    args = ap.parse_args()

    base_path = scenarios_dir() / f"{args.base}.yaml"
    base_text = base_path.read_text(encoding="utf-8")
    base = yaml.safe_load(base_text)
    net = sumolib.net.readNet(str(build_network(base["network"]).net), withPrograms=True)
    layouts = build_layouts(net, phase_tables_from_net(net), 7.5)
    owner = {e: iid for iid, lay in layouts.items() for e in lay.approaches}

    obs = pl.concat([pl.read_parquet(d / "obs.parquet") for d in args.runs])
    q = (
        obs.filter(pl.col("sim_time") >= base["warmup_s"])
        .group_by("approach")
        .agg(pl.col("queue_veh").mean().alias("q"))
        .sort("q", descending=True)
    )
    edge = next(e for e in q["approach"] if net.getEdge(e).getLaneNumber() >= 2)
    lane = f"{edge}_0"

    routes = flow_routes(args.routes)
    vph_by_src: dict[str, float] = defaultdict(float)
    route_by_src: dict[str, list[tuple[str, ...]]] = defaultdict(list)
    for i, flow in enumerate(base["demand"]["base_flows"]):
        r = routes.get(f"f{i}")
        if r and edge in r:
            vph_by_src[flow["from_edge"]] += flow["vph"]
            route_by_src[flow["from_edge"]].append(r)
    vms_edges = sorted(vph_by_src, key=lambda s: (-vph_by_src[s], s))[:2]
    signs = []
    for n, src in enumerate(vms_edges, 1):
        down: list[str] = []
        for r in route_by_src[src]:
            for e in r[1:]:
                if e in owner and owner[e] not in down:
                    down.append(owner[e])
        signs.append({"vms_id": f"VMS_OSM{n}", "edge": src, "downstream": down})
        print(
            f"VMS_OSM{n}: {src} ({net.getEdge(src).getName()}), {vph_by_src[src]:g} veh/h → {down}"
        )
    print(f"incident lane: {lane} ({net.getEdge(edge).getName()}) → {owner[edge]}")

    incident = (
        f'  - {{lane: "{lane}", start_s: 2400, end_s: 3600, action: close}}   # setDisallowed all'
    )
    head = f"# ADR-011: như {args.base} + đóng làn {lane} ({net.getEdge(edge).getName()}) 2400–3600 s.\n"
    inc_text = base_text.replace(f"scenario_id: {args.base}", "scenario_id: incident_osm")
    inc_text = inc_text.replace("incidents: []", "incidents:\n" + incident)
    (scenarios_dir() / "incident_osm.yaml").write_text(
        head + inc_text, encoding="utf-8", newline="\n"
    )

    vms_lines = "vms:\n" + "\n".join(
        f'  - {{vms_id: {s["vms_id"]}, edge: "{s["edge"]}", downstream: [{", ".join(s["downstream"])}]}}'
        for s in signs
    )
    vms_text = inc_text.replace("scenario_id: incident_osm", "scenario_id: vms_test_osm")
    vms_text = vms_text.replace("vms: []", vms_lines)
    head_v = (
        f"# ADR-011: như incident_osm + {len(signs)} VMS trên edge nguồn có nhiều lưu lượng nhất đi qua "
        f"{edge}.\n"
    )
    (scenarios_dir() / "vms_test_osm.yaml").write_text(
        head_v + head + vms_text, encoding="utf-8", newline="\n"
    )


if __name__ == "__main__":
    main()
