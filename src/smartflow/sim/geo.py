"""Network → GeoJSON (lon/lat) dùng phép chiếu của chính SUMO (`simulation.convertGeo`).

Không cần pyproj (ngoài §11): mở network bằng libsumo rồi chuyển từng điểm shape.
"""

import json
from pathlib import Path
from typing import Any

import sumolib

from smartflow.sim.sumo_env import load_backend


def node_tls(net: Any) -> dict[str, str]:
    """junction id → tls_id điều khiển nó (junction đích của incoming lane có link TLS)."""
    out: dict[str, str] = {}
    for tls in net.getTrafficLights():
        for in_lane, _, _ in tls.getConnections():
            out[in_lane.getEdge().getToNode().getID()] = tls.getID()
    return out


def tls_links(net: Any) -> dict[str, list[str | None]]:
    """tls_id → incoming edge của từng link index (ký tự thứ i của state đèn), cho đèn 3D (ADR-012)."""
    out: dict[str, list[str | None]] = {}
    for tls in net.getTrafficLights():
        conns = tls.getConnections()
        n = max((idx for _, _, idx in conns), default=-1) + 1
        links: list[str | None] = [None] * n
        for in_lane, _, idx in conns:
            links[idx] = in_lane.getEdge().getID()
        out[tls.getID()] = links
    return out


def network_geojson(net_path: Path) -> dict[str, Any]:
    net = sumolib.net.readNet(str(net_path))
    tls_of = node_tls(net)
    ls = load_backend("libsumo")
    ls.start(["sumo", "--net-file", str(net_path), "--end", "1", "--no-step-log", "true"])
    try:

        def geo(x: float, y: float) -> list[float]:
            lon, lat = ls.simulation.convertGeo(x, y)
            return [round(lon, 7), round(lat, 7)]

        features: list[dict[str, Any]] = []
        for edge in net.getEdges():
            if edge.getFunction() == "internal":
                continue
            features.append(
                {
                    "type": "Feature",
                    "geometry": {
                        "type": "LineString",
                        "coordinates": [geo(x, y) for x, y in edge.getShape()],
                    },
                    "properties": {
                        "kind": "edge",
                        "id": edge.getID(),
                        "name": edge.getName(),
                        "lanes": edge.getLaneNumber(),
                        "speed": edge.getSpeed(),
                    },
                }
            )
        for node in net.getNodes():
            features.append(
                {
                    "type": "Feature",
                    "geometry": {"type": "Point", "coordinates": geo(*node.getCoord()[:2])},
                    "properties": {
                        "kind": "intersection" if node.getID() in tls_of else "junction",
                        "id": node.getID(),
                        "type": node.getType(),
                        "tls_id": tls_of.get(node.getID()),
                    },
                }
            )
    finally:
        ls.close()
    return {"type": "FeatureCollection", "features": features, "tls_links": tls_links(net)}


def write_geojson(net_path: Path, out: Path) -> int:
    data = network_geojson(net_path)
    out.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
    return len(data["features"])
