"""Phase 1b: chạy SUMO trên network OSM và kiểm tra projection lon/lat."""

import math
import xml.etree.ElementTree as ET
from pathlib import Path

import pytest

from smartflow.paths import networks_dir
from smartflow.sim.geo import network_geojson
from smartflow.sim.netbuild import build_network
from smartflow.sim.runner import run
from smartflow.sim.scenario import load_scenario

pytestmark = pytest.mark.integration


def test_junctions_match_osm_coordinates() -> None:
    files = build_network("osm_badinh")
    osm: dict[str, tuple[float, float]] = {}
    for _, el in ET.iterparse(networks_dir() / "osm_badinh" / "badinh.osm.xml"):
        if el.tag == "node":
            osm[el.get("id", "")] = (float(el.get("lon", "0")), float(el.get("lat", "0")))
    errors = []
    for f in network_geojson(files.net)["features"]:
        node_id = f["properties"]["id"]
        if f["geometry"]["type"] == "Point" and node_id in osm:
            lon, lat = f["geometry"]["coordinates"]
            olon, olat = osm[node_id]
            errors.append(
                math.hypot(
                    (lon - olon) * 111_320 * math.cos(math.radians(lat)), (lat - olat) * 110_574
                )
            )
    assert len(errors) >= 20
    assert max(errors) < 1.0  # mét


@pytest.mark.parametrize("controller", ["fixed", "maxpressure"])
def test_short_osm_run(controller: str, tmp_path: Path) -> None:
    cfg = load_scenario("normal_osm", {"duration_s": 300, "warmup_s": 60})
    result = run(cfg, controller, 1, out_root=tmp_path)
    assert result.metrics["inserted"] > 0
    assert result.metrics["valid"]
