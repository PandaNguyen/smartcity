"""ADR-014: map-match GPS trên mạng osm_badinh thật + dry-run với dữ liệu mẫu tổng hợp."""

from pathlib import Path

import pytest
import sumolib
from sumolib.geomhelper import positionAtShapeOffset  # type: ignore[import-untyped]

from smartflow.ingest.gps import sumo_matcher
from smartflow.ingest.run import collect, load_index
from smartflow.ingest.site import ingest_dir, load_site

pytestmark = pytest.mark.integration

EDGE = "1565684314"  # Phố Trịnh Hoài Đức, 290 m (approach của GS_104834753)


def test_sumo_matcher_uses_distance_and_heading() -> None:
    site = load_site("osm_badinh")
    net_path, index = load_index(site)
    net = sumolib.net.readNet(str(net_path))
    edge = net.getEdge(EDGE)
    x, y = positionAtShapeOffset(edge.getShape(), edge.getLength() / 2)
    heading = index.edges[EDGE].angle_deg
    with sumo_matcher(net_path, index, site.gps) as m:
        lon, lat = m.sumo.simulation.convertGeo(x, y)
        assert m.match(lon, lat, heading) == EDGE
        reverse = m.match(lon, lat, (heading + 180) % 360)
        assert reverse != EDGE
        far_lon, far_lat = m.sumo.simulation.convertGeo(x + 5000, y + 5000)
        assert m.match(far_lon, far_lat, None) is None


def test_dry_run_on_bundled_synthetic_sample() -> None:
    sample: Path = ingest_dir() / "osm_badinh" / "sample"
    report = collect(
        load_site("osm_badinh"),
        sample / "synthetic_camera_counts.csv",
        sample / "synthetic_gps_points.csv",
    )
    s = report.summary()
    assert s["camera_unknown"] == {}
    assert s["traffic_obs"] == s["camera_rows"] > 0
    assert s["edge_obs"] > 0
    assert s["gps_unmatched"] >= 10  # generator đặt 10 điểm ngoài mạng
    times = [b.event_time for b in report.batches]
    assert times == sorted(times)
