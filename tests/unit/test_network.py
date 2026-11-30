import xml.etree.ElementTree as ET
from typing import Any

from smartflow.control.phase_table import phase_tables_from_net
from smartflow.schemas.config import CongestionThresholds
from smartflow.sim.netbuild import NetworkFiles, build_network
from smartflow.sim.observer import build_layouts, congestion_level


def test_grid_has_nine_tls_and_detectors(grid_files: NetworkFiles, grid_net: Any) -> None:
    assert len(grid_net.getTrafficLights()) == 9
    root = ET.parse(grid_files.detectors).getroot()
    e2 = root.findall("laneAreaDetector")
    e1 = root.findall("inductionLoop")
    # 9 nút × 4 approach × 2 làn = 72 incoming lane; E1 stop line + E1 outgoing.
    assert len(e2) == 72
    assert len(e1) == 72 + 72
    for det in e2:
        lane = grid_net.getLane(det.get("lane"))
        length = float(det.get("endPos", "0")) - float(det.get("pos", "0"))
        assert length <= 100.0 + 1e-6
        assert abs(float(det.get("endPos", "0")) - lane.getLength()) < 0.01


def test_build_is_idempotent(grid_files: NetworkFiles) -> None:
    before = grid_files.net.stat().st_mtime_ns
    again = build_network(grid_files.name, root=grid_files.directory.parent)
    assert again.net.stat().st_mtime_ns == before


def test_fake_projection_written(grid_files: NetworkFiles) -> None:
    text = grid_files.net.read_text(encoding="utf-8")
    assert "+proj=tmerc +lat_0=21.0285 +lon_0=105.8542" in text


def test_layout_capacity(grid_net: Any) -> None:
    layouts = build_layouts(grid_net, phase_tables_from_net(grid_net), vehicle_length_m=7.5)
    b1 = layouts["B1"]
    assert sorted(b1.approaches) == ["A1B1", "B0B1", "B2B1", "C1B1"]
    lanes = [grid_net.getLane(lane) for ls in b1.approaches.values() for lane in ls]
    assert b1.storage_capacity_veh == int(
        sum(min(lane.getLength(), 100.0) for lane in lanes) // 7.5
    )


def test_congestion_level_thresholds() -> None:
    th = CongestionThresholds(medium=0.3, high=0.7)
    assert congestion_level(0, 100, th) == "LOW"
    assert congestion_level(30, 100, th) == "MEDIUM"
    assert congestion_level(70, 100, th) == "HIGH"
