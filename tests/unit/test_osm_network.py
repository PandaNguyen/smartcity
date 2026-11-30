import shutil
from pathlib import Path
from typing import Any

import pytest
import sumolib

from smartflow.control.phase_table import phase_tables_from_net
from smartflow.paths import networks_dir
from smartflow.sim.netbuild import NetworkFiles, build_network
from smartflow.sim.scenario import load_scenario


@pytest.fixture(scope="module")
def osm_files(tmp_path_factory: pytest.TempPathFactory) -> NetworkFiles:
    root = tmp_path_factory.mktemp("networks")
    src = networks_dir() / "osm_badinh"
    dst = root / "osm_badinh"
    dst.mkdir()
    for name in ("network.yaml", "badinh.osm.xml"):
        shutil.copy(src / name, dst / name)
    return build_network("osm_badinh", root=root)


@pytest.fixture(scope="module")
def osm_net(osm_files: NetworkFiles) -> Any:
    return sumolib.net.readNet(str(osm_files.net), withPrograms=True)


def test_osm_has_4_to_9_signalized_intersections(osm_net: Any) -> None:
    tables = phase_tables_from_net(osm_net)
    assert 4 <= len(tables) <= 9
    for table in tables.values():
        assert table.n_phases >= 2, f"{table.tls_id} has a single green phase"


def test_osm_default_programs_have_no_conflicting_priority_greens(osm_net: Any) -> None:
    for table in phase_tables_from_net(osm_net).values():
        for state in table.green_phases:
            g = [i for i, c in enumerate(state) if c == "G"]
            assert not any(table.are_foes(i, j) for i in g for j in g if i < j), table.tls_id


def test_osm_build_hash_includes_input_file(osm_files: NetworkFiles) -> None:
    log = osm_files.build_log.read_text(encoding="utf-8")
    assert "inputs: ['badinh.osm.xml']" in log
    before = osm_files.net.stat().st_mtime_ns
    build_network("osm_badinh", root=osm_files.directory.parent)
    assert osm_files.net.stat().st_mtime_ns == before


def test_osm_scenario_edges_exist(osm_net: Any) -> None:
    cfg = load_scenario("normal_osm")
    assert cfg.network == "osm_badinh" and cfg.duration_s == 3600
    for flow in cfg.demand.base_flows:
        assert osm_net.hasEdge(flow.from_edge) and osm_net.hasEdge(flow.to_edge)


def test_committed_osm_input_is_present() -> None:
    path: Path = networks_dir() / "osm_badinh" / "badinh.osm.xml"
    assert path.stat().st_size > 0
