import shutil
from pathlib import Path
from typing import Any

import pytest
import sumolib

from smartflow.paths import networks_dir
from smartflow.sim.netbuild import NetworkFiles, build_network


@pytest.fixture(scope="session")
def grid_files(tmp_path_factory: pytest.TempPathFactory) -> NetworkFiles:
    """grid3x3 build vào thư mục tạm (không đụng vào simulation/networks)."""
    root = tmp_path_factory.mktemp("networks")
    (root / "grid3x3").mkdir()
    shutil.copy(networks_dir() / "grid3x3" / "network.yaml", root / "grid3x3" / "network.yaml")
    return build_network("grid3x3", root=root)


@pytest.fixture(scope="session")
def grid_net(grid_files: NetworkFiles) -> Any:
    return sumolib.net.readNet(str(grid_files.net), withPrograms=True)


@pytest.fixture
def fixtures_dir() -> Path:
    return Path(__file__).parent / "fixtures"
