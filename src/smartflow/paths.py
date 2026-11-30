"""Repository paths."""

import os
from pathlib import Path


def project_root() -> Path:
    """Root of the repository (override with SMARTFLOW_ROOT)."""
    env = os.environ.get("SMARTFLOW_ROOT")
    if env:
        return Path(env).resolve()
    return Path(__file__).resolve().parents[2]


def simulation_dir() -> Path:
    return project_root() / "simulation"


def networks_dir() -> Path:
    return simulation_dir() / "networks"


def scenarios_dir() -> Path:
    return simulation_dir() / "scenarios"


def config_dir() -> Path:
    return simulation_dir() / "config"


def runs_dir() -> Path:
    return project_root() / "data" / "runs"


def reports_dir() -> Path:
    return project_root() / "reports"


def datasets_dir() -> Path:
    return project_root() / "data" / "datasets"


def models_dir() -> Path:
    return project_root() / "data" / "models"
