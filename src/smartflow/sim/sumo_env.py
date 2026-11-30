"""Locate SUMO binaries/tools and load the TraCI backend."""

import os
import shutil
import subprocess
import sys
from functools import cache
from pathlib import Path
from typing import Any, Literal

Backend = Literal["libsumo", "traci"]


@cache
def sumo_home() -> Path:
    """SUMO_HOME env var, else the `eclipse-sumo` package directory."""
    env = os.environ.get("SUMO_HOME")
    if env:
        return Path(env)
    import sumo

    return Path(sumo.SUMO_HOME)


def binary(name: str) -> str:
    suffix = ".exe" if sys.platform == "win32" else ""
    candidate = sumo_home() / "bin" / f"{name}{suffix}"
    if candidate.exists():
        return str(candidate)
    found = shutil.which(name)
    if found is None:
        raise FileNotFoundError(f"SUMO binary not found: {name}")
    return found


def tool(relative: str) -> Path:
    return sumo_home() / "tools" / relative


@cache
def sumo_version() -> str:
    out = subprocess.run([binary("sumo"), "--version"], capture_output=True, text=True, check=True)
    return out.stdout.splitlines()[0].strip()


def load_backend(name: Backend) -> Any:
    """Return the `libsumo` or `traci` module; both expose the same API."""
    if name == "libsumo":
        import libsumo

        return libsumo
    import traci

    return traci
