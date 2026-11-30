"""Build a SUMO network from `simulation/networks/<name>/network.yaml` (§4.1).

Idempotent: bỏ qua nếu input (config + version SUMO) không đổi, trừ khi `force=True`.
Mọi lệnh đã chạy được ghi vào `build.log`.
"""

import hashlib
import json
import math
import re
import subprocess
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

import sumolib
import yaml
from pydantic import BaseModel, ConfigDict

from smartflow.paths import networks_dir
from smartflow.sim.detectors import write_detectors
from smartflow.sim.sumo_env import binary, sumo_version


class GeoAnchor(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")
    lat: float
    lon: float


class NetworkSpec(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")
    name: str
    generator: Literal["netgenerate", "netconvert"]
    args: tuple[str, ...]
    inputs: tuple[str, ...] = ()  # file input (vd. .osm.xml) trong thư mục network, đưa vào hash
    geo_anchor: GeoAnchor | None = None
    source: dict[str, str] | None = None  # thông tin nguồn dữ liệu, chỉ để ghi lại


@dataclass(frozen=True, slots=True)
class NetworkFiles:
    directory: Path

    @property
    def name(self) -> str:
        return self.directory.name

    @property
    def net(self) -> Path:
        return self.directory / f"{self.name}.net.xml"

    @property
    def detectors(self) -> Path:
        return self.directory / "detectors.add.xml"

    @property
    def build_log(self) -> Path:
        return self.directory / "build.log"

    @property
    def spec(self) -> Path:
        return self.directory / "network.yaml"


def network_files(name: str, root: Path | None = None) -> NetworkFiles:
    return NetworkFiles((root or networks_dir()) / name)


def load_network_spec(files: NetworkFiles) -> NetworkSpec:
    return NetworkSpec.model_validate(yaml.safe_load(files.spec.read_text(encoding="utf-8")))


def _input_hash(spec: NetworkSpec, files: NetworkFiles) -> str:
    inputs = {
        name: hashlib.sha256((files.directory / name).read_bytes()).hexdigest()
        for name in spec.inputs
    }
    payload = json.dumps(
        {"spec": spec.model_dump(mode="json"), "inputs": inputs, "sumo": sumo_version()},
        sort_keys=True,
    )
    return hashlib.sha256(payload.encode()).hexdigest()


def _logged_hash(files: NetworkFiles) -> str | None:
    if not files.build_log.exists():
        return None
    match = re.search(r"^input_hash: (\w+)$", files.build_log.read_text(encoding="utf-8"), re.M)
    return match.group(1) if match else None


_LOCATION_RE = re.compile(r"<location [^>]*/>")


def apply_fake_projection(net_path: Path, anchor: GeoAnchor) -> None:
    """Replace `<location>` with a tmerc projection centred on the network (ADR-005)."""
    text = net_path.read_text(encoding="utf-8")
    match = _LOCATION_RE.search(text)
    if match is None:
        raise ValueError(f"{net_path}: no <location> element")
    boundary = re.search(r'convBoundary="([^"]+)"', match.group(0))
    if boundary is None:
        raise ValueError(f"{net_path}: <location> has no convBoundary")
    xmin, ymin, xmax, ymax = (float(v) for v in boundary.group(1).split(","))
    cx, cy = (xmin + xmax) / 2, (ymin + ymax) / 2
    # Biên lon/lat xấp xỉ (chỉ mang tính thông tin); phép chiếu thật do projParameter quyết định.
    m_per_deg_lat = 110_574.0
    m_per_deg_lon = 111_320.0 * math.cos(math.radians(anchor.lat))
    lon0 = anchor.lon + (xmin - cx) / m_per_deg_lon
    lon1 = anchor.lon + (xmax - cx) / m_per_deg_lon
    lat0 = anchor.lat + (ymin - cy) / m_per_deg_lat
    lat1 = anchor.lat + (ymax - cy) / m_per_deg_lat
    proj = (
        f"+proj=tmerc +lat_0={anchor.lat} +lon_0={anchor.lon} +k=1 +x_0=0 +y_0=0 "
        "+ellps=WGS84 +datum=WGS84 +units=m +no_defs"
    )
    location = (
        f'<location netOffset="{cx:.2f},{cy:.2f}" '
        f'convBoundary="{xmin:.2f},{ymin:.2f},{xmax:.2f},{ymax:.2f}" '
        f'origBoundary="{lon0:.6f},{lat0:.6f},{lon1:.6f},{lat1:.6f}" '
        f'projParameter="{proj}"/>'
    )
    net_path.write_text(text[: match.start()] + location + text[match.end() :], encoding="utf-8")


def build_network(name: str, *, force: bool = False, root: Path | None = None) -> NetworkFiles:
    files = network_files(name, root)
    spec = load_network_spec(files)
    if spec.name != name:
        raise ValueError(f"{files.spec}: name {spec.name!r} != directory {name!r}")
    digest = _input_hash(spec, files)
    if (
        not force
        and files.net.exists()
        and files.detectors.exists()
        and _logged_hash(files) == digest
    ):
        return files

    cmd = [binary(spec.generator), *spec.args, "--output-file", files.net.name]
    proc = subprocess.run(cmd, cwd=files.directory, capture_output=True, text=True)
    if proc.returncode != 0:
        raise RuntimeError(f"{spec.generator} failed:\n{proc.stdout}\n{proc.stderr}")
    if spec.geo_anchor is not None:
        apply_fake_projection(files.net, spec.geo_anchor)
    net = sumolib.net.readNet(str(files.net), withPrograms=True)
    n_detectors = write_detectors(net, files.detectors)
    warnings = [line for line in (proc.stdout + proc.stderr).splitlines() if line.strip()]

    files.build_log.write_text(
        "\n".join(
            [
                f"built_at: {datetime.now(UTC).isoformat()}",
                f"sumo: {sumo_version()}",
                f"input_hash: {digest}",
                f"command: {subprocess.list2cmdline(cmd)}",
                f"inputs: {list(spec.inputs)}",
                f"source: {spec.source}",
                f"fake_projection: {spec.geo_anchor.model_dump() if spec.geo_anchor else None}",
                f"tls: {len(net.getTrafficLights())}",
                f"detectors: {n_detectors}",
                f"generator_output_lines: {len(warnings)}",
                *(f"  {line}" for line in warnings),
                "",
            ]
        ),
        encoding="utf-8",
    )
    return files
