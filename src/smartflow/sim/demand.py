"""Demand → `.rou.xml` (§4.4): flow theo interval với `k` piecewise-linear, route bằng `duarouter --seed`."""

import itertools
import subprocess
import xml.etree.ElementTree as ET
from collections.abc import Sequence
from pathlib import Path

from smartflow.schemas.config import ProfilePoint, ScenarioConfig
from smartflow.sim.sumo_env import binary

VCLASS = {"car": "passenger", "motorcycle": "motorcycle", "bus": "bus", "truck": "truck"}
VTYPE_DIST_ID = "mix"


def profile_k(profile: Sequence[ProfilePoint], t: float) -> float:
    """Multiplier tại `t`, nội suy tuyến tính, giữ hằng ngoài khoảng định nghĩa."""
    if t <= profile[0].t:
        return profile[0].k
    for a, b in itertools.pairwise(profile):
        if t <= b.t:
            return a.k + (b.k - a.k) * (t - a.t) / (b.t - a.t)
    return profile[-1].k


def mean_k(profile: Sequence[ProfilePoint], start: float, end: float) -> float:
    """Trung bình chính xác của `k` trên [start, end] (tích phân hình thang qua các breakpoint)."""
    if end <= start:
        raise ValueError("end must be > start")
    points = sorted({start, end, *(p.t for p in profile if start < p.t < end)})
    area = sum(
        (b - a) * (profile_k(profile, a) + profile_k(profile, b)) / 2
        for a, b in itertools.pairwise(points)
    )
    return area / (end - start)


def peak_k(profile: Sequence[ProfilePoint], duration: float) -> float:
    candidates = [0.0, duration, *(p.t for p in profile if 0 < p.t < duration)]
    return max(profile_k(profile, t) for t in candidates)


def intervals(duration: float, interval: float) -> list[tuple[float, float]]:
    out: list[tuple[float, float]] = []
    t = 0.0
    while t < duration - 1e-9:
        out.append((t, min(t + interval, duration)))
        t += interval
    return out


def write_flows(cfg: ScenarioConfig, path: Path) -> int:
    root = ET.Element("routes")
    dist = ET.SubElement(root, "vTypeDistribution", id=VTYPE_DIST_ID)
    for vtype, share in cfg.vehicle_mix.items():
        if share > 0:
            ET.SubElement(dist, "vType", id=vtype, vClass=VCLASS[vtype], probability=f"{share:g}")
    n = 0
    flows: list[tuple[float, ET.Element]] = []
    for i, flow in enumerate(cfg.demand.base_flows):
        for j, (begin, end) in enumerate(intervals(cfg.duration_s, cfg.demand.interval_s)):
            prob = flow.vph * mean_k(cfg.demand.profile, begin, end) / 3600.0
            if prob <= 0:
                continue
            if prob > 1:
                raise ValueError(f"flow {flow} exceeds 3600 veh/h in interval {j}")
            el = ET.Element(
                "flow",
                id=f"f{i}_{j}",
                type=VTYPE_DIST_ID,
                begin=f"{begin:g}",
                end=f"{end:g}",
                probability=f"{prob:.6f}",
                attrib={"from": flow.from_edge, "to": flow.to_edge},
                departLane="best",
                departSpeed="max",
            )
            flows.append((begin, el))
            n += 1
    # SUMO yêu cầu flow sắp theo thời điểm bắt đầu.
    for _, el in sorted(flows, key=lambda x: x[0]):
        root.append(el)
    ET.indent(root)
    ET.ElementTree(root).write(path, encoding="UTF-8", xml_declaration=True)
    return n


def build_routes(cfg: ScenarioConfig, net_path: Path, seed: int, out_dir: Path) -> Path:
    flows_path = out_dir / "flows.xml"
    routes_path = out_dir / "routes.rou.xml"
    write_flows(cfg, flows_path)
    cmd = [
        binary("duarouter"),
        "--net-file", str(net_path),
        "--route-files", str(flows_path),
        "--output-file", str(routes_path),
        "--seed", str(seed),
        "--begin", "0",
        "--end", f"{cfg.duration_s:g}",
        "--no-step-log",
        "--log", str(out_dir / "duarouter.log"),
    ]  # fmt: skip
    proc = subprocess.run(cmd, capture_output=True, text=True)
    if proc.returncode != 0:
        raise RuntimeError(f"duarouter failed:\n{proc.stdout}\n{proc.stderr}")
    return routes_path
