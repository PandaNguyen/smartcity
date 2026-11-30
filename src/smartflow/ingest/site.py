"""Cấu hình site dữ liệu thật và chỉ mục mạng SUMO dùng để kiểm tra/chuẩn hóa (ADR-014)."""

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, ConfigDict, Field

from smartflow.paths import simulation_dir
from smartflow.sim.observer import e2_length


class _Model(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")


class CameraBinding(_Model):
    intersection_id: str  # = tls_id trong mạng SUMO
    approach: str  # incoming edge id (cùng quy ước với ApproachObs.approach)


class GpsConfig(_Model):
    window_s: int = Field(default=60, gt=0)  # cửa sổ gộp điểm GPS → 1 edge_obs/edge/cửa sổ
    max_match_m: float = Field(default=20.0, gt=0)  # điểm xa mọi edge hơn ngưỡng → bỏ
    heading_tolerance_deg: float = Field(default=60.0, gt=0, le=180)


class SiteConfig(_Model):
    site: str = Field(pattern=r"^[A-Za-z0-9_\-]+$")
    network: str
    cameras: dict[str, CameraBinding] = {}
    gps: GpsConfig = GpsConfig()


def ingest_dir() -> Path:
    return simulation_dir() / "ingest"


def load_site(name_or_path: str) -> SiteConfig:
    """`name` → `simulation/ingest/<name>/site.yaml`; hoặc đường dẫn YAML trực tiếp."""
    path = Path(name_or_path)
    if path.suffix not in (".yaml", ".yml"):
        path = ingest_dir() / name_or_path / "site.yaml"
    if not path.is_file():
        raise FileNotFoundError(path)
    data = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    return SiteConfig.model_validate(data)


@dataclass(frozen=True, slots=True)
class EdgeInfo:
    length_m: float
    max_speed: float
    angle_deg: float  # hướng đầu → cuối edge, 0 = bắc, theo chiều kim đồng hồ


@dataclass(frozen=True, slots=True)
class NetworkIndex:
    """Thông tin tĩnh của mạng mà adapter cần; dựng từ sumolib, hoặc trực tiếp trong test."""

    approaches: dict[str, frozenset[str]]  # tls_id → incoming edge có link TLS
    capacity_veh: dict[str, int]  # tls_id → storage_capacity_veh (cùng công thức ADR-009)
    edges: dict[str, EdgeInfo]

    def validate(self, site: SiteConfig) -> list[str]:
        """Trả về danh sách lỗi binding camera (rỗng = hợp lệ)."""
        errors: list[str] = []
        for cam, b in sorted(site.cameras.items()):
            if b.intersection_id not in self.approaches:
                errors.append(f"{cam}: intersection {b.intersection_id!r} không có trong mạng")
            elif b.approach not in self.approaches[b.intersection_id]:
                errors.append(
                    f"{cam}: approach {b.approach!r} không phải incoming edge của "
                    f"{b.intersection_id!r}"
                )
        return errors


def edge_angle_deg(shape: list[tuple[float, float]]) -> float:
    import math

    (x0, y0), (x1, y1) = shape[0], shape[-1]
    return math.degrees(math.atan2(x1 - x0, y1 - y0)) % 360.0


def network_index(net: Any, vehicle_length_m: float) -> NetworkIndex:
    """Capacity = Σ E2 length / vehicle_length_m trên các làn vào có link TLS (như `build_layouts`)."""
    approaches: dict[str, set[str]] = {}
    lanes: dict[str, set[str]] = {}
    length: dict[str, float] = {}
    for tls in net.getTrafficLights():
        tid = tls.getID()
        approaches[tid], lanes[tid], length[tid] = set(), set(), 0.0
        for in_lane, _, _ in tls.getConnections():
            approaches[tid].add(in_lane.getEdge().getID())
            if in_lane.getID() not in lanes[tid]:
                lanes[tid].add(in_lane.getID())
                length[tid] += e2_length(in_lane)
    edges = {
        e.getID(): EdgeInfo(e.getLength(), e.getSpeed(), edge_angle_deg(e.getShape()))
        for e in net.getEdges()
        if e.getFunction() != "internal"
    }
    return NetworkIndex(
        approaches={t: frozenset(a) for t, a in approaches.items()},
        capacity_veh={t: int(length[t] // vehicle_length_m) for t in approaches},
        edges=edges,
    )
