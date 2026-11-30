"""Camera đếm xe (CSV) → `traffic_obs` (ADR-014).

Giả định: hệ thống camera đã có sẵn bộ đếm (không làm YOLO, SPEC §1.2), xuất 1 dòng mỗi
(camera, thời điểm). Cột:

| Cột | Bắt buộc | Khi thiếu |
|---|---|---|
| `timestamp` | có | ISO 8601 kèm múi giờ |
| `camera_id` | có | phải có trong `site.yaml` |
| `vehicle_count`, `queue_veh`, `mean_speed_mps` | có | — |
| `halting` | không | = `queue_veh` (hàng chờ = xe đang dừng) |
| `occupancy_pct`, `waiting_time_s` | không | 0.0, đếm vào `fallback` |
| `throughput` | không | 0, đếm vào `fallback` |
"""

import csv
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

from smartflow.ingest.pipeline import RealBatch
from smartflow.ingest.site import NetworkIndex, SiteConfig
from smartflow.schemas.events import TrafficObsPayload

REQUIRED = ("timestamp", "camera_id", "vehicle_count", "queue_veh", "mean_speed_mps")


@dataclass
class CameraStats:
    rows: int = 0
    unknown_camera: Counter[str] = field(default_factory=Counter)
    fallback: Counter[str] = field(default_factory=Counter)  # cột → số dòng dùng giá trị thay thế


def parse_time(value: str) -> datetime:
    ts = datetime.fromisoformat(value.strip())
    if ts.tzinfo is None:
        raise ValueError(f"timestamp {value!r} thiếu múi giờ")
    return ts


def _opt(row: dict[str, str], key: str) -> str | None:
    v = row.get(key)
    return v.strip() if v is not None and v.strip() != "" else None


def camera_batches(
    path: Path, site: SiteConfig, index: NetworkIndex, stats: CameraStats | None = None
) -> list[RealBatch]:
    """Đọc toàn bộ CSV, trả về batch theo `timestamp` tăng dần."""
    stats = stats if stats is not None else CameraStats()
    grouped: dict[datetime, dict[tuple[str, str], TrafficObsPayload]] = defaultdict(dict)
    with path.open(encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        missing = [c for c in REQUIRED if c not in (reader.fieldnames or [])]
        if missing:
            raise ValueError(f"{path}: thiếu cột bắt buộc {missing}")
        for line, row in enumerate(reader, start=2):
            stats.rows += 1
            cam = row["camera_id"].strip()
            binding = site.cameras.get(cam)
            if binding is None:
                stats.unknown_camera[cam] += 1
                continue
            ts = parse_time(row["timestamp"])
            key = (binding.intersection_id, binding.approach)
            if key in grouped[ts]:
                raise ValueError(f"{path}:{line}: trùng {key} tại {ts.isoformat()}")
            queue = int(row["queue_veh"])
            values: dict[str, str | None] = {
                k: _opt(row, k)
                for k in ("halting", "occupancy_pct", "waiting_time_s", "throughput")
            }
            for k, v in values.items():
                if v is None:
                    stats.fallback[k] += 1
            grouped[ts][key] = TrafficObsPayload(
                intersection_id=binding.intersection_id,
                tls_id=binding.intersection_id,
                approach=binding.approach,
                vehicle_count=int(row["vehicle_count"]),
                queue_veh=queue,
                halting=int(values["halting"]) if values["halting"] is not None else queue,
                mean_speed=float(row["mean_speed_mps"]),
                occupancy=float(values["occupancy_pct"] or 0.0),
                waiting_time_s=float(values["waiting_time_s"] or 0.0),
                throughput=int(values["throughput"] or 0),
                storage_capacity_veh=index.capacity_veh[binding.intersection_id],
            )
    return [
        RealBatch(ts, traffic=tuple(grouped[ts][k] for k in sorted(grouped[ts])))
        for ts in sorted(grouped)
    ]
