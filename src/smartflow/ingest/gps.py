"""GPS probe (CSV) → map-match về edge SUMO → `edge_obs` theo cửa sổ (ADR-014).

Cột: `timestamp` (ISO 8601 kèm múi giờ), `vehicle_id`, `lat`, `lon`, `speed_mps`; tùy chọn
`heading_deg` (0 = bắc, theo chiều kim đồng hồ) để tách 2 chiều của cùng một con đường.

Map-match: lon/lat → XY bằng phép chiếu của chính mạng SUMO (`simulation.convertGeo`, như `sim/geo.py`,
không cần pyproj), rồi `sumolib.Net.getNeighboringEdges(x, y, max_match_m)`. Không dùng
`simulation.convertRoad` vì hàm này luôn trả về một edge kể cả khi điểm ở xa mạng (đã kiểm chứng).

Mỗi cửa sổ `[k·w, (k+1)·w)` (epoch, w = `gps.window_s`), mỗi edge có ≥ 1 điểm khớp:
`mean_speed` = trung bình tốc độ điểm, `vehicle_count` = số `vehicle_id` khác nhau,
`density_veh_per_km` = vehicle_count / độ dài edge — chỉ là mật độ **xe probe**, thấp hơn mật độ thật.
Edge không có điểm nào thì không phát (thiếu dữ liệu ≠ đường thông thoáng). event_time = cuối cửa sổ.
"""

import csv
import math
from collections import defaultdict
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Protocol

from smartflow.ingest.camera import parse_time
from smartflow.ingest.pipeline import RealBatch
from smartflow.ingest.site import GpsConfig, NetworkIndex
from smartflow.schemas.events import EdgeObsPayload

REQUIRED = ("timestamp", "vehicle_id", "lat", "lon", "speed_mps")


class EdgeMatcher(Protocol):
    def match(self, lon: float, lat: float, heading_deg: float | None) -> str | None: ...


@dataclass
class GpsStats:
    points: int = 0
    unmatched: int = 0


def angle_diff(a: float, b: float) -> float:
    d = abs(a - b) % 360.0
    return min(d, 360.0 - d)


class SumoEdgeMatcher:
    """Matcher dùng libsumo (chỉ để chiếu tọa độ) + sumolib (tìm edge lân cận)."""

    def __init__(self, net: Any, index: NetworkIndex, cfg: GpsConfig, sumo: Any) -> None:
        self.net, self.index, self.cfg, self.sumo = net, index, cfg, sumo

    def match(self, lon: float, lat: float, heading_deg: float | None) -> str | None:
        x, y = self.sumo.simulation.convertGeo(lon, lat, True)
        best: tuple[float, str] | None = None
        for edge, dist in self.net.getNeighboringEdges(x, y, self.cfg.max_match_m):
            eid = edge.getID()
            info = self.index.edges.get(eid)
            if info is None:  # internal edge
                continue
            if (
                heading_deg is not None
                and angle_diff(heading_deg, info.angle_deg) > self.cfg.heading_tolerance_deg
            ):
                continue
            if best is None or (dist, eid) < best:
                best = (dist, eid)
        return None if best is None else best[1]


@contextmanager
def sumo_matcher(net_path: Path, index: NetworkIndex, cfg: GpsConfig) -> Iterator[SumoEdgeMatcher]:
    import sumolib

    from smartflow.sim.sumo_env import load_backend

    net = sumolib.net.readNet(str(net_path))
    ls = load_backend("libsumo")
    ls.start(["sumo", "--net-file", str(net_path), "--end", "1", "--no-step-log", "true"])
    try:
        yield SumoEdgeMatcher(net, index, cfg, ls)
    finally:
        ls.close()


def window_start(ts: datetime, window_s: int) -> datetime:
    epoch = ts.timestamp()
    return datetime.fromtimestamp(math.floor(epoch / window_s) * window_s, tz=UTC)


def gps_batches(
    path: Path,
    matcher: EdgeMatcher,
    index: NetworkIndex,
    cfg: GpsConfig,
    stats: GpsStats | None = None,
) -> list[RealBatch]:
    stats = stats if stats is not None else GpsStats()
    speeds: dict[datetime, dict[str, list[float]]] = defaultdict(lambda: defaultdict(list))
    vehicles: dict[datetime, dict[str, set[str]]] = defaultdict(lambda: defaultdict(set))
    with path.open(encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        missing = [c for c in REQUIRED if c not in (reader.fieldnames or [])]
        if missing:
            raise ValueError(f"{path}: thiếu cột bắt buộc {missing}")
        for row in reader:
            stats.points += 1
            heading = (row.get("heading_deg") or "").strip()
            edge = matcher.match(
                float(row["lon"]), float(row["lat"]), float(heading) if heading else None
            )
            if edge is None:
                stats.unmatched += 1
                continue
            w = window_start(parse_time(row["timestamp"]), cfg.window_s)
            speeds[w][edge].append(float(row["speed_mps"]))
            vehicles[w][edge].add(row["vehicle_id"].strip())
    out: list[RealBatch] = []
    for w in sorted(speeds):
        rows = []
        for edge in sorted(speeds[w]):
            info = index.edges[edge]
            n = len(vehicles[w][edge])
            rows.append(
                EdgeObsPayload(
                    edge_id=edge,
                    mean_speed=sum(speeds[w][edge]) / len(speeds[w][edge]),
                    max_speed=info.max_speed,
                    vehicle_count=n,
                    density_veh_per_km=n / (info.length_m / 1000.0) if info.length_m > 0 else 0.0,
                )
            )
        out.append(RealBatch(w + timedelta(seconds=cfg.window_s), edges=tuple(rows)))
    return out
