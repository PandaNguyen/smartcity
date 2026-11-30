"""Mẫu vị trí xe cho trực quan 3D (§12 Phase 4: "tùy chọn sample ≤ 500 xe", ADR-012).

- Subscribe mỗi xe vừa vào mạng (`simulation.getDepartedIDList`) các biến vị trí, góc, tốc độ, vType,
  edge → mỗi lần lấy mẫu chỉ 1 lời gọi `vehicle.getAllSubscriptionResults()`.
- Quá `max_vehicles`: chọn theo thứ tự CRC32 của id (ổn định giữa các lần lấy mẫu → animation mượt).
- XY → lon/lat bằng phép biến đổi affine khớp 3 điểm `simulation.convertGeo` lúc khởi tạo (sai số không
  đáng kể trên vùng ~1–2 km; tránh 500 lời gọi convertGeo mỗi giây).
- Chỉ đọc state, không đổi mô phỏng; chỉ bật khi publish.
"""

import zlib
from dataclasses import dataclass
from typing import Any

import traci.constants as tc

VEHICLE_VARS = [tc.VAR_POSITION, tc.VAR_ANGLE, tc.VAR_SPEED, tc.VAR_TYPE, tc.VAR_ROAD_ID]


@dataclass(frozen=True, slots=True)
class Affine:
    """lon = a·x + b·y + c ; lat = d·x + e·y + f."""

    a: float
    b: float
    c: float
    d: float
    e: float
    f: float

    @classmethod
    def fit(cls, pts: list[tuple[float, float, float, float]]) -> "Affine":
        """3 điểm (x, y, lon, lat) không thẳng hàng → nghiệm đúng của hệ 3×3 (Cramer)."""
        (x1, y1, lo1, la1), (x2, y2, lo2, la2), (x3, y3, lo3, la3) = pts[:3]
        det = x1 * (y2 - y3) - y1 * (x2 - x3) + (x2 * y3 - x3 * y2)
        if abs(det) < 1e-9:
            raise ValueError("reference points are collinear")

        def solve(v1: float, v2: float, v3: float) -> tuple[float, float, float]:
            a = (v1 * (y2 - y3) - y1 * (v2 - v3) + (v2 * y3 - v3 * y2)) / det
            b = (x1 * (v2 - v3) - v1 * (x2 - x3) + (x2 * v3 - x3 * v2)) / det
            c = (
                x1 * (y2 * v3 - y3 * v2) - y1 * (x2 * v3 - x3 * v2) + v1 * (x2 * y3 - x3 * y2)
            ) / det
            return a, b, c

        a, b, c = solve(lo1, lo2, lo3)
        d, e, f = solve(la1, la2, la3)
        return cls(a, b, c, d, e, f)

    def __call__(self, x: float, y: float) -> tuple[float, float]:
        return self.a * x + self.b * y + self.c, self.d * x + self.e * y + self.f


def geo_affine(conn: Any, bounds: tuple[float, float, float, float]) -> Affine:
    xmin, ymin, xmax, ymax = bounds
    pts = [(xmin, ymin), (xmax, ymin), (xmin, ymax)]
    return Affine.fit([(x, y, *conn.simulation.convertGeo(x, y)) for x, y in pts])


class VehicleSampler:
    def __init__(self, conn: Any, to_geo: Affine, max_vehicles: int = 500) -> None:
        self.conn = conn
        self.to_geo = to_geo
        self.max_vehicles = max_vehicles

    def track(self) -> None:
        """Gọi mỗi step: subscribe xe vừa vào mạng."""
        for vid in self.conn.simulation.getDepartedIDList():
            self.conn.vehicle.subscribe(vid, VEHICLE_VARS)

    def sample(self) -> tuple[int, list[dict[str, Any]]]:
        """(tổng số xe đang chạy, mẫu ≤ max_vehicles)."""
        res = self.conn.vehicle.getAllSubscriptionResults()
        ids = sorted(res, key=lambda v: (zlib.crc32(v.encode()), v))[: self.max_vehicles]
        out: list[dict[str, Any]] = []
        for vid in ids:
            r = res[vid]
            x, y = r[tc.VAR_POSITION]
            lon, lat = self.to_geo(x, y)
            out.append(
                {
                    "id": vid,
                    "lon": round(lon, 7),
                    "lat": round(lat, 7),
                    "angle": round(
                        float(r[tc.VAR_ANGLE]), 1
                    ),  # độ, 0 = bắc, theo chiều kim đồng hồ
                    "speed": round(float(r[tc.VAR_SPEED]), 2),
                    "type": str(r[tc.VAR_TYPE]),
                    "edge": str(r[tc.VAR_ROAD_ID]),
                }
            )
        return len(res), out
