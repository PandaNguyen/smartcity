"""Sinh dữ liệu MẪU TỔNG HỢP (synthetic) cho `smartflow ingest` (ADR-014).

KHÔNG phải dữ liệu thật: chỉ để chạy thử adapter camera/GPS end-to-end khi chưa có nguồn thật.
Số liệu sinh từ bộ sinh ngẫu nhiên có seed, không được dùng làm kết quả trong báo cáo.

    uv run python simulation/tools/gen_ingest_sample.py [--site osm_badinh] [--seed 7]
"""

import argparse
import csv
import math
import random
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import sumolib
from sumolib.geomhelper import positionAtShapeOffset

from smartflow.ingest.site import edge_angle_deg, ingest_dir, load_site
from smartflow.sim.netbuild import build_network
from smartflow.sim.sumo_env import load_backend

START = datetime.fromisoformat("2026-11-27T07:00:00+07:00")
DURATION_S = 900
CAMERA_INTERVAL_S = 30
GPS_INTERVAL_S = 5
GPS_EDGES = ["1565684314", "1572345494", "1571004274", "1203847241", "-885892452#2", "1565684311"]
GPS_VEHICLES_PER_EDGE = 6
OFF_NETWORK_POINTS = 10  # điểm cố ý nằm xa mạng → gps_unmatched


def camera_rows(cameras: list[str], rng: random.Random) -> list[dict[str, object]]:
    rows: list[dict[str, object]] = []
    for t in range(0, DURATION_S, CAMERA_INTERVAL_S):
        peak = 0.5 + 0.5 * math.sin(math.pi * t / DURATION_S)  # tăng rồi giảm trong 15 phút
        for cam in cameras:
            count = max(0, round(rng.gauss(18 * peak + 4, 3)))
            queue = max(0, min(count, round(rng.gauss(10 * peak, 2))))
            speed = max(0.5, rng.gauss(9.0 - 6.0 * peak, 1.0))
            row: dict[str, object] = {
                "timestamp": (START + timedelta(seconds=t)).isoformat(),
                "camera_id": cam,
                "vehicle_count": count,
                "queue_veh": queue,
                "mean_speed_mps": round(speed, 2),
                "occupancy_pct": round(min(100.0, count * 2.5 + rng.uniform(0, 5)), 1),
                "halting": "",  # để trống → adapter dùng queue_veh (minh họa fallback)
                "waiting_time_s": "",
                "throughput": max(0, round(rng.gauss(4 * (1 - peak) + 2, 1))),
            }
            rows.append(row)
    return rows


def gps_rows(net: Any, ls: Any, rng: random.Random) -> list[dict[str, object]]:
    rows: list[dict[str, object]] = []
    vid = 0
    for edge_id in GPS_EDGES:
        edge = net.getEdge(edge_id)
        shape, length = edge.getShape(), edge.getLength()
        heading = edge_angle_deg(shape)
        for _ in range(GPS_VEHICLES_PER_EDGE):
            vid += 1
            t = rng.uniform(0, DURATION_S - 120)
            speed = rng.uniform(3.0, edge.getSpeed())
            pos = 0.0
            while pos < length and t < DURATION_S:
                x, y = positionAtShapeOffset(shape, pos)
                lon, lat = ls.simulation.convertGeo(x + rng.gauss(0, 2), y + rng.gauss(0, 2))
                rows.append(
                    {
                        "timestamp": (START + timedelta(seconds=round(t))).isoformat(),
                        "vehicle_id": f"probe_{vid:03d}",
                        "lat": round(lat, 7),
                        "lon": round(lon, 7),
                        "speed_mps": round(max(0.0, speed + rng.gauss(0, 0.8)), 2),
                        "heading_deg": round((heading + rng.gauss(0, 5)) % 360, 1),
                    }
                )
                pos += speed * GPS_INTERVAL_S
                t += GPS_INTERVAL_S
    _, _, xmax, ymax = net.getBoundary()
    for k in range(OFF_NETWORK_POINTS):
        lon, lat = ls.simulation.convertGeo(xmax + 2000 + 50 * k, ymax + 2000)
        rows.append(
            {
                "timestamp": (START + timedelta(seconds=60 * k)).isoformat(),
                "vehicle_id": "probe_offnet",
                "lat": round(lat, 7),
                "lon": round(lon, 7),
                "speed_mps": 10.0,
                "heading_deg": "",
            }
        )
    rows.sort(key=lambda r: (str(r["timestamp"]), str(r["vehicle_id"])))
    return rows


def write_csv(path: Path, rows: list[dict[str, object]]) -> None:
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--site", default="osm_badinh")
    parser.add_argument("--seed", type=int, default=7)
    args = parser.parse_args()
    site = load_site(args.site)
    rng = random.Random(args.seed)
    out = ingest_dir() / args.site / "sample"
    out.mkdir(parents=True, exist_ok=True)
    write_csv(out / "synthetic_camera_counts.csv", camera_rows(sorted(site.cameras), rng))
    net_path = build_network(site.network).net
    net = sumolib.net.readNet(str(net_path))
    ls = load_backend("libsumo")
    ls.start(["sumo", "--net-file", str(net_path), "--end", "1", "--no-step-log", "true"])
    try:
        write_csv(out / "synthetic_gps_points.csv", gps_rows(net, ls, rng))
    finally:
        ls.close()
    print(f"wrote {out}")


if __name__ == "__main__":
    main()
