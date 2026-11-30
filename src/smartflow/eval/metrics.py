"""Per-run metrics (§13) từ `tripinfo.xml`, `statistics.xml`, `obs.parquet`."""

import hashlib
import xml.etree.ElementTree as ET
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

import polars as pl

ROOT_TAG = b"<tripinfos"


def tripinfo_digest(path: Path) -> str:
    """SHA-256 từ thẻ gốc `<tripinfos` trở đi; bỏ comment header có timestamp/đường dẫn (ADR-005)."""
    data = path.read_bytes()
    start = data.find(ROOT_TAG)
    if start < 0:
        raise ValueError(f"{path}: no <tripinfos> root element")
    return hashlib.sha256(data[start:]).hexdigest()


@dataclass(frozen=True, slots=True)
class RunMetrics:
    trips: int  # trip arrived, depart ≥ warmup
    mean_waiting_time_s: float
    mean_time_loss_s: float
    mean_travel_time_s: float
    throughput: int  # trip arrived trong [warmup, duration]
    mean_depart_delay_s: float  # mọi xe depart ≥ warmup, kể cả chưa tới đích
    unfinished: int  # xe còn trong mạng lúc kết thúc (depart ≥ warmup)
    loaded: int
    inserted: int
    waiting_to_insert: int  # xe chưa vào được mạng lúc kết thúc
    teleports: int
    teleport_ratio: float  # teleports / inserted
    mean_queue_veh: float  # trung bình theo (thời điểm ≥ warmup, intersection) của Σ queue_veh
    valid: bool

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _mean(values: list[float]) -> float:
    return sum(values) / len(values) if values else float("nan")


def parse_tripinfo(path: Path, warmup_s: float, duration_s: float) -> dict[str, Any]:
    waiting: list[float] = []
    time_loss: list[float] = []
    travel: list[float] = []
    depart_delay: list[float] = []
    unfinished = 0
    throughput = 0
    for _, el in ET.iterparse(path):
        if el.tag != "tripinfo":
            continue
        depart = float(el.get("depart", "-1"))
        arrival = float(el.get("arrival", "-1"))
        arrived = arrival >= 0
        if arrived and warmup_s <= arrival <= duration_s:
            throughput += 1
        if depart >= warmup_s:
            depart_delay.append(float(el.get("departDelay", "0")))
            if arrived:
                waiting.append(float(el.get("waitingTime", "0")))
                time_loss.append(float(el.get("timeLoss", "0")))
                travel.append(float(el.get("duration", "0")))
            else:
                unfinished += 1
        el.clear()
    return {
        "trips": len(travel),
        "mean_waiting_time_s": _mean(waiting),
        "mean_time_loss_s": _mean(time_loss),
        "mean_travel_time_s": _mean(travel),
        "throughput": throughput,
        "mean_depart_delay_s": _mean(depart_delay),
        "unfinished": unfinished,
    }


def parse_statistics(path: Path) -> dict[str, int]:
    root = ET.parse(path).getroot()
    vehicles = root.find("vehicles")
    teleports = root.find("teleports")
    if vehicles is None or teleports is None:
        raise ValueError(f"{path}: missing <vehicles> or <teleports>")
    return {
        "loaded": int(vehicles.get("loaded", "0")),
        "inserted": int(vehicles.get("inserted", "0")),
        "waiting_to_insert": int(vehicles.get("waiting", "0")),
        "teleports": int(teleports.get("total", "0")),
    }


def mean_queue(obs_path: Path, warmup_s: float) -> float:
    df = pl.read_parquet(obs_path, columns=["sim_time", "intersection_id", "queue_veh"])
    per_inter = (
        df.filter(pl.col("sim_time") >= warmup_s)
        .group_by("sim_time", "intersection_id")
        .agg(pl.col("queue_veh").sum())
    )
    value = per_inter["queue_veh"].mean()
    return float(value) if isinstance(value, int | float) else float("nan")


def compute_run_metrics(
    run_dir: Path, warmup_s: float, duration_s: float, max_teleport_ratio: float
) -> RunMetrics:
    trips = parse_tripinfo(run_dir / "tripinfo.xml", warmup_s, duration_s)
    stats = parse_statistics(run_dir / "statistics.xml")
    inserted = stats["inserted"]
    ratio = stats["teleports"] / inserted if inserted > 0 else 0.0
    return RunMetrics(
        **trips,
        **stats,
        teleport_ratio=ratio,
        mean_queue_veh=mean_queue(run_dir / "obs.parquet", warmup_s),
        valid=ratio <= max_teleport_ratio,
    )
