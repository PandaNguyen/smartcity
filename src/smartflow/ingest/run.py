"""Điều phối `smartflow ingest` (ADR-014): đọc nguồn → chuẩn hóa → (dry-run | publish + job Flink)."""

from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from smartflow.ingest.camera import CameraStats, camera_batches
from smartflow.ingest.gps import GpsStats, gps_batches, sumo_matcher
from smartflow.ingest.pipeline import (
    PublishStats,
    RealBatch,
    merge_batches,
    publish_batches,
    real_meta,
)
from smartflow.ingest.site import NetworkIndex, SiteConfig, network_index
from smartflow.log import get_logger

log = get_logger(__name__)


@dataclass
class IngestReport:
    site: str
    network: str
    inputs: dict[str, str] = field(
        default_factory=dict
    )  # nguồn → đường dẫn file, ghi vào runs.config
    camera: CameraStats = field(default_factory=CameraStats)
    gps: GpsStats = field(default_factory=GpsStats)
    batches: list[RealBatch] = field(default_factory=list)
    published: PublishStats | None = None
    stream: dict[str, Any] = field(default_factory=dict)

    def summary(self) -> dict[str, Any]:
        times = [b.event_time for b in self.batches]
        return {
            "site": self.site,
            "network": self.network,
            "camera_rows": self.camera.rows,
            "camera_unknown": dict(self.camera.unknown_camera),
            "camera_fallback": dict(self.camera.fallback),
            "gps_points": self.gps.points,
            "gps_unmatched": self.gps.unmatched,
            "batches": len(self.batches),
            "traffic_obs": sum(len(b.traffic) for b in self.batches),
            "edge_obs": sum(len(b.edges) for b in self.batches),
            "first_event_time": min(times).isoformat() if times else None,
            "last_event_time": max(times).isoformat() if times else None,
        }


def load_index(site: SiteConfig) -> tuple[Path, NetworkIndex]:
    import sumolib
    import yaml

    from smartflow.paths import config_dir
    from smartflow.sim.netbuild import build_network

    net_path = build_network(site.network).net
    defaults = yaml.safe_load((config_dir() / "defaults.yaml").read_text(encoding="utf-8"))
    vehicle_length = float(defaults["observation"]["vehicle_length_m"])
    index = network_index(sumolib.net.readNet(str(net_path)), vehicle_length)
    errors = index.validate(site)
    if errors:
        raise ValueError("site.yaml không khớp mạng:\n  " + "\n  ".join(errors))
    return net_path, index


def collect(site: SiteConfig, camera: Path | None, gps: Path | None) -> IngestReport:
    if camera is None and gps is None:
        raise ValueError("cần ít nhất một nguồn: camera hoặc gps")
    net_path, index = load_index(site)
    inputs = {k: str(v) for k, v in (("camera", camera), ("gps", gps)) if v is not None}
    report = IngestReport(site.site, site.network, inputs)
    streams: list[list[RealBatch]] = []
    if camera is not None:
        streams.append(camera_batches(camera, site, index, report.camera))
    if gps is not None:
        with sumo_matcher(net_path, index, site.gps) as matcher:
            streams.append(gps_batches(gps, matcher, index, site.gps, report.gps))
    report.batches = list(merge_batches(*streams))
    return report


def publish(report: IngestReport, *, speedup: float, stream: bool) -> IngestReport:
    """Đăng ký run (mode = "real") rồi publish; `stream` = bọc trong job Flink riêng (ADR-008)."""
    from smartflow.messaging.producer import EventProducer
    from smartflow.settings import db_url, flink_rest, kafka_bootstrap
    from smartflow.sim.publisher import traffic_partitions
    from smartflow.storage.repository import upsert_run

    started = datetime.now(UTC)
    meta = real_meta(report.site, started)
    run_row: dict[str, Any] = {
        "run_id": meta.run_id,
        "scenario_id": meta.scenario_id,
        "controller": meta.controller,
        "seed": meta.seed,
        "mode": "real",
        "started_at": started,
        "finished_at": None,
        "status": "running",
        "config": {
            "network": report.network,
            "site": report.site,
            "source": "real",
            "inputs": report.inputs,
        },
    }

    def _register(**over: Any) -> None:
        try:
            upsert_run(db_url(), {**run_row, **over})
        except Exception as exc:  # psycopg.Error, OSError: DB không chặn ingest
            log.warning("ingest.register_failed", error=str(exc))

    _register()
    producer = EventProducer(kafka_bootstrap())

    def _send() -> PublishStats:
        stats = publish_batches(
            report.batches, producer, meta, partitions=traffic_partitions(), speedup=speedup
        )
        producer.flush(120)
        return stats

    if stream:
        from smartflow.stream.session import stream_session

        with stream_session(flink_rest(), db_url(), meta.run_id) as session:
            report.published = _send()
            session.expected_rows = report.published.traffic_events
        report.stream = session.summary
    else:
        report.published = _send()
    status = "finished" if producer.errors == 0 else "delivery_errors"
    _register(finished_at=datetime.now(UTC), status=status)
    return report
