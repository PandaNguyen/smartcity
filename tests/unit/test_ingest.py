"""ADR-014: adapter dữ liệu thật (camera, GPS) → traffic_obs / edge_obs."""

import json
import uuid
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest

from smartflow.ingest.camera import CameraStats, camera_batches
from smartflow.ingest.gps import GpsStats, angle_diff, gps_batches, window_start
from smartflow.ingest.pipeline import RealBatch, merge_batches, publish_batches, real_meta
from smartflow.ingest.site import (
    CameraBinding,
    EdgeInfo,
    GpsConfig,
    NetworkIndex,
    SiteConfig,
    edge_angle_deg,
    load_site,
)
from smartflow.messaging import topics
from smartflow.schemas.events import EdgeObsPayload, EventEnvelope, TrafficObsPayload

ICT = timezone(timedelta(hours=7))
T0 = datetime(2026, 11, 27, 7, 0, tzinfo=ICT)

INDEX = NetworkIndex(
    approaches={"J1": frozenset({"eN", "eS"}), "J2": frozenset({"eW"})},
    capacity_veh={"J1": 40, "J2": 13},
    edges={
        "eN": EdgeInfo(200.0, 13.89, 180.0),
        "eS": EdgeInfo(100.0, 13.89, 0.0),
        "eW": EdgeInfo(50.0, 16.67, 90.0),
    },
)
SITE = SiteConfig(
    site="test",
    network="net",
    cameras={
        "c1": CameraBinding(intersection_id="J1", approach="eN"),
        "c2": CameraBinding(intersection_id="J1", approach="eS"),
    },
)


def _csv(path: Path, header: str, *rows: str) -> Path:
    path.write_text("\n".join([header, *rows]) + "\n", encoding="utf-8")
    return path


# ---------------------------------------------------------------- site


def test_validate_reports_unknown_intersection_and_approach() -> None:
    bad = SiteConfig(
        site="x",
        network="net",
        cameras={
            "a": CameraBinding(intersection_id="J9", approach="eN"),
            "b": CameraBinding(intersection_id="J2", approach="eN"),
            "ok": CameraBinding(intersection_id="J2", approach="eW"),
        },
    )
    errors = INDEX.validate(bad)
    assert len(errors) == 2
    assert errors[0].startswith("a:") and "J9" in errors[0]
    assert errors[1].startswith("b:") and "eN" in errors[1]


def test_site_rejects_unknown_keys_and_bad_name(tmp_path: Path) -> None:
    p = tmp_path / "s.yaml"
    p.write_text("site: ok\nnetwork: n\nextra: 1\n", encoding="utf-8")
    with pytest.raises(ValueError):
        load_site(str(p))
    p.write_text("site: 'bad name'\nnetwork: n\n", encoding="utf-8")
    with pytest.raises(ValueError):
        load_site(str(p))


def test_bundled_site_yaml_loads() -> None:
    site = load_site("osm_badinh")
    assert site.network == "osm_badinh" and site.cameras


def test_edge_angle_navigation_convention() -> None:
    assert edge_angle_deg([(0, 0), (0, 10)]) == pytest.approx(0.0)  # bắc
    assert edge_angle_deg([(0, 0), (10, 0)]) == pytest.approx(90.0)  # đông
    assert edge_angle_deg([(0, 0), (0, -10)]) == pytest.approx(180.0)
    assert angle_diff(350, 10) == pytest.approx(20.0)


# ---------------------------------------------------------------- camera

CAM_HEADER = "timestamp,camera_id,vehicle_count,queue_veh,mean_speed_mps,halting,throughput"


def test_camera_rows_become_traffic_obs_grouped_by_time(tmp_path: Path) -> None:
    path = _csv(
        tmp_path / "c.csv",
        CAM_HEADER,
        "2026-11-27T07:00:30+07:00,c1,10,4,5.5,3,2",
        "2026-11-27T07:00:00+07:00,c2,8,2,7.0,,1",
        "2026-11-27T07:00:00+07:00,c1,9,5,4.0,5,0",
        "2026-11-27T07:00:00+07:00,ghost,1,1,1.0,1,1",
    )
    stats = CameraStats()
    batches = camera_batches(path, SITE, INDEX, stats)
    assert [b.event_time for b in batches] == [T0, T0 + timedelta(seconds=30)]
    first = batches[0].traffic
    assert [t.approach for t in first] == ["eN", "eS"]  # sắp theo (intersection, approach)
    assert first[0] == TrafficObsPayload(
        intersection_id="J1",
        tls_id="J1",
        approach="eN",
        vehicle_count=9,
        queue_veh=5,
        halting=5,
        mean_speed=4.0,
        occupancy=0.0,
        waiting_time_s=0.0,
        throughput=0,
        storage_capacity_veh=40,
    )
    assert first[1].halting == 2  # trống → = queue_veh
    assert stats.rows == 4
    assert stats.unknown_camera == {"ghost": 1}
    # occupancy_pct, waiting_time_s không có cột → 3 dòng hợp lệ đều dùng fallback; halting trống 1 dòng
    assert stats.fallback == {"occupancy_pct": 3, "waiting_time_s": 3, "halting": 1}


def test_camera_missing_required_column(tmp_path: Path) -> None:
    path = _csv(tmp_path / "c.csv", "timestamp,camera_id,vehicle_count", "x,c1,1")
    with pytest.raises(ValueError, match="mean_speed_mps"):
        camera_batches(path, SITE, INDEX)


def test_camera_rejects_naive_timestamp_and_duplicates(tmp_path: Path) -> None:
    naive = _csv(tmp_path / "n.csv", CAM_HEADER, "2026-11-27T07:00:00,c1,1,1,1.0,1,1")
    with pytest.raises(ValueError, match="múi giờ"):
        camera_batches(naive, SITE, INDEX)
    dup = _csv(
        tmp_path / "d.csv",
        CAM_HEADER,
        "2026-11-27T07:00:00+07:00,c1,1,1,1.0,1,1",
        "2026-11-27T00:00:00+00:00,c1,2,1,1.0,1,1",  # cùng thời điểm, khác múi giờ
    )
    with pytest.raises(ValueError, match="trùng"):
        camera_batches(dup, SITE, INDEX)


# ---------------------------------------------------------------- gps


class FakeMatcher:
    """Khớp theo lon: lon < 1 → eN, 1 ≤ lon < 2 → eW, còn lại → không khớp."""

    def __init__(self) -> None:
        self.headings: list[float | None] = []

    def match(self, lon: float, lat: float, heading_deg: float | None) -> str | None:
        self.headings.append(heading_deg)
        return "eN" if lon < 1 else "eW" if lon < 2 else None


GPS_HEADER = "timestamp,vehicle_id,lat,lon,speed_mps,heading_deg"


def test_gps_windows_and_aggregates(tmp_path: Path) -> None:
    path = _csv(
        tmp_path / "g.csv",
        GPS_HEADER,
        "2026-11-27T07:00:05+07:00,v1,0,0.5,10,180",
        "2026-11-27T07:00:40+07:00,v1,0,0.5,6,",
        "2026-11-27T07:00:50+07:00,v2,0,0.5,8,180",
        "2026-11-27T07:00:59+07:00,v3,0,1.5,12,90",
        "2026-11-27T07:01:00+07:00,v3,0,1.5,4,90",
        "2026-11-27T07:00:10+07:00,v9,0,9.0,4,90",
    )
    matcher = FakeMatcher()
    stats = GpsStats()
    batches = gps_batches(path, matcher, INDEX, GpsConfig(window_s=60), stats)
    assert stats.points == 6 and stats.unmatched == 1
    assert None in matcher.headings and 180.0 in matcher.headings
    assert [b.event_time for b in batches] == [
        T0 + timedelta(seconds=60),
        T0 + timedelta(seconds=120),
    ]
    w0 = {e.edge_id: e for e in batches[0].edges}
    assert w0["eN"] == EdgeObsPayload(
        edge_id="eN",
        mean_speed=8.0,
        max_speed=13.89,
        vehicle_count=2,  # v1 (2 điểm) + v2
        density_veh_per_km=10.0,  # 2 xe / 0.2 km
    )
    assert w0["eW"].vehicle_count == 1 and w0["eW"].mean_speed == 12.0
    assert [e.edge_id for e in batches[1].edges] == ["eW"]
    assert all(not b.traffic for b in batches)


def test_window_start_is_epoch_aligned() -> None:
    ts = datetime(2026, 11, 27, 7, 0, 59, tzinfo=ICT)
    assert window_start(ts, 60) == datetime(2026, 11, 27, 0, 0, tzinfo=UTC)


# ---------------------------------------------------------------- pipeline


def _traffic(iid: str = "J1") -> TrafficObsPayload:
    return TrafficObsPayload(
        intersection_id=iid,
        tls_id=iid,
        approach="eN",
        vehicle_count=1,
        queue_veh=1,
        halting=1,
        mean_speed=1.0,
        occupancy=0.0,
        waiting_time_s=0.0,
        throughput=0,
        storage_capacity_veh=40,
    )


def _edge() -> EdgeObsPayload:
    return EdgeObsPayload(
        edge_id="eW", mean_speed=5.0, max_speed=16.67, vehicle_count=1, density_veh_per_km=20.0
    )


def test_merge_batches_orders_by_time_and_rejects_unsorted_source() -> None:
    a = [RealBatch(T0), RealBatch(T0 + timedelta(seconds=30))]
    b = [RealBatch(T0 + timedelta(seconds=10)), RealBatch(T0 + timedelta(seconds=60))]
    assert [x.event_time.second for x in merge_batches(a, b)] == [0, 10, 30, 0]
    with pytest.raises(ValueError):
        list(merge_batches([RealBatch(T0 + timedelta(seconds=5)), RealBatch(T0)]))


class FakeSender:
    def __init__(self) -> None:
        self.sent: list[tuple[str, str, EventEnvelope, int | None]] = []

    def send(
        self, topic: str, key: str, envelope: EventEnvelope, *, partition: int | None = None
    ) -> None:
        self.sent.append((topic, key, envelope, partition))


def test_publish_marks_source_real_and_sends_heartbeats() -> None:
    meta = real_meta("badinh", datetime(2026, 11, 27, 9, 30, 5, tzinfo=UTC))
    assert meta.run_id == "real_badinh__external__s0__20261127093005"
    batches = [
        RealBatch(T0, traffic=(_traffic(),)),
        RealBatch(T0 + timedelta(seconds=60), edges=(_edge(),)),
    ]
    sender = FakeSender()
    stats = publish_batches(batches, sender, meta, partitions=3)
    assert (stats.traffic_events, stats.edge_events, stats.batches) == (1, 1, 2)
    assert stats.data_seconds == 60.0
    kinds = [(t, e.event_type, p) for t, _, e, p in sender.sent]
    hb = [(topics.TRAFFIC_RAW, "heartbeat", p) for p in range(3)]
    assert kinds == [
        (topics.TRAFFIC_RAW, "traffic_obs", None),
        *hb,
        (topics.EDGE_RAW, "edge_obs", None),
        *hb,
    ]
    for _, _, env, _ in sender.sent:
        assert env.source == "real" and env.run_id == meta.run_id
        assert env.controller == "external" and env.scenario_id == "real_badinh"
    edge_env = sender.sent[4][2]
    assert edge_env.sim_time == 60.0 and edge_env.event_time == T0 + timedelta(seconds=60)
    assert sender.sent[0][1] == "J1" and sender.sent[4][1] == "eW"  # key theo §9.2


# ---------------------------------------------------------------- envelope v2


def test_envelope_v1_message_without_source_defaults_to_sim() -> None:
    v1: dict[str, Any] = {
        "event_id": str(uuid.uuid4()),
        "event_type": "heartbeat",
        "schema_version": 1,
        "run_id": "r",
        "scenario_id": "s",
        "controller": "c",
        "seed": 1,
        "sim_time": 0.0,
        "event_time": "2026-01-05T00:00:00.000Z",
        "produced_at": "2026-01-05T00:00:00.000Z",
        "payload": {"partition": 0},
    }
    env = EventEnvelope.model_validate_json(json.dumps(v1))
    assert env.source == "sim" and env.schema_version == 1
    with pytest.raises(ValueError):
        EventEnvelope.model_validate({**v1, "source": "camera"})
