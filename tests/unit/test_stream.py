import json
import uuid
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path

import polars as pl
import pytest
from pydantic import ValidationError

from smartflow.messaging.topics import load_topics
from smartflow.schemas.config import CongestionThresholds
from smartflow.schemas.events import EventEnvelope, format_utc_ms
from smartflow.stream.flink import render_job_sql
from smartflow.stream.offline import compare, per_second, windowed
from smartflow.stream.replay import clone_ids

ICT = timezone(timedelta(hours=7))
TH = CongestionThresholds(medium=0.3, high=0.7)


def _obs_payload(**over: object) -> dict[str, object]:
    base: dict[str, object] = {
        "intersection_id": "B1",
        "tls_id": "B1",
        "approach": "A1B1",
        "vehicle_count": 3,
        "queue_veh": 2,
        "halting": 2,
        "mean_speed": 4.5,
        "occupancy": 12.0,
        "waiting_time_s": 10.0,
        "throughput": 1,
        "storage_capacity_veh": 100,
    }
    return {**base, **over}


def _envelope(**over: object) -> EventEnvelope:
    data: dict[str, object] = {
        "event_id": uuid.uuid4(),
        "event_type": "traffic_obs",
        "run_id": "r",
        "scenario_id": "s",
        "controller": "maxpressure",
        "seed": 1,
        "sim_time": 0.0,
        "event_time": datetime(2026, 1, 5, 6, 30, tzinfo=ICT),
        "produced_at": datetime.now(UTC),
        "payload": _obs_payload(),
    }
    return EventEnvelope.model_validate({**data, **over})


def test_datetimes_serialize_as_utc_millis_z() -> None:
    assert (
        format_utc_ms(datetime(2026, 1, 5, 6, 30, 0, 123456, tzinfo=ICT))
        == "2026-01-04T23:30:00.123Z"
    )
    raw = json.loads(_envelope().model_dump_json())
    assert raw["event_time"] == "2026-01-04T23:30:00.000Z"
    assert raw["produced_at"].endswith("Z")


def test_envelope_roundtrip_and_validation() -> None:
    env = _envelope()
    again = EventEnvelope.model_validate_json(env.model_dump_json())
    assert again.event_time == env.event_time and again.payload == env.payload
    with pytest.raises(ValidationError):
        _envelope(payload=_obs_payload(extra_field=1))
    with pytest.raises(ValidationError):
        _envelope(event_time=datetime(2026, 1, 5, 6, 30))
    with pytest.raises(ValidationError):
        _envelope(unknown=1)


def test_topics_yaml_matches_spec() -> None:
    replication, specs = load_topics()
    by_name = {s.name: s for s in specs}
    assert replication == 1
    assert by_name["sim.traffic.raw"].partitions == 6
    assert by_name["sim.signal.events"].partitions == 3
    assert by_name["ops.sim.control"].key == "run_id"
    assert by_name["sim.vehicle.raw"].key == "run_id"  # ADR-012, ngoài 7 topic của §9.2
    assert len(specs) == 8


def test_render_job_sql_substitutes_everything(tmp_path: Path) -> None:
    path = render_job_sql(
        "rush_hour__fixed__s1__20260101000000", 1234, tmp_path / "job.sql", name="smartflow-x"
    )
    sql = path.read_text(encoding="utf-8")
    assert "${" not in sql
    assert ">= 0.7 THEN 'HIGH'" in sql and ">= 0.3 THEN 'MEDIUM'" in sql
    assert "INTERVAL '30' SECOND" in sql
    assert sql.count("WHERE run_id = 'rush_hour__fixed__s1__20260101000000'") == 2
    assert "'scan.startup.timestamp-millis' = '1234'" in sql
    assert "'properties.group.id' = 'smartflow-x'" in sql
    # Heartbeat (ADR-008) tiến watermark nhưng không vào aggregation; không dùng idle-timeout.
    assert "AND event_type = 'traffic_obs'" in sql
    assert "idle-timeout" not in sql.split("-- Không dùng idle-timeout")[0]


def test_heartbeat_envelope_validates() -> None:
    env = _envelope(event_type="heartbeat", payload={"partition": 3})
    assert env.payload == {"partition": 3}
    with pytest.raises(ValidationError):
        _envelope(event_type="heartbeat", payload={})


def test_render_job_sql_rejects_unsafe_run_id(tmp_path: Path) -> None:
    with pytest.raises(ValueError):
        render_job_sql("x'; DROP TABLE runs; --", 0, tmp_path / "job.sql", name="smartflow-x")


def test_clone_ids() -> None:
    assert clone_ids("B1", 1) == ["B1"]
    assert clone_ids("B1", 3) == ["B1~000", "B1~001", "B1~002"]


def _obs_frame() -> pl.DataFrame:
    start = datetime(2026, 1, 4, 23, 30, tzinfo=UTC)  # căn theo bội 10 s của epoch
    rows = []
    for s in range(20):
        for approach, q in (("a", s), ("b", 1)):
            rows.append(
                {
                    "intersection_id": "X",
                    "event_time": start + timedelta(seconds=s),
                    "vehicle_count": q + 1,
                    "queue_veh": q,
                    "mean_speed": 10.0 if approach == "a" else 0.0,
                    "throughput": 1,
                    "waiting_time_s": float(q),
                    "storage_capacity_veh": 10,
                }
            )
    return pl.DataFrame(rows)


def test_tumbling_10s_by_hand() -> None:
    out = windowed(per_second(_obs_frame()), 10, 10, TH)
    assert out.height == 2
    first = out.row(0, named=True)
    # Giây s: q = s + 1 (approach a: s, b: 1); 10 giây đầu: q = 1..10.
    assert first["queue_avg"] == pytest.approx(5.5)
    assert first["queue_max"] == 10
    assert first["vehicle_count_avg"] == pytest.approx(7.5)
    assert first["speed_avg"] == pytest.approx(5.0)
    assert first["throughput_sum"] == 20
    assert first["waiting_time_avg"] == pytest.approx(5.5)
    assert first["congestion_level"] == "MEDIUM"  # 5.5 / 10


def test_hop_60_10_includes_partial_windows_like_flink() -> None:
    out = windowed(per_second(_obs_frame()), 60, 10, TH)
    # 20 giây dữ liệu: các cửa sổ HOP bắt đầu từ start−50 s tới start+10 s → 7 cửa sổ.
    assert out.height == 7
    assert out["throughput_sum"].max() == 40


def test_compare_detects_mismatch() -> None:
    off = windowed(per_second(_obs_frame()), 10, 10, TH)
    same = compare(off, off.select(off.columns), 0.01)
    assert same["values_over_tolerance"] == 0 and same["matched_windows"] == 2
    bad = off.with_columns(pl.col("queue_avg") * 1.02)
    assert compare(off, bad, 0.01)["values_over_tolerance"] == 2
