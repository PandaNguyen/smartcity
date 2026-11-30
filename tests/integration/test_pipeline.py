"""Phase 2: cần stack đang chạy (`make init-stack stream-up`). Tự skip nếu không kết nối được."""

import uuid
from pathlib import Path

import polars as pl
import pytest

from smartflow.settings import db_url, flink_rest, kafka_bootstrap
from smartflow.sim.runner import run
from smartflow.sim.scenario import load_scenario
from smartflow.storage.repository import fetch
from smartflow.stream.replay import replay
from smartflow.stream.session import stream_session
from smartflow.stream.verify import verify_run

pytestmark = [pytest.mark.integration, pytest.mark.stack]


def _stack_available() -> bool:
    try:
        fetch(db_url(), "SELECT 1 FROM traffic_obs LIMIT 1")
        from confluent_kafka.admin import AdminClient

        from smartflow.stream.flink import list_jobs

        AdminClient({"bootstrap.servers": kafka_bootstrap()}).list_topics(timeout=3)
        list_jobs(flink_rest())
    except Exception:
        return False
    return True


requires_stack = pytest.mark.skipif(
    not _stack_available(), reason="Kafka/TimescaleDB/Flink stack not running"
)


def _count(sql: str, run_id: str) -> int:
    return int(fetch(db_url(), sql, (run_id,))[0][0])


@requires_stack
def test_publish_verify_then_replay_twice_is_idempotent(tmp_path: Path) -> None:
    cfg = load_scenario("rush_hour", {"duration_s": 240, "warmup_s": 0})
    thresholds = cfg.observation.congestion_thresholds
    run_id = f"itest__{uuid.uuid4().hex[:8]}"
    with stream_session(flink_rest(), db_url(), run_id) as session:
        result = run(
            cfg,
            "fixed",
            1,
            out_root=tmp_path,
            run_id=run_id,
            publish=True,
            kafka_bootstrap=kafka_bootstrap(),
        )
        session.expected_rows = pl.read_parquet(result.run_dir / "obs.parquet").height
    assert session.summary["rows_ingested"] == session.expected_rows == 240 * 9 * 4

    for window in (10, 60):
        check = verify_run(db_url(), result.run_dir, window, thresholds)
        assert check["pass"], check

    agg_before = _count("SELECT count(*) FROM traffic_agg WHERE run_id = %s", run_id)
    for _ in range(2):
        with stream_session(flink_rest(), db_url(), run_id) as session:
            stats = replay(result.run_dir, kafka_bootstrap(), speedup=1000)
            session.expected_rows = stats.events
        assert stats.delivery_errors == 0
        assert session.summary["rows_ingested"] == stats.events

    assert _count("SELECT count(*) FROM traffic_obs WHERE run_id = %s", run_id) == 240 * 9 * 4
    assert _count("SELECT count(*) FROM traffic_agg WHERE run_id = %s", run_id) == agg_before
    check = verify_run(db_url(), result.run_dir, 60, thresholds)
    assert check["pass"], check
