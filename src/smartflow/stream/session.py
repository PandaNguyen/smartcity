"""Gói vòng đời job Flink quanh một lần publish (live run, eval --publish, replay) — ADR-008."""

from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from smartflow.log import get_logger
from smartflow.storage.repository import server_now
from smartflow.stream.flink import StreamJob, cancel_job, finish_run_job, start_run_job

log = get_logger(__name__)

# Kafka record timestamp (CreateTime) và startup_ms cùng lấy từ đồng hồ host → không cần biên.
# Biên dương sẽ đọc lại đuôi message của lần publish trước cùng run_id và đếm trùng trong cửa sổ.
STARTUP_MARGIN_MS = 0


@dataclass
class StreamSession:
    job: StreamJob
    since_db: datetime
    expected_rows: int = 0
    summary: dict[str, Any] = field(default_factory=dict)


@contextmanager
def stream_session(
    rest: str, db_url: str, run_id: str, *, parallelism: int = 2
) -> Iterator[StreamSession]:
    """Caller đặt `session.expected_rows` (số event traffic_obs đã gửi) trước khi thoát khối `with`."""
    since = server_now(db_url)
    startup_ms = int(datetime.now(UTC).timestamp() * 1000) - STARTUP_MARGIN_MS
    job = start_run_job(rest, run_id, startup_ms=startup_ms, parallelism=parallelism)
    log.info("stream.job_started", run_id=run_id, job_id=job.job_id, name=job.name)
    session = StreamSession(job, since)
    try:
        yield session
    except BaseException:
        cancel_job(rest, job.job_id)
        log.warning("stream.job_cancelled", run_id=run_id, job_id=job.job_id)
        raise
    session.summary = finish_run_job(
        rest, db_url, job, since=since, expected_rows=session.expected_rows
    )
    log.info("stream.job_finished", run_id=run_id, **session.summary)
