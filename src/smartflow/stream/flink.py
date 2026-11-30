"""Vòng đời job Flink SQL — mỗi run một job (ADR-008).

start: render SQL (lọc run_id, đọc Kafka từ timestamp) → sql-client submit → chờ RUNNING.
finish: chờ sink ghi đủ dòng `traffic_obs` → stop-with-savepoint `drain=true` (phát MAX_WATERMARK để
đóng mọi cửa sổ còn mở) → chờ job FINISHED.
"""

import json
import re
import subprocess
import time
import urllib.request
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from string import Template
from typing import Any

import yaml

from smartflow.paths import config_dir, project_root
from smartflow.storage.repository import fetch

PIPELINE_PREFIX = "smartflow-"
TEMPLATE = Path(__file__).parent / "job.sql.tmpl"
SAVEPOINT_DIR = "file:///flink-checkpoints/savepoints"
ACTIVE_STATES = ("RUNNING", "CREATED", "INITIALIZING", "RESTARTING")
WATERMARK_S = 30


@dataclass(frozen=True, slots=True)
class StreamJob:
    job_id: str
    name: str
    run_id: str
    startup_ms: int


def compose_file() -> Path:
    return project_root() / "infrastructure" / "docker-compose.yml"


def jobs_dir() -> Path:
    path = project_root() / "infrastructure" / "flink" / "jobs"
    path.mkdir(parents=True, exist_ok=True)
    return path


def _sql_literal(value: str) -> str:
    if not re.fullmatch(r"[A-Za-z0-9_.~\-]+", value):
        raise ValueError(f"unsafe identifier for SQL: {value!r}")
    return value


def render_job_sql(
    run_id: str, startup_ms: int, out: Path, *, name: str, parallelism: int = 2
) -> Path:
    defaults = yaml.safe_load((config_dir() / "defaults.yaml").read_text(encoding="utf-8"))
    th = defaults["observation"]["congestion_thresholds"]
    sql = Template(TEMPLATE.read_text(encoding="utf-8")).substitute(
        pipeline_name=name,
        run_id=_sql_literal(run_id),
        startup_ms=startup_ms,
        parallelism=parallelism,
        watermark_s=WATERMARK_S,
        kafka="kafka:9092",
        group_id=name,
        jdbc_url="jdbc:postgresql://timescaledb:5432/smartflow",
        db_user="smartflow",
        db_password="smartflow",
        congestion_medium=float(th["medium"]),
        congestion_high=float(th["high"]),
    )
    out.write_text(sql, encoding="utf-8", newline="\n")
    return out


def _rest(rest: str, path: str, method: str = "GET", body: dict[str, Any] | None = None) -> Any:
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        f"{rest}{path}", data=data, method=method, headers={"Content-Type": "application/json"}
    )
    with urllib.request.urlopen(req, timeout=15) as resp:
        raw = resp.read()
    return json.loads(raw) if raw else None


def list_jobs(rest: str) -> list[dict[str, Any]]:
    jobs: list[dict[str, Any]] = _rest(rest, "/jobs/overview")["jobs"]
    return [j for j in jobs if j["name"].startswith(PIPELINE_PREFIX)]


def job_state(rest: str, job_id: str) -> str:
    return str(_rest(rest, f"/jobs/{job_id}")["state"])


def start_run_job(rest: str, run_id: str, *, startup_ms: int, parallelism: int = 2) -> StreamJob:
    name = f"{PIPELINE_PREFIX}{run_id}-{datetime.now().strftime('%H%M%S')}"
    path = render_job_sql(
        run_id, startup_ms, jobs_dir() / f"{name}.sql", name=name, parallelism=parallelism
    )
    cmd = [
        "docker", "compose", "-f", str(compose_file()), "--profile", "submit",
        "run", "--rm", "flink-sql", "-f", f"/opt/smartflow/jobs/{path.name}",
    ]  # fmt: skip
    proc = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace")
    match = re.search(r"Job ID: ([0-9a-f]{32})", proc.stdout)
    if proc.returncode != 0 or match is None or "[ERROR]" in proc.stdout:
        raise RuntimeError(f"sql-client failed:\n{proc.stdout[-4000:]}\n{proc.stderr[-2000:]}")
    job = StreamJob(match.group(1), name, run_id, startup_ms)
    deadline = time.time() + 120
    while time.time() < deadline:
        detail = _rest(rest, f"/jobs/{job.job_id}")
        state = detail["state"]
        if state in ("FAILED", "CANCELED", "FINISHED"):
            raise RuntimeError(f"job {job.job_id} entered {state}")
        if state == "RUNNING" and all(v["status"] == "RUNNING" for v in detail["vertices"]):
            return job
        time.sleep(1)
    raise TimeoutError(f"job {job.job_id} not RUNNING after 120 s")


def wait_rows(db_url: str, run_id: str, since: datetime, expected: int, timeout_s: float) -> int:
    """Chờ tới khi `traffic_obs` có `expected` dòng của run được ghi/cập nhật từ `since` (giờ DB)."""
    deadline = time.time() + timeout_s
    n = 0
    while time.time() < deadline:
        n = int(
            fetch(
                db_url,
                "SELECT count(*) FROM traffic_obs WHERE run_id = %s AND ingested_at >= %s",
                (run_id, since),
            )[0][0]
        )
        if n >= expected:
            break
        time.sleep(2)
    return n


def stop_with_drain(rest: str, job_id: str, timeout_s: float = 180) -> str:
    """Stop-with-savepoint drain=true: MAX_WATERMARK → mọi cửa sổ được đóng và sink flush."""
    trigger = _rest(
        rest, f"/jobs/{job_id}/stop", "POST", {"drain": True, "targetDirectory": SAVEPOINT_DIR}
    )
    request_id = trigger["request-id"]
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        status = _rest(rest, f"/jobs/{job_id}/savepoints/{request_id}")
        if status["status"]["id"] == "COMPLETED":
            if "failure-cause" in (status.get("operation") or {}):
                raise RuntimeError(f"stop failed: {status['operation']['failure-cause']}")
            break
        time.sleep(1)
    while time.time() < deadline:
        state = job_state(rest, job_id)
        if state not in ACTIVE_STATES:
            return state
        time.sleep(1)
    raise TimeoutError(f"job {job_id} still active after stop")


def finish_run_job(
    rest: str,
    db_url: str,
    job: StreamJob,
    *,
    since: datetime,
    expected_rows: int,
    timeout_s: float = 300,
) -> dict[str, Any]:
    rows = wait_rows(db_url, job.run_id, since, expected_rows, timeout_s)
    state = stop_with_drain(rest, job.job_id)
    return {
        "job_id": job.job_id,
        "rows_ingested": rows,
        "expected_rows": expected_rows,
        "final_state": state,
    }


def cancel_job(rest: str, job_id: str) -> None:
    _rest(rest, f"/jobs/{job_id}?mode=cancel", "PATCH")
