"""Truy cập TimescaleDB bằng psycopg v3."""

import json
from datetime import datetime
from pathlib import Path
from typing import Any

import psycopg

MIGRATIONS_DIR = Path(__file__).parent / "migrations"


def connect(url: str) -> psycopg.Connection[Any]:
    return psycopg.connect(url, autocommit=True)


def migrate(url: str) -> list[str]:
    """Áp các file `NNN_*.sql` chưa chạy theo thứ tự; ghi vào bảng schema_migrations."""
    applied: list[str] = []
    with connect(url) as conn:
        conn.execute(
            "CREATE TABLE IF NOT EXISTS schema_migrations "
            "(version text PRIMARY KEY, applied_at timestamptz DEFAULT now())"
        )
        done = {r[0] for r in conn.execute("SELECT version FROM schema_migrations").fetchall()}
        for path in sorted(MIGRATIONS_DIR.glob("[0-9][0-9][0-9]_*.sql")):
            if path.stem in done:
                continue
            with conn.transaction():
                conn.execute(path.read_text(encoding="utf-8"))
                conn.execute("INSERT INTO schema_migrations (version) VALUES (%s)", (path.stem,))
            applied.append(path.stem)
    return applied


def upsert_run(url: str, run: dict[str, Any]) -> None:
    with connect(url) as conn:
        conn.execute(
            """
            INSERT INTO runs (run_id, scenario_id, controller, seed, mode, started_at, finished_at, status, config)
            VALUES (%(run_id)s, %(scenario_id)s, %(controller)s, %(seed)s, %(mode)s, %(started_at)s,
                    %(finished_at)s, %(status)s, %(config)s)
            ON CONFLICT (run_id) DO UPDATE SET
              mode = EXCLUDED.mode, finished_at = EXCLUDED.finished_at, status = EXCLUDED.status,
              config = EXCLUDED.config
            """,
            {**run, "config": json.dumps(run.get("config"))},
        )


def fetch(
    url: str, sql: str, params: dict[str, Any] | tuple[Any, ...] | None = None
) -> list[tuple[Any, ...]]:
    with connect(url) as conn:
        return conn.execute(sql, params).fetchall()


def server_now(url: str) -> datetime:
    rows = fetch(url, "SELECT clock_timestamp()")
    value: datetime = rows[0][0]
    return value


def upsert_vms_events(url: str, rows: list[dict[str, Any]]) -> None:
    if not rows:
        return
    with connect(url) as conn, conn.cursor() as cur:
        cur.executemany(
            """
            INSERT INTO vms_events (event_time, run_id, vms_id, kind, sim_time, edge_id,
                                    trigger_source, intersections, rerouted, declined,
                                    guard_rejected, unchanged)
            VALUES (%(event_time)s, %(run_id)s, %(vms_id)s, %(kind)s, %(sim_time)s, %(edge_id)s,
                    %(trigger_source)s, %(intersections)s, %(rerouted)s, %(declined)s,
                    %(guard_rejected)s, %(unchanged)s)
            ON CONFLICT (run_id, vms_id, event_time, kind) DO UPDATE SET
              rerouted = EXCLUDED.rerouted, declined = EXCLUDED.declined,
              guard_rejected = EXCLUDED.guard_rejected, unchanged = EXCLUDED.unchanged,
              intersections = EXCLUDED.intersections, trigger_source = EXCLUDED.trigger_source
            """,
            rows,
        )


def upsert_predictions(url: str, rows: list[dict[str, Any]]) -> None:
    if not rows:
        return
    with connect(url) as conn, conn.cursor() as cur:
        cur.executemany(
            """
            INSERT INTO predictions (event_time, run_id, intersection_id, horizon_s, sim_time,
                                     target_time, queue_pred, congestion_level, model_version,
                                     produced_at)
            VALUES (%(event_time)s, %(run_id)s, %(intersection_id)s, %(horizon_s)s, %(sim_time)s,
                    %(target_time)s, %(queue_pred)s, %(congestion_level)s, %(model_version)s,
                    %(produced_at)s)
            ON CONFLICT (run_id, intersection_id, horizon_s, event_time) DO UPDATE SET
              queue_pred = EXCLUDED.queue_pred, congestion_level = EXCLUDED.congestion_level,
              model_version = EXCLUDED.model_version, produced_at = EXCLUDED.produced_at,
              sim_time = EXCLUDED.sim_time, target_time = EXCLUDED.target_time
            """,
            rows,
        )


def upsert_run_metrics(url: str, run_id: str, metrics: dict[str, Any]) -> None:
    """Metric số (bool → 0/1) của 1 run vào `run_metrics` (idempotent)."""
    rows = [
        {"run_id": run_id, "metric": k, "value": float(v)}
        for k, v in metrics.items()
        if isinstance(v, int | float) and not isinstance(v, str)
    ]
    if not rows:
        return
    with connect(url) as conn, conn.cursor() as cur:
        cur.executemany(
            """
            INSERT INTO run_metrics (run_id, metric, value) VALUES (%(run_id)s, %(metric)s, %(value)s)
            ON CONFLICT (run_id, metric) DO UPDATE SET value = EXCLUDED.value
            """,
            rows,
        )
