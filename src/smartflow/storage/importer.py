"""Nạp run có sẵn trên đĩa (Phase 1/3, `data/runs/<run_id>/`) vào `runs` + `run_metrics` (Phase 4 AC)."""

import json
from collections.abc import Iterable
from datetime import datetime
from pathlib import Path
from typing import Any

from smartflow.storage.repository import connect, upsert_run_metrics


def run_row(meta: dict[str, Any]) -> dict[str, Any]:
    return {
        "run_id": meta["run_id"],
        "scenario_id": meta["scenario_id"],
        "controller": meta["controller"],
        "seed": int(meta["seed"]),
        "mode": meta.get("mode", "eval"),
        "started_at": datetime.fromisoformat(meta["started_at"])
        if meta.get("started_at")
        else None,
        "finished_at": datetime.fromisoformat(meta["finished_at"])
        if meta.get("finished_at")
        else None,
        "status": meta.get("status"),
        "config": json.dumps(meta.get("config")),
    }


def import_runs(db_url: str, run_dirs: Iterable[Path]) -> tuple[int, int]:
    imported = skipped = 0
    for d in run_dirs:
        meta_path, metrics_path = d / "run.json", d / "metrics.json"
        if not meta_path.exists() or not metrics_path.exists():
            skipped += 1
            continue
        meta = json.loads(meta_path.read_text(encoding="utf-8"))
        metrics = json.loads(metrics_path.read_text(encoding="utf-8"))
        with connect(db_url) as conn:
            conn.execute(
                """
                INSERT INTO runs (run_id, scenario_id, controller, seed, mode, started_at,
                                  finished_at, status, config)
                VALUES (%(run_id)s, %(scenario_id)s, %(controller)s, %(seed)s, %(mode)s,
                        %(started_at)s, %(finished_at)s, %(status)s, %(config)s)
                ON CONFLICT (run_id) DO UPDATE SET
                  mode = EXCLUDED.mode, started_at = EXCLUDED.started_at,
                  finished_at = EXCLUDED.finished_at, status = EXCLUDED.status,
                  config = EXCLUDED.config
                """,
                run_row(meta),
            )
        upsert_run_metrics(db_url, meta["run_id"], metrics)
        imported += 1
    return imported, skipped
