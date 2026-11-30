"""Quản lý run live do API khởi động (ADR-010).

- Mỗi run là 1 subprocess `python -m smartflow run --mode live ...` (một process giữ TraCI, §3.1).
- Tối đa 1 run live cùng lúc (ADR-008: phiên publish chạy tuần tự).
- prediction-service (`python -m smartflow predict serve`) được khởi động 1 lần nếu đã có model.
"""

import subprocess
import sys
import threading
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import IO, Any

from smartflow.log import get_logger
from smartflow.sim.runner import make_run_id

log = get_logger(__name__)


class RunConflictError(RuntimeError):
    pass


@dataclass
class ActiveRun:
    run_id: str
    scenario_id: str
    controller: str
    seed: int
    rtf: float
    started_at: datetime
    proc: subprocess.Popen[bytes]
    log_path: Path
    _log_file: IO[bytes]

    @property
    def status(self) -> str:
        code = self.proc.poll()
        if code is None:
            return "running"
        return "finished" if code == 0 else "failed"


class RunManager:
    def __init__(
        self,
        logs_dir: Path,
        *,
        python: str | None = None,
        cwd: Path | None = None,
        start_prediction_service: bool = True,
        model_available: Any = None,
    ) -> None:
        self.logs_dir = logs_dir
        self.python = python or sys.executable
        self.cwd = cwd
        self.start_prediction_service = start_prediction_service
        self.model_available = model_available
        self.runs: dict[str, ActiveRun] = {}
        self.prediction: subprocess.Popen[bytes] | None = None
        self._lock = threading.Lock()

    def _spawn(self, args: list[str], log_path: Path) -> tuple[subprocess.Popen[bytes], IO[bytes]]:
        self.logs_dir.mkdir(parents=True, exist_ok=True)
        f = log_path.open("ab")
        proc = subprocess.Popen(
            [self.python, "-m", "smartflow", *args],
            stdout=f,
            stderr=subprocess.STDOUT,
            cwd=self.cwd,
        )
        return proc, f

    @property
    def active(self) -> ActiveRun | None:
        return next((r for r in self.runs.values() if r.status == "running"), None)

    def start(
        self,
        scenario: str,
        scenario_id: str,
        controller: str,
        seed: int,
        rtf: float,
        *,
        duration_s: float | None = None,
        vms_p: float | None = None,
    ) -> ActiveRun:
        with self._lock:
            current = self.active
            if current is not None:
                raise RunConflictError(f"run {current.run_id} is still running")
            self.ensure_prediction_service()
            run_id = make_run_id(scenario_id, controller, seed)
            args = [
                "run",
                "--scenario", scenario,
                "--controller", controller,
                "--seed", str(seed),
                "--mode", "live",
                "--rtf", f"{rtf:g}",
                "--run-id", run_id,
            ]  # fmt: skip
            if duration_s is not None:
                args += ["--duration", f"{duration_s:g}"]
            if vms_p is not None:
                args += ["--vms-p", f"{vms_p:g}"]
            log_path = self.logs_dir / f"{run_id}.log"
            proc, f = self._spawn(args, log_path)
            run = ActiveRun(
                run_id, scenario_id, controller, seed, rtf, datetime.now(UTC), proc, log_path, f
            )
            self.runs[run_id] = run
            log.info("api.run_started", run_id=run_id, pid=proc.pid)
            return run

    def ensure_prediction_service(self) -> bool:
        if not self.start_prediction_service:
            return False
        if self.prediction is not None and self.prediction.poll() is None:
            return True
        if self.model_available is not None and not self.model_available():
            log.warning("api.prediction_service_skipped", reason="no trained model")
            return False
        self.prediction, _ = self._spawn(
            ["predict", "serve"], self.logs_dir / "prediction-service.log"
        )
        time.sleep(0.5)
        log.info("api.prediction_service_started", pid=self.prediction.pid)
        return True

    def shutdown(self) -> None:
        procs = [r.proc for r in self.runs.values()]
        if self.prediction is not None:
            procs.append(self.prediction)
        for p in procs:
            if p.poll() is None:
                p.terminate()
        for p in procs:
            try:
                p.wait(timeout=10)
            except subprocess.TimeoutExpired:
                p.kill()
        for r in self.runs.values():
            r._log_file.close()
