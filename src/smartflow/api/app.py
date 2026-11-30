"""FastAPI app (§12 Phase 4, ADR-010).

Endpoints theo bảng Phase 4 + `/health` (§14) + `/scenarios`, `/runs/{id}/vms` (phục vụ form start run và
màn hình Prediction & VMS). Frontend build (`frontend/dist`) được serve ở `/` nếu tồn tại.
"""

import asyncio
import json
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, ConfigDict, Field

from smartflow.api import queries
from smartflow.api.live import LiveHub, LiveState
from smartflow.api.runs import RunConflictError, RunManager
from smartflow.control.controllers import ALL_CONTROLLERS
from smartflow.log import get_logger
from smartflow.messaging.producer import make_envelope
from smartflow.paths import networks_dir, project_root, scenarios_dir
from smartflow.schemas.events import EventEnvelope, SimControlPayload
from smartflow.sim.publisher import RunMeta

log = get_logger(__name__)


class StartRunRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    scenario: str = Field(pattern=r"^[A-Za-z0-9_\-]+$")
    controller: str
    seed: int = Field(default=1, ge=0)
    rtf: float = Field(default=10.0, ge=1, le=20)  # §3.2
    duration_s: float | None = Field(default=None, gt=0)
    vms_p: float | None = Field(default=None, ge=0, le=1)


@dataclass
class ApiDeps:
    db_url: str
    live: LiveState
    runs: RunManager
    send_control: Callable[[str, EventEnvelope], None]
    start_hub: Callable[[], Callable[[], None]] | None = None  # trả về hàm stop
    ws_interval_s: float = 1.0
    geojson_cache: dict[str, Any] = field(default_factory=dict)


def _network_geojson(deps: ApiDeps, network: str) -> Any:
    if network not in deps.geojson_cache:
        from smartflow.sim.geo import write_geojson
        from smartflow.sim.netbuild import build_network

        files = build_network(network)
        path = files.directory / "network.geojson"
        if not path.exists() or path.stat().st_mtime < files.net.stat().st_mtime:
            write_geojson(files.net, path)
        data = json.loads(path.read_text(encoding="utf-8"))
        if "tls_links" not in data:  # cache sinh trước ADR-012 → sinh lại
            write_geojson(files.net, path)
            data = json.loads(path.read_text(encoding="utf-8"))
        # Foreign member của FeatureCollection: mạng tổng hợp (netgenerate + projection giả, ADR-005)
        # không khớp đường thật → UI tắt basemap OSM.
        data["synthetic"] = is_synthetic(files.directory)
        deps.geojson_cache[network] = data
    return deps.geojson_cache[network]


def is_synthetic(network_dir: Path) -> bool:
    import yaml

    spec = yaml.safe_load((network_dir / "network.yaml").read_text(encoding="utf-8")) or {}
    return spec.get("generator") == "netgenerate" or "geo_anchor" in spec


def create_app(deps: ApiDeps, *, static_dir: Path | None = None) -> FastAPI:
    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        stop = deps.start_hub() if deps.start_hub is not None else None
        try:
            yield
        finally:
            if stop is not None:
                stop()
            deps.runs.shutdown()

    app = FastAPI(title="SmartFlow API", version="0.1.0", lifespan=lifespan)
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["http://localhost:5173", "http://127.0.0.1:5173"],
        allow_methods=["*"],
        allow_headers=["*"],
    )

    @app.get("/health")
    def health() -> dict[str, Any]:
        db_ok = True
        try:
            queries.fetch(deps.db_url, "SELECT 1")
        except Exception:
            db_ok = False
        active = deps.runs.active
        return {
            "status": "ok",
            "db": db_ok,
            "active_run": active.run_id if active else None,
            "prediction_service": deps.runs.prediction is not None
            and deps.runs.prediction.poll() is None,
        }

    @app.get("/scenarios")
    def scenarios() -> list[dict[str, Any]]:
        from smartflow.sim.scenario import load_scenario

        out = []
        for path in sorted(scenarios_dir().glob("*.yaml")):
            try:
                cfg = load_scenario(path.stem)
            except Exception as exc:  # YAML hỏng không làm hỏng cả danh sách
                log.warning("api.scenario_invalid", scenario=path.stem, error=str(exc))
                continue
            out.append(
                {
                    "scenario": path.stem,
                    "scenario_id": cfg.scenario_id,
                    "network": cfg.network,
                    "duration_s": cfg.duration_s,
                    "vms": [v.vms_id for v in cfg.vms],
                    "incidents": [i.lane for i in cfg.incidents],
                }
            )
        return out

    @app.get("/network")
    def network(name: str = Query("grid3x3", alias="network", pattern=r"^[A-Za-z0-9_\-]+$")) -> Any:
        if not (networks_dir() / name).is_dir():
            raise HTTPException(404, f"network {name!r} not found")
        return _network_geojson(deps, name)

    @app.get("/runs")
    def list_runs() -> list[dict[str, Any]]:
        rows = queries.list_runs(deps.db_url)
        known = {r["run_id"] for r in rows}
        for run in deps.runs.runs.values():
            if run.run_id not in known:
                rows.insert(
                    0,
                    {
                        "run_id": run.run_id,
                        "scenario_id": run.scenario_id,
                        "controller": run.controller,
                        "seed": run.seed,
                        "mode": "live",
                        "started_at": run.started_at,
                        "finished_at": None,
                        "status": "starting" if run.status == "running" else run.status,
                        "has_metrics": False,
                        "valid": None,
                    },
                )
        for r in rows:
            managed = deps.runs.runs.get(r["run_id"])
            if managed is not None:
                r["process"] = managed.status
        return rows

    @app.get("/runs/{run_id}")
    def get_run(run_id: str) -> dict[str, Any]:
        run = queries.get_run(deps.db_url, run_id)
        managed = deps.runs.runs.get(run_id)
        if run is None and managed is None:
            raise HTTPException(404, f"run {run_id!r} not found")
        out = run or {"run_id": run_id, "metrics": {}}
        if managed is not None:
            out["process"] = managed.status
            out["rtf"] = managed.rtf
        out["live"] = deps.live.snapshot(run_id) is not None
        return out

    @app.post("/runs", status_code=201)
    def start_run(req: StartRunRequest) -> dict[str, Any]:
        from smartflow.sim.scenario import load_scenario

        if req.controller not in ALL_CONTROLLERS:
            raise HTTPException(422, f"controller must be one of {ALL_CONTROLLERS}")
        overrides = {"duration_s": req.duration_s} if req.duration_s is not None else None
        try:
            # Validate đầy đủ trước khi spawn (vd. duration ≤ warm-up) → 422 thay vì process chết.
            cfg = load_scenario(req.scenario, overrides)
        except FileNotFoundError as exc:
            raise HTTPException(422, f"unknown scenario {req.scenario!r}") from exc
        except ValueError as exc:  # pydantic.ValidationError
            raise HTTPException(422, f"invalid run config: {exc}") from exc
        if req.vms_p is not None and not cfg.vms:
            raise HTTPException(422, f"scenario {req.scenario!r} has no VMS")
        try:
            run = deps.runs.start(
                req.scenario,
                cfg.scenario_id,
                req.controller,
                req.seed,
                req.rtf,
                duration_s=req.duration_s,
                vms_p=req.vms_p,
            )
        except RunConflictError as exc:
            raise HTTPException(409, str(exc)) from exc
        return {
            "run_id": run.run_id,
            "status": run.status,
            "network": cfg.network,
            "log": str(run.log_path),
        }

    @app.post("/runs/{run_id}/control", status_code=202)
    def control(run_id: str, cmd: SimControlPayload) -> dict[str, Any]:
        run = deps.runs.runs.get(run_id)
        if run is None:
            raise HTTPException(404, f"run {run_id!r} is not managed by this API")
        if run.status != "running":
            raise HTTPException(409, f"run {run_id!r} is {run.status}")
        snap = deps.live.snapshot(run_id)
        env = make_envelope(
            RunMeta(run_id, run.scenario_id, run.controller, run.seed),
            "sim_control",
            snap["sim_time"] if snap else 0.0,
            _event_time(snap),
            cmd.model_dump(exclude_none=True),
        )
        deps.send_control(run_id, env)
        return {"run_id": run_id, "accepted": cmd.model_dump(exclude_none=True)}

    @app.get("/runs/{run_id}/metrics")
    def metrics(run_id: str, window_s: int = Query(60)) -> dict[str, Any]:
        if window_s not in (10, 60, 300):
            raise HTTPException(422, "window_s must be 10, 60 or 300")
        return {
            "run_id": run_id,
            "window_s": window_s,
            "series": queries.traffic_series(deps.db_url, run_id, window_s),
            "run_metrics": queries.run_metrics(deps.db_url, [run_id]).get(run_id, {}),
        }

    @app.get("/runs/{run_id}/predictions")
    def predictions(run_id: str) -> list[dict[str, Any]]:
        return queries.latest_predictions(deps.db_url, run_id)

    @app.get("/runs/{run_id}/vms")
    def vms(run_id: str) -> list[dict[str, Any]]:
        return queries.vms_events(deps.db_url, run_id)

    @app.get("/compare")
    def compare(run_ids: str = Query(..., description="run_id phân cách bằng dấu phẩy")) -> Any:
        ids = [r.strip() for r in run_ids.split(",") if r.strip()]
        if not ids:
            raise HTTPException(422, "run_ids is empty")
        metrics = queries.run_metrics(deps.db_url, ids)
        runs = {r["run_id"]: r for r in queries.list_runs(deps.db_url, limit=10_000)}
        return [
            {
                "run_id": rid,
                "scenario_id": runs.get(rid, {}).get("scenario_id"),
                "controller": runs.get(rid, {}).get("controller"),
                "seed": runs.get(rid, {}).get("seed"),
                "metrics": metrics.get(rid, {}),
            }
            for rid in ids
        ]

    @app.websocket("/ws/runs/{run_id}")
    async def ws_run(websocket: WebSocket, run_id: str) -> None:
        await websocket.accept()
        try:
            while True:
                snap = deps.live.snapshot(run_id)
                managed = deps.runs.runs.get(run_id)
                msg = snap or {"run_id": run_id, "waiting": True}
                if managed is not None:
                    msg["process"] = managed.status
                await websocket.send_json(msg)
                await asyncio.sleep(deps.ws_interval_s)
        except WebSocketDisconnect:
            return

    static = static_dir if static_dir is not None else project_root() / "frontend" / "dist"
    if static.is_dir():
        app.mount("/", StaticFiles(directory=static, html=True), name="frontend")
    return app


def _event_time(snap: dict[str, Any] | None) -> Any:
    from datetime import UTC, datetime

    if snap and snap.get("event_time"):
        return datetime.fromisoformat(snap["event_time"])
    return datetime.now(UTC)


def default_deps() -> ApiDeps:
    """Deps thật: TimescaleDB, Kafka (LiveHub + producer lệnh), RunManager spawn subprocess."""
    from smartflow.messaging import topics
    from smartflow.messaging.producer import EventProducer
    from smartflow.paths import project_root
    from smartflow.prediction.model import congestion_models_dir
    from smartflow.settings import db_url, kafka_bootstrap
    from smartflow.sim.scenario import load_scenario

    thresholds = load_scenario("rush_hour").observation.congestion_thresholds
    state = LiveState(thresholds)
    bootstrap = kafka_bootstrap()
    producer = EventProducer(bootstrap)

    def send_control(run_id: str, env: EventEnvelope) -> None:
        producer.send(topics.SIM_CONTROL, run_id, env)
        producer.flush(5)

    def start_hub() -> Callable[[], None]:
        hub = LiveHub(bootstrap, state)
        hub.start()
        return hub.stop

    def model_available() -> bool:
        return any(congestion_models_dir().glob("*/metadata.json"))

    runs = RunManager(
        project_root() / "data" / "api_logs",
        cwd=project_root(),
        model_available=model_available,
    )
    return ApiDeps(db_url(), state, runs, send_control, start_hub)
