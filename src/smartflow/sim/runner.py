"""sim-runner (§3): một process giữ kết nối TraCI, control loop synchronous.

- `eval`: nhanh nhất có thể, deterministic; publish Kafka tùy chọn (`publish=True`).
- `live`: pacing theo real-time factor `rtf`, luôn publish. Poll `ops.sim.control` thuộc Phase 4.
"""

import json
import subprocess
import time
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from importlib.metadata import version
from pathlib import Path
from typing import Any, Literal

import polars as pl
import structlog
import sumolib

from smartflow.control.controllers import ALL_CONTROLLERS
from smartflow.control.phase_manager import SignalEvent
from smartflow.control.phase_table import phase_tables_from_net
from smartflow.eval.metrics import compute_run_metrics, tripinfo_digest
from smartflow.log import get_logger
from smartflow.messaging.producer import EventProducer
from smartflow.paths import project_root, runs_dir
from smartflow.schemas.config import ScenarioConfig
from smartflow.sim.demand import build_routes
from smartflow.sim.incidents import IncidentManager
from smartflow.sim.live import ControlSource, KafkaControlSource, LiveControl
from smartflow.sim.netbuild import build_network
from smartflow.sim.observer import EdgeObserver, Observer, build_layouts
from smartflow.sim.programs import write_actuated, write_webster
from smartflow.sim.publisher import RunMeta, RunPublisher
from smartflow.sim.signals import SignalSwitcher
from smartflow.sim.sumo_env import binary, load_backend, sumo_version
from smartflow.sim.vehicles import VehicleSampler, geo_affine
from smartflow.storage.repository import upsert_run

log = get_logger(__name__)

Mode = Literal["eval", "live"]


def make_run_id(scenario_id: str, controller: str, seed: int, now: datetime | None = None) -> str:
    stamp = (now or datetime.now()).strftime("%Y%m%d%H%M%S")
    return f"{scenario_id}__{controller}__s{seed}__{stamp}"


@dataclass
class _VmsRuntime:
    """Aggregator 10 s + provider + VmsManager; chỉ tạo khi scenario có VMS (§8)."""

    aggregator: Any
    manager: Any
    provider: Any | None
    model_version: str | None

    def close(self) -> None:
        if self.provider is not None and hasattr(self.provider, "close"):
            self.provider.close()


def _setup_vms(
    cfg: ScenarioConfig,
    conn: Any,
    net: Any,
    tables: dict[str, Any],
    layouts: dict[str, Any],
    controller: str,
    seed: int,
    run_id: str,
    mode: Mode,
    kafka_bootstrap: str | None,
    on_event: Any,
) -> _VmsRuntime:
    from smartflow.prediction.aggregate import WindowAggregator
    from smartflow.prediction.features import FeatureBuilder
    from smartflow.prediction.model import Predictor, resolve_model_dir
    from smartflow.prediction.provider import InProcessProvider, KafkaProvider
    from smartflow.prediction.topology import upstream_map
    from smartflow.vms.vms import VmsManager

    thresholds = cfg.observation.congestion_thresholds
    aggregator = WindowAggregator(
        cfg.start_clock,
        {k: v.storage_capacity_veh for k, v in layouts.items()},
        thresholds,
        cfg.prediction.agg_window_s,
    )
    provider: Any = None
    model_version: str | None = None
    if cfg.vms_policy.trigger != "current":
        if mode == "live":
            if kafka_bootstrap is None:
                raise ValueError("live VMS with predicted trigger requires Kafka")
            provider = KafkaProvider(kafka_bootstrap, run_id)
            model_version = "prediction-service"
        else:
            predictor = Predictor(resolve_model_dir(cfg.prediction.model), thresholds)
            if predictor.horizon_s != cfg.prediction.default_horizon_s:
                raise ValueError(
                    f"model horizon {predictor.horizon_s} != default_horizon_s "
                    f"{cfg.prediction.default_horizon_s}"
                )
            builder = FeatureBuilder(
                upstream_map(net, tables), controller, cfg.prediction, cfg.start_clock.tzinfo
            )
            provider = InProcessProvider(predictor, builder)
            model_version = predictor.version
    edges = sorted(e.getID() for e in net.getEdges() if e.getFunction() != "internal")
    manager = VmsManager(
        conn, cfg.vms, cfg.vms_policy, layouts, edges, seed, provider, on_event=on_event
    )
    return _VmsRuntime(aggregator, manager, provider, model_version)


@dataclass(frozen=True, slots=True)
class RunResult:
    run_id: str
    run_dir: Path
    tripinfo_sha256: str
    metrics: dict[str, Any]
    wall_time_s: float


def _git_commit() -> str | None:
    try:
        out = subprocess.run(
            ["git", "rev-parse", "HEAD"],
            cwd=project_root(),
            capture_output=True,
            text=True,
            check=True,
        )
    except (OSError, subprocess.CalledProcessError):
        return None
    return out.stdout.strip() or None


def _register_run(
    db_url: str,
    meta: RunMeta,
    mode: str,
    started: datetime,
    finished: datetime | None,
    status: str,
    cfg: ScenarioConfig,
) -> None:
    """Ghi metadata run vào bảng `runs`; lỗi DB chỉ log, không dừng run (DB không nằm trên control path)."""
    try:
        upsert_run(
            db_url,
            {
                "run_id": meta.run_id,
                "scenario_id": meta.scenario_id,
                "controller": meta.controller,
                "seed": meta.seed,
                "mode": mode,
                "started_at": started,
                "finished_at": finished,
                "status": status,
                "config": cfg.model_dump(mode="json"),
            },
        )
    except Exception as exc:  # psycopg.Error, OSError
        log.warning("run.register_failed", error=str(exc))


def _store_run_metrics(db_url: str, run_id: str, metrics: dict[str, Any]) -> None:
    """Ghi `run_metrics` (§9.3) cho trang Comparison; lỗi DB chỉ log."""
    from smartflow.storage.repository import upsert_run_metrics

    try:
        upsert_run_metrics(db_url, run_id, metrics)
    except Exception as exc:  # psycopg.Error, OSError
        log.warning("run_metrics.store_failed", error=str(exc))


def _store_vms_events(db_url: str, rows: list[dict[str, Any]]) -> None:
    """Ghi vms_events (§9.3) khi publish; lỗi DB chỉ log (không nằm trên control path)."""
    from smartflow.storage.repository import upsert_vms_events

    try:
        upsert_vms_events(db_url, rows)
    except Exception as exc:  # psycopg.Error, OSError
        log.warning("vms.store_failed", error=str(exc))


def _sumo_cmd(
    cfg: ScenarioConfig, net: Path, routes: Path, additionals: list[Path], run_dir: Path, seed: int
) -> list[str]:
    cmd = [
        binary("sumo"),
        "--net-file", str(net),
        "--route-files", str(routes),
        "--additional-files", ",".join(str(p) for p in additionals),
        "--begin", "0",
        "--end", f"{cfg.duration_s:g}",
        "--step-length", f"{cfg.step_length_s:g}",
        "--seed", str(seed),
        "--time-to-teleport", f"{cfg.sumo.time_to_teleport_s:g}",
        "--tripinfo-output", str(run_dir / "tripinfo.xml"),
        "--tripinfo-output.write-unfinished", "true",
        "--statistic-output", str(run_dir / "statistics.xml"),
        "--summary-output", str(run_dir / "summary.xml"),
        "--log", str(run_dir / "sumo.log"),
        "--no-step-log", "true",
        "--duration-log.disable", "true",
    ]  # fmt: skip
    if cfg.sumo.ignore_route_errors:
        cmd += ["--ignore-route-errors", "true"]
    if cfg.sumo.lateral_resolution_m is not None:
        cmd += ["--lateral-resolution", f"{cfg.sumo.lateral_resolution_m:g}"]
    return cmd


def run(
    cfg: ScenarioConfig,
    controller: str,
    seed: int,
    *,
    out_root: Path | None = None,
    run_id: str | None = None,
    mode: Mode = "eval",
    rtf: float | None = None,
    publish: bool = False,
    kafka_bootstrap: str | None = None,
    db_url: str | None = None,
    control_source: ControlSource | None = None,
) -> RunResult:
    """`db_url`: nếu có, ghi metadata run vào bảng `runs` + `run_metrics` (chỉ khi publish).
    `control_source`: nguồn lệnh operator ở mode live (mặc định Kafka `ops.sim.control`)."""
    if controller not in ALL_CONTROLLERS:
        raise ValueError(f"unknown controller {controller!r}; choose from {ALL_CONTROLLERS}")
    if mode == "live":
        publish = True
        if rtf is None or rtf <= 0:
            raise ValueError("live mode requires rtf > 0")
    if publish and kafka_bootstrap is None:
        raise ValueError("publish requires kafka_bootstrap")
    run_id = run_id or make_run_id(cfg.scenario_id, controller, seed)
    run_dir = (out_root or runs_dir()) / run_id
    run_dir.mkdir(parents=True, exist_ok=False)
    structlog.contextvars.bind_contextvars(run_id=run_id)
    started = datetime.now(UTC)
    t0 = time.perf_counter()
    log.info("run.start", scenario=cfg.scenario_id, controller=controller, seed=seed)

    files = build_network(cfg.network)
    net = sumolib.net.readNet(str(files.net), withPrograms=True)
    tables = phase_tables_from_net(net)
    routes = build_routes(cfg, files.net, seed, run_dir)

    additionals = [files.detectors]
    program_info: dict[str, Any] = {}
    # Live: nạp sẵn mọi program để đổi controller khi đang chạy (ADR-010).
    # Có nguồn lệnh (live, hoặc test truyền control_source) → nạp sẵn mọi program.
    controllable = mode == "live" or control_source is not None
    if controller == "webster" or controllable:
        plans = write_webster(cfg, net, routes, tables, run_dir / "webster.add.xml")
        additionals.append(run_dir / "webster.add.xml")
        program_info = {
            tls: {
                "cycle_s": p.cycle_s,
                "greens_s": p.greens_s,
                "Y": p.total_flow_ratio,
                "capped": p.capped,
            }
            for tls, p in plans.items()
        }
    if controller == "actuated" or controllable:
        write_actuated(cfg, tables, run_dir / "actuated.add.xml")
        additionals.append(run_dir / "actuated.add.xml")

    cmd = _sumo_cmd(cfg, files.net, routes, additionals, run_dir, seed)
    # Live dùng binary `sumo` qua TraCI (§3.2); eval theo cấu hình (mặc định libsumo).
    backend = "traci" if mode == "live" else cfg.sumo.backend
    conn = load_backend(backend)
    conn.start(cmd)
    events: list[SignalEvent] = []
    layouts = build_layouts(net, tables, cfg.observation.vehicle_length_m)
    observer = Observer(conn, layouts)
    meta_obj = RunMeta(run_id, cfg.scenario_id, controller, seed)
    publisher: RunPublisher | None = None
    edge_observer: EdgeObserver | None = None
    vehicle_sampler: VehicleSampler | None = None
    producer: EventProducer | None = None
    if publish and kafka_bootstrap is not None:
        producer = EventProducer(kafka_bootstrap)
        publisher = RunPublisher(
            producer,
            meta_obj,
            cfg.start_clock,
            {k: v.storage_capacity_veh for k, v in layouts.items()},
        )
        edge_observer = EdgeObserver(conn, net)
        vehicle_sampler = VehicleSampler(
            conn,
            geo_affine(conn, net.getBoundary()),
            cfg.observation.vehicle_sample_max,
        )
        if db_url is not None:
            _register_run(db_url, meta_obj, mode, started, None, "running", cfg)
    vms_rt: _VmsRuntime | None = None
    live: LiveControl | None = None
    signals_final: dict[str, str] = {}
    status = "failed"
    try:
        if cfg.vms:
            vms_rt = _setup_vms(
                cfg,
                conn,
                net,
                tables,
                layouts,
                controller,
                seed,
                run_id,
                mode,
                kafka_bootstrap,
                publisher.vms if publisher is not None else None,
            )
        signals = SignalSwitcher(
            conn, tables, cfg.control, controller, set_initial_program=controllable
        )

        observer.subscribe()
        if edge_observer is not None:
            edge_observer.subscribe()
        incidents = IncidentManager(conn, cfg.incidents)
        step = cfg.step_length_s
        n_steps = round(cfg.duration_s / step)
        decision_every = max(1, round(cfg.control.decision_interval_s / step))
        obs_every = max(1, round(cfg.observation.obs_interval_s / step))
        edge_every = max(1, round(cfg.observation.edge_obs_interval_s / step))
        if controllable:
            source = control_source
            if source is None and kafka_bootstrap is not None:
                source = KafkaControlSource(kafka_bootstrap, run_id)
            if source is not None:
                rt = vms_rt
                live = LiveControl(
                    source,
                    set_controller=signals.request,
                    trigger_incident=lambda lane, dur: incidents.add(lane, current_t[0], dur),
                    set_vms_p=(lambda p: rt.manager.set_compliance(p)) if rt is not None else None,
                )
        current_t = [0.0]

        def publish_state(t: float) -> None:
            if publisher is None:
                return
            publisher.tls_state(
                t,
                states=signals.states(),
                tls_controller=signals.tls_controller,
                controller=signals.controller,
                pending=signals.pending,
                paused=live.paused if live is not None else False,
                vms_p=vms_rt.manager.policy.compliance_p if vms_rt is not None else None,
                incidents=incidents.active_lanes,
                commands=live.log if live is not None else None,
            )

        wall_start = time.perf_counter()
        for k in range(n_steps):
            t = k * step
            current_t[0] = t
            if live is not None:
                live.apply(t)
                if live.paused:
                    paused_at = time.perf_counter()
                    while live.paused:
                        publish_state(t)
                        time.sleep(0.5)
                        live.apply(t)
                    wall_start += time.perf_counter() - paused_at
            incidents.apply(t)
            observer.update()
            obs = (
                observer.observe(t, signals.signal_info(t))
                if k % obs_every == 0 or k % decision_every == 0
                else None
            )
            ev = signals.step(t, obs, k % decision_every == 0, observer.phase_demand)
            if ev:
                events.extend(ev)
                if publisher is not None:
                    publisher.signals(ev)

            if k % obs_every == 0 and obs is not None:
                observer.record(obs)
                if publisher is not None:
                    publisher.traffic(obs)
                    publish_state(t)
                if vms_rt is not None:
                    closed = vms_rt.aggregator.push(obs)
                    if closed:
                        if vms_rt.provider is not None:
                            vms_rt.provider.on_window(closed)
                        vms_rt.manager.on_window(t, closed, obs)
            if vms_rt is not None:
                vms_rt.manager.step(t)
            if publisher is not None and edge_observer is not None and k % edge_every == 0:
                publisher.edges(t, edge_observer.read())
            if vehicle_sampler is not None and publisher is not None and k % obs_every == 0:
                publisher.vehicles(t, *vehicle_sampler.sample())
            conn.simulationStep()
            if vehicle_sampler is not None:
                vehicle_sampler.track()
            if mode == "live" and rtf is not None:
                ahead = wall_start + (t + step) / rtf - time.perf_counter()
                if ahead > 0:
                    time.sleep(ahead)
        if vms_rt is not None:
            vms_rt.manager.finish(n_steps * step)
        signals_final = dict(signals.tls_controller)
        status = "ok"
    finally:
        if vms_rt is not None:
            vms_rt.close()
        if live is not None:
            live.source.close()
        conn.close()
        if producer is not None:
            producer.flush()
        structlog.contextvars.unbind_contextvars("run_id")

    meta = {
        "run_id": run_id,
        "scenario_id": cfg.scenario_id,
        "controller": controller,
        "seed": seed,
    }
    start_clock = cfg.start_clock
    capacities = {k: v.storage_capacity_veh for k, v in layouts.items()}
    obs_df = pl.DataFrame(observer.rows).with_columns(
        (pl.lit(start_clock) + pl.duration(seconds=pl.col("sim_time"))).alias("event_time"),
        pl.col("intersection_id")
        .replace_strict(capacities, return_dtype=pl.Int64)
        .alias("storage_capacity_veh"),
        *(pl.lit(v).alias(k) for k, v in meta.items()),
    )
    obs_df.write_parquet(run_dir / "obs.parquet")
    pl.DataFrame(
        [
            {
                **meta,
                "sim_time": e.sim_time,
                "event_time": start_clock + timedelta(seconds=e.sim_time),
                "tls_id": e.tls_id,
                "kind": e.kind,
                "from_phase": e.from_phase,
                "to_phase": e.to_phase,
                "reason": e.reason,
            }
            for e in events
        ],
        schema_overrides={"to_phase": pl.Int64},
    ).write_parquet(run_dir / "signal_events.parquet")

    vms_info: dict[str, Any] = {}
    if vms_rt is not None:
        vms_info = {**vms_rt.manager.summary(), "model_version": vms_rt.model_version}
        vms_rows = [
            {**meta, **e, "event_time": start_clock + timedelta(seconds=e["sim_time"])}
            for e in vms_rt.manager.events
        ]
        pl.DataFrame(
            vms_rows,
            schema_overrides={"intersections": pl.List(pl.String)},
        ).write_parquet(run_dir / "vms_events.parquet")
        if publish and db_url is not None:
            _store_vms_events(db_url, vms_rows)

    digest = tripinfo_digest(run_dir / "tripinfo.xml")
    metrics = compute_run_metrics(
        run_dir, cfg.warmup_s, cfg.duration_s, cfg.evaluation.max_teleport_ratio
    ).to_dict()
    if vms_info:
        metrics.update({k: v for k, v in vms_info.items() if k.startswith("vms_")})
    wall = time.perf_counter() - t0
    (run_dir / "metrics.json").write_text(json.dumps(metrics, indent=2), encoding="utf-8")
    finished = datetime.now(UTC)
    if publish and db_url is not None:
        _register_run(db_url, meta_obj, mode, started, finished, status, cfg)
        _store_run_metrics(db_url, run_id, metrics)
    run_json = {
        **meta,
        "mode": mode,
        "rtf": rtf,
        "published": publish,
        "events_sent": producer.sent if producer is not None else 0,
        "delivery_errors": producer.errors if producer is not None else 0,
        "status": status,
        "started_at": started.isoformat(),
        "finished_at": finished.isoformat(),
        "wall_time_s": round(wall, 3),
        "backend": backend,
        "sumo_version": sumo_version(),
        "smartflow_version": version("smartflow"),
        "git_commit": _git_commit(),
        "sumo_command": cmd[1:],
        "tripinfo_sha256": digest,
        "incidents": incidents.log,
        "webster": program_info,
        "controller_final": signals_final,
        "control_log": live.log if live is not None else [],
        "vms": vms_info,
        "config": cfg.model_dump(mode="json"),
    }
    (run_dir / "run.json").write_text(
        json.dumps(run_json, indent=2, ensure_ascii=False), encoding="utf-8"
    )
    log.info("run.done", run_id=run_id, wall_time_s=round(wall, 1), teleports=metrics["teleports"])
    return RunResult(run_id, run_dir, digest, metrics, wall)
