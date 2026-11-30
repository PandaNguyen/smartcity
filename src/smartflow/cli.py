"""SmartFlow command-line interface (§11.4)."""

from importlib.metadata import version
from pathlib import Path
from typing import Annotated, Any

import typer

app = typer.Typer(
    name="smartflow",
    help="SmartFlow — urban traffic Digital Twin.",
    no_args_is_help=True,
)
net_app = typer.Typer(help="Network tools.", no_args_is_help=True)
app.add_typer(net_app, name="net")
kafka_app = typer.Typer(help="Kafka tools.", no_args_is_help=True)
app.add_typer(kafka_app, name="kafka")
db_app = typer.Typer(help="TimescaleDB tools.", no_args_is_help=True)
app.add_typer(db_app, name="db")
stream_app = typer.Typer(help="Flink stream job.", no_args_is_help=True)
app.add_typer(stream_app, name="stream")
dataset_app = typer.Typer(help="Dataset cho congestion prediction (§7.3).", no_args_is_help=True)
app.add_typer(dataset_app, name="dataset")
predict_app = typer.Typer(help="prediction-service (§9.2).", no_args_is_help=True)
app.add_typer(predict_app, name="predict")


@kafka_app.command("create-topics")
def kafka_create_topics() -> None:
    """Tạo topic trong infrastructure/kafka/topics.yaml (chỉ tạo topic còn thiếu)."""
    from smartflow.messaging.topics import create_topics
    from smartflow.settings import kafka_bootstrap

    for name, state in sorted(create_topics(kafka_bootstrap()).items()):
        typer.echo(f"{state:8s} {name}")


@db_app.command("import-runs")
def db_import_runs(
    runs: Annotated[str, typer.Option(help="Glob thư mục run")] = "data/runs/*",
) -> None:
    """Nạp run.json + metrics.json của các run (Phase 1/3) vào bảng runs + run_metrics (idempotent)."""
    from pathlib import Path

    from smartflow.paths import project_root
    from smartflow.settings import db_url
    from smartflow.storage.importer import import_runs

    pattern = Path(runs)
    base = pattern if pattern.is_absolute() else project_root() / pattern
    run_dirs = sorted(p for p in base.parent.glob(base.name) if p.is_dir())
    imported, skipped = import_runs(db_url(), run_dirs)
    typer.echo(f"imported: {imported}, skipped (no run.json/metrics.json): {skipped}")


@db_app.command("migrate")
def db_migrate() -> None:
    """Áp migration SQL chưa chạy (src/smartflow/storage/migrations)."""
    from smartflow.settings import db_url
    from smartflow.storage.repository import migrate

    applied = migrate(db_url())
    typer.echo("applied: " + (", ".join(applied) if applied else "(none)"))


@stream_app.command("jobs")
def stream_jobs() -> None:
    """Liệt kê job Flink của SmartFlow (mỗi run một job, ADR-008)."""
    from smartflow.settings import flink_rest
    from smartflow.stream.flink import list_jobs

    for job in list_jobs(flink_rest()):
        typer.echo(f"{job['state']:10s} {job['jid']} {job['name']}")


@stream_app.command("cancel")
def stream_cancel(job_id: Annotated[str, typer.Option()]) -> None:
    """Cancel 1 job Flink (vd. job mồ côi khi CLI bị ngắt giữa chừng)."""
    from smartflow.settings import flink_rest
    from smartflow.stream.flink import cancel_job

    cancel_job(flink_rest(), job_id)
    typer.echo(f"cancel requested: {job_id}")


@app.callback()
def main() -> None:
    """SmartFlow — urban traffic Digital Twin."""
    from smartflow.log import configure

    configure()


@app.command("version")
def version_cmd() -> None:
    """Print the installed smartflow version."""
    typer.echo(version("smartflow"))


@net_app.command("build")
def net_build(
    network: Annotated[
        str, typer.Option(help="Tên thư mục trong simulation/networks/")
    ] = "grid3x3",
    force: Annotated[bool, typer.Option(help="Build lại dù input không đổi")] = False,
) -> None:
    """Build network + detectors (idempotent)."""
    from smartflow.sim.netbuild import build_network

    files = build_network(network, force=force)
    typer.echo(files.net)


@net_app.command("geojson")
def net_geojson(
    network: Annotated[str, typer.Option(help="Tên thư mục trong simulation/networks/")],
) -> None:
    """Xuất edges + junctions (lon/lat) ra simulation/networks/<name>/network.geojson."""
    from smartflow.sim.geo import write_geojson
    from smartflow.sim.netbuild import build_network

    files = build_network(network)
    out = files.directory / "network.geojson"
    n = write_geojson(files.net, out)
    typer.echo(f"{out} ({n} features)")


def _overrides(duration: float | None, warmup: float | None) -> dict[str, Any] | None:
    out: dict[str, Any] = {}
    if duration is not None:
        out["duration_s"] = duration
    if warmup is not None:
        out["warmup_s"] = warmup
    return out or None


@app.command("run")
def run_cmd(
    scenario: Annotated[str, typer.Option(help="Tên scenario hoặc đường dẫn YAML")],
    controller: Annotated[str, typer.Option(help="fixed | webster | actuated | maxpressure")],
    seed: Annotated[int, typer.Option()] = 1,
    duration: Annotated[float | None, typer.Option(help="Ghi đè duration_s")] = None,
    warmup: Annotated[float | None, typer.Option(help="Ghi đè warmup_s")] = None,
    mode: Annotated[str, typer.Option(help="eval | live")] = "eval",
    rtf: Annotated[float | None, typer.Option(help="Real-time factor (live)")] = None,
    publish: Annotated[
        bool, typer.Option(help="Publish telemetry lên Kafka (live luôn bật)")
    ] = False,
    vms_p: Annotated[float | None, typer.Option(help="Compliance p của VMS (§8)")] = None,
    run_id: Annotated[
        str | None, typer.Option(help="Đặt run_id (API dùng để biết id trước khi run bắt đầu)")
    ] = None,
) -> None:
    """Chạy 1 run; in run_dir và SHA-256 của tripinfo (bỏ header).

    Khi publish: tự submit job Flink riêng cho run, cuối run drain job (ADR-008)."""
    import polars as pl

    from smartflow.settings import db_url, flink_rest, kafka_bootstrap
    from smartflow.sim.runner import make_run_id, run
    from smartflow.sim.scenario import load_scenario
    from smartflow.stream.session import stream_session

    if mode not in ("eval", "live"):
        raise typer.BadParameter("mode must be eval or live")
    overrides = _overrides(duration, warmup) or {}
    if vms_p is not None:
        overrides["vms_policy"] = {"compliance_p": vms_p}
    cfg = load_scenario(scenario, overrides or None)
    publishing = publish or mode == "live"
    run_id = run_id or make_run_id(cfg.scenario_id, controller, seed)

    def _run() -> Any:
        return run(
            cfg,
            controller,
            seed,
            run_id=run_id,
            mode=mode,  # type: ignore[arg-type]
            rtf=rtf,
            publish=publishing,
            kafka_bootstrap=kafka_bootstrap() if publishing else None,
            db_url=db_url() if publishing else None,
        )

    if publishing:
        with stream_session(flink_rest(), db_url(), run_id) as session:
            result = _run()
            session.expected_rows = pl.read_parquet(result.run_dir / "obs.parquet").height
        typer.echo(f"stream: {session.summary}")
    else:
        result = _run()
    typer.echo(f"run_dir: {result.run_dir}")
    typer.echo(f"tripinfo_sha256: {result.tripinfo_sha256}")


def _run_dir(run_id: str) -> Any:
    from smartflow.paths import runs_dir

    path = runs_dir() / run_id
    if not (path / "obs.parquet").exists():
        raise typer.BadParameter(f"{path / 'obs.parquet'} not found")
    return path


@app.command("replay")
def replay_cmd(
    run_id: Annotated[str, typer.Option()],
    speedup: Annotated[float, typer.Option(help="Giây sim phát trong 1 giây wall-clock")] = 50,
    clone_intersections: Annotated[int, typer.Option(help="Số bản sao mỗi intersection")] = 1,
    max_sim_seconds: Annotated[float | None, typer.Option(help="Chỉ phát N giây sim đầu")] = None,
) -> None:
    """Phát lại obs.parquet lên sim.traffic.raw qua 1 job Flink riêng (giữ run_id → sink idempotent)."""
    from dataclasses import asdict

    from smartflow.settings import db_url, flink_rest, kafka_bootstrap
    from smartflow.stream.replay import replay
    from smartflow.stream.session import stream_session

    with stream_session(flink_rest(), db_url(), run_id) as session:
        stats = replay(
            _run_dir(run_id),
            kafka_bootstrap(),
            speedup=speedup,
            clone_intersections=clone_intersections,
            max_sim_seconds=max_sim_seconds,
        )
        session.expected_rows = stats.events
    for k, v in asdict(stats).items():
        typer.echo(f"{k}: {v}")
    typer.echo(f"stream: {session.summary}")


@app.command("ingest")
def ingest_cmd(
    site: Annotated[
        str, typer.Option(help="Tên site (simulation/ingest/<site>/site.yaml) hoặc YAML")
    ],
    camera: Annotated[Path | None, typer.Option(help="CSV số đếm camera")] = None,
    gps: Annotated[Path | None, typer.Option(help="CSV điểm GPS probe")] = None,
    speedup: Annotated[float, typer.Option(help="Giây dữ liệu / giây wall-clock; 0 = tối đa")] = 0,
    dry_run: Annotated[bool, typer.Option(help="Chỉ đọc + chuẩn hóa, không gửi Kafka")] = False,
    stream: Annotated[bool, typer.Option(help="Bọc trong 1 job Flink riêng (ADR-008)")] = True,
) -> None:
    """Dữ liệu thật (camera, GPS) → traffic_obs/edge_obs trên analytics path (ADR-014)."""
    import json

    from smartflow.ingest.run import collect, publish
    from smartflow.ingest.site import load_site

    try:
        report = collect(load_site(site), camera, gps)
    except (FileNotFoundError, ValueError) as exc:
        raise typer.BadParameter(str(exc)) from exc
    typer.echo(json.dumps(report.summary(), ensure_ascii=False, indent=2))
    if dry_run:
        typer.echo("dry-run: không gửi Kafka")
        return
    publish(report, speedup=speedup, stream=stream)
    if report.published is not None:
        typer.echo(f"run_id: {report.published.run_id}")
        typer.echo(f"wall_s: {report.published.wall_s:.2f}")
    if report.stream:
        typer.echo(f"stream: {report.stream}")


@app.command("bench")
def bench_cmd(
    run_id: Annotated[str, typer.Option()],
    speedup: Annotated[float, typer.Option()] = 50,
    clone_intersections: Annotated[int, typer.Option()] = 100,
    max_sim_seconds: Annotated[float | None, typer.Option(help="Chỉ phát N giây sim đầu")] = None,
) -> None:
    """Replay + đo throughput, latency p50/p95, consumer lag; ghi thêm vào docs/benchmarks.md."""
    import json
    import subprocess
    from datetime import datetime

    from smartflow.paths import project_root, reports_dir
    from smartflow.settings import db_url, flink_rest, kafka_bootstrap
    from smartflow.stream.bench import append_markdown, result_dict, run_bench

    out_dir = reports_dir() / "bench" / datetime.now().strftime("%Y%m%d%H%M%S")
    result = run_bench(
        _run_dir(run_id),
        kafka_bootstrap(),
        db_url(),
        flink_rest(),
        speedup=speedup,
        clone_intersections=clone_intersections,
        max_sim_seconds=max_sim_seconds,
        out_dir=out_dir,
    )
    docker = subprocess.run(
        ["docker", "info", "--format", "{{.NCPU}} CPU, {{.MemTotal}} B RAM"],
        capture_output=True,
        text=True,
    ).stdout.strip()
    (out_dir / "result.json").write_text(
        json.dumps(result_dict(result), indent=2), encoding="utf-8"
    )
    append_markdown(
        project_root() / "docs" / "benchmarks.md",
        result,
        {
            "run_id": run_id,
            "speedup": speedup,
            "clone_intersections": clone_intersections,
            "max_sim_seconds": max_sim_seconds,
        },
        {"docker_vm": docker, "lag_csv": str(out_dir.relative_to(project_root()) / "lag.csv")},
    )
    typer.echo(json.dumps(result_dict(result), indent=2, default=str))


@stream_app.command("verify")
def stream_verify(
    run_id: Annotated[str, typer.Option()],
    window: Annotated[int, typer.Option(help="window_s: 10 | 60 | 300")] = 60,
    rel_tol: Annotated[float, typer.Option(help="Sai lệch tương đối cho phép")] = 0.01,
) -> None:
    """AC 2.1: so traffic_agg trong TimescaleDB với aggregation offline từ obs.parquet."""
    import json

    import yaml

    from smartflow.paths import config_dir
    from smartflow.schemas.config import CongestionThresholds
    from smartflow.settings import db_url
    from smartflow.stream.verify import verify_run

    # Cùng nguồn ngưỡng với job Flink (`smartflow stream render` đọc defaults.yaml).
    defaults = yaml.safe_load((config_dir() / "defaults.yaml").read_text(encoding="utf-8"))
    thresholds = CongestionThresholds.model_validate(
        defaults["observation"]["congestion_thresholds"]
    )
    result = verify_run(db_url(), _run_dir(run_id), window, thresholds, rel_tol)
    typer.echo(json.dumps(result, indent=2, default=str))
    if not result["pass"]:
        raise typer.Exit(1)


@app.command("eval")
def eval_cmd(
    scenario: Annotated[str, typer.Option()],
    controllers: Annotated[str, typer.Option(help="Danh sách, phân cách bằng dấu phẩy")] = (
        "fixed,webster,actuated,maxpressure"
    ),
    seeds: Annotated[str, typer.Option(help="Ví dụ 1-5 hoặc 1,3,5")] = "1-5",
    jobs: Annotated[int, typer.Option(help="Số run song song")] = 1,
    duration: Annotated[float | None, typer.Option(help="Ghi đè duration_s")] = None,
    warmup: Annotated[float | None, typer.Option(help="Ghi đè warmup_s")] = None,
    vms_p: Annotated[
        str | None, typer.Option(help="Sweep compliance p của VMS, ví dụ 0,0.2,0.4,0.6")
    ] = None,
) -> None:
    """Chạy scenario × controllers × seeds (× p của VMS) và sinh reports/<ts>/summary.{csv,md}."""
    from smartflow.eval.batch import parse_ps, parse_seeds, run_eval

    out = run_eval(
        scenario,
        [c.strip() for c in controllers.split(",") if c.strip()],
        parse_seeds(seeds),
        jobs=jobs,
        overrides=_overrides(duration, warmup),
        vms_ps=parse_ps(vms_p) if vms_p is not None else None,
    )
    typer.echo(out)


def _defaults_config(scenario: str = "rush_hour") -> Any:
    """Config hiện hành (defaults.yaml + 1 scenario grid) cho prediction/thresholds."""
    from smartflow.sim.scenario import load_scenario

    return load_scenario(scenario)


@dataset_app.command("build")
def dataset_build(
    runs: Annotated[str, typer.Option(help="Glob thư mục run")] = "data/runs/*",
) -> None:
    """obs.parquet của các eval run → data/datasets/<ts>/dataset.parquet (feature + target)."""
    from datetime import datetime
    from pathlib import Path

    from smartflow.paths import datasets_dir, project_root
    from smartflow.prediction.dataset import build_dataset

    pattern = Path(runs)
    base = pattern if pattern.is_absolute() else project_root() / pattern
    run_dirs = [p for p in base.parent.glob(base.name) if p.is_dir()]
    out = datasets_dir() / datetime.now().strftime("%Y%m%d%H%M%S")
    path = build_dataset(run_dirs, _defaults_config(), out)
    typer.echo(path)


@app.command("train")
def train_cmd(
    target: Annotated[str, typer.Option(help="Chỉ hỗ trợ queue_total (§7.1)")] = "queue_total",
    horizon: Annotated[int, typer.Option(help="Horizon (s), thuộc prediction.horizons_s")] = 300,
    dataset: Annotated[
        str | None, typer.Option(help="dataset.parquet; mặc định bản mới nhất")
    ] = None,
) -> None:
    """Train XGBoost, đánh giá hold-out vs persistence; ghi model + reports/prediction/<version>/."""
    import json
    from pathlib import Path

    from smartflow.paths import datasets_dir, reports_dir
    from smartflow.prediction.model import congestion_models_dir
    from smartflow.prediction.train import train

    if target != "queue_total":
        raise typer.BadParameter("only queue_total is supported")
    if dataset is None:
        found = sorted(datasets_dir().glob("*/dataset.parquet"))
        if not found:
            raise typer.BadParameter("no dataset; run `smartflow dataset build` first")
        path = found[-1]
    else:
        path = Path(dataset)
    cfg = _defaults_config()
    result = train(
        path,
        cfg.prediction,
        cfg.observation.congestion_thresholds,
        horizon,
        congestion_models_dir(),
        reports_dir() / "prediction",
    )
    typer.echo(f"model: {result.model_dir}")
    typer.echo(f"report: {result.report_dir / 'report.md'}")
    typer.echo(json.dumps(result.holdout, indent=2))
    typer.echo(f"AC 3.1 MAE model < persistence: {'PASS' if result.accepted else 'FAIL'}")
    if not result.accepted:
        raise typer.Exit(1)


@predict_app.command("serve")
def predict_serve(
    model: Annotated[
        str, typer.Option(help="Version trong data/models/congestion/ hoặc latest")
    ] = ("latest"),
    run_id: Annotated[str | None, typer.Option(help="Chỉ xử lý 1 run")] = None,
    from_beginning: Annotated[bool, typer.Option(help="Đọc topic agg từ đầu")] = False,
    idle_exit_s: Annotated[
        float | None, typer.Option(help="Thoát khi không có message trong N giây")
    ] = None,
    group_id: Annotated[str, typer.Option()] = "smartflow-prediction-service",
) -> None:
    """Consume analytics.traffic.agg (10 s) → analytics.traffic.prediction + bảng predictions."""
    from smartflow.prediction.model import Predictor, resolve_model_dir
    from smartflow.prediction.service import serve
    from smartflow.settings import db_url, kafka_bootstrap
    from smartflow.sim.scenario import load_scenario

    cfg = _defaults_config()
    predictor = Predictor(resolve_model_dir(model), cfg.observation.congestion_thresholds)
    service = serve(
        predictor,
        load_scenario,
        kafka_bootstrap(),
        db_url(),
        run_id=run_id,
        from_beginning=from_beginning,
        idle_exit_s=idle_exit_s,
        group_id=group_id,
    )
    typer.echo(f"predictions: {service.predictions}")
    for rid, st in service.runs.items():
        typer.echo(f"{rid}: last_window={st.last_done} late_dropped={st.late}")


@app.command("api")
def api_cmd(
    host: Annotated[str, typer.Option()] = "127.0.0.1",
    port: Annotated[int, typer.Option()] = 8000,
) -> None:
    """FastAPI + WebSocket (Phase 4). Serve frontend/dist ở `/` nếu đã build."""
    import uvicorn

    from smartflow.api.app import create_app, default_deps

    uvicorn.run(create_app(default_deps()), host=host, port=port, log_level="info")
