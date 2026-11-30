"""`smartflow eval`: chạy scenario × controllers × seeds (song song theo process), sinh report."""

from collections.abc import Sequence
from concurrent.futures import ProcessPoolExecutor
from datetime import datetime
from pathlib import Path
from typing import Any

from smartflow.eval.report import RunRecord, write_report
from smartflow.log import configure, get_logger
from smartflow.paths import reports_dir
from smartflow.sim.runner import run
from smartflow.sim.scenario import deep_merge, load_scenario

log = get_logger(__name__)


def parse_seeds(text: str) -> list[int]:
    """`1-5`, `1,3,7`, `1-3,8`."""
    seeds: list[int] = []
    for part in text.split(","):
        part = part.strip()
        if "-" in part:
            a, b = part.split("-", 1)
            seeds.extend(range(int(a), int(b) + 1))
        elif part:
            seeds.append(int(part))
    if not seeds:
        raise ValueError(f"no seeds in {text!r}")
    return sorted(set(seeds))


def parse_ps(text: str) -> list[float]:
    """`0,0.2,0.4` → compliance rate p ∈ [0, 1] (§8)."""
    ps = [float(x) for x in text.split(",") if x.strip()]
    if not ps or any(not 0 <= p <= 1 for p in ps):
        raise ValueError(f"vms p must be in [0, 1]: {text!r}")
    return sorted(set(ps))


def variant_label(controller: str, p: float | None) -> str:
    return controller if p is None else f"{controller}@p={p:g}"


def _one(
    args: tuple[str, dict[str, Any] | None, str, int, Path | None, float | None],
) -> RunRecord:
    scenario, overrides, controller, seed, out_root, p = args
    configure()
    if p is not None:
        overrides = deep_merge(overrides or {}, {"vms_policy": {"compliance_p": p}})
    cfg = load_scenario(scenario, overrides)
    result = run(cfg, controller, seed, out_root=out_root)
    return RunRecord(
        result.run_id,
        cfg.scenario_id,
        variant_label(controller, p),
        seed,
        result.metrics,
        result.tripinfo_sha256,
    )


def run_eval(
    scenario: str,
    controllers: Sequence[str],
    seeds: Sequence[int],
    *,
    jobs: int = 1,
    overrides: dict[str, Any] | None = None,
    runs_root: Path | None = None,
    report_root: Path | None = None,
    vms_ps: Sequence[float] | None = None,
) -> Path:
    """`vms_ps`: sweep compliance p (§8); mỗi p là 1 biến thể `controller@p=<p>`, baseline = p nhỏ nhất."""
    cfg = load_scenario(scenario, overrides)
    if vms_ps is not None and not cfg.vms:
        raise ValueError(f"scenario {cfg.scenario_id!r} has no VMS; --vms-p needs one")
    ps: list[float | None] = list(vms_ps) if vms_ps is not None else [None]
    tasks = [
        (scenario, overrides, c, s, runs_root, p) for c in controllers for p in ps for s in seeds
    ]
    variants = [variant_label(c, p) for c in controllers for p in ps]
    eval_cfg = cfg.evaluation
    if vms_ps is not None:
        eval_cfg = eval_cfg.model_copy(
            update={"baseline_controller": variant_label(controllers[0], ps[0])}
        )
    log.info(
        "eval.start",
        scenario=cfg.scenario_id,
        controllers=list(controllers),
        vms_ps=vms_ps,
        seeds=list(seeds),
        jobs=jobs,
    )
    if jobs <= 1:
        records = [_one(t) for t in tasks]
    else:
        # Mỗi run một process mới (libsumo giữ state toàn cục trong process).
        with ProcessPoolExecutor(max_workers=jobs, max_tasks_per_child=1) as pool:
            records = list(pool.map(_one, tasks))
    out_dir = (report_root or reports_dir()) / datetime.now().strftime("%Y%m%d%H%M%S")
    header = {
        "Scenario": f"`{cfg.scenario_id}` (network `{cfg.network}`)",
        "Duration / warm-up": f"{cfg.duration_s:g} s / {cfg.warmup_s:g} s sim",
    }
    if cfg.vms:
        header["VMS"] = ", ".join(
            f"`{v.vms_id}` @ `{v.edge}` → {'/'.join(v.downstream)}" for v in cfg.vms
        )
        pol = cfg.vms_policy
        header["VMS policy"] = (
            f"trigger `{pol.trigger}`, model `{cfg.prediction.model}`, "
            f"max_reroute_per_min {pol.max_reroute_per_min}, cost {pol.cost.model_dump()}, "
            f"hold {pol.hold_s:g} s"
        )
    write_report(out_dir, records, variants, list(seeds), eval_cfg, header=header)
    log.info("eval.done", report=str(out_dir))
    return out_dir
