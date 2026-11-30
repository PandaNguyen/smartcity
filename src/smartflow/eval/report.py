"""Report so sánh controller (§13): `summary.csv`, `summary.md`, `runs.csv`."""

import csv
import math
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

from smartflow.eval.stats import bootstrap_ci, mean, wilcoxon_signed_rank
from smartflow.schemas.config import EvaluationConfig


@dataclass(frozen=True, slots=True)
class MetricDef:
    key: str
    label: str
    better: Literal["lower", "higher"]


METRICS: tuple[MetricDef, ...] = (
    MetricDef("mean_waiting_time_s", "Mean waiting time / trip (s)", "lower"),
    MetricDef("mean_time_loss_s", "Mean time loss / trip (s)", "lower"),
    MetricDef("mean_travel_time_s", "Mean travel time (s)", "lower"),
    MetricDef("throughput", "Throughput (trips arrived)", "higher"),
    MetricDef("mean_depart_delay_s", "Mean depart delay (s)", "lower"),
    MetricDef("teleports", "Teleports", "lower"),
    MetricDef("mean_queue_veh", "Mean queue / intersection (veh)", "lower"),
)

RUN_COLUMNS = (
    "run_id",
    "scenario_id",
    "controller",
    "seed",
    "valid",
    "teleports",
    "teleport_ratio",
    "inserted",
    "waiting_to_insert",
    "trips",
    "unfinished",
    "mean_depart_delay_s",
    "mean_waiting_time_s",
    "mean_time_loss_s",
    "mean_travel_time_s",
    "throughput",
    "mean_queue_veh",
    "vms_rerouted",
    "vms_declined",
    "vms_guard_rejected",
    "vms_unchanged",
    "tripinfo_sha256",
)


@dataclass(frozen=True, slots=True)
class RunRecord:
    run_id: str
    scenario_id: str
    controller: str
    seed: int
    metrics: dict[str, Any]
    tripinfo_sha256: str

    @property
    def valid(self) -> bool:
        return bool(self.metrics["valid"])


def improvement_pct(baseline: float, candidate: float, better: Literal["lower", "higher"]) -> float:
    if baseline == 0 or math.isnan(baseline) or math.isnan(candidate):
        return float("nan")
    pct = (baseline - candidate) / baseline * 100
    return pct if better == "lower" else -pct


def summarize(
    records: Sequence[RunRecord], controllers: Sequence[str], cfg: EvaluationConfig
) -> list[dict[str, Any]]:
    baseline = cfg.baseline_controller if cfg.baseline_controller in controllers else None
    rows: list[dict[str, Any]] = []
    scenario_ids = sorted({r.scenario_id for r in records})
    for scenario_id in scenario_ids:
        valid = {
            (r.controller, r.seed): r for r in records if r.scenario_id == scenario_id and r.valid
        }
        for metric in METRICS:
            for ctrl in controllers:
                values = {
                    s: float(r.metrics[metric.key]) for (c, s), r in valid.items() if c == ctrl
                }
                vals = [values[s] for s in sorted(values)]
                lo, hi = bootstrap_ci(
                    vals,
                    resamples=cfg.bootstrap_resamples,
                    level=cfg.ci_level,
                    seed=cfg.bootstrap_seed,
                )
                row: dict[str, Any] = {
                    "scenario_id": scenario_id,
                    "metric": metric.key,
                    "controller": ctrl,
                    "n_valid": len(vals),
                    "mean": mean(vals),
                    "ci_low": lo,
                    "ci_high": hi,
                    "baseline": baseline or "",
                    "n_pairs": "",
                    "diff_mean": "",
                    "diff_ci_low": "",
                    "diff_ci_high": "",
                    "improvement_pct": "",
                    "wilcoxon_w_plus": "",
                    "wilcoxon_p": "",
                }
                if baseline is not None and ctrl != baseline:
                    base = {
                        s: float(r.metrics[metric.key])
                        for (c, s), r in valid.items()
                        if c == baseline
                    }
                    seeds = sorted(set(values) & set(base))
                    diffs = [values[s] - base[s] for s in seeds]
                    dlo, dhi = bootstrap_ci(
                        diffs,
                        resamples=cfg.bootstrap_resamples,
                        level=cfg.ci_level,
                        seed=cfg.bootstrap_seed,
                    )
                    w, p = wilcoxon_signed_rank(diffs) if diffs else (float("nan"), float("nan"))
                    row.update(
                        n_pairs=len(seeds),
                        diff_mean=mean(diffs),
                        diff_ci_low=dlo,
                        diff_ci_high=dhi,
                        improvement_pct=improvement_pct(
                            mean([base[s] for s in seeds]),
                            mean([values[s] for s in seeds]),
                            metric.better,
                        ),
                        wilcoxon_w_plus=w,
                        wilcoxon_p=p,
                    )
                rows.append(row)
    return rows


def _fmt(value: Any, digits: int = 2) -> str:
    if value == "" or value is None:
        return "—"
    if isinstance(value, float):
        return "—" if math.isnan(value) else f"{value:.{digits}f}"
    return str(value)


def write_report(
    out_dir: Path,
    records: Sequence[RunRecord],
    controllers: Sequence[str],
    seeds: Sequence[int],
    cfg: EvaluationConfig,
    header: dict[str, str],
) -> list[dict[str, Any]]:
    out_dir.mkdir(parents=True, exist_ok=True)
    rows = summarize(records, controllers, cfg)

    with (out_dir / "summary.csv").open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]) if rows else ["metric"])
        writer.writeheader()
        writer.writerows(rows)

    run_rows = [
        {
            "run_id": r.run_id,
            "scenario_id": r.scenario_id,
            "controller": r.controller,
            "seed": r.seed,
            "tripinfo_sha256": r.tripinfo_sha256,
            **{k: r.metrics[k] for k in RUN_COLUMNS if k in r.metrics},
        }
        for r in sorted(
            records, key=lambda r: (r.scenario_id, controllers.index(r.controller), r.seed)
        )
    ]
    with (out_dir / "runs.csv").open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(RUN_COLUMNS))
        writer.writeheader()
        writer.writerows(run_rows)

    level = round(cfg.ci_level * 100)
    lines = ["# SmartFlow eval report", ""]
    lines += [f"- {k}: {v}" for k, v in header.items()]
    lines += [
        f"- Controllers: {', '.join(controllers)}",
        f"- Seeds: {', '.join(map(str, seeds))} (N = {len(seeds)})",
        f"- Baseline cho paired diff: `{cfg.baseline_controller}`",
        f"- CI: {level}% percentile bootstrap ({cfg.bootstrap_resamples} resamples); "
        "Wilcoxon signed-rank exact, two-sided",
        f"- Run có teleports/inserted > {cfg.max_teleport_ratio:.0%} bị đánh dấu invalid và loại khỏi so sánh.",
        "- Improvement(%) = (baseline − candidate) / baseline × 100 (đảo dấu cho throughput); "
        "dương = tốt hơn baseline.",
        "",
    ]
    invalid = [r for r in records if not r.valid]
    if invalid:
        lines += ["**Invalid runs:** " + ", ".join(f"`{r.run_id}`" for r in invalid), ""]

    for scenario_id in sorted({r.scenario_id for r in records}):
        lines += [f"## Scenario `{scenario_id}`", ""]
        for metric in METRICS:
            lines += [
                f"### {metric.label} — {metric.better} is better",
                "",
                f"| Controller | n | Mean [{level}% CI] | Δ vs baseline [{level}% CI] | Improvement % | Wilcoxon p |",
                "|---|---|---|---|---|---|",
            ]
            for row in rows:
                if row["scenario_id"] != scenario_id or row["metric"] != metric.key:
                    continue
                diff = (
                    f"{_fmt(row['diff_mean'])} [{_fmt(row['diff_ci_low'])}, {_fmt(row['diff_ci_high'])}]"
                    if row["diff_mean"] != ""
                    else "—"
                )
                lines.append(
                    f"| {row['controller']} | {row['n_valid']} | "
                    f"{_fmt(row['mean'])} [{_fmt(row['ci_low'])}, {_fmt(row['ci_high'])}] | {diff} | "
                    f"{_fmt(row['improvement_pct'], 1)} | {_fmt(row['wilcoxon_p'], 3)} |"
                )
            lines.append("")

    has_vms = any("vms_rerouted" in r.metrics for r in records)
    vms_cols = " Rerouted | Declined | Guard rejected |" if has_vms else ""
    lines += [
        "## Runs",
        "",
        "| Run | Controller | Seed | Valid | Teleports | Teleport ratio | Mean depart delay (s) | "
        f"Waiting to insert |{vms_cols}",
        "|---|---|---|---|---|---|---|---|" + ("---|---|---|" if has_vms else ""),
    ]
    for rr in run_rows:
        vms_vals = (
            f" {rr.get('vms_rerouted', '—')} | {rr.get('vms_declined', '—')} | "
            f"{rr.get('vms_guard_rejected', '—')} |"
            if has_vms
            else ""
        )
        lines.append(
            f"| `{rr['run_id']}` | {rr['controller']} | {rr['seed']} | {'yes' if rr['valid'] else 'NO'} | "
            f"{rr['teleports']} | {rr['teleport_ratio']:.4f} | {_fmt(rr['mean_depart_delay_s'])} | "
            f"{rr['waiting_to_insert']} |{vms_vals}"
        )
    lines.append("")
    (out_dir / "summary.md").write_text("\n".join(lines), encoding="utf-8")
    return rows
