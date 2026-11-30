"""Webster fixed-time (§6.3): `C0 = (1.5L + 5) / (1 − Y)`, green chia theo critical flow ratio `y_i`."""

import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from smartflow.control.phase_table import PhaseTable
from smartflow.schemas.config import TimingConfig, WebsterConfig


@dataclass(frozen=True, slots=True)
class WebsterPlan:
    cycle_s: float
    greens_s: tuple[float, ...]
    flow_ratios: tuple[float, ...]
    total_flow_ratio: float
    capped: bool  # True nếu Y bị chặn bởi max_flow_ratio


def critical_flow_ratios(
    table: PhaseTable,
    movement_flow_pcu_h: Mapping[tuple[str, str], float],
    saturation_flow_pcu_per_lane_h: float,
) -> list[float]:
    """`y_p = max` theo approach của (flow các movement pha p phục vụ) / (s × số làn vào phục vụ).

    Approach = edge của in_lane (id làn dạng `<edge>_<index>`).
    """
    ratios: list[float] = []
    for links in table.phase_links:
        flow_by_edge: dict[str, float] = {}
        lanes_by_edge: dict[str, set[str]] = {}
        for i in links:
            for movement in table.links[i]:
                in_lane = movement[0]
                edge = in_lane.rsplit("_", 1)[0]
                flow_by_edge[edge] = flow_by_edge.get(edge, 0.0) + movement_flow_pcu_h.get(
                    movement, 0.0
                )
                lanes_by_edge.setdefault(edge, set()).add(in_lane)
        ratios.append(
            max(
                (
                    flow_by_edge[e] / (saturation_flow_pcu_per_lane_h * len(lanes_by_edge[e]))
                    for e in flow_by_edge
                ),
                default=0.0,
            )
        )
    return ratios


def webster_plan(
    flow_ratios: Sequence[float], cfg: WebsterConfig, timing: TimingConfig
) -> WebsterPlan:
    n = len(flow_ratios)
    lost = n * cfg.lost_time_per_phase_s
    total = sum(flow_ratios)
    capped = total > cfg.max_flow_ratio
    y_total = min(total, cfg.max_flow_ratio)
    cycle = (1.5 * lost + 5.0) / (1.0 - y_total)
    cycle = min(max(cycle, cfg.cycle_min_s), cfg.cycle_max_s)
    effective = cycle - lost
    greens = [effective * y / total for y in flow_ratios] if total > 0 else [effective / n] * n
    greens = [min(max(g, timing.min_green_s), timing.max_green_s) for g in greens]
    rounded = tuple(float(math.floor(g + 0.5)) for g in greens)
    return WebsterPlan(
        cycle_s=sum(rounded) + n * (timing.yellow_s + timing.all_red_s),
        greens_s=rounded,
        flow_ratios=tuple(flow_ratios),
        total_flow_ratio=total,
        capped=capped,
    )
