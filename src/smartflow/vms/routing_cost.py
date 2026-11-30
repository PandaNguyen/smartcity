"""Edge effort cho reroute khi VMS active (§8): `cost_e = α·T_e + β·Q_e + γ·C_e`.

- `T_e`: travel time hiện tại của edge (s, `edge.getTraveltime`).
- `Q_e`: queue chuẩn hóa = queue_veh của approach / capacity approach (Σ E2 length / 7.5); 0 nếu edge
  không phải approach của intersection có đèn.
- `C_e`: trọng số `level_weight[level]` của intersection mà edge đi vào (level dự báo hoặc hiện tại).
"""

from collections.abc import Mapping

from smartflow.schemas.config import VmsCost


def edge_costs(
    travel_time_s: Mapping[str, float],
    queue_norm: Mapping[str, float],
    level_weight_by_edge: Mapping[str, float],
    cost: VmsCost,
) -> dict[str, float]:
    return {
        e: cost.alpha * t
        + cost.beta_s * queue_norm.get(e, 0.0)
        + cost.gamma_s * level_weight_by_edge.get(e, 0.0)
        for e, t in travel_time_s.items()
    }
