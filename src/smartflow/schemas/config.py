"""Config models loaded from YAML (§4.5). Mọi ngưỡng nằm trong YAML (§14), không có default ở đây."""

import itertools
from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

VehicleClass = Literal["car", "motorcycle", "bus", "truck"]


class _Frozen(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")


class ProfilePoint(_Frozen):
    t: float = Field(ge=0)
    k: float = Field(ge=0)


class BaseFlow(_Frozen):
    from_edge: str
    to_edge: str
    vph: float = Field(gt=0)


class DemandConfig(_Frozen):
    interval_s: float = Field(gt=0)
    profile: tuple[ProfilePoint, ...] = Field(min_length=1)
    base_flows: tuple[BaseFlow, ...] = Field(min_length=1)

    @field_validator("profile")
    @classmethod
    def _sorted(cls, v: tuple[ProfilePoint, ...]) -> tuple[ProfilePoint, ...]:
        if any(b.t <= a.t for a, b in itertools.pairwise(v)):
            raise ValueError("profile points must have strictly increasing t")
        return v


class Incident(_Frozen):
    lane: str
    start_s: float = Field(ge=0)
    end_s: float
    action: Literal["close"]

    @model_validator(mode="after")
    def _order(self) -> "Incident":
        if self.end_s <= self.start_s:
            raise ValueError("incident end_s must be > start_s")
        return self


class TimingConfig(_Frozen):
    """PhaseManager timing (§6.2)."""

    yellow_s: float = Field(gt=0)
    all_red_s: float = Field(ge=0)
    min_green_s: float = Field(gt=0)
    max_green_s: float = Field(gt=0)
    max_red_s: float = Field(gt=0)

    @model_validator(mode="after")
    def _order(self) -> "TimingConfig":
        if self.max_green_s < self.min_green_s:
            raise ValueError("max_green_s must be >= min_green_s")
        return self


class ControlConfig(_Frozen):
    decision_interval_s: float = Field(gt=0)
    timing: TimingConfig


class CongestionThresholds(_Frozen):
    medium: float = Field(gt=0)
    high: float = Field(gt=0)

    @model_validator(mode="after")
    def _order(self) -> "CongestionThresholds":
        if self.high <= self.medium:
            raise ValueError("high threshold must be > medium threshold")
        return self


class ObservationConfig(_Frozen):
    obs_interval_s: float = Field(gt=0)
    edge_obs_interval_s: float = Field(gt=0)
    vehicle_length_m: float = Field(gt=0)
    vehicle_sample_max: int = Field(ge=0)  # ADR-012: số xe tối đa gửi cho 3D khi publish
    congestion_thresholds: CongestionThresholds


class WebsterConfig(_Frozen):
    saturation_flow_pcu_per_lane_h: float = Field(gt=0)
    pcu: dict[VehicleClass, float]
    lost_time_per_phase_s: float = Field(ge=0)
    cycle_min_s: float = Field(gt=0)
    cycle_max_s: float = Field(gt=0)
    max_flow_ratio: float = Field(gt=0, lt=1)


class SumoConfig(_Frozen):
    backend: Literal["libsumo", "traci"]
    time_to_teleport_s: float
    lateral_resolution_m: float | None  # ADR-003: None = sublane tắt
    ignore_route_errors: bool  # ADR-009: incident đóng làn có thể làm route mất kết nối


class EvaluationConfig(_Frozen):
    """§13."""

    max_teleport_ratio: float = Field(ge=0)  # run có teleports/inserted vượt ngưỡng → invalid
    baseline_controller: str
    bootstrap_resamples: int = Field(gt=0)
    ci_level: float = Field(gt=0, lt=1)
    bootstrap_seed: int


CongestionLevel = Literal["LOW", "MEDIUM", "HIGH"]


class XGBoostConfig(_Frozen):
    n_estimators: int = Field(gt=0)
    max_depth: int = Field(gt=0)
    learning_rate: float = Field(gt=0)
    subsample: float = Field(gt=0, le=1)
    colsample_bytree: float = Field(gt=0, le=1)
    seed: int


class PredictionConfig(_Frozen):
    """§7, ADR-009. Feature tính trên cửa sổ TUMBLE `agg_window_s` (cùng định nghĩa job Flink)."""

    agg_window_s: int = Field(gt=0)
    horizons_s: tuple[int, ...] = Field(min_length=1)
    default_horizon_s: int = Field(gt=0)
    lags_s: tuple[int, ...] = Field(min_length=1)
    rolling_s: tuple[int, ...] = Field(min_length=1)
    train_scenarios: tuple[str, ...] = Field(min_length=1)
    holdout_scenarios: tuple[str, ...] = Field(min_length=1)  # ADR-011: 1 hold-out mỗi network
    cv_folds: int = Field(ge=2)
    model: str  # thư mục trong data/models/congestion/ hoặc "latest"
    xgboost: XGBoostConfig

    @model_validator(mode="after")
    def _multiples(self) -> "PredictionConfig":
        w = self.agg_window_s
        for name, values in (
            ("horizons_s", self.horizons_s),
            ("lags_s", self.lags_s),
            ("rolling_s", self.rolling_s),
        ):
            if any(v < 0 or v % w for v in values):
                raise ValueError(f"{name} must be non-negative multiples of agg_window_s")
        if self.default_horizon_s not in self.horizons_s:
            raise ValueError("default_horizon_s must be one of horizons_s")
        if set(self.holdout_scenarios) & set(self.train_scenarios):
            raise ValueError("holdout_scenarios must not overlap train_scenarios")
        return self


class VmsSign(_Frozen):
    """1 biển VMS tại edge cố định (§8). `downstream`: intersection theo dõi trên tuyến phía sau."""

    vms_id: str
    edge: str
    downstream: tuple[str, ...] = Field(min_length=1)


class VmsCost(_Frozen):
    """`cost_e = alpha·T_e + beta_s·Q_e + gamma_s·C_e` (§8); T_e giây, Q_e, C_e không thứ nguyên."""

    alpha: float = Field(ge=0)
    beta_s: float = Field(ge=0)
    gamma_s: float = Field(ge=0)


class VmsPolicyConfig(_Frozen):
    trigger: Literal["predicted", "current", "either"]
    compliance_p: float = Field(ge=0, le=1)
    max_reroute_per_min: int = Field(ge=0)
    cost: VmsCost
    level_weight: dict[CongestionLevel, float]
    hold_s: float = Field(ge=0)


class ScenarioConfig(_Frozen):
    scenario_id: str
    network: str
    start_clock: datetime
    duration_s: float = Field(gt=0)
    warmup_s: float = Field(ge=0)
    step_length_s: float = Field(gt=0)
    vehicle_mix: dict[VehicleClass, float]
    demand: DemandConfig
    incidents: tuple[Incident, ...] = ()
    vms: tuple[VmsSign, ...] = ()
    seeds: tuple[int, ...] = Field(min_length=1)
    control: ControlConfig
    observation: ObservationConfig
    webster: WebsterConfig
    sumo: SumoConfig
    evaluation: EvaluationConfig
    prediction: PredictionConfig
    vms_policy: VmsPolicyConfig

    @field_validator("start_clock")
    @classmethod
    def _aware(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            raise ValueError("start_clock must be timezone-aware")
        return v

    @field_validator("vehicle_mix")
    @classmethod
    def _mix_sums_to_one(cls, v: dict[VehicleClass, float]) -> dict[VehicleClass, float]:
        if any(share < 0 for share in v.values()) or abs(sum(v.values()) - 1.0) > 1e-6:
            raise ValueError("vehicle_mix shares must be >= 0 and sum to 1")
        return v

    @model_validator(mode="after")
    def _warmup(self) -> "ScenarioConfig":
        if self.warmup_s >= self.duration_s:
            raise ValueError("warmup_s must be < duration_s")
        return self

    @model_validator(mode="after")
    def _unique_vms(self) -> "ScenarioConfig":
        ids = [v.vms_id for v in self.vms]
        if len(ids) != len(set(ids)):
            raise ValueError("vms_id must be unique")
        return self
