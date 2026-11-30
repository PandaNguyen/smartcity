"""Event envelope và payload (§9.1). JSON, validate bằng Pydantic ở producer và consumer.

Datetime serialize dạng UTC `YYYY-MM-DDTHH:MM:SS.mmmZ` (ADR-007) để Flink JSON format
(`json.timestamp-format.standard = ISO-8601`) đọc thẳng thành TIMESTAMP_LTZ(3).
"""

from datetime import UTC, datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, field_serializer, model_validator

EventType = Literal[
    "traffic_obs",
    "edge_obs",
    "signal_event",
    "vms_event",
    "traffic_agg",
    "prediction",
    "sim_control",
    "heartbeat",  # ADR-008: watermark heartbeat gửi tới mọi partition, không mang dữ liệu
    "tls_state",  # ADR-010: trạng thái đèn + trạng thái run live, 1 Hz, trên sim.signal.events
    "vehicle_sample",  # ADR-012: ≤ 500 xe (vị trí, hướng) cho trực quan 3D, trên sim.vehicle.raw
]


def format_utc_ms(value: datetime) -> str:
    if value.tzinfo is None:
        raise ValueError("datetime must be timezone-aware")
    utc = value.astimezone(UTC)
    return utc.strftime("%Y-%m-%dT%H:%M:%S.") + f"{utc.microsecond // 1000:03d}Z"


class _Payload(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")


class TrafficObsPayload(_Payload):
    intersection_id: str
    tls_id: str
    approach: str
    vehicle_count: int
    queue_veh: int
    halting: int
    mean_speed: float
    occupancy: float
    waiting_time_s: float
    throughput: int
    storage_capacity_veh: int


class EdgeObsPayload(_Payload):
    edge_id: str
    mean_speed: float
    max_speed: float
    vehicle_count: int
    density_veh_per_km: float


class SignalEventPayload(_Payload):
    tls_id: str
    kind: Literal["switch", "rejected", "override"]
    from_phase: int
    to_phase: int | None
    reason: str


class TrafficAggPayload(_Payload):
    intersection_id: str
    window_s: int
    window_start: datetime
    vehicle_count_avg: float
    queue_avg: float
    queue_max: int
    speed_avg: float
    throughput_sum: int
    waiting_time_avg: float  # ADR-009: feature waiting_time_s của §7.2
    storage_capacity_veh: int  # ADR-009: prediction-service tính congestion_level dự báo
    congestion_level: Literal["LOW", "MEDIUM", "HIGH"]


class HeartbeatPayload(_Payload):
    partition: int


class PredictionPayload(_Payload):
    """Dự báo queue_total(t + H) tạo tại cuối cửa sổ agg `t` (= envelope.sim_time/event_time)."""

    intersection_id: str
    horizon_s: int
    target_time: datetime
    queue_pred: float
    congestion_level: Literal["LOW", "MEDIUM", "HIGH"]
    storage_capacity_veh: int
    model_version: str

    @field_serializer("target_time")
    def _ser_target(self, value: datetime) -> str:
        return format_utc_ms(value)


class VmsEventPayload(_Payload):
    vms_id: str
    kind: Literal["activate", "deactivate"]
    edge_id: str
    trigger_source: Literal["predicted", "current"]
    intersections: list[str]  # intersection HIGH đã kích hoạt (activate) / lần cuối (deactivate)
    rerouted: int
    declined: int
    guard_rejected: int
    unchanged: int


ControlCommand = Literal["pause", "resume", "set_controller", "trigger_incident", "set_vms_p"]
ControllerName = Literal["fixed", "webster", "actuated", "maxpressure"]


class SimControlPayload(_Payload):
    """Lệnh operator (§12 Phase 4) trên `ops.sim.control`, key = run_id."""

    command: ControlCommand
    controller: ControllerName | None = None
    lane: str | None = None
    duration_s: float | None = None
    vms_p: float | None = None

    @model_validator(mode="after")
    def _args(self) -> "SimControlPayload":
        need = {
            "set_controller": ("controller",),
            "trigger_incident": ("lane", "duration_s"),
            "set_vms_p": ("vms_p",),
        }.get(self.command, ())
        missing = [f for f in need if getattr(self, f) is None]
        if missing:
            raise ValueError(f"{self.command} requires {missing}")
        if self.duration_s is not None and self.duration_s <= 0:
            raise ValueError("duration_s must be > 0")
        if self.vms_p is not None and not 0 <= self.vms_p <= 1:
            raise ValueError("vms_p must be in [0, 1]")
        return self


class TlsItem(_Payload):
    state: str
    controller: str  # controller đang áp dụng cho TLS này


class TlsStatePayload(_Payload):
    """Snapshot 1 Hz của run live (ADR-010): đèn từng TLS + trạng thái điều khiển."""

    tls: dict[str, TlsItem]
    controller: str  # controller đích hiện hành của run
    pending_tls: list[str]  # TLS chưa chuyển xong sang `controller`
    paused: bool
    vms_p: float | None
    active_incidents: list[str]  # lane đang đóng
    recent_commands: list[dict[str, Any]] = []  # 5 lệnh operator gần nhất (applied/rejected)


class VehicleItem(_Payload):
    id: str
    lon: float
    lat: float
    angle: float  # độ, 0 = bắc, theo chiều kim đồng hồ (quy ước SUMO)
    speed: float
    type: str
    edge: str


class VehicleSamplePayload(_Payload):
    total: int  # số xe đang chạy trong mạng
    vehicles: list[VehicleItem]  # mẫu ≤ max (ADR-012)


PAYLOAD_MODELS: dict[str, type[_Payload]] = {
    "traffic_obs": TrafficObsPayload,
    "edge_obs": EdgeObsPayload,
    "signal_event": SignalEventPayload,
    "traffic_agg": TrafficAggPayload,
    "heartbeat": HeartbeatPayload,
    "prediction": PredictionPayload,
    "vms_event": VmsEventPayload,
    "sim_control": SimControlPayload,
    "tls_state": TlsStatePayload,
    "vehicle_sample": VehicleSamplePayload,
}


DataSource = Literal["sim", "real"]  # ADR-014: "real" = adapter dữ liệu thật (camera, GPS)


class EventEnvelope(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")
    event_id: UUID
    event_type: EventType
    schema_version: int = (
        2  # v2 (ADR-014): thêm `source`; message v1 thiếu `source` → mặc định "sim"
    )
    source: DataSource = "sim"
    run_id: str  # f"{scenario_id}__{controller}__s{seed}__{yyyymmddHHMMSS}"
    scenario_id: str
    controller: str
    seed: int
    sim_time: float
    event_time: datetime  # start_clock + sim_time, timezone-aware
    produced_at: datetime  # wall-clock, chỉ dùng đo latency
    payload: dict[str, Any]  # validate bằng model theo event_type

    @model_validator(mode="after")
    def _check(self) -> "EventEnvelope":
        for field in ("event_time", "produced_at"):
            if getattr(self, field).tzinfo is None:
                raise ValueError(f"{field} must be timezone-aware")
        model = PAYLOAD_MODELS.get(self.event_type)
        if model is not None:
            model.model_validate(self.payload)
        return self

    @field_serializer("event_time", "produced_at")
    def _ser_dt(self, value: datetime) -> str:
        return format_utc_ms(value)

    def payload_model(self) -> _Payload:
        return PAYLOAD_MODELS[self.event_type].model_validate(self.payload)
