"""Publish telemetry của sim-runner lên Kafka (§3.1 analytics path). Không nằm trên control path:
producer gửi bất đồng bộ, lỗi gửi chỉ được đếm, không làm dừng vòng lặp mô phỏng."""

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

from smartflow.control.phase_manager import SignalEvent
from smartflow.messaging import topics
from smartflow.messaging.producer import EventProducer, Sender, make_envelope
from smartflow.schemas.events import DataSource
from smartflow.schemas.observation import NetworkObs


@dataclass(frozen=True, slots=True)
class RunMeta:
    run_id: str
    scenario_id: str
    controller: str
    seed: int


def traffic_partitions() -> int:
    _, specs = topics.load_topics()
    return next(s.partitions for s in specs if s.name == topics.TRAFFIC_RAW)


def send_heartbeats(
    producer: Sender,
    meta: RunMeta,
    sim_time: float,
    event_time: datetime,
    partitions: int,
    *,
    source: DataSource = "sim",
) -> None:
    """Gửi 1 heartbeat tới mọi partition của sim.traffic.raw (ADR-008).

    Partition không có key nào vẫn tiến watermark → job Flink không cần idle-timeout. Gửi SAU các event
    cùng thời điểm để giữ event time không giảm trong mỗi partition.
    """
    for p in range(partitions):
        env = make_envelope(
            meta, "heartbeat", sim_time, event_time, {"partition": p}, source=source
        )
        producer.send(topics.TRAFFIC_RAW, f"__heartbeat__{p}", env, partition=p)


class RunPublisher:
    def __init__(
        self,
        producer: EventProducer,
        meta: RunMeta,
        start_clock: datetime,
        capacities: dict[str, int],
    ) -> None:
        self.producer = producer
        self.meta = meta
        self.start_clock = start_clock
        self.capacities = capacities
        self.partitions = traffic_partitions()

    def _time(self, sim_time: float) -> datetime:
        return self.start_clock + timedelta(seconds=sim_time)

    def traffic(self, obs: NetworkObs) -> None:
        event_time = self._time(obs.sim_time)
        for inter in obs.intersections.values():
            for a in inter.approaches:
                payload = {
                    "intersection_id": inter.intersection_id,
                    "tls_id": inter.tls_id,
                    "approach": a.approach,
                    "vehicle_count": a.vehicle_count,
                    "queue_veh": a.queue_veh,
                    "halting": a.halting,
                    "mean_speed": a.mean_speed,
                    "occupancy": a.occupancy,
                    "waiting_time_s": a.waiting_time_s,
                    "throughput": a.throughput,
                    "storage_capacity_veh": self.capacities[inter.intersection_id],
                }
                env = make_envelope(self.meta, "traffic_obs", obs.sim_time, event_time, payload)
                self.producer.send(topics.TRAFFIC_RAW, inter.intersection_id, env)
        send_heartbeats(self.producer, self.meta, obs.sim_time, event_time, self.partitions)

    def signals(self, events: list[SignalEvent]) -> None:
        for e in events:
            payload = {
                "tls_id": e.tls_id,
                "kind": e.kind,
                "from_phase": e.from_phase,
                "to_phase": e.to_phase,
                "reason": e.reason,
            }
            env = make_envelope(
                self.meta, "signal_event", e.sim_time, self._time(e.sim_time), payload
            )
            self.producer.send(topics.SIGNAL_EVENTS, e.tls_id, env)

    def edges(self, sim_time: float, rows: list[dict[str, Any]]) -> None:
        event_time = self._time(sim_time)
        for row in rows:
            env = make_envelope(self.meta, "edge_obs", sim_time, event_time, row)
            self.producer.send(topics.EDGE_RAW, row["edge_id"], env)

    def tls_state(
        self,
        sim_time: float,
        *,
        states: dict[str, str],
        tls_controller: dict[str, str],
        controller: str,
        pending: list[str],
        paused: bool,
        vms_p: float | None,
        incidents: list[str],
        commands: list[dict[str, Any]] | None = None,
    ) -> None:
        """Snapshot đèn + trạng thái run (ADR-010) lên sim.signal.events, key = run_id."""
        payload = {
            "tls": {t: {"state": st, "controller": tls_controller[t]} for t, st in states.items()},
            "controller": controller,
            "pending_tls": pending,
            "paused": paused,
            "vms_p": vms_p,
            "active_incidents": incidents,
            "recent_commands": (commands or [])[-5:],
        }
        env = make_envelope(self.meta, "tls_state", sim_time, self._time(sim_time), payload)
        self.producer.send(topics.SIGNAL_EVENTS, self.meta.run_id, env)

    def vehicles(self, sim_time: float, total: int, sample: list[dict[str, Any]]) -> None:
        """Mẫu xe cho trực quan 3D (ADR-012) lên sim.vehicle.raw, key = run_id."""
        env = make_envelope(
            self.meta,
            "vehicle_sample",
            sim_time,
            self._time(sim_time),
            {"total": total, "vehicles": sample},
        )
        self.producer.send(topics.VEHICLE_RAW, self.meta.run_id, env)

    def vms(self, event: dict[str, Any]) -> None:
        """1 vms_event (activate/deactivate) lên sim.vms.advisories (§8)."""
        payload = {k: event[k] for k in VMS_PAYLOAD_KEYS}
        env = make_envelope(
            self.meta, "vms_event", event["sim_time"], self._time(event["sim_time"]), payload
        )
        self.producer.send(topics.VMS_ADVISORIES, event["vms_id"], env)


VMS_PAYLOAD_KEYS = (
    "vms_id",
    "kind",
    "edge_id",
    "trigger_source",
    "intersections",
    "rerouted",
    "declined",
    "guard_rejected",
    "unchanged",
)
