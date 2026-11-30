"""LiveHub: snapshot trạng thái run live cho WebSocket (ADR-010).

Thread nền consume trực tiếp topic raw (không qua Flink để giữ độ trễ ≤ 2 s):
`sim.traffic.raw`, `sim.edge.raw`, `sim.signal.events` (tls_state + signal_event),
`analytics.traffic.prediction`, `sim.vms.advisories`. Giữ giá trị mới nhất theo run_id.
"""

import threading
import time
import uuid
from collections import deque
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from smartflow.log import get_logger
from smartflow.messaging import topics
from smartflow.schemas.config import CongestionThresholds
from smartflow.schemas.events import EventEnvelope
from smartflow.sim.observer import congestion_level

log = get_logger(__name__)

LIVE_TOPICS = [
    topics.TRAFFIC_RAW,
    topics.EDGE_RAW,
    topics.SIGNAL_EVENTS,
    topics.TRAFFIC_PREDICTION,
    topics.VMS_ADVISORIES,
    topics.VEHICLE_RAW,
]


@dataclass
class RunLive:
    run_id: str
    scenario_id: str = ""
    controller: str = ""
    sim_time: float = 0.0
    event_time: datetime | None = None
    produced_at: datetime | None = None  # của traffic_obs mới nhất
    received_at: float = 0.0  # time.time() lúc nhận traffic_obs mới nhất
    approaches: dict[str, dict[str, dict[str, Any]]] = field(default_factory=dict)
    capacity: dict[str, int] = field(default_factory=dict)
    edges: dict[str, dict[str, float]] = field(default_factory=dict)
    tls_state: dict[str, Any] | None = None
    predictions: dict[str, dict[str, Any]] = field(default_factory=dict)
    vms_events: deque[dict[str, Any]] = field(default_factory=lambda: deque(maxlen=50))
    signal_events: deque[dict[str, Any]] = field(default_factory=lambda: deque(maxlen=50))
    vehicles: list[dict[str, Any]] = field(default_factory=list)
    vehicle_total: int = 0
    vehicle_sim_time: float = 0.0


class LiveState:
    """Phần thuần (không Kafka) để test: nhận envelope, dựng snapshot."""

    def __init__(self, thresholds: CongestionThresholds) -> None:
        self.thresholds = thresholds
        self.runs: dict[str, RunLive] = {}
        self._lock = threading.Lock()

    def handle(self, env: EventEnvelope, received_at: float | None = None) -> None:
        with self._lock:
            run = self.runs.setdefault(env.run_id, RunLive(env.run_id))
            run.scenario_id, run.controller = env.scenario_id, env.controller
            p = env.payload
            kind = env.event_type
            if kind == "traffic_obs":
                iid = p["intersection_id"]
                run.approaches.setdefault(iid, {})[p["approach"]] = p
                run.capacity[iid] = int(p["storage_capacity_veh"])
                if env.sim_time >= run.sim_time:
                    run.sim_time = env.sim_time
                    run.event_time = env.event_time
                    run.produced_at = env.produced_at
                    run.received_at = received_at if received_at is not None else time.time()
            elif kind == "edge_obs":
                max_speed = float(p["max_speed"]) or 1.0
                run.edges[p["edge_id"]] = {
                    "speed_ratio": round(min(1.0, float(p["mean_speed"]) / max_speed), 3),
                    "vehicle_count": int(p["vehicle_count"]),
                }
            elif kind == "tls_state":
                run.tls_state = p
            elif kind == "prediction":
                run.predictions[p["intersection_id"]] = {**p, "sim_time": env.sim_time}
            elif kind == "vms_event":
                run.vms_events.appendleft({**p, "sim_time": env.sim_time})
            elif kind == "signal_event":
                run.signal_events.appendleft({**p, "sim_time": env.sim_time})
            elif kind == "vehicle_sample" and env.sim_time >= run.vehicle_sim_time:
                run.vehicles = p["vehicles"]
                run.vehicle_total = int(p["total"])
                run.vehicle_sim_time = env.sim_time

    def snapshot(self, run_id: str, now: datetime | None = None) -> dict[str, Any] | None:
        with self._lock:
            run = self.runs.get(run_id)
            if run is None:
                return None
            now = now or datetime.now(UTC)
            inters = []
            for iid in sorted(run.approaches):
                apps = run.approaches[iid].values()
                queue = sum(int(a["queue_veh"]) for a in apps)
                vc = sum(int(a["vehicle_count"]) for a in apps)
                cap = run.capacity.get(iid, 0)
                inters.append(
                    {
                        "id": iid,
                        "queue": queue,
                        "vehicle_count": vc,
                        "mean_speed": round(
                            sum(float(a["mean_speed"]) for a in apps) / len(apps), 2
                        ),
                        "waiting_time_s": round(sum(float(a["waiting_time_s"]) for a in apps), 1),
                        "throughput": sum(int(a["throughput"]) for a in apps),
                        "capacity": cap,
                        "level": congestion_level(queue, cap, self.thresholds),
                        "approaches": {
                            name: {"queue": a["queue_veh"], "vehicle_count": a["vehicle_count"]}
                            for name, a in sorted(run.approaches[iid].items())
                        },
                        "prediction": run.predictions.get(iid),
                    }
                )
            tls = run.tls_state or {}
            speeds = [e["speed_ratio"] for e in run.edges.values()]
            return {
                "run_id": run.run_id,
                "scenario_id": run.scenario_id,
                "sim_time": run.sim_time,
                "event_time": run.event_time.isoformat() if run.event_time else None,
                "produced_at": run.produced_at.isoformat() if run.produced_at else None,
                "server_time": now.isoformat(),
                # Độ trễ producer (sim-runner) → server tại thời điểm gửi snapshot.
                "latency_s": (now - run.produced_at).total_seconds() if run.produced_at else None,
                "controller": tls.get("controller", run.controller),
                "pending_tls": tls.get("pending_tls", []),
                "paused": tls.get("paused", False),
                "vms_p": tls.get("vms_p"),
                "active_incidents": tls.get("active_incidents", []),
                "recent_commands": tls.get("recent_commands", []),
                "tls": tls.get("tls", {}),
                "intersections": inters,
                "edges": [{"id": k, **v} for k, v in sorted(run.edges.items())],
                "kpis": {
                    "total_queue": sum(i["queue"] for i in inters),
                    "vehicles_on_approaches": sum(i["vehicle_count"] for i in inters),
                    "mean_speed_ratio": round(sum(speeds) / len(speeds), 3) if speeds else None,
                    "high_intersections": sum(1 for i in inters if i["level"] == "HIGH"),
                },
                "vms_events": list(run.vms_events)[:20],
                "vehicles": run.vehicles,
                "vehicle_total": run.vehicle_total,
                "vehicle_sim_time": run.vehicle_sim_time,
                "signal_events": list(run.signal_events)[:20],
            }

    def run_ids(self) -> list[str]:
        with self._lock:
            return list(self.runs)


class LiveHub:
    def __init__(self, bootstrap: str, state: LiveState, topic_names: Iterable[str] = LIVE_TOPICS):
        from confluent_kafka import Consumer

        self.state = state
        self._consumer: Any = Consumer(
            {
                "bootstrap.servers": bootstrap,
                "group.id": f"smartflow-api-{uuid.uuid4().hex[:8]}",
                "auto.offset.reset": "latest",
                "enable.auto.commit": False,
            }
        )
        self._consumer.subscribe(list(topic_names))
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._loop, name="live-hub", daemon=True)

    def start(self) -> None:
        self._thread.start()

    def _loop(self) -> None:
        from smartflow.messaging.consumer import decode

        while not self._stop.is_set():
            msg = self._consumer.poll(0.2)
            if msg is None or msg.error() or msg.value() is None:
                continue
            try:
                env = decode(msg.value())
            except ValueError as exc:
                log.warning("live.decode_failed", error=str(exc))
                continue
            if env.event_type != "heartbeat":
                self.state.handle(env)

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(timeout=5)
        self._consumer.close()
