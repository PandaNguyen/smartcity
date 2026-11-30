"""prediction-service (§3.1, §9.2, ADR-009): `analytics.traffic.agg` (window_s = 10) →
`analytics.traffic.prediction` + bảng `predictions`.

Mỗi run_id có 1 `FeatureBuilder` riêng (cùng code với dataset/InProcess). Một cửa sổ được xử lý khi đủ
mọi intersection của network, hoặc khi đã có cửa sổ sau đủ dữ liệu (cửa sổ thiếu → upstream NaN).
"""

from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

import sumolib

from smartflow.control.phase_table import phase_tables_from_net
from smartflow.log import get_logger
from smartflow.messaging import topics
from smartflow.messaging.producer import EventProducer, make_envelope
from smartflow.prediction.aggregate import AggRow
from smartflow.prediction.features import FeatureBuilder
from smartflow.prediction.model import Prediction, Predictor
from smartflow.prediction.topology import upstream_map
from smartflow.schemas.config import ScenarioConfig
from smartflow.schemas.events import EventEnvelope, TrafficAggPayload, format_utc_ms
from smartflow.sim.netbuild import build_network
from smartflow.sim.publisher import RunMeta

log = get_logger(__name__)


@dataclass
class _RunState:
    meta: RunMeta
    start_clock: datetime
    builder: FeatureBuilder
    intersections: frozenset[str]
    pending: dict[float, dict[str, AggRow]] = field(default_factory=dict)
    last_done: float = -1.0
    late: int = 0


class PredictionService:
    def __init__(
        self,
        predictor: Predictor,
        load_config: Callable[[str], ScenarioConfig],
        *,
        publish: Callable[[EventEnvelope], None] | None = None,
        store: Callable[[list[dict[str, Any]]], None] | None = None,
    ) -> None:
        self.predictor = predictor
        self.load_config = load_config
        self.publish = publish
        self.store = store
        self.runs: dict[str, _RunState] = {}
        self.predictions = 0

    def _state(self, env: EventEnvelope) -> _RunState:
        st = self.runs.get(env.run_id)
        if st is not None:
            return st
        cfg = self.load_config(env.scenario_id)
        files = build_network(cfg.network)
        net = sumolib.net.readNet(str(files.net), withPrograms=True)
        tables = phase_tables_from_net(net)
        builder = FeatureBuilder(
            upstream_map(net, tables), env.controller, cfg.prediction, cfg.start_clock.tzinfo
        )
        self.predictor.check_features(builder.names)
        st = _RunState(
            RunMeta(env.run_id, env.scenario_id, env.controller, env.seed),
            cfg.start_clock,
            builder,
            frozenset(tables),
        )
        self.runs[env.run_id] = st
        log.info("prediction.run_start", run_id=env.run_id, intersections=len(tables))
        return st

    def handle(self, env: EventEnvelope) -> list[Prediction]:
        if env.event_type != "traffic_agg":
            return []
        p = TrafficAggPayload.model_validate(env.payload)
        st = self._state(env)
        w = st.builder.cfg.agg_window_s
        if p.window_s != w:
            return []
        window_end = p.window_start + timedelta(seconds=w)
        sim_time = (window_end - st.start_clock).total_seconds()
        if sim_time <= st.last_done:
            st.late += 1
            return []
        st.pending.setdefault(sim_time, {})[p.intersection_id] = AggRow(
            intersection_id=p.intersection_id,
            window_end=window_end,
            sim_time=sim_time,
            vehicle_count_avg=p.vehicle_count_avg,
            queue_avg=p.queue_avg,
            queue_max=p.queue_max,
            speed_avg=p.speed_avg,
            throughput_sum=p.throughput_sum,
            waiting_time_avg=p.waiting_time_avg,
            storage_capacity_veh=p.storage_capacity_veh,
            congestion_level=p.congestion_level,
        )
        return self._drain(st)

    def _drain(self, st: _RunState) -> list[Prediction]:
        out: list[Prediction] = []
        while st.pending:
            times = sorted(st.pending)
            if not any(set(st.pending[u]) >= st.intersections for u in times):
                break  # chưa cửa sổ nào đủ: chờ thêm
            t = times[0]  # cửa sổ sớm nhất; nếu thiếu intersection thì xử lý với dữ liệu đang có
            rows = st.pending.pop(t)
            st.last_done = t
            preds = self.predictor.predict(st.builder.push(rows.values()))
            self._emit(st, preds)
            out.extend(preds)
        return out

    def _emit(self, st: _RunState, preds: list[Prediction]) -> None:
        if not preds:
            return
        self.predictions += len(preds)
        db_rows: list[dict[str, Any]] = []
        for pr in preds:
            event_time = st.start_clock + timedelta(seconds=pr.sim_time)
            target_time = event_time + timedelta(seconds=pr.horizon_s)
            payload = {
                "intersection_id": pr.intersection_id,
                "horizon_s": pr.horizon_s,
                "target_time": format_utc_ms(target_time),
                "queue_pred": pr.queue_pred,
                "congestion_level": pr.congestion_level,
                "storage_capacity_veh": pr.storage_capacity_veh,
                "model_version": pr.model_version,
            }
            env = make_envelope(st.meta, "prediction", pr.sim_time, event_time, payload)
            if self.publish is not None:
                self.publish(env)
            db_rows.append(
                {
                    "event_time": event_time,
                    "run_id": st.meta.run_id,
                    "intersection_id": pr.intersection_id,
                    "horizon_s": pr.horizon_s,
                    "sim_time": pr.sim_time,
                    "target_time": target_time,
                    "queue_pred": pr.queue_pred,
                    "congestion_level": pr.congestion_level,
                    "model_version": pr.model_version,
                    "produced_at": datetime.now(UTC),
                }
            )
        if self.store is not None:
            try:
                self.store(db_rows)
            except Exception as exc:  # psycopg.Error, OSError: DB không chặn luồng dự báo
                log.warning("prediction.store_failed", error=str(exc))


def serve(
    predictor: Predictor,
    load_config: Callable[[str], ScenarioConfig],
    bootstrap: str,
    db_url: str | None,
    *,
    run_id: str | None = None,
    from_beginning: bool = False,
    idle_exit_s: float | None = None,
    group_id: str = "smartflow-prediction-service",
) -> PredictionService:
    """Vòng lặp consume. `idle_exit_s`: thoát khi không có message mới trong N giây (test/AC)."""
    import time

    from confluent_kafka import Consumer

    from smartflow.messaging.consumer import decode
    from smartflow.storage.repository import upsert_predictions

    producer = EventProducer(bootstrap)

    def _publish(env: EventEnvelope) -> None:
        producer.send(topics.TRAFFIC_PREDICTION, env.payload["intersection_id"], env)

    store = (lambda rows: upsert_predictions(db_url, rows)) if db_url else None
    service = PredictionService(predictor, load_config, publish=_publish, store=store)
    consumer: Any = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": group_id,
            "auto.offset.reset": "earliest" if from_beginning else "latest",
            "enable.auto.commit": True,
        }
    )
    consumer.subscribe([topics.TRAFFIC_AGG])
    log.info("prediction.serve", model=predictor.version, run_id=run_id)
    last_msg = time.monotonic()
    try:
        while True:
            msg = consumer.poll(0.5)
            if msg is None:
                producer.flush(0)
                if idle_exit_s is not None and time.monotonic() - last_msg > idle_exit_s:
                    break
                continue
            if msg.error() or msg.value() is None:
                continue
            last_msg = time.monotonic()
            env = decode(msg.value())
            if run_id is not None and env.run_id != run_id:
                continue
            service.handle(env)
    except KeyboardInterrupt:
        log.info("prediction.interrupted")
    finally:
        consumer.close()
        producer.flush()
    log.info("prediction.stopped", predictions=service.predictions)
    return service
