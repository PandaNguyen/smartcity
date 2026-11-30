"""PredictionProvider (§7.4).

- `InProcessProvider` (eval): feature từ cửa sổ agg tính trong runner, model load tại chỗ → deterministic.
- `KafkaProvider` (live): đọc `analytics.traffic.prediction` của run ở thread nền, trả dự báo mới nhất
  có `sim_time ≤ now`. Không block control loop (§3.1).
"""

import threading
from typing import Any, Protocol

from smartflow.log import get_logger
from smartflow.messaging import topics
from smartflow.prediction.aggregate import AggRow
from smartflow.prediction.features import FeatureBuilder
from smartflow.prediction.model import Prediction, Predictor

log = get_logger(__name__)


class PredictionProvider(Protocol):
    def latest(self, intersection_id: str, sim_time: float) -> Prediction | None: ...

    def on_window(self, rows: list[AggRow]) -> None:
        """Gọi khi cửa sổ agg trong runner vừa đóng (InProcess dùng; Kafka bỏ qua)."""


class InProcessProvider:
    def __init__(self, predictor: Predictor, builder: FeatureBuilder) -> None:
        predictor.check_features(builder.names)
        self.predictor = predictor
        self.builder = builder
        self._latest: dict[str, Prediction] = {}
        self.count = 0

    def on_window(self, rows: list[AggRow]) -> None:
        preds = self.predictor.predict(self.builder.push(rows))
        for p in preds:
            self._latest[p.intersection_id] = p
        self.count += len(preds)

    def latest(self, intersection_id: str, sim_time: float) -> Prediction | None:
        p = self._latest.get(intersection_id)
        return p if p is not None and p.sim_time <= sim_time else None


class KafkaProvider:
    def __init__(self, bootstrap: str, run_id: str, *, poll_s: float = 0.2) -> None:
        from confluent_kafka import Consumer

        self.run_id = run_id
        self._consumer: Any = Consumer(
            {
                "bootstrap.servers": bootstrap,
                "group.id": f"smartflow-runner-{run_id}",
                "auto.offset.reset": "latest",
                "enable.auto.commit": False,
            }
        )
        self._consumer.subscribe([topics.TRAFFIC_PREDICTION])
        self._history: dict[str, list[Prediction]] = {}
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._poll_s = poll_s
        self.count = 0
        self._thread = threading.Thread(target=self._loop, name="kafka-provider", daemon=True)
        self._thread.start()

    def _loop(self) -> None:
        from smartflow.messaging.consumer import decode

        while not self._stop.is_set():
            msg = self._consumer.poll(self._poll_s)
            if msg is None or msg.error() or msg.value() is None:
                continue
            try:
                env = decode(msg.value())
            except ValueError as exc:
                log.warning("prediction.decode_failed", error=str(exc))
                continue
            if env.run_id != self.run_id or env.event_type != "prediction":
                continue
            p = env.payload
            pred = Prediction(
                intersection_id=p["intersection_id"],
                sim_time=env.sim_time,
                horizon_s=p["horizon_s"],
                queue_pred=p["queue_pred"],
                congestion_level=p["congestion_level"],
                model_version=p["model_version"],
                storage_capacity_veh=p["storage_capacity_veh"],
            )
            with self._lock:
                hist = self._history.setdefault(pred.intersection_id, [])
                hist.append(pred)
                hist.sort(key=lambda x: x.sim_time)
                del hist[:-64]
                self.count += 1

    def on_window(self, rows: list[AggRow]) -> None:
        return None

    def latest(self, intersection_id: str, sim_time: float) -> Prediction | None:
        with self._lock:
            hist = self._history.get(intersection_id, [])
            for p in reversed(hist):
                if p.sim_time <= sim_time:
                    return p
        return None

    def close(self) -> None:
        self._stop.set()
        self._thread.join(timeout=5)
        self._consumer.close()
