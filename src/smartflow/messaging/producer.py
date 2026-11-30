"""Producer JSON có validate Pydantic (§9.2). Gửi bất đồng bộ, không block control loop (§3.1)."""

import uuid
from datetime import UTC, datetime
from typing import Any, Protocol

from confluent_kafka import Producer

from smartflow.schemas.events import DataSource, EventEnvelope, EventType


class RunContext(Protocol):
    @property
    def run_id(self) -> str: ...
    @property
    def scenario_id(self) -> str: ...
    @property
    def controller(self) -> str: ...
    @property
    def seed(self) -> int: ...


class Sender(Protocol):
    """Phần của `EventProducer` mà publisher cần (test dùng bản giả)."""

    def send(
        self, topic: str, key: str, envelope: EventEnvelope, *, partition: int | None = None
    ) -> None: ...


def make_envelope(
    ctx: RunContext,
    event_type: EventType,
    sim_time: float,
    event_time: datetime,
    payload: dict[str, Any],
    *,
    source: DataSource = "sim",
) -> EventEnvelope:
    return EventEnvelope(
        event_id=uuid.uuid4(),
        event_type=event_type,
        source=source,
        run_id=ctx.run_id,
        scenario_id=ctx.scenario_id,
        controller=ctx.controller,
        seed=ctx.seed,
        sim_time=sim_time,
        event_time=event_time,
        produced_at=datetime.now(UTC),
        payload=payload,
    )


class EventProducer:
    def __init__(self, bootstrap: str, **extra: Any) -> None:
        config: dict[str, Any] = {
            "bootstrap.servers": bootstrap,
            "enable.idempotence": True,
            "linger.ms": 20,
            "compression.type": "lz4",
            "queue.buffering.max.messages": 1_000_000,
            **extra,
        }
        self._producer = Producer(config)
        self.sent = 0
        self.errors = 0

    def _on_delivery(self, err: Any, _msg: Any) -> None:
        if err is not None:
            self.errors += 1

    def send(
        self, topic: str, key: str, envelope: EventEnvelope, *, partition: int | None = None
    ) -> None:
        value = envelope.model_dump_json().encode()
        extra: dict[str, Any] = {} if partition is None else {"partition": partition}
        while True:
            try:
                self._producer.produce(
                    topic, value=value, key=key.encode(), on_delivery=self._on_delivery, **extra
                )
                break
            except BufferError:
                self._producer.poll(0.05)  # hàng đợi local đầy: chờ broker xác nhận bớt
        self._producer.poll(0)
        self.sent += 1

    def flush(self, timeout: float = 30.0) -> int:
        return int(self._producer.flush(timeout))
