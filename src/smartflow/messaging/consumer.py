"""Consumer JSON có validate Pydantic (§9.2)."""

import json
from collections.abc import Iterator
from typing import Any

from confluent_kafka import Consumer, TopicPartition

from smartflow.schemas.events import EventEnvelope


def decode(value: bytes) -> EventEnvelope:
    return EventEnvelope.model_validate(json.loads(value))


def consume(
    bootstrap: str,
    topics: list[str],
    group_id: str,
    *,
    from_beginning: bool = True,
    idle_timeout_s: float = 5.0,
) -> Iterator[EventEnvelope]:
    """Đọc tới khi không có message mới trong `idle_timeout_s`."""
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": group_id,
            "auto.offset.reset": "earliest" if from_beginning else "latest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe(topics)
    try:
        while True:
            msg = consumer.poll(idle_timeout_s)
            if msg is None:
                return
            if msg.error():
                raise RuntimeError(str(msg.error()))
            value = msg.value()
            if value is not None:
                yield decode(value)
    finally:
        consumer.close()


def consumer_lag(bootstrap: str, group_id: str, topic: str) -> dict[int, int | None]:
    """Lag theo partition = high watermark − offset đã commit; None nếu group chưa commit partition đó."""
    consumer: Any = Consumer({"bootstrap.servers": bootstrap, "group.id": f"{group_id}-lag-probe"})
    try:
        meta = consumer.list_topics(topic, timeout=10)
        partitions = [TopicPartition(topic, p) for p in meta.topics[topic].partitions]
        admin_consumer: Any = Consumer({"bootstrap.servers": bootstrap, "group.id": group_id})
        try:
            committed = admin_consumer.committed(partitions, timeout=10)
        finally:
            admin_consumer.close()
        lag: dict[int, int | None] = {}
        for tp in committed:
            _, high = consumer.get_watermark_offsets(
                TopicPartition(topic, tp.partition), timeout=10
            )
            lag[tp.partition] = high - tp.offset if tp.offset >= 0 else None
        return lag
    finally:
        consumer.close()
