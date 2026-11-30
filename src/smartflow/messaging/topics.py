"""Topic Kafka khai báo trong `infrastructure/kafka/topics.yaml`; tạo idempotent."""

from dataclasses import dataclass
from pathlib import Path

import yaml
from confluent_kafka.admin import AdminClient, NewTopic

from smartflow.paths import project_root

TRAFFIC_RAW = "sim.traffic.raw"
EDGE_RAW = "sim.edge.raw"
SIGNAL_EVENTS = "sim.signal.events"
VMS_ADVISORIES = "sim.vms.advisories"
TRAFFIC_AGG = "analytics.traffic.agg"
TRAFFIC_PREDICTION = "analytics.traffic.prediction"
SIM_CONTROL = "ops.sim.control"
VEHICLE_RAW = "sim.vehicle.raw"  # ADR-012: mẫu xe cho 3D, không qua Flink / DB


@dataclass(frozen=True, slots=True)
class TopicSpec:
    name: str
    partitions: int
    key: str


def topics_file() -> Path:
    return project_root() / "infrastructure" / "kafka" / "topics.yaml"


def load_topics(path: Path | None = None) -> tuple[int, list[TopicSpec]]:
    data = yaml.safe_load((path or topics_file()).read_text(encoding="utf-8"))
    specs = [
        TopicSpec(name, int(cfg["partitions"]), str(cfg["key"]))
        for name, cfg in data["topics"].items()
    ]
    return int(data["replication_factor"]), specs


def create_topics(bootstrap: str, path: Path | None = None) -> dict[str, str]:
    """Tạo topic còn thiếu. Trả về {topic: "created" | "exists"}; không xoá/sửa topic có sẵn."""
    replication, specs = load_topics(path)
    admin = AdminClient({"bootstrap.servers": bootstrap})
    existing = set(admin.list_topics(timeout=10).topics)
    result = {s.name: "exists" for s in specs if s.name in existing}
    missing = [
        NewTopic(s.name, num_partitions=s.partitions, replication_factor=replication)
        for s in specs
        if s.name not in existing
    ]
    if missing:
        for name, future in admin.create_topics(missing).items():
            future.result(timeout=30)
            result[name] = "created"
    return result
