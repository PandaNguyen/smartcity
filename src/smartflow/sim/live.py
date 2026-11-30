"""Lệnh operator cho run live (§3.2, §12 Phase 4, ADR-010).

Runner poll `ops.sim.control` không block mỗi step (`poll(0)`), lọc theo `run_id`. Consumer được
`assign` thẳng vào cuối partition lúc bắt đầu run (không chờ rebalance của consumer group).
"""

from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from smartflow.log import get_logger
from smartflow.messaging import topics
from smartflow.schemas.events import SimControlPayload

log = get_logger(__name__)


class ControlSource:
    """Nguồn lệnh: Kafka (live) hoặc danh sách cố định (test)."""

    def poll(self) -> list[SimControlPayload]:
        raise NotImplementedError

    def close(self) -> None:
        return None


class KafkaControlSource(ControlSource):
    def __init__(self, bootstrap: str, run_id: str) -> None:
        from confluent_kafka import OFFSET_END, Consumer, TopicPartition

        self.run_id = run_id
        self._consumer: Any = Consumer(
            {
                "bootstrap.servers": bootstrap,
                "group.id": f"smartflow-runner-ctl-{run_id}",
                "enable.auto.commit": False,
            }
        )
        meta = self._consumer.list_topics(topics.SIM_CONTROL, timeout=10)
        parts = meta.topics[topics.SIM_CONTROL].partitions
        self._consumer.assign([TopicPartition(topics.SIM_CONTROL, p, OFFSET_END) for p in parts])

    def poll(self) -> list[SimControlPayload]:
        from smartflow.messaging.consumer import decode

        out: list[SimControlPayload] = []
        while True:
            msg = self._consumer.poll(0)
            if msg is None:
                return out
            if msg.error() or msg.value() is None:
                continue
            try:
                env = decode(msg.value())
            except ValueError as exc:
                log.warning("control.decode_failed", error=str(exc))
                continue
            if env.event_type == "sim_control" and env.run_id == self.run_id:
                out.append(SimControlPayload.model_validate(env.payload))

    def close(self) -> None:
        self._consumer.close()


@dataclass
class ListControlSource(ControlSource):
    """Test: `script[step] = [lệnh...]`, trả về lệnh của lần poll thứ `step`."""

    script: dict[int, list[SimControlPayload]]
    calls: int = 0

    def poll(self) -> list[SimControlPayload]:
        out = self.script.get(self.calls, [])
        self.calls += 1
        return out


@dataclass
class LiveControl:
    """Áp lệnh vào run. Các handler do runner cung cấp (không giữ TraCI ở đây)."""

    source: ControlSource
    set_controller: Callable[[str], None]
    trigger_incident: Callable[[str, float], None]
    set_vms_p: Callable[[float], None] | None
    paused: bool = False
    log: list[dict[str, Any]] = field(default_factory=list)

    def apply(self, sim_time: float) -> None:
        for cmd in self.source.poll():
            status, error = "applied", None
            try:
                if cmd.command == "pause":
                    self.paused = True
                elif cmd.command == "resume":
                    self.paused = False
                elif cmd.command == "set_controller" and cmd.controller is not None:
                    self.set_controller(cmd.controller)
                elif (
                    cmd.command == "trigger_incident"
                    and cmd.lane is not None
                    and cmd.duration_s is not None
                ):
                    self.trigger_incident(cmd.lane, cmd.duration_s)
                elif cmd.command == "set_vms_p" and cmd.vms_p is not None:
                    if self.set_vms_p is None:
                        raise ValueError("scenario has no VMS")
                    self.set_vms_p(cmd.vms_p)
            except Exception as exc:  # lệnh sai không được làm dừng mô phỏng
                status, error = "rejected", str(exc)
            entry = {"sim_time": sim_time, **cmd.model_dump(exclude_none=True), "status": status}
            if error:
                entry["error"] = error
            self.log.append(entry)
            log.info("control.command", **entry)
