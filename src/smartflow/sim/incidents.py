"""Incident (§4.5): `close` = cấm mọi vClass trên làn trong [start_s, end_s)."""

from typing import Any

from smartflow.schemas.config import Incident

EPS = 1e-6


class IncidentManager:
    def __init__(self, conn: Any, incidents: tuple[Incident, ...]) -> None:
        self.conn = conn
        self.pending = sorted(incidents, key=lambda i: i.start_s)
        self.active: list[tuple[Incident, tuple[str, ...]]] = []
        self.log: list[dict[str, Any]] = []

    def apply(self, sim_time: float) -> None:
        while self.pending and sim_time >= self.pending[0].start_s - EPS:
            inc = self.pending.pop(0)
            allowed = tuple(self.conn.lane.getAllowed(inc.lane))
            self.conn.lane.setDisallowed(inc.lane, ["all"])
            self.active.append((inc, allowed))
            self.log.append({"sim_time": sim_time, "lane": inc.lane, "action": "close"})
        still: list[tuple[Incident, tuple[str, ...]]] = []
        for inc, allowed in self.active:
            if sim_time >= inc.end_s - EPS:
                self.conn.lane.setAllowed(inc.lane, list(allowed))
                self.log.append({"sim_time": sim_time, "lane": inc.lane, "action": "reopen"})
            else:
                still.append((inc, allowed))
        self.active = still

    def add(self, lane: str, start_s: float, duration_s: float) -> None:
        """Incident do operator kích hoạt (Phase 4): đóng `lane` từ `start_s` trong `duration_s`."""
        self.conn.lane.getLength(lane)  # lane không tồn tại → TraCIException, lệnh bị từ chối
        inc = Incident(lane=lane, start_s=start_s, end_s=start_s + duration_s, action="close")
        # Đóng chồng thời gian trên cùng làn: lần mở sau khôi phục danh sách allowed rỗng → làn đóng
        # vĩnh viễn. Chỉ từ chối khi khoảng thời gian giao nhau.
        others = [i for i, _ in self.active] + list(self.pending)
        if any(i.lane == lane and i.start_s < inc.end_s and inc.start_s < i.end_s for i in others):
            raise ValueError(f"lane {lane} already closed in an overlapping interval")
        self.pending = sorted([*self.pending, inc], key=lambda i: i.start_s)

    @property
    def active_lanes(self) -> list[str]:
        return [inc.lane for inc, _ in self.active]
