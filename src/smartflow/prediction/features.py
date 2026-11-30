"""Feature §7.2 trên chuỗi cửa sổ agg 10 s (ADR-009). Một implementation duy nhất, dùng chung cho
`dataset build` (offline), `InProcessProvider` (eval) và prediction-service (Kafka) → không lệch
train/serve.

Tại cuối cửa sổ `t` (đã đóng) của intersection X:
- lag `t, t−60, t−120, t−300` của queue_avg, vehicle_count_avg, speed_avg, waiting_time_avg;
- rolling mean/std (population) của queue_avg trên 60 s, 300 s (gồm cửa sổ hiện tại);
- throughput 60 s, 300 s (tổng throughput_sum);
- time of day: sin/cos của giờ địa phương (`start_clock` timezone) tại `t`;
- spatial: tổng và max queue_avg tại `t` của các intersection upstream (NaN nếu thiếu dữ liệu);
- controller: one-hot;
- `queue_ratio_lag0` = queue_avg / capacity tại `t` (ADR-011: 1 model chung cho grid và OSM, capacity
  khác nhau 36–196 xe).
"""

import math
from collections import deque
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import datetime

from smartflow.control.controllers import ALL_CONTROLLERS
from smartflow.prediction.aggregate import AggRow
from smartflow.schemas.config import PredictionConfig

NAN = float("nan")
LAG_VARS = (
    ("queue", "queue_avg"),
    ("vc", "vehicle_count_avg"),
    ("speed", "speed_avg"),
    ("wait", "waiting_time_avg"),
)


def feature_names(cfg: PredictionConfig) -> list[str]:
    names = [f"{short}_lag{lag}" for short, _ in LAG_VARS for lag in cfg.lags_s]
    names.append("queue_ratio_lag0")
    for r in cfg.rolling_s:
        names += [f"queue_mean{r}", f"queue_std{r}", f"thr_sum{r}"]
    names += ["tod_sin", "tod_cos", "up_queue_sum", "up_queue_max"]
    names += [f"ctrl_{c}" for c in ALL_CONTROLLERS]
    return names


@dataclass(frozen=True, slots=True)
class FeatureRow:
    intersection_id: str
    sim_time: float
    event_time: datetime
    queue_now: float
    storage_capacity_veh: int
    values: tuple[float, ...]  # theo thứ tự feature_names(cfg)


def time_of_day(event_time: datetime) -> tuple[float, float]:
    sec = event_time.hour * 3600 + event_time.minute * 60 + event_time.second
    angle = 2 * math.pi * sec / 86400
    return math.sin(angle), math.cos(angle)


class FeatureBuilder:
    """Nhận lần lượt các cửa sổ đã đóng (mọi intersection của cùng cửa sổ một lúc), theo thứ tự thời gian."""

    def __init__(
        self,
        upstream: dict[str, tuple[str, ...]],
        controller: str,
        cfg: PredictionConfig,
        tz: object,
    ) -> None:
        self.cfg = cfg
        self.upstream = upstream
        self.tz = tz
        w = cfg.agg_window_s
        self.lag_steps = [lag // w for lag in cfg.lags_s]
        self.roll_steps = [r // w for r in cfg.rolling_s]
        self.depth = max([*self.lag_steps, *(s - 1 for s in self.roll_steps)]) + 1
        self.hist: dict[str, deque[AggRow]] = {}
        self.ctrl = tuple(1.0 if c == controller else 0.0 for c in ALL_CONTROLLERS)
        self.names = feature_names(cfg)

    def push(self, rows: Iterable[AggRow]) -> list[FeatureRow]:
        """Thêm 1 cửa sổ; trả về feature cho các intersection đã đủ lịch sử."""
        current = {r.intersection_id: r for r in rows}
        for iid, row in current.items():
            h = self.hist.setdefault(iid, deque(maxlen=self.depth))
            if h and row.sim_time <= h[-1].sim_time:
                raise ValueError(f"{iid}: window {row.sim_time} not after {h[-1].sim_time}")
            if h and row.sim_time - h[-1].sim_time != self.cfg.agg_window_s:
                h.clear()  # thiếu cửa sổ: lag theo chỉ số sẽ lệch → khởi động lại lịch sử
            h.append(row)
        out: list[FeatureRow] = []
        for iid in sorted(current):
            h = self.hist[iid]
            if len(h) < self.depth:
                continue
            out.append(self._features(iid, list(h), current))
        return out

    def _features(self, iid: str, h: Sequence[AggRow], current: dict[str, AggRow]) -> FeatureRow:
        now = h[-1]
        vals: list[float] = []
        for _, attr in LAG_VARS:
            vals += [float(getattr(h[-1 - k], attr)) for k in self.lag_steps]
        cap = now.storage_capacity_veh
        vals.append(now.queue_avg / cap if cap > 0 else 0.0)
        for steps in self.roll_steps:
            window = h[-steps:]
            q = [r.queue_avg for r in window]
            m = sum(q) / len(q)
            vals += [m, math.sqrt(sum((x - m) ** 2 for x in q) / len(q))]
            vals.append(float(sum(r.throughput_sum for r in window)))
        local = now.window_end.astimezone(self.tz)  # type: ignore[arg-type]
        vals += list(time_of_day(local))
        ups = [current[u].queue_avg for u in self.upstream.get(iid, ()) if u in current]
        missing = len(ups) < len(self.upstream.get(iid, ()))
        if not self.upstream.get(iid):
            vals += [0.0, 0.0]
        elif missing:
            vals += [NAN, NAN]
        else:
            vals += [sum(ups), max(ups)]
        vals += list(self.ctrl)
        return FeatureRow(
            intersection_id=iid,
            sim_time=now.sim_time,
            event_time=now.window_end,
            queue_now=now.queue_avg,
            storage_capacity_veh=now.storage_capacity_veh,
            values=tuple(vals),
        )
