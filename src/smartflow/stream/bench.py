"""Benchmark pipeline (§10, AC 2.3): replay + đo throughput, latency, consumer lag → docs/benchmarks.md.

- Throughput producer: events/s thực đạt của `replay`.
- Throughput sink: số dòng `traffic_obs` được ghi / khoảng thời gian ghi (theo `ingested_at`).
- Latency: `ingested_at − produced_at` (p50/p95) cho các dòng chạm tới trong lần bench.
  `produced_at` lấy giờ host, `ingested_at` lấy giờ container DB → báo cáo kèm độ lệch đồng hồ ước lượng.
- Consumer lag: high watermark − offset đã commit của group Flink, lấy mẫu mỗi giây.
  Flink chỉ commit offset khi checkpoint hoàn tất (10 s) → lag đo được là cận trên, dạng bậc thang.
"""

import csv
import os
import platform
import threading
import time
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from smartflow.messaging import topics
from smartflow.messaging.consumer import consumer_lag
from smartflow.storage.repository import fetch, server_now
from smartflow.stream.replay import ReplayStats, replay
from smartflow.stream.session import stream_session


@dataclass(frozen=True, slots=True)
class BenchResult:
    replay: ReplayStats
    rows_ingested: int
    sink_rows_per_s: float
    latency_p50_ms: float
    latency_p95_ms: float
    latency_max_ms: float
    lag_max: int
    lag_drain_s: float | None  # thời gian từ lúc replay xong tới khi lag = 0
    clock_skew_ms: float  # giờ DB − giờ host (ước lượng)
    flink_group: str


class LagSampler(threading.Thread):
    def __init__(self, bootstrap: str, group_id: str, interval_s: float = 1.0) -> None:
        super().__init__(daemon=True)
        self.bootstrap = bootstrap
        self.group_id = group_id
        self.interval_s = interval_s
        self.samples: list[tuple[float, int]] = []
        self._stop_event = threading.Event()
        self.t0 = time.perf_counter()

    def run(self) -> None:
        while not self._stop_event.is_set():
            try:
                per_partition = consumer_lag(self.bootstrap, self.group_id, topics.TRAFFIC_RAW)
                # Chỉ ghi mẫu khi mọi partition đã có offset commit (sau checkpoint đầu tiên).
                if per_partition and all(v is not None for v in per_partition.values()):
                    lag = sum(v for v in per_partition.values() if v is not None)
                    self.samples.append((time.perf_counter() - self.t0, lag))
            except Exception:  # KafkaException khi broker bận: bỏ mẫu
                pass
            self._stop_event.wait(self.interval_s)

    def stop(self) -> None:
        self._stop_event.set()


def estimate_clock_skew_ms(db_url: str, samples: int = 5) -> float:
    """(giờ DB − giờ host) theo phương pháp NTP đơn giản, lấy mẫu có RTT nhỏ nhất."""
    best: tuple[float, float] | None = None
    for _ in range(samples):
        t1 = datetime.now(UTC)
        db = server_now(db_url)
        t2 = datetime.now(UTC)
        rtt = (t2 - t1).total_seconds()
        skew = (db - (t1 + (t2 - t1) / 2)).total_seconds() * 1000
        if best is None or rtt < best[0]:
            best = (rtt, skew)
    return best[1] if best else 0.0


def run_bench(
    run_dir: Path,
    bootstrap: str,
    db_url: str,
    rest: str,
    *,
    speedup: float,
    clone_intersections: int,
    max_sim_seconds: float | None,
    drain_timeout_s: float = 300.0,
    parallelism: int = 2,
    out_dir: Path,
) -> BenchResult:
    out_dir.mkdir(parents=True, exist_ok=True)
    skew = estimate_clock_skew_ms(db_url)
    with stream_session(rest, db_url, run_dir.name, parallelism=parallelism) as session:
        bench_start = session.since_db
        sampler = LagSampler(bootstrap, session.job.name)
        sampler.start()
        stats = replay(
            run_dir,
            bootstrap,
            speedup=speedup,
            clone_intersections=clone_intersections,
            max_sim_seconds=max_sim_seconds,
        )
        session.expected_rows = stats.events
        replay_done = time.perf_counter() - sampler.t0
        drain_s: float | None = None
        deadline = time.perf_counter() + drain_timeout_s
        while time.perf_counter() < deadline:
            last = sampler.samples[-1] if sampler.samples else None
            if last is not None and last[0] > replay_done and last[1] == 0:
                drain_s = last[0] - replay_done
                break
            time.sleep(1)
        sampler.stop()
        sampler.join(timeout=5)

    rows = fetch(
        db_url,
        """
        SELECT count(*),
               EXTRACT(EPOCH FROM max(ingested_at) - min(ingested_at)),
               percentile_cont(0.5) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM ingested_at - produced_at)),
               percentile_cont(0.95) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM ingested_at - produced_at)),
               max(EXTRACT(EPOCH FROM ingested_at - produced_at))
        FROM traffic_obs
        WHERE run_id = %s AND ingested_at >= %s
        """,
        (stats.run_id, bench_start),
    )
    n, span, p50, p95, pmax = rows[0]
    with (out_dir / "lag.csv").open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["t_s", "lag_messages"])
        writer.writerows((round(t, 2), lag) for t, lag in sampler.samples)
    # Latency hiệu chỉnh theo độ lệch đồng hồ: (ingested_db − produced_host) − (db − host).
    return BenchResult(
        replay=stats,
        rows_ingested=int(n or 0),
        sink_rows_per_s=float(n) / float(span) if n and span else 0.0,
        latency_p50_ms=float(p50 or 0) * 1000 - skew,
        latency_p95_ms=float(p95 or 0) * 1000 - skew,
        latency_max_ms=float(pmax or 0) * 1000 - skew,
        lag_max=max((lag for _, lag in sampler.samples), default=0),
        lag_drain_s=drain_s,
        clock_skew_ms=skew,
        flink_group=session.job.name,
    )


def machine_info() -> dict[str, Any]:
    info: dict[str, Any] = {
        "os": f"{platform.system()} {platform.release()} ({platform.version()})",
        "cpu": platform.processor(),
        "logical_cpus": os.cpu_count(),
        "python": platform.python_version(),
    }
    return info


def append_markdown(
    path: Path, result: BenchResult, params: dict[str, Any], extra: dict[str, Any]
) -> None:
    r = result
    lines = [
        f"## Bench {datetime.now(UTC).strftime('%Y-%m-%d %H:%M:%S UTC')}",
        "",
        "**Cấu hình:** " + ", ".join(f"`{k}={v}`" for k, v in params.items()),
        "",
        "**Máy:** " + ", ".join(f"{k}: {v}" for k, v in {**machine_info(), **extra}.items()),
        "",
        "| Chỉ số | Giá trị |",
        "|---|---|",
        f"| Events phát (replay) | {r.replay.events:,} trong {r.replay.wall_s:.1f} s |",
        f"| Producer throughput mục tiêu / thực đạt | {r.replay.target_events_per_s:,.0f} / {r.replay.achieved_events_per_s:,.0f} events/s |",
        f"| Lỗi gửi (delivery errors) | {r.replay.delivery_errors} |",
        f"| Dòng `traffic_obs` ghi trong lần bench | {r.rows_ingested:,} |",
        f"| Sink throughput (theo `ingested_at`) | {r.sink_rows_per_s:,.0f} rows/s |",
        f"| Latency p50 / p95 / max (`ingested_at − produced_at`) | {r.latency_p50_ms:,.0f} / {r.latency_p95_ms:,.0f} / {r.latency_max_ms:,.0f} ms |",
        f"| Độ lệch đồng hồ DB − host (đã trừ vào latency) | {r.clock_skew_ms:,.1f} ms |",
        f"| Consumer lag max (group `{r.flink_group}`) | {r.lag_max:,} messages |",
        f"| Thời gian xả lag về 0 sau khi replay xong | {f'{r.lag_drain_s:.1f} s' if r.lag_drain_s is not None else 'chưa về 0 trong timeout'} |",
        "",
        f"Chuỗi lag theo thời gian: `{extra.get('lag_csv', 'lag.csv')}`.",
        "",
    ]
    header = (
        ""
        if path.exists()
        else (
            "# Benchmarks\n\n"
            "Sinh bởi `smartflow bench` (SPEC §10). Chỉ ghi số đo thực tế; không suy rộng ngoài cấu hình đã đo.\n\n"
            "Phương pháp: xem docstring `src/smartflow/stream/bench.py`. Lag dựa trên offset Flink commit "
            "khi checkpoint (10 s) nên là cận trên.\n\n"
        )
    )
    with path.open("a", encoding="utf-8") as f:
        f.write(header + "\n".join(lines) + "\n")


def result_dict(result: BenchResult) -> dict[str, Any]:
    return asdict(result)
