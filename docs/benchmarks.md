# Benchmarks

Sinh bởi `smartflow bench` (SPEC §10). Chỉ ghi số đo thực tế; không suy rộng ngoài cấu hình đã đo.

Phương pháp: xem docstring `src/smartflow/stream/bench.py`. Lag dựa trên offset Flink commit khi checkpoint (10 s) nên là cận trên.

## Bench 2026-11-26 09:09:21 UTC

**Cấu hình:** `run_id=rush_hour__maxpressure__s1__20261126160035`, `speedup=50.0`, `clone_intersections=100`, `max_sim_seconds=300.0`

**Máy:** os: Windows 10 (10.0.26200), cpu: Intel64 Family 6 Model 140 Stepping 1, GenuineIntel, logical_cpus: 8, python: 3.11.8, docker_vm: 8 CPU, 16615960576 B RAM, lag_csv: reports\bench\20261126160612\lag.csv

| Chỉ số | Giá trị |
|---|---|
| Events phát (replay) | 1,080,000 trong 68.9 s |
| Producer throughput mục tiêu / thực đạt | 180,000 / 15,670 events/s |
| Lỗi gửi (delivery errors) | 0 |
| Dòng `traffic_obs` ghi trong lần bench | 1,080,000 |
| Sink throughput (theo `ingested_at`) | 7,107 rows/s |
| Latency p50 / p95 / max (`ingested_at − produced_at`) | 50,831 / 80,071 / 85,469 ms |
| Độ lệch đồng hồ DB − host (đã trừ vào latency) | 19.3 ms |
| Consumer lag max (group `smartflow-rush_hour__maxpressure__s1__20261126160035-160612`) | 703,988 messages |
| Thời gian xả lag về 0 sau khi replay xong | 92.3 s |

Chuỗi lag theo thời gian: `reports\bench\20261126160612\lag.csv`.

## Bench 2026-11-26 09:10:33 UTC

**Cấu hình:** `run_id=rush_hour__maxpressure__s1__20261126160035`, `speedup=50.0`, `clone_intersections=1`, `max_sim_seconds=None`

**Máy:** os: Windows 10 (10.0.26200), cpu: Intel64 Family 6 Model 140 Stepping 1, GenuineIntel, logical_cpus: 8, python: 3.11.8, docker_vm: 8 CPU, 16615960576 B RAM, lag_csv: reports\bench\20261126160922\lag.csv

| Chỉ số | Giá trị |
|---|---|
| Events phát (replay) | 64,800 trong 36.0 s |
| Producer throughput mục tiêu / thực đạt | 1,800 / 1,800 events/s |
| Lỗi gửi (delivery errors) | 0 |
| Dòng `traffic_obs` ghi trong lần bench | 64,800 |
| Sink throughput (theo `ingested_at`) | 1,801 rows/s |
| Latency p50 / p95 / max (`ingested_at − produced_at`) | 728 / 1,450 / 2,144 ms |
| Độ lệch đồng hồ DB − host (đã trừ vào latency) | 6.3 ms |
| Consumer lag max (group `smartflow-rush_hour__maxpressure__s1__20261126160035-160922`) | 21,190 messages |
| Thời gian xả lag về 0 sau khi replay xong | 10.4 s |

Chuỗi lag theo thời gian: `reports\bench\20261126160922\lag.csv`.


## Ghi chú đọc kết quả (2026-11-26)

- `os: Windows 10 (10.0.26200)` là chuỗi do `platform.release()` của Python trả về; máy thực tế là Windows 11 Pro build 26200.
- Producer, Kafka, Flink và TimescaleDB chạy chung một máy (8 CPU); các số đo không tách được ảnh hưởng tranh chấp CPU.
- Cấu hình theo spec (`clone_intersections=100`, `speedup=50`, mục tiêu 180,000 events/s): producer Python đạt 15,670 events/s, sink đạt 7,107 rows/s. Sink chậm hơn producer nên lag tăng tới 703,988 messages; latency p50/p95 (≈51 s / 80 s) chủ yếu là thời gian xếp hàng khi quá tải.
- Cấu hình dưới ngưỡng (`clone_intersections=1`, 1,800 events/s): sink theo kịp producer; latency p50/p95 = 728 / 1,450 ms.
- [Inference] Lag tối đa 21,190 ở cấu hình dưới ngưỡng cỡ 10 s × 1,800 events/s, phù hợp với việc offset chỉ commit mỗi checkpoint 10 s; con số này là cận trên, không phải backlog thật.
- Chưa đo các cấu hình trung gian để xác định điểm bão hòa chính xác của sink.