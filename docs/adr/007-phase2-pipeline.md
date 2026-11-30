# ADR-007: Quyết định triển khai Phase 2 (streaming pipeline)

- Trạng thái: Accepted (2026-11-26)

## Hạ tầng

- Compose project `smartflow`; cổng host lệch khỏi mặc định vì máy dev có stack khác (`traffic-twin`) dùng
  8081/9092: Kafka `localhost:19092`, TimescaleDB `localhost:15432`, Flink UI `localhost:18081`.
  Ghi đè bằng `SMARTFLOW_KAFKA_BOOTSTRAP`, `SMARTFLOW_DB_URL`, `SMARTFLOW_FLINK_REST`.
- Image pin: `apache/kafka:3.9.2` (KRaft, 1 broker), `timescale/timescaledb:2.31.2-pg16`,
  `flink:1.19.3-scala_2.12-java17` + connector (ADR-001).
- Profile: `core` (kafka, timescaledb), `stream` (jobmanager, taskmanager), `submit` (sql-client one-shot).
- Vòng đời job: mỗi run một job (ADR-008).

## Data contract

- Mỗi `traffic_obs` event = 1 approach của 1 intersection tại 1 thời điểm obs (khớp bảng `traffic_obs` §9.3).
- `event_time`, `produced_at` serialize dạng UTC `YYYY-MM-DDTHH:MM:SS.mmmZ` để Flink JSON
  (`ISO-8601`) đọc thành `TIMESTAMP_LTZ(3)`. Vẫn timezone-aware theo §9.1.
- Payload `traffic_obs` thêm `tls_id`, `storage_capacity_veh` (cần cho `congestion_level` trong stream).

## Stream job (Flink SQL)

- Watermark 30 s, không dùng idle-timeout (heartbeat, ADR-008), checkpoint 10 s.
- Gộp approach → intersection theo từng giây (TUMBLE 1 s), rồi cascade cửa sổ: TUMBLE 10 s, HOP 60 s/10 s,
  TUMBLE 5 phút. Định nghĩa: `vehicle_count_avg`, `queue_avg` = trung bình theo giây của tổng approach;
  `queue_max` = max theo giây; `speed_avg` = trung bình theo giây của trung bình approach; `throughput_sum`
  = tổng. `congestion_level` theo `queue_avg / storage_capacity_veh` với ngưỡng trong `defaults.yaml`
  (render vào SQL khi submit job).
- Sink JDBC upsert (Postgres dialect → `INSERT … ON CONFLICT DO UPDATE`) vào `traffic_obs`, `traffic_agg`,
  `signal_events`; sink Kafka `analytics.traffic.agg` theo envelope §9.1.
- `ingested_at` do trigger DB đặt ở mỗi INSERT/UPDATE (đo latency).
- `sim.edge.raw` được publish nhưng chưa có consumer (dashboard Phase 4).

## Runner

- `--mode live --rtf R`: pacing theo `R`, luôn publish, backend TraCI (`sumo`). Poll `ops.sim.control`
  chưa làm (thuộc Phase 4, khi có API phát lệnh).
- `--publish` ở mode eval: publish không ảnh hưởng mô phỏng (không dùng RNG).
- Runner ghi bảng `runs` khi publish; lỗi DB chỉ log cảnh báo.

## Replay / benchmark

- `--clone-intersections N`: mỗi intersection gốc thành N bản `<id>~000…` (spec không định nghĩa rõ;
  chọn cách hiểu "nhân N lần"). Giữ `run_id` nguồn để replay lặp lại là idempotent.
- `--max-sim-seconds`: giới hạn đoạn phát (thêm ngoài spec, để benchmark vừa thời gian).
- Latency hiệu chỉnh theo độ lệch đồng hồ host ↔ container DB (ước lượng kiểu NTP).
- Lag dựa trên offset Flink commit khi checkpoint → cận trên.

## AC 2.1 — đối chiếu offline

- `smartflow stream verify --run-id … --window 60`: so với aggregation tính lại từ `obs.parquet` bằng polars
  theo cùng định nghĩa. Xét các cửa sổ có window_end ≤ max event_time − 30 s (luôn đóng được bởi watermark);
  nhờ drain (ADR-008) các cửa sổ cuối cũng được ghi nhưng không bắt buộc trong phép so.
