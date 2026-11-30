# ADR-009: Quyết định triển khai Phase 3 (prediction + VMS)

- Trạng thái: Accepted (2026-11-26)
- Phạm vi: Phase 3

## Đã hỏi và được chủ dự án chốt

1. **Capacity theo E2.** E2 dài `min(lane, 100 m)` (§4.2), làn vào grid dài 179–190 m, còn §5 tính
   `storage_capacity_veh` theo toàn bộ chiều dài làn → `queue / capacity` tối đa quan sát được ≈ 0,60 trên
   `rush_hour`, mức `HIGH` (≥ 0,7) không bao giờ xảy ra. Quyết định: `storage_capacity_veh = Σ E2 length /
   vehicle_length_m` (`smartflow.sim.observer.build_layouts`). Ngưỡng 0,3/0,7 giữ nguyên. Detector không
   đổi → kết quả controller Phase 1 không đổi; chỉ `congestion_level` đổi. Run cũ có cột capacity cũ trong
   `obs.parquet`; `dataset build` tính lại capacity từ network.
2. **Hold-out = `incident`.** Train trên `normal` + `rush_hour` (cấu hình `prediction.train_scenarios`).
3. **Feature trên agg 10 s.** Feature §7.2 tính trên chuỗi cửa sổ TUMBLE 10 s (cùng định nghĩa job Flink,
   ADR-007), để prediction-service đọc `analytics.traffic.agg` đúng như bảng §9.2 mà không lệch
   train/serve. Một implementation duy nhất (`smartflow.prediction.features.FeatureBuilder`) dùng cho
   dataset, `InProcessProvider` và prediction-service.
4. **`vms_test` = `incident` + 2 VMS**: `VMS_W1` trên `left1A1` (downstream A1, B1, C1), `VMS_N1` trên
   `top1B2` (downstream B2, B1, B0). Trigger mặc định `predicted`, dùng level hiện tại khi chưa có dự báo.
5. **Incident làm route mất kết nối.** Đóng `B1C1_0` xóa kết nối duy nhất của lượt rẽ B0B1→B1C1 → SUMO
   dừng với lỗi fatal "has no valid route" (~2423 s; Phase 1 chưa từng chạy `incident` đủ 7200 s). Quyết
   định: thêm `--ignore-route-errors true` (`sumo.ignore_route_errors` trong `defaults.yaml`). Xe cần lượt
   rẽ đó chờ ở làn B0B1_0 rồi bị teleport sau `time_to_teleport_s`; tài xế không được báo trước (giữ ý
   nghĩa của VMS). Kiểm tra: `rush_hour` actuated seed 3, 900 s → SHA-256 tripinfo giống hệt khi bật/tắt cờ.

## Quyết định kỹ thuật

### Data contract / stream

- Agg thêm `waiting_time_avg` (trung bình theo giây của Σ `waiting_time_s` các approach) — cần cho lag
  `waiting_time_s` của §7.2. Thêm vào job Flink, `stream.offline`, `stream verify`, bảng `traffic_agg`
  (migration `002`, `ADD COLUMN`, không xóa dữ liệu).
- Payload Kafka `traffic_agg` thêm `waiting_time_avg`, `storage_capacity_veh` (prediction-service cần
  capacity để suy ra level dự báo).
- Payload mới: `prediction` (`intersection_id, horizon_s, target_time, queue_pred, congestion_level,
  storage_capacity_veh, model_version`), `vms_event` (`vms_id, kind, edge_id, trigger_source,
  intersections, rerouted, declined, guard_rejected, unchanged`).
- Bảng mới `predictions`, `vms_events` (hypertable, PK cho upsert idempotent).

### Feature (`prediction` trong `defaults.yaml`)

- Tại cuối cửa sổ `t`: lag `0, 60, 120, 300 s` của queue/vehicle_count/speed/waiting; rolling mean/std
  (population) của queue trên 60/300 s; tổng throughput 60/300 s; sin/cos giờ địa phương; tổng và max
  queue của intersection upstream 1 bước (`smartflow.prediction.topology`); one-hot controller.
- Thiếu cửa sổ (Kafka) → reset lịch sử của intersection đó; upstream thiếu → NaN (XGBoost xử lý missing).
- Target `y_H` = `queue_avg` của cửa sổ kết thúc tại `t + H`. `queue_total` của §7.1 hiểu là tổng queue
  các approach (cùng định nghĩa `queue_avg` của agg).

### Train / đánh giá

- Chỉ dùng run `mode = eval`, `status = ok`, không có VMS; trùng (scenario, controller, seed) → run dài
  nhất rồi mới nhất.
- CV GroupKFold theo seed trên tập train (chỉ báo cáo). Hyper-parameter XGBoost cố định trong YAML,
  không chọn theo hold-out.
- Baseline §7.3 "persistence, trung bình theo time-of-day" hiểu là **2 baseline**: persistence
  `ŷ = y(t)` và trung bình tập train theo (intersection, thời điểm đích). AC 3.1 so với persistence.
- F1 lớp HIGH: level dẫn xuất từ `ŷ / capacity` theo ngưỡng §5; NaN khi không có HIGH thật lẫn dự báo.
- Artifact: `data/models/congestion/h<H>-<ts>/{model.json, metadata.json}`; report
  `reports/prediction/<version>/report.md`.

### VMS (`vms_policy` trong `defaults.yaml`)

- `cost_e = alpha·T_e + beta_s·Q_e + gamma_s·C_e`: `T_e` = `edge.getTraveltime`, `Q_e` = queue approach /
  capacity approach (E2), `C_e` = `level_weight[level]` của intersection mà edge đi vào. Mặc định
  `alpha = 1, beta_s = 60, gamma_s = 120`, `level_weight = {LOW: 0, MEDIUM: 0.5, HIGH: 1}`.
  [Unverified] Giá trị chưa hiệu chỉnh, không tinh chỉnh theo kết quả sweep.
- Effort ghi bằng `edge.setEffort` cho mọi edge mỗi khi cửa sổ 10 s đóng và có VMS active; reroute bằng
  `vehicle.rerouteEffort`.
- "Xe đi vào VMS edge" = id mới xuất hiện trong `edge.getLastStepVehicleIDs` của edge VMS khi VMS active.
  Chỉ xét xe có route còn lại qua approach của intersection HIGH. Mỗi xe tối đa 1 lần/VMS.
- Capacity guard: khóa = route mới (phần còn lại); ≥ `max_reroute_per_min` xe trong 60 s → `setRoute` về
  route cũ (`guard_rejected`).
- Tắt VMS khi không còn intersection downstream HIGH trong `hold_s = 30 s`.
- RNG compliance: `random.Random("smartflow-vms:<seed>")`, xe xét theo thứ tự id → deterministic.
- Eval: `InProcessProvider` (model `prediction.model`, mặc định `latest`). Live: `KafkaProvider` (thread
  nền đọc `analytics.traffic.prediction`, lấy dự báo mới nhất có `sim_time ≤ now`).
- Run không có VMS không tạo aggregator/provider → hành vi Phase 1/2 giữ nguyên.

### Eval sweep `--vms-p`

- Mỗi giá trị `p` là một biến thể `controller@p=<p>`; baseline paired diff = `p = 0` (cùng seed).
- `runs.csv` thêm `vms_rerouted`, `vms_declined`, `vms_guard_rejected`, `vms_unchanged`.

### prediction-service

- `smartflow predict serve`: process riêng (§1.2: không tách microservice theo module; đây là consumer
  của Kafka như §3.1). Consumer group `smartflow-prediction-service`, mặc định đọc từ `latest`.
- Xử lý cửa sổ khi đủ mọi intersection của network, hoặc khi đã có cửa sổ sau đủ dữ liệu; cửa sổ đến
  sau khi đã xử lý bị bỏ (`late`).
