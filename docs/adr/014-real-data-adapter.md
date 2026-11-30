# ADR-014: Adapter dữ liệu thật (camera, GPS) cho analytics path

- Trạng thái: Accepted (2026-11-27), chủ dự án chọn phương án; cần review code.
- Phạm vi: ngoài 5 phase của SPEC §12. Là điểm tích hợp ("placeholder"), chưa có nguồn dữ liệu thật nào.

## Bối cảnh

Mọi dữ liệu hiện tại do SUMO sinh ra (SPEC §1.2: Camera/YOLO là non-goal). Chủ dự án muốn có sẵn điểm tích hợp
để khi có dữ liệu thật (camera đếm xe, GPS probe) thì phần analytics của dự án vẫn chạy mà không phải sửa.

## Quyết định (chủ dự án chọn)

1. **Chỉ analytics path.** Dữ liệu thật → `traffic_obs` / `edge_obs` → Kafka → Flink → TimescaleDB →
   prediction-service → API/dashboard. Không chạm control loop, SUMO, `PhaseManager` hay đèn thật.
2. **Dùng chung topic `sim.*`.** Envelope thêm `source: "sim" | "real"` (mặc định `"sim"`),
   `schema_version` mặc định 2. Message v1 thiếu `source` vẫn đọc được (→ `"sim"`). Flink job khai báo cột
   tường minh nên bỏ qua trường mới; không đổi SQL.
3. **Nguồn stub:** camera (đếm xe theo approach) và GPS probe (tốc độ theo edge). Không làm nhận dạng ảnh.
4. **Mức độ:** interface + adapter đọc CSV + lệnh `smartflow ingest` + test + dữ liệu mẫu tổng hợp.

## Chi tiết

- Module `src/smartflow/ingest/`: `site` (cấu hình + chỉ mục mạng), `camera`, `gps`, `pipeline`, `run`.
- Site: `simulation/ingest/<site>/site.yaml` map `camera_id → (intersection_id = tls_id, approach = incoming
  edge)`. Lệnh kiểm tra mọi id với mạng SUMO trước khi đọc dữ liệu.
- Run: `run_id = real_<site>__external__s0__<ts>`, `controller = "external"`, `runs.mode = "real"`,
  `runs.config = {network, site, source, inputs}`. `sim_time` = giây từ batch đầu, `event_time` = thời điểm thật.
  Heartbeat sau mỗi batch (ADR-008), mỗi lần publish 1 job Flink.
- Camera: cột bắt buộc `timestamp` (có múi giờ), `camera_id`, `vehicle_count`, `queue_veh`, `mean_speed_mps`.
  Thiếu `halting` → `= queue_veh`; thiếu `occupancy_pct`, `waiting_time_s`, `throughput` → 0 và đếm vào
  `camera_fallback` trong output. Trùng (intersection, approach, thời điểm) → lỗi.
- GPS: map-match = lon/lat → XY bằng `libsumo.simulation.convertGeo(lon, lat, True)` rồi
  `sumolib.Net.getNeighboringEdges(x, y, max_match_m)`, lọc theo `heading_deg` nếu có. Gộp theo cửa sổ
  `window_s` căn theo epoch; event_time = cuối cửa sổ. Edge không có điểm → không phát.
- Dashboard: run `mode = "real"` hiện trong danh sách run cùng run live (`frontend/src/App.tsx`).

## Kiểm chứng API (SPEC §0.3), SUMO 1.28.0

- `libsumo.simulation.convertRoad(lon, lat, True, "passenger")` **luôn** trả về một edge, kể cả điểm cách mạng
  ~5 km (thử: trả `'1484026048'`) → không dùng để map-match.
- `sumolib.Net.getNeighboringEdges(x, y, 25)` trả `[]` cho điểm ngoài mạng; edge ngược chiều cách ~5.7 m →
  cần `heading_deg` để tách chiều.
- `rtree` không cài → sumolib dùng brute-force (có cảnh báo). Không thêm dependency (SPEC §11).

## Hạn chế đã biết

- Chưa có dữ liệu thật; định dạng CSV là giả định, sẽ phải đổi theo hệ thống camera/GPS thực tế.
- Camera chỉ phủ một phần approach → `queue_total` của intersection chỉ là tổng các approach có camera.
- `density_veh_per_km` từ GPS là mật độ xe probe, thấp hơn mật độ thật.
- Model dự báo (ADR-009/011) học trên dữ liệu mô phỏng có đủ `waiting_time_s`, `throughput`. Với dữ liệu thật
  thiếu các cột này (fallback = 0) thì [Inference] dự báo không còn giá trị; cần huấn luyện lại trên dữ liệu thật.
- Capacity (`storage_capacity_veh`) tính từ hình học mạng OSM, chưa đối chiếu thực địa (ADR-002).
- Dữ liệu mẫu `simulation/ingest/osm_badinh/sample/synthetic_*.csv` do
  `simulation/tools/gen_ingest_sample.py` sinh ngẫu nhiên (seed 7), **không phải dữ liệu thật**, không dùng
  làm kết quả trong báo cáo.

## Lệnh

```bash
uv run python simulation/tools/gen_ingest_sample.py          # sinh lại dữ liệu mẫu tổng hợp
uv run smartflow ingest --site osm_badinh \
  --camera simulation/ingest/osm_badinh/sample/synthetic_camera_counts.csv \
  --gps simulation/ingest/osm_badinh/sample/synthetic_gps_points.csv --dry-run
uv run smartflow ingest --site osm_badinh --camera <csv> --gps <csv> --speedup 60   # cần make init-stack + stream-up
```
