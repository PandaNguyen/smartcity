# ADR-010: Quyết định triển khai Phase 4 (API + dashboard)

- Trạng thái: Accepted (2026-11-26)
- Phạm vi: Phase 4

## Đã hỏi và được chủ dự án chốt

1. **Process model.** FastAPI chạy trên host (`smartflow api`). `POST /runs` spawn subprocess
   `python -m smartflow run --mode live --run-id <id> ...` (một process giữ TraCI, §3.1); tối đa 1 run live
   cùng lúc (409 nếu đang có run, ADR-008). `POST /runs/{id}/control` publish `sim_control` lên
   `ops.sim.control` (key = run_id); runner poll không block mỗi step. API tự khởi động prediction-service
   (`python -m smartflow predict serve`) một lần nếu đã có model.
2. **Nguồn WebSocket.** API consume trực tiếp topic raw (`sim.traffic.raw`, `sim.edge.raw`,
   `sim.signal.events`, `analytics.traffic.prediction`, `sim.vms.advisories`), không qua Flink (watermark
   30 s ≈ 3 s wall ở rtf 10). Runner publish event mới `tls_state` (1 Hz, key = run_id) trên
   `sim.signal.events`: state đèn + controller từng TLS, controller đích, TLS đang chờ chuyển, paused,
   VMS p, incident đang hoạt động, 5 lệnh gần nhất (applied/rejected). Job Flink lọc
   `event_type = 'signal_event'` trước khi sink `signal_events`.
3. **`set_controller` khi đang chạy: chuyển tại pha xanh** (`smartflow.sim.signals.SignalSwitcher`).
   Live nạp sẵn program `webster`, `actuated` (+ `0` = `fixed`). Mỗi TLS chỉ chuyển khi state hiện tại là
   một pha xanh của PhaseTable: → program P: `setProgram(P)` + `setPhase(i)` với phase i của P có state
   trùng; → maxpressure: PhaseManager bắt đầu từ pha xanh hiện tại (`green_elapsed = 0`); maxpressure →
   program: chỉ khi PhaseManager ở GREEN. Ghi `signal_event` `reason = set_controller:<name>`. Thời gian
   xanh trước khi chuyển không tính vào min/max green của controller mới.
4. **Basemap**: raster OSM `tile.openstreetmap.org` (cần internet ở trình duyệt, có attribution); lớp nền
   tối hiển thị khi tile không tải được.

## Quyết định kỹ thuật

- **Kiểm chứng SUMO 1.28** (traci + libsumo): nạp thêm program bằng additional làm program **nạp cuối**
  thành active; `setRedYellowGreenState` chuyển TLS sang program `online`; `setProgram` + `setPhase` chuyển
  lại được. Vì vậy live gọi `setProgram` tường minh cho controller ban đầu (cả `fixed` = `"0"`); eval giữ
  thứ tự gọi TraCI như Phase 1. Kiểm tra hồi quy: `rush_hour` seed 1, 7200 s, cả 4 controller → SHA-256
  tripinfo trùng run Phase 3.
- **Lệnh operator** (`SimControlPayload`): `pause`, `resume`, `set_controller{controller}`,
  `trigger_incident{lane, duration_s}`, `set_vms_p{vms_p}`. Lệnh sai (lane không tồn tại, scenario không
  có VMS, đóng chồng thời gian trên cùng làn) bị `rejected`, không dừng mô phỏng; ghi vào
  `run.json.control_log`.
- **Pause**: runner dừng step, vẫn publish `tls_state` mỗi 0,5 s wall; khi resume dịch mốc pacing.
- **Consumer lệnh** `assign` thẳng cuối partition của `ops.sim.control` (không chờ rebalance group).
- **`run_metrics`**: runner ghi khi publish xong; `smartflow db import-runs` nạp run Phase 1/3 từ
  `data/runs/*/{run.json,metrics.json}` (idempotent) để trang Comparison đọc.
- **Endpoint thêm ngoài bảng §12**: `/health` (§14), `/scenarios` (form start run), `/runs/{id}/vms`.
  `GET /network?network=<name>` (mặc định grid3x3), GeoJSON có `tls_id` trên nút giao.
- **Độ trễ hiển thị** = lúc trình duyệt nhận snapshot − `produced_at` của obs mới nhất (hiển thị trên
  panel Status; WS cũng gửi `latency_s` tính ở server).
- **Frontend**: React 18.3.1 + Vite 5.4.11 + TypeScript 5.6.3, maplibre-gl 4.7.1, deck.gl 9.0.38
  (`MapboxOverlay`), ECharts 5.5.1; pin chính xác trong `package-lock.json` (bản phát hành 2024). Không
  dùng router (4 tab). Edge 2 chiều được dịch 3 m sang phải để không chồng nhau. FastAPI serve
  `frontend/dist` ở `/`; dev dùng Vite proxy.
- **Dependency**: `fastapi[standard]` (gói cài đặt chính thức của FastAPI, gồm uvicorn, websockets và httpx
  cho `TestClient`).
- **Chưa làm**: profile Compose `app` (API chạy trên host vì phải spawn sim-runner); test tự động cho UI
  (chỉ `tsc` typecheck + build).
