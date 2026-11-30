# ADR-012: Màn hình mô phỏng 3D (mẫu xe ≤ 500, deck.gl)

- Trạng thái: Accepted (2026-11-26)
- Phạm vi: mở rộng Phase 4 (§12: "WebSocket gửi edge-level + intersection-level … tùy chọn sample ≤ 500 xe")

## Đã hỏi và được chủ dự án chốt

1. **deck.gl 3D + xe chạy**, không thêm dependency (không three.js, không model glTF, không nhà 3D).
2. **Topic mới `sim.vehicle.raw`** (1 partition, key = run_id; thêm vào `topics.yaml`, ngoài bảng §9.2):
   event `vehicle_sample` mỗi giây sim khi publish. Không qua Flink, không lưu DB; API giữ mẫu mới nhất và
   gửi kèm snapshot WebSocket.

## Quyết định kỹ thuật

- **Runner** (`smartflow.sim.vehicles.VehicleSampler`): subscribe từng xe khi vào mạng
  (`simulation.getDepartedIDList`) các biến vị trí, góc, tốc độ, vType, edge; lấy mẫu bằng 1 lời gọi
  `vehicle.getAllSubscriptionResults()`. Quá 500 xe → chọn theo CRC32 của id (ổn định giữa các khung).
  Chỉ đọc state, chỉ chạy khi publish → không ảnh hưởng determinism của eval.
- **XY → lon/lat**: affine khớp 3 điểm `simulation.convertGeo` lúc bắt đầu run (thay vì 500 lời gọi mỗi
  giây). Đo trên 2000 điểm ngẫu nhiên trong boundary so với `convertGeo`: `osm_badinh` (1648 × 1062 m)
  sai số max 0.102 m, p95 0.076 m; `grid3x3` (800 × 800 m) max 0.037 m.
- **Frontend** (`Sim3DView`): camera nghiêng (pitch 60°), đường vẽ theo bề rộng `số làn × 3.2 m`, 2 chiều
  tách sang phải; dải màu tốc độ ở mép trong; xe là khối hộp (car 4.5×1.8×1.5 m, motorcycle 2.0×0.8×1.3,
  bus 12×2.5×3.2, truck 8×2.5×3.0); vị trí nội suy tuyến tính giữa 2 khung (khoảng cách khung đo thực tế,
  300–2000 ms), góc nội suy theo cung ngắn. Cột queue tại nút (cao = queue × 1.5 m, màu = level), cột đèn
  ở cuối mỗi approach (màu = trạng thái các link của approach đó, từ `tls_links` trong `/network`), bảng
  VMS (tím khi active), cột đỏ khi incident.
- **Giới hạn**: ở rtf 10, 2 khung liên tiếp cách nhau ~10 s sim → xe đi thẳng giữa 2 điểm, cắt góc khi
  rẽ. rtf thấp hơn (2–5) cho chuyển động gần thực hơn. Chỉ có ở run live/publish.

## Kiểm tra (run live `vms_test_osm`, maxpressure, seed 1, rtf 10, 1200 s, qua API + WebSocket)

- 120 khung có xe; khung cuối 83/83 xe nằm trong bbox ADR-002; đủ 4 vType.
- Cùng xe ở 2 khung liên tiếp (cách 10 s sim): dịch chuyển trung vị 86.3 m.
- `GET /network`: `osm_badinh` `synthetic = false`, `tls_links` 6 TLS; `grid3x3` `synthetic = true`.
- Chưa kiểm tra hiển thị trên trình duyệt (cần người dùng xem thủ công).
