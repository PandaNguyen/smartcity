# ADR-005: Quyết định triển khai Phase 1a

- Trạng thái: Accepted (2026-11-26)
- Phạm vi: Phase 1a (sim + control + eval harness)

## Đã hỏi và được chủ dự án chốt

1. **Hash tripinfo (AC 1a.2).** SUMO 1.28.0 ghi comment header có timestamp và đường dẫn output vào
   `tripinfo.xml`, nên SHA-256 của file thô luôn khác. Digest dùng cho AC 1a.2 là SHA-256 của nội dung
   tính từ thẻ gốc `<tripinfos` trở đi (bỏ XML declaration + comment header). File gốc giữ nguyên.
   Hàm: `smartflow.eval.metrics.tripinfo_digest`.
2. **`q_out` của Max-Pressure** = `lane.getLastStepHaltingNumber(out_lane)` (subscription). E1 ở làn ra
   vẫn được sinh theo §4.2 (đo lưu lượng), không dùng cho `q_out`.
   `q_in` = E2 jam length (vehicles) của làn vào, cùng định nghĩa với `queue_veh` §5.
3. **Ưu tiên trong PhaseManager.** `min_green` luôn được giữ: `max_red` chỉ ép đổi pha khi pha hiện tại
   đã đủ `min_green`. Thứ tự khi đã đủ `min_green`: `max_red` > `max_green` > request của controller.
   Đủ `max_green` mà không pha nào khác có demand → chuyển sang pha kế tiếp theo vòng.
   Hệ quả: mọi pha xanh nằm trong `[min_green, max_green]` không có ngoại lệ (chặt hơn invariant 2).
4. **Webster.** `s = 1800 pcu/h/làn`; PCU: car 1.0, motorcycle 0.3, bus 2.0, truck 2.0.
   [Unverified] Hệ số PCU là giá trị đề xuất, chưa đối chiếu tiêu chuẩn; nằm trong
   `simulation/config/defaults.yaml`, đổi được.

## Quyết định kỹ thuật (không ảnh hưởng semantics của spec)

- **Grid 9 nút có đèn.** `netgenerate --grid --grid.number=3` chỉ sinh 5 TLS (4 nút góc có 2 nhánh).
  Thêm `--grid.attach-length=200` để mọi nút có 4 nhánh → 9 TLS. Id edge dùng đúng id của netgenerate
  (`left1A1`, `C1right1`, ...), không đổi tên.
- **Projection giả.** `netgenerate` không có option `--proj`. Sau khi sinh, ghi đè `<location>` trong
  `.net.xml` bằng phép chiếu `tmerc` tâm tại `geo_anchor` (cấu hình trong `network.yaml`).
- **Approach** = id incoming edge (§5 cho phép).
- **`intersection_id` = `tls_id`** (grid: mỗi TLS điều khiển 1 junction).
- **`IntersectionObs` thêm 2 field** `current_green: int | None` và `green_elapsed_s: float`. Lý do: §6.3
  yêu cầu Max-Pressure kiểm tra "green hiện tại ≥ min_green" và "tie → giữ pha hiện tại", mà controller
  không được gọi TraCI.
- **Demand của pha** (dùng cho `max_red`, `max_green`) = có ít nhất 1 xe trong E2 của làn vào thuộc pha.
- **`mean_speed` khi E2 trống** = tốc độ tối đa của làn (free flow), không để NaN.
- **Webster** cần thêm tham số không có trong spec, đặt trong YAML: `lost_time_per_phase_s` (mặc định
  = Y + R = 5), `cycle_min_s`/`cycle_max_s` (40/150), `max_flow_ratio` (0.9, chặn Y khi quá bão hòa).
  Flow lấy từ route đã sinh × hệ số `k` lớn nhất của profile. Green mỗi pha được kẹp vào
  `[min_green, max_green]` của `control.timing`.
- **Mức demand của scenario** (spec chỉ cho 1 flow ví dụ): 12 lối vào, mỗi lối 1 OD đi thẳng 300 veh/h
  + 2 OD rẽ 100 veh/h tại `k = 1`. Chọn bằng tiêu chí không phụ thuộc kết quả của controller adaptive:
  với `fixed` mọi xe đều vào được mạng trong 7200 s và teleport dưới ngưỡng 1%; các mức ×1.5 trở lên
  để lại hàng nghìn xe chưa vào được mạng (quá bão hòa). Không tinh chỉnh demand theo kết quả `maxpressure`.
- **`webster`, `actuated` dùng chuỗi chuyển pha Y + R giống PhaseManager** (sinh từ cùng hàm
  `transition_states`). `fixed` giữ nguyên program mặc định của netgenerate (theo §6.3).
- **Demand:** flow `probability` (Bernoulli/giây) theo interval 300 s, `k` = trung bình profile trong
  interval; `duarouter --seed` sinh xe → ngẫu nhiên phụ thuộc seed.
- **Stack dữ liệu:** chọn polars (§11.1 cho phép polars hoặc pandas).
- **Thống kê:** bootstrap CI và Wilcoxon signed-rank (exact) viết thuần Python trong `smartflow.eval.stats`,
  vì scipy không có trong §11.
- **Detector output** ghi vào `/dev/null` (đã kiểm tra chạy được trên Windows với SUMO 1.28.0).
- **Eval backend** mặc định `libsumo`, mỗi run một process riêng.
