# ADR-008: Mỗi run một job Flink + watermark heartbeat

- Trạng thái: Accepted (2026-11-26). "Mỗi run một job" do chủ dự án chọn; heartbeat là chi tiết triển khai.
- Phạm vi: Phase 2+

## Vấn đề

1. §3.3 đặt `event_time = start_clock + sim_time` với `start_clock` cố định theo scenario, nên mọi run có
   cùng dải event time. §10 yêu cầu event-time window với watermark 30 s. Watermark của một job Flink chỉ
   tăng: một job dùng chung đã thấy run A sẽ bỏ event của run B như dữ liệu đến muộn. Quan sát thực tế:
   run live 1800 s mất ~270 s đầu (coverage 85%) vì một run ngắn chạy trước.
2. Partition rỗng: 9 intersection băm vào 6 partition → partition 2 và 4 không có key. Partition rỗng giữ
   watermark của reader ở mức thấp nhất; nếu bật `idle-timeout`, việc chuyển idle/active làm mất dữ liệu:
   - idle-timeout 10 s, publish ngay: mất cửa sổ 10 s [40, 50) s của B0–B2 (cùng reader với 2 partition
     rỗng) lúc partition rỗng chuyển idle;
   - idle-timeout 10 s, chờ 13 s rồi mới publish: mọi partition đã idle; khi publish nhanh (eval) reader
     active trước đẩy watermark lên xa, reader còn lại bị coi là đến muộn → mất phần lớn cửa sổ.

## Quyết định

- **Mỗi lần publish một job Flink SQL** (live run, `run --publish`, `replay`, `bench`):
  - lọc `run_id = '<run_id>'`; consumer group riêng (= tên job);
  - đọc Kafka từ `scan.startup.mode = timestamp` tại thời điểm bắt đầu phiên (đồng hồ host, cùng nguồn với
    CreateTime của record, không có biên — biên dương làm đọc lại đuôi lần publish trước và đếm trùng).
- **Watermark heartbeat, không dùng idle-timeout**: sau các event của mỗi giây sim, publisher gửi
  `event_type = "heartbeat"` (payload `{partition}`) tới **mọi** partition của `sim.traffic.raw`.
  Mọi partition luôn tiến watermark; job lọc `event_type = 'traffic_obs'` trước khi aggregate/sink.
  Đây là bổ sung vào danh sách `event_type` của §9.1.
- **Kết thúc phiên**: chờ `traffic_obs` ghi đủ số dòng đã gửi, rồi stop-with-savepoint `drain = true`
  (Flink phát MAX_WATERMARK → mọi cửa sổ còn mở được đóng, sink flush) → job FINISHED.
- Lỗi giữa chừng → cancel job. `smartflow stream jobs` / `stream cancel` để dọn job mồ côi.

## Hệ quả

- Giữ nguyên §3.3 và §10. Cửa sổ cuối run cũng được ghi, nên `stream verify` so **toàn bộ** cửa sổ.
- Thêm 6 message heartbeat cho mỗi giây sim.
- Submit job mất ~10–25 s (khởi động sql-client trong container).
- Số phiên publish đồng thời bị giới hạn bởi task slot (4 slot, parallelism mặc định 2 → 2 phiên).
- Watermark sinh ở source trước khi lọc `run_id`: hai phiên publish **đồng thời** có dải event time
  chồng nhau vẫn có thể làm job này bỏ dữ liệu của run kia (heartbeat của run khác cũng tiến watermark).
  Chưa hỗ trợ; cần chạy tuần tự.
