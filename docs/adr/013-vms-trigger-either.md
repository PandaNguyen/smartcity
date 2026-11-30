# ADR-013: VMS trigger `either` (dự báo hoặc hiện tại)

- Trạng thái: Accepted (2026-11-27), chủ dự án đồng ý sau review ADR-011.

## Bối cảnh

Model chung `h300-20261126234258` (ADR-011) đạt AC 3.1 trên cả hai hold-out nhưng trên `incident_osm` có
recall lớp HIGH 0.052 (F1 0.089, persistence 0.337): model ít khi dự báo HIGH. Với `trigger = predicted`,
dự báo LOW che mất mức HIGH hiện tại → VMS trên OSM gần như không kích hoạt.

## Quyết định

- Thêm `vms_policy.trigger = either`: level hiệu dụng của mỗi intersection = mức nặng hơn giữa dự báo và
  level của cửa sổ 10 s vừa đóng (thứ tự LOW < MEDIUM < HIGH). `trigger_source` của sự kiện ghi nguồn đã
  cho mức đó (`current` khi hiện tại nặng hơn, ngược lại `predicted`).
- `either` là mặc định trong `defaults.yaml` cho mọi scenario. `predicted` và `current` vẫn chọn được.

## Hệ quả

- Report sweep `vms_test` grid của Phase 3 (`reports/20261126220916`) chạy với `trigger = predicted` và
  model cũ; không so trực tiếp được với sweep chạy sau ADR-013.
