# ADR-003: Tỷ lệ phương tiện và sublane model

- Trạng thái: Accepted (2026-11-26)
- Chặn: Phase 1a (mix), Phase 1b (sublane)

## Quyết định

1. `vehicle_mix` mặc định dùng đúng ví dụ SPEC §4.5:
   `{car: 0.45, motorcycle: 0.40, bus: 0.05, truck: 0.10}`. Mỗi scenario YAML có thể ghi đè.
2. Sublane model (`--lateral-resolution`) **tắt** mặc định, bật bằng flag (SPEC §4.3).

## Lý do

Chủ dự án chọn theo ví dụ trong spec. Sublane tăng thời gian chạy; xem xét lại ở Phase 1b.
