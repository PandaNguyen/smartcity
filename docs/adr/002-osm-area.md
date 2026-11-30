# ADR-002: Khu vực OSM

- Trạng thái: Accepted (2026-11-26)
- Chặn: Phase 1b

## Quyết định

- Khu vực: Ba Đình / Đống Đa, Hà Nội — trục Cát Linh, Giảng Võ, Hào Nam, Nguyễn Thái Học, Tôn Đức Thắng,
  Hùng Vương.
- bbox (south, west, north, east): `21.026, 105.822, 21.034, 105.836`.
- Network: `simulation/networks/osm_badinh/`. Dữ liệu OSM tải qua Overpass API ngày 2026-11-26
  (`osm_base` ghi trong `badinh.osm.xml`), lưu vào repo để build tái lập được.
- Chỉ giữ đường `primary/secondary/tertiary/trunk` (+ `_link`), cho phép xe `passenger`; cắt theo bbox.
- Bỏ TLS (`--tls.unset`) ở 2 nút chỉ có 1 pha xanh sau khi import (đèn qua đường giữa block, không có pha
  xung đột cho xe). Còn 6 nút giao có đèn.

## Lý do

Chủ dự án chọn trong 4 ứng viên (Cầu Giấy, Nam Hoàn Kiếm, Ba Đình, Đống Đa). Ứng viên này có số cụm đèn
vừa phải và không có cầu vượt trên đường chính trong bbox (truy vấn Overpass 2026-11-26).

## Giới hạn

- I cannot verify dữ liệu OSM khớp thực địa (vị trí đèn, số làn, hướng một chiều).
- Trong bbox không có nút đèn nào trên Kim Mã.
- Kiểm tra trực quan bằng `sumo-gui`/`netedit` (SPEC §4.1) do chủ dự án thực hiện.
