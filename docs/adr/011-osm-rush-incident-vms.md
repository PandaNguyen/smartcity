# ADR-011: Scenario cao điểm / incident / VMS trên `osm_badinh` + model dự báo chung

- Trạng thái: Accepted (2026-11-26)
- Phạm vi: mở rộng Phase 3–4 (sau review Phase 4: lưới grid3x3 không khớp bản đồ thật)

## Đã hỏi và được chủ dự án chốt

1. **Basemap**: mạng tổng hợp (`generator: netgenerate` / có `geo_anchor` trong `network.yaml`) được đánh
   dấu `synthetic: true` trong `GET /network`; UI tắt tile OSM và ghi chú "tọa độ minh họa". `osm_badinh`
   giữ tile OSM.
2. **Scenario OSM**: `rush_hour_osm` (profile như `rush_hour` grid: k = 0.6 → 1.0 → 1.4 → 1.0 → 0.7 tại
   0/1800/3600/5400/7200 s), `incident_osm` (= `rush_hour_osm` + đóng 1 làn 2400–3600 s), `vms_test_osm`
   (= `incident_osm` + 2 VMS). `normal_osm` (ADR-006) giữ nguyên để run cũ tái lập được.
3. **Số làn nguồn ≤ 2** khi tính budget demand (`gen_osm_scenario.py --max-source-lanes 2`): nguồn Hào Nam
   23 m / 5 làn không còn nhận lưu lượng gấp 2,5 lần. Không thêm đèn tại Giang Văn Minh – Kim Mã (giữ dữ
   liệu OSM; I cannot verify thực địa).
4. **Một model chung** cho grid3x3 + osm_badinh: train `normal, rush_hour, normal_osm, rush_hour_osm`;
   hold-out `incident` và `incident_osm`; AC 3.1 phải đạt trên **từng** hold-out; report theo
   scenario × controller. Thêm feature `queue_ratio_lag0 = queue / capacity` (capacity 36–196 xe).
5. **Incident/VMS chọn theo quy tắc tự động** (`simulation/tools/gen_osm_incident_vms.py`).

## Hiệu chỉnh demand `rush_hour_osm` (quy tắc như ADR-005, chỉ dùng controller `fixed`)

Ứng viên 150 / 200 / 250 veh/h/làn (k = 1), `fixed`, seed 1–3, 7200 s. Tiêu chí: mọi xe vào được mạng
(`waiting_to_insert = 0`) và teleport < 1%. Kết quả đo (run trong scratchpad, không phải eval):

| veh/h/làn | waiting_to_insert (s1/s2/s3) | teleport ratio |
|---|---|---|
| 150 | 0 / 0 / 0 | 0 / 0 / 0 |
| 200 | 154 / 178 / 254 | 0.0004 / 0.0003 / 0.0011 |
| 250 | 1214 / 1090 / 1077 | 0.0071 / 0.0035 / 0.0042 |

→ chọn **150 veh/h/làn** (2698.8 veh/h tại k = 1, 118 OD). Lệnh:
`python simulation/tools/gen_osm_scenario.py osm_badinh rush_hour_osm --vph-per-lane 150 --profile rush --max-source-lanes 2 --duration 7200 --warmup 900`.

## Incident và VMS (quy tắc, chạy trên 3 run `fixed` 150 veh/h/làn)

- Incident: làn phải của approach ≥ 2 làn có queue trung bình lớn nhất sau warm-up →
  `1565684314_0` (Phố Trịnh Hoài Đức, vào nút `GS_104834753`), đóng 2400–3600 s.
- VMS: 2 edge nguồn có tổng vph lớn nhất trong các OD có route (duarouter seed 1) qua edge bị đóng:
  `VMS_OSM1` @ `1571034508#0` (Phố Tôn Đức Thắng, 149.9 veh/h), `VMS_OSM2` @ `1203849313` (Phố Văn Miếu,
  143.3 veh/h). Downstream = các nút có approach trên các route đó (5 nút).
- Không dùng kết quả của maxpressure hay VMS khi chọn.

## Hệ quả

- Model cũ (`h300-20261126215849`) không còn dùng được (danh sách feature đổi) → train lại; report sweep VMS
  của Phase 3 (`reports/20261126220916`) vẫn ghi đúng model đã dùng lúc chạy.
- `vms_policy`, ngưỡng congestion, trọng số cost dùng chung cho cả hai network.
