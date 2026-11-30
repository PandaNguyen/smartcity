"""Adapter dữ liệu thật → analytics path (ADR-014).

Chỉ đi vào analytics path (§3.1): nguồn thật được đổi sang payload `traffic_obs` / `edge_obs` có sẵn
rồi publish lên `sim.traffic.raw` / `sim.edge.raw` với `envelope.source = "real"`. Không chạm control
loop, SUMO hay đèn thật (SPEC §1.2).

- `site`: cấu hình site (camera → intersection/approach) + chỉ mục mạng SUMO để kiểm tra id.
- `camera`: số đếm theo camera (CSV) → `traffic_obs`.
- `gps`: điểm GPS probe (CSV) → map-match về edge → `edge_obs` theo cửa sổ.
- `pipeline`: gộp nguồn theo thời gian, publish kèm heartbeat (ADR-008).
"""
