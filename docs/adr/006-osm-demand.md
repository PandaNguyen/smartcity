# ADR-006: Demand cho network OSM

- Trạng thái: Accepted (2026-11-26), cần chủ dự án review
- Phạm vi: Phase 1b, scenario `normal_osm`

## Quyết định

- Scenario `normal_osm` (network `osm_badinh`), 3600 s sim, warm-up 900 s, `k = 0.8` không đổi.
- Sinh bằng `simulation/tools/gen_osm_scenario.py`:
  - Edge nguồn/đích = edge ở biên (node đầu/cuối chỉ nối với chiều ngược lại của chính nó).
  - Mỗi edge nguồn phát `200 veh/h/làn` tại `k = 1`; chia cho mọi edge đích đi tới được, theo trọng số
    số làn của đích; bỏ OD quay đầu và OD < 5 veh/h.
- Tên scenario là `normal_osm` (không ghi đè `normal` của grid3x3) để eval của Phase 1a vẫn tái lập được.

## Hạn chế đã biết (từ run thử, không phải kết quả eval)

- Nút Giang Văn Minh → Kim Mã không có đèn trong OSM; xe rẽ trái phải nhường, gây trễ chèn xe lớn ở
  edge nguồn `-1258541042#3` với mọi controller. I cannot verify ngoài thực địa nút này có đèn hay không.
- bbox cắt Hào Nam thành đoạn nguồn 22.9 m, 5 làn (`711708477#0`); trọng số theo làn khiến đoạn này nhận
  lưu lượng lớn và có hàng chờ chèn xe.
- Hai điểm trên chưa được sửa: cần chủ dự án quyết (thêm đèn thủ công, nới bbox, hoặc đổi trọng số).
