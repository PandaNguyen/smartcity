# BÁO CÁO BÀI TẬP LỚN

## SmartFlow: Hệ thống Digital Twin giao thông đô thị với điều khiển tín hiệu thích nghi, dự báo ùn tắc và định tuyến lại qua VMS

| Mục | Nội dung |
|---|---|
| Học phần | [CẦN BỔ SUNG] |
| Giảng viên hướng dẫn | [CẦN BỔ SUNG] |
| Nhóm / Sinh viên thực hiện | [CẦN BỔ SUNG] |
| Ngày hoàn thành | [CẦN BỔ SUNG] |

> **Quy ước của báo cáo.** Mọi nhận định kỹ thuật được đối chiếu với mã nguồn, cấu hình, các bản ghi quyết định kiến trúc (ADR, `docs/adr/`) và các báo cáo do chính hệ thống sinh ra (`reports/`, `docs/benchmarks.md`). Số liệu thực nghiệm chỉ được trích từ các báo cáo đó, kèm tên nguồn; không có số liệu nào được ước lượng hay tự tạo. Nội dung chưa có dữ liệu được đánh dấu **[CẦN BỔ SUNG]**. Nội dung suy luận được gắn nhãn **[Inference]**. Các vị trí đề xuất chèn hình, sơ đồ và bảng được đánh dấu **[HÌNH x.y]** hoặc **[BẢNG x.y]**.

---

## MỤC LỤC (đề xuất)

- Tóm tắt
- 1. Giới thiệu
- 2. Cơ sở lý thuyết và công nghệ
- 3. Phân tích yêu cầu
- 4. Kiến trúc hệ thống
- 5. Thiết kế mô phỏng và điều khiển tín hiệu
- 6. Luồng dữ liệu và xử lý theo luồng
- 7. Dự báo ùn tắc và định tuyến lại qua VMS
- 8. Lưu trữ dữ liệu, API và giao diện
- 9. Kiểm thử và đánh giá thực nghiệm
- 10. Thảo luận, hạn chế và hướng phát triển
- Kết luận
- Tài liệu tham khảo
- Phụ lục

---

## TÓM TẮT

SmartFlow là một hệ thống Digital Twin giao thông đô thị xây dựng trên bộ mô phỏng vi mô SUMO phiên bản 1.28.0. Hệ thống gồm bốn khối chức năng: (i) mô phỏng có thể tái lập theo hạt giống ngẫu nhiên, trên hai mạng đường là lưới tổng hợp 3×3 và một khu vực trích từ OpenStreetMap tại Ba Đình – Đống Đa (Hà Nội); (ii) điều khiển đèn tín hiệu với bốn chiến lược (fixed-time mặc định, Webster, actuated của SUMO và Max-Pressure) cùng một lớp an toàn `PhaseManager`; (iii) đường ống dữ liệu theo luồng gồm Kafka, Flink SQL và TimescaleDB; (iv) dự báo ùn tắc bằng XGBoost, định tuyến lại phương tiện qua biển báo thông tin biến đổi (VMS), và một dashboard vận hành.

Kiến trúc tách hai đường dữ liệu. Đường điều khiển chạy đồng bộ trong một tiến trình duy nhất giữ kết nối với SUMO nhằm bảo đảm tính xác định. Đường phân tích chạy bất đồng bộ qua Kafka và Flink, với đầu ra ghi idempotent vào TimescaleDB. Báo cáo trình bày cơ sở kỹ thuật, các thuật toán và luồng xử lý, sau đó đối chiếu với các kết quả thực nghiệm đã được hệ thống ghi lại. Với số lần lặp N = 5 seed, các kiểm định Wilcoxon exact hai phía không thể cho p nhỏ hơn 0,0625, nên các kết luận về khác biệt giữa controller mang tính mô tả. Trên mạng lưới tổng hợp, Max-Pressure cho thời gian chờ trung bình thấp hơn Webster ở cả ba kịch bản; trên mạng OSM, Max-Pressure cho thời gian chờ cao hơn Webster ở cả ba kịch bản đã chạy, còn actuated thấp hơn. Báo cáo chưa phân tích nguyên nhân của sự khác biệt này. Mô hình dự báo đạt tiêu chí MAE thấp hơn baseline persistence trên cả hai tập hold-out, nhưng độ nhạy với mức HIGH trên tập OSM còn thấp.

**Từ khóa:** Digital Twin, SUMO, điều khiển tín hiệu thích nghi, Max-Pressure, Apache Kafka, Apache Flink, TimescaleDB, XGBoost, VMS.

---

## 1. GIỚI THIỆU

### 1.1. Bối cảnh và bài toán

Bài toán mà dự án giải quyết gồm ba phần gắn với nhau. Thứ nhất, cần một môi trường mô phỏng giao thông tái lập được để so sánh các chiến lược điều khiển tín hiệu bằng phương pháp thống kê. Thứ hai, cần một đường ống xử lý theo luồng để biến dữ liệu quan trắc của mô phỏng thành các chỉ số tổng hợp theo cửa sổ thời gian. Thứ ba, cần dùng các chỉ số đó để dự báo mức ùn tắc ngắn hạn và kích hoạt các can thiệp định tuyến.

[CẦN BỔ SUNG: đoạn dẫn nhập về thực trạng ùn tắc giao thông đô thị, kèm số liệu và trích dẫn từ nguồn công bố. Mã nguồn và tài liệu của dự án không chứa thông tin này.]

### 1.2. Mục tiêu

Theo đặc tả dự án (`docs/SPEC.md`, mục 1.1), hệ thống hướng tới sáu mục tiêu:

1. Mô phỏng 4–9 nút giao có đèn trên SUMO, tái lập được theo seed.
2. Xây dựng điều khiển tín hiệu thích nghi và so sánh với hai baseline là Webster fixed-time và SUMO actuated.
3. Xây dựng đường ống dữ liệu theo luồng (Kafka, bộ xử lý luồng, TimescaleDB), có đo throughput, độ trễ và consumer lag.
4. Dự báo ùn tắc với horizon 300 giây, tốt hơn baseline persistence.
5. Mô phỏng định tuyến lại qua VMS có tham số tuân thủ (compliance rate) và đánh giá tác động lên toàn mạng.
6. Cung cấp dashboard theo kiểu trung tâm điều hành giao thông.

### 1.3. Phạm vi và giới hạn

Đặc tả loại trừ khỏi phạm vi: camera và nhận dạng ảnh, học tăng cường, điều phối đa tác tử, triển khai production, điều khiển phương tiện thật, Kubernetes và việc tách từng module thành microservice riêng. Hệ thống chỉ vận hành trên dữ liệu mô phỏng; dự án không dùng dữ liệu giao thông thực đo. Vì vậy mọi kết luận của báo cáo chỉ có giá trị trong phạm vi mô hình mô phỏng đã nêu. Mã nguồn có sẵn điểm tích hợp cho dữ liệu camera và GPS (mục 6.5, ADR-014), nhưng điểm này mới được chạy thử với dữ liệu mẫu tổng hợp.

### 1.4. Phương pháp triển khai

Dự án được phát triển theo từng pha, mỗi pha có tiêu chí nghiệm thu riêng (`docs/SPEC.md`, mục 12): Phase 0 (khung dự án), Phase 1a (mô phỏng, điều khiển, bộ đánh giá), Phase 1b (mạng OSM), Phase 2 (đường ống dữ liệu theo luồng), Phase 3 (dự báo và VMS), Phase 4 (API và dashboard). Phase 5 (học tăng cường, nhận dạng ảnh, Grafana) được ghi là tùy chọn và không có mã tương ứng trong `src/`. Các quyết định thiết kế được ghi thành 13 bản ghi quyết định kiến trúc (ADR) trong `docs/adr/`.

Mã nguồn hiện có các module tương ứng Phase 1 đến Phase 4. Báo cáo này không kiểm chứng việc từng tiêu chí nghiệm thu đã đạt hay chưa. [CẦN BỔ SUNG: kết quả chạy các lệnh nghiệm thu của từng pha.]

### 1.5. Bố cục báo cáo

Mục 2 trình bày cơ sở lý thuyết và công nghệ. Mục 3 phân tích yêu cầu. Mục 4 mô tả kiến trúc tổng thể. Các mục 5 đến 8 trình bày thiết kế mô phỏng và điều khiển, xử lý luồng, dự báo và VMS, lưu trữ và giao diện. Mục 9 trình bày phương pháp và kết quả đánh giá. Mục 10 thảo luận hạn chế và hướng phát triển.

**Hình 1.1 – Sơ đồ ngữ cảnh tổng quát của SmartFlow**

![Hình 1.1 – Sơ đồ ngữ cảnh tổng quát của SmartFlow](figures/hinh_1_1_context.png)

*Mã Mermaid của các hình trong báo cáo có thể kết xuất bằng trình xem Markdown hỗ trợ Mermaid hoặc bằng `mermaid-cli`.*

---

## 2. CƠ SỞ LÝ THUYẾT VÀ CÔNG NGHỆ

### 2.1. Mô phỏng giao thông vi mô với SUMO

SUMO mô phỏng từng phương tiện riêng lẻ trên mạng đường. Dự án dùng SUMO 1.28.0 cài từ PyPI (`eclipse-sumo==1.28.0`), kèm các thư viện `traci`, `sumolib` và `libsumo` cùng phiên bản (`docs/versions.md`). Chương trình điều khiển giao tiếp với SUMO qua TraCI theo cơ chế khóa bước (lock-step): mỗi lần gọi `simulationStep` tiến mô phỏng một bước (`docs/SPEC.md`, mục 2). `libsumo` và `traci` cung cấp cùng một API, và hệ thống chọn backend theo cấu hình (`simulation/config/defaults.yaml`, `sumo.backend`).

Nhu cầu phương tiện được mô tả bằng các dòng lưu lượng (flow) có hệ số nhân `k(t)` tuyến tính từng đoạn theo thời gian, rời rạc hóa theo khoảng 300 giây. Tuyến đường của từng phương tiện được sinh bằng công cụ `duarouter` với seed cố định. Cơ cấu phương tiện mặc định gồm ô tô 45%, xe máy 40%, xe buýt 5%, xe tải 10% (ADR-003).

Hai mạng đường được dùng:

- `grid3x3`: mạng tổng hợp sinh bằng `netgenerate`, có 5 nút có đèn (`docs/versions.md` ghi nhận 4 nút góc chỉ có 2 nhánh nên không được gán đèn).
- `osm_badinh`: khu vực Ba Đình – Đống Đa, Hà Nội, bbox (nam, tây, bắc, đông) = 21.026, 105.822, 21.034, 105.836, tải từ Overpass API ngày 2026-11-26, chuyển bằng `netconvert`, giữ 6 nút giao có đèn (ADR-002). ADR-002 ghi rõ chưa thể xác minh dữ liệu OSM khớp thực địa về vị trí đèn, số làn và hướng một chiều.

### 2.2. Các chiến lược điều khiển tín hiệu

Hệ thống triển khai bốn controller (`docs/SPEC.md`, mục 6.3):

| Controller | Bản chất | Cơ chế thực thi |
|---|---|---|
| `fixed` | Chương trình pha mặc định do `netgenerate`/`netconvert` sinh | SUMO tự chạy |
| `webster` | Fixed-time, chu kỳ tính theo công thức Webster | Sinh chương trình `tlLogic` nạp vào SUMO |
| `actuated` | Điều khiển theo khoảng trống (gap-based) của SUMO | SUMO tự chạy, chương trình sinh từ `PhaseTable` |
| `maxpressure` | Thích nghi, chọn pha có áp lực lớn nhất | Qua `PhaseManager` |

**Webster.** Chu kỳ tính theo công thức trong mã nguồn:

```text
C0 = (1.5 × L + 5) / (1 − Y)
```

Trong đó `L = n × lost_time_per_phase` (n là số pha xanh, thời gian mất mát mặc định 5 giây mỗi pha) và `Y` là tổng tỷ số lưu lượng tới hạn. Tỷ số lưu lượng tới hạn của pha `p` là giá trị lớn nhất theo các hướng tiếp cận của (lưu lượng các movement mà pha phục vụ) chia cho (lưu lượng bão hòa × số làn). Lưu lượng bão hòa mặc định 1800 PCU/làn/giờ; hệ số quy đổi PCU: ô tô 1,0, xe máy 0,3, xe buýt 2,0, xe tải 2,0. `Y` bị chặn ở 0,9; chu kỳ bị chặn trong [40, 150] giây; thời gian xanh mỗi pha chia theo `y_i / Y`, bị chặn trong [min_green, max_green] rồi làm tròn. Lưu lượng đầu vào lấy từ nhu cầu đỉnh của kịch bản.

**Max-Pressure.** Tại mỗi thời điểm quyết định, với mỗi pha, hệ thống tính:

```text
pressure(phase) = Σ_{(l,m) ∈ phase} ( q_l − q_m )
```

`q_l` là hàng đợi của làn vào (số xe theo `jam length` của detector E2) và `q_m` là số xe dừng trên làn ra. Controller chọn pha có áp lực lớn nhất; khi hòa thì giữ pha hiện tại; và chỉ ra quyết định khi pha xanh hiện tại đã đủ `min_green`. Lựa chọn Max-Pressure làm controller thích nghi chính được ghi tại ADR-004 với lý do thuật toán có cơ sở lý thuyết, đơn giản và dễ giải thích.

[CẦN BỔ SUNG: trích dẫn tài liệu gốc về công thức Webster và về Max-Pressure.]

### 2.3. Xử lý dữ liệu theo luồng

Đường ống dùng Apache Kafka 3.9.2 (chế độ KRaft, một broker) làm bus sự kiện và Apache Flink 1.19.3 với Flink SQL làm bộ xử lý luồng (ADR-001). Các khái niệm được dùng:

- **Thời gian sự kiện (event time).** Mỗi sự kiện mang `event_time = start_clock + sim_time`, với `start_clock` cố định theo kịch bản (mặc định 2026-01-05T06:30:00+07:00), để cửa sổ và giờ trong ngày bám theo thời gian mô phỏng thay vì đồng hồ thật.
- **Watermark.** Watermark của job được đặt trễ 30 giây so với `event_time`.
- **Cửa sổ.** Cửa sổ tumbling 10 giây, hopping 60 giây với bước 10 giây, và tumbling 300 giây.
- **Sink idempotent.** Đầu ra ghi vào TimescaleDB bằng JDBC upsert với khóa chính, nên việc phát lại không tạo dòng trùng.

### 2.4. Dự báo chuỗi thời gian bằng XGBoost

Bài toán dự báo là hồi quy `queue_total(t + H)` cho từng nút giao với `H = 300` giây (cấu hình thêm 600 và 900 giây). Mô hình là XGBoost (gradient boosting trên cây quyết định), phiên bản 3.2.0 trong báo cáo huấn luyện. Chỉ số đánh giá: MAE, RMSE, và F1 của lớp `HIGH` dẫn xuất từ giá trị dự báo. [CẦN BỔ SUNG: trích dẫn tài liệu về XGBoost.]

### 2.5. Phương pháp thống kê để so sánh controller

Báo cáo đánh giá dùng khoảng tin cậy 95% theo phương pháp bootstrap percentile (10.000 lần lấy mẫu lại), và kiểm định Wilcoxon signed-rank exact hai phía trên các cặp cùng seed. Cài đặt thuần Python, vì `scipy` không nằm trong danh mục phụ thuộc cho phép (ADR-005).

### 2.6. Bảng công nghệ

**[BẢNG 2.1 – Công nghệ và phiên bản]**

| Lớp | Công nghệ (phiên bản theo file cấu hình) |
|---|---|
| Ngôn ngữ | Python ≥ 3.11 (môi trường 3.11.8), TypeScript 5.6.3 |
| Mô phỏng | SUMO, libsumo, sumolib, traci: 1.28.0 |
| Dữ liệu | polars ≥ 2.2.0, pydantic ≥ 2.14.4, pyyaml, structlog |
| Học máy | xgboost ≥ 3.0 (3.2.0), scikit-learn ≥ 1.5 (1.9.1) |
| Bus sự kiện | Apache Kafka 3.9.2 (`confluent-kafka` ≥ 2.16.2) |
| Xử lý luồng | Flink 1.19.3; connector Kafka 3.3.0-1.19, JDBC 3.2.0-1.19; PostgreSQL driver 42.7.4 |
| Cơ sở dữ liệu | TimescaleDB 2.31.2 trên PostgreSQL 16 (`psycopg` ≥ 3.3.9) |
| API | FastAPI (0.165.0 theo `docs/versions.md`), uvicorn, WebSocket |
| Giao diện | React 18.3.1, Vite 5.4.11, deck.gl 9.0.38, maplibre-gl 4.7.1, ECharts 5.5.1 |
| Công cụ | uv, ruff, mypy, pytest, hypothesis, GitHub Actions |

---

## 3. PHÂN TÍCH YÊU CẦU

### 3.1. Yêu cầu chức năng

| Mã | Yêu cầu | Khối chức năng |
|---|---|---|
| FR1 | Chạy mô phỏng theo kịch bản (nhu cầu, sự cố), controller và seed | Mô phỏng |
| FR2 | Điều khiển đèn bằng bốn chiến lược; chuyển controller khi đang chạy | Điều khiển |
| FR3 | Quan trắc cấp nút giao (hàng đợi, tốc độ, thông lượng, thời gian chờ) | Quan sát |
| FR4 | Tổng hợp theo cửa sổ thời gian và lưu trữ | Xử lý luồng |
| FR5 | Dự báo hàng đợi 300 giây | Dự báo |
| FR6 | Kích hoạt VMS và định tuyến lại theo mức tuân thủ `p` | VMS |
| FR7 | Chạy hàng loạt, sinh báo cáo thống kê so sánh controller | Đánh giá |
| FR8 | Khởi chạy, giám sát và điều khiển run từ giao diện web | API/Dashboard |

### 3.2. Yêu cầu phi chức năng

Đặc tả (`docs/SPEC.md`, mục 14) nêu các yêu cầu kiểm chứng được:

| Yêu cầu | Nội dung | Cách kiểm chứng đã nêu |
|---|---|---|
| Tính xác định | Cùng kịch bản, controller, seed cho cùng SHA-256 của `tripinfo.xml` | Tiêu chí nghiệm thu 1a.2 |
| An toàn | Không có pha xung đột cùng xanh; chuyển pha qua vàng và đỏ toàn phần | Property test (hypothesis) cho `PhaseManager` |
| Idempotency | Phát lại cùng run không tạo dòng trùng | Tiêu chí nghiệm thu 2.2 |
| Quan sát được | Log JSON có `run_id`; có điểm cuối `/health` | Đọc log, gọi API |
| Tái lập | `run.json` lưu cấu hình đầy đủ, git commit, phiên bản SUMO | Đọc `run.json` |
| Cấu hình | Mọi ngưỡng nằm trong YAML, không hard-code | `defaults.yaml` |

**Lưu ý về tính xác định.** `docs/versions.md` ghi nhận hai lần chạy cùng seed cho `tripinfo.xml` khác byte ở phần chú thích đầu file (dấu thời gian và đường dẫn), còn phần dữ liệu trùng nhau. Vì vậy hệ thống tính SHA-256 từ thẻ gốc `<tripinfos` trở đi (ADR-005).

---

## 4. KIẾN TRÚC HỆ THỐNG

### 4.1. Nguyên tắc kiến trúc

Kiến trúc tách hai đường dữ liệu (`docs/SPEC.md`, mục 3.1):

- **Đường điều khiển (control path):** SUMO ↔ `sim-runner` (Observer → SignalController → PhaseManager). Đồng bộ, xác định, không có I/O mạng chặn vòng lặp. `PhaseManager` là thành phần duy nhất ghi trạng thái đèn vào SUMO.
- **Đường phân tích (analytics path):** `sim-runner` → Kafka → job Flink → TimescaleDB và Kafka → dịch vụ dự báo / API / dashboard. Bất đồng bộ, ngữ nghĩa at-least-once, sink idempotent.

Lựa chọn này thay thế thiết kế ban đầu đưa lệnh điều khiển đi qua Kafka. Đặc tả nêu lý do: TraCI chạy khóa bước, nên đưa Kafka vào đường tới hạn làm mất tính xác định, và seed không còn đủ để tái lập kết quả. Do đó Kafka chỉ mang telemetry, nhật ký kiểm toán và lệnh của người vận hành.

**Hình 4.1 – Kiến trúc triển khai (tiến trình, container, kho dữ liệu)**

![Hình 4.1a – Kiến trúc triển khai: tiến trình và container](figures/hinh_4_1a_deployment.png)

*Hình 4.1a – Tiến trình và container: trình duyệt, tiến trình trên host, các container Docker và kênh giao tiếp giữa chúng.*

![Hình 4.1b – Kiến trúc triển khai: kho dữ liệu trên filesystem](figures/hinh_4_1b_filesystem.png)

*Hình 4.1b – Kho dữ liệu trên filesystem: các tiến trình đọc và ghi run, dataset, model và report.*

### 4.2. Các thành phần và tiến trình

| Tiến trình / thành phần | Vai trò |
|---|---|
| `smartflow run` | Giữ kết nối SUMO, chạy vòng lặp điều khiển, publish telemetry, quản lý vòng đời job Flink của run |
| `smartflow api` | Máy chủ FastAPI/uvicorn; phục vụ REST, WebSocket và giao diện đã build |
| `smartflow predict serve` | Dịch vụ dự báo: đọc `analytics.traffic.agg`, ghi `analytics.traffic.prediction` và bảng `predictions` |
| Job Flink SQL (mỗi run một job) | Tổng hợp cửa sổ, ghi TimescaleDB và Kafka |
| Kafka, TimescaleDB, Flink | Chạy trong Docker Compose; cổng host 19092, 15432, 18081 |
| `smartflow eval`, `dataset`, `train`, `replay`, `bench` | Lệnh ngoại tuyến phục vụ thực nghiệm |

API khởi chạy `smartflow run` và `smartflow predict serve` bằng tiến trình con. Tối đa một run live tại một thời điểm (ADR-008, ADR-010). Run ở chế độ `eval` chạy qua dòng lệnh hoặc bộ chạy hàng loạt, không đi qua API.

### 4.3. Chế độ chạy

| | `eval` | `live` |
|---|---|---|
| Mục đích | Thực nghiệm, sinh dữ liệu huấn luyện | Trình diễn, dashboard |
| Backend SUMO | Theo cấu hình (mặc định `libsumo`) | `traci` qua binary `sumo` |
| Kafka | Tắt (bật bằng `--publish`) | Luôn bật |
| Nguồn dự báo cho VMS | `InProcessProvider` (nạp mô hình tại chỗ) | `KafkaProvider` (đọc topic dự báo) |
| Lệnh người vận hành | Không | Poll `ops.sim.control` mỗi bước |
| Tốc độ | Nhanh nhất có thể | Theo hệ số thời gian thực `rtf` (1–20) |
| Tính xác định | Bắt buộc | Không yêu cầu |

### 4.4. Mô hình thời gian

| Tham số | Giá trị mặc định | Nguồn |
|---|---|---|
| Độ dài bước mô phỏng | 1,0 giây | `defaults.yaml` |
| Chu kỳ ra quyết định của controller | 5 giây mô phỏng | `control.decision_interval_s` |
| Chu kỳ quan sát cấp nút giao | 1 giây | `observation.obs_interval_s` |
| Chu kỳ quan sát cấp cạnh | 5 giây (chỉ khi publish) | `observation.edge_obs_interval_s` |
| Giai đoạn khởi động (warm-up) | 900 giây | `warmup_s` |
| Thời lượng | 7200 giây | `duration_s` |

### 4.5. Các kênh Kafka

| Topic | Số partition | Khóa | Nội dung |
|---|---|---|---|
| `sim.traffic.raw` | 6 | `intersection_id` | Quan trắc từng approach; heartbeat |
| `sim.edge.raw` | 6 | `edge_id` | Tốc độ, mật độ cấp cạnh |
| `sim.signal.events` | 3 | `tls_id` | Sự kiện đèn; snapshot trạng thái (`tls_state`) |
| `sim.vms.advisories` | 1 | `vms_id` | Sự kiện VMS |
| `analytics.traffic.agg` | 6 | `intersection_id` | Kết quả tổng hợp từ Flink |
| `analytics.traffic.prediction` | 6 | `intersection_id` | Dự báo |
| `ops.sim.control` | 1 | `run_id` | Lệnh người vận hành |
| `sim.vehicle.raw` | 1 | `run_id` | Mẫu phương tiện (≤ 500) cho hiển thị 3D; ngoài danh mục ban đầu (ADR-012) |

Mọi thông điệp dùng một phong bì JSON thống nhất (`EventEnvelope`) gồm `event_id`, `event_type`, `run_id`, `scenario_id`, `controller`, `seed`, `sim_time`, `event_time`, `produced_at` và `payload`, được kiểm tra bằng Pydantic ở cả producer và consumer. Thời gian được tuần tự hóa dạng UTC có mili giây để Flink đọc thẳng thành `TIMESTAMP_LTZ(3)` (ADR-007).

**Hình 4.2 – Quan hệ phụ thuộc giữa các package và module** (mũi tên đứt nét: import lazy bên trong hàm)

![Hình 4.2a – Phụ thuộc giữa các package (tổng quan)](figures/hinh_4_2_overview.png)

*Hình 4.2a – Phụ thuộc giữa các package (tổng quan). Nét đứt: import lazy trong hàm; nét đứt màu cam: vòng sim ↔ eval; "N in" là số package import package đó. Các import từ điểm vào và các import tới storage được ghi bằng chữ trên node.*

![Hình 4.2b – Các import của sim/runner](figures/hinh_4_2_runner.png)

*Hình 4.2b – Các import của `sim/runner` (21 cạnh; nét đứt: import lazy tới prediction và vms).*

![Hình 4.2c – Phụ thuộc trong sim và control](figures/hinh_4_2_sim_control.png)

*Hình 4.2c – Phụ thuộc trong `sim` (trừ runner) và `control` (15 cạnh).*

![Hình 4.2d – Phụ thuộc của stream, messaging và schemas](figures/hinh_4_2_stream_messaging.png)

*Hình 4.2d – Phụ thuộc của `stream`, `messaging` và `schemas` (16 cạnh).*

![Hình 4.2e – Phụ thuộc của prediction và vms](figures/hinh_4_2_prediction_vms.png)

*Hình 4.2e – Phụ thuộc của `prediction` và `vms` (18 cạnh).*

![Hình 4.2f – Các import của cli.py](figures/hinh_4_2_cli.png)

*Hình 4.2f – Điểm vào: các import của `cli.py` (16 cạnh).*

![Hình 4.2g – Phụ thuộc của eval và api](figures/hinh_4_2_eval_api.png)

*Hình 4.2g – Phụ thuộc của `eval` và `api` (14 cạnh). Trong các hình 4.2b–g, hộp xám viền nhạt là package ngoài nhóm; tên module đích ghi tại cổng.*

**[BẢNG 4.1 – Đề xuất chèn: danh mục topic Kafka (bảng ở mục 4.5) hoặc dùng trực tiếp bảng trên.]**

---

## 5. THIẾT KẾ MÔ PHỎNG VÀ ĐIỀU KHIỂN TÍN HIỆU

### 5.1. Chuẩn bị mạng, nhu cầu và detector

Mạng được dựng từ mô tả `network.yaml`, có cơ chế idempotent: bỏ qua việc dựng lại nếu băm của đầu vào (cấu hình, tệp OSM, phiên bản SUMO) không đổi. Với mạng tổng hợp, hệ thống thay phần `<location>` bằng một phép chiếu `tmerc` quanh một điểm neo để có thể hiển thị lên bản đồ; giao diện nhận biết mạng tổng hợp để tắt bản đồ nền (ADR-005).

Mỗi nút giao có đèn được gắn detector: E1 tại vạch dừng để đếm thông lượng và E2 trên các làn vào. E2 dài tối đa 100 m. Hệ thống dùng *subscription* của TraCI để đọc dữ liệu thay vì gọi từng getter mỗi bước.

### 5.2. Quan sát và mức độ ùn tắc

Mỗi giây mô phỏng, `Observer` sinh một bản quan sát cho từng cặp (nút giao, approach) gồm: số xe, độ dài hàng đợi (jam length của E2, tính theo số xe), số xe dừng, tốc độ trung bình, mức chiếm dụng, thời gian chờ và thông lượng (đếm xe mới qua E1 trong khoảng). Ngoài ra còn có hàng đợi theo từng movement, dạng cặp (hàng đợi làn vào, số xe dừng làn ra), phục vụ Max-Pressure.

**Mức độ ùn tắc** tính từ tỷ số `queue / storage_capacity_veh`: LOW nếu nhỏ hơn 0,3; MEDIUM nếu nhỏ hơn 0,7; HIGH nếu từ 0,7 trở lên. Ngưỡng nằm trong cấu hình.

**Quyết định thiết kế về sức chứa (ADR-009).** Đặc tả ban đầu tính `storage_capacity_veh` theo toàn bộ chiều dài làn. Nhưng E2 chỉ dài tối đa 100 m trong khi làn vào của lưới tổng hợp dài 179–190 m, nên tỷ số `queue / capacity` quan sát tối đa chỉ khoảng 0,60 trên `rush_hour` và mức HIGH không thể xảy ra. Dự án chuyển sang `storage_capacity_veh = Σ chiều dài E2 / 7,5 m`, giữ nguyên ngưỡng 0,3 và 0,7. Quyết định này không đổi detector, nên kết quả của controller không đổi; chỉ nhãn mức ùn tắc thay đổi.

### 5.3. Lớp an toàn `PhaseManager`

`PhaseManager` là máy trạng thái hữu hạn cho từng nút giao, độc lập với TraCI. Nó nhận yêu cầu pha (có thể rỗng) và vector nhu cầu từng pha, rồi trả về trạng thái đèn và danh sách sự kiện. Trạng thái gồm GREEN, YELLOW và ALL_RED.

Quy tắc ra quyết định tại GREEN, theo thứ tự ưu tiên:

1. Nếu thời gian xanh chưa đạt `min_green` (10 giây), yêu cầu đổi pha bị từ chối và ghi sự kiện `rejected`.
2. Nếu có pha khác có nhu cầu và đã chờ đỏ quá `max_red` (120 giây), ép chuyển sang pha chờ lâu nhất (chống đói pha). Nếu controller yêu cầu pha khác, ghi sự kiện `override`.
3. Nếu thời gian xanh đạt `max_green` (60 giây), ép chuyển sang pha kế tiếp có nhu cầu.
4. Còn lại, thực hiện yêu cầu của controller.

Khi chuyển pha, hệ thống sinh trạng thái vàng cho các link mất quyền đi trong 3 giây, sau đó đỏ toàn phần 2 giây, rồi mới vào pha xanh đích. Nếu không có link nào cần vàng thì vào pha mới ngay. Mọi chuyển pha được ghi vào đèn bằng `setRedYellowGreenState`.

Đặc tả nêu ba bất biến, được kiểm chứng bằng property test với hypothesis: (i) không link nào chuyển trực tiếp từ xanh sang đỏ mà không qua vàng đủ thời lượng; (ii) mọi pha xanh kéo dài trong [min_green, max_green], trừ khi bị ép bởi `max_red`; (iii) không có hai link xung đột cùng xanh tại một bước. [CẦN BỔ SUNG: kết quả chạy property test và số ví dụ hypothesis đã sinh.]

**Hình 5.1 – Sơ đồ trạng thái của `PhaseManager`**

![Hình 5.1 – Sơ đồ trạng thái của PhaseManager](figures/hinh_5_1_phase_manager_state.png)

### 5.4. Vòng lặp điều khiển

Mỗi bước mô phỏng, tiến trình chạy tuần tự: nhận và áp lệnh người vận hành (chế độ live); áp sự cố đến hạn; cập nhật quan sát; gọi `SignalSwitcher`; xuất telemetry (nếu publish); xử lý VMS; gọi `simulationStep`; và trong chế độ live thì ngủ để giữ nhịp theo `rtf`. Với `fixed`, `webster` và `actuated`, SUMO tự chạy chương trình pha nên `SignalSwitcher` không ghi đèn. Với `maxpressure`, `PhaseManager` là bên duy nhất ghi đèn.

**Hình 5.2 – Sơ đồ tuần tự của một run ở chế độ `eval`**

![Hình 5.2 – Sơ đồ tuần tự của một run ở chế độ eval](figures/hinh_5_2_eval_run_sequence.png)

### 5.5. Đổi controller khi đang chạy

Ở chế độ live, mọi chương trình pha (`fixed` = chương trình "0", `webster`, `actuated`) được nạp sẵn. Lệnh đổi controller được xử lý riêng cho từng nút giao và chỉ thực hiện khi nút đó đang ở một pha xanh của `PhaseTable`, tức không thực hiện giữa vàng hoặc đỏ toàn phần:

- Chuyển sang một chương trình SUMO: gọi `setProgram` và `setPhase` tới pha của chương trình đích có trạng thái trùng trạng thái hiện tại.
- Chuyển sang `maxpressure`: tạo `PhaseManager` mới bắt đầu từ pha xanh hiện tại với thời gian xanh đã trôi bằng 0.
- Chuyển từ `maxpressure` sang chương trình: chỉ khi `PhaseManager` đang ở GREEN và không có pha đích chờ.

Thời gian xanh đã trôi trước khi chuyển không tính vào `min_green` và `max_green` của controller mới (ADR-010). ADR-010 cũng ghi nhận kết quả kiểm tra hồi quy: với `rush_hour`, seed 1, 7200 giây, cả bốn controller cho SHA-256 `tripinfo` trùng với run của Phase 3. [CẦN BỔ SUNG: chạy lại để xác nhận ở thời điểm hiện tại.]

**Hình 5.3 – Lưu đồ chuyển controller cho từng nút giao**

![Hình 5.3 – Lưu đồ chuyển controller cho từng nút giao](figures/hinh_5_3_controller_switch.png)

### 5.6. Lệnh của người vận hành và sự cố

Năm lệnh được hỗ trợ trên `ops.sim.control`: `pause`, `resume`, `set_controller`, `trigger_incident`, `set_vms_p`. Lệnh sai (làn không tồn tại, kịch bản không có VMS, đóng chồng thời gian trên cùng làn) bị từ chối và ghi nhật ký, không làm dừng mô phỏng. Sự cố được mô phỏng bằng cách cấm mọi loại xe trên một làn trong khoảng thời gian định trước, rồi khôi phục danh sách loại xe được phép khi hết hạn.

---

## 6. LUỒNG DỮ LIỆU VÀ XỬ LÝ THEO LUỒNG

### 6.1. Vòng đời một phiên publish

Mỗi lần publish (run live, `run --publish`, `replay`, `bench`) tạo **một job Flink SQL riêng**, lọc theo `run_id` và dùng consumer group riêng (ADR-008). Lý do:

1. Mọi run của cùng kịch bản có cùng dải `event_time`. Watermark của một job chỉ tăng, nên một job dùng chung đã thấy run A sẽ bỏ sự kiện của run B như dữ liệu đến muộn. ADR-008 ghi nhận một quan sát thực tế: run live 1800 giây mất khoảng 270 giây đầu (độ phủ 85%) vì một run ngắn chạy trước.
2. Partition rỗng (9 nút giao băm vào 6 partition, hai partition không có khóa nào) giữ watermark ở mức thấp; còn `idle-timeout` gây mất cửa sổ khi partition chuyển trạng thái idle/active.

Giải pháp là **heartbeat watermark**: sau các sự kiện của mỗi giây mô phỏng, bộ publish gửi một sự kiện `heartbeat` tới mọi partition của `sim.traffic.raw`. Mọi partition luôn tiến watermark, và job lọc `event_type = 'traffic_obs'` trước khi tổng hợp.

Phiên kết thúc bằng cách chờ bảng `traffic_obs` ghi đủ số dòng đã gửi, rồi thực hiện stop-with-savepoint với `drain = true`. Flink phát MAX_WATERMARK để đóng mọi cửa sổ còn mở và sink xả hết dữ liệu. Khi có lỗi giữa chừng, job bị hủy. Job bắt đầu đọc Kafka từ dấu thời gian lúc phiên bắt đầu (`scan.startup.mode = timestamp`).

Hệ quả đã ghi nhận: thêm 6 thông điệp heartbeat cho mỗi giây mô phỏng; submit job mất khoảng 10–25 giây; số phiên đồng thời bị giới hạn bởi task slot (4 slot, parallelism mặc định 2); và hai phiên đồng thời có dải `event_time` chồng nhau vẫn có thể làm job bỏ dữ liệu của nhau, nên các phiên phải chạy tuần tự (ADR-008).

### 6.2. Biến đổi trong Flink SQL

Chuỗi biến đổi của một job (`src/smartflow/stream/job.sql.tmpl`):

1. `traffic_flat`: đọc `sim.traffic.raw`, lọc theo `run_id` và `event_type`.
2. `inter_1s`: gộp các approach thành nút giao theo cửa sổ TUMBLE 1 giây (tổng số xe, tổng hàng đợi, trung bình tốc độ, tổng thông lượng và thời gian chờ, sức chứa).
3. `agg_all`: hợp (UNION ALL) của ba loại cửa sổ trên `inter_1s`: TUMBLE 10 giây, HOP 60 giây với bước 10 giây, TUMBLE 5 phút. Mỗi cửa sổ tính trung bình số xe, trung bình và lớn nhất hàng đợi, trung bình tốc độ, tổng thông lượng, trung bình thời gian chờ.
4. `agg_levels`: gán mức LOW/MEDIUM/HIGH theo `queue_avg / cap` với ngưỡng đọc từ `defaults.yaml`.
5. Các đích ghi: `traffic_obs`, `traffic_agg`, `signal_events` (JDBC upsert, `ON CONFLICT DO UPDATE`) và Kafka `analytics.traffic.agg`. Sự kiện `tls_state` bị lọc, không vào bảng `signal_events`.

Việc dùng cùng định nghĩa cửa sổ ở Flink, ở bộ tổng hợp trong `sim-runner` và ở bộ tổng hợp ngoại tuyến (`stream.offline`) cho phép kiểm chứng chéo: lệnh `smartflow stream verify` so sánh bảng `traffic_agg` với kết quả tổng hợp ngoại tuyến từ `obs.parquet`. [CẦN BỔ SUNG: kết quả `stream verify` của một run cụ thể (tiêu chí nghiệm thu 2.1, sai lệch tương đối cho phép 1%).]

**Hình 6.1 – Lưu đồ job Flink SQL của một run**

![Hình 6.1 – Lưu đồ job Flink SQL của một run](figures/hinh_6_1_flink_job.png)

### 6.3. Luồng live từ giao diện

Khi người dùng chọn kịch bản, controller và `rtf` trên giao diện, API xác thực cấu hình (trả 422 nếu không hợp lệ, 409 nếu đang có run), khởi chạy tiến trình `smartflow run --mode live`, tiến trình này submit job Flink rồi chạy `sim-runner`. Dịch vụ dự báo được khởi động một lần nếu đã có mô hình. API tiêu thụ trực tiếp sáu topic từ Kafka bằng một luồng nền (`LiveHub`), không qua Flink, vì độ trễ watermark 30 giây tương đương khoảng 3 giây thực ở `rtf = 10` (ADR-010). Snapshot mới nhất theo `run_id` được gửi qua WebSocket với tần số 1 Hz.

**Hình 6.2 – Sơ đồ tuần tự của một run live khởi chạy từ giao diện**

![Hình 6.2 – Sơ đồ tuần tự của một run live khởi chạy từ giao diện](figures/hinh_6_2_live_run_sequence.png)

**Hình 6.3 – Sơ đồ tuần tự lệnh của người vận hành**

![Hình 6.3 – Sơ đồ tuần tự lệnh của người vận hành](figures/hinh_6_3_operator_command_sequence.png)

### 6.4. Đo hiệu năng đường ống

Hệ thống có lệnh `smartflow bench` phát lại `obs.parquet` lên `sim.traffic.raw` (có thể nhân bản nút giao ảo), rồi đo throughput, độ trễ p50/p95 (`ingested_at − produced_at`, đã trừ độ lệch đồng hồ giữa DB và host) và consumer lag. Hai lần đo đã được ghi (`docs/benchmarks.md`, cùng `run_id = rush_hour__maxpressure__s1__20261126160035`, `speedup = 50`):

**[BẢNG 6.1 – Kết quả benchmark đường ống]**

| Chỉ số | `clone_intersections = 100`, 300 giây mô phỏng đầu | `clone_intersections = 1`, toàn bộ run |
|---|---|---|
| Số sự kiện phát | 1.080.000 trong 68,9 giây | 64.800 trong 36,0 giây |
| Throughput producer: mục tiêu / thực đạt (sự kiện/giây) | 180.000 / 15.670 | 1.800 / 1.800 |
| Throughput sink (dòng/giây) | 7.107 | 1.801 |
| Độ trễ p50 / p95 / max (ms) | 50.831 / 80.071 / 85.469 | 728 / 1.450 / 2.144 |
| Consumer lag lớn nhất (thông điệp) | 703.988 | 21.190 |
| Thời gian xả lag về 0 sau replay (giây) | 92,3 | 10,4 |
| Lỗi gửi | 0 | 0 |

Điều kiện đo (theo `docs/benchmarks.md`): Producer, Kafka, Flink và TimescaleDB chạy chung một máy, Docker VM 8 CPU và khoảng 15,5 GB RAM; số đo không tách được ảnh hưởng tranh chấp CPU. Ở cấu hình nhân bản 100 lần, sink chậm hơn producer nên lag tăng và độ trễ chủ yếu là thời gian xếp hàng; tài liệu ghi chưa đo các cấu hình trung gian nên chưa xác định điểm bão hòa của sink. Lag dựa trên offset Flink commit mỗi lần checkpoint (10 giây) nên là cận trên. Báo cáo này không suy rộng các số đo ra ngoài cấu hình đã đo.

### 6.5. Điểm tích hợp dữ liệu thực (adapter camera và GPS)

Dự án chưa có dữ liệu giao thông thực. Để hệ thống dùng được khi có nguồn thực, mã nguồn có sẵn một điểm tích hợp (ADR-014, module `src/smartflow/ingest/`). Điểm tích hợp này chỉ nối vào đường phân tích. Nó không thay đổi vòng điều khiển, SUMO hay đèn tín hiệu.

Nguyên tắc: phía sau Kafka (Flink, TimescaleDB, dịch vụ dự báo, API, giao diện) chỉ đọc `EventEnvelope`. Vì vậy adapter chỉ cần đổi dữ liệu thực sang hai payload đã có là `traffic_obs` và `edge_obs`. Hình 6.4 minh họa điểm tích hợp này.

**Hình 6.4 – Điểm tích hợp dữ liệu thực (adapter camera và GPS)**

![Hình 6.4 – Điểm tích hợp dữ liệu thực (adapter camera và GPS)](figures/hinh_6_4_real_data_adapter.png)

**[BẢNG 6.2 – Ánh xạ nguồn thực sang hợp đồng dữ liệu]**

| Nguồn | Đầu vào | Payload | Cách chuẩn hóa |
|---|---|---|---|
| Camera đếm xe | `timestamp`, `camera_id`, `vehicle_count`, `queue_veh`, `mean_speed_mps` (bắt buộc) | `traffic_obs` | `camera_id` → (nút giao, hướng vào) theo `site.yaml`. Cột tùy chọn bị thiếu được thay bằng giá trị mặc định và có đếm số dòng bị thay. |
| GPS probe | `timestamp`, `vehicle_id`, `lat`, `lon`, `speed_mps`, `heading_deg` (tùy chọn) | `edge_obs` | Đổi lon/lat sang tọa độ của mạng SUMO, tìm edge gần nhất trong bán kính `max_match_m`, lọc theo hướng. Gộp theo cửa sổ `window_s`. |

Mỗi lần nạp tạo một run có `mode = real` và `controller = external`. Mỗi lần nạp chạy một job Flink riêng (ADR-008). Run này hiện trên giao diện cùng các run live. Để thêm một nguồn mới (API, MQTT…), chỉ cần sinh các batch có thời gian không giảm (giao diện `RealDataSource`).

Kiểm chứng: lệnh `smartflow ingest` đã chạy với dữ liệu mẫu **tổng hợp** (`simulation/ingest/osm_badinh/sample/synthetic_*.csv`, do script sinh ngẫu nhiên, không phải dữ liệu thực) và đi qua toàn bộ đường ống. Kết quả là job Flink kết thúc ở trạng thái `FINISHED` và số dòng `traffic_obs` ghi vào DB bằng số sự kiện đã gửi. Lần chạy này chỉ chứng minh đường dữ liệu thông suốt. Nó không phải kết quả đánh giá giao thông.

Giới hạn (ADR-014):
- Định dạng CSV là giả định.
- Camera chỉ phủ một phần các hướng vào.
- Mật độ tính từ GPS chỉ là mật độ của xe probe.
- Mô hình dự báo hiện tại học trên dữ liệu mô phỏng, nên cần huấn luyện lại khi có dữ liệu thực.

---

## 7. DỰ BÁO ÙN TẮC VÀ ĐỊNH TUYẾN LẠI QUA VMS

### 7.1. Bài toán dự báo

Mục tiêu là `y_H` = `queue_avg` của cửa sổ 10 giây kết thúc tại `t + H`, cho từng nút giao, với `H = 300` giây (ADR-009). `queue_total` trong đặc tả được hiểu là tổng hàng đợi các approach của nút giao. Mức ùn tắc dự báo dẫn xuất bằng cách chia giá trị dự báo cho sức chứa rồi áp ngưỡng như mục 5.2.

### 7.2. Đặc trưng

Đặc trưng tính tại cuối mỗi cửa sổ 10 giây đã đóng của nút giao (`prediction/features.py`):

- Giá trị trễ (lag) tại 0, 60, 120, 300 giây của hàng đợi, số xe, tốc độ và thời gian chờ.
- Tỷ số `queue / capacity` tại thời điểm hiện tại (để dùng chung một mô hình cho hai mạng có sức chứa khác nhau, ADR-011).
- Trung bình và độ lệch chuẩn của hàng đợi trên 60 và 300 giây; tổng thông lượng 60 và 300 giây.
- Sin và cos của giờ địa phương.
- Tổng và lớn nhất của hàng đợi các nút giao thượng nguồn; thiếu dữ liệu thì để NaN (XGBoost xử lý giá trị thiếu).
- One-hot của controller.

Một cài đặt `FeatureBuilder` duy nhất được dùng cho cả xây dựng tập dữ liệu, `InProcessProvider` và dịch vụ dự báo, nhằm tránh lệch giữa huấn luyện và phục vụ (ADR-009).

### 7.3. Dữ liệu, huấn luyện và đánh giá

Tập dữ liệu sinh từ các run `eval` (không có VMS) theo tổ hợp kịch bản × controller × seed. Phân chia (ADR-009, ADR-011): huấn luyện trên `normal`, `rush_hour`, `normal_osm`, `rush_hour_osm`; hold-out là `incident` và `incident_osm` (mỗi mạng một kịch bản). Kiểm định chéo GroupKFold theo seed trên tập huấn luyện chỉ để báo cáo; siêu tham số XGBoost cố định trong YAML và không chọn theo hold-out. Cấu hình: 400 cây, độ sâu 6, tốc độ học 0,05, subsample 0,8, colsample_bytree 0,8, seed 0. Giá trị này được ghi chú trong cấu hình là giá trị phổ biến, không tinh chỉnh.

Hai baseline: persistence `ŷ(t+H) = y(t)` và trung bình tập huấn luyện theo (nút giao, thời điểm đích). Tiêu chí nghiệm thu 3.1: MAE của mô hình nhỏ hơn MAE của persistence trên từng hold-out.

### 7.4. Kết quả dự báo

Theo báo cáo `reports/prediction/h300-20261126234258/report.md` (mô hình chung, XGBoost 3.2.0; huấn luyện 352.800 mẫu từ 80 run; hold-out 198.000 mẫu từ 40 run):

**[BẢNG 7.1 – Kết quả hold-out (gộp mọi controller)]**

| Hold-out | Mô hình | n | MAE | RMSE | HIGH precision | HIGH recall | HIGH F1 |
|---|---|---|---|---|---|---|---|
| `incident` | XGBoost | 118.800 | 4,966 | 7,896 | 0,614 | 0,557 | 0,584 |
| `incident` | persistence | 118.800 | 6,249 | 9,612 | 0,504 | 0,492 | 0,498 |
| `incident` | trung bình theo thời điểm | 118.800 | 11,167 | 17,778 | không xác định | 0,000 | 0,000 |
| `incident_osm` | XGBoost | 79.200 | 3,573 | 6,797 | 0,320 | 0,052 | 0,089 |
| `incident_osm` | persistence | 79.200 | 3,994 | 7,220 | 0,351 | 0,323 | 0,337 |
| `incident_osm` | trung bình theo thời điểm | 79.200 | 6,136 | 11,238 | không xác định | 0,000 | 0,000 |

Báo cáo ghi kết luận tiêu chí 3.1 là PASS. MAE của XGBoost thấp hơn persistence trong cả năm fold kiểm định chéo (2,712–2,939 so với 3,630–3,894). Các đặc trưng có gain lớn nhất là `queue_mean60`, `vc_lag0` (số xe tại thời điểm hiện tại), `vc_lag60`, `queue_mean300` và `queue_lag60`.

**Hạn chế đã được ghi nhận (ADR-013).** Trên `incident_osm`, recall lớp HIGH của mô hình chỉ 0,052 (F1 0,089, thấp hơn persistence 0,337). Nghĩa là mô hình ít khi dự báo HIGH dù MAE tốt hơn. Với các controller `actuated`, `fixed` và `webster` trên `incident_osm`, báo cáo ghi HIGH recall bằng 0,000. Báo cáo cũng ghi nhận tồn tại dịch chuyển phân phối giữa các controller, nên kết quả được trình bày theo từng controller trong tệp báo cáo gốc. Hình 7.4 trình bày MAE theo từng controller trên hai hold-out, đọc trực tiếp từ `holdout_metrics.csv` của báo cáo huấn luyện.

![Hình 7.4 – MAE dự báo theo controller trên hai hold-out](figures/hinh_7_4_mae_holdout.png)

*Hình 7.4 – MAE của XGBoost, persistence và trung bình theo thời điểm theo từng controller (cột ALL: gộp mọi controller). Nguồn: `reports/prediction/h300-20261126234258/holdout_metrics.csv`.*

**Hình 7.1 – Lưu đồ huấn luyện ngoại tuyến**

![Hình 7.1 – Lưu đồ huấn luyện ngoại tuyến](figures/hinh_7_1_offline_training.png)

**Hình 7.2 – Sơ đồ tuần tự phục vụ dự báo trực tuyến**

![Hình 7.2 – Sơ đồ tuần tự phục vụ dự báo trực tuyến](figures/hinh_7_2_prediction_serving_sequence.png)

### 7.5. Dịch vụ dự báo

Dịch vụ dự báo (`smartflow predict serve`) đọc `analytics.traffic.agg` (cửa sổ 10 giây), duy trì một `FeatureBuilder` riêng cho mỗi `run_id`, và xử lý một cửa sổ khi đã đủ mọi nút giao của mạng, hoặc khi đã có cửa sổ sau đủ dữ liệu (khi đó cửa sổ thiếu được xử lý với dữ liệu hiện có). Cửa sổ đến sau khi đã xử lý bị bỏ và đếm là `late`. Kết quả ghi vào `analytics.traffic.prediction` và bảng `predictions`; lỗi ghi DB chỉ được log, không chặn luồng dự báo.

### 7.6. Chính sách VMS và định tuyến lại

VMS là biển đặt tại một cạnh cố định, gắn với danh sách nút giao hạ nguồn (`downstream`). Thuật toán (`vms/vms.py`, ADR-009, ADR-013):

1. **Mức hiệu dụng.** Mỗi khi cửa sổ 10 giây đóng, tính mức ùn tắc hiệu dụng của từng nút giao theo chế độ kích hoạt: `current` (mức hiện tại), `predicted` (mức dự báo nếu có), hoặc `either` (mức nặng hơn giữa dự báo và hiện tại). Chế độ `either` là mặc định (ADR-013).
2. **Kích hoạt.** VMS kích hoạt khi có nút giao hạ nguồn ở mức HIGH, và được giữ thêm `hold_s = 30` giây sau lần cuối thấy HIGH.
3. **Chi phí cạnh.** Khi có VMS đang kích hoạt, mỗi cạnh được gán effort theo công thức:

```text
cost_e = α · T_e + β · Q_e + γ · C_e
```

   `T_e` là thời gian di chuyển hiện tại của cạnh, `Q_e` là hàng đợi chuẩn hóa của approach (hàng đợi chia sức chứa approach), `C_e` là trọng số theo mức của nút giao mà cạnh đi vào (LOW 0, MEDIUM 0,5, HIGH 1). Hệ số mặc định α = 1, β = 60 giây, γ = 120 giây. Cấu hình đánh dấu các hệ số này chưa được hiệu chỉnh.
4. **Định tuyến lại.** Xe mới đi vào cạnh VMS đang kích hoạt, có phần tuyến còn lại đi qua approach của nút giao bị ảnh hưởng, sẽ định tuyến lại theo effort với xác suất `p` (mức tuân thủ). Mỗi xe tối đa một lần cho mỗi VMS. Bộ sinh số ngẫu nhiên cho việc tuân thủ được tạo từ seed của run (`random.Random("smartflow-vms:<seed>")`) để giữ tính xác định.
5. **Capacity guard.** Nếu tuyến thay thế đã nhận từ `max_reroute_per_min = 10` xe trở lên trong 60 giây gần nhất, xe bị trả về tuyến cũ và đếm là `guard_rejected`.

Mỗi sự kiện kích hoạt hoặc hủy được ghi kèm các bộ đếm `rerouted`, `declined`, `guard_rejected`, `unchanged`.

**Quyết định liên quan sự cố.** Việc đóng một làn có thể xóa kết nối duy nhất của một lượt rẽ, làm SUMO dừng với lỗi "no valid route" (khoảng giây 2423 trên `incident` lưới 3×3). ADR-009 chọn bật `--ignore-route-errors true`: xe cần lượt rẽ đó chờ rồi bị teleport sau `time_to_teleport_s`, và tài xế không được báo trước. ADR-009 ghi lại phép kiểm tra: `rush_hour`, actuated, seed 3, 900 giây cho SHA-256 `tripinfo` giống hệt khi bật và tắt cờ.

**Hình 7.3 – Lưu đồ thuật toán VMS**

![Hình 7.3 – Lưu đồ thuật toán VMS](figures/hinh_7_3_vms_algorithm.png)

---

## 8. LƯU TRỮ DỮ LIỆU, API VÀ GIAO DIỆN

### 8.1. Mô hình dữ liệu

TimescaleDB lưu bảy bảng, trong đó các bảng chuỗi thời gian được tạo thành hypertable. Khóa chính của từng bảng chứa `run_id` nên upsert idempotent. Trigger gán `ingested_at` mỗi lần ghi để đo độ trễ sink.

| Bảng | Nội dung | Ghi bởi |
|---|---|---|
| `runs` | Siêu dữ liệu run (kịch bản, controller, seed, chế độ, trạng thái, cấu hình JSON) | `sim-runner` |
| `run_metrics` | Chỉ số số học của run | `sim-runner`, `db import-runs` |
| `traffic_obs` | Quan trắc từng approach theo giây | Flink |
| `traffic_agg` | Chỉ số theo cửa sổ 10, 60, 300 giây | Flink |
| `signal_events` | Sự kiện chuyển pha | Flink |
| `predictions` | Dự báo | Dịch vụ dự báo |
| `vms_events` | Sự kiện VMS | `sim-runner` |
| `intersections` | Danh mục nút giao | Chưa có mã đọc hoặc ghi trong `src/` |

Các bảng chỉ liên kết với nhau theo `run_id` ở mức logic; schema SQL không khai báo khóa ngoại. Phiên bản schema được quản lý bằng các tệp migration đánh số (`001`, `002`) và bảng `schema_migrations`.

Ngoài cơ sở dữ liệu, mỗi run ghi tệp vào `data/runs/<run_id>/`: `obs.parquet`, `signal_events.parquet`, `vms_events.parquet` (nếu có VMS), `tripinfo.xml`, `statistics.xml`, `metrics.json`, `run.json`. `run.json` chứa cấu hình đầy đủ, phiên bản SUMO, phiên bản SmartFlow, git commit và lệnh SUMO để phục vụ tái lập.

**Hình 8.1 – Sơ đồ thực thể - quan hệ (ER) của TimescaleDB** (các bảng chỉ liên kết logic qua `run_id`, không có khóa ngoại trong SQL; bảng `intersections` chưa có mã đọc hoặc ghi)

![Hình 8.1 – Sơ đồ thực thể - quan hệ (ER) của TimescaleDB](figures/hinh_8_1_timescale_er.png)

### 8.2. API

Máy chủ FastAPI cung cấp các điểm cuối sau (`src/smartflow/api/app.py`):

| Phương thức | Đường dẫn | Chức năng |
|---|---|---|
| GET | `/health` | Trạng thái dịch vụ, DB, run đang chạy, dịch vụ dự báo |
| GET | `/scenarios` | Danh sách kịch bản hợp lệ |
| GET | `/network` | GeoJSON của mạng (nút giao, cạnh, liên kết đèn) |
| GET, POST | `/runs` | Danh sách run; khởi chạy run live |
| GET | `/runs/{run_id}` | Chi tiết run |
| POST | `/runs/{run_id}/control` | Gửi lệnh người vận hành |
| GET | `/runs/{run_id}/metrics`, `/predictions`, `/vms` | Chuỗi thời gian, dự báo mới nhất, sự kiện VMS |
| GET | `/compare` | Chỉ số của nhiều run |
| WS | `/ws/runs/{run_id}` | Snapshot trạng thái 1 Hz |

**Nhận xét an toàn.** Qua việc đọc `app.py`, API chưa có cơ chế xác thực. CORS chỉ cho phép `localhost:5173` và `127.0.0.1:5173`. Điều này phù hợp với phạm vi là môi trường phát triển cục bộ, nhưng việc mở cổng 8000 ra mạng sẽ cho phép bất kỳ máy khách nào khởi chạy run hoặc gửi lệnh điều khiển.

### 8.3. Giao diện

Giao diện React có năm tab: City Overview, 3D Simulation, Intersection Detail, Prediction & VMS và Scenario Comparison. Đặc tả gốc nêu bốn màn hình; tab 3D Simulation được bổ sung theo ADR-012. Bản đồ dùng maplibre-gl và deck.gl; biểu đồ dùng ECharts. Tab 3D hiển thị mẫu tối đa 500 phương tiện (chọn ổn định theo CRC32 của mã xe), nội suy vị trí giữa hai khung, cùng cột hàng đợi, cột đèn, biển VMS và làn bị đóng do sự cố. Tọa độ XY được chuyển sang kinh/vĩ độ bằng phép affine khớp ba điểm với `convertGeo` của SUMO; ADR-012 ghi sai số lớn nhất 0,102 m trên `osm_badinh` (đo trên 2000 điểm ngẫu nhiên).

Nền bản đồ lấy từ máy chủ ô OpenStreetMap, nên cần Internet ở trình duyệt. Giao diện chưa có kiểm thử tự động; chỉ có kiểm tra kiểu `tsc` và bước build (ADR-010). ADR-012 ghi chưa kiểm tra hiển thị trên trình duyệt.

**[HÌNH 8.2 – Ảnh chụp màn hình City Overview. [CẦN BỔ SUNG: ảnh chụp thực tế.]]**

**[HÌNH 8.3 – Ảnh chụp màn hình 3D Simulation. [CẦN BỔ SUNG: ảnh chụp thực tế.]]**

**[HÌNH 8.4 – Ảnh chụp màn hình Prediction & VMS và Scenario Comparison. [CẦN BỔ SUNG: ảnh chụp thực tế.]]**

Độ trễ hiển thị là hiệu giữa thời điểm trình duyệt nhận snapshot và `produced_at` của quan sát mới nhất; tiêu chí nghiệm thu của Phase 4 đặt ngưỡng 2 giây. [CẦN BỔ SUNG: số đo độ trễ thực tế.]

---

## 9. KIỂM THỬ VÀ ĐÁNH GIÁ THỰC NGHIỆM

### 9.1. Chiến lược kiểm thử

Mã nguồn có ba nhóm kiểm thử: `tests/unit/` (13 tệp), `tests/property/` (1 tệp, property test cho `PhaseManager` bằng hypothesis) và `tests/integration/` (5 tệp, chạy SUMO thật, giới hạn 300 giây mô phỏng). Kiểm tra kiểu mypy ở chế độ nghiêm ngặt áp dụng cho `smartflow.control` và `smartflow.schemas`. Quy trình CI (`.github/workflows/ci.yml`) chạy `make check` (ruff, mypy, pytest cho nhóm unit và property); kiểm thử tích hợp chạy riêng bằng `make test-int`.

[CẦN BỔ SUNG: kết quả thực tế của `make check` và `make test-int`: số kiểm thử, số đạt, số lỗi, độ phủ.]

### 9.2. Giao thức đánh giá controller

Giao thức (`docs/SPEC.md`, mục 13):

- Chỉ tính các chuyến có thời điểm xuất phát sau giai đoạn khởi động.
- So sánh theo cặp, cùng seed, giữa các controller; baseline của phép so sánh là `webster`.
- Báo cáo trung bình, khoảng tin cậy 95% (bootstrap), hiệu theo cặp và kiểm định Wilcoxon signed-rank.
- Run có số xe bị teleport vượt 1% số xe đã chèn bị đánh dấu `invalid` và loại khỏi so sánh.
- `Improvement(%) = (baseline − candidate) / baseline × 100` với chỉ số "thấp tốt hơn"; đảo dấu với thông lượng.

Các chỉ số: thời gian chờ trung bình mỗi chuyến, thời gian mất mát (time loss), thời gian di chuyển, thông lượng, độ trễ xuất phát, số lần teleport, hàng đợi trung bình.

### 9.3. Kết quả so sánh controller

Dữ liệu dưới đây lấy từ các báo cáo do lệnh `smartflow eval` sinh ra trong thư mục `reports/`, mỗi báo cáo gồm N = 5 seed (1–5). Các kịch bản trên lưới 3×3 dài 7200 giây với 900 giây khởi động; `normal_osm` dài 3600 giây; `rush_hour_osm` và `incident_osm` dài 7200 giây (900 giây khởi động cho cả ba). Báo cáo này không chạy lại thực nghiệm.

**[BẢNG 9.1 – Thời gian chờ trung bình mỗi chuyến (giây), trung bình [khoảng tin cậy 95%]; thấp hơn là tốt hơn]**

| Kịch bản | Mạng | fixed | webster | actuated | maxpressure | Nguồn báo cáo |
|---|---|---|---|---|---|---|
| `normal` | grid3x3 | 30,76 [30,38; 31,17] | 29,47 [29,25; 29,73] | 15,09 [14,09; 16,58] | 20,34 [19,98; 20,76] | `reports/20261126214235` |
| `rush_hour` | grid3x3 | 91,04 [80,38; 102,54] | 100,36 [89,66; 113,02] | 90,13 [84,34; 96,42] | 82,00 [71,97; 92,03] | `reports/20261126140343` |
| `incident` | grid3x3 | 102,00 [95,37; 110,50] | 131,52 [127,11; 136,79] | 112,01 [102,99; 119,36] | 94,72 [89,26; 99,21] | `reports/20261126215643` |
| `normal_osm` | osm_badinh | 74,08 [64,77; 86,16] | 91,22 [82,60; 105,89] | 60,50 [44,15; 88,95] | 133,31 [119,98; 151,50] | `reports/20261126232945` |
| `rush_hour_osm` | osm_badinh | 54,15 [48,26; 58,55] | 52,06 [47,32; 55,63] | 35,54 [29,80; 40,43] | 114,52 [90,63; 145,57] | `reports/20261126233339` |
| `incident_osm` | osm_badinh | 126,95 [121,49; 132,32] | 119,55 [114,54; 123,98] | 81,89 [78,54; 84,12] | 169,83 [158,04; 181,62] | `reports/20261126233748` |

**[BẢNG 9.2 – Cải thiện thời gian chờ so với `webster` (%), dương là tốt hơn baseline; giá trị p của Wilcoxon trong ngoặc]**

| Kịch bản | fixed | actuated | maxpressure |
|---|---|---|---|
| `normal` | −4,4 (0,062) | 48,8 (0,062) | 31,0 (0,062) |
| `rush_hour` | 9,3 (0,312) | 10,2 (0,062) | 18,3 (0,125) |
| `incident` | 22,4 (0,062) | 14,8 (0,062) | 28,0 (0,062) |
| `normal_osm` | 18,8 (0,062) | 33,7 (0,062) | −46,1 (0,062) |
| `rush_hour_osm` | −4,0 (0,125) | 31,7 (0,062) | −120,0 (0,062) |
| `incident_osm` | −6,2 (0,062) | 31,5 (0,062) | −42,1 (0,062) |

**Nhận xét mô tả (chỉ dựa trên các bảng trên):**

- Trên lưới 3×3, `maxpressure` có thời gian chờ trung bình thấp hơn `webster` ở cả ba kịch bản; ở `rush_hour` mức cải thiện 18,3% với p = 0,125. Ở `normal`, `actuated` thấp nhất (15,09 giây); ở `incident` và `rush_hour`, `maxpressure` thấp nhất trong bốn controller.
- Trên mạng OSM, `actuated` có thời gian chờ thấp hơn `webster` ở cả ba kịch bản (từ 31,5% đến 33,7%), còn `maxpressure` cao hơn `webster` ở cả ba kịch bản (từ 42,1% đến 120,0%).
- Với N = 5, giá trị p hai phía nhỏ nhất của Wilcoxon signed-rank exact là 2/2⁵ = 0,0625, nên không giá trị p nào ở trên có thể nhỏ hơn 0,05. Kết luận ở đây vì vậy chỉ mang tính mô tả theo khoảng tin cậy bootstrap, không phải kiểm định có ý nghĩa thống kê theo ngưỡng 0,05.
- Đặc tả (mục 13) yêu cầu báo cáo cuối dùng N = 10 seed; các báo cáo hiện có dùng N = 5.
- Hai báo cáo `rush_hour` lưới 3×3 (`reports/20261126140343` và `reports/20261126214930`) có thời gian chờ, thời gian mất mát và thời gian di chuyển trùng nhau ở phần đã đối chiếu, phù hợp với yêu cầu tái lập theo seed.
- Báo cáo chưa phân tích nguyên nhân khiến `maxpressure` kém hơn trên mạng OSM. [CẦN BỔ SUNG: phân tích nguyên nhân, ví dụ cấu trúc pha của các nút giao OSM, và kiểm tra bằng thực nghiệm đối chứng.]
- [CẦN BỔ SUNG: các chỉ số còn lại (time loss, travel time, thông lượng, độ trễ xuất phát, teleport, hàng đợi trung bình) và số run bị đánh dấu `invalid` của từng báo cáo. Dữ liệu có trong `summary.md` và `runs.csv`.]

![Hình 9.1 – Thời gian chờ theo controller](figures/hinh_9_1_waiting_time_controllers.png)

*Hình 9.1 – Thời gian chờ trung bình mỗi chuyến theo controller và kịch bản; thanh sai số là khoảng tin cậy 95% bootstrap (N = 5 seed). Dữ liệu đọc trực tiếp từ `summary.md` của các báo cáo ở Bảng 9.1.*

### 9.4. Kết quả quét tỷ lệ tuân thủ VMS

Mỗi giá trị `p` là một biến thể `maxpressure@p=<p>`, baseline của phép so sánh theo cặp là `p = 0` (cùng seed). Hai báo cáo dưới đây dùng cấu hình khác nhau nên không so sánh trực tiếp được (ADR-013):

- `vms_test` (lưới 3×3): chính sách `trigger = predicted` và mô hình dự báo cũ (`reports/20261126220916`).
- `vms_test_osm` (OSM): `trigger = either` (`reports/20261127001323`).

**[BẢNG 9.3 – Thời gian chờ trung bình mỗi chuyến (giây) theo mức tuân thủ `p`]**

| Kịch bản | p = 0 | p = 0,2 | p = 0,4 | p = 0,6 |
|---|---|---|---|---|
| `vms_test` (3×3) | 94,72 [89,26; 99,21] | 86,76 [81,70; 91,83] | 87,89 [80,85; 93,91] | 89,69 [82,35; 95,67] |
| Cải thiện so với p = 0 (p-value) | — | 8,4% (0,062) | 7,2% (0,125) | 5,3% (0,312) |
| `vms_test_osm` (OSM) | 169,83 [158,04; 181,62] | 170,45 [159,07; 181,82] | 171,40 [159,37; 183,43] | 171,62 [154,84; 188,40] |
| Cải thiện so với p = 0 (p-value) | — | −0,4% (0,625) | −0,9% (0,125) | −1,1% (0,812) |

**Nhận xét mô tả.** Trên lưới 3×3, mọi mức `p > 0` có thời gian chờ trung bình thấp hơn `p = 0` (5,3% đến 8,4%), nhưng mức cải thiện giảm khi `p` tăng và p-value đều không nhỏ hơn 0,062. Trên OSM, các mức `p > 0` có thời gian chờ trung bình cao hơn `p = 0` một chút (0,4% đến 1,1%) và khoảng tin cậy của hiệu bao gồm 0 ở `p = 0,2` và `p = 0,6`. Báo cáo không rút ra kết luận về nguyên nhân. [CẦN BỔ SUNG: số lần kích hoạt VMS và số xe được định tuyến lại (`vms_rerouted`, `vms_declined`, `vms_guard_rejected`) từ `runs.csv`, để xác định VMS có thật sự kích hoạt trong từng kịch bản.]

![Hình 9.2 – Thời gian chờ theo mức tuân thủ VMS](figures/hinh_9_2_vms_compliance.png)

*Hình 9.2 – Thời gian chờ trung bình mỗi chuyến theo mức tuân thủ `p`; vùng tô là khoảng tin cậy 95% (N = 5 seed). Hai panel dùng cấu hình `trigger` và mô hình khác nhau nên không so sánh trực tiếp. Dữ liệu: các báo cáo ở Bảng 9.3.*

### 9.5. Kết quả đường ống và dự báo

Kết quả benchmark đường ống được trình bày tại Bảng 6.1 và kết quả dự báo tại Bảng 7.1.

---

## 10. THẢO LUẬN, HẠN CHẾ VÀ HƯỚNG PHÁT TRIỂN

### 10.1. Thảo luận

Việc tách đường điều khiển đồng bộ khỏi đường phân tích bất đồng bộ cho phép giữ tính xác định của thực nghiệm mà vẫn có một đường ống streaming đầy đủ. Cái giá phải trả là mô phỏng không "chờ" dữ liệu phân tích, nên dự báo và VMS ở chế độ live dùng giá trị mới nhất có sẵn (có thể trễ) thay vì giá trị đồng bộ theo từng bước. Việc dùng chung một `FeatureBuilder`, cùng định nghĩa cửa sổ ở ba nơi (Flink, bộ tổng hợp trong runner, bộ tổng hợp ngoại tuyến) và chung một cấu hình ngưỡng là các biện pháp giảm lệch giữa huấn luyện và phục vụ, đồng thời tạo điều kiện cho kiểm chứng chéo.

### 10.2. Hạn chế đã xác minh

1. **Cỡ mẫu.** Các báo cáo hiện có dùng N = 5 seed, trong khi đặc tả yêu cầu N = 10 cho báo cáo cuối; với N = 5 không thể đạt p nhỏ hơn 0,0625.
2. **Kết quả controller không đồng nhất giữa hai mạng.** `maxpressure` kém `webster` trên cả ba kịch bản OSM; chưa có phân tích nguyên nhân.
3. **Dự báo.** Độ nhạy lớp HIGH của mô hình chung trên `incident_osm` thấp (recall 0,052). ADR-013 xử lý bằng chế độ kích hoạt `either`, không phải bằng cách cải thiện mô hình.
4. **VMS.** Các hệ số chi phí (α, β, γ) chưa hiệu chỉnh; trên OSM chưa thấy lợi ích ở các mức `p` đã quét.
5. **Dữ liệu OSM.** Chưa thể xác minh dữ liệu khớp thực địa (ADR-002).
6. **Hiệu năng đường ống.** Đo trên một máy duy nhất, các thành phần tranh chấp CPU; chưa đo các cấu hình trung gian nên chưa biết điểm bão hòa; ở cấu hình theo đặc tả (180.000 sự kiện/giây mục tiêu), producer đạt 15.670 và sink đạt 7.107 dòng/giây.
7. **Đồng thời.** Các phiên publish phải chạy tuần tự (ADR-008); tối đa một run live (ADR-010).
8. **An ninh.** API không có xác thực; thông tin đăng nhập cơ sở dữ liệu (`smartflow`/`smartflow`) được đặt cố định trong cấu hình phát triển, và tệp SQL sinh ra trong `infrastructure/flink/jobs/` chứa mật khẩu dạng văn bản thường (thư mục này nằm trong `.gitignore`).
9. **Kiểm thử giao diện.** Chưa có kiểm thử tự động; ADR-012 ghi chưa kiểm tra hiển thị trên trình duyệt.
10. **Dữ liệu mô phỏng.** Mọi kết luận chỉ có giá trị trong mô hình mô phỏng; không có đối chiếu với dữ liệu thực.
11. **Adapter dữ liệu thực.** Adapter camera và GPS (ADR-014) mới chạy với dữ liệu mẫu tổng hợp. Định dạng đầu vào là giả định. Mô hình dự báo chưa được huấn luyện trên dữ liệu thực.

### 10.3. Hướng phát triển

Đặc tả nêu Phase 5 gồm học tăng cường dùng chung `PhaseManager`, nhận dạng ảnh và Grafana cho chỉ số Kafka/Flink (chưa có mã). Từ các hạn chế trên, các hướng bổ sung hợp lý gồm: tăng số seed lên 10 như đặc tả; phân tích nguyên nhân hiệu năng của `maxpressure` trên OSM; hiệu chỉnh hệ số chi phí VMS bằng tập dữ liệu độc lập; đo các cấu hình trung gian của đường ống để tìm điểm bão hòa; bổ sung xác thực cho API. Những hướng này là đề xuất của báo cáo, không phải kết quả đã thực hiện.

---

## KẾT LUẬN

Báo cáo đã mô tả kiến trúc, thuật toán và luồng xử lý của SmartFlow dựa trên mã nguồn và tài liệu thiết kế của dự án. Hệ thống tách đường điều khiển đồng bộ khỏi đường phân tích bất đồng bộ; dùng `PhaseManager` làm thành phần duy nhất ghi trạng thái đèn; dùng một job Flink cho mỗi run cùng cơ chế heartbeat watermark để xử lý cửa sổ theo thời gian mô phỏng; và dùng chung một cài đặt đặc trưng cho huấn luyện và phục vụ dự báo. Các kết quả thực nghiệm có sẵn trong repository cho thấy `maxpressure` có thời gian chờ thấp hơn `webster` trên lưới 3×3 nhưng cao hơn trên mạng OSM; mô hình dự báo đạt tiêu chí MAE thấp hơn persistence trên cả hai hold-out nhưng nhạy kém với mức HIGH trên OSM; quét tỷ lệ tuân thủ VMS cho kết quả khác nhau giữa hai mạng. Với N = 5 seed, các kết luận mang tính mô tả. Các phần còn thiếu dữ liệu (bối cảnh thực tế, kết quả kiểm thử, kết quả nghiệm thu từng pha, ảnh chụp giao diện, phân tích nguyên nhân) đã được đánh dấu **[CẦN BỔ SUNG]**.

---

## TÀI LIỆU THAM KHẢO

**Nguồn đã dùng trong báo cáo (thuộc repository dự án):**

1. `docs/SPEC.md` – Đặc tả kỹ thuật SmartFlow v2.
2. `docs/adr/001` đến `docs/adr/013` – Các bản ghi quyết định kiến trúc.
3. `docs/versions.md` – Phiên bản thành phần và kết quả kiểm chứng API.
4. `docs/benchmarks.md` – Kết quả đo đường ống do `smartflow bench` sinh.
5. `reports/` – Báo cáo `smartflow eval` và `reports/prediction/` – báo cáo huấn luyện.
6. `simulation/config/defaults.yaml` và `infrastructure/` – cấu hình mặc định và hạ tầng.

**[CẦN BỔ SUNG – tài liệu học thuật và kỹ thuật bên ngoài, theo định dạng quy định của học phần]:** tài liệu SUMO và TraCI; công thức chu kỳ Webster; Max-Pressure trong điều khiển tín hiệu; Apache Kafka; Apache Flink (event time, watermark, cửa sổ); TimescaleDB; XGBoost; bootstrap và kiểm định Wilcoxon signed-rank; OpenStreetMap. Báo cáo này không tự điền thông tin thư mục (tác giả, năm, nơi xuất bản) vì chưa xác minh được.

---

## PHỤ LỤC

### Phụ lục A. Danh mục hình và bảng đề xuất

| Mã | Nội dung | Loại / Nguồn dữ liệu |
|---|---|---|
| Hình 1.1 | Sơ đồ ngữ cảnh tổng quát | Kiến trúc; ảnh PNG |
| Hình 4.1a–4.1b | Kiến trúc triển khai (tiến trình và container; kho dữ liệu trên filesystem) | Kiến trúc; 2 ảnh PNG |
| Hình 4.2a–4.2g | Phụ thuộc package/module (tổng quan và 6 hình chi tiết) | Đồ thị phụ thuộc; 7 ảnh PNG |
| Hình 5.1 | Trạng thái `PhaseManager` | State diagram; ảnh PNG |
| Hình 5.2 | Tuần tự một run `eval` | Sequence diagram; ảnh PNG |
| Hình 5.3 | Chuyển controller theo nút giao | Flowchart; ảnh PNG |
| Hình 6.1 | Job Flink | Flowchart; ảnh PNG |
| Hình 6.2 | Tuần tự run live từ giao diện | Sequence diagram; ảnh PNG |
| Hình 6.3 | Tuần tự lệnh người vận hành (liên quan mục 5.6) | Sequence diagram; ảnh PNG |
| Hình 6.4 | Điểm tích hợp dữ liệu thực (ADR-014) | Kiến trúc; ảnh PNG |
| Hình 7.1 | Huấn luyện ngoại tuyến | Flowchart; ảnh PNG |
| Hình 7.2 | Phục vụ dự báo trực tuyến | Sequence diagram; ảnh PNG |
| Hình 7.3 | Thuật toán VMS | Flowchart; ảnh PNG |
| Hình 8.1 | Lược đồ ER của TimescaleDB | ER diagram; ảnh PNG |
| Hình 8.2–8.4 | Ảnh chụp giao diện | [CẦN BỔ SUNG] |
| Hình 7.4 | MAE theo controller trên hold-out | Ảnh PNG, từ `holdout_metrics.csv` |
| Hình 9.1 | Cột nhóm thời gian chờ theo controller | Ảnh PNG, từ `summary.md` (Bảng 9.1) |
| Hình 9.2 | Thời gian chờ theo mức tuân thủ `p` | Ảnh PNG, từ `summary.md` (Bảng 9.3) |
| Hình D.1–D.3 | Sơ đồ lớp (Phụ lục D) | Class diagram |
| Bảng 2.1, 6.1, 7.1, 9.1–9.3 | Đã có trong báo cáo | Từ các nguồn đã nêu |

Các sơ đồ trong thân báo cáo (Hình 1.1–8.1) là ảnh PNG vẽ lại từ mã Mermaid bằng plugin diagram-design. Ảnh nằm trong `docs/figures/`, tệp nguồn HTML/SVG nằm trong `docs/figures/diagrams/`, mã Mermaid gốc ở Phụ lục E. Bản vẽ lại giữ đủ node và cạnh của mã gốc. Một số nhãn cạnh được rút gọn theo giới hạn độ dài nhãn của plugin. Hình 4.1 và 4.2 được tách thành nhiều hình con vì quá nhiều thành phần để vẽ rõ trên một hình. Sơ đồ lớp (Phụ lục D) vẫn giữ dạng Mermaid vì plugin không hỗ trợ `classDiagram`. Ba ảnh PNG (Hình 7.4, 9.1, 9.2) nằm trong `docs/figures/`, được vẽ bằng matplotlib từ các tệp trong `reports/` (đọc tự động, không nhập tay số liệu). Script vẽ nằm ngoài repository và matplotlib chạy trong môi trường tạm (`uv run --with`), nên `pyproject.toml` và `uv.lock` không thay đổi. Chưa có ảnh chụp giao diện; ba vị trí ảnh chụp ở mục 8.3 vẫn đánh dấu [CẦN BỔ SUNG].

### Phụ lục B. Các tham số cấu hình chính

Nguồn: `simulation/config/defaults.yaml`.

| Nhóm | Tham số | Giá trị |
|---|---|---|
| Thời gian | Bước mô phỏng / khởi động / thời lượng | 1 giây / 900 giây / 7200 giây |
| Điều khiển | Chu kỳ quyết định | 5 giây |
| `PhaseManager` | vàng / đỏ toàn phần / min xanh / max xanh / max đỏ | 3 / 2 / 10 / 60 / 120 giây |
| Quan sát | Chu kỳ quan sát nút giao / cạnh; chiều dài xe quy đổi; mẫu xe tối đa | 1 giây / 5 giây; 7,5 m; 500 |
| Ngưỡng ùn tắc | MEDIUM / HIGH (`queue / capacity`) | 0,3 / 0,7 |
| Webster | Lưu lượng bão hòa; thời gian mất mát mỗi pha; chu kỳ min–max; `Y` tối đa | 1800 PCU/làn/giờ; 5 giây; 40–150 giây; 0,9 |
| SUMO | Backend; thời gian teleport; bỏ qua lỗi tuyến | `libsumo`; 300 giây; `true` |
| Đánh giá | Ngưỡng teleport hợp lệ; bootstrap; mức tin cậy | 1%; 10.000 lần; 95% |
| Dự báo | Cửa sổ tổng hợp; horizon; lag; rolling | 10 giây; 300/600/900 giây; 0/60/120/300 giây; 60/300 giây |
| VMS | trigger; `max_reroute_per_min`; `hold_s`; α, β, γ | `either`; 10; 30 giây; 1, 60, 120 |

### Phụ lục C. Lệnh tái lập thực nghiệm

Các lệnh sau lấy từ `CLAUDE.md` và `Makefile`; báo cáo này chưa chạy lại chúng.

```bash
uv sync                      # cài phụ thuộc theo uv.lock
make check                   # ruff + mypy + pytest (unit, property)
make test-int                # kiểm thử tích hợp với SUMO thật
make net                     # dựng mạng grid3x3
make eval                    # rush_hour × 4 controller × seed 1-5
make init-stack              # Kafka, TimescaleDB, tạo topic, migrate
make stream-up               # Flink jobmanager + taskmanager
uv run smartflow run --scenario rush_hour --controller maxpressure --seed 1
uv run smartflow stream verify --run-id <id> --window 60
uv run smartflow bench --run-id <id> --speedup 50 --clone-intersections 100 --max-sim-seconds 300
make dataset && make train   # sinh dữ liệu và huấn luyện
make vms-eval                # quét tỷ lệ tuân thủ VMS
make frontend && uv run smartflow api --port 8000
```

### Phụ lục D. Sơ đồ lớp

**Hình D.1 – Lớp của các package `control` và `sim`**

```mermaid
classDiagram
  class SignalController {
    <<Protocol>>
    +name: str
    +reset(phase_tables, config)
    +decide(obs) list~PhaseRequest~
  }
  class MaxPressureController {
    +name = maxpressure
    +decide(obs) list~PhaseRequest~
  }
  class PhaseRequest {
    +tls_id: str
    +green_phase: int
    +reason: str
  }
  class PhaseTable {
    +tls_id: str
    +links
    +green_phases: tuple~str~
    +foes
    +phase_links
    +n_phases() int
    +phase_in_lanes(phase) tuple~str~
  }
  class PhaseManager {
    -_phase: int
    -_mode: Mode
    -_target: int
    -_red_since: list
    +step(sim_time, request, demand) SignalStatus, list~SignalEvent~
    +status(sim_time) SignalStatus
  }
  class SignalStatus {
    +state: str
    +mode: Mode
    +green_phase: int
    +target_phase: int
    +green_elapsed_s: float
  }
  class SignalEvent {
    +sim_time: float
    +tls_id: str
    +kind: switch/rejected/override
    +reason: str
  }
  class SignalSwitcher {
    +controller: str
    +tls_controller: dict
    +managers: dict~str, PhaseManager~
    +request(controller)
    +step(t, obs, decision_tick, demand) list~SignalEvent~
    +pending() list~str~
  }
  class Observer {
    +subscribe()
    +update()
    +observe(sim_time, signal) NetworkObs
    +record(obs)
    +phase_demand(table) list~bool~
  }
  class EdgeObserver {
    +subscribe()
    +read() list~dict~
  }
  class NetworkObs {
    +sim_time: float
    +intersections: dict
  }
  class IntersectionObs {
    +intersection_id: str
    +approaches
    +movement_queues
    +current_green: int
    +green_elapsed_s: float
  }
  class ControlSource {
    +poll() list~SimControlPayload~
    +close()
  }
  class KafkaControlSource
  class ListControlSource
  class LiveControl {
    +paused: bool
    +log: list
    +apply(sim_time)
  }
  class IncidentManager {
    +apply(sim_time)
    +add(lane, start_s, duration_s)
    +active_lanes() list~str~
  }
  class VehicleSampler {
    +track()
    +sample() tuple
  }
  class RunPublisher {
    +traffic(obs)
    +signals(events)
    +edges(t, rows)
    +tls_state(...)
    +vehicles(t, total, sample)
    +vms(event)
  }
  class RunMeta {
    +run_id: str
    +scenario_id: str
    +controller: str
    +seed: int
  }

  SignalController <|.. MaxPressureController
  ControlSource <|-- KafkaControlSource
  ControlSource <|-- ListControlSource
  SignalSwitcher o-- PhaseManager : managers
  SignalSwitcher --> SignalController : adaptive
  SignalSwitcher --> PhaseTable : tables
  PhaseManager --> PhaseTable
  PhaseManager ..> PhaseRequest : nhận
  PhaseManager ..> SignalStatus : trả
  PhaseManager ..> SignalEvent : phát
  MaxPressureController ..> PhaseRequest : tạo
  MaxPressureController ..> NetworkObs : đọc
  Observer ..> NetworkObs : tạo
  NetworkObs o-- IntersectionObs
  LiveControl --> ControlSource
  LiveControl ..> SignalSwitcher : set_controller
  LiveControl ..> IncidentManager : trigger_incident
  RunPublisher --> RunMeta
```

**Hình D.2 – Lớp của các package `prediction` và `vms`**

```mermaid
classDiagram
  class WindowAggregator {
    +window_s: int
    +push(obs) list~AggRow~
  }
  class AggRow {
    +intersection_id: str
    +window_end: datetime
    +sim_time: float
    +queue_avg: float
    +storage_capacity_veh: int
    +congestion_level: str
  }
  class FeatureBuilder {
    +names: list~str~
    +push(rows) list~FeatureRow~
  }
  class FeatureRow {
    +intersection_id: str
    +sim_time: float
    +values: tuple~float~
  }
  class Predictor {
    +version: str
    +horizon_s: int
    +check_features(names)
    +predict(rows) list~Prediction~
  }
  class Prediction {
    +intersection_id: str
    +horizon_s: int
    +queue_pred: float
    +congestion_level: str
    +model_version: str
  }
  class PredictionProvider {
    <<Protocol>>
    +latest(intersection_id, sim_time) Prediction
    +on_window(rows)
  }
  class InProcessProvider
  class KafkaProvider {
    -_history: dict
    +close()
  }
  class PredictionService {
    +runs: dict
    +handle(env) list~Prediction~
  }
  class VmsManager {
    +policy: VmsPolicyConfig
    +events: list
    +on_window(sim_time, rows, obs)
    +step(sim_time)
    +set_compliance(p)
    +finish(sim_time)
    +summary() dict
  }
  class VmsSign {
    +vms_id: str
    +edge: str
    +downstream: tuple~str~
  }
  class VmsPolicyConfig {
    +trigger: predicted/current/either
    +compliance_p: float
    +max_reroute_per_min: int
    +hold_s: float
  }

  PredictionProvider <|.. InProcessProvider
  PredictionProvider <|.. KafkaProvider
  WindowAggregator ..> AggRow : tạo
  FeatureBuilder ..> FeatureRow : tạo
  FeatureBuilder ..> AggRow : đọc
  Predictor ..> Prediction : tạo
  Predictor ..> FeatureRow : đọc
  InProcessProvider --> Predictor
  InProcessProvider --> FeatureBuilder
  PredictionService --> Predictor
  PredictionService o-- FeatureBuilder : mỗi run_id
  VmsManager --> PredictionProvider
  VmsManager o-- VmsSign
  VmsManager --> VmsPolicyConfig
  VmsManager ..> AggRow : đọc
```

**Hình D.3 – Lớp của các package `api`, `messaging` và `stream`**

```mermaid
classDiagram
  class ApiDeps {
    +db_url: str
    +live: LiveState
    +runs: RunManager
    +send_control
    +start_hub
  }
  class RunManager {
    +runs: dict~str, ActiveRun~
    +prediction: Popen
    +start(...) ActiveRun
    +ensure_prediction_service() bool
    +shutdown()
  }
  class ActiveRun {
    +run_id: str
    +controller: str
    +rtf: float
    +proc: Popen
    +status() str
  }
  class LiveState {
    +runs: dict~str, RunLive~
    +handle(env)
    +snapshot(run_id) dict
  }
  class RunLive {
    +sim_time: float
    +approaches: dict
    +edges: dict
    +tls_state: dict
    +predictions: dict
    +vehicles: list
  }
  class LiveHub {
    +start()
    +stop()
  }
  class EventProducer {
    +send(topic, key, envelope)
    +flush(timeout)
  }
  class EventEnvelope {
    +event_id: UUID
    +event_type: EventType
    +run_id: str
    +sim_time: float
    +event_time: datetime
    +payload: dict
  }
  class SimControlPayload {
    +command: ControlCommand
    +controller: str
    +lane: str
    +duration_s: float
    +vms_p: float
  }
  class StreamSession {
    +job: StreamJob
    +expected_rows: int
    +summary: dict
  }
  class StreamJob {
    +job_id: str
    +name: str
    +run_id: str
    +startup_ms: int
  }

  ApiDeps --> LiveState
  ApiDeps --> RunManager
  RunManager o-- ActiveRun
  LiveState o-- RunLive
  LiveHub --> LiveState
  EventProducer ..> EventEnvelope : gửi
  EventEnvelope ..> SimControlPayload : payload khi sim_control
  StreamSession --> StreamJob
```

### Phụ lục E. Mã Mermaid gốc của các hình

Các hình 1.1–8.1 trong thân báo cáo được vẽ lại từ mã Mermaid dưới đây bằng plugin diagram-design (ảnh PNG trong `docs/figures/`, tệp nguồn HTML trong `docs/figures/diagrams/`). Mã gốc được giữ lại để đối chiếu nội dung và để chỉnh sửa về sau.

**Hình 1.1 – Sơ đồ ngữ cảnh tổng quát của SmartFlow**

```mermaid
flowchart LR
  OP["Người vận hành"] --> DASH["Dashboard React"]
  DASH <-->|"REST, WebSocket"| API["API<br/>FastAPI"]

  subgraph SIM["Tiến trình run: mô phỏng, điều khiển, VMS"]
    SUMO["SUMO<br/>grid3x3 / osm_badinh"]
    CTRL["Controller + PhaseManager<br/>fixed, webster, actuated, maxpressure"]
    VMS["VMS rerouting"]
    SUMO <--> CTRL
    VMS --> SUMO
  end

  subgraph STREAM["Đường ống dữ liệu"]
    K[("Kafka")]
    F["Flink SQL"]
    DB[("TimescaleDB")]
    K --> F
    F --> DB
  end

  PS["Dịch vụ dự báo<br/>XGBoost"]

  SIM -->|"telemetry"| K
  F -->|"analytics.traffic.agg"| K
  K --> PS
  PS -->|"analytics.traffic.prediction"| K
  K -.->|"dự báo (live)"| VMS
  API -->|"khởi chạy run"| SIM
  API <-->|"lệnh, snapshot"| K
  API --> DB
```

**Hình 4.1 – Kiến trúc triển khai (tiến trình, container, kho dữ liệu)**

```mermaid
flowchart LR
  subgraph BROWSER["Trình duyệt"]
    UI["React dashboard<br/>deck.gl / maplibre / echarts"]
  end

  subgraph HOST["Host: Python 3.11 + uv"]
    API["API process<br/>smartflow api<br/>FastAPI + uvicorn :8000<br/>api/app.py"]
    HUB["LiveHub thread<br/>api/live.py"]
    RUNPROC["Run process<br/>smartflow run<br/>cli.run_cmd"]
    SESSION["stream_session<br/>stream/session.py"]
    RUNNER["sim.runner.run<br/>vòng lặp đồng bộ"]
    SUMO["SUMO<br/>libsumo hoặc traci"]
    PRED["prediction-service<br/>smartflow predict serve"]
    CLIO["CLI offline<br/>eval, dataset, train,<br/>replay, bench, verify"]
  end

  subgraph FS["Filesystem"]
    RUNS[("data/runs/run_id<br/>obs.parquet, run.json,<br/>metrics.json, tripinfo.xml")]
    MODELS[("data/models/congestion<br/>model.json, metadata.json")]
    DSETS[("data/datasets/ts<br/>dataset.parquet")]
    REPORTS[("reports/ts<br/>summary.csv, summary.md")]
    SIMCFG[("simulation/<br/>config, networks, scenarios")]
  end

  subgraph DOCKER["Docker Compose"]
    KAFKA[("Kafka 3.9.2<br/>host :19092")]
    FLINK["Flink 1.19.3 SQL<br/>JobManager + TaskManager<br/>REST :18081"]
    TSDB[("TimescaleDB pg16<br/>host :15432")]
  end

  UI -->|"HTTP /runs /network /compare ..."| API
  UI <-->|"WS /ws/runs/id 1 Hz"| API
  API -->|"subprocess python -m smartflow run --mode live"| RUNPROC
  API -->|"subprocess predict serve"| PRED
  API -->|"SQL đọc"| TSDB
  API -->|"produce ops.sim.control"| KAFKA
  HUB -->|"consume 6 topic"| KAFKA
  API --- HUB

  RUNPROC --> SESSION
  RUNPROC --> RUNNER
  RUNNER <-->|"TraCI / libsumo"| SUMO
  RUNNER -->|"produce traffic, edge, signal, vehicle, vms"| KAFKA
  RUNNER -->|"poll ops.sim.control, consume prediction"| KAFKA
  RUNNER -->|"ghi"| RUNS
  RUNNER -->|"upsert runs, run_metrics, vms_events"| TSDB
  SESSION -->|"docker compose run flink-sql<br/>+ REST stop/cancel"| FLINK
  FLINK -->|"consume sim.traffic.raw, sim.signal.events"| KAFKA
  FLINK -->|"JDBC upsert"| TSDB
  FLINK -->|"produce analytics.traffic.agg"| KAFKA
  PRED -->|"consume analytics.traffic.agg"| KAFKA
  PRED -->|"produce analytics.traffic.prediction"| KAFKA
  PRED -->|"upsert predictions"| TSDB
  CLIO --> RUNS
  CLIO --> DSETS
  CLIO --> MODELS
  CLIO --> REPORTS
  RUNNER -.->|"đọc"| SIMCFG
  RUNNER -.->|"eval mode: đọc model"| MODELS
```

**Hình 4.2 – Quan hệ phụ thuộc giữa các package và module**

```mermaid
flowchart TB
  subgraph ENTRY["Entry"]
    cli["cli.py"]
    mainpy["__main__.py"]
  end

  subgraph SCHEMAS["schemas (mypy strict)"]
    sconfig["config"]
    sevents["events"]
    sobs["observation"]
  end

  subgraph CONTROL["control (mypy strict, không import sim)"]
    cbase["base"]
    cpt["phase_table"]
    cpm["phase_manager"]
    cprog["program"]
    cmp["controllers/maxpressure"]
    cweb["controllers/webster"]
  end

  subgraph SIM["sim"]
    runner["runner"]
    signals["signals"]
    observer["observer"]
    live["live"]
    publisher["publisher"]
    scenario["scenario"]
    netbuild["netbuild"]
    demand["demand"]
    programs["programs"]
    detectors["detectors"]
    incidents["incidents"]
    vehicles["vehicles"]
    geo["geo"]
    sumoenv["sumo_env"]
  end

  subgraph MSG["messaging"]
    producer["producer"]
    consumer["consumer"]
    topics["topics"]
  end

  subgraph STREAM["stream"]
    flink["flink"]
    session["session"]
    replay["replay"]
    bench["bench"]
    offline["offline"]
    verify["verify"]
  end

  subgraph PRED["prediction"]
    agg["aggregate"]
    feat["features"]
    dataset["dataset"]
    train["train"]
    pmodel["model"]
    provider["provider"]
    pservice["service"]
    topo["topology"]
  end

  subgraph VMS["vms"]
    vms["vms"]
    rcost["routing_cost"]
  end

  subgraph EVAL["eval"]
    batch["batch"]
    metrics["metrics"]
    report["report"]
    stats["stats"]
  end

  subgraph STORE["storage"]
    repo["repository"]
    importer["importer"]
  end

  subgraph API["api"]
    app["app"]
    runs["runs"]
    alive["live"]
    queries["queries"]
  end

  cli --> runner
  cli --> batch
  cli --> session
  cli --> replay
  cli --> bench
  cli --> verify
  cli --> dataset
  cli --> train
  cli --> pservice
  cli --> app
  cli --> netbuild
  cli --> geo
  cli --> repo
  cli --> importer
  cli --> topics
  mainpy --> cli

  runner --> signals
  runner --> observer
  runner --> live
  runner --> publisher
  runner --> demand
  runner --> programs
  runner --> netbuild
  runner --> vehicles
  runner --> incidents
  runner --> sumoenv
  runner --> cpm
  runner --> cpt
  runner --> metrics
  runner --> producer
  runner --> repo
  runner -.-> agg
  runner -.-> feat
  runner -.-> pmodel
  runner -.-> provider
  runner -.-> topo
  runner -.-> vms

  signals --> cmp
  signals --> cpm
  signals --> cpt
  cmp --> cbase
  cbase --> cpt
  cpm --> cpt
  programs --> cweb
  programs --> cprog
  programs --> demand
  observer --> detectors
  observer --> cpt
  netbuild --> detectors
  netbuild --> sumoenv
  demand --> sumoenv
  geo --> sumoenv
  publisher --> producer
  publisher --> topics
  live --> topics
  live --> consumer
  producer --> sevents
  consumer --> sevents

  session --> flink
  session --> repo
  flink --> repo
  replay --> producer
  replay --> publisher
  bench --> replay
  bench --> session
  bench --> consumer
  verify --> offline
  verify --> repo

  agg --> observer
  feat --> agg
  dataset --> feat
  dataset --> offline
  dataset --> topo
  dataset --> netbuild
  pmodel --> feat
  provider --> pmodel
  provider --> topics
  provider --> consumer
  pservice --> feat
  pservice --> pmodel
  pservice --> producer
  pservice --> netbuild
  pservice --> repo
  vms --> provider
  vms --> agg
  vms --> rcost

  batch --> runner
  batch --> scenario
  batch --> report
  report --> stats

  app --> alive
  app --> runs
  app --> queries
  app --> producer
  app --> scenario
  app --> geo
  runs --> runner
  alive --> topics
  alive --> observer
  queries --> repo
```

**Hình 5.1 – Sơ đồ trạng thái của PhaseManager**

```mermaid
stateDiagram-v2
  [*] --> GREEN
  GREEN --> YELLOW: có target và transition_states khác None
  GREEN --> GREEN: có target nhưng transition_states là None, vào thẳng pha mới
  YELLOW --> ALL_RED: hết yellow_s và all_red_s lớn hơn 0
  YELLOW --> GREEN: hết yellow_s và all_red_s bằng 0
  ALL_RED --> GREEN: hết all_red_s
  note right of GREEN
    _choose quyết định target:
    1. elapsed nhỏ hơn min_green: từ chối yêu cầu
    2. pha khác đói quá max_red: ép chuyển
    3. elapsed đạt max_green: ép chuyển
    4. còn lại theo PhaseRequest của controller
  end note
```

**Hình 5.2 – Sơ đồ tuần tự của một run ở chế độ eval**

```mermaid
sequenceDiagram
  autonumber
  participant CLI as cli.run_cmd hoặc eval.batch._one
  participant R as sim.runner.run
  participant B as netbuild, demand, programs
  participant S as SUMO libsumo
  participant O as Observer
  participant SW as SignalSwitcher
  participant MP as MaxPressureController
  participant PM as PhaseManager
  participant FS as data/runs/run_id

  CLI->>R: run(cfg, controller, seed, mode=eval)
  R->>B: build_network, build_routes (duarouter), write_webster hoặc write_actuated
  B-->>R: net.xml, routes.rou.xml, *.add.xml
  R->>S: conn.start(sumo cmd)
  R->>O: subscribe()
  loop mỗi step k trong n_steps
    R->>O: update() rồi observe(t, signal_info)
    O->>S: đọc subscription E1 / E2 / lane
    O-->>R: NetworkObs
    R->>SW: step(t, obs, decision_tick, phase_demand)
    alt controller = maxpressure và đúng decision tick
      SW->>MP: decide(obs)
      MP-->>SW: list PhaseRequest
    end
    SW->>PM: step(t, request, demand)
    PM-->>SW: SignalStatus và list SignalEvent
    SW->>S: setRedYellowGreenState khi state đổi
    R->>S: simulationStep()
  end
  Note over SW,S: fixed, webster, actuated là program SUMO. SW.managers rỗng nên SW.step không ghi đèn
  R->>FS: obs.parquet, signal_events.parquet, tripinfo.xml, metrics.json, run.json
  R-->>CLI: RunResult (run_dir, tripinfo_sha256, metrics)
```

**Hình 5.3 – Lưu đồ chuyển controller cho từng nút giao**

```mermaid
flowchart TD
  A["TLS có controller khác controller đích"] --> B{"đang do PhaseManager điều khiển?"}
  B -->|"có"| C{"mode GREEN và không có target_phase?"}
  C -->|"không"| W["chờ step sau"]
  C -->|"có"| D["state = state của PhaseManager"]
  B -->|"không"| E["state = getRedYellowGreenState"]
  D --> F{"state thuộc green_phases?"}
  E --> F
  F -->|"không (vàng hoặc đỏ toàn phần)"| W
  F -->|"có"| G{"đích = maxpressure?"}
  G -->|"có"| H["tạo PhaseManager mới<br/>initial_phase = pha xanh hiện tại"]
  G -->|"không"| I{"state có trong program đích?"}
  I -->|"không"| W
  I -->|"có"| J["setProgram + setPhase<br/>xóa PhaseManager của TLS"]
  H --> K["ghi SignalEvent switch<br/>reason set_controller:đích"]
  J --> K
```

**Hình 6.1 – Lưu đồ job Flink SQL của một run**

```mermaid
flowchart LR
  RAW[("sim.traffic.raw<br/>6 partition")] --> FLAT["traffic_flat<br/>lọc run_id và event_type=traffic_obs"]
  HB["heartbeat mỗi partition"] -.->|"đẩy watermark"| RAW
  FLAT --> OBSINK["INSERT traffic_obs"]
  FLAT --> S1["inter_1s<br/>TUMBLE 1 s gộp approach thành intersection"]
  S1 --> W10["TUMBLE 10 s"]
  S1 --> W60["HOP 60 s / slide 10 s"]
  S1 --> W300["TUMBLE 5 phút"]
  W10 --> ALL["agg_all UNION ALL"]
  W60 --> ALL
  W300 --> ALL
  ALL --> LVL["agg_levels<br/>LOW / MEDIUM / HIGH theo queue_avg / capacity"]
  LVL --> AGGSINK["INSERT traffic_agg"]
  LVL --> AGGK[("analytics.traffic.agg")]
  SIG[("sim.signal.events")] --> SIGF["lọc run_id và event_type=signal_event<br/>bỏ tls_state"]
  SIGF --> SIGSINK["INSERT signal_events"]
  OBSINK --> DB[("TimescaleDB<br/>JDBC upsert ON CONFLICT")]
  AGGSINK --> DB
  SIGSINK --> DB
```

**Hình 6.2 – Sơ đồ tuần tự của một run live khởi chạy từ giao diện**

```mermaid
sequenceDiagram
  autonumber
  actor U as Operator
  participant UI as React UI
  participant API as api.app
  participant RM as RunManager
  participant P as Process smartflow run
  participant FL as stream.flink
  participant R as sim.runner
  participant K as Kafka
  participant HUB as LiveHub

  U->>UI: chọn scenario, controller, rtf
  UI->>API: POST /runs
  API->>API: load_scenario để validate, lỗi thì trả 422
  API->>RM: start(scenario, controller, seed, rtf)
  RM->>RM: ensure_prediction_service nếu đã có model
  RM->>P: subprocess python -m smartflow run --mode live --run-id
  API-->>UI: 201 run_id
  P->>FL: stream_session, start_run_job
  FL-->>P: job Flink RUNNING
  P->>R: run(mode=live, publish=True)
  loop mỗi step
    R->>K: traffic_obs và heartbeat, edge_obs, tls_state, vehicle_sample
  end
  K->>HUB: consume 6 topic
  HUB->>HUB: LiveState.handle(envelope)
  UI->>API: WS /ws/runs/run_id
  loop mỗi 1 giây
    API-->>UI: snapshot JSON
  end
  UI->>API: GET /runs/id/metrics, /predictions, /vms, /compare
  API->>API: queries đọc TimescaleDB
  R-->>P: kết thúc run
  P->>FL: finish_run_job, wait_rows rồi stop với drain
```

**Hình 6.3 – Sơ đồ tuần tự lệnh của người vận hành**

```mermaid
sequenceDiagram
  autonumber
  participant UI as React UI
  participant API as api.app
  participant K as Kafka ops.sim.control
  participant LC as LiveControl
  participant R as sim.runner
  participant SW as SignalSwitcher
  participant INC as IncidentManager
  participant VMS as VmsManager

  UI->>API: POST /runs/id/control (SimControlPayload)
  API->>API: kiểm tra run do API quản lý và đang running
  API->>K: send_control, key = run_id
  API-->>UI: 202 accepted
  loop đầu mỗi step
    R->>LC: apply(t)
    LC->>K: poll(0) qua KafkaControlSource, lọc theo run_id
    alt pause hoặc resume
      LC->>LC: đặt cờ paused
    else set_controller
      LC->>SW: request(controller)
    else trigger_incident
      LC->>INC: add(lane, t, duration)
    else set_vms_p
      LC->>VMS: set_compliance(p)
    end
    LC->>LC: ghi log applied hoặc rejected
  end
  loop mỗi step khi có TLS pending
    R->>SW: step() gọi _switch_pending(t)
    SW->>SW: chỉ đổi khi TLS đang ở pha xanh của PhaseTable
  end
```

**Hình 6.4 – Điểm tích hợp dữ liệu thực (adapter camera và GPS)**

```mermaid
flowchart LR
  CAM["CSV số đếm camera"] --> CA["camera adapter"]
  GPS["CSV điểm GPS"] --> MM["map-match về edge SUMO"] --> GA["gps adapter"]
  SITE["site.yaml: camera → nút giao, hướng vào"] --> CA
  CA -->|traffic_obs, source = real| K[("Kafka sim.traffic.raw")]
  GA -->|edge_obs, source = real| K2[("Kafka sim.edge.raw")]
  K --> FL["Flink (job riêng mỗi run)"] --> TS[("TimescaleDB")]
  FL --> PS["prediction-service"]
  K --> API["API / dashboard"]
  K2 --> API
```

**Hình 7.1 – Lưu đồ huấn luyện ngoại tuyến**

```mermaid
flowchart LR
  R[("data/runs/*<br/>obs.parquet + run.json")] --> DS["dataset build<br/>per_second + windowed 10 s<br/>+ FeatureBuilder + target H"]
  DS --> P[("data/datasets/ts/dataset.parquet")]
  P --> T["smartflow train<br/>XGBoost, GroupKFold theo seed"]
  T --> M[("data/models/congestion/version<br/>model.json, metadata.json")]
  T --> RP[("reports/prediction/version/report.md")]
  T --> AC{"MAE model < persistence<br/>trên từng hold-out?"}
  AC -->|"không"| X["exit 1"]
```

**Hình 7.2 – Sơ đồ tuần tự phục vụ dự báo trực tuyến**

```mermaid
sequenceDiagram
  autonumber
  participant F as Flink job
  participant K as Kafka
  participant PS as PredictionService
  participant FB as FeatureBuilder
  participant PR as Predictor (XGBoost)
  participant DB as TimescaleDB
  participant KP as KafkaProvider trong runner

  F->>K: analytics.traffic.agg (window 10 s)
  K->>PS: handle(envelope)
  PS->>PS: tạo _RunState cho run_id, đọc topology và config
  PS->>PS: gom AggRow theo sim_time, chờ đủ intersection
  PS->>FB: push(rows)
  FB-->>PS: list FeatureRow
  PS->>PR: predict(rows)
  PR-->>PS: list Prediction (queue_pred, congestion_level)
  PS->>K: analytics.traffic.prediction
  PS->>DB: upsert_predictions
  K->>KP: consume thread nền
  KP->>KP: giữ lịch sử 64 dự báo mỗi intersection
```

**Hình 7.3 – Lưu đồ thuật toán VMS**

```mermaid
flowchart TD
  A["WindowAggregator đóng cửa sổ 10 s"] --> B["VmsManager.on_window(t, rows, obs)"]
  B --> C["_effective_levels<br/>trigger current / predicted / either"]
  C --> D{"có intersection downstream<br/>ở mức HIGH?"}
  D -->|"có"| E["active_until = t + hold_s<br/>nếu chưa active thì emit activate"]
  D -->|"không"| F{"đang active và t ≥ active_until?"}
  F -->|"có"| G["emit deactivate"]
  F -->|"không"| H["giữ nguyên"]
  E --> I["_set_efforts<br/>cost = α·T + β·Q + γ·C → edge.setEffort"]
  G --> I
  I --> J["mỗi step: VmsManager.step"]
  J --> K["xe mới vào edge VMS đang active,<br/>route còn lại đi qua edge bị ảnh hưởng"]
  K --> L{"random() < compliance_p ?"}
  L -->|"không"| M["declined"]
  L -->|"có"| N["rerouteEffort"]
  N --> O{"route mới khác route cũ?"}
  O -->|"không"| P["unchanged"]
  O -->|"có"| Q{"route mới đã nhận ≥ max_reroute_per_min<br/>xe trong 60 s?"}
  Q -->|"có"| R["setRoute về route cũ → guard_rejected"]
  Q -->|"không"| S["rerouted"]
  E --> PUB["publisher.vms → sim.vms.advisories<br/>và vms_events.parquet / DB"]
  G --> PUB
```

**Hình 8.1 – Sơ đồ thực thể - quan hệ (ER) của TimescaleDB**

```mermaid
erDiagram
  runs {
    text run_id PK
    text scenario_id
    text controller
    int seed
    text mode
    timestamptz started_at
    timestamptz finished_at
    text status
    jsonb config
  }
  run_metrics {
    text run_id PK
    text metric PK
    double value
  }
  traffic_obs {
    timestamptz event_time PK
    text run_id PK
    text intersection_id PK
    text approach PK
    double sim_time
    int vehicle_count
    int queue_veh
    int halting
    double mean_speed
    double occupancy
    double waiting_time_s
    int throughput
    timestamptz produced_at
    timestamptz ingested_at
  }
  traffic_agg {
    timestamptz window_start PK
    int window_s PK
    text run_id PK
    text intersection_id PK
    double vehicle_count_avg
    double queue_avg
    int queue_max
    double speed_avg
    int throughput_sum
    double waiting_time_avg
    text congestion_level
    timestamptz ingested_at
  }
  signal_events {
    timestamptz event_time PK
    text run_id PK
    text tls_id PK
    text kind PK
    double sim_time
    int from_phase
    int to_phase
    text reason
  }
  predictions {
    timestamptz event_time PK
    text run_id PK
    text intersection_id PK
    int horizon_s PK
    double sim_time
    timestamptz target_time
    double queue_pred
    text congestion_level
    text model_version
  }
  vms_events {
    timestamptz event_time PK
    text run_id PK
    text vms_id PK
    text kind PK
    double sim_time
    text edge_id
    text trigger_source
    text_array intersections
    int rerouted
    int declined
    int guard_rejected
    int unchanged
  }
  intersections {
    text intersection_id PK
    text tls_id
    text name
    double lon
    double lat
    int storage_capacity_veh
  }

  runs ||--o{ run_metrics : "run_id logical"
  runs ||--o{ traffic_obs : "run_id logical"
  runs ||--o{ traffic_agg : "run_id logical"
  runs ||--o{ signal_events : "run_id logical"
  runs ||--o{ predictions : "run_id logical"
  runs ||--o{ vms_events : "run_id logical"
```
