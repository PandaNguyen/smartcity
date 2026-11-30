# SmartFlow — Technical Spec v2

Urban traffic Digital Twin: SUMO simulation + adaptive signal control + congestion prediction + VMS rerouting + streaming pipeline + dashboard.

> **[Unverified]** Tên hàm TraCI/sumolib, flag CLI của SUMO/Kafka/Docker và tool trong `$SUMO_HOME/tools` được ghi theo hiểu biết hiện tại, chưa đối chiếu với phiên bản sẽ cài. Claude Code phải kiểm chứng theo §0.3 trước khi dùng.

---

## 0. Hướng dẫn cho Claude Code

### 0.1. Quy trình làm việc

- Làm **đúng một phase mỗi lần** (§12). Cuối phase: chạy các lệnh acceptance, báo cáo kết quả thực tế, **dừng chờ review**.
- Không implement tính năng của phase sau. Không thêm dependency ngoài §11 khi chưa hỏi.
- Spec mơ hồ hoặc mâu thuẫn: **hỏi**, không tự đoán. Quyết định đã chốt ghi vào `docs/adr/NNN-<slug>.md`.
- Mỗi module có unit test. `PhaseManager` (an toàn tín hiệu) bắt buộc có property-based test (hypothesis).
- Không ghi số liệu kết quả (ví dụ "giảm 30% waiting time") vào docs/README nếu không sinh ra từ lệnh eval thực tế.

### 0.2. Lệnh nguy hiểm — luôn dry-run trước

| Thao tác | Dry-run trước | Chạy thật |
|---|---|---|
| Xóa file | `find <path> -name '<pattern>' -print` | `find ... -delete` / `rm` |
| Đồng bộ thư mục | `rsync -avn --delete src/ dst/` | bỏ `-n` |
| Xóa container + volume | `docker compose --dry-run down -v` | `docker compose down -v` |
| Dọn git | `git clean -nd` | `git clean -fd` |
| Make target có xóa | `make -n <target>` | `make <target>` |
| Cài package hệ thống | `apt-get install -s <pkg>` | `sudo apt-get install <pkg>` |
| Xóa Kafka topic / drop table | in lệnh ra, **hỏi xác nhận** | — |

### 0.3. Kiểm chứng API trước khi dùng

```bash
sumo --version                                   # ghi vào docs/versions.md
python -c "import traci, sumolib; print(traci.__file__)"
python -c "import traci; help(traci.lanearea.getJamLengthVehicle)"
ls "$SUMO_HOME/tools" | grep -i -E 'tls|random|route'
```

Ghi version thực tế của SUMO, Kafka, stream engine, TimescaleDB, Node vào `docs/versions.md`. Pin version chính xác trong `uv.lock`, `package-lock.json`, image tag Docker (không dùng `latest`).

---

## 1. Mục tiêu và phạm vi

### 1.1. Mục tiêu

1. Digital Twin: mô phỏng 4–9 nút giao có đèn trên SUMO, tái lập được (deterministic theo seed).
2. Adaptive signal control vượt baseline mạnh (Webster fixed-time và SUMO actuated), đo bằng giao thức thống kê ở §13.
3. Streaming pipeline (Kafka + stream engine + TimescaleDB) cho telemetry và analytics, có benchmark throughput/latency/consumer lag.
4. Congestion prediction horizon 300 s, tốt hơn persistence baseline.
5. VMS rerouting có compliance rate, đánh giá tác động lên toàn mạng.
6. Dashboard kiểu Traffic Operation Center.

### 1.2. Non-goals

Camera/YOLO, RL, multi-agent coordination, triển khai production, điều khiển phương tiện thật, Kubernetes, microservices tách process cho từng module.

---

## 2. Thay đổi so với spec v1

| # | v1 | v2 | Lý do |
|---|---|---|---|
| 1 | `signal.commands` đi qua Kafka → Control Service → SUMO | Control loop **in-process, synchronous** trong `sim-runner`; Kafka chỉ mang telemetry, audit và operator command | TraCI là lock-step; đưa Kafka vào critical path làm mất determinism, seed không còn đủ để tái lập kết quả |
| 2 | TraCI Connector và Simulation Controller là 2 thành phần riêng | Một process duy nhất giữ kết nối TraCI | Mặc định SUMO chỉ nhận 1 TraCI client |
| 3 | Timestamp wall-clock | `sim_time` + `event_time = start_clock + sim_time` | Chạy nhanh hơn real-time; window và time-of-day phải theo thời gian mô phỏng |
| 4 | Baseline chỉ có fixed-time | fixed (netconvert default), Webster fixed-time, SUMO actuated | Baseline yếu làm kết quả adaptive không có giá trị so sánh |
| 5 | "Queue-based adaptive" tự định nghĩa | Max-Pressure | Thuật toán có cơ sở lý thuyết, đơn giản, dễ giải thích |
| 6 | Feature `day_of_week` | Bỏ | Dữ liệu mô phỏng không có biến động theo thứ |
| 7 | Không quy định split train/test | GroupKFold theo seed, hold-out scenario, so với persistence | Tránh leakage theo thời gian |
| 8 | Routing đổi route nhóm xe tùy ý | VMS tại edge cố định + compliance rate `p` + capacity guard | Mô hình hóa hành vi thực tế, tránh dồn toàn bộ xe sang 1 tuyến |
| 9 | Metric không nói về teleport, warm-up | Loại warm-up, báo cáo teleports và departDelay, N seeds + 95% CI | SUMO teleport xe kẹt làm sai lệch waiting time |
| 10 | Prediction dùng cho controller trong S4 nhưng không định nghĩa cách dùng | Controller chỉ dùng current state; prediction dùng cho VMS trigger và dashboard | Giảm coupling, controller không phụ thuộc latency của stream job |
| 11 | Roadmap: Phase 2 là pipeline | Phase 1 = sim + control + eval harness (không Kafka) | Đúng với khuyến nghị cuối spec v1: chứng minh control loop trước |
| 12 | Bắt đầu bằng OSM | Grid 3×3 (`netgenerate`) trước, OSM sau | OSM cần cleanup nút giao/TLS, rủi ro cao ở giai đoạn đầu |
| 13 | Ảnh minh họa, CSS mermaid export | Bỏ | Không phục vụ implement |

---

## 3. Kiến trúc

### 3.1. Nguyên tắc

- **Control path**: SUMO ↔ `sim-runner` (Observer → SignalController → PhaseManager). Synchronous, deterministic, không I/O mạng blocking.
- **Analytics path**: `sim-runner` → Kafka → stream job → TimescaleDB / Kafka → prediction / API / dashboard. Asynchronous, at-least-once, sink idempotent.
- `PhaseManager` là **thành phần duy nhất** được ghi trạng thái đèn vào SUMO.

```mermaid
flowchart LR
  subgraph RUNNER["sim-runner (1 process)"]
    SUMO["SUMO / libsumo"] <-->|TraCI| LOOP["Step loop"]
    LOOP --> OBS["Observer"]
    OBS --> CTRL["SignalController"]
    CTRL --> PM["PhaseManager (safety)"]
    PM --> SUMO
    OBS --> VMS["VMS / Reroute"]
    PRED_IN["PredictionProvider"] --> VMS
  end
  LOOP -->|sim.traffic.raw, sim.signal.events, sim.vms.advisories| K[("Kafka")]
  K --> SJ["Stream job"]
  SJ --> TS[("PostgreSQL + TimescaleDB")]
  SJ -->|analytics.traffic.agg| K
  K --> PS["prediction-service"]
  PS -->|analytics.traffic.prediction| K
  K -.->|live mode| PRED_IN
  API["FastAPI"] --> TS
  API -->|ops.sim.control| K
  K -.->|non-blocking poll| LOOP
  API <-->|WebSocket| UI["React dashboard"]
```

### 3.2. Run modes

| | `eval` | `live` |
|---|---|---|
| Mục đích | Thực nghiệm, sinh dataset | Demo, dashboard |
| SUMO binary | `sumo` hoặc `libsumo` | `sumo` (tùy chọn `sumo-gui`) |
| Tốc độ | Nhanh nhất có thể | Real-time factor `rtf` (1–20) |
| Kafka | Tắt (bật bằng `--publish`) | Bật |
| PredictionProvider | `InProcess` (load model artifact) | `Kafka` (đọc topic prediction, dùng giá trị mới nhất có `event_time ≤ now`) |
| Operator command | Không | Poll `ops.sim.control` non-blocking mỗi step |
| Output | `tripinfo.xml`, `statistics.xml`, `obs.parquet`, `run.json` | Như eval + Kafka + Timescale |
| Determinism | Bắt buộc (hash tripinfo giống nhau khi chạy lại cùng seed) | Không yêu cầu |

### 3.3. Time model

| Tham số | Mặc định | Ghi chú |
|---|---|---|
| `step_length` | 1.0 s | `--step-length` |
| `decision_interval` | 5 s sim | controller chạy mỗi 5 step |
| `obs_interval` | 1 s sim | intersection-level telemetry |
| `edge_obs_interval` | 5 s sim | edge-level (speed, density) cho map |
| `warmup` | 900 s sim | loại khỏi metric |
| `duration` | 7200 s sim | đủ cho horizon 300 s và profile cao điểm |
| `start_clock` | `2026-01-05T06:30:00+07:00` | `event_time = start_clock + sim_time` |

---

## 4. Simulation và scenario

### 4.1. Network

- **Phase 1a — `grid3x3`**: sinh bằng `netgenerate --grid`, 9 nút có đèn, 2 làn/hướng, có projection giả để vẽ map.
- **Phase 1b — `osm_<area>`**: tải OSM bbox (khu vực chốt trong ADR-002), `netconvert` với guess/join TLS và join junction. Kiểm tra thủ công bằng `sumo-gui` hoặc `netedit`. Giữ geo-projection để `sumolib` chuyển XY → lon/lat cho dashboard.
- Script `simulation/tools/build_network.py` tạo network từ config, idempotent, ghi lại toàn bộ lệnh `netconvert/netgenerate` đã chạy.

### 4.2. Detector

Script `simulation/tools/gen_detectors.py` đọc `.net.xml` bằng `sumolib` và sinh `detectors.add.xml`:

- E2 (lane area) trên mọi incoming lane của nút có đèn, độ dài `min(lane_length, 100 m)`.
- E1 (induction loop) tại stop line mỗi incoming lane (throughput).
- E1 tại outgoing lane đầu tiên (dùng cho `q_out` của Max-Pressure).

### 4.3. Vehicle types

`car`, `motorcycle`, `bus`, `truck` với `vClass` tương ứng; tỷ lệ cấu hình trong scenario. Sublane model (`--lateral-resolution`) là tùy chọn qua flag, mặc định tắt (ADR-003), vì tăng thời gian chạy.

### 4.4. Demand

- Demand theo OD/route với profile thời gian dạng piecewise-linear (`vehsPerHour` theo từng interval).
- Sinh `.rou.xml` bằng script + `duarouter`, truyền `--seed`.
- Scenario bắt buộc: `normal`, `rush_hour`, `incident`, `vms_test`.

### 4.5. Scenario config

```yaml
# simulation/scenarios/rush_hour.yaml
scenario_id: rush_hour
network: grid3x3
start_clock: "2026-01-05T06:30:00+07:00"
duration_s: 7200
warmup_s: 900
step_length_s: 1.0
vehicle_mix: {car: 0.45, motorcycle: 0.40, bus: 0.05, truck: 0.10}
demand:
  profile:            # multiplier theo sim_time
    - {t: 0,    k: 0.6}
    - {t: 1800, k: 1.0}
    - {t: 3600, k: 1.4}
    - {t: 5400, k: 1.0}
    - {t: 7200, k: 0.7}
  base_flows:         # veh/h tại k = 1.0
    - {from_edge: "W_in_1", to_edge: "E_out_1", vph: 600}
incidents: []
vms: []
seeds: [1, 2, 3, 4, 5]
```

Incident:

```yaml
incidents:
  - {lane: "B1C1_0", start_s: 2400, end_s: 3600, action: close}   # setDisallowed all
```

### 4.6. Output SUMO bắt buộc

`--tripinfo-output`, `--statistic-output`, `--summary-output`, `--seed`, `--no-step-log`. Bật ghi unfinished trips nếu version hỗ trợ (kiểm chứng §0.3).

---

## 5. Observation

Mỗi `obs_interval`, cho từng `(intersection_id, approach)`:

| Field | Nguồn TraCI | Đơn vị |
|---|---|---|
| `vehicle_count` | E2 vehicle number | veh |
| `queue_veh` | E2 jam length (vehicles) | veh |
| `halting` | lane halting number | veh |
| `mean_speed` | E2/lane mean speed | m/s |
| `occupancy` | E2 occupancy | % |
| `waiting_time_s` | lane waiting time | s |
| `throughput` | E1 stop line, cộng dồn trong interval | veh |

- Dùng TraCI **subscription** cho detector/lane, không gọi getter từng biến mỗi step.
- `storage_capacity_veh = Σ lane_length / 7.5` cho mỗi intersection (dùng để chuẩn hóa congestion level).
- `congestion_level`: `LOW` nếu `queue/capacity < 0.3`, `MEDIUM` < 0.7, `HIGH` ≥ 0.7. Ngưỡng nằm trong config.

Kiểu dữ liệu:

```python
@dataclass(frozen=True, slots=True)
class ApproachObs:
    approach: str            # "N" | "S" | "E" | "W" hoặc incoming edge id
    vehicle_count: int
    queue_veh: int
    halting: int
    mean_speed: float
    occupancy: float
    waiting_time_s: float
    throughput: int

@dataclass(frozen=True, slots=True)
class IntersectionObs:
    intersection_id: str
    tls_id: str
    sim_time: float
    approaches: tuple[ApproachObs, ...]
    movement_queues: dict[tuple[str, str], tuple[int, int]]  # (in_lane, out_lane) -> (q_in, q_out)

@dataclass(frozen=True, slots=True)
class NetworkObs:
    sim_time: float
    intersections: dict[str, IntersectionObs]
```

---

## 6. Signal control

### 6.1. Interface

```python
class SignalController(Protocol):
    name: str

    def reset(self, phase_tables: dict[str, "PhaseTable"], config: "ControllerConfig") -> None: ...

    def decide(self, obs: NetworkObs) -> list["PhaseRequest"]:
        """Gọi mỗi decision_interval. Trả về green phase mong muốn cho từng TLS.
        Không được gọi TraCI."""

@dataclass(frozen=True, slots=True)
class PhaseRequest:
    tls_id: str
    green_phase: int        # index trong PhaseTable.green_phases
    reason: str             # "max_pressure", "webster_cycle", ...
```

### 6.2. PhaseManager (safety layer)

- Parse `tlLogic` từ net → `PhaseTable`: danh sách green phase (state chứa `G`/`g`, không chứa `y`), link index theo movement.
- Chuyển pha `green_i → green_j`: sinh yellow (link mất quyền đi: `G/g → y`) trong `Y = 3 s`, sau đó all-red cho các link đó trong `R = 2 s`, rồi `green_j`. Ghi bằng `setRedYellowGreenState`.
- Ràng buộc (config):
  - `min_green = 10 s`: bỏ qua request đổi pha trước khi đủ min green.
  - `max_green = 60 s`: ép chuyển sang green phase kế tiếp có demand.
  - `max_red = 120 s`: phase có demand chờ quá ngưỡng được ép phục vụ (chống starvation).
- Request bị từ chối hoặc bị override → ghi `signal_event` với `reason`.
- Invariant (test bằng hypothesis với chuỗi request ngẫu nhiên):
  1. Không bao giờ có link chuyển trực tiếp `G/g → r` hoặc `G/g → G` của pha xung đột mà không qua `y` đủ `Y`.
  2. Mọi green kéo dài trong `[min_green, max_green]` trừ khi bị ép bởi `max_red`.
  3. Không có 2 link xung đột (theo `foes` của junction) cùng `G` tại một step.

### 6.3. Controllers

| name | Mô tả | Dùng PhaseManager |
|---|---|---|
| `fixed` | Program mặc định của netconvert | Không (SUMO tự chạy) |
| `webster` | Fixed-time, cycle `C0 = (1.5L + 5) / (1 − Y)`, split green tỉ lệ critical flow ratio `y_i`; flow lấy từ demand peak của scenario | Không (sinh program `.add.xml`) |
| `actuated` | SUMO actuated (gap-based) | Không |
| `maxpressure` | Tại decision tick, nếu green hiện tại ≥ min_green: chọn phase `argmax Σ_{(l,m)∈phase} (q_l − q_m)`; tie → giữ pha hiện tại | Có |
| `rl` | Phase 5, tùy chọn | Có |

`maxpressure` là controller "SmartFlow adaptive" mặc định (ADR-004).

---

## 7. Congestion prediction

### 7.1. Bài toán

- Target: `queue_total(intersection, t + H)`, `H = 300 s` (cấu hình thêm 600, 900).
- Phân loại dẫn xuất: `congestion_level` theo ngưỡng §5 trên giá trị dự báo.

### 7.2. Feature (tính tại `t`)

- Lag của `queue_total`, `vehicle_count`, `mean_speed`, `waiting_time_s` tại `t, t−60, t−120, t−300`.
- Rolling mean/std 60 s, 300 s.
- Throughput 60 s, 300 s.
- Time of day: `sin`, `cos` của `event_time` (theo `start_clock`).
- Spatial: `queue_total` của các intersection upstream (theo graph network).
- `controller` (categorical).

### 7.3. Dữ liệu và đánh giá

- Dataset sinh từ các eval run (`obs.parquet`), trộn scenario × controller × seed. Script: `smartflow dataset build`.
- Split: GroupKFold theo `seed`; giữ 1 scenario làm hold-out test.
- Baseline: persistence (`ŷ(t+H) = y(t)`), trung bình theo time-of-day.
- Model: XGBoost regressor.
- Metric: MAE, RMSE (regression); F1 lớp `HIGH` (classification dẫn xuất). Báo cáo **theo từng controller** (có distribution shift giữa controller).
- Điều kiện chấp nhận: MAE < MAE persistence trên hold-out.
- Artifact: `models/congestion/<version>/model.json` + `metadata.json` (feature list, run_ids train, metric, git commit).

### 7.4. PredictionProvider

```python
class PredictionProvider(Protocol):
    def latest(self, intersection_id: str, sim_time: float) -> "Prediction | None": ...
```

Implement: `InProcessProvider` (eval, tính feature từ buffer trong runner), `KafkaProvider` (live).

---

## 8. VMS và rerouting

- VMS đặt tại 2–4 edge cấu hình trong scenario `vms_test`.
- Trigger: `congestion_level` (dự báo hoặc hiện tại, cấu hình) = `HIGH` tại intersection nằm trên route downstream của VMS.
- Khi active: cập nhật edge effort `cost_e = α·T_e + β·Q_e + γ·C_e` (T: travel time hiện tại, Q: queue chuẩn hóa, C: congestion prob/level), xe đi vào VMS edge có route qua edge bị ảnh hưởng sẽ reroute với xác suất `p` (compliance), mỗi xe tối đa 1 lần/VMS.
- Capacity guard: giới hạn số xe reroute/phút cho mỗi route thay thế (`max_reroute_per_min`).
- RNG của compliance dùng seed riêng dẫn xuất từ run seed (giữ determinism).
- Ghi `vms_event` (activate/deactivate, số xe reroute).
- Đánh giá: sweep `p ∈ {0, 0.2, 0.4, 0.6}` trên `vms_test`.

---

## 9. Data contracts

### 9.1. Envelope

```python
class EventEnvelope(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")
    event_id: UUID
    event_type: Literal["traffic_obs", "edge_obs", "signal_event", "vms_event",
                        "traffic_agg", "prediction", "sim_control"]
    schema_version: int = 1
    run_id: str                 # f"{scenario_id}__{controller}__s{seed}__{yyyymmddHHMMSS}"
    scenario_id: str
    controller: str
    seed: int
    sim_time: float
    event_time: datetime        # start_clock + sim_time, timezone-aware
    produced_at: datetime       # wall-clock, chỉ dùng đo latency
    payload: dict               # validate bằng model theo event_type
```

`run_id` thay cho `simulation_id` của v1: một run = 1 scenario × 1 controller × 1 seed.

### 9.2. Kafka topics

| Topic | Key | Partitions | Producer | Consumer |
|---|---|---|---|---|
| `sim.traffic.raw` | `intersection_id` | 6 | sim-runner | stream job |
| `sim.edge.raw` | `edge_id` | 6 | sim-runner | stream job |
| `sim.signal.events` | `tls_id` | 3 | sim-runner | stream job, API |
| `sim.vms.advisories` | `vms_id` | 1 | sim-runner | API |
| `analytics.traffic.agg` | `intersection_id` | 6 | stream job | prediction-service, API |
| `analytics.traffic.prediction` | `intersection_id` | 6 | prediction-service | sim-runner (live), API |
| `ops.sim.control` | `run_id` | 1 | API | sim-runner |

Serialization: JSON, validate bằng Pydantic ở producer và consumer. Topic khai báo trong `infrastructure/kafka/topics.yaml`, tạo bằng script idempotent.

### 9.3. TimescaleDB schema (phác thảo)

```sql
CREATE TABLE runs (
  run_id text PRIMARY KEY, scenario_id text, controller text, seed int,
  mode text, started_at timestamptz, finished_at timestamptz,
  status text, config jsonb
);
CREATE TABLE intersections (
  intersection_id text PRIMARY KEY, tls_id text, name text,
  lon double precision, lat double precision, storage_capacity_veh int
);
CREATE TABLE traffic_obs (
  event_time timestamptz NOT NULL, run_id text NOT NULL, intersection_id text NOT NULL,
  approach text NOT NULL, sim_time double precision, vehicle_count int, queue_veh int,
  halting int, mean_speed double precision, occupancy double precision,
  waiting_time_s double precision, throughput int,
  PRIMARY KEY (run_id, intersection_id, approach, event_time)
);
SELECT create_hypertable('traffic_obs', 'event_time');
CREATE TABLE traffic_agg (
  window_start timestamptz NOT NULL, window_s int NOT NULL, run_id text NOT NULL,
  intersection_id text NOT NULL, vehicle_count_avg double precision,
  queue_avg double precision, queue_max int, speed_avg double precision,
  throughput_sum int, congestion_level text,
  PRIMARY KEY (run_id, intersection_id, window_s, window_start)
);
SELECT create_hypertable('traffic_agg', 'window_start');
-- signal_events, predictions, vms_events, run_metrics(run_id, metric, value)
```

Sink dùng `INSERT ... ON CONFLICT (...) DO UPDATE` (idempotent khi replay/at-least-once). Migration bằng file SQL đánh số trong `storage/migrations/`.

---

## 10. Stream processing

- **ADR-001 (chưa chốt)**: Spark Structured Streaming hoặc Apache Flink. Phase 1 không phụ thuộc quyết định này.
- Yêu cầu chung cho engine:
  - Event-time windows theo `event_time`, watermark 30 s.
  - Tumbling 10 s, sliding 60 s / slide 10 s, tumbling 300 s.
  - Sink TimescaleDB idempotent + publish `analytics.traffic.agg`.
  - Checkpoint vào volume.
- Benchmark (bắt buộc, không claim "Big Data scale" ngoài số đo):
  - `smartflow replay --run-id <id> --speedup 50 --clone-intersections 100` đọc `obs.parquet`, nhân bản intersection id ảo, publish vào Kafka.
  - Đo: events/s, p50/p95 latency `sink_time − produced_at`, consumer lag theo thời gian.
  - Kết quả vào `docs/benchmarks.md` kèm cấu hình máy.

---

## 11. Tech stack và repository

### 11.1. Stack

| Layer | Công nghệ |
|---|---|
| Language | Python ≥ 3.11, `uv` (workspace + lockfile) |
| Simulation | SUMO (TraCI, libsumo, sumolib) |
| Config / schema | Pydantic v2, pydantic-settings, YAML |
| CLI | Typer |
| Data | polars hoặc pandas, pyarrow (Parquet) |
| ML | xgboost, scikit-learn |
| Messaging | Kafka (KRaft, single broker), `confluent-kafka` |
| Stream | theo ADR-001 |
| Storage | PostgreSQL + TimescaleDB, `psycopg` v3 |
| API | FastAPI, uvicorn, WebSocket |
| Frontend | React + Vite + TypeScript, maplibre-gl, deck.gl, ECharts |
| Quality | ruff, mypy (strict cho `smartflow/control`, `smartflow/schemas`), pytest, hypothesis |
| Logging | structlog JSON, mọi log có `run_id` |
| Infra | Docker Compose với profile `core` (kafka, timescale), `stream`, `app` |

### 11.2. Cấu trúc repo

```
smartflow/
├── CLAUDE.md                    # trỏ tới docs/SPEC.md, quy tắc §0
├── pyproject.toml / uv.lock
├── Makefile
├── docs/
│   ├── SPEC.md                  # file này
│   ├── adr/
│   ├── versions.md
│   └── benchmarks.md
├── infrastructure/
│   ├── docker-compose.yml
│   └── kafka/topics.yaml
├── simulation/
│   ├── networks/<name>/         # *.net.xml, detectors.add.xml, build log
│   ├── scenarios/*.yaml
│   └── tools/                   # build_network.py, gen_detectors.py, gen_routes.py
├── src/smartflow/
│   ├── schemas/                 # Pydantic event + config models
│   ├── sim/                     # runner.py, observer.py, scenario.py, incidents.py
│   ├── control/                 # phase_table.py, phase_manager.py, controllers/*.py
│   ├── prediction/              # features.py, dataset.py, train.py, provider.py
│   ├── vms/                     # vms.py, routing_cost.py
│   ├── messaging/               # producer.py, consumer.py, topics.py
│   ├── stream/                  # job theo ADR-001
│   ├── storage/                 # migrations/, repository.py
│   ├── eval/                    # metrics.py (parse tripinfo), stats.py, report.py
│   ├── api/                     # FastAPI app, routers, ws
│   └── cli.py
├── frontend/
├── tests/
│   ├── unit/
│   ├── property/                # hypothesis cho PhaseManager
│   └── integration/             # chạy SUMO ngắn (≤ 300 s sim)
└── data/                        # gitignored: runs/, datasets/, models/
```

### 11.3. Make targets

```
make check        # ruff + mypy + pytest unit/property
make test-int     # integration test với SUMO
make net          # build networks
make eval         # eval mặc định (rush_hour, 4 controllers, 5 seeds)
make up           # docker compose --profile core up -d
make down-dry     # docker compose --dry-run down -v
```

### 11.4. CLI

```
smartflow net build --network grid3x3
smartflow run --scenario rush_hour --controller maxpressure --seed 1 [--mode eval|live] [--rtf 10] [--publish]
smartflow eval --scenario rush_hour --controllers fixed,webster,actuated,maxpressure --seeds 1-5 [--jobs 4]
smartflow dataset build --runs 'data/runs/*'
smartflow train --target queue_total --horizon 300
smartflow replay --run-id <id> --speedup 50 --clone-intersections 100
```

---

## 12. Phases và acceptance criteria

### Phase 0 — Scaffold

- uv project, package `smartflow`, Typer CLI rỗng, ruff/mypy/pytest, CI (GitHub Actions) chạy `make check`.
- `CLAUDE.md` với quy tắc §0.
- **AC**: `make check` pass trên CI.

### Phase 1a — Sim + control + eval harness (không Kafka)

- `grid3x3`, detectors, scenarios `normal`, `rush_hour`, `incident`.
- `sim-runner` mode `eval`, Observer, PhaseManager, controllers `fixed`, `webster`, `actuated`, `maxpressure`.
- Parse tripinfo/statistics → metrics §13, report Markdown + CSV.
- **AC**:
  1. `smartflow eval --scenario rush_hour --controllers fixed,webster,actuated,maxpressure --seeds 1-5` sinh `reports/<ts>/summary.csv` và `summary.md` (mean ± 95% CI, paired diff so với `webster`).
  2. Chạy lại cùng scenario/controller/seed → SHA-256 của `tripinfo.xml` trùng nhau.
  3. Property test PhaseManager pass ≥ 1000 example.
  4. Report có teleports và mean departDelay cho mọi run.

### Phase 1b — OSM network

- Import khu vực theo ADR-002, cleanup, 4–9 nút có đèn.
- **AC**: `normal` chạy 3600 s sim, teleports < 1% số xe; network render đúng trên map (lon/lat).

### Phase 2 — Streaming pipeline

- Docker Compose `core` + `stream`, topics, producer trong runner (`--publish`), stream job theo ADR-001, migrations, sink idempotent, `replay` benchmark.
- **AC**:
  1. Run live 1800 s sim với `rtf=10`: `traffic_agg` (window 60 s) khớp aggregation tính offline từ `obs.parquet` (sai lệch ≤ 1%).
  2. Replay cùng run 2 lần không tạo dòng trùng.
  3. `docs/benchmarks.md` có throughput, p50/p95 latency, consumer lag.

### Phase 3 — Prediction + VMS

- Dataset build, train, artifact, `InProcessProvider`, `prediction-service` (Kafka), VMS.
- **AC**:
  1. MAE model < MAE persistence trên hold-out scenario, báo cáo theo controller.
  2. `smartflow eval --scenario vms_test --controllers maxpressure --vms-p 0,0.2,0.4,0.6 --seeds 1-5` sinh report so sánh.

### Phase 4 — API + dashboard

- Endpoints:

| Method | Path | Mô tả |
|---|---|---|
| GET | `/network` | GeoJSON edges + intersections |
| GET | `/runs`, `/runs/{run_id}` | danh sách / chi tiết run |
| POST | `/runs` | start live run `{scenario, controller, seed, rtf}` |
| POST | `/runs/{run_id}/control` | `pause`, `resume`, `set_controller`, `trigger_incident`, `set_vms_p` |
| GET | `/runs/{run_id}/metrics` | time series từ Timescale |
| GET | `/runs/{run_id}/predictions` | prediction mới nhất |
| GET | `/compare?run_ids=...` | metrics tổng hợp nhiều run |
| WS | `/ws/runs/{run_id}` | state 1 Hz: edge speed ratio, TLS state, intersection KPIs |

- 4 màn hình: City Overview, Intersection Detail, Prediction & VMS, Scenario Comparison.
- WebSocket gửi edge-level + intersection-level, không gửi từng xe (tùy chọn sample ≤ 500 xe).
- **AC**: start run từ UI; map cập nhật với độ trễ wall-clock ≤ 2 s; đổi controller và trigger incident khi đang chạy; trang Comparison đọc `run_metrics` của Phase 1/3.

### Phase 5 — Tùy chọn

RL (sumo-rl, PPO/DQN) dùng cùng PhaseManager; YOLO; Grafana cho Kafka/stream metrics.

---

## 13. Evaluation protocol

| Metric | Nguồn | Tốt hơn khi |
|---|---|---|
| Mean waiting time / trip | tripinfo `waitingTime` | thấp |
| Mean time loss / trip | tripinfo `timeLoss` | thấp |
| Mean travel time | tripinfo `duration` | thấp |
| Throughput | số trip arrived trong cửa sổ đo | cao |
| Mean depart delay | tripinfo `departDelay` | thấp |
| Teleports | statistic-output | thấp |
| Mean queue (veh) | `obs.parquet` | thấp |
| Prediction MAE | §7 | thấp |

Quy tắc:

- Chỉ tính trip có `depart ≥ warmup`.
- So sánh **paired** cùng seed giữa controller. Báo cáo cuối dùng N = 10 seeds.
- Báo cáo mean, 95% CI (bootstrap), paired difference, Wilcoxon signed-rank.
- Run có teleports > 1% số xe đánh dấu `invalid`, không đưa vào so sánh nhưng vẫn hiển thị trong report.
- `Improvement(%) = (baseline − candidate) / baseline × 100` cho metric "thấp tốt hơn"; đảo dấu cho throughput.
- Báo cáo cả kết quả không cải thiện.

---

## 14. Non-functional requirements

| NFR | Yêu cầu kiểm chứng được |
|---|---|
| Determinism | AC 1a.2 |
| Safety | Invariant §6.2, property test |
| Idempotency | AC 2.2 |
| Observability | Log JSON có `run_id`, `sim_time`; mỗi service có `/health` |
| Reproducibility | `run.json` lưu config đầy đủ, git commit, version SUMO |
| Config | Mọi ngưỡng (min/max green, Y, R, congestion threshold, α/β/γ, p) nằm trong YAML, không hard-code |
| Resource | [Inference] profile `core + stream + app` nhắm máy dev 16 GB RAM; đo thực tế ghi vào `docs/benchmarks.md` |

---

## 15. Quyết định mở (cần nhóm chốt trước phase liên quan)

| ADR | Câu hỏi | Chặn phase |
|---|---|---|
| 001 | Stream engine: Spark Structured Streaming hay Flink (theo đề cương môn đã nộp) | 2 |
| 002 | Khu vực OSM (bbox) | 1b |
| 003 | Tỷ lệ xe máy và bật sublane model hay không | 1a (mix), 1b (sublane) |
| 004 | Controller adaptive chính (đề xuất `maxpressure`) | 1a |

---

## 16. Definition of Done

- [ ] Phase 0–4 đạt toàn bộ AC.
- [ ] Report so sánh `fixed`, `webster`, `actuated`, `maxpressure` với N = 10 seeds trên `rush_hour` và `incident`.
- [ ] Prediction tốt hơn persistence trên hold-out.
- [ ] Report VMS sweep `p`.
- [ ] Benchmark pipeline trong `docs/benchmarks.md`.
- [ ] Dashboard 4 màn hình chạy với live run.
- [ ] `docs/adr/` có ADR 001–004.