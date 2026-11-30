# SmartFlow

Spec đầy đủ: [docs/SPEC.md](docs/SPEC.md). Đọc §0 và phase hiện tại ở §12 trước khi làm.

## Quy trình (SPEC §0.1)

- Làm **đúng một phase mỗi lần**. Cuối phase: chạy lệnh acceptance, báo cáo kết quả thực tế, **dừng chờ review**.
- Không implement tính năng của phase sau. Không thêm dependency ngoài SPEC §11 khi chưa hỏi.
- Spec mơ hồ hoặc mâu thuẫn: **hỏi**, không tự đoán. Quyết định đã chốt ghi vào `docs/adr/NNN-<slug>.md`.
- Mỗi module có unit test. `PhaseManager` bắt buộc có property-based test (hypothesis).
- Không ghi số liệu kết quả vào docs/README nếu không sinh ra từ lệnh eval thực tế.

## Lệnh nguy hiểm — luôn dry-run trước (SPEC §0.2)

| Thao tác | Dry-run trước | Chạy thật |
|---|---|---|
| Xóa file | `find <path> -name '<pattern>' -print` | `find ... -delete` / `rm` |
| Đồng bộ thư mục | `rsync -avn --delete src/ dst/` | bỏ `-n` |
| Xóa container + volume | `docker compose --dry-run down -v` | `docker compose down -v` |
| Dọn git | `git clean -nd` | `git clean -fd` |
| Make target có xóa | `make -n <target>` | `make <target>` |
| Cài package hệ thống | `apt-get install -s <pkg>` | `sudo apt-get install <pkg>` |
| Xóa Kafka topic / drop table | in lệnh ra, **hỏi xác nhận** | — |

## Kiểm chứng API trước khi dùng (SPEC §0.3)

```bash
sumo --version                                   # ghi vào docs/versions.md
python -c "import traci, sumolib; print(traci.__file__)"
python -c "import traci; help(traci.lanearea.getJamLengthVehicle)"
ls "$SUMO_HOME/tools" | grep -i -E 'tls|random|route'
```

Ghi version thực tế vào `docs/versions.md`. Pin version chính xác (`uv.lock`, `package-lock.json`, image tag Docker — không dùng `latest`).

## Lệnh thường dùng

```bash
uv sync          # cài dependency theo uv.lock (gồm SUMO 1.28.0 từ PyPI, không cần SUMO_HOME)
make check       # ruff + mypy + pytest unit/property
make test-int    # integration test chạy SUMO thật (≤ 300 s sim)
make fmt         # ruff format + autofix
make net         # build simulation/networks/grid3x3 (idempotent)
make eval        # rush_hour × 4 controllers × seeds 1-5 → reports/<ts>/
uv run smartflow run --scenario rush_hour --controller maxpressure --seed 1 [--duration 600]
uv run smartflow net geojson --network osm_badinh          # lon/lat qua convertGeo của SUMO
uv run python simulation/tools/preview_network.py osm_badinh  # preview.html (Leaflet)
```

### Phase 2 — stack (Kafka 19092, TimescaleDB 15432, Flink UI 18081)

```bash
make init-stack   # core up + tạo topic + migrate DB (idempotent)
make stream-up    # build image Flink + jobmanager/taskmanager
uv run smartflow run --scenario rush_hour --controller maxpressure --duration 1800 --mode live --rtf 10
uv run smartflow stream verify --run-id <id> --window 60      # AC 2.1
uv run smartflow replay --run-id <id> --speedup 50            # mỗi lần publish = 1 job Flink (ADR-008)
uv run smartflow bench --run-id <id> --speedup 50 --clone-intersections 100 --max-sim-seconds 300
uv run smartflow stream jobs | stream cancel --job-id <jid>
make down-dry     # chỉ in; xóa container+volume thật cần chạy tay sau khi xem
```

### Phase 3 — prediction + VMS (ADR-009)

```bash
make dataset      # eval normal/rush_hour/incident × 4 controllers × seeds 1-5, rồi dataset build
uv run smartflow dataset build --runs 'data/runs/*'           # → data/datasets/<ts>/dataset.parquet
uv run smartflow train --target queue_total --horizon 300      # AC 3.1 → reports/prediction/<version>/
uv run smartflow eval --scenario vms_test --controllers maxpressure --vms-p 0,0.2,0.4,0.6 --seeds 1-5 --jobs 4
uv run smartflow predict serve [--run-id <id>] [--idle-exit-s 60]   # agg 10 s → analytics.traffic.prediction
```

### Phase 4 — API + dashboard (ADR-010)

```bash
make frontend                 # npm ci + build → frontend/dist (FastAPI serve ở /)
uv run smartflow db import-runs   # nạp run.json/metrics.json của data/runs vào runs + run_metrics
uv run smartflow api --port 8000  # http://127.0.0.1:8000 (UI) ; cần make init-stack + make stream-up
cd frontend && npm run dev        # dev UI http://localhost:5173 (proxy → API 8000)
# Bản đồ khớp thực tế: dùng scenario *_osm (osm_badinh); grid3x3 là mạng tổng hợp (basemap tắt).
# Tab "3D Simulation": xe 3D cần run live/publish (topic sim.vehicle.raw, `make init-stack` tạo topic).
```

### Dữ liệu thật — adapter camera/GPS (ADR-014, chỉ analytics path)

```bash
uv run smartflow ingest --site osm_badinh --camera <csv> --gps <csv> --dry-run   # đọc + kiểm tra, không gửi Kafka
uv run smartflow ingest --site osm_badinh --camera <csv> --gps <csv> --speedup 60 # run mode=real, 1 job Flink
uv run python simulation/tools/gen_ingest_sample.py   # dữ liệu mẫu TỔNG HỢP → simulation/ingest/osm_badinh/sample/
```

Quyết định đã chốt: `docs/adr/` (001 Flink, 002 khu vực OSM, 003 vehicle mix, 004 maxpressure,
005 chi tiết Phase 1a, 006 demand OSM, 007 pipeline Phase 2, 008 mỗi run một job Flink,
009 Phase 3: capacity theo E2, feature agg 10 s, hold-out incident, VMS, ignore-route-errors,
010 Phase 4: API spawn run live, WS từ Kafka raw + tls_state, đổi controller tại pha xanh,
011 scenario rush/incident/vms_test _osm + model chung grid+OSM, 012 mô phỏng 3D: sim.vehicle.raw ≤ 500 xe,
013 VMS trigger either, 014 adapter dữ liệu thật: envelope `source` sim|real, run mode=real).

## Quy ước code

- Python ≥ 3.11, layout `src/smartflow/`.
- mypy strict cho `smartflow.control` và `smartflow.schemas` (cấu hình trong `pyproject.toml`).
- Test: `tests/unit/`, `tests/property/` (hypothesis), `tests/integration/` (SUMO, ≤ 300 s sim).
