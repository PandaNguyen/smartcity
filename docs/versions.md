# Versions

Ghi version thực tế đo trên máy (SPEC §0.3). Cập nhật khi cài thêm thành phần.

## Máy dev (đo 2026-11-26)

| Thành phần | Version | Lệnh kiểm tra |
|---|---|---|
| OS | Windows 11 Pro 10.0.26200 | — |
| Python | 3.11.8 | `python --version` |
| uv | 0.9.30 | `uv --version` |
| git | 2.46.0.windows.1 | `git --version` |
| SUMO | 1.28.0 (PyPI `eclipse-sumo`, cài trong `.venv`) | `uv run sumo --version` |
| traci / sumolib / libsumo | 1.28.0 (PyPI, pin `==` trong `pyproject.toml`) | `uv run python -c "import traci; print(traci.__file__)"` |
| Docker / Compose | 29.9.2 / v5.6.1 (VM 8 CPU, ~15.5 GB) | `docker version`, `docker compose version` |
| Kafka | `apache/kafka:3.9.2` (KRaft, 1 broker) | image tag trong `infrastructure/docker-compose.yml` |
| Stream engine | Flink `flink:1.19.3-scala_2.12-java17` + kafka connector 3.3.0-1.19, jdbc 3.2.0-1.19, pgjdbc 42.7.4 (ADR-001) | `infrastructure/flink/Dockerfile` |
| TimescaleDB | `timescale/timescaledb:2.31.2-pg16` | image tag |
| Node / npm | v22.16.0 / 11.5.2 | `node --version`, `npm --version` |

## SUMO — kết quả kiểm chứng §0.3 (2026-11-26)

- `SUMO_HOME` không cần set biến môi trường: lấy từ `import sumo; sumo.SUMO_HOME`
  (= `.venv/Lib/site-packages/sumo`). Binary `sumo`, `sumo-gui`, `netgenerate`, `netconvert`,
  `duarouter`, `netedit` có trong `.venv/Scripts`.
- `traci.lanearea.getJamLengthVehicle(detID) -> int` tồn tại.
- `$SUMO_HOME/tools` có `randomTrips.py`, `routeSampler.py`, `tlsCycleAdaptation.py`,
  `tlsCoordinator.py`, thư mục `tls/`, `route/`.
- `--tripinfo-output.write-unfinished` được hỗ trợ.
- `netgenerate --grid --grid.number=3 --tls.guess` chỉ sinh 5 TLS (4 nút góc chỉ có 2 nhánh).
- `tripinfo.xml` của 2 lần chạy cùng seed **khác byte** ở comment header
  (timestamp `generated on ...` và đường dẫn output); phần dữ liệu trùng.

## Python packages

Pin chính xác trong `uv.lock`. Resolve lần đầu: ruff 0.17.6, mypy 2.4.1, pytest 9.2.0,
hypothesis 6.170.17, typer 0.29.2, pydantic 2.14.4, polars 2.2.0, pyyaml 6.0.4, structlog 26.1.0,
confluent-kafka 2.16.2, psycopg 3.3.9 (+ psycopg-binary).

Ghi chú: `psycopg` kéo theo `tzdata` 2026.6 trên Windows (dependency gián tiếp), nên polars đổi cột datetime
tz-aware sang `datetime` Python được.

### Phase 3 (2026-11-26)

Thêm `xgboost>=3.0`, `scikit-learn>=1.5` (§11.1). Cài trên Python 3.11.8: xgboost 3.2.0, scikit-learn 1.9.1,
numpy 2.4.6, scipy 1.17.1 (`uv.lock` có thêm nhánh version khác theo marker Python, không dùng trên máy dev).

API TraCI dùng cho VMS (kiểm chứng `inspect.signature`, traci + libsumo 1.28.0):
`edge.setEffort(edgeID, effort, begin=None, end=None)`, `edge.getTraveltime(edgeID)`,
`edge.getLastStepVehicleIDs(edgeID)`, `vehicle.rerouteEffort(vehID)`, `vehicle.getRoute(vehID)`,
`vehicle.getRouteIndex(vehID)`, `vehicle.setRoute(vehID, edgeList)`.
`--ignore-route-errors true` được SUMO 1.28.0 nhận (ADR-009).

### Phase 4 (2026-11-26)

Python: `fastapi[standard]>=0.115` → fastapi 0.165.0, uvicorn 0.54.0, websockets 17.4, httpx 0.28.1.
Frontend (pin chính xác trong `frontend/package.json` + `package-lock.json`, ngày phát hành kiểm bằng
`npm view <pkg> time`): react / react-dom 18.3.1 (2024-04-26), vite 5.4.11 (2024-11-11),
@vitejs/plugin-react 4.3.4, typescript 5.6.3, maplibre-gl 4.7.1 (2024-09-23), @deck.gl/{core,layers,mapbox}
9.0.38 (2024-12-11), echarts 5.5.1 (2024-06-27), @types/react 18.3.12, @types/react-dom 18.3.1.

API TraCI dùng cho đổi controller (kiểm chứng traci + libsumo 1.28.0): `trafficlight.getAllProgramLogics`,
`getProgram`, `setProgram`, `setPhase`, `getPhase`, `getRedYellowGreenState`, `setRedYellowGreenState`.
Program nạp cuối từ additional thành active; `setRedYellowGreenState` → program `online`.
