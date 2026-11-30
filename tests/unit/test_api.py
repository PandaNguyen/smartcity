from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from smartflow.api import app as app_module
from smartflow.api import queries
from smartflow.api.app import ApiDeps, create_app
from smartflow.api.live import LiveState
from smartflow.api.runs import RunManager
from smartflow.schemas.config import CongestionThresholds
from smartflow.schemas.events import EventEnvelope


class FakeProc:
    def __init__(self) -> None:
        self.code: int | None = None
        self.pid = 1234

    def poll(self) -> int | None:
        return self.code

    def terminate(self) -> None:
        self.code = -15

    def wait(self, timeout: float | None = None) -> int:
        return self.code or 0

    def kill(self) -> None:
        self.code = -9


@pytest.fixture
def env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Any:
    spawned: list[list[str]] = []

    def fake_spawn(self: RunManager, args: list[str], log_path: Path) -> Any:
        spawned.append(args)
        return FakeProc(), open(log_path.parent / "x.log", "ab")

    monkeypatch.setattr(RunManager, "_spawn", fake_spawn)
    (tmp_path / "logs").mkdir()
    runs = RunManager(tmp_path / "logs", start_prediction_service=False)
    sent: list[tuple[str, EventEnvelope]] = []
    state = LiveState(CongestionThresholds(medium=0.3, high=0.7))
    deps = ApiDeps(
        "postgresql://unused",
        state,
        runs,
        lambda run_id, e: sent.append((run_id, e)),
        ws_interval_s=0.01,
    )
    db_runs = [
        {
            "run_id": "rush_hour__fixed__s1__x",
            "scenario_id": "rush_hour",
            "controller": "fixed",
            "seed": 1,
            "mode": "eval",
            "started_at": datetime(2026, 1, 1, tzinfo=UTC),
            "finished_at": None,
            "status": "ok",
            "has_metrics": True,
            "valid": True,
        }
    ]
    monkeypatch.setattr(queries, "list_runs", lambda db, limit=500: [dict(r) for r in db_runs])
    monkeypatch.setattr(
        queries,
        "run_metrics",
        lambda db, ids: {i: {"mean_waiting_time_s": 50.0} for i in ids if i.endswith("x")},
    )
    client = TestClient(create_app(deps, static_dir=tmp_path / "no_frontend"))
    return client, spawned, sent, state


def test_start_run_conflict_and_listing(env: Any) -> None:
    client, spawned, _, _ = env
    r = client.post("/runs", json={"scenario": "rush_hour", "controller": "maxpressure", "rtf": 10})
    assert r.status_code == 201, r.text
    run_id = r.json()["run_id"]
    assert run_id.startswith("rush_hour__maxpressure__s1__")
    args = spawned[0]
    assert args[:2] == ["run", "--scenario"] and "--run-id" in args and "live" in args
    again = client.post("/runs", json={"scenario": "rush_hour", "controller": "fixed"})
    assert again.status_code == 409
    listing = client.get("/runs").json()
    assert listing[0]["run_id"] == run_id and listing[0]["process"] == "running"


def test_start_run_validation(env: Any) -> None:
    client, *_ = env
    assert client.post("/runs", json={"scenario": "nope", "controller": "fixed"}).status_code == 422
    assert (
        client.post("/runs", json={"scenario": "rush_hour", "controller": "x"}).status_code == 422
    )
    r = client.post("/runs", json={"scenario": "rush_hour", "controller": "fixed", "vms_p": 0.2})
    assert r.status_code == 422  # rush_hour không có VMS
    r = client.post("/runs", json={"scenario": "rush_hour", "controller": "fixed", "rtf": 50})
    assert r.status_code == 422  # §3.2: rtf 1–20
    r = client.post(
        "/runs", json={"scenario": "rush_hour", "controller": "fixed", "duration_s": 600}
    )
    assert r.status_code == 422 and "warmup" in r.json()["detail"]  # warm-up 900 s


def test_control_publishes_sim_control(env: Any) -> None:
    client, _, sent, _ = env
    run_id = client.post("/runs", json={"scenario": "vms_test", "controller": "fixed"}).json()[
        "run_id"
    ]
    r = client.post(
        f"/runs/{run_id}/control", json={"command": "set_controller", "controller": "webster"}
    )
    assert r.status_code == 202
    key, envelope = sent[-1]
    assert key == run_id and envelope.event_type == "sim_control"
    assert envelope.payload == {"command": "set_controller", "controller": "webster"}
    bad = client.post(f"/runs/{run_id}/control", json={"command": "set_controller"})
    assert bad.status_code == 422
    assert client.post("/runs/other/control", json={"command": "pause"}).status_code == 404


def test_compare_and_scenarios(env: Any) -> None:
    client, *_ = env
    rows = client.get("/compare", params={"run_ids": "rush_hour__fixed__s1__x,missing"}).json()
    assert rows[0]["metrics"] == {"mean_waiting_time_s": 50.0} and rows[0]["controller"] == "fixed"
    assert rows[1]["metrics"] == {}
    names = {s["scenario"]: s for s in client.get("/scenarios").json()}
    assert names["vms_test"]["vms"] == ["VMS_W1", "VMS_N1"]


def test_websocket_streams_snapshot(env: Any) -> None:
    client, _, _, state = env
    state.handle(
        EventEnvelope.model_validate(
            {
                "event_id": "00000000-0000-0000-0000-000000000004",
                "event_type": "traffic_obs",
                "run_id": "r1",
                "scenario_id": "rush_hour",
                "controller": "fixed",
                "seed": 1,
                "sim_time": 5.0,
                "event_time": datetime(2026, 1, 5, tzinfo=UTC),
                "produced_at": datetime.now(UTC),
                "payload": {
                    "intersection_id": "B1",
                    "tls_id": "B1",
                    "approach": "a",
                    "vehicle_count": 1,
                    "queue_veh": 1,
                    "halting": 1,
                    "mean_speed": 1.0,
                    "occupancy": 1.0,
                    "waiting_time_s": 1.0,
                    "throughput": 0,
                    "storage_capacity_veh": 10,
                },
            }
        )
    )
    with client.websocket_connect("/ws/runs/r1") as ws:
        msg = ws.receive_json()
        assert msg["run_id"] == "r1" and msg["sim_time"] == 5.0
        assert msg["intersections"][0]["id"] == "B1" and msg["latency_s"] < 5
    with client.websocket_connect("/ws/runs/unknown") as ws:
        assert ws.receive_json() == {"run_id": "unknown", "waiting": True}


def test_network_geojson_has_tls_ids(env: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    client, *_ = env
    fc = client.get("/network", params={"network": "grid3x3"}).json()
    inters = [f for f in fc["features"] if f["properties"]["kind"] == "intersection"]
    assert len(inters) == 9 and all(f["properties"]["tls_id"] for f in inters)
    assert fc["synthetic"] is True  # grid3x3: netgenerate + projection giả
    assert len(fc["tls_links"]["B1"]) == 16 and "A1B1" in fc["tls_links"]["B1"]
    lon, lat = inters[0]["geometry"]["coordinates"]
    assert 105 < lon < 107 and 20 < lat < 22  # projection giả quanh Hà Nội (ADR-005)
    assert client.get("/network", params={"network": "nope"}).status_code == 404


def test_app_module_exposes_factory() -> None:
    assert callable(app_module.default_deps)


def test_osm_network_is_not_synthetic() -> None:
    from smartflow.api.app import is_synthetic
    from smartflow.paths import networks_dir

    assert is_synthetic(networks_dir() / "grid3x3") is True
    assert is_synthetic(networks_dir() / "osm_badinh") is False


def test_affine_geo_fit_is_exact_on_reference_points() -> None:
    from smartflow.sim.vehicles import Affine

    pts = [(0.0, 0.0, 105.0, 21.0), (100.0, 0.0, 105.001, 21.0), (0.0, 100.0, 105.0, 21.0009)]
    f = Affine.fit(pts)
    for x, y, lon, lat in pts:
        assert f(x, y) == pytest.approx((lon, lat), abs=1e-12)
    assert f(50, 50) == pytest.approx((105.0005, 21.00045))


def test_live_state_keeps_latest_vehicle_sample() -> None:
    from smartflow.api.live import LiveState
    from smartflow.schemas.config import CongestionThresholds

    st = LiveState(CongestionThresholds(medium=0.3, high=0.7))

    def env(t: float, n: int) -> EventEnvelope:
        return EventEnvelope.model_validate(
            {
                "event_id": "00000000-0000-0000-0000-000000000005",
                "event_type": "vehicle_sample",
                "run_id": "r",
                "scenario_id": "s",
                "controller": "fixed",
                "seed": 1,
                "sim_time": t,
                "event_time": datetime(2026, 1, 5, tzinfo=UTC),
                "produced_at": datetime(2026, 1, 5, tzinfo=UTC),
                "payload": {
                    "total": n,
                    "vehicles": [
                        {
                            "id": f"v{i}",
                            "lon": 105.0,
                            "lat": 21.0,
                            "angle": 90.0,
                            "speed": 5.0,
                            "type": "car",
                            "edge": "e",
                        }
                        for i in range(n)
                    ],
                },
            }
        )

    st.handle(env(10, 3))
    st.handle(env(5, 1))  # đến muộn: bỏ
    snap = st.snapshot("r")
    assert snap is not None and snap["vehicle_total"] == 3 and len(snap["vehicles"]) == 3
