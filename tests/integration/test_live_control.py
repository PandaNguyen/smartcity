"""Lệnh operator trên SUMO thật (không Kafka): đổi controller, incident, pause/resume (ADR-010)."""

import json
from pathlib import Path

import pytest

from smartflow.schemas.events import SimControlPayload
from smartflow.sim.live import ListControlSource
from smartflow.sim.runner import run
from smartflow.sim.scenario import load_scenario

pytestmark = pytest.mark.integration


def test_scripted_commands_switch_controllers(tmp_path: Path) -> None:
    cfg = load_scenario("rush_hour", {"duration_s": 300, "warmup_s": 60})
    script = {
        20: [SimControlPayload(command="set_controller", controller="webster")],
        90: [SimControlPayload(command="trigger_incident", lane="B1C1_0", duration_s=60)],
        120: [SimControlPayload(command="set_controller", controller="maxpressure")],
        200: [
            SimControlPayload(command="set_controller", controller="actuated"),
            SimControlPayload(command="trigger_incident", lane="nope_0", duration_s=10),
            SimControlPayload(command="set_vms_p", vms_p=0.5),
        ],
    }
    r = run(cfg, "fixed", 1, out_root=tmp_path, control_source=ListControlSource(script))
    meta = json.loads((r.run_dir / "run.json").read_text(encoding="utf-8"))
    assert set(meta["controller_final"].values()) == {"actuated"}
    status = [(e["command"], e["status"]) for e in meta["control_log"]]
    assert status == [
        ("set_controller", "applied"),
        ("trigger_incident", "applied"),
        ("set_controller", "applied"),
        ("set_controller", "applied"),
        ("trigger_incident", "rejected"),  # lane không tồn tại
        ("set_vms_p", "rejected"),  # rush_hour không có VMS
    ]
    assert [i["action"] for i in meta["incidents"]] == ["close", "reopen"]
    assert r.metrics["teleports"] / max(1, r.metrics["inserted"]) < 0.01
