import xml.etree.ElementTree as ET
from pathlib import Path

import pytest
from pydantic import ValidationError

from smartflow.schemas.config import ProfilePoint
from smartflow.sim.demand import intervals, mean_k, peak_k, profile_k, write_flows
from smartflow.sim.scenario import deep_merge, load_scenario

PROFILE = (ProfilePoint(t=0, k=0.6), ProfilePoint(t=1800, k=1.0), ProfilePoint(t=3600, k=1.4))


def test_profile_interpolation_and_clamping() -> None:
    assert profile_k(PROFILE, 0) == 0.6
    assert profile_k(PROFILE, 900) == pytest.approx(0.8)
    assert profile_k(PROFILE, 9999) == 1.4


def test_mean_k_is_exact_over_breakpoints() -> None:
    assert mean_k(PROFILE, 0, 1800) == pytest.approx(0.8)
    # k(1500) = 0.9333, k(1800) = 1.0, k(2100) = 1.0667 → diện tích 290 + 310 = 600 trên 600 s.
    assert mean_k(PROFILE, 1500, 2100) == pytest.approx(1.0)


def test_peak_k() -> None:
    assert peak_k(PROFILE, 2700) == pytest.approx(1.2)
    assert peak_k(PROFILE, 7200) == pytest.approx(1.4)


def test_intervals_cover_duration() -> None:
    assert intervals(700, 300) == [(0, 300), (300, 600), (600, 700)]


@pytest.mark.parametrize("name", ["normal", "rush_hour", "incident"])
def test_required_scenarios_load(name: str) -> None:
    cfg = load_scenario(name)
    assert cfg.scenario_id == name
    assert cfg.network == "grid3x3"
    assert cfg.control.timing.min_green_s == 10
    assert cfg.start_clock.utcoffset() is not None


def test_incident_scenario_closes_lane() -> None:
    cfg = load_scenario("incident")
    assert [(i.lane, i.start_s, i.end_s) for i in cfg.incidents] == [("B1C1_0", 2400, 3600)]


def test_overrides_and_validation() -> None:
    assert load_scenario("normal", {"duration_s": 600, "warmup_s": 60}).duration_s == 600
    with pytest.raises(ValidationError):
        load_scenario("normal", {"warmup_s": 99999})
    with pytest.raises(ValidationError):
        load_scenario("normal", {"vehicle_mix": {"car": 0.5}})


def test_deep_merge() -> None:
    assert deep_merge({"a": {"b": 1, "c": 2}}, {"a": {"c": 3}}) == {"a": {"b": 1, "c": 3}}


def test_write_flows_probabilities(tmp_path: Path) -> None:
    cfg = load_scenario("rush_hour", {"duration_s": 600, "warmup_s": 0})
    path = tmp_path / "flows.xml"
    n = write_flows(cfg, path)
    root = ET.parse(path).getroot()
    flows = root.findall("flow")
    assert n == len(flows) == len(cfg.demand.base_flows) * 2
    first = next(f for f in flows if f.get("id") == "f0_0")
    expected = cfg.demand.base_flows[0].vph * mean_k(cfg.demand.profile, 0, 300) / 3600
    assert float(first.get("probability", "0")) == pytest.approx(expected, abs=1e-6)
    begins = [float(f.get("begin", "0")) for f in flows]
    assert begins == sorted(begins)
    shares = {v.get("id"): float(v.get("probability", "0")) for v in root.iter("vType")}
    assert shares == cfg.vehicle_mix
