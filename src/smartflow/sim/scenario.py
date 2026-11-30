"""Load scenario YAML merged over `simulation/config/defaults.yaml`."""

from pathlib import Path
from typing import Any

import yaml

from smartflow.paths import config_dir, scenarios_dir
from smartflow.schemas.config import ScenarioConfig


def deep_merge(base: dict[str, Any], override: dict[str, Any]) -> dict[str, Any]:
    out = dict(base)
    for key, value in override.items():
        if isinstance(value, dict) and isinstance(out.get(key), dict):
            out[key] = deep_merge(out[key], value)
        else:
            out[key] = value
    return out


def _read_yaml(path: Path) -> dict[str, Any]:
    data = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    if not isinstance(data, dict):
        raise ValueError(f"{path}: top-level YAML must be a mapping")
    return data


def scenario_path(name_or_path: str) -> Path:
    path = Path(name_or_path)
    if path.suffix in {".yaml", ".yml"}:
        return path
    return scenarios_dir() / f"{name_or_path}.yaml"


def load_scenario(
    name_or_path: str,
    overrides: dict[str, Any] | None = None,
    defaults_path: Path | None = None,
) -> ScenarioConfig:
    defaults = _read_yaml(defaults_path or config_dir() / "defaults.yaml")
    merged = deep_merge(defaults, _read_yaml(scenario_path(name_or_path)))
    if overrides:
        merged = deep_merge(merged, overrides)
    return ScenarioConfig.model_validate(merged)
