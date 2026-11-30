"""Artifact model `data/models/congestion/<version>/{model.json, metadata.json}` (§7.3)."""

import json
import math
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import xgboost as xgb

from smartflow.paths import models_dir
from smartflow.prediction.features import FeatureRow
from smartflow.schemas.config import CongestionThresholds
from smartflow.sim.observer import congestion_level


def congestion_models_dir() -> Path:
    return models_dir() / "congestion"


def resolve_model_dir(name: str, root: Path | None = None) -> Path:
    """`latest` → thư mục version mới nhất (tên sắp xếp theo timestamp); khác → tên thư mục/đường dẫn."""
    base = root or congestion_models_dir()
    if name != "latest":
        path = Path(name)
        return path if path.is_absolute() or path.exists() else base / name
    versions = sorted(p for p in base.glob("*") if (p / "metadata.json").exists())
    if not versions:
        raise FileNotFoundError(f"no trained model in {base}; run `smartflow train` first")
    return versions[-1]


@dataclass(frozen=True, slots=True)
class Prediction:
    intersection_id: str
    sim_time: float  # thời điểm tạo dự báo (cuối cửa sổ agg)
    horizon_s: int
    queue_pred: float
    congestion_level: str
    model_version: str
    storage_capacity_veh: int


class Predictor:
    def __init__(self, model_dir: Path, thresholds: CongestionThresholds) -> None:
        self.dir = model_dir
        self.meta: dict[str, Any] = json.loads(
            (model_dir / "metadata.json").read_text(encoding="utf-8")
        )
        self.version = str(self.meta["version"])
        self.horizon_s = int(self.meta["horizon_s"])
        self.features: list[str] = list(self.meta["features"])
        self.booster = xgb.Booster()
        self.booster.load_model(str(model_dir / "model.json"))
        self.thresholds = thresholds

    def check_features(self, names: list[str]) -> None:
        if names != self.features:
            raise ValueError(
                f"feature mismatch with model {self.version}: config {names} vs model {self.features}"
            )

    def predict(self, rows: list[FeatureRow]) -> list[Prediction]:
        if not rows:
            return []
        x = np.array([r.values for r in rows], dtype=np.float32)
        y = self.booster.predict(xgb.DMatrix(x, feature_names=self.features))
        out: list[Prediction] = []
        for r, v in zip(rows, y.tolist(), strict=True):
            q = max(0.0, float(v)) if math.isfinite(v) else 0.0
            out.append(
                Prediction(
                    intersection_id=r.intersection_id,
                    sim_time=r.sim_time,
                    horizon_s=self.horizon_s,
                    queue_pred=q,
                    congestion_level=congestion_level(q, r.storage_capacity_veh, self.thresholds),
                    model_version=self.version,
                    storage_capacity_veh=r.storage_capacity_veh,
                )
            )
        return out
