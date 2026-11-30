"""Controllers (§6.3).

`fixed`, `webster`, `actuated` là program SUMO (không dùng PhaseManager); `maxpressure` chạy qua
PhaseManager.
"""

from typing import Literal

from smartflow.control.base import SignalController
from smartflow.control.controllers.maxpressure import MaxPressureController

ProgramController = Literal["fixed", "webster", "actuated"]
PROGRAM_CONTROLLERS: tuple[ProgramController, ...] = ("fixed", "webster", "actuated")
ADAPTIVE_CONTROLLERS: tuple[str, ...] = ("maxpressure",)
ALL_CONTROLLERS: tuple[str, ...] = (*PROGRAM_CONTROLLERS, *ADAPTIVE_CONTROLLERS)


def make_adaptive(name: str) -> SignalController:
    if name == "maxpressure":
        return MaxPressureController()
    raise ValueError(f"unknown adaptive controller: {name!r}")
