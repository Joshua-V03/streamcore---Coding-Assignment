"""streamcore — bounded-memory streaming analytics engine."""

from .clock import Clock, ManualClock, RealClock
from .dedup import BoundedDedup
from .pipeline import Pipeline
from .stats import P2Quantile, ReservoirSampler, RunningStats
from .windows import Event, SlidingWindow, TumblingWindow, WindowResult

__all__ = [
    "Clock",
    "ManualClock",
    "RealClock",
    "BoundedDedup",
    "Pipeline",
    "P2Quantile",
    "ReservoirSampler",
    "RunningStats",
    "Event",
    "SlidingWindow",
    "TumblingWindow",
    "WindowResult",
]
