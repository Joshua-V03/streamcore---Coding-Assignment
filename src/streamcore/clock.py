"""Injected time source. PROVIDED — do not modify.

All time- and watermark-dependent logic MUST read time through an injected
Clock, never via time.monotonic()/time.time() directly. This is what makes
windowing, lateness, and dedup eviction deterministically testable: the grader
freezes and advances a ManualClock to hit exact boundaries.
"""

from __future__ import annotations

import time
from typing import Protocol


class Clock(Protocol):
    def now(self) -> float:
        """Current time in seconds (float)."""
        ...


class RealClock:
    def now(self) -> float:
        return time.monotonic()


class ManualClock:
    """Test clock. Time only moves when advance()/set() is called."""

    def __init__(self, start: float = 0.0) -> None:
        self._t = start

    def now(self) -> float:
        return self._t

    def advance(self, seconds: float) -> float:
        self._t += seconds
        return self._t

    def set(self, seconds: float) -> float:
        self._t = seconds
        return self._t
