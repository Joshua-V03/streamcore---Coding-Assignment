"""Event-time windowing — IMPLEMENT THIS.

Tumbling and sliding windows over timestamped, keyed events with watermark-based
completion and bounded lateness. Memory must be bounded to currently-open
windows. See README for exact semantics (windows are half-open [start, end)).
Must pass `mypy --strict`.
"""

from __future__ import annotations

import math
from dataclasses import dataclass


@dataclass(frozen=True)
class Event:
    timestamp: float
    key: str
    value: float


@dataclass(frozen=True)
class WindowResult:
    key: str
    start: float
    end: float
    count: int
    total: float

    @property
    def mean(self) -> float:
        return self.total / self.count if self.count else math.nan


class _Accumulator:
    __slots__ = ("count", "total")

    def __init__(self) -> None:
        self.count: int = 0
        self.total: float = 0.0

    def add(self, value: float) -> None:
        self.count += 1
        self.total += value


_BucketKey = tuple[float, float]
_BucketData = dict[str, _Accumulator]


def _emit_bucket(start: float, end: float, data: _BucketData) -> list[WindowResult]:
    results: list[WindowResult] = []
    for key, acc in data.items():
        results.append(
            WindowResult(
                key=key,
                start=start,
                end=end,
                count=acc.count,
                total=acc.total,
            )
        )
    return results


class TumblingWindow:
    """Fixed-size, non-overlapping windows aligned to multiples of `size`.

    `push(event)` returns the list of WindowResults for any windows that became
    complete as the watermark advanced (watermark = max_ts_seen - lateness; a
    window [s, e) completes when watermark >= e). Events whose window already
    closed are late and must be dropped (track them in `late_dropped`).
    """

    def __init__(self, size: float, allowed_lateness: float = 0.0) -> None:
        self._size: float = size
        self._lateness: float = allowed_lateness
        self._max_ts: float = float("-inf")
        self._buckets: dict[_BucketKey, _BucketData] = {}
        self.late_dropped: int = 0

    @property
    def watermark(self) -> float:
        if self._max_ts == float("-inf"):
            return float("-inf")
        return self._max_ts - self._lateness

    def push(self, event: Event) -> list[WindowResult]:
        window_start: float = math.floor(event.timestamp / self._size) * self._size
        window_end: float = window_start + self._size

        if event.timestamp > self._max_ts:
            self._max_ts = event.timestamp

        wm: float = self.watermark

        if wm >= window_end:
            self.late_dropped += 1
        else:
            bucket_key: _BucketKey = (window_start, window_end)
            bucket: _BucketData = self._buckets.setdefault(bucket_key, {})
            acc: _Accumulator = bucket.setdefault(event.key, _Accumulator())
            acc.add(event.value)

        return self._close_completed(wm)

    def flush(self) -> list[WindowResult]:
        """Close and return all remaining open windows (end of stream)."""
        results: list[WindowResult] = []
        for (start, end), data in self._buckets.items():
            results.extend(_emit_bucket(start, end, data))
        self._buckets.clear()
        return results

    @property
    def open_window_count(self) -> int:
        """Number of currently-open (not-yet-emitted) windows. Must stay bounded
        as the watermark advances — closed windows are evicted, not retained."""
        return len(self._buckets)

    def _close_completed(self, wm: float) -> list[WindowResult]:
        results: list[WindowResult] = []
        to_close: list[_BucketKey] = [
            bk for bk in self._buckets if wm >= bk[1]
        ]
        for bk in to_close:
            data: _BucketData = self._buckets.pop(bk)
            results.extend(_emit_bucket(bk[0], bk[1], data))
        return results


class SlidingWindow:
    """Overlapping windows of width `size`, advanced every `slide`. An event is
    folded into every window that covers its timestamp (exactly once each)."""

    def __init__(self, size: float, slide: float, allowed_lateness: float = 0.0) -> None:
        self._size: float = size
        self._slide: float = slide
        self._lateness: float = allowed_lateness
        self._max_ts: float = float("-inf")
        self._buckets: dict[_BucketKey, _BucketData] = {}
        self.late_dropped: int = 0

    @property
    def watermark(self) -> float:
        if self._max_ts == float("-inf"):
            return float("-inf")
        return self._max_ts - self._lateness

    def push(self, event: Event) -> list[WindowResult]:
        if event.timestamp > self._max_ts:
            self._max_ts = event.timestamp

        wm: float = self.watermark
        lower_bound: float = event.timestamp - self._size
        base: float = math.floor(lower_bound / self._slide) * self._slide
        earliest_start = base + self._slide if base <= lower_bound else base
        earliest_start = max(0.0, earliest_start)
        latest_start: float = math.floor(event.timestamp / self._slide) * self._slide

        folded: bool = False
        start: float = earliest_start
        while start <= latest_start:
            window_end: float = start + self._size

            if wm < window_end:
                bucket_key: _BucketKey = (start, window_end)
                bucket: _BucketData = self._buckets.setdefault(bucket_key, {})
                acc: _Accumulator = bucket.setdefault(event.key, _Accumulator())
                acc.add(event.value)
                folded = True
            start += self._slide

        if not folded:
            self.late_dropped += 1

        return self._close_completed(wm)

    def flush(self) -> list[WindowResult]:
        """Close and return all remaining open windows (end of stream)."""
        results: list[WindowResult] = []
        for (start, end), data in self._buckets.items():
            results.extend(_emit_bucket(start, end, data))
        self._buckets.clear()
        return results

    @property
    def open_window_count(self) -> int:
        """Number of currently-open (not-yet-emitted) windows. Must stay bounded
        as the watermark advances — closed windows are evicted, not retained."""
        return len(self._buckets)

    def _close_completed(self, wm: float) -> list[WindowResult]:
        results: list[WindowResult] = []
        to_close: list[_BucketKey] = [
            bk for bk in self._buckets if wm >= bk[1]
        ]
        for bk in to_close:
            data: _BucketData = self._buckets.pop(bk)
            results.extend(_emit_bucket(bk[0], bk[1], data))
        return results
