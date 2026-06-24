"""Bounded exactly-once dedup — IMPLEMENT THIS.

Detect duplicate keys within a sliding time window of width `ttl`. Memory must
be bounded to keys active within the window — O(keys-in-window), NOT O(stream).
Time MUST come from the injected clock so eviction is deterministic under a
ManualClock. Must pass `mypy --strict`.
"""

from __future__ import annotations

from .clock import Clock, RealClock


class BoundedDedup:
    def __init__(self, ttl: float, clock: Clock | None = None) -> None:
        self.ttl: float = ttl
        self._clock: Clock = clock if clock is not None else RealClock()
        self._seen: dict[str, float] = {}

    def _evict(self) -> None:
        now = self._clock.now()
        cutoff = now - self.ttl
        expired = [k for k, ts in self._seen.items() if ts < cutoff]
        for k in expired:
            del self._seen[k]

    def check(self, key: str) -> bool:
        """Return True if `key` is a duplicate within the window, else record it
        and return False. Must evict expired entries to stay bounded."""
        self._evict()
        now = self._clock.now()
        if key in self._seen:
            self._seen[key] = now
            return True
        self._seen[key] = now
        return False

    def __len__(self) -> int:
        """Number of keys CURRENTLY retained (still within the active window
        after eviction). Must stay bounded — the memory gate checks this."""
        self._evict()
        return len(self._seen)
