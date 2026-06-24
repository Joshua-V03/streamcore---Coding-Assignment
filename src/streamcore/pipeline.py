"""Async streaming pipeline — IMPLEMENT THIS.

Two non-negotiable properties (the grader tests both):

  1. Bounded backpressure: at most `max_in_flight` sink invocations run
     concurrently, and the source is NOT read ahead of that bound. Memory stays
     O(max_in_flight) even for an unbounded source feeding a slow sink.
  2. Graceful cancellation: on cancellation OR a sink error, in-flight tasks are
     cancelled, the source is closed (aclose() if it is an async generator), and
     the error propagates. No leaked/pending tasks; no swallowed exceptions.

Must pass `mypy --strict`. (Hint: asyncio.TaskGroup + a bounded primitive.)
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Any


class Pipeline:
    def __init__(self, source: AsyncIterator[Any]) -> None:
        raise NotImplementedError

    def map(self, fn: Callable[[Any], Any]) -> Pipeline:
        raise NotImplementedError

    def filter(self, pred: Callable[[Any], bool]) -> Pipeline:
        raise NotImplementedError

    async def run(
        self,
        sink: Callable[[Any], Awaitable[None]],
        *,
        max_in_flight: int = 4,
    ) -> int:
        """Drive the source through the stages into the sink. Returns the number
        of items dispatched to the sink."""
        raise NotImplementedError
