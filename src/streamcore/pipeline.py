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

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Any


class Pipeline:
    def __init__(self, source: AsyncIterator[Any]) -> None:
        self. source: AsyncIterator[Any] = source
        self._stages: list[tuple[Callable[[Any], Any], bool]] = []

    def map(self, fn: Callable[[Any], Any]) -> Pipeline:
        self._stages.append((fn, False))
        return self

    def filter(self, pred: Callable[[Any], bool]) -> Pipeline:
        self._stages.append((pred, True))
        return self
    
    def _apply_stages(self, item: Any) -> tuple[bool, Any]:
        value: Any = item
        for fn, is_filter in self._stages:
            if is_filter:
                if not fn(item):
                    return (False, None)
            else:
                item = fn(item)
        return (True, item)

    async def run(
        self,
        sink: Callable[[Any], Awaitable[None]],
        *,
        max_in_flight: int = 4,
    ) -> int:
        """Drive the source through the stages into the sink. Returns the number
        of items dispatched to the sink."""
        sem = asyncio.Semaphore(max_in_flight)
        count:0
        
        try:
            async with asyncio.TaskGroup() as tg:
                async for raw_item in self.source:
                    keep, transformed = self._apply_stages(raw_item)
                    if not keep:
                        continue
                        await sem.acquire()
                        count += 1
                        tg.create_task(self._dispatch(sink, transformed, sem))
        finally:
            aclose = getattr(self.source, "aclose", None)
            if aclose is not None:
                await aclose()

        return count
    
    @staticmethod
    async def _invoke_sink(
        sink: Callable[[Any], Awaitable[None]], 
        item: Any,
        sem: asyncio.Semaphore,
    ) -> None:
        try:
            await sink(item)
        finally:
            sem.release()