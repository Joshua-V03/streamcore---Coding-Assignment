"""PUBLIC example tests — the shallow, visible subset of grading.

The hidden grading suite is a strict SUPERSET that probes numerical accuracy on
adversarial inputs, reservoir uniformity, bounded memory (hard cap), window
watermark/lateness edge cases, and async backpressure/cancellation. Make these
pass first, then reason about what else can break.

Run:  pytest        (or: python -m pytest)
"""

import asyncio
import statistics

from streamcore import (
    BoundedDedup,
    Event,
    ManualClock,
    Pipeline,
    P2Quantile,
    ReservoirSampler,
    RunningStats,
    TumblingWindow,
)


def test_running_stats_basic() -> None:
    rs = RunningStats()
    for x in [2.0, 4.0, 4.0, 4.0, 5.0, 5.0, 7.0, 9.0]:
        rs.push(x)
    assert rs.count == 8
    assert abs(rs.mean - 5.0) < 1e-9
    assert abs(rs.variance - 4.0) < 1e-9  # population variance


def test_reservoir_underfilled_returns_all() -> None:
    s = ReservoirSampler(10)
    for x in range(3):
        s.push(x)
    assert sorted(s.sample) == [0, 1, 2]


def test_percentile_rough() -> None:
    est = P2Quantile(0.5)
    for x in range(1, 1001):
        est.push(float(x))
    assert 450 <= est.value <= 550  # near the median


def test_tumbling_window_basic() -> None:
    w = TumblingWindow(size=10.0, allowed_lateness=0.0)
    emitted = []
    emitted += w.push(Event(1.0, "a", 5.0))
    emitted += w.push(Event(2.0, "a", 5.0))
    emitted += w.push(Event(20.0, "a", 1.0))  # advances watermark, closes [0,10)
    emitted += w.flush()
    first = [r for r in emitted if r.start == 0.0][0]
    assert first.count == 2
    assert first.total == 10.0


def test_dedup_basic() -> None:
    clk = ManualClock(0.0)
    d = BoundedDedup(ttl=10.0, clock=clk)
    assert d.check("x") is False
    assert d.check("x") is True
    clk.advance(11.0)
    assert d.check("x") is False  # forgotten after ttl


def test_pipeline_basic() -> None:
    async def run() -> None:
        async def src():
            for i in range(5):
                yield i

        seen = []

        async def sink(x: int) -> None:
            seen.append(x)

        n = await Pipeline(src()).map(lambda x: x + 1).run(sink, max_in_flight=2)
        assert n == 5
        assert sorted(seen) == [1, 2, 3, 4, 5]

    asyncio.run(run())


def test_variance_matches_statistics() -> None:
    data = [1.0, 2.0, 3.0, 4.0, 5.0]
    rs = RunningStats()
    for x in data:
        rs.push(x)
    assert abs(rs.variance - statistics.pvariance(data)) < 1e-9
