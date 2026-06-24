# Take-Home: `streamcore` — Bounded-Memory Streaming Analytics Engine

**Time budget:** ~2–2.5 hours of focused work. **Language:** Python ≥ 3.11 (we use `asyncio.TaskGroup`). **Runtime dependencies:** none — standard library only. Dev tools (`pytest`, `hypothesis`, `mypy`, `ruff`) are for testing/grading.

You are building the core of a streaming-analytics engine that processes an **unbounded** event stream in **bounded memory**. This is a high bar: correctness under *numerical stress, time/ordering, concurrency, and memory pressure* is the entire point. Code that passes the visible examples but stores the stream, mishandles late events, or breaks under concurrency will score poorly.

> This assignment is graded against stricter gates than a typical take-home. Read the **Grading gates** section before you start — several are pass/fail and cannot be worked around by clever output.

---

## Modules to implement (`src/streamcore/`)

### 1. `stats.py` — online estimators (bounded memory)

| Class | Contract |
|---|---|
| `RunningStats` | Online `count` / `mean` / `variance` (population) / `sample_variance` / `stddev`, plus `merge(other)` to combine two partitions in O(1). **O(1) memory.** Must stay accurate on large-offset data — the textbook `Σx²/n − μ²` formula suffers catastrophic cancellation and will fail. |
| `ReservoirSampler` | `ReservoirSampler(k, rng=None)`; `push(item)`; `sample`. Uniform sample of `k` items from an unbounded stream, **O(k) memory**. Must be *statistically uniform* over stream position (checked over many trials). RNG injected for determinism. |
| `P2Quantile` | `P2Quantile(p)`; `push(x)`; `value`. Single-pass estimate of quantile `p`, **O(1) memory — must NOT store the stream**. Accuracy checked against the true quantile on known distributions. |

### 2. `windows.py` — event-time windowing

Tumbling and sliding windows over `Event(timestamp, key, value)`. **Windows are half-open `[start, end)`.**

- **Watermark** = `max_timestamp_seen − allowed_lateness`.
- A window `[s, e)` is **complete** once `watermark ≥ e`: `push` returns its `WindowResult`(s) and the window is **evicted** (memory stays bounded to open windows).
- An event whose window already closed (`e ≤ watermark`) is **late** → **dropped** (count it in `late_dropped`), never folded into an emitted result.
- `flush()` closes and returns all remaining open windows.
- `open_window_count` returns the **number of currently-open (not-yet-emitted) windows** — must stay bounded as the watermark advances (closed windows are evicted, not retained).
- Aggregation is **per `(window, key)`**. `SlidingWindow(size, slide, …)`: each event is folded into every window covering its timestamp, exactly once each.

### 3. `pipeline.py` — async pipeline (`asyncio`)

`Pipeline(source).map(fn).filter(pred)`, then `await pipeline.run(sink, max_in_flight=N)` → number of items dispatched. Two hard requirements:

1. **Bounded backpressure** — at most `max_in_flight` concurrent `sink` calls, and the source is **not read ahead** of that bound. Memory stays `O(max_in_flight)` even for an unbounded source with a slow sink.
2. **Graceful cancellation** — on cancellation *or* a sink error: cancel in-flight work, **close the source** (`aclose()` if it's an async generator), propagate the error. **No leaked/pending tasks, no swallowed exceptions.**

### 4. `dedup.py` — bounded exactly-once dedup

`BoundedDedup(ttl, clock=None)`; `check(key) -> bool` (True if duplicate within the `ttl` window, else records it and returns False). **Memory O(keys-in-window), not O(stream)** — evict expired entries. Time comes from the **injected clock**. `len(dedup)` must return the **number of keys currently retained** (i.e., still inside the active window after eviction) — this is the value the memory gate checks, so it must stay bounded.

---

## The clock (provided — do not modify)

`clock.py` gives `RealClock` and `ManualClock`. **Read time only through the injected clock — never `time.time()` / `time.monotonic()` in your logic.** Windowing, lateness, and dedup eviction are time-dependent and the grader freezes/advances a `ManualClock` to hit exact boundaries. Direct wall-clock calls make this untestable and will fail.

---

## Grading gates (read before starting)

Your submission is run through **all** of these. The first three are strict pass/fail:

1. **`mypy --strict` must pass** on `src/streamcore/` with **zero** `# type: ignore`. (Config in `pyproject.toml`.)
2. **`ruff check`** must be clean.
3. **Hard memory budget** — a multi-million-event run over your estimators and dedup must stay under a tight peak-memory cap. Any "store everything" approach blows it. This gate is not negotiable by I/O tricks.
4. **Hidden correctness suite** (`pytest` + property-based `hypothesis` tests) — a strict superset of the public examples: numerical accuracy on adversarial inputs, reservoir uniformity, window watermark/lateness boundaries, async backpressure/cancellation, bounded dedup.

```bash
pip install -e ".[dev]"     # or: pip install pytest hypothesis mypy ruff
pytest                       # public examples (shallow subset)
mypy --strict src/streamcore
ruff check src/streamcore
```

---

## ⚠️ Required: run the session recorder

In a **separate terminal**, for the whole assignment:

```bash
python recorder/record.py    # leave running; Ctrl-C when done
```

It records edit sizes and diff magnitudes over time — never keystrokes, screen, or file contents (hashes only). Submit `recorder/session.jsonl`.

---

## Use of AI tools

You may use any tools you normally would, **including AI assistants** — we're not testing whether you can avoid them. We're testing whether you can build and *own* a correct, bounded-memory, concurrent system. Two consequences:

1. The hidden gates target exactly what an unowned copy-paste gets wrong: numerical stability, true memory boundedness, watermark/lateness semantics, and async cancellation. If you don't understand your code, they fail.
2. You'll defend your design in a **short live session** — explain a tradeoff and make a small live change. Bring understanding, not just an artifact.

Submit code you can defend line by line.

---

## Submission

Submit the folder (or a git repo) with: your `src/streamcore/` implementation, `recorder/session.jsonl`, and a short `NOTES.md` (your design, the trickiest bug, and one thing you'd improve with more time).
