Design Overview:
This project implements a bounded-memory streaming analytics engine that processes an unbounded stream without storing all events.

RunningStats
I used Welford's online algorithm to calculate the count, mean, variance, and standard deviation while processing one value at a time. This keeps memory usage constant and avoids floating-point precision issues. The merge() function combines statistics from two independent RunningStats objects without replaying the data.

ReservoirSampler
I implemented Reservoir Sampling (Algorithm R) to maintain a fixed-size random sample from an unbounded stream using O(k) memory. The random number generator is injected to make testing deterministic.

P2Quantile
I used the P² (P-Square) algorithm to estimate quantiles without storing the entire stream. It maintains a small number of markers and updates them as new values arrive, allowing constant-memory estimation

Windowing
Tumbling and sliding windows use event-time processing with watermark-based completion. Events are aggregated per (window, key), completed windows are emitted once the watermark passes the window end, and closed windows are evicted to keep memory bounded.

Deduplication
The deduplication component tracks keys within a configurable TTL window using an injected clock. Expired entries are removed before checking for duplicates, ensuring only active keys are retained.

Async Pipeline
The pipeline supports map() and filter() operations before sending data to the sink. I used asyncio.Semaphore to limit concurrent tasks and asyncio.TaskGroup for structured concurrency and automatic cleanup if an error occurs.

The Tricky Part
The most challenging part was understanding watermark-based window completion and how late events should be handled.
Initially, it was easy to think of windows in processing order, but the assignment requires event-time semantics. I spent time verifying that windows only close when:

watermark >= window_end

and that events belonging to already-closed windows are correctly dropped as late events.

The async pipeline also required careful handling to ensure the producer could not get too far ahead of the consumer while still cleaning up resources correctly.


Improvements with More Time
1. Improve the deduplication component by using a deque-based eviction strategy instead of scanning active keys.
2. Add validation for invalid constructor arguments such as negative window sizes or TTL values.