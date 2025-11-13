# Design Decisions

## Work Queue vs Recursion

**Choice:** Work queue with explicit concurrency control

**Why:**
- Explicit worker count = predictable API load
- No stack depth limits
- Queue depth visible for monitoring
- Better backpressure control

## Worker-Local Queues

**Choice:** Each worker has own subdivision queue (capacity 100)

**Why prevents deadlock:**
- Workers never enqueue to shared queue (only dequeue)
- Workers never enqueue to other workers' queues
- No circular dependencies possible

**Capacity calculation:**
- Shared queue constraint: Ranges ≤1 day
- Worst case: 1 day split into 15-minute chunks
- Math: 24 hours ÷ 15 minutes = 96 splits
- Capacity: 100 (safety margin)

## Coverage-Based Aggregation

**Choice:** Check if completed items cover requested range without gaps

**Alternatives rejected:**
- Reference counting: Requires knowing all splits upfront (impossible with dynamic subdivision)
- Watermarks: Assumes sequential processing (fails with parallel workers)
- Time-based: Can't know when "enough" time has passed

**Why coverage works:**
- Works with any split pattern
- Handles parallel completion
- Simple gap detection algorithm
- No state tracking beyond completed items

## Timestamp-Based Identifiers

**Choice:** WorkItem ID = `{startUnix}-{endUnix}`

**Why:**
- Self-documenting (shows actual time range)
- Natural ordering (lexicographic sort = chronological)
- Unique by definition
- Resume capability (parse filenames)

**Alternative rejected:**
- Hierarchical (1.2.3): Requires parent tracking, complex

## Retryable vs Permanent Errors

**Choice:** Distinguish 5xx/429 (retryable) from 4xx (permanent)

**Why:**
- Bad query (400) won't be fixed by slowing down
- Auth error (401) won't be fixed by slowing down
- Server overload (503) MAY be fixed by slowing down

**Impact:** Prevents rate limiter from being confused by client errors.

## Burst Size = Worker Count

**Choice:** Rate limiter burst equals number of workers

**Why:**
- burst=1 → only 1 concurrent request (serialized!)
- burst=workers → all workers can proceed simultaneously
- Enables true parallelism

**Example with 3 workers, rate 10 req/s:**
- Without burst: Workers serialize, effective rate ~3 req/s
- With burst=3: All workers parallel, achieves 10 req/s

## Best-Effort Error Handling

**Choice:** Worker logs errors, continues with other work

**Why:**
- One bad range shouldn't stop entire export
- User can retry failed ranges via resume
- Maximizes data exported even with transient issues

**Alternative rejected:**
- Fail fast: Would abandon remaining work

## No Offset Pagination (Option A)

**Choice:** If count >10K, subdivide time range (don't use offset pagination)

**Why simpler:**
- Single strategy (pure subdivision via queues)
- No mixing of pagination + subdivision
- Easier to reason about
- One code path

**Trade-off:** 2 extra API calls for 10K-20K range
- With pagination: 1 count + 2 fetch = 3 calls
- With subdivision: 3 count + 2 fetch = 5 calls
- Count calls are lightweight (MaxHits:0)

**Decision:** Simplicity > minor performance difference

## Adaptive Rate Limiting (Not Manual)

**Choice:** Self-adjusting rate limiter instead of fixed rate

**Why:**
- Optimizes throughput without manual tuning
- Adapts to server load changes
- Prevents overload automatically
- Speeds up when server is healthy

**Fixed thresholds:**
- Error rate: >10% slow, <1% fast
- Response time: >2s slow, <500ms fast
- Adjustment: Every 10 seconds
- These are reasonable defaults and keep implementation simple

## Clean Separation of Concerns

**Choice:** Split into focused components

**Structure:**
- Coverage: Gap detection logic
- File Writer: I/O operations
- Compactor: Aggregation logic
- Worker: Work processing
- Orchestrator: Coordination
- Client: HTTP API
- RateLimiter: Rate control

**Why:**
- Each component testable independently
- Clear responsibilities
- Easy to understand and modify
- Enables dependency injection for testing
