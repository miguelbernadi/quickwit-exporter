# Architecture

## Overview

Work queue-based architecture for parallel export of time-series data from Quickwit, with worker-local subdivision queues and coverage-based aggregation.

## Core Design

### Work Queue with Worker-Local Subdivision

```
User Input (start/end times)
       ↓
Orchestrator → Splits into ≤1 day chunks
       ↓
Shared Queue [Day1, Day2, Day3, ...]
       ↓
Workers (N parallel)
   ├─ Check count for range
   ├─ If ≤10K: Fetch → Write temp file → Send completion
   └─ If >10K: Split → Enqueue to worker's local queue (cap: 100)
       ↓
Compactor (monitors completions)
   ├─ Groups by time range
   ├─ Detects completion via coverage check
   └─ Aggregates: Decompress → Concatenate → Recompress
```

### Key Constraint

**Shared queue accepts only ranges ≤1 day**

Why: Prevents deadlock. Worker-local queues have capacity 100, sized for worst case of 1 day split into 15-minute chunks (24h ÷ 15min = 96 splits).

### Deadlock Prevention

**Worker-local queues eliminate deadlock:**
- Workers **only read** from shared queue
- Workers **only write** to their own local queue
- No circular dependency possible

**Example:**
```
Shared: [Day1, Day2, ..., Day90] (90 items)

Worker 1:
  ├─ Dequeue Day1 from shared (shared: 89 items)
  ├─ Day1 → 4 splits → Worker1.localQueue (local: 4 items)
  ├─ Process all 4 from localQueue
  └─ Dequeue Day2 from shared

Shared queue only decreases ✓
No worker blocks another ✓
```

## Components

### 1. Orchestrator

**Responsibilities:**
- Split user time range into day boundaries
- Create shared work queue
- Spawn N workers
- Start compactor goroutine
- Coordinate shutdown

**Key function:** `splitIntoDays(start, end)` handles partial days correctly.

### 2. Worker

**Processing logic:**
```go
for {
    select {
    case item := <-myQueue:     // Priority 1: Own splits
        process(item)
    case item := <-sharedQueue: // Priority 2: New work
        process(item)
    }
}

func process(item):
    count = GetTotalCount(item)
    if count == 0: skip
    if count <= 10K: fetch → write temp file → send completion
    if count > 10K:
        splits = calculate(count / 10K)
        enqueue splits to myQueue
```

**Subdivision:** Calculates `ceil(count / 10K)` splits to minimize API calls.

**Local queue priority:** Worker drains own splits before taking new days from shared queue. Ensures subdivisions are processed promptly.

### 3. Compactor

**Coverage-based completion detection:**
```go
func CoversRange(items []WorkItem, requested TimeRange) bool:
    sort items by start time
    return items[0].Start == requested.Start &&
           no gaps between items &&
           items[last].End == requested.End
```

**When range is complete:**
1. Sort splits by start time
2. Decompress each temp file
3. Concatenate in chronological order
4. Recompress to final output
5. Delete temp files

**Output:** `export_{startUnix}-{endUnix}.jsonl.gz`

### 4. Coverage Checker

**Gap detection algorithm:**
- Sorts WorkItems by start time
- Checks first item starts at expected start
- Checks each item.End == next item.Start (no gaps)
- Checks last item ends at expected end

**Handles:**
- Non-uniform splits (some dense, some sparse)
- Out-of-order completion
- Parallel workers

## Data Model

### WorkItem (Type Alias for TimeRange)

```go
type WorkItem = TimeRange

type TimeRange struct {
    Start time.Time
    End   time.Time
}

func (w WorkItem) ID() string {
    return fmt.Sprintf("%d-%d", w.Start.Unix(), w.End.Unix())
}
```

**Why timestamp-based IDs:**
- Unique by definition
- Lexicographically sortable = chronological order
- Enables resume (parse existing temp files)

### File Naming

**Temp files (during processing):**
```
export_1704067200-1704088800.jsonl.gz.tmp  (00:00-06:00)
export_1704088800-1704110400.jsonl.gz.tmp  (06:00-12:00)
```

**Final files (after aggregation):**
```
export_1704067200-1704153600.jsonl.gz  (full day)
```

**Format:** JSONL (one JSON object per line), gzip compressed

## Concurrency Model

### Explicit Concurrency

**Worker count = Concurrent API requests**

Unlike nested worker pools, concurrency is directly configurable:
```
3 workers = 3 concurrent requests to Quickwit
```

### Rate Limiting

**Adaptive rate limiter (global across all workers):**
- Range: 1-20 req/s
- Burst: Equal to worker count (enables parallelism)
- Adjusts every 10s based on:
  - Error rate (>10% → slow down ×0.7)
  - Response time (>2s → slow down ×0.7)
  - Fast + healthy (<1% errors, <500ms) → speed up ×1.2

**Retryable vs Permanent Errors:**
- 5xx, 429: Affect rate limiter (retryable)
- 4xx (except 429): Don't affect rate limiter (permanent)

## Complex Design Decisions

### Worker-Local Queues

**Why not a single shared queue for splits?**

**Deadlock scenario with single queue:**
```
Shared Queue (capacity: 100)
[Day1, Day2, ..., Day90] ← 90 items

Worker 1: Dequeue Day1 → Split into 4 → Try enqueue [Q1, Q2, Q3, Q4]
Worker 2: Dequeue Day2 → Split into 4 → Try enqueue [Q1, Q2, Q3, Q4]
Worker 3: Dequeue Day3 → Split into 4 → Try enqueue [Q1, Q2, Q3, Q4]

Queue: [Day4, Day5, ..., Day90, D1.Q1, D1.Q2, ...]
Queue fills up with Days → Workers block trying to enqueue splits
→ Can't dequeue more Days → DEADLOCK
```

**Solution: Worker-local queues**
- Each worker has own queue (capacity 100)
- Worker only enqueues to own queue
- No competition, no deadlock

### Coverage-Based Aggregation

**Why not reference counting or watermarks?**

**Watermark problem:**
```
Worker 1: Processing Day 1
Worker 2: Processing Day 2
Worker 3: Processing Day 3

Worker 3 completes first split of Day 3 at 00:00
Watermark: Jan 3, 00:00
Day 1 end: Jan 1, 23:59

Watermark > Day 1 end → Aggregate Day 1? NO!
Day 1 still has incomplete splits.
```

Watermarks assume sequential processing but we have parallel workers.

**Coverage solution:**
Just check if completed splits form continuous coverage:
```
Day 1 requested: [00:00 to 24:00]
Completed: [00:00-06:00], [06:00-12:00], [12:00-18:00], [18:00-24:00]
CoversRange() → true → Aggregate!
```

Works regardless of completion order or parallel processing.

### Timestamp-Based IDs

**Why not hierarchical IDs like "1.2.3"?**

**Timestamp range as ID:**
- Self-documenting: `1704067200-1704153600` shows exactly what time range
- Natural ordering: Sort lexicographically = chronological order
- Unique by definition: No two ranges have same start-end
- Resume: Parse filenames to know what's complete

**Example:**
```bash
ls export_*.tmp | sort
export_1704067200-1704088800.jsonl.gz.tmp
export_1704088800-1704110400.jsonl.gz.tmp
export_1704110400-1704132000.jsonl.gz.tmp
```
Automatically chronological!

## Error Handling

**Best-effort strategy:**
- Worker logs errors, continues with other work
- Failed ranges can be retried via resume
- Export completes with partial success

**Rate limiter affected by:**
- Server errors (5xx)
- Rate limiting (429)
- Network/timeout errors
- Malformed responses

**Rate limiter NOT affected by:**
- Client errors (4xx except 429)
- These won't be fixed by slowing down

## Performance Characteristics

**API Call Efficiency:**

Example: Day with 35,000 records
- Check count: 1 call
- Calculate splits: 4 (ceil(35K/10K))
- Check each split: 4 calls
- Fetch each split: 4 calls
- **Total: 13 API calls**

**Memory Usage:**
- WorkItem: ~32 bytes (2 timestamps)
- Shared queue: 90 items × 32 bytes = ~3KB
- Worker queues: 3 workers × 100 items × 32 bytes = ~10KB
- **Total queue memory: ~13KB** (negligible)

**Concurrency:**
- N workers = N concurrent requests
- Limited by rate limiter (max 20 req/s)
- With 3 workers, burst=3: Full parallelism at up to 20 req/s sustained
