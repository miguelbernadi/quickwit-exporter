# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

A high-performance CLI tool for exporting data from Quickwit search indexes using a work queue architecture with worker-local subdivision queues, adaptive rate limiting, and coverage-based aggregation.

## Commands

### Using Makefile (Recommended)

```bash
make help        # Show all available targets
make build       # Build the binary
make test        # Run tests with race detection
make lint        # Run golangci-lint
make mutation    # Run mutation testing
make coverage    # Generate coverage report
make all         # Run lint, test, and build
make ci          # Run all checks (lint, test, mutation, build)
make clean       # Clean build artifacts
```

### Direct Commands

**Build:**
```bash
go build -o quickwit-exporter cmd/exporter/main.go
```

**Run:**
```bash
./quickwit-exporter --server https://quickwit.example.com
```

**Run with custom parameters:**
```bash
./quickwit-exporter --server https://quickwit.example.com --days 7 --query "level:error" --workers 5
```

**Test:**
```bash
go test ./...
```

**Test with race detection:**
```bash
go test -race ./...
```

**Test with coverage:**
```bash
go test -cover ./...
```

**Test with coverage and race detection:**
```bash
go test -race -cover ./...
```

**Run linters:**
```bash
golangci-lint run ./...
```

## Architecture

### Work Queue Pattern with Worker-Local Subdivision

The application uses a work queue architecture where workers process time ranges and subdivide them as needed.

```
User Input (start/end times)
       ↓
Orchestrator (splits into ≤1 day ranges)
       ↓
Shared Queue → [Day1, Day2, Day3, ...]
       ↓
Workers (N parallel) ← Each worker has local queue (capacity 100)
   ├─ Check count for range
   ├─ If ≤ 10K: Fetch & write temp file
   └─ If > 10K: Split & enqueue to local queue
       ↓
Compactor (detects completion via coverage check)
   ├─ Monitors completed WorkItems
   ├─ Aggregates when range fully covered
   └─ Produces: export_{startUnix}-{endUnix}.jsonl.gz
```

### Core Components

#### 1. Orchestrator (`internal/exporter/orchestrator.go`)
- Splits user time range into day-sized chunks (≤24 hours)
- Creates shared queue with initial work
- Spawns N workers
- Starts compactor goroutine
- Coordinates completion

#### 2. Worker (`internal/exporter/worker.go`)
- Processes items from shared queue and local queue
- **Priority:** Local queue first (drains splits before taking new days)
- For each item:
  - Check count via `GetTotalCount()`
  - If count ≤ 10K: Fetch and write to temp file
  - If count > 10K: Calculate splits, enqueue to **local queue**
  - If range too small: Error
- Sends completion notification after writing temp file
- **Local queue capacity:** 100 (max splits per day: 24h ÷ 15min = 96)

#### 3. Compactor (`internal/exporter/compactor.go`)
- Receives completed WorkItems via channel
- Groups completions by requested time range
- Uses `CoversRange()` to detect when a range is complete
- **Aggregates immediately** when coverage is continuous
- Decompresses temp files → concatenates → recompresses
- Deletes temp files after aggregation
- Output: `export_{startUnix}-{endUnix}.jsonl.gz`

#### 4. Coverage Checker (`internal/exporter/coverage.go`)
- `CoversRange(items, requested)` checks if WorkItems form gap-free coverage
- Sorts items by start time
- Checks: first starts at requested.Start, no gaps, last ends at requested.End
- Enables detection of when a day's splits are complete

#### 5. File Writer (`internal/exporter/file_writer.go`)
- `WriteRecordsToFile()` writes records to compressed JSONL
- Atomic pattern: write to `.tmp` → compress → rename
- JSONL format: one JSON object per line
- gzip compression

#### 6. Quickwit Client (`internal/client/quickwit.go`)
- `GetTotalCount(start, end, query)` - Lightweight count check (MaxHits: 0)
- `Search(start, end, query, maxHits, offset)` - Fetch records
- Integrated with adaptive rate limiter
- Records success/error metrics for rate adjustment

#### 7. Adaptive Rate Limiter (`internal/ratelimit/adaptive.go`)
- Automatically adjusts request rate (1-20 req/s)
- Monitors response times and error rates
- Speeds up when healthy, slows down on errors
- Global across all workers

#### 8. Context Logger (`internal/contextlog/contextlog.go`)
- `WithLogFields(ctx, fields...)` - Add operation/worker context to logs
- `GetLogFields(ctx)` - Extract fields from context
- Enables request tracing with operation, worker_id, max_hits, offset
- Flows through call stack from worker → client → HTTP logs

### Key Design Decisions

**Work Queue (not recursion):**
- Explicit concurrency control (workers = concurrent API requests)
- No stack depth limits
- Worker-local queues prevent deadlock
- Shared queue only decreases (workers never block each other)

**Timestamp-Based IDs:**
- WorkItem ID: `{startUnix}-{endUnix}`
- Temp files: `export_{startUnix}-{endUnix}.jsonl.gz.tmp`
- Lexicographically sortable = chronological order
- Enables resume capability (check existing files)

**Coverage-Based Aggregation:**
- No reference counting or watermarks needed
- Just check if completed items cover requested range without gaps
- Works with any split pattern
- Handles parallel workers completing out of order

**Worker-Local Queues:**
- Capacity: 100 per worker
- Worker processes own subdivisions before taking new work
- Prevents deadlock (no circular dependencies)
- Natural load balancing

### Data Flow Example

```
User: Export 2024-01-01 to 2024-01-03 (3 days)

Orchestrator:
  → Split into [Day1, Day2, Day3]
  → Enqueue to shared queue
  → Close shared queue

Worker 1:
  → Dequeue Day1 (check count: 35K records)
  → Split into 4 quarters → enqueue to Worker1.localQueue
  → Process Q1 (8750 records) → fetch → write temp file → send completion
  → Process Q2 (8750 records) → fetch → write temp file → send completion
  → Process Q3 (15K records - too many!)
    → Split Q3 into 2 halves → enqueue to Worker1.localQueue
    → Process Q3a (7500 records) → fetch → write temp file → send completion
    → Process Q3b (7500 records) → fetch → write temp file → send completion
  → Process Q4 (2500 records) → fetch → write temp file → send completion

Compactor:
  → Receives: Q1, Q2, Q3a, Q3b, Q4 completions
  → Checks coverage: [Q1, Q2, Q3a, Q3b, Q4] covers Day1? YES
  → Aggregate: export_1704067200-1704153600.jsonl.gz
  → Delete: Q1.tmp, Q2.tmp, Q3a.tmp, Q3b.tmp, Q4.tmp
```

### File Organization

**Temp files (during processing):**
```
export_1704067200-1704088800.jsonl.gz.tmp  (Day1, Q1)
export_1704088800-1704110400.jsonl.gz.tmp  (Day1, Q2)
export_1704110400-1704121200.jsonl.gz.tmp  (Day1, Q3a)
export_1704121200-1704132000.jsonl.gz.tmp  (Day1, Q3b)
export_1704132000-1704153600.jsonl.gz.tmp  (Day1, Q4)
```

**Final files (after aggregation):**
```
export_1704067200-1704153600.jsonl.gz  (Day1 complete)
export_1704153600-1704240000.jsonl.gz  (Day2 complete)
export_1704240000-1704326400.jsonl.gz  (Day3 complete)
```

### Configuration

```go
type Config struct {
    Workers      int           // Parallel workers (default: 3)
    MaxResults   int           // Max records per fetch (default: 10000)
    MinTimeRange time.Duration // Minimum subdivisible range (default: 1 second)
    Query        string        // Quickwit query
}
```

**Tuning:**
- More workers = higher concurrency (3-5 recommended)
- Rate limiter adapts automatically (no manual tuning needed)
- Worker-local queues sized for 1 day split into 15-min chunks (100 capacity)

### Error Handling

**Worker level:**
- Logs errors and continues with other work (best effort)
- Failed ranges can be retried via resume

**Client level:**
- Integrated with rate limiter
- Records success/error metrics
- Future: Add retry logic with exponential backoff

**Compactor level:**
- Continues on aggregation errors
- Logs errors for visibility

### Testing

**Test structure:**
- TDD approach (tests written first)
- 78 tests across all packages
- High coverage: client (80.2%), contextlog (100%), exporter (88.3%), ratelimit (93.8%)
- Zero linter violations
- All tests pass with race detection
- Table-driven tests where appropriate

**Test files:**
- `client/quickwit_test.go` - Client integration tests
- `contextlog/contextlog_test.go` - Context logging tests
- `exporter/coverage_test.go` - Coverage checking
- `exporter/file_writer_test.go` - File I/O
- `exporter/compactor_test.go` - Aggregation logic
- `exporter/worker_test.go` - Work processing
- `exporter/orchestrator_test.go` - End-to-end coordination
- `exporter/test_helpers.go` - Shared test utilities
- `ratelimit/adaptive_test.go` - Rate limiter tests

**Run tests:**
```bash
make test              # Recommended: Tests with race detection
go test ./...          # Basic test run
go test -race ./...    # With race detection
```

## CI/CD

**GitHub Actions:**
- `.github/workflows/pr-checks.yml` - Runs on every PR
- Jobs: lint, test (with race detection), build
- Uploads coverage reports and build artifacts

**Makefile targets:**
- `make all` - Run lint, test, and build
- `make ci` - Run all checks including mutation testing

### Key Improvements Over Original Design

1. **No deadlock risk** - Worker-local queues eliminate circular dependencies
2. **Explicit concurrency** - Worker count directly controls API load
3. **Resume capability** - Checks existing temp and final files, skips completed work (both day-level and split-level)
4. **Incremental aggregation** - Days finalize as splits complete via coverage checking
5. **No recursion** - Work queue handles arbitrary subdivision depth
6. **Clean separation** - Coverage, compaction, work processing separated
7. **Testable** - afero for filesystem abstraction, dependency injection
8. **Context-based logging** - Operation and worker_id flow through request chain for tracing

### Future Enhancements

1. **Retry logic:** Client-level retries with exponential backoff for transient failures
2. **Progress reporting:** Real-time progress updates, queue depth, workers active, ETA
3. **Statistics:** Records exported, API calls made, errors encountered, throughput metrics
4. **Output formats:** Support CSV, Parquet via different file writers
5. **Graceful shutdown:** Signal handling (SIGINT/SIGTERM) to finish current work before exit
