# Usage Guide

## Basic Usage

```bash
./quickwit-exporter -s https://quickwit.example.com -d 90
```

Exports last 90 days from Quickwit.

## Command-Line Flags

| Flag | Default | Description |
|------|---------|-------------|
| `-s, --server` | *required* | Quickwit server URL |
| `-i, --index` | `opa` | Index name to query |
| `-q, --query` | `message:(secret OR ...)` | Quickwit search query |
| `-d, --days` | `90` | Number of days to export (counting backwards from now) |
| `-o, --output` | `quickwit_export_YYYYMMDD` | Output directory |
| `--workers` | `3` | Number of parallel workers |

## Examples

**Export last 30 days:**
```bash
./quickwit-exporter -s https://quickwit.example.com -d 30
```

**Custom query:**
```bash
./quickwit-exporter \
  -s https://quickwit.example.com \
  -q "level:error AND service:api" \
  -d 7
```

**High concurrency:**
```bash
./quickwit-exporter \
  -s https://quickwit.example.com \
  -d 90 \
  --workers 5
```

## Output

**Directory structure:**
```
quickwit_export_20240115/
├── export_1704067200-1704153600.jsonl.gz  (Day 1)
├── export_1704153600-1704240000.jsonl.gz  (Day 2)
└── export_1704240000-1704326400.jsonl.gz  (Day 3)
```

**File naming:** `export_{startUnix}-{endUnix}.jsonl.gz`
- startUnix: Start timestamp in Unix seconds
- endUnix: End timestamp in Unix seconds

**File format:**
- JSONL: One JSON object per line
- gzip compressed

## Working with Output Files

**Decompress and view:**
```bash
zcat export_1704067200-1704153600.jsonl.gz | head -10
```

**Count records:**
```bash
zcat export_*.jsonl.gz | wc -l
```

**Parse with jq:**
```bash
zcat export_*.jsonl.gz | jq -r '.timestamp, .message' | head
```

**Combine all days:**
```bash
zcat export_*.jsonl.gz > all_records.jsonl
```

## Performance Tuning

### Worker Count

**Recommendation:** 3-5 workers

- More workers = higher concurrency
- Each worker = 1 concurrent API request
- Diminishing returns beyond 5

**Example:**
```bash
# Conservative (low server load)
--workers 1

# Balanced (default)
--workers 3

# Aggressive (high throughput)
--workers 5
```

### Rate Limiting

**Automatic adaptation:**
- Starts at 5 req/s
- Adjusts between 1-20 req/s based on server response
- No manual tuning needed

**Behavior:**
- Fast responses (<500ms) + low errors (<1%) → speeds up ×1.2 every 10s
- Slow responses (>2s) or errors (>10%) → slows down ×0.7 every 10s

**Reaches maximum:** ~80 seconds of good performance

## Troubleshooting

### Export is slow

**Check worker count:**
```bash
--workers 5  # Increase concurrency
```

**Monitor rate limiter:**
- Initial rate: 5 req/s
- If seeing errors: Drops to ~3.5 req/s
- If healthy: Ramps to 20 req/s

### 4xx Errors (Bad Request, Auth, Not Found)

These are client errors - check your:
- Server URL
- Index name
- Query syntax

**Note:** 4xx errors don't affect rate limiter (won't slow down your export).

### 5xx Errors (Server Error, Unavailable)

These are server errors:
- Rate limiter will automatically slow down
- May recover as server load decreases
- Export continues with other ranges

### Out of Memory

Reduce worker count:
```bash
--workers 1
```

Worker-local queues are sized for 1 day → 100 items max per worker.

## Resume (Future Enhancement)

**Current:** No resume support

**Planned:** Parse existing `export_*.jsonl.gz` files, calculate missing ranges, only process gaps.

## Integration Testing

**Test against real Quickwit:**

```bash
# Set up test Quickwit instance
# Run export
./quickwit-exporter -s http://localhost:7280 -d 1

# Verify output
zcat export_*.jsonl.gz | jq . | head
```

**Validates:**
- Actual API contract
- Response format
- Real network behavior
- Compression/decompression
