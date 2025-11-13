package exporter

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestOrchestrator_SingleDay_EndToEnd(t *testing.T) {
	// Given: Request for 1 day with 5000 records
	client := &mockClient{
		countResults: []int{
			0,    // Validation query
			5000, // Day 1
		},
		searchResults: []searchResult{
			{records: generateRecords(5000)},
		},
	}

	fs := afero.NewMemMapFs()
	config := &Config{
		Workers:      1,
		MaxResults:   testMaxResults,
		MinTimeRange: testMinTimeRange,
		Query:        testQuery,
	}

	orchestrator := NewOrchestrator(client, fs, fs, config, slog.New(slog.NewTextHandler(io.Discard, nil)))

	start := testBaseTime
	end := start.Add(24 * time.Hour)

	// When: Running export
	err := orchestrator.Run(context.Background(), start, end)

	// Then: Should create one output file
	require.NoError(t, err)

	// Output file should exist with correct naming
	outputFile := fmt.Sprintf("export_%d-%d.jsonl.gz", start.Unix(), end.Unix())
	exists, err := afero.Exists(fs, outputFile)
	require.NoError(t, err)
	assert.True(t, exists, "output file should be created")

	// Verify file contains all records
	records := readCompressedJSONL(t, fs, outputFile)
	assert.Len(t, records, 5000, "should have all records")

	// No temp files should remain
	files, _ := afero.ReadDir(fs, "/")
	for _, f := range files {
		assert.NotContains(t, f.Name(), ".tmp", "no temp files should remain")
	}
}

func TestOrchestrator_MultipleDays_ParallelProcessing(t *testing.T) {
	// Given: Request for 3 days, each with different record counts
	client := &mockClient{
		countResults: []int{
			0,    // Validation query
			5000, // Day 1
			8000, // Day 2
			3000, // Day 3
		},
		searchResults: []searchResult{
			{records: generateRecords(5000)},
			{records: generateRecords(8000)},
			{records: generateRecords(3000)},
		},
	}

	fs := afero.NewMemMapFs()
	config := &Config{
		Workers:      3, // 3 workers for parallel processing
		MaxResults:   testMaxResults,
		MinTimeRange: testMinTimeRange,
		Query:        testQuery,
	}

	orchestrator := NewOrchestrator(client, fs, fs, config, slog.New(slog.NewTextHandler(io.Discard, nil)))

	start := testBaseTime
	end := start.Add(3 * 24 * time.Hour) // 3 days

	// When: Running export
	err := orchestrator.Run(context.Background(), start, end)

	// Then: Should create 3 output files
	require.NoError(t, err)

	// Verify 3 day files exist
	day1 := TimeRange{Start: start, End: start.Add(24 * time.Hour)}
	day2 := TimeRange{Start: start.Add(24 * time.Hour), End: start.Add(48 * time.Hour)}
	day3 := TimeRange{Start: start.Add(48 * time.Hour), End: start.Add(72 * time.Hour)}

	file1 := fmt.Sprintf("export_%d-%d.jsonl.gz", day1.Start.Unix(), day1.End.Unix())
	file2 := fmt.Sprintf("export_%d-%d.jsonl.gz", day2.Start.Unix(), day2.End.Unix())
	file3 := fmt.Sprintf("export_%d-%d.jsonl.gz", day3.Start.Unix(), day3.End.Unix())

	assert.True(t, fileExists(fs, file1), "day 1 file should exist")
	assert.True(t, fileExists(fs, file2), "day 2 file should exist")
	assert.True(t, fileExists(fs, file3), "day 3 file should exist")

	// Verify record counts
	records1 := readCompressedJSONL(t, fs, file1)
	records2 := readCompressedJSONL(t, fs, file2)
	records3 := readCompressedJSONL(t, fs, file3)

	assert.Len(t, records1, 5000)
	assert.Len(t, records2, 8000)
	assert.Len(t, records3, 3000)
}

func TestSplitIntoDays(t *testing.T) { //nolint:funlen // Table-driven test with multiple edge cases
	testCases := []struct {
		name          string
		start         time.Time
		end           time.Time
		expectedCount int
		checkRanges   func(t *testing.T, ranges []TimeRange)
	}{
		{
			name:          "single full day",
			start:         time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC),
			end:           time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC),
			expectedCount: 1,
			checkRanges: func(t *testing.T, ranges []TimeRange) {
				assert.Equal(t, time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC), ranges[0].Start)
				assert.Equal(t, time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC), ranges[0].End)
			},
		},
		{
			name:          "three full days",
			start:         time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC),
			end:           time.Date(2024, 1, 4, 0, 0, 0, 0, time.UTC),
			expectedCount: 3,
		},
		{
			name:          "partial first day",
			start:         time.Date(2024, 1, 1, 10, 0, 0, 0, time.UTC), // 10:00 AM
			end:           time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC),
			expectedCount: 1,
			checkRanges: func(t *testing.T, ranges []TimeRange) {
				// First day should start at 10:00, not midnight
				assert.Equal(t, time.Date(2024, 1, 1, 10, 0, 0, 0, time.UTC), ranges[0].Start)
				assert.Equal(t, time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC), ranges[0].End)
			},
		},
		{
			name:          "partial last day",
			start:         time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC),
			end:           time.Date(2024, 1, 2, 14, 0, 0, 0, time.UTC), // 2:00 PM
			expectedCount: 2,
			checkRanges: func(t *testing.T, ranges []TimeRange) {
				// Last day should end at 14:00, not midnight
				assert.Equal(t, time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC), ranges[1].Start)
				assert.Equal(t, time.Date(2024, 1, 2, 14, 0, 0, 0, time.UTC), ranges[1].End)
			},
		},
		{
			name:          "range less than one day",
			start:         time.Date(2024, 1, 1, 10, 0, 0, 0, time.UTC),
			end:           time.Date(2024, 1, 1, 18, 0, 0, 0, time.UTC),
			expectedCount: 1,
			checkRanges: func(t *testing.T, ranges []TimeRange) {
				assert.Equal(t, time.Date(2024, 1, 1, 10, 0, 0, 0, time.UTC), ranges[0].Start)
				assert.Equal(t, time.Date(2024, 1, 1, 18, 0, 0, 0, time.UTC), ranges[0].End)
			},
		},
		{
			name:          "spans midnight - 3 ranges",
			start:         time.Date(2024, 1, 1, 18, 0, 0, 0, time.UTC),
			end:           time.Date(2024, 1, 3, 6, 0, 0, 0, time.UTC),
			expectedCount: 3,
			checkRanges: func(t *testing.T, ranges []TimeRange) {
				// First: 18:00 to midnight
				assert.Equal(t, time.Date(2024, 1, 1, 18, 0, 0, 0, time.UTC), ranges[0].Start)
				assert.Equal(t, time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC), ranges[0].End)
				// Second: full day
				assert.Equal(t, time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC), ranges[1].Start)
				assert.Equal(t, time.Date(2024, 1, 3, 0, 0, 0, 0, time.UTC), ranges[1].End)
				// Third: midnight to 6:00
				assert.Equal(t, time.Date(2024, 1, 3, 0, 0, 0, 0, time.UTC), ranges[2].Start)
				assert.Equal(t, time.Date(2024, 1, 3, 6, 0, 0, 0, time.UTC), ranges[2].End)
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ranges := splitIntoDays(tc.start, tc.end)

			assert.Len(t, ranges, tc.expectedCount, "should split into expected number of ranges")

			if tc.checkRanges != nil {
				tc.checkRanges(t, ranges)
			}

			// Verify ranges are contiguous (no gaps or overlaps)
			for i := 0; i < len(ranges)-1; i++ {
				assert.Equal(t, ranges[i].End, ranges[i+1].Start,
					"range %d end should equal range %d start", i, i+1)
			}

			// Verify first and last match requested
			assert.Equal(t, tc.start, ranges[0].Start, "first range should start at requested start")
			assert.Equal(t, tc.end, ranges[len(ranges)-1].End, "last range should end at requested end")
		})
	}
}

func TestOrchestrator_Resume_SkipsCompletedDays(t *testing.T) {
	// Given: Day 1 already complete (final file exists)
	client := &mockClient{
		countResults: []int{
			0,    // Validation query
			5000, // Day 2
			3000, // Day 3
		},
		searchResults: []searchResult{
			{records: generateRecords(5000)}, // Day 2
			{records: generateRecords(3000)}, // Day 3
		},
	}

	fs := afero.NewMemMapFs()
	config := &Config{
		Workers:      1,
		MaxResults:   testMaxResults,
		MinTimeRange: testMinTimeRange,
		Query:        testQuery,
	}

	orchestrator := NewOrchestrator(client, fs, fs, config, slog.New(slog.NewTextHandler(io.Discard, nil)))

	start := testBaseTime
	end := start.Add(3 * 24 * time.Hour) // 3 days

	// Pre-create Day 1 final file (simulates previous completed export)
	day1 := WorkItem{Start: start, End: start.Add(24 * time.Hour)}
	day1FinalFile := FinalFileName(day1)
	err := WriteRecordsToFile(fs, day1FinalFile, generateRecords(1000))
	require.NoError(t, err)

	// When: Running export (resume scenario)
	err = orchestrator.Run(context.Background(), start, end)
	require.NoError(t, err)

	// Then: Should skip Day 1, only process Days 2 and 3
	// Client calls: 1 validation + 2 days = 3 count calls
	assert.Equal(t, 3, client.countCalls, "should make validation + Days 2 and 3")
	assert.Equal(t, 2, client.searchCalls, "should only fetch Days 2 and 3")

	// All 3 day files should exist
	day2 := WorkItem{Start: start.Add(24 * time.Hour), End: start.Add(48 * time.Hour)}
	day3 := WorkItem{Start: start.Add(48 * time.Hour), End: start.Add(72 * time.Hour)}

	assert.True(t, fileExists(fs, FinalFileName(day1)), "Day 1 should still exist")
	assert.True(t, fileExists(fs, FinalFileName(day2)), "Day 2 should be created")
	assert.True(t, fileExists(fs, FinalFileName(day3)), "Day 3 should be created")
}

func TestOrchestrator_Resume_CombinedDayAndSplitLevel(t *testing.T) {
	// Given: Day 1 complete (final file), Day 2 has Q1 temp file
	client := &mockClient{
		countResults: []int{
			0,     // Validation query
			35000, // Day 2 - needs 4 splits
			8750,  // Day 2 Q2 (Q1 will be skipped)
			8750,  // Day 2 Q3
			8750,  // Day 2 Q4
			5000,  // Day 3
		},
		searchResults: []searchResult{
			{records: generateRecords(8750)}, // Day 2 Q2
			{records: generateRecords(8750)}, // Day 2 Q3
			{records: generateRecords(8750)}, // Day 2 Q4
			{records: generateRecords(5000)}, // Day 3
		},
	}

	tempFs := afero.NewMemMapFs()
	outputFs := afero.NewMemMapFs()

	config := &Config{
		Workers:      1,
		MaxResults:   testMaxResults,
		MinTimeRange: testMinTimeRange,
		Query:        testQuery,
	}

	orchestrator := NewOrchestrator(client, tempFs, outputFs, config, slog.New(slog.NewTextHandler(io.Discard, nil)))

	start := testBaseTime
	end := start.Add(3 * 24 * time.Hour)

	// Pre-create Day 1 final file (completed in previous run)
	day1 := WorkItem{Start: start, End: start.Add(24 * time.Hour)}
	err := WriteRecordsToFile(outputFs, FinalFileName(day1), generateRecords(1000))
	require.NoError(t, err)

	// Pre-create Day 2 Q1 temp file (partial completion from previous run)
	day2Start := start.Add(24 * time.Hour)
	q1 := WorkItem{Start: day2Start, End: day2Start.Add(6 * time.Hour)}
	err = WriteRecordsToFile(tempFs, TempFileName(q1), generateRecords(8750))
	require.NoError(t, err)

	// When: Running export (resume)
	err = orchestrator.Run(context.Background(), start, end)
	require.NoError(t, err)

	// Then: Should skip Day 1 entirely, skip Day 2 Q1, fetch rest
	// Count: Validation + Day 2 full + Q2 + Q3 + Q4 + Day 3 = 6 (Day 1 skipped, Q1 skipped doesn't need count)
	assert.Equal(t, 6, client.countCalls, "validation + Day 2 (full+splits) + Day 3")

	// Search: Q2 + Q3 + Q4 + Day 3 = 4
	assert.Equal(t, 4, client.searchCalls, "should skip Day 1 and Day 2 Q1")

	// All 3 final files should exist
	day2 := WorkItem{Start: start.Add(24 * time.Hour), End: start.Add(48 * time.Hour)}
	day3 := WorkItem{Start: start.Add(48 * time.Hour), End: start.Add(72 * time.Hour)}

	assert.True(t, fileExists(outputFs, FinalFileName(day1)), "Day 1 final should exist")
	assert.True(t, fileExists(outputFs, FinalFileName(day2)), "Day 2 final should exist (aggregated)")
	assert.True(t, fileExists(outputFs, FinalFileName(day3)), "Day 3 final should exist")

	// Temp files should be cleaned up after aggregation
	assert.False(t, fileExists(tempFs, TempFileName(q1)), "Q1 temp should be removed after aggregation")
}

func TestOrchestrator_WorkerCount_FewerDaysThanWorkers(t *testing.T) {
	// Given: 2 days to process but 5 workers configured
	client := &mockClient{
		countResults: []int{
			0,    // Validation query
			5000, // Day 1
			3000, // Day 2
		},
		searchResults: []searchResult{
			{records: generateRecords(5000)}, // Day 1
			{records: generateRecords(3000)}, // Day 2
		},
	}

	fs := afero.NewMemMapFs()
	config := &Config{
		Workers:      5, // More workers than days
		MaxResults:   testMaxResults,
		MinTimeRange: testMinTimeRange,
		Query:        testQuery,
	}

	// Capture log output to verify worker count
	var logOutput []byte
	logWriter := &logCapture{output: &logOutput}
	logger := slog.New(slog.NewTextHandler(logWriter, nil))

	orchestrator := NewOrchestrator(client, fs, fs, config, logger)

	start := testBaseTime
	end := start.Add(2 * 24 * time.Hour) // 2 days

	// When: Running export
	err := orchestrator.Run(context.Background(), start, end)

	// Then: Should succeed
	require.NoError(t, err)

	// Should only spawn 2 workers (not 5)
	logString := string(logOutput)
	assert.Contains(t, logString, "started workers", "should log worker start")
	assert.Contains(t, logString, "count=2", "should spawn only 2 workers for 2 days")

	// Verify both day files were created
	day1 := WorkItem{Start: start, End: start.Add(24 * time.Hour)}
	day2 := WorkItem{Start: start.Add(24 * time.Hour), End: start.Add(48 * time.Hour)}

	assert.True(t, fileExists(fs, FinalFileName(day1)), "Day 1 should be created")
	assert.True(t, fileExists(fs, FinalFileName(day2)), "Day 2 should be created")
}

func TestOrchestrator_WorkerCount_MoreDaysThanWorkers(t *testing.T) {
	// Given: 5 days to process but only 2 workers configured
	client := &mockClient{
		countResults: []int{
			0,    // Validation query
			1000, // Day 1
			2000, // Day 2
			3000, // Day 3
			4000, // Day 4
			5000, // Day 5
		},
		searchResults: []searchResult{
			{records: generateRecords(1000)}, // Day 1
			{records: generateRecords(2000)}, // Day 2
			{records: generateRecords(3000)}, // Day 3
			{records: generateRecords(4000)}, // Day 4
			{records: generateRecords(5000)}, // Day 5
		},
	}

	fs := afero.NewMemMapFs()
	config := &Config{
		Workers:      2, // Fewer workers than days
		MaxResults:   testMaxResults,
		MinTimeRange: testMinTimeRange,
		Query:        testQuery,
	}

	// Capture log output to verify worker count
	var logOutput []byte
	logWriter := &logCapture{output: &logOutput}
	logger := slog.New(slog.NewTextHandler(logWriter, nil))

	orchestrator := NewOrchestrator(client, fs, fs, config, logger)

	start := testBaseTime
	end := start.Add(5 * 24 * time.Hour) // 5 days

	// When: Running export
	err := orchestrator.Run(context.Background(), start, end)

	// Then: Should succeed
	require.NoError(t, err)

	// Should spawn exactly 2 workers (as configured)
	logString := string(logOutput)
	assert.Contains(t, logString, "started workers", "should log worker start")
	assert.Contains(t, logString, "count=2", "should spawn configured 2 workers")

	// Verify all 5 day files were created
	for i := 0; i < 5; i++ {
		dayStart := start.Add(time.Duration(i) * 24 * time.Hour)
		dayEnd := start.Add(time.Duration(i+1) * 24 * time.Hour)
		day := WorkItem{Start: dayStart, End: dayEnd}
		assert.True(t, fileExists(fs, FinalFileName(day)), fmt.Sprintf("Day %d should be created", i+1))
	}
}

func TestOrchestrator_WorkerCount_ResumeWithFewerRemainingDays(t *testing.T) {
	// Given: 3 days total, but Day 1 already complete, 5 workers configured
	client := &mockClient{
		countResults: []int{
			0,    // Validation query
			3000, // Day 2
			4000, // Day 3
		},
		searchResults: []searchResult{
			{records: generateRecords(3000)}, // Day 2
			{records: generateRecords(4000)}, // Day 3
		},
	}

	fs := afero.NewMemMapFs()
	config := &Config{
		Workers:      5, // More workers than remaining days
		MaxResults:   testMaxResults,
		MinTimeRange: testMinTimeRange,
		Query:        testQuery,
	}

	// Capture log output to verify worker count
	var logOutput []byte
	logWriter := &logCapture{output: &logOutput}
	logger := slog.New(slog.NewTextHandler(logWriter, nil))

	orchestrator := NewOrchestrator(client, fs, fs, config, logger)

	start := testBaseTime
	end := start.Add(3 * 24 * time.Hour) // 3 days

	// Pre-create Day 1 final file (simulates previous completed export)
	day1 := WorkItem{Start: start, End: start.Add(24 * time.Hour)}
	err := WriteRecordsToFile(fs, FinalFileName(day1), generateRecords(1000))
	require.NoError(t, err)

	// When: Running export (resume scenario)
	err = orchestrator.Run(context.Background(), start, end)
	require.NoError(t, err)

	// Then: Should only spawn 2 workers for 2 remaining days (not 5)
	logString := string(logOutput)
	assert.Contains(t, logString, "started workers", "should log worker start")
	assert.Contains(t, logString, "count=2", "should spawn only 2 workers for 2 remaining days")
	assert.Contains(t, logString, "to_process=2", "should log 2 days to process")

	// Verify Day 1 still exists and Days 2,3 were created
	day2 := WorkItem{Start: start.Add(24 * time.Hour), End: start.Add(48 * time.Hour)}
	day3 := WorkItem{Start: start.Add(48 * time.Hour), End: start.Add(72 * time.Hour)}

	assert.True(t, fileExists(fs, FinalFileName(day1)), "Day 1 should still exist")
	assert.True(t, fileExists(fs, FinalFileName(day2)), "Day 2 should be created")
	assert.True(t, fileExists(fs, FinalFileName(day3)), "Day 3 should be created")
}

// logCapture captures log output for testing
type logCapture struct {
	output *[]byte
}

func (lc *logCapture) Write(p []byte) (n int, err error) {
	*lc.output = append(*lc.output, p...)
	return len(p), nil
}
