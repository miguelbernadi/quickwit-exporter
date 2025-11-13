package exporter

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Test helper to create worker with standard test config
func newTestWorker(client QuickwitClient, fs afero.Fs, completions chan<- WorkItem) *Worker {
	// Use no-op logger for tests (discards all logs)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	return &Worker{
		workerID:     0, // Test worker ID
		client:       client,
		tempFs:       fs,
		query:        testQuery,
		maxResults:   testMaxResults,
		minTimeRange: testMinTimeRange,
		localQueue:   make(chan WorkItem, 100),
		completions:  completions,
		logger:       logger,
	}
}

func TestWorker_SimpleItem_FetchDirectly(t *testing.T) {
	// Given: A work item with 5000 records (under limit)
	client := &mockClient{
		countResult: 5000,
		searchResults: []searchResult{
			{records: generateRecords(5000)},
		},
	}

	fs := afero.NewMemMapFs()
	completions := make(chan WorkItem, 10)
	worker := newTestWorker(client, fs, completions)

	item := WorkItem{
		Start: testBaseTime,
		End:   testBaseTime.Add(1 * time.Hour),
	}

	// When: Processing the item
	err := worker.processItem(context.Background(), item)

	// Then: Should fetch and write directly
	require.NoError(t, err)

	// Temp file should be created
	tempFile := TempFileName(item)
	exists, _ := afero.Exists(fs, tempFile)
	assert.True(t, exists, "temp file should be written")

	// Completion should be sent
	select {
	case completed := <-completions:
		assert.Equal(t, item.Start, completed.Start)
		assert.Equal(t, item.End, completed.End)
	default:
		t.Fatal("completion should be sent to channel")
	}
}

func TestWorker_ItemNeedsSplit_UsesLocalQueue(t *testing.T) {
	// Given: An item with 35000 records (needs 4 splits)
	client := &mockClient{
		countResults: []int{
			35000,                  // Full range
			8750, 8750, 8750, 8750, // Each quarter
		},
		searchResults: []searchResult{
			{records: generateRecords(8750)},
			{records: generateRecords(8750)},
			{records: generateRecords(8750)},
			{records: generateRecords(8750)},
		},
	}

	fs := afero.NewMemMapFs()
	completions := make(chan WorkItem, 10)
	worker := newTestWorker(client, fs, completions)

	item := WorkItem{
		Start: testBaseTime,
		End:   testBaseTime.Add(24 * time.Hour),
	}

	// When: Processing item that needs splitting
	err := worker.processItem(context.Background(), item)

	// Then: Should split into local queue
	require.NoError(t, err)

	// Local queue should have 4 items
	assert.Equal(t, 4, len(worker.localQueue), "should enqueue 4 splits to local queue")

	// Process all splits from local queue
	for len(worker.localQueue) > 0 {
		split := <-worker.localQueue
		err := worker.processItem(context.Background(), split)
		require.NoError(t, err)
	}

	// Should have 4 temp files (one per quarter)
	q1 := WorkItem{Start: testBaseTime, End: testBaseTime.Add(6 * time.Hour)}
	q2 := WorkItem{Start: testBaseTime.Add(6 * time.Hour), End: testBaseTime.Add(12 * time.Hour)}
	q3 := WorkItem{Start: testBaseTime.Add(12 * time.Hour), End: testBaseTime.Add(18 * time.Hour)}
	q4 := WorkItem{Start: testBaseTime.Add(18 * time.Hour), End: testBaseTime.Add(24 * time.Hour)}

	assert.True(t, fileExists(fs, TempFileName(q1)), "q1 temp should exist")
	assert.True(t, fileExists(fs, TempFileName(q2)), "q2 temp should exist")
	assert.True(t, fileExists(fs, TempFileName(q3)), "q3 temp should exist")
	assert.True(t, fileExists(fs, TempFileName(q4)), "q4 temp should exist")

	// Should have 4 completions
	assert.Equal(t, 4, len(completions), "should send 4 completions")
}

func TestWorker_EmptyRange_SkipsAndContinues(t *testing.T) {
	// Given: An item with 0 records
	client := &mockClient{
		countResult: 0,
	}

	fs := afero.NewMemMapFs()
	completions := make(chan WorkItem, 10)
	worker := newTestWorker(client, fs, completions)

	item := WorkItem{
		Start: testBaseTime,
		End:   testBaseTime.Add(1 * time.Hour),
	}

	// When: Processing empty item
	err := worker.processItem(context.Background(), item)

	// Then: Should return without error
	require.NoError(t, err)

	// No temp file should be created
	tempFile := TempFileName(item)
	exists, _ := afero.Exists(fs, tempFile)
	assert.False(t, exists, "should not create temp file for empty range")

	// No completion sent (range was empty)
	assert.Equal(t, 0, len(completions), "should not send completion for empty range")
}

func TestWorker_Run_ProcessesFromSharedQueue(t *testing.T) {
	// Given: 2 simple items in shared queue
	client := &mockClient{
		countResults: []int{5000, 3000},
		searchResults: []searchResult{
			{records: generateRecords(5000)},
			{records: generateRecords(3000)},
		},
	}

	fs := afero.NewMemMapFs()
	completions := make(chan WorkItem, 10)
	worker := newTestWorker(client, fs, completions)

	sharedQueue := make(chan WorkItem, 10)
	item1 := WorkItem{Start: testBaseTime, End: testBaseTime.Add(1 * time.Hour)}
	item2 := WorkItem{Start: testBaseTime.Add(1 * time.Hour), End: testBaseTime.Add(2 * time.Hour)}

	sharedQueue <- item1
	sharedQueue <- item2
	close(sharedQueue) // Signal no more work

	// When: Running worker
	err := worker.Run(context.Background(), sharedQueue)

	// Then: Should process both items
	require.NoError(t, err)

	// Should have 2 temp files
	assert.True(t, fileExists(fs, TempFileName(item1)), "item1 temp should exist")
	assert.True(t, fileExists(fs, TempFileName(item2)), "item2 temp should exist")

	// Should have 2 completions
	assert.Equal(t, 2, len(completions), "should send 2 completions")
}

func TestWorker_Run_ContextCancellation_StopsImmediately(t *testing.T) {
	// Given: A cancelled context and items in queue
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // Cancel immediately

	client := &mockClient{
		countResult: 5000,
	}

	fs := afero.NewMemMapFs()
	completions := make(chan WorkItem, 10)
	worker := newTestWorker(client, fs, completions)

	sharedQueue := make(chan WorkItem, 10)
	sharedQueue <- WorkItem{Start: testBaseTime, End: testBaseTime.Add(1 * time.Hour)}

	// When: Running with cancelled context
	err := worker.Run(ctx, sharedQueue)

	// Then: Should return context error
	require.Error(t, err)
	assert.ErrorIs(t, err, context.Canceled)

	// Should not have processed any items
	assert.Equal(t, 0, len(completions), "should not process items after cancellation")
}

func TestWorker_NestedSubdivision_DeepSplitting(t *testing.T) {
	// Given: Item where one split (quarter 3) needs further subdivision
	// Day: 35K records, Q3 has 15K (needs split)
	client := &mockClient{
		countResults: []int{
			35000, // Full day
			8750,  // Q1
			8750,  // Q2
			15000, // Q3 - TOO MANY
			7500,  // Q3a (after Q3 splits)
			7500,  // Q3b (after Q3 splits)
			2500,  // Q4
		},
		searchResults: []searchResult{
			{records: generateRecords(8750)}, // Q1
			{records: generateRecords(8750)}, // Q2
			{records: generateRecords(7500)}, // Q3a
			{records: generateRecords(7500)}, // Q3b
			{records: generateRecords(2500)}, // Q4
		},
	}

	fs := afero.NewMemMapFs()
	completions := make(chan WorkItem, 10)
	worker := newTestWorker(client, fs, completions)

	item := WorkItem{
		Start: testBaseTime,
		End:   testBaseTime.Add(24 * time.Hour),
	}

	// When: Processing with nested subdivision
	err := worker.processItem(context.Background(), item)
	require.NoError(t, err)

	// Process all items from local queue (including nested splits)
	for len(worker.localQueue) > 0 {
		split := <-worker.localQueue
		err := worker.processItem(context.Background(), split)
		require.NoError(t, err)
	}

	// Then: Should have 5 temp files (Q1, Q2, Q3a, Q3b, Q4)
	assert.Equal(t, 5, len(completions), "should send 5 completions (4 quarters + 1 sub-split)")

	// Verify Q3 was split into Q3a and Q3b
	q3a := WorkItem{Start: testBaseTime.Add(12 * time.Hour), End: testBaseTime.Add(15 * time.Hour)}
	q3b := WorkItem{Start: testBaseTime.Add(15 * time.Hour), End: testBaseTime.Add(18 * time.Hour)}

	assert.True(t, fileExists(fs, TempFileName(q3a)), "Q3a temp should exist")
	assert.True(t, fileExists(fs, TempFileName(q3b)), "Q3b temp should exist")
}

func TestWorker_Run_ErrorInSharedItem_ContinuesProcessing(t *testing.T) {
	// Given: First item fails, second succeeds
	client := &mockClient{
		countResults: []int{
			5000, // First item
			3000, // Second item
		},
		searchResults: []searchResult{
			{err: assert.AnError},            // First item fails
			{records: generateRecords(3000)}, // Second succeeds
		},
	}

	fs := afero.NewMemMapFs()
	completions := make(chan WorkItem, 10)
	worker := newTestWorker(client, fs, completions)

	sharedQueue := make(chan WorkItem, 10)
	item1 := WorkItem{Start: testBaseTime, End: testBaseTime.Add(1 * time.Hour)}
	item2 := WorkItem{Start: testBaseTime.Add(1 * time.Hour), End: testBaseTime.Add(2 * time.Hour)}

	sharedQueue <- item1
	sharedQueue <- item2
	close(sharedQueue)

	// When: Running worker (first item fails, second succeeds)
	err := worker.Run(context.Background(), sharedQueue)

	// Then: Should complete without error (logs error but continues)
	require.NoError(t, err, "worker should not return error, just log it")

	// Second item should succeed
	assert.True(t, fileExists(fs, TempFileName(item2)), "item2 should be written")

	// Should have 1 completion (only successful item)
	assert.Equal(t, 1, len(completions), "should send 1 completion")
}

func TestWorker_Run_ErrorInLocalItem_ContinuesProcessing(t *testing.T) {
	// Given: Item that splits, one split fails
	client := &mockClient{
		countResults: []int{
			25000, // Full range - needs 3 splits
			8333,  // Split 1
			8333,  // Split 2
			8334,  // Split 3
		},
		searchResults: []searchResult{
			{records: generateRecords(8333)}, // Split 1 succeeds
			{err: assert.AnError},            // Split 2 fails
			{records: generateRecords(8334)}, // Split 3 succeeds
		},
	}

	fs := afero.NewMemMapFs()
	completions := make(chan WorkItem, 10)
	worker := newTestWorker(client, fs, completions)

	sharedQueue := make(chan WorkItem, 10)
	item := WorkItem{Start: testBaseTime, End: testBaseTime.Add(24 * time.Hour)}

	sharedQueue <- item
	close(sharedQueue)

	// When: Running worker (one split fails)
	err := worker.Run(context.Background(), sharedQueue)

	// Then: Should complete without error (logs error but continues)
	require.NoError(t, err, "worker should not return error, just log it")

	// Should have 2 completions (splits 1 and 3)
	assert.Equal(t, 2, len(completions), "should send 2 completions for successful splits")
}

func TestWorker_Run_LocalQueueDrained_WhenSharedCloses(t *testing.T) {
	// Given: Item in shared that splits into local queue
	client := &mockClient{
		countResults: []int{
			15000, // Needs 2 splits
			7500,  // Split 1
			7500,  // Split 2
		},
		searchResults: []searchResult{
			{records: generateRecords(7500)},
			{records: generateRecords(7500)},
		},
	}

	fs := afero.NewMemMapFs()
	completions := make(chan WorkItem, 10)
	worker := newTestWorker(client, fs, completions)

	sharedQueue := make(chan WorkItem, 10)
	item := WorkItem{Start: testBaseTime, End: testBaseTime.Add(12 * time.Hour)}

	sharedQueue <- item
	close(sharedQueue) // Close immediately after adding

	// When: Running worker
	err := worker.Run(context.Background(), sharedQueue)

	// Then: Should process item from shared, split it, then drain local queue
	require.NoError(t, err)

	// Should have processed both splits from local queue
	assert.Equal(t, 2, len(completions), "should drain local queue after shared closes")
}

func TestWorker_Resume_SkipsExistingSplits(t *testing.T) {
	// Given: Split Q1 already exists in temp directory
	client := &mockClient{
		countResults: []int{
			35000, // Full day - needs 4 splits
			8750,  // Q2 (Q1 will be skipped)
			8750,  // Q3
			8750,  // Q4
		},
		searchResults: []searchResult{
			{records: generateRecords(8750)}, // Q2
			{records: generateRecords(8750)}, // Q3
			{records: generateRecords(8750)}, // Q4
		},
	}

	fs := afero.NewMemMapFs()
	completions := make(chan WorkItem, 10)
	worker := newTestWorker(client, fs, completions)

	// Pre-create Q1 temp file (simulates previous partial export)
	q1 := WorkItem{Start: testBaseTime, End: testBaseTime.Add(6 * time.Hour)}
	err := WriteRecordsToFile(fs, TempFileName(q1), generateRecords(8750))
	require.NoError(t, err)

	item := WorkItem{
		Start: testBaseTime,
		End:   testBaseTime.Add(24 * time.Hour),
	}

	// When: Processing item that needs splitting
	err = worker.processItem(context.Background(), item)
	require.NoError(t, err)

	// Process all splits from local queue
	for len(worker.localQueue) > 0 {
		split := <-worker.localQueue
		err := worker.processItem(context.Background(), split)
		require.NoError(t, err)
	}

	// Then: Should only fetch Q2, Q3, Q4 (Q1 was skipped)
	// Count: Full day + Q2 + Q3 + Q4 = 4 (not 5, because Q1 skipped)
	assert.Equal(t, 4, client.countCalls, "should skip count check for existing Q1")
	// Search: Q2 + Q3 + Q4 = 3 (Q1 skipped)
	assert.Equal(t, 3, client.searchCalls, "should skip fetch for existing Q1")

	// Should have 4 completions (Q1 from existing file + Q2 + Q3 + Q4 from fetch)
	assert.Equal(t, 4, len(completions), "should send completion for all 4 quarters including skipped")

	// All 4 temp files should exist
	q2 := WorkItem{Start: testBaseTime.Add(6 * time.Hour), End: testBaseTime.Add(12 * time.Hour)}
	q3 := WorkItem{Start: testBaseTime.Add(12 * time.Hour), End: testBaseTime.Add(18 * time.Hour)}
	q4 := WorkItem{Start: testBaseTime.Add(18 * time.Hour), End: testBaseTime.Add(24 * time.Hour)}

	assert.True(t, fileExists(fs, TempFileName(q1)), "Q1 temp should exist (pre-existing)")
	assert.True(t, fileExists(fs, TempFileName(q2)), "Q2 temp should exist (newly created)")
	assert.True(t, fileExists(fs, TempFileName(q3)), "Q3 temp should exist (newly created)")
	assert.True(t, fileExists(fs, TempFileName(q4)), "Q4 temp should exist (newly created)")
}

func TestTimeRangeTooSmallError_ErrorMessage(t *testing.T) {
	// Given: A TimeRangeTooSmallError
	err := &TimeRangeTooSmallError{
		Duration:    5 * time.Second,
		RecordCount: 15000,
		Limit:       10000,
	}

	// When: Getting error message
	msg := err.Error()

	// Then: Should contain all relevant information
	assert.Contains(t, msg, "time range too small to subdivide")
	assert.Contains(t, msg, "5s")
	assert.Contains(t, msg, "15000 records")
	assert.Contains(t, msg, "limit: 10000")
}

func TestTimeRangeTooSmallError_Is(t *testing.T) {
	// Given: Two TimeRangeTooSmallError instances
	err1 := &TimeRangeTooSmallError{
		Duration:    5 * time.Second,
		RecordCount: 15000,
		Limit:       10000,
	}

	err2 := &TimeRangeTooSmallError{
		Duration:    3 * time.Second,
		RecordCount: 20000,
		Limit:       10000,
	}

	// When: Checking if they match the error type
	// Then: errors.Is should match both as the same type
	assert.ErrorIs(t, err1, err2, "should match TimeRangeTooSmallError type")
	assert.ErrorIs(t, err1, &TimeRangeTooSmallError{}, "should match empty instance")
}

func TestWorker_RangeCannotBeSubdivided_ReturnsError(t *testing.T) {
	// Given: A range at minimum duration with too many records
	client := &mockClient{
		countResult: 15000, // Above limit
	}
	fs := afero.NewMemMapFs()
	completions := make(chan WorkItem, 10)

	worker := newTestWorker(client, fs, completions)
	worker.minTimeRange = 5 * time.Second

	// Item exactly at minimum duration (cannot be subdivided)
	item := WorkItem{
		Start: testBaseTime,
		End:   testBaseTime.Add(5 * time.Second), // Exactly minTimeRange
	}

	// When: Processing item that needs splitting but can't
	err := worker.processItem(context.Background(), item)

	// Then: Should return TimeRangeTooSmallError
	require.Error(t, err)
	assert.ErrorIs(t, err, &TimeRangeTooSmallError{})

	// Verify error details
	var tooSmallErr *TimeRangeTooSmallError
	assert.ErrorAs(t, err, &tooSmallErr)
	assert.Equal(t, 5*time.Second, tooSmallErr.Duration)
	assert.Equal(t, 15000, tooSmallErr.RecordCount)
	assert.Equal(t, testMaxResults, tooSmallErr.Limit)

	// Should not write any files or send completions
	assert.Empty(t, completions)
	files, _ := afero.ReadDir(fs, "/")
	assert.Empty(t, files)
}

func TestWorker_RangeBelowMinimum_ReturnsError(t *testing.T) {
	// Given: A range smaller than minimum with too many records
	client := &mockClient{
		countResult: 12000, // Above limit
	}
	fs := afero.NewMemMapFs()
	completions := make(chan WorkItem, 10)

	worker := newTestWorker(client, fs, completions)
	worker.minTimeRange = 10 * time.Second

	// Item below minimum duration
	item := WorkItem{
		Start: testBaseTime,
		End:   testBaseTime.Add(3 * time.Second), // Less than minTimeRange
	}

	// When: Processing item
	err := worker.processItem(context.Background(), item)

	// Then: Should return TimeRangeTooSmallError
	require.Error(t, err)
	assert.ErrorIs(t, err, &TimeRangeTooSmallError{})

	var tooSmallErr *TimeRangeTooSmallError
	assert.ErrorAs(t, err, &tooSmallErr)
	assert.Equal(t, 3*time.Second, tooSmallErr.Duration)
	assert.Equal(t, 12000, tooSmallErr.RecordCount)
}
