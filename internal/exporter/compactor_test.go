package exporter

import (
	"fmt"
	"testing"
	"time"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/miguelbernadi/quickwit-exporter/internal/client"
)

func TestCompactor_SingleItemCompletesRange(t *testing.T) {
	// Given: A requested range and filesystem
	start := testBaseTime
	end := start.Add(24 * time.Hour)

	requested := []TimeRange{
		{Start: start, End: end},
	}

	fs := afero.NewMemMapFs()
	compactor := NewCompactor(requested, fs, fs)

	// First, write a temp file for this range (simulating worker completion)
	item := WorkItem{Start: start, End: end}
	writeTempFile(t, fs, item, generateRecords(1000))

	// When: Processing the completion
	err := compactor.ProcessCompletion(item)

	// Then: Should aggregate immediately
	require.NoError(t, err)

	// Output file should exist
	outputFile := "export_" + item.ID() + ".jsonl.gz"
	exists, err := afero.Exists(fs, outputFile)
	require.NoError(t, err)
	assert.True(t, exists, "output file should be created")

	// Temp file should be removed
	tempExists, _ := afero.Exists(fs, TempFileName(item))
	assert.False(t, tempExists, "temp file should be cleaned up")
}

func TestCompactor_MultipleItems_LastTriggersAggregation(t *testing.T) {
	// Given: A day split into 4 quarters
	start := testBaseTime
	end := start.Add(24 * time.Hour)

	requested := []TimeRange{
		{Start: start, End: end},
	}

	fs := afero.NewMemMapFs()
	compactor := NewCompactor(requested, fs, fs)

	// Create 4 quarters
	q1 := WorkItem{Start: start, End: start.Add(6 * time.Hour)}
	q2 := WorkItem{Start: start.Add(6 * time.Hour), End: start.Add(12 * time.Hour)}
	q3 := WorkItem{Start: start.Add(12 * time.Hour), End: start.Add(18 * time.Hour)}
	q4 := WorkItem{Start: start.Add(18 * time.Hour), End: end}

	// Write temp files for each quarter
	writeTempFile(t, fs, q1, generateRecords(100))
	writeTempFile(t, fs, q2, generateRecords(100))
	writeTempFile(t, fs, q3, generateRecords(100))
	writeTempFile(t, fs, q4, generateRecords(100))

	// When: Processing completions (last one triggers aggregation)
	require.NoError(t, compactor.ProcessCompletion(q1))
	require.NoError(t, compactor.ProcessCompletion(q2))
	require.NoError(t, compactor.ProcessCompletion(q3))

	// After 3 quarters, should not aggregate yet
	outputFile := fmt.Sprintf("export_%d-%d.jsonl.gz", start.Unix(), end.Unix())
	exists, _ := afero.Exists(fs, outputFile)
	assert.False(t, exists, "should not aggregate until complete")

	// Last quarter completes the range
	require.NoError(t, compactor.ProcessCompletion(q4))

	// Then: Should aggregate now
	exists, err := afero.Exists(fs, outputFile)
	require.NoError(t, err)
	assert.True(t, exists, "should aggregate when complete")

	// All temp files should be removed
	assert.False(t, fileExists(fs, TempFileName(q1)), "q1 temp should be removed")
	assert.False(t, fileExists(fs, TempFileName(q2)), "q2 temp should be removed")
	assert.False(t, fileExists(fs, TempFileName(q3)), "q3 temp should be removed")
	assert.False(t, fileExists(fs, TempFileName(q4)), "q4 temp should be removed")
}

func TestCompactor_IncompleteRange_Waits(t *testing.T) {
	// Given: A day with only 3 of 4 quarters complete
	start := testBaseTime
	end := start.Add(24 * time.Hour)

	requested := []TimeRange{
		{Start: start, End: end},
	}

	fs := afero.NewMemMapFs()
	compactor := NewCompactor(requested, fs, fs)

	q1 := WorkItem{Start: start, End: start.Add(6 * time.Hour)}
	q2 := WorkItem{Start: start.Add(6 * time.Hour), End: start.Add(12 * time.Hour)}
	q3 := WorkItem{Start: start.Add(12 * time.Hour), End: start.Add(18 * time.Hour)}

	writeTempFile(t, fs, q1, generateRecords(100))
	writeTempFile(t, fs, q2, generateRecords(100))
	writeTempFile(t, fs, q3, generateRecords(100))

	// When: Processing 3 of 4 quarters
	require.NoError(t, compactor.ProcessCompletion(q1))
	require.NoError(t, compactor.ProcessCompletion(q2))
	require.NoError(t, compactor.ProcessCompletion(q3))

	// Then: Should not aggregate (incomplete)
	outputFile := fmt.Sprintf("export_%d-%d.jsonl.gz", start.Unix(), end.Unix())
	exists, _ := afero.Exists(fs, outputFile)
	assert.False(t, exists, "should not aggregate incomplete range")

	// Temp files should still exist
	assert.True(t, fileExists(fs, TempFileName(q1)), "q1 temp should still exist")
	assert.True(t, fileExists(fs, TempFileName(q2)), "q2 temp should still exist")
	assert.True(t, fileExists(fs, TempFileName(q3)), "q3 temp should still exist")
}

func TestCompactor_ChronologicalOrdering_RecordsInOrder(t *testing.T) {
	// Given: 3 items completed out of order
	start := testBaseTime
	end := start.Add(24 * time.Hour)

	requested := []TimeRange{
		{Start: start, End: end},
	}

	fs := afero.NewMemMapFs()
	compactor := NewCompactor(requested, fs, fs)

	// Create items with identifiable data
	i1 := WorkItem{Start: start, End: start.Add(8 * time.Hour)}
	i2 := WorkItem{Start: start.Add(8 * time.Hour), End: start.Add(16 * time.Hour)}
	i3 := WorkItem{Start: start.Add(16 * time.Hour), End: end}

	writeTempFile(t, fs, i1, []client.Record{{"seq": 1, "time": "first"}})
	writeTempFile(t, fs, i2, []client.Record{{"seq": 2, "time": "second"}})
	writeTempFile(t, fs, i3, []client.Record{{"seq": 3, "time": "third"}})

	// When: Processing out of order (3, 1, 2)
	require.NoError(t, compactor.ProcessCompletion(i3))
	require.NoError(t, compactor.ProcessCompletion(i1))
	require.NoError(t, compactor.ProcessCompletion(i2))

	// Then: Output file should have records in chronological order
	outputFile := fmt.Sprintf("export_%d-%d.jsonl.gz", start.Unix(), end.Unix())
	records := readCompressedJSONL(t, fs, outputFile)

	require.Len(t, records, 3)
	assert.Equal(t, float64(1), records[0]["seq"], "first record should be seq 1")
	assert.Equal(t, float64(2), records[1]["seq"], "second record should be seq 2")
	assert.Equal(t, float64(3), records[2]["seq"], "third record should be seq 3")
}
