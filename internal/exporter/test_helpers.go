package exporter

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"sync"
	"time"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"

	"github.com/miguelbernadi/quickwit-exporter/internal/client"
)

// Test configuration constants
const (
	testQuery        = "test"
	testMaxResults   = 10000
	testMinTimeRange = 1 * time.Second
)

var testBaseTime = time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)

// generateRecords creates test records
func generateRecords(count int) []client.Record {
	records := make([]client.Record, count)
	for i := 0; i < count; i++ {
		records[i] = client.Record{
			"id":        i,
			"timestamp": time.Now().Unix(),
			"message":   "test record",
		}
	}
	return records
}

// Mock client for testing (thread-safe)
type mockClient struct {
	mu            sync.Mutex
	countResult   int
	countResults  []int
	countError    error
	searchResults []searchResult
	searchCalls   int
	countCalls    int
	onSearch      func(start, end int64)
}

type searchResult struct {
	records []client.Record
	err     error
}

func (m *mockClient) GetTotalCount(ctx context.Context, _, _ int64, _ string) (int, error) {
	select {
	case <-ctx.Done():
		return 0, ctx.Err()
	default:
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	m.countCalls++

	if m.countError != nil {
		return 0, m.countError
	}

	if len(m.countResults) > 0 {
		if m.countCalls-1 < len(m.countResults) {
			return m.countResults[m.countCalls-1], nil
		}
		return m.countResults[len(m.countResults)-1], nil
	}

	return m.countResult, nil
}

func (m *mockClient) Search(_ context.Context, start, end int64, _ string, _, _ int) ([]client.Record, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.onSearch != nil {
		m.onSearch(start, end)
	}

	m.searchCalls++

	if m.searchCalls > len(m.searchResults) {
		return []client.Record{}, nil
	}

	result := m.searchResults[m.searchCalls-1]
	return result.records, result.err
}

// fileExists checks if a file exists
func fileExists(fs afero.Fs, path string) bool {
	exists, _ := afero.Exists(fs, path)
	return exists
}

// readCompressedJSONL reads and decompresses a JSONL file, returning all records
func readCompressedJSONL(t testingT, fs afero.Fs, path string) []client.Record {
	file, err := fs.Open(path)
	require.NoError(t, err)
	defer func() { _ = file.Close() }()

	gzReader, err := gzip.NewReader(file)
	require.NoError(t, err)
	defer func() { _ = gzReader.Close() }()

	var records []client.Record
	decoder := json.NewDecoder(gzReader)
	for {
		var record client.Record
		if err := decoder.Decode(&record); err == io.EOF {
			break
		} else if err != nil {
			require.NoError(t, err)
		}
		records = append(records, record)
	}

	return records
}

// writeTempFile writes a temp file for a work item (simulates worker completion)
func writeTempFile(t testingT, fs afero.Fs, item WorkItem, records []client.Record) {
	err := WriteRecordsToFile(fs, TempFileName(item), records)
	require.NoError(t, err)
}

// testingT is an interface for testing.T to avoid circular dependency
type testingT interface {
	Errorf(format string, args ...interface{})
	FailNow()
	Helper()
}
