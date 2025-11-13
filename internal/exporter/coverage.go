package exporter

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/miguelbernadi/quickwit-exporter/internal/client"
)

// QuickwitClient defines the interface for interacting with Quickwit API
type QuickwitClient interface {
	GetTotalCount(ctx context.Context, start, end int64, query string) (int, error)
	Search(ctx context.Context, start, end int64, query string, maxHits, offset int) ([]client.Record, error)
}

// TimeRange represents a time range with start and end boundaries
type TimeRange struct {
	Start time.Time
	End   time.Time
}

// WorkItem represents a unit of work (time range to export)
type WorkItem struct {
	Start time.Time
	End   time.Time
}

// ID returns a unique identifier for this work item based on timestamp range
func (w WorkItem) ID() string {
	return fmt.Sprintf("%d-%d", w.Start.Unix(), w.End.Unix())
}

// TempFileName returns the temporary file name for a work item
func TempFileName(w WorkItem) string {
	return fmt.Sprintf("export_%s.jsonl.gz.tmp", w.ID())
}

// FinalFileName returns the final output file name for a work item
func FinalFileName(w WorkItem) string {
	return fmt.Sprintf("export_%s.jsonl.gz", w.ID())
}

// CoversRange checks if the completed items form continuous coverage of the requested range
func CoversRange(items []WorkItem, requested TimeRange) bool {
	// Empty list doesn't cover anything
	if len(items) == 0 {
		return false
	}

	// Sort items by start time
	sorted := make([]WorkItem, len(items))
	copy(sorted, items)
	sortWorkItems(sorted)

	// Check: First item starts at requested start
	if !sorted[0].Start.Equal(requested.Start) {
		return false
	}

	// Check: Each item connects to the next (no gaps)
	for i := 0; i < len(sorted)-1; i++ {
		if !sorted[i].End.Equal(sorted[i+1].Start) {
			return false // Gap between items
		}
	}

	// Check: Last item ends at requested end
	if !sorted[len(sorted)-1].End.Equal(requested.End) {
		return false
	}

	return true
}

func sortWorkItems(items []WorkItem) {
	sort.Slice(items, func(i, j int) bool {
		return items[i].Start.Before(items[j].Start)
	})
}
