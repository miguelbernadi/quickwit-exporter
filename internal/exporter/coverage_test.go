package exporter

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestCoversRange(t *testing.T) { //nolint:funlen // Table-driven test with multiple cases
	start := testBaseTime
	fullDay := start.Add(24 * time.Hour)

	testCases := []struct {
		name        string
		items       []WorkItem
		requested   TimeRange
		shouldCover bool
	}{
		{
			name:        "empty list",
			items:       []WorkItem{},
			requested:   TimeRange{Start: start, End: fullDay},
			shouldCover: false,
		},
		{
			name: "single item exact match",
			items: []WorkItem{
				{Start: start, End: fullDay},
			},
			requested:   TimeRange{Start: start, End: fullDay},
			shouldCover: true,
		},
		{
			name: "multiple items no gaps",
			items: []WorkItem{
				{Start: start, End: start.Add(6 * time.Hour)},
				{Start: start.Add(6 * time.Hour), End: start.Add(12 * time.Hour)},
				{Start: start.Add(12 * time.Hour), End: start.Add(18 * time.Hour)},
				{Start: start.Add(18 * time.Hour), End: fullDay},
			},
			requested:   TimeRange{Start: start, End: fullDay},
			shouldCover: true,
		},
		{
			name: "gap at beginning",
			items: []WorkItem{
				{Start: start.Add(6 * time.Hour), End: fullDay},
			},
			requested:   TimeRange{Start: start, End: fullDay},
			shouldCover: false,
		},
		{
			name: "gap in middle",
			items: []WorkItem{
				{Start: start, End: start.Add(12 * time.Hour)},
				{Start: start.Add(18 * time.Hour), End: fullDay},
			},
			requested:   TimeRange{Start: start, End: fullDay},
			shouldCover: false,
		},
		{
			name: "gap at end",
			items: []WorkItem{
				{Start: start, End: start.Add(18 * time.Hour)},
			},
			requested:   TimeRange{Start: start, End: fullDay},
			shouldCover: false,
		},
		{
			name: "unsorted items complete",
			items: []WorkItem{
				{Start: start.Add(12 * time.Hour), End: start.Add(18 * time.Hour)},
				{Start: start, End: start.Add(6 * time.Hour)},
				{Start: start.Add(18 * time.Hour), End: fullDay},
				{Start: start.Add(6 * time.Hour), End: start.Add(12 * time.Hour)},
			},
			requested:   TimeRange{Start: start, End: fullDay},
			shouldCover: true,
		},
		{
			name: "partial day request",
			items: []WorkItem{
				{Start: start.Add(10 * time.Hour), End: start.Add(14 * time.Hour)},
				{Start: start.Add(14 * time.Hour), End: start.Add(18 * time.Hour)},
			},
			requested:   TimeRange{Start: start.Add(10 * time.Hour), End: start.Add(18 * time.Hour)},
			shouldCover: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			complete := CoversRange(tc.items, tc.requested)
			assert.Equal(t, tc.shouldCover, complete)
		})
	}
}
