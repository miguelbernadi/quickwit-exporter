package exporter

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/spf13/afero"

	"github.com/miguelbernadi/quickwit-exporter/internal/contextlog"
)

// TimeRangeTooSmallError is returned when a time range cannot be subdivided further
type TimeRangeTooSmallError struct {
	Duration    time.Duration
	RecordCount int
	Limit       int
}

func (e *TimeRangeTooSmallError) Error() string {
	return fmt.Sprintf("time range too small to subdivide: range %s has %d records (limit: %d)",
		e.Duration, e.RecordCount, e.Limit)
}

// Is allows errors.Is to match this error type
func (e *TimeRangeTooSmallError) Is(target error) bool {
	_, ok := target.(*TimeRangeTooSmallError)
	return ok
}

// Worker processes WorkItems from queues
type Worker struct {
	workerID     int
	client       QuickwitClient
	tempFs       afero.Fs
	query        string
	maxResults   int
	minTimeRange time.Duration
	localQueue   chan WorkItem
	completions  chan<- WorkItem
	logger       *slog.Logger
}

// Run starts the worker loop, processing items from shared and local queues
func (w *Worker) Run(ctx context.Context, sharedQueue <-chan WorkItem) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()

		case item := <-w.localQueue:
			// Priority 1: Process local queue items
			if err := w.processItem(ctx, item); err != nil {
				w.logger.Error("failed to process local item",
					"item_id", item.ID(),
					"error", err)
			}

		case item, ok := <-sharedQueue:
			if !ok {
				// Shared queue closed - drain local queue
				w.logger.Debug("shared queue closed, draining local queue",
					"local_items", len(w.localQueue))

				for len(w.localQueue) > 0 {
					localItem := <-w.localQueue
					if err := w.processItem(ctx, localItem); err != nil {
						w.logger.Error("failed to process local item during drain",
							"item_id", localItem.ID(),
							"error", err)
					}
				}
				return nil
			}

			// Priority 2: Process from shared queue
			w.logger.Debug("processing shared item", "item_id", item.ID())
			if err := w.processItem(ctx, item); err != nil {
				w.logger.Error("failed to process shared item",
					"item_id", item.ID(),
					"error", err)
			}
		}
	}
}

// processItem processes a single work item
func (w *Worker) processItem(ctx context.Context, item WorkItem) error {
	// Add worker_id to context for logging
	ctx = contextlog.WithLogFields(ctx, "worker_id", w.workerID)

	// Resume: Check if temp file already exists
	tempFile := TempFileName(item)
	exists, err := afero.Exists(w.tempFs, tempFile)
	if err == nil && exists {
		w.logger.Debug("skipping existing split (resume)",
			"item_id", item.ID(),
			"temp_file", tempFile)
		// Send completion (file already exists)
		w.completions <- item
		return nil
	}

	// Check count
	count, err := w.client.GetTotalCount(ctx, item.Start.Unix(), item.End.Unix(), w.query)
	if err != nil {
		return fmt.Errorf("get count: %w", err)
	}

	// Skip empty ranges
	if count == 0 {
		return nil
	}

	// Can fetch directly
	if count <= w.maxResults {
		records, err := w.client.Search(ctx, item.Start.Unix(), item.End.Unix(), w.query, w.maxResults, 0)
		if err != nil {
			return fmt.Errorf("search: %w", err)
		}

		// Write to temp file
		if err := WriteRecordsToFile(w.tempFs, TempFileName(item), records); err != nil {
			return fmt.Errorf("write temp file: %w", err)
		}

		// Send completion notification
		w.completions <- item

		return nil
	}

	// Need to subdivide
	duration := item.End.Sub(item.Start)
	if duration <= w.minTimeRange {
		return &TimeRangeTooSmallError{
			Duration:    duration,
			RecordCount: count,
			Limit:       w.maxResults,
		}
	}

	// Calculate splits
	numSplits := (count + w.maxResults - 1) / w.maxResults
	splitDuration := duration / time.Duration(numSplits)

	// Enqueue splits to local queue
	for i := 0; i < numSplits; i++ {
		split := WorkItem{
			Start: item.Start.Add(splitDuration * time.Duration(i)),
			End:   item.Start.Add(splitDuration * time.Duration(i+1)),
		}
		if i == numSplits-1 {
			split.End = item.End // Last split exact
		}

		w.localQueue <- split
	}

	return nil
}
