package exporter

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/spf13/afero"
)

// Config holds configuration for the export orchestrator
type Config struct {
	Workers      int
	MaxResults   int
	MinTimeRange time.Duration
	Query        string
}

// Orchestrator coordinates workers, compactor, and overall export process
type Orchestrator struct {
	client   QuickwitClient
	tempFs   afero.Fs // Filesystem for temporary files
	outputFs afero.Fs // Filesystem for final output files
	config   *Config
	logger   *slog.Logger
}

// NewOrchestrator creates a new orchestrator
func NewOrchestrator(client QuickwitClient, tempFs, outputFs afero.Fs, config *Config, logger *slog.Logger) *Orchestrator {
	return &Orchestrator{
		client:   client,
		tempFs:   tempFs,
		outputFs: outputFs,
		config:   config,
		logger:   logger,
	}
}

// Run executes the export for the given time range
func (o *Orchestrator) Run(ctx context.Context, start, end time.Time) error {
	o.logger.Info("starting export",
		"start", start.Format("2006-01-02 15:04:05"),
		"end", end.Format("2006-01-02 15:04:05"),
		"workers", o.config.Workers)

	// Validate index exists by doing a test query
	o.logger.Info("validating index access")
	_, err := o.client.GetTotalCount(ctx, start.Unix(), start.Unix()+1, o.config.Query)
	if err != nil {
		return fmt.Errorf("failed to access index (does it exist?): %w", err)
	}

	// Calculate work to be done
	dayRanges := splitIntoDays(start, end)
	o.logger.Info("split into day ranges", "count", len(dayRanges))

	// Remove any day ranges we already had (if any) and convert to WorkItems
	toProcess := o.resumeWorkItems(dayRanges)

	// Create channels for communication
	sharedQueue := make(chan WorkItem, len(toProcess))
	completions := make(chan WorkItem, 1000)

	// Start consumers (ready to process work)
	compactorWg := o.startCompactor(dayRanges, completions)
	workers := min(len(toProcess), o.config.Workers)
	workersWg := o.startWorkers(ctx, sharedQueue, completions, workers)

	// Feed work to consumers
	o.enqueueWork(sharedQueue, toProcess)
	close(sharedQueue)

	// Wait for all work to be processed
	workersWg.Wait()
	o.logger.Info("all workers completed")

	close(completions) // Signal compactor to finish

	compactorWg.Wait()
	o.logger.Info("compactor completed")

	o.logger.Info("export completed successfully")
	return nil
}

func (o *Orchestrator) resumeWorkItems(dayRanges []TimeRange) []WorkItem {
	toProcess := make([]WorkItem, 0, len(dayRanges))
	var skipped int

	for _, dr := range dayRanges {
		item := WorkItem(dr)
		finalFile := FinalFileName(item)

		// Check if final output file already exists
		exists, err := afero.Exists(o.outputFs, finalFile)
		if err != nil {
			// Log error but continue (best-effort)
			o.logger.Warn("error checking completed day existence",
				"temp_file", finalFile,
				"error", err)
		}
		if exists {
			o.logger.Info("skipping completed day (resume)",
				"item_id", item.ID(),
				"file", finalFile)
			skipped++
			continue
		}

		toProcess = append(toProcess, item)
	}
	o.logger.Info("enqueuing work to shared queue",
		"total", len(dayRanges),
		"skipped", skipped,
		"to_process", len(toProcess))
	return toProcess
}

func (o *Orchestrator) enqueueWork(sharedQueue chan<- WorkItem, toProcess []WorkItem) {
	for _, item := range toProcess {
		sharedQueue <- item
	}
}

func (o *Orchestrator) startCompactor(dayRanges []TimeRange, completions <-chan WorkItem) *sync.WaitGroup {
	compactor := NewCompactor(dayRanges, o.tempFs, o.outputFs)
	var wg sync.WaitGroup
	wg.Add(1)

	go func() {
		defer wg.Done()
		for completion := range completions {
			if err := compactor.ProcessCompletion(completion); err != nil {
				o.logger.Error("compactor failed to process completion",
					"item_id", completion.ID(),
					"error", err)
			}
		}
	}()

	o.logger.Info("started compactor")
	return &wg
}

func (o *Orchestrator) startWorkers(ctx context.Context, sharedQueue <-chan WorkItem, completions chan<- WorkItem, workers int) *sync.WaitGroup {
	var wg sync.WaitGroup

	for i := 0; i < workers; i++ {
		wg.Add(1)
		workerID := i

		go func() {
			defer wg.Done()

			workerLogger := o.logger.With("worker_id", workerID)

			worker := &Worker{
				workerID:     workerID,
				client:       o.client,
				tempFs:       o.tempFs, // Workers write to temp filesystem
				query:        o.config.Query,
				maxResults:   o.config.MaxResults,
				minTimeRange: o.config.MinTimeRange,
				localQueue:   make(chan WorkItem, 100),
				completions:  completions,
				logger:       workerLogger,
			}

			workerLogger.Info("worker starting")

			if err := worker.Run(ctx, sharedQueue); err != nil && !errors.Is(err, context.Canceled) {
				workerLogger.Error("worker terminated with error", "error", err)
			}

			workerLogger.Info("worker stopped")
		}()
	}

	o.logger.Info("started workers", "count", workers)
	return &wg
}

// splitIntoDays splits a time range into day-sized chunks
func splitIntoDays(start, end time.Time) []TimeRange {
	var ranges []TimeRange

	// Start at beginning of first day
	current := time.Date(start.Year(), start.Month(), start.Day(), 0, 0, 0, 0, start.Location())

	// If start is not at midnight, first range is partial
	if !start.Equal(current) {
		current = start
	}

	for current.Before(end) {
		// Calculate next boundary (either next midnight or end time)
		nextMidnight := time.Date(current.Year(), current.Month(), current.Day(), 0, 0, 0, 0, current.Location()).Add(24 * time.Hour)
		rangeEnd := nextMidnight
		if end.Before(nextMidnight) {
			rangeEnd = end
		}

		ranges = append(ranges, TimeRange{
			Start: current,
			End:   rangeEnd,
		})

		current = rangeEnd
	}

	return ranges
}
