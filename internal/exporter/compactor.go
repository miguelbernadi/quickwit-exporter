// Package exporter provides work queue-based time range export with coverage-based aggregation.
package exporter

import (
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"sort"

	"github.com/spf13/afero"
)

// ErrNoRequestedRange is returned when a work item doesn't match any requested range
var ErrNoRequestedRange = errors.New("no requested range contains work item")

// Compactor aggregates completed WorkItems into final output files
type Compactor struct {
	requested map[string]TimeRange
	completed map[string][]WorkItem
	tempFs    afero.Fs // Reads temp files from here
	outputFs  afero.Fs // Writes final files to here
}

// NewCompactor creates a compactor with the requested time ranges
func NewCompactor(requestedRanges []TimeRange, tempFs, outputFs afero.Fs) *Compactor {
	requested := make(map[string]TimeRange)
	for _, tr := range requestedRanges {
		key := getRangeKey(tr)
		requested[key] = tr
	}

	return &Compactor{
		requested: requested,
		completed: make(map[string][]WorkItem),
		tempFs:    tempFs,
		outputFs:  outputFs,
	}
}

// ProcessCompletion processes a completed work item
func (c *Compactor) ProcessCompletion(item WorkItem) error {
	// Find which requested range this item belongs to
	key, requested, err := c.findRequestedRange(item)
	if err != nil {
		return err
	}

	// Add to completed
	c.completed[key] = append(c.completed[key], item)

	if CoversRange(c.completed[key], requested) {
		// Range complete - aggregate
		if err := c.aggregateRange(key, c.completed[key]); err != nil {
			return fmt.Errorf("aggregate range %s: %w", key, err)
		}
		delete(c.completed, key)
	}

	return nil
}

func (c *Compactor) aggregateRange(key string, items []WorkItem) error {
	outputFile := fmt.Sprintf("export_%s.jsonl.gz", key)

	// Sort items by start time for chronological order
	sort.Slice(items, func(i, j int) bool {
		return items[i].Start.Before(items[j].Start)
	})

	// Create output file on outputFs
	output, err := c.outputFs.Create(outputFile)
	if err != nil {
		return fmt.Errorf("create output file: %w", err)
	}
	defer func() { _ = output.Close() }()

	gzWriter := gzip.NewWriter(output)
	defer func() { _ = gzWriter.Close() }()

	// Concatenate all temp files in order
	for _, item := range items {
		tempFile := TempFileName(item)

		// Open and decompress temp file from tempFs
		tf, err := c.tempFs.Open(tempFile)
		if err != nil {
			return fmt.Errorf("open temp file %s: %w", tempFile, err)
		}

		gzReader, err := gzip.NewReader(tf)
		if err != nil {
			_ = tf.Close()
			return fmt.Errorf("decompress %s: %w", tempFile, err)
		}

		// Copy decompressed content to output
		if _, err := io.Copy(gzWriter, gzReader); err != nil { //nolint:gosec // G110: We control the input files
			_ = gzReader.Close()
			_ = tf.Close()
			return fmt.Errorf("copy from %s: %w", tempFile, err)
		}

		_ = gzReader.Close()
		_ = tf.Close()
	}

	if err := gzWriter.Close(); err != nil {
		return fmt.Errorf("close gzip writer: %w", err)
	}

	if err := output.Close(); err != nil {
		return fmt.Errorf("close output file: %w", err)
	}

	// Only delete temp files after successful aggregation
	for _, item := range items {
		tempFile := TempFileName(item)
		if err := c.tempFs.Remove(tempFile); err != nil {
			return fmt.Errorf("remove temp file %s: %w", tempFile, err)
		}
	}

	return nil
}

func (c *Compactor) findRequestedRange(item WorkItem) (string, TimeRange, error) {
	// Find which requested range contains this item
	for key, requested := range c.requested {
		// Item must be fully contained within the requested range
		if !item.Start.Before(requested.Start) && !item.End.After(requested.End) {
			return key, requested, nil
		}
	}
	return "", TimeRange{}, fmt.Errorf("%w: %s", ErrNoRequestedRange, item.ID())
}

func getRangeKey(tr TimeRange) string {
	return fmt.Sprintf("%d-%d", tr.Start.Unix(), tr.End.Unix())
}
