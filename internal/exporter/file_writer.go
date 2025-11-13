package exporter

import (
	"compress/gzip"
	"encoding/json"
	"fmt"

	"github.com/spf13/afero"

	"github.com/miguelbernadi/quickwit-exporter/internal/client"
)

// WriteRecordsToFile writes records to a compressed JSONL file atomically
func WriteRecordsToFile(fs afero.Fs, outputPath string, records []client.Record) error {
	// Write to temporary file first (atomic pattern)
	tempPath := outputPath + ".tmp"

	file, err := fs.Create(tempPath)
	if err != nil {
		return fmt.Errorf("create temp file: %w", err)
	}
	defer func() { _ = file.Close() }()

	gzWriter := gzip.NewWriter(file)
	defer func() { _ = gzWriter.Close() }()

	// Write records as JSONL
	encoder := json.NewEncoder(gzWriter)
	for _, record := range records {
		if err := encoder.Encode(record); err != nil {
			return fmt.Errorf("encode record: %w", err)
		}
	}

	if err := gzWriter.Close(); err != nil {
		return fmt.Errorf("close gzip writer: %w", err)
	}

	if err := file.Close(); err != nil {
		return fmt.Errorf("close temp file: %w", err)
	}

	// Atomically rename temp to final
	if err := fs.Rename(tempPath, outputPath); err != nil {
		return fmt.Errorf("rename temp file: %w", err)
	}

	return nil
}
