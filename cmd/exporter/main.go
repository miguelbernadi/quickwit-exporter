// cmd/exporter/main.go
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/spf13/afero"

	"github.com/miguelbernadi/quickwit-exporter/internal/client"
	"github.com/miguelbernadi/quickwit-exporter/internal/exporter"
	"github.com/miguelbernadi/quickwit-exporter/internal/ratelimit"
)

func main() { //nolint:funlen // Main function coordinates setup
	var (
		serverURL string
		indexName string
		query     string
		days      int
		outputDir string
		tempDir   string
		workers   int
		debug     bool
	)

	flag.StringVar(&serverURL, "server", "", "Quickwit server URL (required)")
	flag.StringVar(&indexName, "index", "myindex", "Index name")
	flag.StringVar(&query, "query", "*", "Search query")
	flag.IntVar(&days, "days", 30, "Number of days to export")
	flag.StringVar(&outputDir, "output", "", "Output directory (auto-generated if not specified)")
	flag.StringVar(&tempDir, "temp-dir", "", "Temporary files directory (default: {outputDir}/.tmp)")
	flag.IntVar(&workers, "workers", 3, "Number of parallel workers")
	flag.BoolVar(&debug, "debug", false, "Enable debug logging")

	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, "Usage: %s [options]\n\n", os.Args[0])
		fmt.Fprintf(os.Stderr, "Export data from Quickwit with work queue architecture and adaptive rate limiting.\n\n")
		fmt.Fprintf(os.Stderr, "Options:\n")
		flag.PrintDefaults()
		fmt.Fprintf(os.Stderr, "\nExamples:\n")
		fmt.Fprintf(os.Stderr, "  %s --server https://quickwit.example.com\n", os.Args[0])
		fmt.Fprintf(os.Stderr, "  %s --server https://quickwit.example.com --days 7 --query \"level:error\" --workers 5\n", os.Args[0])
	}

	flag.Parse()

	// Validate required flags
	if serverURL == "" {
		fmt.Fprintf(os.Stderr, "Error: -server is required\n\n")
		flag.Usage()
		os.Exit(1)
	}

	// Clean up inputs
	serverURL = strings.TrimSuffix(serverURL, "/")

	// Generate output directory if not specified
	if outputDir == "" {
		outputDir = fmt.Sprintf("quickwit_export_%s", time.Now().Format("20060102"))
	}

	// Generate temp directory if not specified
	if tempDir == "" {
		tempDir = fmt.Sprintf("%s/.tmp", outputDir)
	}

	// Setup logger
	logLevel := slog.LevelInfo
	if debug {
		logLevel = slog.LevelDebug
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: logLevel,
	}))

	// Create output and temp directories
	if err := os.MkdirAll(outputDir, 0o755); err != nil { //nolint:gosec // G301: 0755 is standard for directories
		logger.Error("failed to create output directory", "error", err)
		os.Exit(1)
	}

	if err := os.MkdirAll(tempDir, 0o755); err != nil { //nolint:gosec // G301: 0755 is standard for directories
		logger.Error("failed to create temp directory", "error", err)
		os.Exit(1)
	}

	// Calculate time range
	endTime := time.Now()
	startTime := endTime.AddDate(0, 0, -days)

	// Print startup info to stdout (user-facing)
	fmt.Printf("Exporting %d days (%s to %s)\n", days, startTime.Format("2006-01-02"), endTime.Format("2006-01-02"))
	fmt.Printf("Server: %s\n", serverURL)
	fmt.Printf("Index: %s\n", indexName)
	fmt.Printf("Output: %s\n", outputDir)
	fmt.Printf("Temp files: %s\n", tempDir)
	fmt.Printf("Workers: %d\n\n", workers)

	logger.Info("directories configured",
		"output_dir", outputDir,
		"temp_dir", tempDir)

	// Setup adaptive rate limiter with burst = workers (enables parallel requests)
	rateLimiter := ratelimit.NewAdaptiveRateLimiter(5.0, 1.0, 20.0, workers)

	// Setup Quickwit client
	quickwitClient := client.NewClient(serverURL, indexName, rateLimiter, logger)

	// Create orchestrator config
	config := &exporter.Config{
		Workers:      workers,
		MaxResults:   10000,
		MinTimeRange: 1 * time.Second,
		Query:        query,
	}

	// Create filesystems for temp and output
	baseFs := afero.NewOsFs()
	tempFs := afero.NewBasePathFs(baseFs, tempDir)     // Temp files scoped to tempDir
	outputFs := afero.NewBasePathFs(baseFs, outputDir) // Final files scoped to outputDir

	orchestrator := exporter.NewOrchestrator(quickwitClient, tempFs, outputFs, config, logger)

	// Run export
	if err := orchestrator.Run(context.Background(), startTime, endTime); err != nil {
		logger.Error("export failed", "error", err)
		os.Exit(1)
	}

	fmt.Println("\nExport completed successfully!")
	fmt.Printf("Output directory: %s\n", outputDir)
}
