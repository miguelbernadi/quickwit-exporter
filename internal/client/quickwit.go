// Package client provides a Quickwit API client with adaptive rate limiting.
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/miguelbernadi/quickwit-exporter/internal/contextlog"
)

// Record represents a single record from Quickwit (generic JSON document)
type Record map[string]interface{}

// searchRequest represents a Quickwit search API request
type searchRequest struct {
	Query          string `json:"query"`
	StartTimestamp int64  `json:"start_timestamp"`
	EndTimestamp   int64  `json:"end_timestamp"`
	MaxHits        int    `json:"max_hits"`
	StartOffset    int    `json:"start_offset"`
	SortByField    string `json:"sort_by_field,omitempty"`
}

// searchResponse represents a Quickwit search API response
type searchResponse struct {
	NumHits int                      `json:"num_hits"`
	Hits    []map[string]interface{} `json:"hits"`
	Message string                   `json:"message,omitempty"`
}

// ErrHTTPStatus is returned when Quickwit API returns a non-200 status code.
var ErrHTTPStatus = errors.New("quickwit returned error status")

// isRetryableHTTPError determines if an HTTP error should affect the rate limiter
func isRetryableHTTPError(statusCode int) bool {
	// 5xx server errors - retryable (server may recover)
	if statusCode >= 500 && statusCode < 600 {
		return true
	}

	// 429 Too Many Requests - retryable (rate limiting)
	if statusCode == 429 {
		return true
	}

	// 4xx client errors - not retryable (our fault, won't fix by slowing down)
	// 400 Bad Request, 401 Unauthorized, 403 Forbidden, 404 Not Found, etc.
	return false
}

// RateLimiter defines the interface for rate limiting
type RateLimiter interface {
	Wait(ctx context.Context) error
	RecordSuccess(duration time.Duration)
	RecordError()
	CurrentRate() float64
}

// Client wraps the Quickwit API with rate limiting and error handling.
type Client struct {
	baseURL     string
	indexName   string
	httpClient  *http.Client
	rateLimiter RateLimiter
	logger      *slog.Logger
}

// NewClient creates a new Quickwit API client with the given configuration and rate limiter.
func NewClient(baseURL, indexName string, rateLimiter RateLimiter, logger *slog.Logger) *Client {
	return &Client{
		baseURL:     baseURL,
		indexName:   indexName,
		httpClient:  &http.Client{Timeout: 300 * time.Second},
		rateLimiter: rateLimiter,
		logger:      logger,
	}
}

// Search performs a search query against the Quickwit API with rate limiting.
func (c *Client) Search(ctx context.Context, start, end int64, query string, maxHits, offset int) ([]Record, error) {
	// Add operation context for logging
	ctx = contextlog.WithLogFields(ctx, "operation", "search", "max_hits", maxHits, "offset", offset)

	// Build search request
	searchReq := searchRequest{
		Query:          query,
		StartTimestamp: start,
		EndTimestamp:   end,
		MaxHits:        maxHits,
		StartOffset:    offset,
		SortByField:    "timestamp",
	}

	body, err := json.Marshal(searchReq)
	if err != nil {
		return nil, fmt.Errorf("marshal request: %w", err)
	}

	url := fmt.Sprintf("%s/api/v1/%s/search", c.baseURL, c.indexName)
	httpReq, err := http.NewRequestWithContext(ctx, "POST", url, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("create request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")

	// Execute request
	respBody, httpDuration, err := c.doRequest(ctx, httpReq)
	if err != nil {
		return nil, err
	}

	// Parse response
	var searchResp searchResponse
	if err := json.Unmarshal(respBody, &searchResp); err != nil {
		c.logger.Debug("response parse failed", "error", err.Error())
		c.rateLimiter.RecordError()
		return nil, fmt.Errorf("unmarshal response: %w", err)
	}

	// Record success after successful parsing (using HTTP duration only)
	c.rateLimiter.RecordSuccess(httpDuration)

	c.logger.Debug("search completed",
		"num_hits", searchResp.NumHits,
		"max_hits", maxHits,
		"returned", len(searchResp.Hits))

	// Convert to []Record
	records := make([]Record, len(searchResp.Hits))
	for i, hit := range searchResp.Hits {
		records[i] = Record(hit)
	}

	return records, nil
}

// GetTotalCount returns the total number of matching records for a time range without fetching the records.
func (c *Client) GetTotalCount(ctx context.Context, startTime, endTime int64, query string) (int, error) {
	// Add operation context for logging
	ctx = contextlog.WithLogFields(ctx, "operation", "count")

	// Build search request
	searchReq := searchRequest{
		Query:          query,
		StartTimestamp: startTime,
		EndTimestamp:   endTime,
		MaxHits:        0, // Lightweight count check
	}

	body, err := json.Marshal(searchReq)
	if err != nil {
		return 0, fmt.Errorf("marshal request: %w", err)
	}

	url := fmt.Sprintf("%s/api/v1/%s/search", c.baseURL, c.indexName)
	httpReq, err := http.NewRequestWithContext(ctx, "POST", url, bytes.NewReader(body))
	if err != nil {
		return 0, fmt.Errorf("create request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")

	// Execute request
	respBody, httpDuration, err := c.doRequest(ctx, httpReq)
	if err != nil {
		return 0, err
	}

	// Parse response
	var searchResp searchResponse
	if err := json.Unmarshal(respBody, &searchResp); err != nil {
		c.logger.Debug("response parse failed", "error", err.Error())
		c.rateLimiter.RecordError()
		return 0, fmt.Errorf("unmarshal response: %w", err)
	}

	// Record success after successful parsing (using HTTP duration only)
	c.rateLimiter.RecordSuccess(httpDuration)

	c.logger.Debug("count completed", "num_hits", searchResp.NumHits)

	return searchResp.NumHits, nil
}

// doRequest executes an HTTP request with rate limiting and error handling.
// Returns the response body and HTTP call duration on success, or an error on failure.
// The duration reflects only the HTTP call time, not request building or response parsing.
func (c *Client) doRequest(ctx context.Context, req *http.Request) ([]byte, time.Duration, error) {
	// Extract logger fields from context
	ctxFields := contextlog.GetLogFields(ctx)

	// Wait for rate limiter
	if err := c.rateLimiter.Wait(ctx); err != nil {
		return nil, 0, err
	}

	startTime := time.Now()

	// Execute request
	resp, err := c.httpClient.Do(req)
	duration := time.Since(startTime)
	if err != nil {
		fields := append([]any{"duration_ms", duration.Milliseconds(), "error", err.Error()}, ctxFields...)
		c.logger.Debug("request failed", fields...)
		c.rateLimiter.RecordError()
		return nil, 0, fmt.Errorf("do request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	// Read response body
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		fields := append([]any{"status_code", resp.StatusCode, "duration_ms", duration.Milliseconds(), "error", err.Error()}, ctxFields...)
		c.logger.Debug("response read failed", fields...)
		c.rateLimiter.RecordError()
		return nil, 0, fmt.Errorf("read response: %w", err)
	}

	// Handle non-200 responses
	if resp.StatusCode != http.StatusOK {
		// Only record error for retryable errors
		if isRetryableHTTPError(resp.StatusCode) {
			c.rateLimiter.RecordError()
		}

		// Best effort to extract error message
		var errResp searchResponse
		_ = json.Unmarshal(body, &errResp)

		fields := append([]any{"status_code", resp.StatusCode, "duration_ms", duration.Milliseconds(), "retryable", isRetryableHTTPError(resp.StatusCode), "message", errResp.Message}, ctxFields...)
		c.logger.Debug("request failed", fields...)

		return nil, 0, fmt.Errorf("%w: HTTP %d: %s", ErrHTTPStatus, resp.StatusCode, errResp.Message)
	}

	// Success - log but let caller record metrics after parsing
	fields := append([]any{"status_code", resp.StatusCode, "duration_ms", duration.Milliseconds()}, ctxFields...)
	c.logger.Debug("request completed", fields...)

	return body, duration, nil
}
