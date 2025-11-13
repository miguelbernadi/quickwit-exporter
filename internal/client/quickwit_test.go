package client

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Tests focus on OUR logic: rate limiter integration, error handling, context cancellation
// Integration tests against real Quickwit should verify the API contract

func TestClient_RateLimiterIntegration(t *testing.T) { //nolint:funlen // Table-driven test
	testCases := []struct {
		name                 string
		serverResponse       func(w http.ResponseWriter)
		expectedWaitCalls    int
		expectedSuccessCalls int
		expectedErrorCalls   int
	}{
		{
			name: "success calls Wait and RecordSuccess",
			serverResponse: func(w http.ResponseWriter) {
				resp := searchResponse{NumHits: 1, Hits: []map[string]interface{}{{"id": 1}}}
				_ = json.NewEncoder(w).Encode(resp)
			},
			expectedWaitCalls:    1,
			expectedSuccessCalls: 1,
			expectedErrorCalls:   0,
		},
		{
			name: "HTTP error calls Wait and RecordError",
			serverResponse: func(w http.ResponseWriter) {
				w.WriteHeader(http.StatusInternalServerError)
				_ = json.NewEncoder(w).Encode(searchResponse{Message: "error"})
			},
			expectedWaitCalls:    1,
			expectedSuccessCalls: 0,
			expectedErrorCalls:   1,
		},
		{
			name: "malformed JSON calls RecordError",
			serverResponse: func(w http.ResponseWriter) {
				_, _ = w.Write([]byte("invalid{"))
			},
			expectedWaitCalls:    1,
			expectedSuccessCalls: 0,
			expectedErrorCalls:   1,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				tc.serverResponse(w)
			}))
			defer server.Close()

			rateLimiter := &mockRateLimiter{}
			client := NewClient(server.URL, "test-index", rateLimiter, slog.New(slog.NewTextHandler(io.Discard, nil)))

			_, _ = client.Search(context.Background(), 1000, 2000, "test", 10, 0)

			assert.Equal(t, tc.expectedWaitCalls, rateLimiter.waitCalls, "Wait calls")
			assert.Equal(t, tc.expectedSuccessCalls, rateLimiter.successCalls, "RecordSuccess calls")
			assert.Equal(t, tc.expectedErrorCalls, rateLimiter.errorCalls, "RecordError calls")
		})
	}
}

func TestClient_GetTotalCount_UsesMaxHitsZero(t *testing.T) {
	// Testing our optimization: GetTotalCount should use MaxHits: 0
	var receivedMaxHits int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req searchRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		receivedMaxHits = req.MaxHits

		_ = json.NewEncoder(w).Encode(searchResponse{NumHits: 5000})
	}))
	defer server.Close()

	client := NewClient(server.URL, "test-index", &mockRateLimiter{}, slog.New(slog.NewTextHandler(io.Discard, nil)))

	count, err := client.GetTotalCount(context.Background(), 1000, 2000, "test")

	require.NoError(t, err)
	assert.Equal(t, 5000, count)
	assert.Equal(t, 0, receivedMaxHits, "GetTotalCount should use MaxHits: 0 for efficiency")
}

func TestClient_ContextCancellation_RespectsContext(t *testing.T) {
	// Testing our context handling
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	client := NewClient("http://example.com", "test-index", &mockRateLimiter{}, slog.New(slog.NewTextHandler(io.Discard, nil)))

	_, err := client.Search(ctx, 1000, 2000, "test", 10, 0)

	require.Error(t, err)
	assert.ErrorIs(t, err, context.Canceled, "should respect context cancellation")
}

func TestClient_ErrorWrapping_PreservesContext(t *testing.T) {
	// Testing our error wrapping logic
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(searchResponse{Message: "bad query"})
	}))
	defer server.Close()

	client := NewClient(server.URL, "test-index", &mockRateLimiter{}, slog.New(slog.NewTextHandler(io.Discard, nil)))

	_, err := client.Search(context.Background(), 1000, 2000, "test", 10, 0)

	require.Error(t, err)
	assert.ErrorIs(t, err, ErrHTTPStatus, "should wrap with our error type")
	assert.Contains(t, err.Error(), "400", "should include status code")
	assert.Contains(t, err.Error(), "bad query", "should include server message")
}

func TestClient_RetryableVsPermanentErrors(t *testing.T) { //nolint:funlen // Table-driven test with multiple cases
	testCases := []struct {
		name              string
		statusCode        int
		shouldRecordError bool
		description       string
	}{
		{
			name:              "5xx server error - retryable",
			statusCode:        500,
			shouldRecordError: true,
			description:       "Server errors should affect rate limiter",
		},
		{
			name:              "503 service unavailable - retryable",
			statusCode:        503,
			shouldRecordError: true,
			description:       "Service unavailable should affect rate limiter",
		},
		{
			name:              "429 rate limit - retryable",
			statusCode:        429,
			shouldRecordError: true,
			description:       "Rate limit errors should affect rate limiter",
		},
		{
			name:              "400 bad request - permanent",
			statusCode:        400,
			shouldRecordError: false,
			description:       "Client errors should NOT affect rate limiter (won't fix by slowing down)",
		},
		{
			name:              "401 unauthorized - permanent",
			statusCode:        401,
			shouldRecordError: false,
			description:       "Auth errors should NOT affect rate limiter",
		},
		{
			name:              "404 not found - permanent",
			statusCode:        404,
			shouldRecordError: false,
			description:       "Not found should NOT affect rate limiter",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.statusCode)
				_ = json.NewEncoder(w).Encode(searchResponse{Message: "error"})
			}))
			defer server.Close()

			rateLimiter := &mockRateLimiter{}
			client := NewClient(server.URL, "test-index", rateLimiter, slog.New(slog.NewTextHandler(io.Discard, nil)))

			_, err := client.Search(context.Background(), 1000, 2000, "test", 10, 0)

			// Should always return error
			require.Error(t, err)

			// Check if rate limiter was affected
			if tc.shouldRecordError {
				assert.Equal(t, 1, rateLimiter.errorCalls,
					"%s: should call RecordError (retryable)", tc.description)
			} else {
				assert.Equal(t, 0, rateLimiter.errorCalls,
					"%s: should NOT call RecordError (permanent)", tc.description)
			}
		})
	}
}

// Mock rate limiter for testing our rate limiter integration
type mockRateLimiter struct {
	waitCalls    int
	successCalls int
	errorCalls   int
	waitErr      error
}

func (m *mockRateLimiter) Wait(ctx context.Context) error {
	m.waitCalls++
	if m.waitErr != nil {
		return m.waitErr
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
		return nil
	}
}

func (m *mockRateLimiter) RecordSuccess(time.Duration) {
	m.successCalls++
}

func (m *mockRateLimiter) RecordError() {
	m.errorCalls++
}

func (m *mockRateLimiter) CurrentRate() float64 {
	return 5.0
}
