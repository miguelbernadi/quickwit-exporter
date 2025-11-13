package ratelimit

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Tests focus on OUR adaptive logic, not the underlying rate.Limiter

func TestAdaptiveRateLimiter_InitialRate(t *testing.T) {
	// Given: Rate limiter with initial rate
	limiter := NewAdaptiveRateLimiter(5.0, 1.0, 20.0, 1)

	// Then: Should report initial rate
	assert.Equal(t, 5.0, limiter.CurrentRate())
}

func TestAdaptiveRateLimiter_HighErrorRate_SlowsDown(t *testing.T) {
	// Given: Rate limiter
	limiter := NewAdaptiveRateLimiter(10.0, 1.0, 20.0, 1)
	limiter.lastAdjust = time.Now().Add(-11 * time.Second) // Force adjustment

	// When: Recording high error rate (11 errors, 1 success = 92% error rate)
	for i := 0; i < 11; i++ {
		limiter.RecordError()
	}
	limiter.RecordSuccess(100 * time.Millisecond)

	// Then: Should slow down (10.0 * 0.7 = 7.0)
	rate := limiter.CurrentRate()
	assert.Less(t, rate, 10.0, "should slow down due to high error rate")
	assert.InDelta(t, 7.0, rate, 0.1)
}

func TestAdaptiveRateLimiter_SlowResponses_SlowsDown(t *testing.T) {
	// Given: Rate limiter with accumulated slow responses
	limiter := NewAdaptiveRateLimiter(10.0, 1.0, 20.0, 1)
	limiter.lastAdjust = time.Now().Add(-11 * time.Second)

	// When: Recording many slow responses to build up average >2s
	// responseTime is exponential moving average: (current + new) / 2
	// Need many samples to push average above threshold
	for i := 0; i < 50; i++ {
		limiter.RecordSuccess(5 * time.Second)
	}

	// Then: Should slow down once average exceeds 2s
	rate := limiter.CurrentRate()
	assert.Less(t, rate, 10.0, "should slow down due to slow average response time")
}

func TestAdaptiveRateLimiter_FastResponsesLowErrors_SpeedsUp(t *testing.T) {
	// Given: Rate limiter
	limiter := NewAdaptiveRateLimiter(10.0, 1.0, 20.0, 1)
	limiter.lastAdjust = time.Now().Add(-11 * time.Second)

	// When: Recording fast responses (<500ms) and low errors
	for i := 0; i < 100; i++ {
		limiter.RecordSuccess(100 * time.Millisecond)
	}

	// Then: Should speed up (10.0 * 1.2 = 12.0)
	rate := limiter.CurrentRate()
	assert.Greater(t, rate, 10.0, "should speed up with fast responses and low errors")
	assert.InDelta(t, 12.0, rate, 0.1)
}

func TestAdaptiveRateLimiter_RespectsMinBound(t *testing.T) {
	// Given: Rate limiter at low rate
	limiter := NewAdaptiveRateLimiter(2.0, 1.0, 20.0, 1)
	limiter.lastAdjust = time.Now().Add(-11 * time.Second)

	// When: Recording errors to trigger slowdown
	for i := 0; i < 20; i++ {
		limiter.RecordError()
	}

	// Then: Should not go below minRate
	rate := limiter.CurrentRate()
	assert.GreaterOrEqual(t, rate, 1.0, "should respect minimum rate")
}

func TestAdaptiveRateLimiter_RespectsMaxBound(t *testing.T) {
	// Given: Rate limiter at high rate
	limiter := NewAdaptiveRateLimiter(18.0, 1.0, 20.0, 1)
	limiter.lastAdjust = time.Now().Add(-11 * time.Second)

	// When: Recording fast successes to trigger speedup
	for i := 0; i < 100; i++ {
		limiter.RecordSuccess(50 * time.Millisecond)
	}

	// Then: Should not exceed maxRate
	rate := limiter.CurrentRate()
	assert.LessOrEqual(t, rate, 20.0, "should respect maximum rate")
}

func TestAdaptiveRateLimiter_AdjustmentInterval_PreventsFrequentChanges(t *testing.T) {
	// Given: Rate limiter that was just adjusted
	limiter := NewAdaptiveRateLimiter(10.0, 1.0, 20.0, 1)
	initialRate := limiter.CurrentRate()

	// When: Recording errors immediately (within 10 second interval)
	for i := 0; i < 20; i++ {
		limiter.RecordError()
	}

	// Then: Should NOT adjust yet (interval not elapsed)
	assert.Equal(t, initialRate, limiter.CurrentRate(), "should not adjust within interval")
}

func TestAdaptiveRateLimiter_AdjustmentResetsBehavior(t *testing.T) {
	// Testing the full adjustment cycle
	limiter := NewAdaptiveRateLimiter(10.0, 1.0, 20.0, 1)
	limiter.lastAdjust = time.Now().Add(-11 * time.Second)

	// Record errors to trigger slowdown
	for i := 0; i < 15; i++ {
		limiter.RecordError()
	}
	limiter.RecordSuccess(100 * time.Millisecond)

	rateAfterErrors := limiter.CurrentRate()
	assert.Less(t, rateAfterErrors, 10.0, "should slow down after errors")

	// After adjustment, counters are reset
	// Verify we can adjust again in next interval
	limiter.lastAdjust = time.Now().Add(-11 * time.Second)

	// Record all successes with fast responses
	for i := 0; i < 100; i++ {
		limiter.RecordSuccess(100 * time.Millisecond)
	}

	// Should adjust again (not blocked by previous period's metrics)
	// We don't assert specific rate, just that adjustment happened
	assert.NotEqual(t, rateAfterErrors, limiter.CurrentRate(),
		"rate should change (adjustment happened, counters were reset)")
}

func TestAdaptiveRateLimiter_Wait_RespectsContext(t *testing.T) {
	// Given: Cancelled context
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	limiter := NewAdaptiveRateLimiter(10.0, 1.0, 20.0, 1)

	// When: Waiting with cancelled context
	err := limiter.Wait(ctx)

	// Then: Should return context error
	require.Error(t, err)
	assert.ErrorIs(t, err, context.Canceled, "should respect context cancellation")
}

func TestAdaptiveRateLimiter_BurstAllowsParallelism(t *testing.T) {
	// Testing that burst size enables parallel requests
	testCases := []struct {
		name             string
		burst            int
		workers          int
		expectedParallel bool
	}{
		{
			name:             "burst 1 serializes requests",
			burst:            1,
			workers:          3,
			expectedParallel: false,
		},
		{
			name:             "burst equals workers enables parallelism",
			burst:            3,
			workers:          3,
			expectedParallel: true,
		},
		{
			name:             "burst greater than workers enables parallelism",
			burst:            5,
			workers:          3,
			expectedParallel: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			limiter := NewAdaptiveRateLimiter(100.0, 1.0, 200.0, tc.burst) // High rate to not throttle

			// Try to get tokens for all workers simultaneously
			ctx := context.Background()
			tokens := make(chan bool, tc.workers)

			start := time.Now()

			// Launch workers simultaneously
			for i := 0; i < tc.workers; i++ {
				go func() {
					err := limiter.Wait(ctx)
					if err == nil {
						tokens <- true
					}
				}()
			}

			// Check how quickly all tokens are acquired
			for i := 0; i < tc.workers; i++ {
				<-tokens
			}
			elapsed := time.Since(start)

			if tc.expectedParallel {
				// With burst >= workers, should be nearly instant (all get tokens at once)
				assert.Less(t, elapsed, 50*time.Millisecond,
					"with burst=%d, %d workers should proceed in parallel", tc.burst, tc.workers)
			} else {
				// With burst=1, workers must wait sequentially
				assert.Greater(t, elapsed, 10*time.Millisecond,
					"with burst=1, %d workers should serialize (wait for tokens)", tc.workers)
			}
		})
	}
}
