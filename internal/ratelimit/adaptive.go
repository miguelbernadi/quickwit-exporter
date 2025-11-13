// Package ratelimit provides adaptive rate limiting that adjusts based on server response.
package ratelimit

import (
	"context"
	"sync"
	"time"

	"golang.org/x/time/rate"
)

// AdaptiveRateLimiter automatically adjusts request rate based on response times and error rates.
type AdaptiveRateLimiter struct {
	limiter *rate.Limiter
	mu      sync.RWMutex

	minRate     float64
	maxRate     float64
	currentRate float64

	responseTime time.Duration
	errorCount   int
	successCount int

	adjustInterval time.Duration
	lastAdjust     time.Time
}

// NewAdaptiveRateLimiter creates a new rate limiter that adjusts between minRate and maxRate.
// burst parameter controls how many requests can proceed simultaneously (should equal number of workers).
func NewAdaptiveRateLimiter(initialRate, minRate, maxRate float64, burst int) *AdaptiveRateLimiter {
	return &AdaptiveRateLimiter{
		limiter:        rate.NewLimiter(rate.Limit(initialRate), burst),
		minRate:        minRate,
		maxRate:        maxRate,
		currentRate:    initialRate,
		adjustInterval: 10 * time.Second,
		lastAdjust:     time.Now(),
	}
}

// Wait blocks until a request can proceed under the current rate limit.
func (a *AdaptiveRateLimiter) Wait(ctx context.Context) error {
	return a.limiter.Wait(ctx)
}

// RecordSuccess records a successful request and its response time for rate adjustment.
func (a *AdaptiveRateLimiter) RecordSuccess(duration time.Duration) {
	a.mu.Lock()
	defer a.mu.Unlock()

	a.successCount++
	a.responseTime = (a.responseTime + duration) / 2

	a.maybeAdjustRate()
}

// RecordError records a failed request for rate adjustment.
func (a *AdaptiveRateLimiter) RecordError() {
	a.mu.Lock()
	defer a.mu.Unlock()

	a.errorCount++
	a.maybeAdjustRate()
}

func (a *AdaptiveRateLimiter) maybeAdjustRate() {
	if time.Since(a.lastAdjust) < a.adjustInterval {
		return
	}

	totalRequests := a.successCount + a.errorCount
	if totalRequests == 0 {
		return
	}

	errorRate := float64(a.errorCount) / float64(totalRequests)

	// If too many errors, slow down
	if errorRate > 0.1 || a.responseTime > 2*time.Second {
		a.currentRate *= 0.7
		if a.currentRate < a.minRate {
			a.currentRate = a.minRate
		}
	} else if errorRate < 0.01 && a.responseTime < 500*time.Millisecond {
		// If doing well, speed up
		a.currentRate *= 1.2
		if a.currentRate > a.maxRate {
			a.currentRate = a.maxRate
		}
	}

	a.limiter.SetLimit(rate.Limit(a.currentRate))

	// Reset counters
	a.successCount = 0
	a.errorCount = 0
	a.lastAdjust = time.Now()
}

// CurrentRate returns the current request rate in requests per second.
func (a *AdaptiveRateLimiter) CurrentRate() float64 {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.currentRate
}
