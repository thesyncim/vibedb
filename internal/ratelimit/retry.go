package ratelimit

import (
	"context"
	"errors"
	"io"
	"math/rand/v2"
	"net"
	"syscall"
	"time"
)

// RetryPolicy controls retries of idempotent transfers. The zero value makes
// one attempt. Callers supply their own permanent error classification.
type RetryPolicy struct {
	MaxAttempts  int
	InitialDelay time.Duration
	MaxDelay     time.Duration
	Jitter       float64
	IsRetryable  func(error) bool
}

// DefaultRetryPolicy allows four attempts with bounded exponential backoff.
func DefaultRetryPolicy() RetryPolicy {
	return RetryPolicy{
		MaxAttempts:  4,
		InitialDelay: 10 * time.Millisecond,
		MaxDelay:     2 * time.Second,
		Jitter:       0.25,
	}
}

// TransientIO reports transport errors suitable for retry after the caller
// has ruled out permanent errors and cancellation.
func TransientIO(err error) bool {
	if errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.EAGAIN) ||
		errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.ECONNREFUSED) ||
		errors.Is(err, syscall.EPIPE) ||
		errors.Is(err, syscall.ETIMEDOUT) ||
		errors.Is(err, syscall.EINTR) {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr)
}

// Backoff belongs to one retry loop. Its delay doubles after each wait.
type Backoff struct {
	delay, limit time.Duration
	jitter       float64
}

// Backoff starts a new sequence using the configured delays and jitter.
func (p RetryPolicy) Backoff() Backoff {
	defaults := DefaultRetryPolicy()
	if p.InitialDelay <= 0 {
		p.InitialDelay = defaults.InitialDelay
	}
	if p.MaxDelay <= 0 {
		p.MaxDelay = defaults.MaxDelay
	}
	return Backoff{
		delay:  p.InitialDelay,
		limit:  max(p.InitialDelay, p.MaxDelay),
		jitter: min(max(p.Jitter, 0), 1),
	}
}

// Wait sleeps until the next attempt, returning false on cancellation.
func (b *Backoff) Wait(ctx context.Context) bool {
	wait := b.delay
	if b.jitter != 0 {
		factor := (1 - b.jitter) + rand.Float64()*(2*b.jitter)
		wait = max(time.Nanosecond, time.Duration(float64(wait)*factor))
	}
	b.delay += min(b.delay, b.limit-b.delay)
	return waitFor(ctx, wait)
}
