package clusterbackup

import (
	"context"
	"errors"
	"io"
	"math"
	"math/rand/v2"
	"net"
	"sync"
	"syscall"
	"time"
)

const (
	defaultBurstFloorBytes  = 64 << 10
	defaultBurstMaxBytes    = 4 << 20
	defaultRetryInitialWait = 10 * time.Millisecond
	defaultRetryMaxWait     = 2 * time.Second
	defaultRetryJitter      = 0.25
	maxTransferConcurrency  = 64
)

// ErrTransientIO may be wrapped by callers or tests to mark a transient I/O
// failure eligible for idempotent backoff retry.
var ErrTransientIO = errors.New("clusterbackup: transient I/O error")

// RateLimiter is a thread-safe, zero-goroutine token-bucket bandwidth limiter
// enforcing a bytes/sec ceiling across concurrent backup or restore streams.
type RateLimiter struct {
	mu             sync.Mutex
	bytesPerSecond int64
	burst          float64
	tokens         float64
	last           time.Time
}

// NewRateLimiter constructs a token-bucket rate limiter capped at
// bytesPerSecond. A non-positive bytesPerSecond returns nil (unlimited).
func NewRateLimiter(bytesPerSecond, burstBytes int64) *RateLimiter {
	if bytesPerSecond <= 0 {
		return nil
	}
	burst := burstBytes
	if burst <= 0 {
		burst = bytesPerSecond / 10
		if burst < defaultBurstFloorBytes {
			burst = defaultBurstFloorBytes
		}
		if burst > defaultBurstMaxBytes {
			burst = defaultBurstMaxBytes
		}
		// Never allow initial burst to exceed 1 second of bandwidth when
		// callers intentionally choose a small bytesPerSecond limit.
		if bytesPerSecond < burst {
			burst = bytesPerSecond
		}
	}
	if burst < 1 {
		burst = 1
	}
	return &RateLimiter{
		bytesPerSecond: bytesPerSecond,
		burst:          float64(burst),
		tokens:         float64(burst),
		last:           time.Now(),
	}
}

// Limit returns the configured bytes/sec ceiling, or 0 when unlimited.
func (l *RateLimiter) Limit() int64 {
	if l == nil {
		return 0
	}
	return l.bytesPerSecond
}

// Burst returns the configured burst size in bytes, or 0 when unlimited.
func (l *RateLimiter) Burst() int64 {
	if l == nil {
		return 0
	}
	return int64(l.burst)
}

// WaitN blocks until n bytes of transfer budget are available or ctx is
// canceled. WaitN spawns no goroutines and refunds reserved tokens if canceled.
func (l *RateLimiter) WaitN(ctx context.Context, n int) error {
	if ctx != nil {
		if cause := context.Cause(ctx); cause != nil {
			return cause
		}
	}
	if l == nil || l.bytesPerSecond <= 0 || n <= 0 {
		return nil
	}
	rem := n
	for rem > 0 {
		if ctx != nil {
			if cause := context.Cause(ctx); cause != nil {
				return cause
			}
		}
		chunk := rem
		if float64(chunk) > l.burst {
			chunk = int(l.burst)
			if chunk < 1 {
				chunk = 1
			}
		}
		wait, reserved := l.reserve(float64(chunk))
		if wait <= 0 {
			rem -= chunk
			continue
		}
		timer := time.NewTimer(wait)
		if ctx == nil {
			<-timer.C
			rem -= chunk
			continue
		}
		select {
		case <-timer.C:
			rem -= chunk
		case <-ctx.Done():
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			l.refund(reserved)
			return context.Cause(ctx)
		}
	}
	return nil
}

func (l *RateLimiter) reserve(want float64) (time.Duration, float64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	if now.After(l.last) {
		elapsed := now.Sub(l.last).Seconds()
		l.tokens += elapsed * float64(l.bytesPerSecond)
		if l.tokens > l.burst {
			l.tokens = l.burst
		}
		l.last = now
	}
	l.tokens -= want
	if l.tokens >= 0 {
		return 0, want
	}
	deficit := -l.tokens
	secs := deficit / float64(l.bytesPerSecond)
	wait := time.Duration(math.Ceil(secs * float64(time.Second)))
	if wait < time.Nanosecond {
		wait = time.Nanosecond
	}
	return wait, want
}

func (l *RateLimiter) refund(amount float64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.tokens += amount
	if l.tokens > l.burst {
		l.tokens = l.burst
	}
}

type throttledReader struct {
	ctx     context.Context
	inner   io.Reader
	limiter *RateLimiter
}

// ThrottleReader wraps r with context cancellation checks and optional
// token-bucket bandwidth throttling.
func ThrottleReader(ctx context.Context, r io.Reader, limiter *RateLimiter) io.Reader {
	if r == nil || (ctx == nil && limiter == nil) {
		return r
	}
	return &throttledReader{ctx: ctx, inner: r, limiter: limiter}
}

func (r *throttledReader) Read(dst []byte) (int, error) {
	if r.ctx != nil {
		if cause := context.Cause(r.ctx); cause != nil {
			return 0, cause
		}
	}
	if r.limiter != nil {
		burst := int(r.limiter.Burst())
		if burst > 0 && len(dst) > burst {
			dst = dst[:burst]
		}
	}
	n, err := r.inner.Read(dst)
	if n > 0 && r.limiter != nil {
		if waitErr := r.limiter.WaitN(r.ctx, n); waitErr != nil {
			return n, waitErr
		}
	}
	return n, err
}

type throttledWriter struct {
	ctx     context.Context
	inner   io.Writer
	limiter *RateLimiter
}

// ThrottleWriter wraps w with context cancellation checks and optional
// token-bucket bandwidth throttling.
func ThrottleWriter(ctx context.Context, w io.Writer, limiter *RateLimiter) io.Writer {
	if w == nil || (ctx == nil && limiter == nil) {
		return w
	}
	return &throttledWriter{ctx: ctx, inner: w, limiter: limiter}
}

func (w *throttledWriter) Write(src []byte) (int, error) {
	if w.ctx != nil {
		if cause := context.Cause(w.ctx); cause != nil {
			return 0, cause
		}
	}
	if w.limiter == nil {
		return w.inner.Write(src)
	}
	burst := int(w.limiter.Burst())
	if burst <= 0 {
		burst = defaultBurstFloorBytes
	}
	written := 0
	for written < len(src) {
		end := written + burst
		if end > len(src) {
			end = len(src)
		}
		chunk := src[written:end]
		if err := w.limiter.WaitN(w.ctx, len(chunk)); err != nil {
			return written, err
		}
		n, err := w.inner.Write(chunk)
		written += n
		if err != nil {
			return written, err
		}
		if n != len(chunk) {
			return written, io.ErrShortWrite
		}
	}
	return written, nil
}

// RetryPolicy configures idempotent retry with exponential backoff and jitter
// for transient backup/restore I/O failures.
type RetryPolicy struct {
	MaxAttempts  int
	InitialDelay time.Duration
	MaxDelay     time.Duration
	Jitter       float64
	IsRetryable  func(error) bool
}

// DefaultRetryPolicy returns a conservative production retry policy for
// transient I/O errors.
func DefaultRetryPolicy() RetryPolicy {
	return RetryPolicy{
		MaxAttempts:  4,
		InitialDelay: defaultRetryInitialWait,
		MaxDelay:     defaultRetryMaxWait,
		Jitter:       defaultRetryJitter,
	}
}

// IsTransientError classifies whether err is a transient I/O failure safe to
// retry idempotently. Permanent integrity, bound, build-identity, and context
// cancellation errors are never retried.
func IsTransientError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	if errors.Is(err, ErrCertificate) ||
		errors.Is(err, ErrCatalogCut) ||
		errors.Is(err, ErrArtifactEvidence) ||
		errors.Is(err, ErrBuildIdentity) ||
		errors.Is(err, ErrBound) ||
		errors.Is(err, ErrNotFound) ||
		errors.Is(err, ErrConsistentTimestamp) ||
		errors.Is(err, ErrBackupMode) ||
		errors.Is(err, ErrInvalidChain) ||
		errors.Is(err, ErrBackupHasDependents) ||
		errors.Is(err, ErrRestoreVerify) ||
		errors.Is(err, ErrRestoreStagingRoot) {
		return false
	}
	if errors.Is(err, ErrTransientIO) ||
		errors.Is(err, io.EOF) ||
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

// Retry executes fn up to policy.MaxAttempts times with exponential backoff and
// jitter whenever fn returns a retryable error. Context cancellation aborts any
// pending wait immediately without leaking timers or goroutines.
func Retry(ctx context.Context, policy RetryPolicy, fn func(attempt int) error) error {
	maxAttempts := policy.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = 1
	}
	initial := policy.InitialDelay
	if initial <= 0 {
		initial = defaultRetryInitialWait
	}
	maxDelay := policy.MaxDelay
	if maxDelay <= 0 {
		maxDelay = defaultRetryMaxWait
	}
	if maxDelay < initial {
		maxDelay = initial
	}
	jitter := policy.Jitter
	if jitter < 0 {
		jitter = 0
	}
	if jitter > 1 {
		jitter = 1
	}
	retryable := policy.IsRetryable
	if retryable == nil {
		retryable = IsTransientError
	}

	delay := initial
	var lastErr error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if ctx != nil {
			if cause := context.Cause(ctx); cause != nil {
				return cause
			}
		}
		err := fn(attempt)
		if err == nil {
			return nil
		}
		lastErr = err
		if attempt == maxAttempts || !retryable(err) {
			return err
		}
		wait := applyJitter(delay, jitter)
		timer := time.NewTimer(wait)
		if ctx == nil {
			<-timer.C
		} else {
			select {
			case <-timer.C:
			case <-ctx.Done():
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				return context.Cause(ctx)
			}
		}
		if delay < maxDelay {
			next := delay * 2
			if next <= 0 || next > maxDelay {
				next = maxDelay
			}
			delay = next
		}
	}
	return lastErr
}

func applyJitter(base time.Duration, jitter float64) time.Duration {
	if base <= 0 || jitter <= 0 {
		return base
	}
	// Uniform jitter within [base*(1-jitter), base*(1+jitter)].
	factor := (1 - jitter) + rand.Float64()*(2*jitter)
	out := time.Duration(float64(base) * factor)
	if out < time.Nanosecond {
		return time.Nanosecond
	}
	return out
}

// TransferOptions configures concurrency limits, bandwidth throttling, retries,
// and atomic resumable checkpointing for backup and restore transfers.
type TransferOptions struct {
	MaxConcurrency int
	BytesPerSecond int64
	BurstBytes     int64
	Retry          RetryPolicy
	Resumable      bool
}

func normalizeConcurrency(requested, workItems int) int {
	if workItems <= 1 {
		return 1
	}
	c := requested
	if c <= 0 {
		c = 1
	}
	if c > maxTransferConcurrency {
		c = maxTransferConcurrency
	}
	if c > workItems {
		c = workItems
	}
	return c
}
