package clusterbackup

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/ratelimit"
)

const maxTransferConcurrency = 64

// ErrTransientIO may be wrapped by callers or tests to mark a transient I/O
// failure eligible for idempotent backoff retry.
var ErrTransientIO = errors.New("clusterbackup: transient I/O error")

// RateLimiter shares a bandwidth budget across backup and restore streams.
type RateLimiter = ratelimit.Bandwidth

// NewRateLimiter returns a full bucket, or nil for an unlimited transfer.
func NewRateLimiter(bytesPerSecond, burstBytes int64) *RateLimiter {
	return ratelimit.NewBandwidth(bytesPerSecond, burstBytes)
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
	dst = dst[:r.limiter.ReadSize(len(dst))]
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
		burst = 64 << 10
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

// RetryPolicy configures idempotent transfer retries.
type RetryPolicy = ratelimit.RetryPolicy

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
	return errors.Is(err, ErrTransientIO) || ratelimit.TransientIO(err)
}

// Retry executes fn up to policy.MaxAttempts times with exponential backoff and
// jitter whenever fn returns a retryable error. Context cancellation aborts any
// pending wait immediately without leaking timers or goroutines.
func Retry(ctx context.Context, policy RetryPolicy, fn func(attempt int) error) error {
	retryable := policy.IsRetryable
	if retryable == nil {
		retryable = IsTransientError
	}
	backoff := policy.Backoff()
	for attempt := 1; ; attempt++ {
		if ctx != nil {
			if err := context.Cause(ctx); err != nil {
				return err
			}
		}
		err := fn(attempt)
		if err == nil || attempt >= policy.MaxAttempts || !retryable(err) {
			return err
		}
		if !backoff.Wait(ctx) {
			return context.Cause(ctx)
		}
	}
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
	return min(max(requested, 1), maxTransferConcurrency, workItems)
}

// runWorkers executes fn for indices [0, n) sequentially when concurrency <= 1
// or with a bounded goroutine pool that cancels siblings on first error.
func runWorkers(ctx context.Context, n, concurrency int, fn func(ctx context.Context, idx int) error) error {
	if n <= 0 {
		return nil
	}
	if concurrency <= 1 {
		for i := range n {
			if cause := context.Cause(ctx); cause != nil {
				return cause
			}
			if err := fn(ctx, i); err != nil {
				return err
			}
		}
		return nil
	}
	workerCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var next atomic.Int64
	var errMu sync.Mutex
	var firstErr error
	setErr := func(err error) {
		errMu.Lock()
		if firstErr == nil {
			firstErr = err
			cancel(err)
		}
		errMu.Unlock()
	}
	var wg sync.WaitGroup
	wg.Add(concurrency)
	for range concurrency {
		go func() {
			defer wg.Done()
			for {
				i := int(next.Add(1) - 1)
				if i >= n {
					return
				}
				if cause := context.Cause(workerCtx); cause != nil {
					setErr(cause)
					return
				}
				if err := fn(workerCtx, i); err != nil {
					setErr(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	return firstErr
}
