package pitr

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
	maxStoreConcurrency     = 64
)

// RateLimiter is a thread-safe, zero-goroutine token-bucket bandwidth limiter
// for PITR object-store uploads, downloads, and offline scrubs.
type RateLimiter struct {
	mu             sync.Mutex
	bytesPerSecond int64
	burst          float64
	tokens         float64
	last           time.Time
}

// NewRateLimiter creates a token-bucket rate limiter capped at bytesPerSecond.
// Non-positive bytesPerSecond returns nil (unlimited).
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

// Limit returns the configured bytes/sec limit, or 0 when unlimited.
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

// WaitN blocks until n bytes of budget are available or ctx is canceled.
func (l *RateLimiter) WaitN(ctx context.Context, n int) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if l == nil || l.bytesPerSecond <= 0 || n <= 0 {
		return nil
	}
	rem := n
	for rem > 0 {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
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
			return ctx.Err()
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

type throttledReadCloser struct {
	ctx     context.Context
	inner   io.ReadCloser
	limiter *RateLimiter
}

func (r *throttledReadCloser) Read(dst []byte) (int, error) {
	if r.ctx != nil {
		if err := r.ctx.Err(); err != nil {
			return 0, err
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

func (r *throttledReadCloser) Close() error {
	return r.inner.Close()
}

// RetryPolicy configures idempotent retry with exponential backoff and jitter
// for transient object-store I/O errors.
type RetryPolicy struct {
	MaxAttempts  int
	InitialDelay time.Duration
	MaxDelay     time.Duration
	Jitter       float64
	IsRetryable  func(error) bool
}

// DefaultRetryPolicy returns a conservative production retry policy for
// transient object-store errors.
func DefaultRetryPolicy() RetryPolicy {
	return RetryPolicy{
		MaxAttempts:  4,
		InitialDelay: defaultRetryInitialWait,
		MaxDelay:     defaultRetryMaxWait,
		Jitter:       defaultRetryJitter,
	}
}

type s3HTTPStatusError struct {
	Op         string
	Key        string
	StatusCode int
	Message    string
}

func (e *s3HTTPStatusError) Error() string {
	if e.Message == "" {
		return "pitr: s3 " + e.Op + " " + quoteKey(e.Key) + ": HTTP " + itoa(e.StatusCode)
	}
	return "pitr: s3 " + e.Op + " " + quoteKey(e.Key) + ": HTTP " + itoa(e.StatusCode) + ": " + e.Message
}

func (e *s3HTTPStatusError) retryable() bool {
	return e.StatusCode == 408 || e.StatusCode == 429 || (e.StatusCode >= 500 && e.StatusCode <= 599)
}

func quoteKey(k string) string {
	return `"` + k + `"`
}

func itoa(v int) string {
	if v == 0 {
		return "0"
	}
	var buf [12]byte
	i := len(buf)
	neg := v < 0
	if neg {
		v = -v
	}
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}

// IsTransientError reports whether err is a transient I/O or HTTP 429/5xx
// failure safe to retry idempotently.
func IsTransientError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	if errors.Is(err, ErrNotFound) ||
		errors.Is(err, ErrInvalidKey) ||
		errors.Is(err, ErrCorrupted) ||
		errors.Is(err, ErrLSNGap) ||
		errors.Is(err, ErrChainBroken) ||
		errors.Is(err, ErrTargetOutOfRange) ||
		errors.Is(err, ErrEmptySegment) ||
		errors.Is(err, ErrInvalidTarget) ||
		errors.Is(err, ErrConflict) ||
		errors.Is(err, ErrArchiveGap) ||
		errors.Is(err, ErrArchiveOwnedByOther) ||
		errors.Is(err, ErrInvalidChain) ||
		errors.Is(err, ErrBackupHasDependents) {
		return false
	}
	var statusErr *s3HTTPStatusError
	if errors.As(err, &statusErr) {
		return statusErr.retryable()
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

// Retry executes fn up to policy.MaxAttempts times with exponential backoff
// and jitter on retryable errors, honoring ctx cancellation immediately.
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
			if err := ctx.Err(); err != nil {
				return err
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
				return ctx.Err()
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
	factor := (1 - jitter) + rand.Float64()*(2*jitter)
	out := time.Duration(float64(base) * factor)
	if out < time.Nanosecond {
		return time.Nanosecond
	}
	return out
}

// ResilientStoreOptions configures bounded concurrency, bandwidth throttling,
// and idempotent retry around any ObjectStore.
type ResilientStoreOptions struct {
	MaxConcurrency int
	BytesPerSecond int64
	BurstBytes     int64
	Retry          RetryPolicy
}

// ResilientStore wraps an ObjectStore with concurrency bounds, token-bucket
// bandwidth throttling, and exponential-backoff retries on transient errors.
type ResilientStore struct {
	inner   ObjectStore
	sem     chan struct{}
	limiter *RateLimiter
	retry   RetryPolicy
}

// NewResilientStore wraps inner with concurrency, bandwidth, and retry controls.
func NewResilientStore(inner ObjectStore, opts ResilientStoreOptions) *ResilientStore {
	if inner == nil {
		return nil
	}
	var sem chan struct{}
	if opts.MaxConcurrency > 0 {
		c := opts.MaxConcurrency
		if c > maxStoreConcurrency {
			c = maxStoreConcurrency
		}
		sem = make(chan struct{}, c)
	}
	return &ResilientStore{
		inner:   inner,
		sem:     sem,
		limiter: NewRateLimiter(opts.BytesPerSecond, opts.BurstBytes),
		retry:   opts.Retry,
	}
}

func (s *ResilientStore) acquire(ctx context.Context) (func(), error) {
	if s.sem == nil {
		if ctx != nil {
			return func() {}, ctx.Err()
		}
		return func() {}, nil
	}
	if ctx == nil {
		s.sem <- struct{}{}
		return func() { <-s.sem }, nil
	}
	select {
	case s.sem <- struct{}{}:
		return func() { <-s.sem }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s *ResilientStore) Put(ctx context.Context, key string, data []byte) error {
	return s.PutWithSHA256(ctx, key, data, "")
}

func (s *ResilientStore) PutWithSHA256(ctx context.Context, key string, data []byte, sha256HexDigest string) error {
	release, err := s.acquire(ctx)
	if err != nil {
		return err
	}
	defer release()
	return Retry(ctx, s.retry, func(_ int) error {
		if err := s.limiter.WaitN(ctx, len(data)); err != nil {
			return err
		}
		return putObjectWithSHA256(ctx, s.inner, key, data, sha256HexDigest)
	})
}

func (s *ResilientStore) Get(ctx context.Context, key string) ([]byte, error) {
	release, err := s.acquire(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	var out []byte
	err = Retry(ctx, s.retry, func(_ int) error {
		data, getErr := s.inner.Get(ctx, key)
		if getErr != nil {
			return getErr
		}
		if waitErr := s.limiter.WaitN(ctx, len(data)); waitErr != nil {
			return waitErr
		}
		out = data
		return nil
	})
	return out, err
}

func (s *ResilientStore) Open(ctx context.Context, key string) (io.ReadCloser, ObjectInfo, error) {
	release, err := s.acquire(ctx)
	if err != nil {
		return nil, ObjectInfo{}, err
	}
	var rc io.ReadCloser
	var info ObjectInfo
	err = Retry(ctx, s.retry, func(_ int) error {
		if streaming, ok := s.inner.(StreamingObjectStore); ok {
			reader, objInfo, openErr := streaming.Open(ctx, key)
			if openErr != nil {
				return openErr
			}
			rc = reader
			info = objInfo
			return nil
		}
		data, getErr := s.inner.Get(ctx, key)
		if getErr != nil {
			return getErr
		}
		rc = io.NopCloser(newBytesReader(data))
		info = ObjectInfo{Key: key, Size: int64(len(data))}
		return nil
	})
	if err != nil {
		release()
		return nil, ObjectInfo{}, err
	}
	wrapped := &resilientStreamCloser{
		inner:   &throttledReadCloser{ctx: ctx, inner: rc, limiter: s.limiter},
		release: release,
	}
	return wrapped, info, nil
}

type resilientStreamCloser struct {
	inner   io.ReadCloser
	once    sync.Once
	release func()
}

func (r *resilientStreamCloser) Read(dst []byte) (int, error) { return r.inner.Read(dst) }
func (r *resilientStreamCloser) Close() error {
	err := r.inner.Close()
	r.once.Do(r.release)
	return err
}

func (s *ResilientStore) Head(ctx context.Context, key string) (ObjectInfo, error) {
	release, err := s.acquire(ctx)
	if err != nil {
		return ObjectInfo{}, err
	}
	defer release()
	var info ObjectInfo
	err = Retry(ctx, s.retry, func(_ int) error {
		got, headErr := s.inner.Head(ctx, key)
		if headErr != nil {
			return headErr
		}
		info = got
		return nil
	})
	return info, err
}

func (s *ResilientStore) Delete(ctx context.Context, key string) error {
	release, err := s.acquire(ctx)
	if err != nil {
		return err
	}
	defer release()
	return Retry(ctx, s.retry, func(_ int) error {
		return s.inner.Delete(ctx, key)
	})
}

func (s *ResilientStore) List(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	release, err := s.acquire(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	var list []ObjectInfo
	err = Retry(ctx, s.retry, func(_ int) error {
		got, listErr := s.inner.List(ctx, prefix)
		if listErr != nil {
			return listErr
		}
		list = got
		return nil
	})
	return list, err
}

func (s *ResilientStore) CleanOrphanTempFiles(ctx context.Context, minAge time.Duration) (int, error) {
	if cleaner, ok := s.inner.(orphanTempCleaner); ok {
		return cleaner.CleanOrphanTempFiles(ctx, minAge)
	}
	return 0, nil
}

func newBytesReader(data []byte) io.Reader {
	return &sliceReader{data: data}
}

type sliceReader struct {
	data []byte
	off  int
}

func (r *sliceReader) Read(dst []byte) (int, error) {
	if r.off >= len(r.data) {
		return 0, io.EOF
	}
	n := copy(dst, r.data[r.off:])
	r.off += n
	return n, nil
}

var (
	_ ObjectStore          = (*ResilientStore)(nil)
	_ PrehashedPutter      = (*ResilientStore)(nil)
	_ StreamingObjectStore = (*ResilientStore)(nil)
)
