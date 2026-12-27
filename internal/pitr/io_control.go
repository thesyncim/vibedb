package pitr

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/internal/ratelimit"
)

const maxStoreConcurrency = 64

// A nil semaphore permits unlimited operations. An Open transfers ownership
// of its slot to the returned stream until Close.
type storeSlots chan struct{}

func newStoreSlots(limit int) storeSlots {
	if limit <= 0 {
		return nil
	}
	return make(storeSlots, min(limit, maxStoreConcurrency))
}

func (slots storeSlots) acquire(ctx context.Context) error {
	if slots == nil {
		if ctx == nil {
			return nil
		}
		return ctx.Err()
	}
	if ctx == nil {
		slots <- struct{}{}
		return nil
	}
	select {
	case slots <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (slots storeSlots) release() {
	if slots != nil {
		<-slots
	}
}

type throttledReader struct {
	ctx     context.Context
	inner   io.ReadCloser
	limiter *ratelimit.Bandwidth
}

func (r *throttledReader) Read(dst []byte) (int, error) {
	if r.ctx != nil {
		if err := r.ctx.Err(); err != nil {
			return 0, err
		}
	}
	dst = dst[:r.limiter.ReadSize(len(dst))]
	n, err := r.inner.Read(dst)
	if n > 0 && r.limiter != nil && !r.limiter.WaitBytes(r.ctx, n) {
		return n, r.ctx.Err()
	}
	return n, err
}

type storeStream struct {
	throttledReader
	slots storeSlots
	once  sync.Once
}

func (r *storeStream) Close() error {
	err := r.inner.Close()
	r.once.Do(r.slots.release)
	return err
}

// RetryPolicy configures idempotent transfer retries.
type RetryPolicy = ratelimit.RetryPolicy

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
	return errors.Is(err, ErrTransientIO) || ratelimit.TransientIO(err)
}

// Retry executes fn up to policy.MaxAttempts times with exponential backoff
// and jitter on retryable errors, honoring ctx cancellation immediately.
func Retry(ctx context.Context, policy RetryPolicy, fn func(attempt int) error) error {
	retryable := policy.IsRetryable
	if retryable == nil {
		retryable = IsTransientError
	}
	backoff := policy.Backoff()
	for attempt := 1; ; attempt++ {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		err := fn(attempt)
		if err == nil || attempt >= policy.MaxAttempts || !retryable(err) {
			return err
		}
		if !backoff.Wait(ctx) {
			return ctx.Err()
		}
	}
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
	sem     storeSlots
	limiter *ratelimit.Bandwidth
	retry   RetryPolicy
}

// NewResilientStore wraps inner with concurrency, bandwidth, and retry controls.
func NewResilientStore(inner ObjectStore, opts ResilientStoreOptions) *ResilientStore {
	if inner == nil {
		return nil
	}
	return &ResilientStore{
		inner:   inner,
		sem:     newStoreSlots(opts.MaxConcurrency),
		limiter: ratelimit.NewBandwidth(opts.BytesPerSecond, opts.BurstBytes),
		retry:   opts.Retry,
	}
}

func (s *ResilientStore) Put(ctx context.Context, key string, data []byte) error {
	return s.PutWithSHA256(ctx, key, data, "")
}

func (s *ResilientStore) PutWithSHA256(ctx context.Context, key string, data []byte, sha256HexDigest string) error {
	if err := s.sem.acquire(ctx); err != nil {
		return err
	}
	defer s.sem.release()
	return Retry(ctx, s.retry, func(_ int) error {
		if !s.limiter.WaitBytes(ctx, len(data)) {
			return ctx.Err()
		}
		return putObjectWithSHA256(ctx, s.inner, key, data, sha256HexDigest)
	})
}

func (s *ResilientStore) Get(ctx context.Context, key string) ([]byte, error) {
	if err := s.sem.acquire(ctx); err != nil {
		return nil, err
	}
	defer s.sem.release()
	var out []byte
	err := Retry(ctx, s.retry, func(_ int) error {
		data, getErr := s.inner.Get(ctx, key)
		if getErr != nil {
			return getErr
		}
		if !s.limiter.WaitBytes(ctx, len(data)) {
			return ctx.Err()
		}
		out = data
		return nil
	})
	return out, err
}

func (s *ResilientStore) Open(ctx context.Context, key string) (io.ReadCloser, ObjectInfo, error) {
	if err := s.sem.acquire(ctx); err != nil {
		return nil, ObjectInfo{}, err
	}
	var rc io.ReadCloser
	var info ObjectInfo
	err := Retry(ctx, s.retry, func(_ int) error {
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
		rc = io.NopCloser(bytes.NewReader(data))
		info = ObjectInfo{Key: key, Size: int64(len(data))}
		return nil
	})
	if err != nil {
		s.sem.release()
		return nil, ObjectInfo{}, err
	}
	return &storeStream{
		throttledReader: throttledReader{ctx: ctx, inner: rc, limiter: s.limiter},
		slots:           s.sem,
	}, info, nil
}

func (s *ResilientStore) Head(ctx context.Context, key string) (ObjectInfo, error) {
	if err := s.sem.acquire(ctx); err != nil {
		return ObjectInfo{}, err
	}
	defer s.sem.release()
	var info ObjectInfo
	err := Retry(ctx, s.retry, func(_ int) error {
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
	if err := s.sem.acquire(ctx); err != nil {
		return err
	}
	defer s.sem.release()
	return Retry(ctx, s.retry, func(_ int) error {
		return s.inner.Delete(ctx, key)
	})
}

func (s *ResilientStore) List(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	if err := s.sem.acquire(ctx); err != nil {
		return nil, err
	}
	defer s.sem.release()
	var list []ObjectInfo
	err := Retry(ctx, s.retry, func(_ int) error {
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

var (
	_ ObjectStore          = (*ResilientStore)(nil)
	_ PrehashedPutter      = (*ResilientStore)(nil)
	_ StreamingObjectStore = (*ResilientStore)(nil)
)
