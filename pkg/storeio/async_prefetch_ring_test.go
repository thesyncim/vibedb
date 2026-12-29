package storeio

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func waitForGoroutines(t *testing.T, want int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= want {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	if got := runtime.NumGoroutine(); got > want {
		t.Fatalf("goroutine leak: got %d, want <= %d", got, want)
	}
}

func TestAsyncStripePrefetchRingSequential(t *testing.T) {
	const count = 48
	file, storeID, refs := newPageCacheFixture(t, count)
	cache, err := NewPageCache(file, PageCacheOptions{
		PageSize:      pageCacheTestPageSize,
		ResidentBytes: 16 * pageCacheTestPageSize,
		StoreID:       storeID,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := cache.Close(); err != nil {
			t.Errorf("cache Close: %v", err)
		}
	})

	ring, err := NewAsyncStripePrefetchRing(cache, AsyncStripePrefetchOptions{
		Depth:   5, // rounded up to 6 (2 banks of 3)
		Workers: 3,
	})
	if err != nil {
		t.Fatal(err)
	}
	if ring.totalCap != 6 || ring.bankCap != 3 {
		t.Fatalf("ring caps = (%d, %d), want (6, 3)", ring.totalCap, ring.bankCap)
	}

	errCh := make(chan error, 1)
	go func() {
		for _, ref := range refs {
			if subErr := ring.Submit(ref); subErr != nil {
				errCh <- subErr
				return
			}
		}
		errCh <- nil
	}()

	for i, wantRef := range refs {
		res, waitErr := ring.WaitNext()
		if waitErr != nil {
			t.Fatalf("WaitNext[%d] err = %v", i, waitErr)
		}
		if res.Err != nil {
			t.Fatalf("WaitNext[%d] res.Err = %v", i, res.Err)
		}
		if res.Ref != wantRef {
			res.Lease.Release()
			t.Fatalf("WaitNext[%d] ref = %+v, want %+v", i, res.Ref, wantRef)
		}
		if got := res.Lease.Payload()[0]; got != byte(i+1) {
			res.Lease.Release()
			t.Fatalf("WaitNext[%d] payload[0] = %d, want %d", i, got, byte(i+1))
		}
		res.Lease.Release()
	}
	if subErr := <-errCh; subErr != nil {
		t.Fatalf("Submit err = %v", subErr)
	}
	if err := ring.Close(); err != nil {
		t.Fatalf("ring Close: %v", err)
	}
	if ring.Len() != 0 {
		t.Fatalf("Len after drain = %d, want 0", ring.Len())
	}
}

func TestAsyncStripePrefetchRingEmptyAndValidation(t *testing.T) {
	if _, err := NewAsyncStripePrefetchRing(nil, AsyncStripePrefetchOptions{}); err == nil {
		t.Fatal("expected error for nil cache and nil Fetch")
	}
	if _, err := NewAsyncStripePrefetchRing(nil, AsyncStripePrefetchOptions{
		Depth: -1,
		Fetch: func(context.Context, PageRef) (PageLease, error) { return PageLease{}, nil },
	}); err == nil {
		t.Fatal("expected error for negative Depth")
	}
	if _, err := NewAsyncStripePrefetchRing(nil, AsyncStripePrefetchOptions{
		Workers: -1,
		Fetch:   func(context.Context, PageRef) (PageLease, error) { return PageLease{}, nil },
	}); err == nil {
		t.Fatal("expected error for negative Workers")
	}

	var nilRing *AsyncStripePrefetchRing
	if nilRing.Len() != 0 {
		t.Fatal("nil Len != 0")
	}
	if err := nilRing.Submit(PageRef{}); !errors.Is(err, ErrPrefetchRingClosed) {
		t.Fatalf("nil Submit err = %v, want ErrPrefetchRingClosed", err)
	}
	if _, err := nilRing.WaitNext(); !errors.Is(err, ErrPrefetchRingClosed) {
		t.Fatalf("nil WaitNext err = %v, want ErrPrefetchRingClosed", err)
	}
	nilRing.Cancel()
	if err := nilRing.Close(); err != nil {
		t.Fatalf("nil Close err = %v", err)
	}

	ring, err := NewAsyncStripePrefetchRing(nil, AsyncStripePrefetchOptions{
		Fetch: func(context.Context, PageRef) (PageLease, error) { return PageLease{}, nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := ring.Close(); err != nil {
		t.Fatal(err)
	}
	if err := ring.Close(); err != nil {
		t.Fatalf("second Close err = %v", err)
	}
	if err := ring.Submit(PageRef{}); !errors.Is(err, ErrPrefetchRingClosed) {
		t.Fatalf("Submit after Close err = %v, want ErrPrefetchRingClosed", err)
	}
	if _, err := ring.WaitNext(); !errors.Is(err, ErrPrefetchRingClosed) {
		t.Fatalf("WaitNext after Close err = %v, want ErrPrefetchRingClosed", err)
	}
}

func TestAsyncStripePrefetchRingErrors(t *testing.T) {
	file, storeID, refs := newPageCacheFixture(t, 6)
	cache, err := NewPageCache(file, PageCacheOptions{
		PageSize:      pageCacheTestPageSize,
		ResidentBytes: 6 * pageCacheTestPageSize,
		StoreID:       storeID,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := cache.Close(); err != nil {
			t.Errorf("cache Close: %v", err)
		}
	})

	sentinel := errors.New("boom")
	ring, err := NewAsyncStripePrefetchRing(cache, AsyncStripePrefetchOptions{
		Depth:   6,
		Workers: 2,
		Fetch: func(ctx context.Context, ref PageRef) (PageLease, error) {
			if ref.LogicalID%2 == 1 {
				// Return a lease alongside error to verify defensive release.
				l, _ := cache.Acquire(ref)
				return l, sentinel
			}
			return cache.Acquire(ref)
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, ref := range refs {
		if err := ring.Submit(ref); err != nil {
			t.Fatal(err)
		}
	}
	for i, ref := range refs {
		res, waitErr := ring.WaitNext()
		if waitErr != nil {
			t.Fatalf("WaitNext[%d] err = %v", i, waitErr)
		}
		if ref.LogicalID%2 == 1 {
			if !errors.Is(res.Err, sentinel) {
				t.Fatalf("WaitNext[%d] res.Err = %v, want %v", i, res.Err, sentinel)
			}
		} else {
			if res.Err != nil || res.Lease.Payload()[0] != byte(i+1) {
				res.Lease.Release()
				t.Fatalf("WaitNext[%d] = err %v, want payload %d", i, res.Err, i+1)
			}
			res.Lease.Release()
		}
	}
	if err := ring.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestAsyncStripePrefetchRingCancel(t *testing.T) {
	file, storeID, refs := newPageCacheFixture(t, 8)
	cache, err := NewPageCache(file, PageCacheOptions{
		PageSize:      pageCacheTestPageSize,
		ResidentBytes: 8 * pageCacheTestPageSize,
		StoreID:       storeID,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := cache.Close(); err != nil {
			t.Errorf("cache Close: %v", err)
		}
	})

	started := make(chan struct{}, 2)
	ring, err := NewAsyncStripePrefetchRing(cache, AsyncStripePrefetchOptions{
		Depth:   4,
		Workers: 2,
		Fetch: func(ctx context.Context, ref PageRef) (PageLease, error) {
			if ref.LogicalID == refs[0].LogicalID {
				select {
				case started <- struct{}{}:
				default:
				}
				<-ctx.Done()
				// Even if a worker returns a lease after cancel, ring must release it.
				return cache.Acquire(ref)
			}
			return cache.Acquire(ref)
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Fill both banks (depth=4) so a 5th Submit blocks on backpressure while
	// refs[0] (head) stays in-flight so WaitNext also blocks.
	for i := range 4 {
		if err := ring.Submit(refs[i]); err != nil {
			t.Fatal(err)
		}
	}
	<-started

	subErr := make(chan error, 1)
	go func() {
		subErr <- ring.Submit(refs[4])
	}()
	waitErr := make(chan error, 1)
	go func() {
		res, e := ring.WaitNext()
		if e == nil {
			res.Lease.Release()
		}
		waitErr <- e
	}()

	time.Sleep(15 * time.Millisecond)
	ring.Cancel()
	ring.Cancel() // idempotent

	if got := <-subErr; !errors.Is(got, ErrPrefetchRingCanceled) {
		t.Fatalf("blocked Submit err = %v, want ErrPrefetchRingCanceled", got)
	}
	if got := <-waitErr; !errors.Is(got, ErrPrefetchRingCanceled) {
		t.Fatalf("blocked WaitNext err = %v, want ErrPrefetchRingCanceled", got)
	}
	if err := ring.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestAsyncStripePrefetchRingBackpressure(t *testing.T) {
	var inFlight atomic.Int32
	var maxInFlight atomic.Int32
	ring, err := NewAsyncStripePrefetchRing(nil, AsyncStripePrefetchOptions{
		Depth:   2,
		Workers: 2,
		Fetch: func(ctx context.Context, ref PageRef) (PageLease, error) {
			cur := inFlight.Add(1)
			for {
				prev := maxInFlight.Load()
				if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
					break
				}
			}
			time.Sleep(time.Millisecond)
			inFlight.Add(-1)
			return PageLease{}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer ring.Close()

	if err := ring.Submit(PageRef{LogicalID: 1}); err != nil {
		t.Fatal(err)
	}
	if err := ring.Submit(PageRef{LogicalID: 2}); err != nil {
		t.Fatal(err)
	}
	thirdDone := make(chan error, 1)
	go func() {
		thirdDone <- ring.Submit(PageRef{LogicalID: 3})
	}()
	select {
	case err := <-thirdDone:
		t.Fatalf("third Submit bypassed depth=2 backpressure: err=%v", err)
	case <-time.After(15 * time.Millisecond):
	}
	if _, err := ring.WaitNext(); err != nil {
		t.Fatal(err)
	}
	if err := <-thirdDone; err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, err := ring.WaitNext(); err != nil {
			t.Fatal(err)
		}
	}
	if maxInFlight.Load() > 2 {
		t.Fatalf("max in-flight = %d, want <= 2", maxInFlight.Load())
	}
}

func TestAsyncStripePrefetchRingGoroutineLeak(t *testing.T) {
	before := runtime.NumGoroutine()
	for range 12 {
		ring, err := NewAsyncStripePrefetchRing(nil, AsyncStripePrefetchOptions{
			Depth:   8,
			Workers: 4,
			Fetch: func(ctx context.Context, ref PageRef) (PageLease, error) {
				select {
				case <-ctx.Done():
					return PageLease{}, ctx.Err()
				case <-time.After(50 * time.Microsecond):
					return PageLease{}, nil
				}
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		for i := range 6 {
			_ = ring.Submit(PageRef{LogicalID: uint64(i + 1)})
		}
		ring.Cancel()
		if err := ring.Close(); err != nil {
			t.Fatal(err)
		}
	}
	waitForGoroutines(t, before)
}

func TestAsyncStripePrefetchRingConcurrentRaceStress(t *testing.T) {
	const rounds = 16
	for r := range rounds {
		ring, err := NewAsyncStripePrefetchRing(nil, AsyncStripePrefetchOptions{
			Depth:   8,
			Workers: 4,
			Fetch: func(ctx context.Context, ref PageRef) (PageLease, error) {
				if ref.LogicalID%11 == 0 {
					return PageLease{}, errors.New("synthetic error")
				}
				time.Sleep(50 * time.Microsecond)
				return PageLease{}, nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			for i := range 40 {
				if err := ring.Submit(PageRef{LogicalID: uint64(i + 1)}); err != nil {
					return
				}
			}
		}()
		go func() {
			defer wg.Done()
			for i := range 40 {
				if _, err := ring.WaitNext(); err != nil {
					return
				}
				if r%3 == 0 && i == 12 {
					ring.Cancel()
					return
				}
			}
		}()
		wg.Wait()
		if err := ring.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func BenchmarkAsyncStripePrefetchRingOverlap(b *testing.B) {
	const (
		batchPages = 32
		ioLatency  = 25 * time.Microsecond
		workTime   = 10 * time.Microsecond
	)
	refs := make([]PageRef, batchPages)
	for i := range refs {
		refs[i] = PageRef{LogicalID: uint64(i + 1), Length: pageCacheTestPageSize}
	}
	spin := func(d time.Duration) {
		end := time.Now().Add(d)
		for time.Now().Before(end) {
		}
	}

	b.Run("SequentialNoPrefetch", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			for range refs {
				time.Sleep(ioLatency)
				spin(workTime)
			}
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(max(1, b.N*batchPages)), "ns/page")
	})

	b.Run("DoubleBufferedRing_d8_w4", func(b *testing.B) {
		ring, err := NewAsyncStripePrefetchRing(nil, AsyncStripePrefetchOptions{
			Depth:   8,
			Workers: 4,
			Fetch: func(ctx context.Context, ref PageRef) (PageLease, error) {
				time.Sleep(ioLatency)
				return PageLease{}, nil
			},
		})
		if err != nil {
			b.Fatal(err)
		}
		defer ring.Close()
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			done := make(chan error, 1)
			go func() {
				for _, ref := range refs {
					if subErr := ring.Submit(ref); subErr != nil {
						done <- subErr
						return
					}
				}
				done <- nil
			}()
			for range refs {
				if _, waitErr := ring.WaitNext(); waitErr != nil {
					b.Fatal(waitErr)
				}
				spin(workTime)
			}
			if subErr := <-done; subErr != nil {
				b.Fatal(subErr)
			}
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(max(1, b.N*batchPages)), "ns/page")
	})

	b.Run("PageCacheWarmThroughput", func(b *testing.B) {
		file, storeID, cacheRefs := newPageCacheFixture(b, batchPages)
		cache, err := NewPageCache(file, PageCacheOptions{
			PageSize:      pageCacheTestPageSize,
			ResidentBytes: batchPages * pageCacheTestPageSize,
			StoreID:       storeID,
		})
		if err != nil {
			b.Fatal(err)
		}
		defer cache.Close()
		ring, err := NewAsyncStripePrefetchRing(cache, AsyncStripePrefetchOptions{
			Depth:   8,
			Workers: 2,
		})
		if err != nil {
			b.Fatal(err)
		}
		defer ring.Close()
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			done := make(chan error, 1)
			go func() {
				for _, ref := range cacheRefs {
					if subErr := ring.Submit(ref); subErr != nil {
						done <- subErr
						return
					}
				}
				done <- nil
			}()
			for range cacheRefs {
				res, waitErr := ring.WaitNext()
				if waitErr != nil || res.Err != nil {
					b.Fatalf("WaitNext = (%v, %v)", res.Err, waitErr)
				}
				sink += uint64(res.Lease.Payload()[0])
				res.Lease.Release()
			}
			if subErr := <-done; subErr != nil {
				b.Fatal(subErr)
			}
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(max(1, b.N*batchPages)), "ns/page")
	})
}
