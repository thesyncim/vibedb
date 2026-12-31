package driver

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/query"
)

// Statements that can be cancelled wait for the lock's release. None may miss
// it, and the lock must still keep writers alone.
func TestCancellableWaitersShareTheDatabaseLock(t *testing.T) {
	var mu databaseLock
	var readers, writers atomic.Int32
	ctx := withCooperativeCancellation(context.Background(), new(query.CancelFlag))
	var wg sync.WaitGroup
	for client := range 8 {
		wg.Go(func() {
			for round := range 400 {
				if (client+round)%2 == 0 {
					if err := lockWriterContext(ctx, &mu); err != nil {
						t.Error(err)
						return
					}
					if writers.Add(1) != 1 || readers.Load() != 0 {
						t.Error("a writer was not alone")
					}
					writers.Add(-1)
					mu.Unlock()
					continue
				}
				if err := rlockContext(ctx, &mu); err != nil {
					t.Error(err)
					return
				}
				readers.Add(1)
				if writers.Load() != 0 {
					t.Error("a reader ran beside a writer")
				}
				readers.Add(-1)
				mu.RUnlock()
			}
		})
	}
	wg.Wait()
	if n := mu.waiting.Load(); n != 0 {
		t.Errorf("%d waiters are left", n)
	}
}

func TestCancelledWaiterLeavesTheDatabaseLock(t *testing.T) {
	var mu databaseLock
	mu.RLock()
	flag := new(query.CancelFlag)
	byDone, cancel := context.WithCancel(context.Background())
	results := make(chan error, 2)
	go func() { results <- lockWriterContext(byDone, &mu) }()
	go func() {
		results <- lockWriterContext(withCooperativeCancellation(context.Background(), flag), &mu)
	}()
	for mu.waiting.Load() != 2 {
		time.Sleep(time.Millisecond)
	}
	// Waiting writers do not keep a new reader out.
	if !mu.TryRLock() {
		t.Fatal("a waiting writer blocks readers")
	}
	mu.RUnlock()
	cancel()
	flag.Cancel()
	for range 2 {
		if err := <-results; !errors.Is(err, context.Canceled) && !errors.Is(err, query.ErrCanceled) {
			t.Errorf("cancelled wait returned %v", err)
		}
	}
	mu.RUnlock()
	if !mu.TryLock() {
		t.Fatal("a cancelled waiter took the lock")
	}
	mu.Unlock()
	if mu.waiters != nil || mu.waiting.Load() != 0 {
		t.Fatal("cancelled statements still registered")
	}
}

// Release the reader when the writer starts selecting on cancellation. This
// always exercises a failed TryLock, registration and wake, without scheduling
// another goroutine or counting the scheduler's own parking costs.
type releaseReaderContext struct {
	context.Context
	mu   databaseLock
	held bool
}

func (c *releaseReaderContext) Done() <-chan struct{} {
	if c.held {
		c.held = false
		c.mu.RUnlock()
	}
	return nil
}

func (c *releaseReaderContext) write(ctx context.Context) {
	c.mu.RLock()
	c.held = true
	if err := lockWriterContext(ctx, &c.mu); err != nil {
		panic(err)
	}
	c.mu.Unlock()
}

func TestContendedWriterReusesWaiter(t *testing.T) {
	c := &releaseReaderContext{Context: backgroundContext}
	ctx := &cooperativeContext{c, new(query.CancelFlag)}
	assertZeroAllocs(t, "contended writer", 1000, func() { c.write(ctx) })
	if c.held || c.mu.waiting.Load() != 0 {
		t.Fatal("reader or waiter retained")
	}
}

func BenchmarkContendedWriterWake(b *testing.B) {
	c := &releaseReaderContext{Context: backgroundContext}
	ctx := &cooperativeContext{c, new(query.CancelFlag)}
	c.write(ctx)
	b.ReportAllocs()
	for b.Loop() {
		c.write(ctx)
	}
}
