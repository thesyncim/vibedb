package controllerlease

import (
	"context"
	"errors"
	"runtime"
	"sync/atomic"
	"testing"
	"time"
)

// countingStore counts the Store calls made through it.
type countingStore struct {
	Store
	calls atomic.Int64
}

func (s *countingStore) Read(ctx context.Context, key string) (LeaseRecord, bool, error) {
	s.calls.Add(1)
	return s.Store.Read(ctx, key)
}

func (s *countingStore) CompareAndSwap(ctx context.Context, key string, expected *LeaseRecord, next LeaseRecord) (bool, LeaseRecord, error) {
	s.calls.Add(1)
	return s.Store.CompareAndSwap(ctx, key, expected, next)
}

func TestElectorRetireNeverReacquires(t *testing.T) {
	const key = "vibedb/controller/split"
	const ttl = 10 * time.Second
	clock := newFakeClock(time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC))
	shared := NewMemoryStore()
	retiring := &countingStore{Store: shared}
	e1, err := NewElector(retiring, Config{Key: key, Holder: "frontend-1", LeaseTTL: ttl, Clock: clock.Now})
	if err != nil {
		t.Fatal(err)
	}
	e2, err := NewElector(shared, Config{Key: key, Holder: "frontend-2", LeaseTTL: ttl, Clock: clock.Now})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	if ok, epoch, err := e1.Step(ctx); err != nil || !ok || epoch != 1 {
		t.Fatalf("e1 acquire = (%v, %d, %v), want (true, 1, nil)", ok, epoch, err)
	}
	if err := e1.Retire(ctx); err != nil {
		t.Fatalf("e1.Retire: %v", err)
	}
	if st := e1.Status(); st.Leader || !st.Retired {
		t.Fatalf("e1.Status() after Retire = %+v, want retired and not leader", st)
	}
	if rec, _, _ := shared.Read(ctx, key); rec != (LeaseRecord{Epoch: 1}) {
		t.Fatalf("store after Retire = %+v, want released record at epoch 1", rec)
	}
	if ok, epoch, err := e2.Step(ctx); err != nil || !ok || epoch != 2 {
		t.Fatalf("standby takeover = (%v, %d, %v), want (true, 2, nil)", ok, epoch, err)
	}

	// Across many terms, each ending in a released or lapsed lease that any
	// candidate could take, the retired elector never acquires and never
	// touches the store; the standby advances exactly one epoch per term.
	calls := retiring.calls.Load()
	for epoch := uint64(2); epoch < 52; epoch++ {
		if epoch%2 == 0 {
			if err := e2.Release(ctx); err != nil {
				t.Fatalf("epoch %d: e2.Release: %v", epoch, err)
			}
		} else {
			clock.Advance(ttl + time.Second)
		}
		if ok, _, err := e1.Step(ctx); ok || !errors.Is(err, ErrRetired) {
			t.Fatalf("epoch %d: retired e1.Step = (%v, %v), want (false, ErrRetired)", epoch, ok, err)
		}
		if _, ok := e1.Lease(); ok {
			t.Fatalf("epoch %d: retired e1.Lease() reports held", epoch)
		}
		if ok, got, err := e2.Step(ctx); err != nil || !ok || got != epoch+1 {
			t.Fatalf("epoch %d: e2.Step = (%v, %d, %v), want (true, %d, nil)", epoch, ok, got, err, epoch+1)
		}
	}
	if got := retiring.calls.Load(); got != calls {
		t.Fatalf("retired elector made %d store calls, want 0", got-calls)
	}
	if err := e1.Retire(ctx); err != nil {
		t.Fatalf("repeated Retire: %v", err)
	}
	if epoch, ok := e2.Lease(); !ok || epoch != 52 {
		t.Fatalf("e2.Lease() after repeated e1.Retire = (%d, %v), want (52, true)", epoch, ok)
	}
}

// gatedCASStore holds the next armed CompareAndSwap, after it has been
// applied, until the test opens the gate. Later calls pass straight through.
type gatedCASStore struct {
	Store
	armed   atomic.Bool
	applied chan struct{}
	gate    chan struct{}
}

func (s *gatedCASStore) CompareAndSwap(ctx context.Context, key string, expected *LeaseRecord, next LeaseRecord) (bool, LeaseRecord, error) {
	swapped, observed, err := s.Store.CompareAndSwap(ctx, key, expected, next)
	if s.armed.CompareAndSwap(true, false) {
		close(s.applied)
		<-s.gate
	}
	return swapped, observed, err
}

func TestElectorRetireDuringInFlightStepLeavesNothingHeld(t *testing.T) {
	const key = "vibedb/controller/split"
	const ttl = 10 * time.Second
	for _, renewal := range []bool{false, true} {
		name := "acquire"
		if renewal {
			name = "renewal"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			clock := newFakeClock(time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC))
			shared := NewMemoryStore()
			gated := &gatedCASStore{Store: shared, applied: make(chan struct{}), gate: make(chan struct{})}
			var acquisitions, losses atomic.Int64
			e1, err := NewElector(gated, Config{
				Key: key, Holder: "frontend-1", LeaseTTL: ttl, Clock: clock.Now,
				OnAcquire: func(context.Context, uint64) { acquisitions.Add(1) },
				OnLose:    func(uint64) { losses.Add(1) },
			})
			if err != nil {
				t.Fatal(err)
			}
			e2, err := NewElector(shared, Config{Key: key, Holder: "frontend-2", LeaseTTL: ttl, Clock: clock.Now})
			if err != nil {
				t.Fatal(err)
			}
			wantAcquisitions := int64(0)
			if renewal {
				if ok, epoch, err := e1.Step(ctx); err != nil || !ok || epoch != 1 {
					t.Fatalf("e1 acquire = (%v, %d, %v), want (true, 1, nil)", ok, epoch, err)
				}
				wantAcquisitions = 1
				clock.Advance(time.Second)
			}
			gated.armed.Store(true)

			type stepResult struct {
				ok  bool
				err error
			}
			stepDone := make(chan stepResult, 1)
			go func() {
				ok, _, err := e1.Step(ctx)
				stepDone <- stepResult{ok, err}
			}()
			<-gated.applied // the Step's write is committed and its Step is still in flight

			retireDone := make(chan error, 1)
			go func() { retireDone <- e1.Retire(ctx) }()
			for !e1.Status().Retired {
				runtime.Gosched()
			}
			if _, ok := e1.Lease(); ok {
				t.Fatal("e1.Lease() reports held once Retire began")
			}
			close(gated.gate)

			if res := <-stepDone; res.ok || !errors.Is(res.err, ErrRetired) {
				t.Fatalf("in-flight Step = (%v, %v), want (false, ErrRetired)", res.ok, res.err)
			}
			if err := <-retireDone; err != nil {
				t.Fatalf("Retire: %v", err)
			}
			if _, ok := e1.Lease(); ok {
				t.Fatal("e1.Lease() reports held after Retire")
			}
			if got := acquisitions.Load(); got != wantAcquisitions {
				t.Fatalf("OnAcquire calls = %d, want %d", got, wantAcquisitions)
			}
			if got := losses.Load(); got != wantAcquisitions {
				t.Fatalf("OnLose calls = %d, want %d", got, wantAcquisitions)
			}
			if rec, _, _ := shared.Read(ctx, key); rec != (LeaseRecord{Epoch: 1}) {
				t.Fatalf("store after Retire = %+v, want released record at epoch 1", rec)
			}
			if ok, epoch, err := e2.Step(ctx); err != nil || !ok || epoch != 2 {
				t.Fatalf("standby takeover = (%v, %d, %v), want (true, 2, nil)", ok, epoch, err)
			}
			if ok, _, err := e1.Step(ctx); ok || !errors.Is(err, ErrRetired) {
				t.Fatalf("e1.Step after Retire = (%v, %v), want (false, ErrRetired)", ok, err)
			}
		})
	}
}

func TestElectorRunReturnsAfterRetire(t *testing.T) {
	const key = "vibedb/controller/split"
	ctx := t.Context()
	clock := newFakeClock(time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC))
	store := NewMemoryStore()
	acquired := make(chan uint64, 4)
	e1, err := NewElector(store, Config{
		Key: key, Holder: "frontend-1", LeaseTTL: 10 * time.Second,
		RenewInterval: time.Millisecond, RetryInterval: time.Millisecond, Clock: clock.Now,
		OnAcquire: func(_ context.Context, epoch uint64) { acquired <- epoch },
	})
	if err != nil {
		t.Fatal(err)
	}
	runDone := make(chan error, 1)
	go func() { runDone <- e1.Run(ctx) }()
	if epoch := <-acquired; epoch != 1 {
		t.Fatalf("Run acquired epoch %d, want 1", epoch)
	}
	if err := e1.Retire(ctx); err != nil {
		t.Fatalf("Retire: %v", err)
	}
	if err := <-runDone; !errors.Is(err, ErrRetired) {
		t.Fatalf("Run after Retire = %v, want ErrRetired", err)
	}
	if rec, _, _ := store.Read(ctx, key); rec != (LeaseRecord{Epoch: 1}) {
		t.Fatalf("store after Run exit = %+v, want released record at epoch 1", rec)
	}
	select {
	case epoch := <-acquired:
		t.Fatalf("retired elector acquired epoch %d", epoch)
	default:
	}

	// An elector retired before it ever runs (a frontend restarted while
	// draining) returns at once without touching the store.
	counted := &countingStore{Store: store}
	e3, err := NewElector(counted, Config{Key: key, Holder: "frontend-3", LeaseTTL: 10 * time.Second, Clock: clock.Now})
	if err != nil {
		t.Fatal(err)
	}
	if err := e3.Retire(ctx); err != nil {
		t.Fatalf("Retire before Run: %v", err)
	}
	if err := e3.Run(ctx); !errors.Is(err, ErrRetired) {
		t.Fatalf("Run of a retired elector = %v, want ErrRetired", err)
	}
	if got := counted.calls.Load(); got != 0 {
		t.Fatalf("elector retired before Run made %d store calls, want 0", got)
	}
}
