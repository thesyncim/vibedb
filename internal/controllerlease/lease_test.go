package controllerlease

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock(start time.Time) *fakeClock {
	return &fakeClock{now: start}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

func TestLeaseRecordBinaryCodecRoundTripAndValidation(t *testing.T) {
	rec := LeaseRecord{
		Holder:            "gateway-node-1/inc-42",
		Epoch:             7,
		ExpiresAtUnixNano: time.Date(2026, 11, 27, 18, 0, 0, 0, time.UTC).UnixNano(),
	}
	raw, err := rec.MarshalBinary()
	if err != nil {
		t.Fatalf("MarshalBinary: %v", err)
	}
	got, err := UnmarshalBinary(raw)
	if err != nil {
		t.Fatalf("UnmarshalBinary: %v", err)
	}
	if got != rec {
		t.Fatalf("round-trip = %+v, want %+v", got, rec)
	}

	// Gracefully released record (Holder == "", ExpiresAtUnixNano == 0, Epoch > 0).
	released := LeaseRecord{Epoch: 7}
	rawRel, err := released.MarshalBinary()
	if err != nil {
		t.Fatalf("MarshalBinary(released): %v", err)
	}
	gotRel, err := UnmarshalBinary(rawRel)
	if err != nil || gotRel != released {
		t.Fatalf("released round-trip = %+v, err=%v", gotRel, err)
	}

	// Malformed records must fail closed.
	if _, err := (LeaseRecord{}).MarshalBinary(); !errors.Is(err, ErrInvalidRecord) {
		t.Fatalf("zero record err = %v, want ErrInvalidRecord", err)
	}
	if _, err := UnmarshalBinary([]byte{1, 2, 3}); !errors.Is(err, ErrInvalidRecord) {
		t.Fatalf("short frame err = %v, want ErrInvalidRecord", err)
	}
	badVer := append([]byte(nil), raw...)
	badVer[0] = 99
	if _, err := UnmarshalBinary(badVer); !errors.Is(err, ErrInvalidRecord) {
		t.Fatalf("bad version err = %v, want ErrInvalidRecord", err)
	}
}

func TestRequestLedgerSplitLeaseCancellation(t *testing.T) {
	e, err := NewElector(NewMemoryStore(), Config{Key: "ledger", Holder: "a", LeaseTTL: 10 * time.Second, RenewInterval: 3 * time.Second, RetryInterval: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	ok, epoch, err := e.Step(ctx)
	if !ok || err != nil {
		t.Fatal(err)
	}
	if _, _, err = e.BindEpoch(ctx, epoch+1); !errors.Is(err, ErrStaleEpoch) {
		t.Fatal(err)
	}
	worker, cancel, err := e.BindEpoch(ctx, epoch)
	if err != nil {
		t.Fatal(err)
	}
	defer cancel()
	if got, ok := EpochFromContext(worker); !ok || got != epoch {
		t.Fatal("missing epoch")
	}
	if err = e.Release(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-worker.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("stale worker survived step-down")
	}
	if ctx.Err() != nil {
		t.Fatal("cancelled caller")
	}
}

func TestElectorAcquireRenewFailoverAndFencing(t *testing.T) {
	store := NewMemoryStore()
	clock := newFakeClock(time.Date(2026, 11, 27, 18, 0, 0, 0, time.UTC))

	var leader1CtxCancelled atomic.Bool
	var leader1LostEpoch atomic.Uint64
	e1, err := NewElector(store, Config{
		Key:           "vibedb/controller/split",
		Holder:        "frontend-1",
		LeaseTTL:      10 * time.Second,
		RenewInterval: 3 * time.Second,
		RetryInterval: 2 * time.Second,
		Clock:         clock.Now,
		OnAcquire: func(ctx context.Context, _ uint64) {
			<-ctx.Done()
			leader1CtxCancelled.Store(true)
		},
		OnLose: func(epoch uint64) {
			leader1LostEpoch.Store(epoch)
		},
	})
	if err != nil {
		t.Fatalf("NewElector e1: %v", err)
	}

	e2, err := NewElector(store, Config{
		Key:           "vibedb/controller/split",
		Holder:        "frontend-2",
		LeaseTTL:      10 * time.Second,
		RenewInterval: 3 * time.Second,
		RetryInterval: 2 * time.Second,
		Clock:         clock.Now,
	})
	if err != nil {
		t.Fatalf("NewElector e2: %v", err)
	}

	ctx := t.Context()

	// 1. e1 acquires epoch 1; e2 cannot steal while unexpired.
	ok, epoch, err := e1.Step(ctx)
	if err != nil || !ok || epoch != 1 {
		t.Fatalf("e1 acquire = (%v, %d, %v), want (true, 1, nil)", ok, epoch, err)
	}
	ok2, obs2, err := e2.Step(ctx)
	if err != nil || ok2 || obs2 != 1 {
		t.Fatalf("e2 while e1 valid = (%v, %d, %v), want (false, 1, nil)", ok2, obs2, err)
	}

	// 2. e1 renews at +4s: keeps epoch 1 and extends deadline to +14s.
	clock.Advance(4 * time.Second)
	ok, epoch, err = e1.Step(ctx)
	if err != nil || !ok || epoch != 1 {
		t.Fatalf("e1 renew = (%v, %d, %v), want (true, 1, nil)", ok, epoch, err)
	}
	if curEpoch, curOK := e1.Lease(); !curOK || curEpoch != 1 {
		t.Fatalf("e1.Lease() after renew = (%d, %v), want (1, true)", curEpoch, curOK)
	}

	// 3. Simulate e1 pause past its renewed deadline (+11s -> total +15s > +14s).
	// Even before e1 runs Step, e1.Lease() MUST fail closed (no split brain).
	clock.Advance(11 * time.Second)
	if _, curOK := e1.Lease(); curOK {
		t.Fatal("e1.Lease() returned true past its lease deadline")
	}

	// 4. e2 acquires epoch 2 cleanly via CAS.
	ok2, epoch2, err := e2.Step(ctx)
	if err != nil || !ok2 || epoch2 != 2 {
		t.Fatalf("e2 failover = (%v, %d, %v), want (true, 2, nil)", ok2, epoch2, err)
	}
	if err := Guard(1, epoch2); !errors.Is(err, ErrStaleEpoch) {
		t.Fatalf("Guard(1, 2) = %v, want ErrStaleEpoch", err)
	}
	if err := Guard(epoch2, epoch2); err != nil {
		t.Fatalf("Guard(2, 2) = %v, want nil", err)
	}

	// 5. Paused e1 wakes up and runs Step: must step down cleanly and cancel its
	// leadership context without disturbing e2.
	ok, epoch, err = e1.Step(ctx)
	if err != nil || ok {
		t.Fatalf("paused e1 wakeup Step = (%v, %d, %v), want (false, _, nil)", ok, epoch, err)
	}
	if !leader1CtxCancelled.Load() {
		t.Fatal("e1 leadership context was not cancelled on step-down")
	}
	if leader1LostEpoch.Load() != 1 {
		t.Fatalf("e1 OnLose epoch = %d, want 1", leader1LostEpoch.Load())
	}
	if curEpoch, curOK := e2.Lease(); !curOK || curEpoch != 2 {
		t.Fatalf("e2.Lease() after e1 wakeup = (%d, %v), want (2, true)", curEpoch, curOK)
	}
}

func TestElectorGracefulReleaseImmediateHandoff(t *testing.T) {
	store := NewMemoryStore()
	clock := newFakeClock(time.Date(2026, 11, 27, 18, 0, 0, 0, time.UTC))

	e1, err := NewElector(store, Config{
		Key:      "vibedb/controller/replica_move",
		Holder:   "frontend-a",
		LeaseTTL: 30 * time.Second,
		Clock:    clock.Now,
	})
	if err != nil {
		t.Fatal(err)
	}
	e2, err := NewElector(store, Config{
		Key:      "vibedb/controller/replica_move",
		Holder:   "frontend-b",
		LeaseTTL: 30 * time.Second,
		Clock:    clock.Now,
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx := t.Context()
	if ok, epoch, err := e1.Step(ctx); err != nil || !ok || epoch != 1 {
		t.Fatalf("e1 acquire = (%v, %d, %v)", ok, epoch, err)
	}

	// Release without advancing clock (30s TTL still remaining).
	if err := e1.Release(ctx); err != nil {
		t.Fatalf("e1.Release: %v", err)
	}
	if _, ok := e1.Lease(); ok {
		t.Fatal("e1 still reports leader after Release")
	}

	// e2 acquires epoch 2 immediately at the exact same timestamp.
	if ok, epoch, err := e2.Step(ctx); err != nil || !ok || epoch != 2 {
		t.Fatalf("e2 immediate handoff = (%v, %d, %v), want (true, 2, nil)", ok, epoch, err)
	}
}

// slowCASStore advances a fake clock while a CompareAndSwap is in flight,
// modelling a store write (fsync, consensus round) slower than the lease TTL.
type slowCASStore struct {
	Store
	clock   *fakeClock
	latency atomic.Int64
}

func (s *slowCASStore) CompareAndSwap(ctx context.Context, key string, expected *LeaseRecord, next LeaseRecord) (bool, LeaseRecord, error) {
	swapped, observed, err := s.Store.CompareAndSwap(ctx, key, expected, next)
	s.clock.Advance(time.Duration(s.latency.Load()))
	return swapped, observed, err
}

func TestElectorAcquireConfirmedAfterTTLIsNotLeadership(t *testing.T) {
	const key = "vibedb/controller/split"
	const ttl = 10 * time.Second
	clock := newFakeClock(time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC))
	store := &slowCASStore{Store: NewMemoryStore(), clock: clock}
	store.latency.Store(int64(ttl))

	acquired := make(chan uint64, 2)
	e1, err := NewElector(store, Config{
		Key: key, Holder: "frontend-1", LeaseTTL: ttl, Clock: clock.Now,
		OnAcquire: func(_ context.Context, epoch uint64) { acquired <- epoch },
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()

	// The acquire write lands, but its deadline has passed by the time the
	// store acknowledges it: the Elector must not report leadership.
	if ok, epoch, err := e1.Step(ctx); err != nil || ok || epoch != 0 {
		t.Fatalf("lapsed acquire Step = (%v, %d, %v), want (false, 0, nil)", ok, epoch, err)
	}
	if epoch, ok := e1.Lease(); ok {
		t.Fatalf("Lease() after lapsed acquire = (%d, true), want not held", epoch)
	}
	if st := e1.Status(); st.Leader {
		t.Fatalf("Status() after lapsed acquire = %+v, want not leader", st)
	}
	select {
	case epoch := <-acquired:
		t.Fatalf("OnAcquire(%d) fired for a lapsed acquire", epoch)
	default:
	}
	rec, exists, err := store.Read(ctx, key)
	if err != nil || !exists || rec.Holder != "frontend-1" || rec.Epoch != 1 || !rec.IsExpired(clock.Now()) {
		t.Fatalf("store after lapsed acquire = (%+v, %v, %v), want expired frontend-1 record at epoch 1", rec, exists, err)
	}

	// The expired record is an ordinary lapsed lease: the next acquisition,
	// by anyone, advances past it.
	store.latency.Store(0)
	if ok, epoch, err := e1.Step(ctx); err != nil || !ok || epoch != 2 {
		t.Fatalf("Step after lapsed acquire = (%v, %d, %v), want (true, 2, nil)", ok, epoch, err)
	}
	if epoch := <-acquired; epoch != 2 {
		t.Fatalf("OnAcquire epoch = %d, want 2", epoch)
	}
}

func TestElectorRenewalConfirmedAfterTTLStepsDown(t *testing.T) {
	const key = "vibedb/controller/split"
	const ttl = 10 * time.Second
	clock := newFakeClock(time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC))
	store := &slowCASStore{Store: NewMemoryStore(), clock: clock}

	var lost []uint64
	e1, err := NewElector(store, Config{
		Key: key, Holder: "frontend-1", LeaseTTL: ttl, Clock: clock.Now,
		OnLose: func(epoch uint64) { lost = append(lost, epoch) },
	})
	if err != nil {
		t.Fatal(err)
	}
	e2, err := NewElector(store, Config{Key: key, Holder: "frontend-2", LeaseTTL: ttl, Clock: clock.Now})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	if ok, epoch, err := e1.Step(ctx); err != nil || !ok || epoch != 1 {
		t.Fatalf("e1 acquire = (%v, %d, %v), want (true, 1, nil)", ok, epoch, err)
	}

	clock.Advance(time.Second)
	store.latency.Store(int64(ttl))
	if ok, epoch, err := e1.Step(ctx); err != nil || ok || epoch != 0 {
		t.Fatalf("lapsed renewal Step = (%v, %d, %v), want (false, 0, nil)", ok, epoch, err)
	}
	if epoch, ok := e1.Lease(); ok {
		t.Fatalf("Lease() after lapsed renewal = (%d, true), want not held", epoch)
	}
	if len(lost) != 1 || lost[0] != 1 {
		t.Fatalf("OnLose calls = %v, want [1]", lost)
	}

	store.latency.Store(0)
	if ok, epoch, err := e2.Step(ctx); err != nil || !ok || epoch != 2 {
		t.Fatalf("e2 after e1 lapsed renewal = (%v, %d, %v), want (true, 2, nil)", ok, epoch, err)
	}
}

// Run steps down through Step when its context is cancelled mid-loop, before
// its deferred Release runs. Release must still clear the committed record so
// a standby takes over without waiting out the TTL.
func TestElectorReleaseAfterCancelledStepHandsOffImmediately(t *testing.T) {
	const key = "vibedb/controller/split"
	store := NewMemoryStore()
	clock := newFakeClock(time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC))
	e1, err := NewElector(store, Config{Key: key, Holder: "frontend-1", LeaseTTL: 10 * time.Second, Clock: clock.Now})
	if err != nil {
		t.Fatal(err)
	}
	e2, err := NewElector(store, Config{Key: key, Holder: "frontend-2", LeaseTTL: 10 * time.Second, Clock: clock.Now})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	if ok, epoch, err := e1.Step(ctx); err != nil || !ok || epoch != 1 {
		t.Fatalf("e1 acquire = (%v, %d, %v), want (true, 1, nil)", ok, epoch, err)
	}

	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if ok, _, err := e1.Step(cancelled); ok || !errors.Is(err, context.Canceled) {
		t.Fatalf("e1 Step on cancelled context = (%v, %v), want (false, context.Canceled)", ok, err)
	}
	if epoch, ok := e1.Lease(); ok {
		t.Fatalf("e1.Lease() after cancelled Step = (%d, true), want not held", epoch)
	}
	if err := e1.Release(ctx); err != nil {
		t.Fatalf("e1.Release: %v", err)
	}
	rec, exists, err := store.Read(ctx, key)
	if err != nil || !exists || rec != (LeaseRecord{Epoch: 1}) {
		t.Fatalf("store after Release = (%+v, %v, %v), want released record at epoch 1", rec, exists, err)
	}
	if ok, epoch, err := e2.Step(ctx); err != nil || !ok || epoch != 2 {
		t.Fatalf("e2 handoff at the same instant = (%v, %d, %v), want (true, 2, nil)", ok, epoch, err)
	}
	// A repeated Release must not disturb the new holder.
	if err := e1.Release(ctx); err != nil {
		t.Fatalf("second e1.Release: %v", err)
	}
	if epoch, ok := e2.Lease(); !ok || epoch != 2 {
		t.Fatalf("e2.Lease() after repeated e1.Release = (%d, %v), want (2, true)", epoch, ok)
	}
	rec, _, _ = store.Read(ctx, key)
	if rec.Holder != "frontend-2" || rec.Epoch != 2 {
		t.Fatalf("store after repeated e1.Release = %+v, want frontend-2 at epoch 2", rec)
	}
}

// A Release of a record this Elector no longer holds in the store (another
// frontend took over after it lapsed) must not touch the store.
func TestElectorReleaseAfterTakeoverLeavesNewHolder(t *testing.T) {
	const key = "vibedb/controller/split"
	store := NewMemoryStore()
	clock := newFakeClock(time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC))
	e1, err := NewElector(store, Config{Key: key, Holder: "frontend-1", LeaseTTL: 10 * time.Second, Clock: clock.Now})
	if err != nil {
		t.Fatal(err)
	}
	e2, err := NewElector(store, Config{Key: key, Holder: "frontend-2", LeaseTTL: 10 * time.Second, Clock: clock.Now})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	if ok, _, err := e1.Step(ctx); err != nil || !ok {
		t.Fatalf("e1 acquire = (%v, %v)", ok, err)
	}
	clock.Advance(11 * time.Second)
	if ok, epoch, err := e2.Step(ctx); err != nil || !ok || epoch != 2 {
		t.Fatalf("e2 takeover = (%v, %d, %v), want (true, 2, nil)", ok, epoch, err)
	}
	if err := e1.Release(ctx); err != nil {
		t.Fatalf("e1.Release: %v", err)
	}
	if epoch, ok := e2.Lease(); !ok || epoch != 2 {
		t.Fatalf("e2.Lease() after stale e1.Release = (%d, %v), want (2, true)", epoch, ok)
	}
}

func TestElectorConcurrentContentionSingleLeader(t *testing.T) {
	store := NewMemoryStore()
	// A frozen clock keeps every lease valid until its holder releases it, so
	// leadership moves only through Release and the test does not depend on
	// how quickly a loaded runner schedules renewals.
	clock := newFakeClock(time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC))
	const workers = 5

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	type term struct {
		worker int
		epoch  uint64
	}
	var activeLeaders atomic.Int32
	var maxConcurrent atomic.Int32
	terms := make(chan term, 64)

	electors := make([]*Elector, workers)
	var wg sync.WaitGroup
	for i := range workers {
		e, err := NewElector(store, Config{
			Key:           "vibedb/controller/split",
			Holder:        fmt.Sprintf("frontend-%d", i),
			LeaseTTL:      10 * time.Second,
			RenewInterval: 5 * time.Millisecond,
			RetryInterval: 5 * time.Millisecond,
			Clock:         clock.Now,
			OnAcquire: func(lctx context.Context, epoch uint64) {
				cur := activeLeaders.Add(1)
				for {
					prev := maxConcurrent.Load()
					if cur <= prev || maxConcurrent.CompareAndSwap(prev, cur) {
						break
					}
				}
				terms <- term{worker: i, epoch: epoch}
				<-lctx.Done()
				activeLeaders.Add(-1)
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		electors[i] = e
		wg.Go(func() { _ = e.Run(ctx) })
	}

	nextTerm := func(what string) term {
		t.Helper()
		select {
		case got := <-terms:
			return got
		case <-time.After(30 * time.Second):
			t.Fatalf("timed out waiting for %s", what)
			return term{}
		}
	}

	// The initial election, then two graceful releases under live contention:
	// each release hands the lease to exactly one next term at the next epoch.
	current := nextTerm("the initial election")
	if current.epoch != 1 {
		t.Fatalf("initial term epoch = %d, want 1", current.epoch)
	}
	for round := range 2 {
		if epoch, ok := electors[current.worker].Lease(); !ok || epoch != current.epoch {
			t.Fatalf("round %d: holder frontend-%d Lease() = (%d, %v), want (%d, true)",
				round, current.worker, epoch, ok, current.epoch)
		}
		if err := electors[current.worker].Release(ctx); err != nil {
			t.Fatalf("round %d: Release: %v", round, err)
		}
		next := nextTerm("failover after a graceful release")
		if next.epoch != current.epoch+1 {
			t.Fatalf("round %d: failover epoch = %d after %d, want %d", round, next.epoch, current.epoch, current.epoch+1)
		}
		current = next
	}

	cancel()
	wg.Wait()

	if mc := maxConcurrent.Load(); mc != 1 {
		t.Fatalf("max concurrent leaders = %d, want 1", mc)
	}
	select {
	case extra := <-terms:
		t.Fatalf("unexpected leadership term %+v without a release", extra)
	default:
	}
}

func TestElectorVerifyEpochAndContextPropagation(t *testing.T) {
	store := NewMemoryStore()
	clock := newFakeClock(time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC))
	elector, err := NewElector(store, Config{
		Key:           "vibedb/controller/split",
		Holder:        "frontend-1",
		LeaseTTL:      10 * time.Second,
		RenewInterval: 3 * time.Second,
		RetryInterval: 2 * time.Second,
		Clock:         clock.Now,
	})
	if err != nil {
		t.Fatalf("NewElector: %v", err)
	}
	if err := elector.VerifyEpoch(1); !errors.Is(err, ErrStaleEpoch) {
		t.Fatalf("VerifyEpoch before acquisition = %v, want ErrStaleEpoch", err)
	}
	ok, epoch, err := elector.Step(t.Context())
	if err != nil || !ok || epoch != 1 {
		t.Fatalf("Step = (%v, %d, %v), want (true, 1, nil)", ok, epoch, err)
	}
	if err := elector.VerifyEpoch(1); err != nil {
		t.Fatalf("VerifyEpoch(1) = %v, want nil", err)
	}
	if err := elector.VerifyEpoch(2); !errors.Is(err, ErrStaleEpoch) {
		t.Fatalf("VerifyEpoch(2) = %v, want ErrStaleEpoch", err)
	}
	ctx := WithEpoch(t.Context(), epoch)
	if got, found := EpochFromContext(ctx); !found || got != epoch {
		t.Fatalf("EpochFromContext = (%d, %v), want (%d, true)", got, found, epoch)
	}
	if got, found := EpochFromContext(t.Context()); found || got != 0 {
		t.Fatalf("EpochFromContext(plain) = (%d, %v), want (0, false)", got, found)
	}
	// Advancing clock to TTL must cause VerifyEpoch to fail closed immediately.
	clock.Advance(10 * time.Second)
	if err := elector.VerifyEpoch(1); !errors.Is(err, ErrStaleEpoch) {
		t.Fatalf("VerifyEpoch after TTL = %v, want ErrStaleEpoch", err)
	}
}
