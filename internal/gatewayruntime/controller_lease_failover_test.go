package gatewayruntime

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/controllerlease"
	"github.com/thesyncim/vibedb/internal/splitcontroller"
)

// frozenLeaseClock returns a Config.Clock that never advances. A lease taken
// under it never lapses on its own, so leadership moves only when the holder
// releases it, and store or scheduler latency on a slow runner cannot expire a
// lease between its write and its confirmation.
func frozenLeaseClock() func() time.Time {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	return func() time.Time { return now }
}

// awaitLeaseTestSignal bounds a wait for liveness only; every assertion is made
// on state observed after the signal.
func awaitLeaseTestSignal(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(30 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func TestServingSplitControllerGatedByControllerLeaseFailover(t *testing.T) {
	store, err := controllerlease.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewFileStore: %v", err)
	}
	clock := frozenLeaseClock()

	// Every leadership term runs an OnAcquire callback until its leader context
	// is cancelled; at most one term may be live at any moment.
	var active, maxActive atomic.Int32
	trackTerm := func(leaderCtx context.Context) {
		n := active.Add(1)
		for {
			prev := maxActive.Load()
			if n <= prev || maxActive.CompareAndSwap(prev, n) {
				break
			}
		}
		<-leaderCtx.Done()
		active.Add(-1)
	}
	e2Acquired := make(chan uint64, 1)
	newElector := func(holder string, onAcquire func(context.Context, uint64)) *controllerlease.Elector {
		el, err := controllerlease.NewElector(store, controllerlease.Config{
			Key:           "vibedb/controller/split",
			Holder:        holder,
			LeaseTTL:      10 * time.Second,
			RenewInterval: 10 * time.Millisecond,
			RetryInterval: 10 * time.Millisecond,
			Clock:         clock,
			OnAcquire:     onAcquire,
		})
		if err != nil {
			t.Fatal(err)
		}
		return el
	}
	e1 := newElector("frontend-1", func(ctx context.Context, _ uint64) { trackTerm(ctx) })
	e2 := newElector("frontend-2", func(ctx context.Context, epoch uint64) {
		select {
		case e2Acquired <- epoch:
		default:
		}
		trackTerm(ctx)
	})

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	e1Ctx, cancelE1 := context.WithCancel(ctx)
	defer cancelE1()

	// Pre-elect e1 so e2 starts strictly as standby.
	if ok, epoch, err := e1.Step(ctx); err != nil || !ok || epoch != 1 {
		t.Fatalf("e1 initial Step = (%v, %d, %v), want (true, 1, nil)", ok, epoch, err)
	}
	if ok, observed, err := e2.Step(ctx); err != nil || ok || observed != 1 {
		t.Fatalf("e2 Step while e1 holds = (%v, %d, %v), want (false, 1, nil)", ok, observed, err)
	}

	var wg sync.WaitGroup
	e1Done := make(chan struct{})
	wg.Go(func() {
		defer close(e1Done)
		_ = e1.Run(e1Ctx)
	})
	wg.Go(func() { _ = e2.Run(ctx) })

	dir1 := newLeaseGatedSplitDirectory(3)
	dir2 := newLeaseGatedSplitDirectory(2)
	logf := func(string, ...any) {}
	wg.Go(func() {
		runServingSplitControllerWithLease(ctx, dir1, &splitcontroller.ControllerService{}, 10*time.Millisecond, e1, logf)
	})
	wg.Go(func() {
		runServingSplitControllerWithLease(ctx, dir2, &splitcontroller.ControllerService{}, 10*time.Millisecond, e2, logf)
	})

	// The leader's controller runs passes under epoch 1; the standby's runs none.
	awaitLeaseTestSignal(t, dir1.reached, "leader e1 to run 3 split controller passes")
	if got := dir2.calls.Load(); got != 0 {
		t.Fatalf("standby e2 ran %d split controller passes while e1 held the lease, want 0", got)
	}
	if got := dir1.observedEpoch.Load(); got != 1 {
		t.Fatalf("e1 split controller pass epoch = %d, want 1", got)
	}

	// Stop e1's elector (simulating frontend drain): Run releases the lease on
	// exit, and the standby must take over under a strictly higher epoch.
	cancelE1()
	<-e1Done
	if epoch, ok := e1.Lease(); ok {
		t.Fatalf("e1.Lease() after its elector stopped = (%d, true), want not held", epoch)
	}
	if err := e1.Release(ctx); err != nil {
		t.Fatalf("e1.Release after Run exit: %v", err)
	}
	var acquired uint64
	select {
	case acquired = <-e2Acquired:
	case <-time.After(30 * time.Second):
		t.Fatal("timed out waiting for standby e2 to acquire the released lease")
	}
	if acquired != 2 {
		t.Fatalf("e2 acquired epoch %d, want 2", acquired)
	}
	awaitLeaseTestSignal(t, dir2.reached, "e2 to run 2 split controller passes after failover")
	if got := dir2.observedEpoch.Load(); got != 2 {
		t.Fatalf("e2 split controller pass epoch = %d, want 2", got)
	}
	if epoch, ok := e2.Lease(); !ok || epoch != 2 {
		t.Fatalf("e2.Lease() after failover = (%d, %v), want (2, true)", epoch, ok)
	}
	if epoch, ok := e1.Lease(); ok {
		t.Fatalf("e1.Lease() after failover = (%d, true), want not held", epoch)
	}
	rec, exists, err := store.Read(ctx, "vibedb/controller/split")
	if err != nil || !exists || rec.Holder != "frontend-2" || rec.Epoch != 2 {
		t.Fatalf("stored lease after failover = (%+v, %v, %v), want frontend-2 at epoch 2", rec, exists, err)
	}

	cancel()
	wg.Wait()
	if got := maxActive.Load(); got != 1 {
		t.Fatalf("max concurrently live leadership terms = %d, want 1", got)
	}
}

type epochCapturingSplitDirectory struct {
	observedEpoch atomic.Uint64
	calls         atomic.Int64
}

func (d *epochCapturingSplitDirectory) Read(context.Context) (*gateway.Snapshot, error) {
	return nil, nil
}

func (d *epochCapturingSplitDirectory) ReadOperationIDs(ctx context.Context) ([][32]byte, error) {
	if epoch, ok := controllerlease.EpochFromContext(ctx); ok {
		d.observedEpoch.Store(epoch)
	}
	d.calls.Add(1)
	return nil, nil
}

func (*epochCapturingSplitDirectory) ReadOperation(context.Context, [32]byte) (gateway.ReplicatedOperationRecord, error) {
	return gateway.ReplicatedOperationRecord{}, gateway.ErrReplicatedOperationMissing
}

// leaseGatedSplitDirectory records the lease epoch of each split controller
// pass and closes reached once target passes have run.
type leaseGatedSplitDirectory struct {
	epochCapturingSplitDirectory
	target  int64
	reached chan struct{}
}

func newLeaseGatedSplitDirectory(target int64) *leaseGatedSplitDirectory {
	return &leaseGatedSplitDirectory{target: target, reached: make(chan struct{})}
}

func (d *leaseGatedSplitDirectory) ReadOperationIDs(ctx context.Context) ([][32]byte, error) {
	ids, err := d.epochCapturingSplitDirectory.ReadOperationIDs(ctx)
	if d.calls.Load() == d.target {
		close(d.reached)
	}
	return ids, err
}

func TestServingSplitControllerWithLeaseForwardsEpoch(t *testing.T) {
	store := controllerlease.NewMemoryStore()
	elector, err := controllerlease.NewElector(store, controllerlease.Config{
		Key:           "vibedb/controller/split",
		Holder:        "frontend-epoch-test",
		LeaseTTL:      5 * time.Second,
		RenewInterval: time.Second,
		RetryInterval: 200 * time.Millisecond,
		Clock:         frozenLeaseClock(),
	})
	if err != nil {
		t.Fatal(err)
	}
	ok, epoch, err := elector.Step(t.Context())
	if err != nil || !ok || epoch != 1 {
		t.Fatalf("elector.Step = (%v, %d, %v), want (true, 1, nil)", ok, epoch, err)
	}
	dir := newLeaseGatedSplitDirectory(1)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		runServingSplitControllerWithLease(ctx, dir, &splitcontroller.ControllerService{}, 10*time.Millisecond, elector, func(string, ...any) {})
	}()
	awaitLeaseTestSignal(t, dir.reached, "the split controller to run a pass while the lease is held")
	cancel()
	<-done
	if got := dir.observedEpoch.Load(); got != epoch {
		t.Fatalf("directory observed lease epoch = %d, want %d", got, epoch)
	}
}
