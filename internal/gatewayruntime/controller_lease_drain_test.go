package gatewayruntime

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/controllerlease"
	"github.com/thesyncim/vibedb/internal/splitcontroller"
)

// A frontend drain retires the controller lease for good: the draining
// frontend's elector stops, its lease-gated split controller runs no further
// pass, it is reported as no longer a candidate, and a standby that joins
// afterwards takes over at the next epoch. The draining frontend runs alone
// until the standby joins, so on a frozen clock any re-acquisition after the
// release would be its own.
func TestFrontendDrainRetiresControllerLease(t *testing.T) {
	const key = "vibedb/controller/split"
	store, err := controllerlease.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewFileStore: %v", err)
	}
	clock := frozenLeaseClock()
	newElector := func(holder string, onAcquire func(context.Context, uint64)) *controllerlease.Elector {
		el, err := controllerlease.NewElector(store, controllerlease.Config{
			Key: key, Holder: holder, LeaseTTL: 10 * time.Second,
			RenewInterval: 5 * time.Millisecond, RetryInterval: 5 * time.Millisecond,
			Clock: clock, OnAcquire: onAcquire,
		})
		if err != nil {
			t.Fatal(err)
		}
		return el
	}
	e1Acquired := make(chan uint64, 8)
	e1 := newElector("frontend-1", func(_ context.Context, epoch uint64) { e1Acquired <- epoch })
	e2Acquired := make(chan uint64, 8)
	e2 := newElector("frontend-2", func(_ context.Context, epoch uint64) { e2Acquired <- epoch })

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var wg sync.WaitGroup
	e1RunDone := make(chan error, 1)
	wg.Go(func() { e1RunDone <- e1.Run(ctx) })
	dir1 := newLeaseGatedSplitDirectory(3)
	logf := func(string, ...any) {}
	wg.Go(func() {
		runServingSplitControllerWithLease(ctx, dir1, &splitcontroller.ControllerService{}, 5*time.Millisecond, e1, logf)
	})
	select {
	case epoch := <-e1Acquired:
		if epoch != 1 {
			t.Fatalf("e1 acquired epoch %d, want 1", epoch)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("timed out waiting for e1 to acquire the lease")
	}
	awaitLeaseTestSignal(t, dir1.reached, "e1 to run 3 split controller passes")

	runtime := &Runtime{config: Config{ControllerLease: e1}}
	runtime.BeginFrontendDrain()
	passesAtDrain := dir1.calls.Load()

	select {
	case err := <-e1RunDone:
		if !errors.Is(err, controllerlease.ErrRetired) {
			t.Fatalf("e1.Run after drain = %v, want ErrRetired", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("timed out waiting for the draining frontend's elector to stop")
	}
	if epoch, ok := e1.Lease(); ok {
		t.Fatalf("e1.Lease() after drain = (%d, true), want not held", epoch)
	}
	st := e1.Status()
	if st.Leader || !st.Retired {
		t.Fatalf("e1.Status() after drain = %+v, want retired and not leader", st)
	}
	var metrics bytes.Buffer
	writePrometheusControllerLeaseMetrics(&metrics, st)
	for _, want := range []string{
		`vibedb_controller_lease_leader{holder="frontend-1"} 0`,
		`vibedb_controller_lease_candidate{holder="frontend-1"} 0`,
	} {
		if !strings.Contains(metrics.String(), want) {
			t.Fatalf("drained frontend metrics missing %q:\n%s", want, metrics.String())
		}
	}

	// A standby that joins after the drain takes over at the next epoch.
	wg.Go(func() { _ = e2.Run(ctx) })
	dir2 := newLeaseGatedSplitDirectory(3)
	wg.Go(func() {
		runServingSplitControllerWithLease(ctx, dir2, &splitcontroller.ControllerService{}, 5*time.Millisecond, e2, logf)
	})
	select {
	case epoch := <-e2Acquired:
		if epoch != 2 {
			t.Fatalf("standby acquired epoch %d, want 2", epoch)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("timed out waiting for the standby to acquire the lease released by drain")
	}
	awaitLeaseTestSignal(t, dir2.reached, "the standby to run 3 split controller passes")
	if got := dir2.observedEpoch.Load(); got != 2 {
		t.Fatalf("standby split controller pass epoch = %d, want 2", got)
	}

	// Drain is one-way: repeated drains and many further steps never make the
	// draining frontend a leader again.
	runtime.BeginFrontendDrain()
	for range 50 {
		if ok, _, err := e1.Step(ctx); ok || !errors.Is(err, controllerlease.ErrRetired) {
			t.Fatalf("drained e1.Step = (%v, %v), want (false, ErrRetired)", ok, err)
		}
	}
	select {
	case epoch := <-e1Acquired:
		t.Fatalf("draining frontend re-acquired the lease at epoch %d", epoch)
	default:
	}
	if epoch, ok := e2.Lease(); !ok || epoch != 2 {
		t.Fatalf("standby Lease() = (%d, %v), want (2, true)", epoch, ok)
	}

	cancel()
	wg.Wait()
	// The split controller ran no pass after the drain except, at most, one
	// that had already passed its lease check when the drain began.
	if got := dir1.calls.Load(); got > passesAtDrain+1 {
		t.Fatalf("draining frontend ran %d split controller passes after drain, want at most 1 in flight", got-passesAtDrain)
	}
	if got := dir1.observedEpoch.Load(); got != 1 {
		t.Fatalf("draining frontend's last pass epoch = %d, want 1", got)
	}
}
