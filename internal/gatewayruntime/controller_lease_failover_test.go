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

func TestServingSplitControllerGatedByControllerLeaseFailover(t *testing.T) {
	store, err := controllerlease.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewFileStore: %v", err)
	}
	e1, err := controllerlease.NewElector(store, controllerlease.Config{
		Key:           "vibedb/controller/split",
		Holder:        "frontend-1",
		LeaseTTL:      120 * time.Millisecond,
		RenewInterval: 30 * time.Millisecond,
		RetryInterval: 15 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	e2, err := controllerlease.NewElector(store, controllerlease.Config{
		Key:           "vibedb/controller/split",
		Holder:        "frontend-2",
		LeaseTTL:      120 * time.Millisecond,
		RenewInterval: 30 * time.Millisecond,
		RetryInterval: 15 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	e1Ctx, cancelE1 := context.WithCancel(ctx)
	defer cancelE1()

	// Pre-elect e1 so e2 starts strictly as standby.
	if ok, epoch, err := e1.Step(ctx); err != nil || !ok || epoch != 1 {
		t.Fatalf("e1 initial Step = (%v, %d, %v)", ok, epoch, err)
	}

	var wg sync.WaitGroup
	e1Done := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(e1Done)
		_ = e1.Run(e1Ctx)
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = e2.Run(ctx)
	}()

	var e1Passes, e2Passes atomic.Int64
	runGated := func(el *controllerlease.Elector, counter *atomic.Int64) {
		defer wg.Done()
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		runServingSplitControllerLoop(ctx, func(context.Context) (splitcontroller.ControllerPass, error) {
			if _, ok := el.Lease(); !ok {
				return splitcontroller.ControllerPass{}, nil
			}
			counter.Add(1)
			return splitcontroller.ControllerPass{}, nil
		}, func(c context.Context) bool {
			select {
			case <-c.Done():
				return false
			case <-ticker.C:
				return true
			}
		}, func(string, ...any) {})
	}
	wg.Add(2)
	go runGated(e1, &e1Passes)
	go runGated(e2, &e2Passes)

	// Wait until e1 has executed at least 3 passes; e2 must still have 0.
	deadline := time.Now().Add(2 * time.Second)
	for e1Passes.Load() < 3 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if e1Passes.Load() < 3 {
		t.Fatalf("leader e1 passes = %d, want >= 3", e1Passes.Load())
	}
	if got := e2Passes.Load(); got != 0 {
		t.Fatalf("standby e2 executed %d passes while e1 held lease, want 0", got)
	}

	// Stop e1's elector loop and release gracefully (simulating frontend drain);
	// e2 must acquire epoch >= 2 and start executing passes promptly.
	cancelE1()
	<-e1Done
	if err := e1.Release(ctx); err != nil {
		t.Fatalf("e1.Release: %v", err)
	}
	deadline = time.Now().Add(2 * time.Second)
	for e2Passes.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if e2Passes.Load() < 2 {
		t.Fatalf("after failover, e2 passes = %d, want >= 2", e2Passes.Load())
	}
	cancel()
	wg.Wait()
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

func TestServingSplitControllerWithLeaseForwardsEpoch(t *testing.T) {
	store := controllerlease.NewMemoryStore()
	elector, err := controllerlease.NewElector(store, controllerlease.Config{
		Key:           "vibedb/controller/split",
		Holder:        "frontend-epoch-test",
		LeaseTTL:      5 * time.Second,
		RenewInterval: time.Second,
		RetryInterval: 200 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	ok, epoch, err := elector.Step(t.Context())
	if err != nil || !ok || epoch != 1 {
		t.Fatalf("elector.Step = (%v, %d, %v), want (true, 1, nil)", ok, epoch, err)
	}
	dir := &epochCapturingSplitDirectory{}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		runServingSplitControllerWithLease(ctx, dir, &splitcontroller.ControllerService{}, 10*time.Millisecond, elector, func(string, ...any) {})
	}()
	deadline := time.Now().Add(2 * time.Second)
	for dir.calls.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	<-done
	if dir.calls.Load() == 0 {
		t.Fatal("split controller never invoked directory while lease was held")
	}
	if got := dir.observedEpoch.Load(); got != epoch {
		t.Fatalf("directory observed lease epoch = %d, want %d", got, epoch)
	}
}
