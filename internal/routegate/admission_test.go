package routegate

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestAdmissionGateZeroAllocSteadyState(t *testing.T) {
	gate := NewAdmissionGate()
	if allocs := testing.AllocsPerRun(1000, func() {
		tok, err := gate.TryAcquireHold()
		if err != nil {
			panic(err)
		}
		if !tok.Release() {
			panic("release failed")
		}
		// Idempotent double release must also allocate nothing and be a no-op.
		if tok.Release() {
			panic("double release succeeded")
		}
		_ = gate.Metrics()
	}); allocs != 0 {
		t.Fatalf("AdmissionGate steady-state allocs = %v, want 0", allocs)
	}

	// Empty drain BeginDrain + WaitDrain + EndDrain also allocates nothing.
	if allocs := testing.AllocsPerRun(500, func() {
		if err := gate.BeginDrain(); err != nil {
			panic(err)
		}
		if err := gate.WaitDrain(context.Background(), time.Second); err != nil {
			panic(err)
		}
		gate.EndDrain()
	}); allocs != 0 {
		t.Fatalf("AdmissionGate zero-hold drain allocs = %v, want 0", allocs)
	}
}

func TestAdmissionGatePanicCancelAndStalledDrainDefense(t *testing.T) {
	gate := NewAdmissionGate()

	// Panic inside WithHold must release the hold before propagating panic.
	panicked := false
	func() {
		defer func() {
			if recover() != nil {
				panicked = true
			}
		}()
		_ = gate.WithHold(context.Background(), func(context.Context) error {
			panic("query exploded")
		})
	}()
	if !panicked {
		t.Fatal("expected panic to propagate")
	}
	if m := gate.Metrics(); m.ActiveHolds != 0 || m.PanicCleanups != 1 {
		t.Fatalf("after panic metrics = %+v", m)
	}

	// Canceled context before acquire does not take a hold.
	cctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := gate.WithHold(cctx, func(context.Context) error {
		t.Fatal("fn ran on canceled ctx")
		return nil
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled ctx err = %v", err)
	}

	// Stalled drain: a wedged hold past maxWait returns DrainStalledError,
	// and EndDrain restores admission cleanly.
	wedged, err := gate.TryAcquireHold()
	if err != nil {
		t.Fatal(err)
	}
	if err := gate.BeginDrain(); err != nil {
		t.Fatal(err)
	}
	if err := gate.BeginDrain(); !errors.Is(err, ErrDrainAlreadyActive) {
		t.Fatalf("second BeginDrain = %v, want ErrDrainAlreadyActive", err)
	}
	if _, err := gate.TryAcquireHold(); !errors.Is(err, ErrDrainActive) {
		t.Fatalf("hold during drain = %v, want ErrDrainActive", err)
	}

	drainErr := gate.WaitDrain(context.Background(), 15*time.Millisecond)
	var stalledErr *DrainStalledError
	if !errors.Is(drainErr, ErrDrainStalled) || !errors.Is(drainErr, context.DeadlineExceeded) || !errors.As(drainErr, &stalledErr) || stalledErr.ActiveHolds != 1 {
		t.Fatalf("stalled drain err = %#v, want DrainStalledError with ActiveHolds=1", drainErr)
	}

	// Context cancellation during WaitDrain records DrainsCanceled.
	wctx, wcancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer wcancel()
	if err := gate.WaitDrain(wctx, time.Second); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("ctx-canceled WaitDrain = %v", err)
	}

	// Now release the wedged hold concurrently and confirm WaitDrain completes.
	go func() {
		time.Sleep(5 * time.Millisecond)
		wedged.Release()
	}()
	if err := gate.WaitDrain(context.Background(), time.Second); err != nil {
		t.Fatalf("WaitDrain after release = %v", err)
	}
	gate.EndDrain()
	if gate.Draining() {
		t.Fatal("gate stayed draining after EndDrain")
	}
	if tok, err := gate.TryAcquireHold(); err != nil {
		t.Fatalf("admission did not resume after EndDrain: %v", err)
	} else {
		tok.Release()
	}

	m := gate.Metrics()
	if m.ActiveHolds != 0 || m.DrainsStalled != 1 || m.DrainsCanceled != 1 || m.DrainsCompleted != 1 || m.RejectedDraining != 1 || m.CanceledBeforeAcquire != 1 {
		t.Fatalf("unexpected gate metrics = %+v", m)
	}
}

func TestAdmissionGateConcurrentDrainStress(t *testing.T) {
	gate := NewAdmissionGate()
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				if tok, err := gate.TryAcquireHold(); err == nil {
					tok.Release()
				}
			}
		}()
	}
	for range 20 {
		if err := gate.BeginDrain(); err != nil {
			t.Fatalf("BeginDrain: %v", err)
		}
		if err := gate.WaitDrain(context.Background(), 2*time.Second); err != nil {
			t.Fatalf("WaitDrain: %v", err)
		}
		if gate.ActiveHolds() != 0 {
			t.Fatalf("active holds after drain = %d", gate.ActiveHolds())
		}
		gate.EndDrain()
	}
	close(stop)
	wg.Wait()
	if gate.ActiveHolds() != 0 {
		t.Fatalf("leaked holds = %d", gate.ActiveHolds())
	}
}

func TestAdmissionGateEndDrainUnblocksWaitDrainWithoutDeadlock(t *testing.T) {
	gate := NewAdmissionGate()
	hold, err := gate.TryAcquireHold()
	if err != nil {
		t.Fatal(err)
	}
	if err := gate.BeginDrain(); err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() {
		// Unbounded wait: must still exit cleanly when EndDrain aborts the drain.
		done <- gate.WaitDrain(context.Background(), 0)
	}()

	time.Sleep(5 * time.Millisecond)
	gate.EndDrain()

	select {
	case err := <-done:
		var stalled *DrainStalledError
		if !errors.Is(err, ErrDrainStalled) || !errors.As(err, &stalled) || stalled.ActiveHolds != 1 {
			t.Fatalf("WaitDrain after concurrent EndDrain = %#v, want DrainStalledError(ActiveHolds=1)", err)
		}
	case <-time.After(time.Second):
		t.Fatal("WaitDrain deadlocked after concurrent EndDrain")
	}
	hold.Release()
	if gate.ActiveHolds() != 0 {
		t.Fatalf("leaked holds = %d", gate.ActiveHolds())
	}
}

func BenchmarkAdmissionGateHoldRelease(b *testing.B) {
	gate := NewAdmissionGate()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		tok, err := gate.TryAcquireHold()
		if err != nil {
			b.Fatal(err)
		}
		tok.Release()
	}
}

func BenchmarkAdmissionGateHoldReleaseParallel64(b *testing.B) {
	gate := NewAdmissionGate()
	b.ReportAllocs()
	b.SetParallelism(4)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			tok, err := gate.TryAcquireHold()
			if err != nil {
				b.Error(err)
				return
			}
			tok.Release()
		}
	})
}
