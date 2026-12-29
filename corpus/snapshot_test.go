package corpus

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibegraph/graph"
)

type orderCloser struct {
	name  string
	mu    *sync.Mutex
	order *[]string
	err   error
}

func (c *orderCloser) Close() error {
	c.mu.Lock()
	*c.order = append(*c.order, c.name)
	c.mu.Unlock()
	return c.err
}

func TestSnapshotStandaloneCASLifecycle(t *testing.T) {
	var cleanCount atomic.Int32
	snap := NewSnapshot(SnapshotOptions{
		Generation: 7,
		OnRelease: []func() error{
			func() error {
				cleanCount.Add(1)
				return nil
			},
		},
	})

	if snap.Generation() != 7 || snap.ActivePins() != 0 || snap.Closing() || snap.Released() {
		t.Fatalf("unexpected initial state: gen=%d pins=%d closing=%v released=%v",
			snap.Generation(), snap.ActivePins(), snap.Closing(), snap.Released())
	}
	if st := snap.Stats(); st.ActivePins != 0 || st.Generation != 7 || st.Closing || st.Released {
		t.Fatalf("initial Stats = %+v", st)
	}
	// Graph() must never return nil even when no graph was attached.
	if g := snap.Graph(); g == nil || g.Generation() != 7 || g.NodeCount() != 0 {
		t.Fatalf("default Graph() = %v (gen=%d)", g, g.Generation())
	}
	// The empty graph still answers algorithm calls with empty results.
	if p, _, ok := snap.Graph().ShortestPathInto(0, 0, graph.DirOut, graph.EdgeFilter{}, nil, nil, nil); ok || len(p) != 0 {
		t.Fatalf("empty Graph().ShortestPathInto = (%v, %v), want no path", p, ok)
	}
	if m, o := snap.Graph().StronglyConnectedComponentsInto(graph.EdgeFilter{}, nil, nil, nil); len(m) != 0 || len(o) != 1 || o[0] != 0 {
		t.Fatalf("empty Graph().StronglyConnectedComponentsInto = (%v, %v), want ([], [0])", m, o)
	}

	for i := range 2 {
		if !snap.Pin() {
			t.Fatalf("Pin call %d failed", i+1)
		}
	}
	if snap.ActivePins() != 2 || snap.Stats().ActivePins != 2 {
		t.Fatalf("ActivePins = %d, Stats.ActivePins = %d, want 2",
			snap.ActivePins(), snap.Stats().ActivePins)
	}

	// Close while pinned must defer cleanup and reject future Pin calls.
	if err := snap.Close(); err != nil {
		t.Fatalf("Close while pinned: %v", err)
	}
	if !snap.Closing() || snap.Released() || cleanCount.Load() != 0 {
		t.Fatalf("expected deferred close: closing=%v released=%v clean=%d",
			snap.Closing(), snap.Released(), cleanCount.Load())
	}
	if snap.Pin() {
		t.Fatal("Pin must fail once snapshot is closing")
	}
	// Self-pinning enter() must still succeed while external pins remain held.
	if !snap.enter() {
		t.Fatal("enter() must succeed while active pins > 0")
	}
	snap.Release()

	// Second Close is idempotent.
	if err := snap.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}

	// First Release leaves 1 pin active; cleanup must still not have run.
	snap.Release()
	if snap.ActivePins() != 1 || snap.Released() || cleanCount.Load() != 0 {
		t.Fatalf("after first Release: pins=%d released=%v clean=%d",
			snap.ActivePins(), snap.Released(), cleanCount.Load())
	}

	// Final Release runs cleanup exactly once and closes Done().
	snap.Release()
	select {
	case <-snap.Done():
	case <-time.After(time.Second):
		t.Fatal("Done() did not close after final Release")
	}
	if snap.ActivePins() != 0 || !snap.Released() || cleanCount.Load() != 1 {
		t.Fatalf("after final Release: pins=%d released=%v clean=%d",
			snap.ActivePins(), snap.Released(), cleanCount.Load())
	}
	if snap.enter() {
		t.Fatal("enter() must fail once snapshot is released")
	}
	if st := snap.Stats(); !st.Closing || !st.Released {
		t.Fatalf("released Stats = %+v", st)
	}

	// Subsequent Close remains a safe no-op.
	if err := snap.Close(); err != nil {
		t.Fatalf("post-release Close: %v", err)
	}
	if cleanCount.Load() != 1 {
		t.Fatalf("cleanup ran %d times, want 1", cleanCount.Load())
	}
}

func TestRunCleanupClosesSidecarClosersLast(t *testing.T) {
	var mu sync.Mutex
	var order []string

	gb := graph.NewMemoryBuilder(1)
	if err := gb.SetOnClose(func() error {
		mu.Lock()
		order = append(order, "graph")
		mu.Unlock()
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	gr, err := gb.Build()
	if err != nil {
		t.Fatal(err)
	}

	snap := newSnapshot(
		1,
		// empty hybrid engine
		Snapshot{}.engine,
		nil,
		gr,
		[]io.Closer{&orderCloser{name: "closer", mu: &mu, order: &order}},
		[]func() error{func() error {
			mu.Lock()
			order = append(order, "hook")
			mu.Unlock()
			return nil
		}},
		[]io.Closer{&orderCloser{name: "sidecar", mu: &mu, order: &order}},
	)
	if err := snap.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	want := []string{"closer", "graph", "hook", "sidecar"}
	if len(order) != len(want) {
		t.Fatalf("teardown order = %v, want %v", order, want)
	}
	for i := range want {
		if order[i] != want[i] {
			t.Fatalf("teardown order = %v, want %v", order, want)
		}
	}
}

func TestSnapshotCloseImmediateAndDeferredError(t *testing.T) {
	wantErr := errors.New("teardown boom")

	// Case 1: Immediate close when ActivePins == 0 returns cleanup error directly.
	imm := NewSnapshot(SnapshotOptions{
		Generation: 1,
		OnRelease:  []func() error{func() error { return wantErr }},
	})
	if err := imm.Close(); !errors.Is(err, wantErr) {
		t.Fatalf("immediate Close err = %v, want %v", err, wantErr)
	}
	if !errors.Is(imm.CleanupErr(), wantErr) {
		t.Fatalf("immediate CleanupErr = %v, want %v", imm.CleanupErr(), wantErr)
	}
	if err := imm.Close(); err != nil {
		t.Fatalf("second Close err = %v, want nil", err)
	}

	// Case 2: Deferred close stores cleanup error visible via CleanupErr after Done().
	def := NewSnapshot(SnapshotOptions{
		Generation: 2,
		OnRelease:  []func() error{func() error { return wantErr }},
	})
	if !def.Pin() {
		t.Fatal("Pin failed")
	}
	if err := def.Close(); err != nil {
		t.Fatalf("deferred Close err = %v, want nil", err)
	}
	if def.CleanupErr() != nil {
		t.Fatalf("CleanupErr before Release = %v, want nil", def.CleanupErr())
	}
	def.Release()
	<-def.Done()
	if !errors.Is(def.CleanupErr(), wantErr) {
		t.Fatalf("deferred CleanupErr = %v, want %v", def.CleanupErr(), wantErr)
	}
}

func TestSnapshotDoubleReleasePanics(t *testing.T) {
	t.Run("OpenZeroPins", func(t *testing.T) {
		snap := NewSnapshot(SnapshotOptions{Generation: 1})
		defer func() {
			if r := recover(); r == nil {
				t.Fatal("expected panic on Release with 0 pins")
			}
		}()
		snap.Release()
	})

	t.Run("AfterFinalRelease", func(t *testing.T) {
		snap := NewSnapshot(SnapshotOptions{Generation: 1})
		if !snap.Pin() {
			t.Fatal("Pin failed")
		}
		if err := snap.Close(); err != nil {
			t.Fatal(err)
		}
		snap.Release()
		defer func() {
			if r := recover(); r == nil {
				t.Fatal("expected panic on extra Release after final Release")
			}
		}()
		snap.Release()
	})
}

func TestSnapshotEnterRacesStandaloneClose(t *testing.T) {
	// Verify unpinned read methods (self-pinning via enter/Release) never race
	// standalone Close under -race and never observe post-cleanup state.
	for iter := 0; iter < 200; iter++ {
		var tornDown atomic.Bool
		snap := NewSnapshot(SnapshotOptions{
			Generation: uint64(iter + 1),
			OnRelease: []func() error{
				func() error {
					tornDown.Store(true)
					return nil
				},
			},
		})
		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			if snap.enter() {
				if tornDown.Load() {
					t.Errorf("iter %d: observed tornDown while entered", iter)
				}
				snap.Release()
			}
		}()
		go func() {
			defer wg.Done()
			<-start
			_ = snap.Close()
		}()
		close(start)
		wg.Wait()
		<-snap.Done()
	}
}

func TestEngineConfigAndPinSaturation(t *testing.T) {
	if _, err := NewEngine(nil, EngineOptions{EnableGenerationLeases: true, MaxGenerationLeases: 1}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("MaxGenerationLeases=1 err = %v, want ErrInvalidConfig", err)
	}
	if _, err := NewEngine(nil, EngineOptions{EnableGenerationLeases: true, MaxGenerationLeases: -5}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("MaxGenerationLeases=-5 err = %v, want ErrInvalidConfig", err)
	}

	// Simulate pin saturation and confirm Acquire returns ErrPinLimitExceeded
	// rather than spinning forever.
	s := NewSnapshot(SnapshotOptions{Generation: 1})
	eng, err := NewEngine(s, EngineOptions{})
	if err != nil {
		t.Fatal(err)
	}
	s.state.Store(maxActivePins)
	if _, err := eng.Acquire(); !errors.Is(err, ErrPinLimitExceeded) {
		t.Fatalf("saturated Acquire err = %v, want ErrPinLimitExceeded", err)
	}
	s.state.Store(0)
	if err := eng.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestEngineOwnershipGenerationsAndLeaseCapacity(t *testing.T) {
	eng, err := NewEngine(nil, EngineOptions{
		EnableGenerationLeases: true,
		MaxGenerationLeases:    2,
	})
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}

	if _, err := eng.Acquire(); !errors.Is(err, ErrNoSnapshot) {
		t.Fatalf("empty Acquire err = %v, want ErrNoSnapshot", err)
	}
	if err := eng.Publish(nil); !errors.Is(err, ErrInvalidSnapshot) {
		t.Fatalf("Publish(nil) err = %v, want ErrInvalidSnapshot", err)
	}

	// Mismatched graph generation is rejected cleanly without taking ownership.
	badGraph, err := graph.NewMemoryBuilder(99).Build()
	if err != nil {
		t.Fatal(err)
	}
	badSnap := NewSnapshot(SnapshotOptions{Generation: 1, Graph: badGraph})
	if err := eng.Publish(badSnap); !errors.Is(err, ErrInvalidSnapshot) {
		t.Fatalf("Publish mismatched graph err = %v, want ErrInvalidSnapshot", err)
	}
	if err := badSnap.Close(); err != nil {
		t.Fatalf("rejected badSnap should still be standalone-closable: %v", err)
	}

	var g1Closed atomic.Int32
	g1Builder := graph.NewMemoryBuilder(1)
	if err := g1Builder.SetOnClose(func() error {
		g1Closed.Add(1)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	g1Reader, err := g1Builder.Build()
	if err != nil {
		t.Fatal(err)
	}

	s1 := NewSnapshot(SnapshotOptions{Generation: 1, Graph: g1Reader})
	if err := eng.Publish(s1); err != nil {
		t.Fatalf("Publish(s1): %v", err)
	}
	if err := s1.Close(); !errors.Is(err, ErrManagedSnapshot) {
		t.Fatalf("direct Close on managed snapshot err = %v, want ErrManagedSnapshot", err)
	}
	if err := eng.Publish(s1); !errors.Is(err, ErrSnapshotAlreadyOwned) {
		t.Fatalf("duplicate Publish(s1) err = %v, want ErrSnapshotAlreadyOwned", err)
	}

	// Stale/duplicate generation number must fail with ErrStaleGeneration.
	stale := NewSnapshot(SnapshotOptions{Generation: 1})
	if err := eng.Publish(stale); !errors.Is(err, ErrStaleGeneration) {
		t.Fatalf("Publish(stale gen 1) err = %v, want ErrStaleGeneration", err)
	}
	_ = stale.Close()

	// Already-closed standalone snapshot cannot be published.
	closedSnap := NewSnapshot(SnapshotOptions{Generation: 99})
	if err := closedSnap.Close(); err != nil {
		t.Fatal(err)
	}
	if err := eng.Publish(closedSnap); !errors.Is(err, ErrSnapshotClosed) {
		t.Fatalf("Publish(closedSnap) err = %v, want ErrSnapshotClosed", err)
	}

	// Pin gen 1 before publishing gen 2.
	pinned1, err := eng.Acquire()
	if err != nil {
		t.Fatalf("Acquire gen 1: %v", err)
	}
	ls := eng.LeaseStats()
	if !ls.Enabled || ls.Active != 1 || ls.MinimumGeneration != 1 {
		t.Fatalf("LeaseStats gen 1 = %+v", ls)
	}

	s2 := NewSnapshot(SnapshotOptions{Generation: 2})
	if err := eng.Publish(s2); err != nil {
		t.Fatalf("Publish(s2): %v", err)
	}

	// Both lease slots (MaxGenerationLeases=2) are now occupied (gen 1 pinned + gen 2 live).
	// Publishing gen 3 must fail with ErrLeaseCapacity and keep s3 standalone!
	s3 := NewSnapshot(SnapshotOptions{Generation: 3})
	if err := eng.Publish(s3); !errors.Is(err, ErrLeaseCapacity) {
		t.Fatalf("Publish(s3) under lease saturation err = %v, want ErrLeaseCapacity", err)
	}
	if err := s3.Close(); err != nil {
		t.Fatalf("s3 after failed Publish must remain standalone-closable: %v", err)
	}

	// Gen 1 must remain leased and unclosed while pinned1 is held.
	ls = eng.LeaseStats()
	if ls.Active != 2 || ls.MinimumGeneration != 1 {
		t.Fatalf("LeaseStats while gen 1 pinned = %+v, want Active=2 MinGen=1", ls)
	}
	if g1Closed.Load() != 0 || s1.Released() {
		t.Fatal("gen 1 released prematurely while pinned")
	}

	// New readers immediately observe gen 2.
	pinned2, err := eng.Acquire()
	if err != nil {
		t.Fatalf("Acquire gen 2: %v", err)
	}
	if pinned2.Generation() != 2 {
		t.Fatalf("pinned2 gen = %d, want 2", pinned2.Generation())
	}

	// Releasing gen 1 triggers gen 1 cleanup and advances MinimumGeneration to 2.
	pinned1.Release()
	<-s1.Done()
	if g1Closed.Load() != 1 || !s1.Released() {
		t.Fatalf("gen 1 close count = %d released=%v, want 1/true", g1Closed.Load(), s1.Released())
	}
	ls = eng.LeaseStats()
	if ls.Active != 1 || ls.MinimumGeneration != 2 {
		t.Fatalf("LeaseStats after gen 1 release = %+v, want Active=1 MinGen=2", ls)
	}

	// Close engine while gen 2 is still pinned; release gen 2 from another
	// goroutine and verify WaitDrained guarantees s2.Released() == true immediately.
	if err := eng.Close(); err != nil {
		t.Fatalf("Engine.Close: %v", err)
	}
	if _, err := eng.Acquire(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Acquire after Close err = %v, want ErrClosed", err)
	}
	if err := eng.Publish(NewSnapshot(SnapshotOptions{Generation: 4})); !errors.Is(err, ErrClosed) {
		t.Fatalf("Publish after Close err = %v, want ErrClosed", err)
	}
	if s2.Released() {
		t.Fatal("gen 2 released while pinned2 still active")
	}

	go func() {
		time.Sleep(5 * time.Millisecond)
		pinned2.Release()
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := eng.WaitDrained(ctx); err != nil {
		t.Fatalf("WaitDrained: %v", err)
	}
	if !s2.Released() {
		t.Fatal("gen 2 Done() not closed before WaitDrained returned")
	}
	if ls := eng.LeaseStats(); ls.Active != 0 {
		t.Fatalf("LeaseStats after drain = %+v, want Active=0", ls)
	}
	if err := eng.Close(); err != nil {
		t.Fatalf("second Engine.Close: %v", err)
	}
}

func TestWaitDrainedGuaranteesDoneAndCleanupErrVisible(t *testing.T) {
	wantErr := errors.New("deferred close failure")
	for iter := 0; iter < 50; iter++ {
		s1 := NewSnapshot(SnapshotOptions{
			Generation: 1,
			OnRelease:  []func() error{func() error { return wantErr }},
		})
		eng, err := NewEngine(s1, EngineOptions{EnableGenerationLeases: true})
		if err != nil {
			t.Fatal(err)
		}
		p, err := eng.Acquire()
		if err != nil {
			t.Fatal(err)
		}
		if err := eng.Close(); err != nil {
			t.Fatal(err)
		}
		go func() {
			p.Release()
		}()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		err = eng.WaitDrained(ctx)
		cancel()
		if err != nil {
			t.Fatalf("iter %d: WaitDrained: %v", iter, err)
		}
		// Immediately upon WaitDrained returning (without waiting on s1.Done()),
		// Released() MUST already be true and CleanupErr() MUST already be visible!
		if !s1.Released() {
			t.Fatalf("iter %d: WaitDrained returned before s1.Done() closed", iter)
		}
		if !errors.Is(s1.CleanupErr(), wantErr) {
			t.Fatalf("iter %d: CleanupErr = %v immediately after WaitDrained, want %v",
				iter, s1.CleanupErr(), wantErr)
		}
	}
}

func TestPublishVsStandaloneCloseMutuallyExclusive(t *testing.T) {
	for iter := 0; iter < 200; iter++ {
		eng, err := NewEngine(nil, EngineOptions{})
		if err != nil {
			t.Fatal(err)
		}
		var cleaned atomic.Int32
		snap := NewSnapshot(SnapshotOptions{
			Generation: uint64(iter + 1),
			OnRelease: []func() error{
				func() error {
					cleaned.Add(1)
					return nil
				},
			},
		})

		start := make(chan struct{})
		var pubErr, closeErr error
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			pubErr = eng.Publish(snap)
		}()
		go func() {
			defer wg.Done()
			<-start
			closeErr = snap.Close()
		}()
		close(start)
		wg.Wait()

		switch {
		case pubErr == nil && errors.Is(closeErr, ErrManagedSnapshot):
			pinned, err := eng.Acquire()
			if err != nil {
				t.Fatalf("iter %d: Acquire failed after Publish won: %v", iter, err)
			}
			pinned.Release()
			if err := eng.Close(); err != nil {
				t.Fatalf("iter %d: Engine.Close: %v", iter, err)
			}
		case closeErr == nil && errors.Is(pubErr, ErrSnapshotClosed):
			if _, err := eng.Acquire(); !errors.Is(err, ErrNoSnapshot) {
				t.Fatalf("iter %d: Acquire after Close won = %v, want ErrNoSnapshot", iter, err)
			}
			if err := eng.Close(); err != nil {
				t.Fatalf("iter %d: Engine.Close: %v", iter, err)
			}
		default:
			t.Fatalf("iter %d: unexpected outcome pubErr=%v closeErr=%v", iter, pubErr, closeErr)
		}

		if cleaned.Load() != 1 {
			t.Fatalf("iter %d: cleanup count = %d, want 1", iter, cleaned.Load())
		}
	}
}

func TestPublishRacingEngineClose(t *testing.T) {
	for iter := 0; iter < 200; iter++ {
		var s1Clean, s2Clean atomic.Int32
		s1 := NewSnapshot(SnapshotOptions{
			Generation: 1,
			OnRelease:  []func() error{func() error { s1Clean.Add(1); return nil }},
		})
		s2 := NewSnapshot(SnapshotOptions{
			Generation: 2,
			OnRelease:  []func() error{func() error { s2Clean.Add(1); return nil }},
		})
		eng, err := NewEngine(s1, EngineOptions{EnableGenerationLeases: true})
		if err != nil {
			t.Fatal(err)
		}

		start := make(chan struct{})
		var pubErr error
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			pubErr = eng.Publish(s2)
		}()
		go func() {
			defer wg.Done()
			<-start
			_ = eng.Close()
		}()
		close(start)
		wg.Wait()

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		err = eng.WaitDrained(ctx)
		cancel()
		if err != nil {
			t.Fatalf("iter %d: WaitDrained: %v", iter, err)
		}
		if s1Clean.Load() != 1 {
			t.Fatalf("iter %d: s1 cleanup count = %d, want 1", iter, s1Clean.Load())
		}
		if errors.Is(pubErr, ErrClosed) {
			// Engine closed before Publish took ownership; caller still owns s2.
			if s2Clean.Load() != 0 {
				t.Fatalf("iter %d: rejected s2 cleaned unexpectedly", iter)
			}
			if err := s2.Close(); err != nil {
				t.Fatalf("iter %d: caller Close(s2): %v", iter, err)
			}
		} else if pubErr == nil {
			// Publish succeeded before Close; Close retired s2 cleanly.
			if s2Clean.Load() != 1 {
				t.Fatalf("iter %d: published s2 cleanup count = %d, want 1", iter, s2Clean.Load())
			}
		} else {
			t.Fatalf("iter %d: unexpected pubErr = %v", iter, pubErr)
		}
	}
}

func TestEngineConcurrentAcquirePublishCloseStress(t *testing.T) {
	const (
		numReaders     = 16
		numGenerations = 120
	)

	type genTracker struct {
		activeReaders atomic.Int64
		releaseCalls  atomic.Int64
		premature     atomic.Bool
		released      atomic.Bool
	}

	trackers := make([]*genTracker, numGenerations+1)
	makeGen := func(gen uint64) *Snapshot {
		tr := &genTracker{}
		trackers[gen] = tr
		return NewSnapshot(SnapshotOptions{
			Generation: gen,
			OnRelease: []func() error{
				func() error {
					tr.releaseCalls.Add(1)
					if tr.activeReaders.Load() != 0 {
						tr.premature.Store(true)
					}
					tr.released.Store(true)
					return nil
				},
			},
		})
	}

	eng, err := NewEngine(makeGen(1), EngineOptions{
		EnableGenerationLeases: true,
		MaxGenerationLeases:    256,
	})
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}

	var readerWG sync.WaitGroup
	var totalAcquires atomic.Int64
	var observedReleased atomic.Bool
	var invalidGenOrder atomic.Bool

	readerWG.Add(numReaders)
	for r := 0; r < numReaders; r++ {
		go func() {
			defer readerWG.Done()
			var maxGen uint64
			for {
				snap, err := eng.Acquire()
				if errors.Is(err, ErrClosed) {
					return
				}
				if err != nil {
					t.Errorf("unexpected Acquire err: %v", err)
					return
				}
				gen := snap.Generation()
				if gen < maxGen {
					invalidGenOrder.Store(true)
				}
				maxGen = gen

				tr := trackers[gen]
				tr.activeReaders.Add(1)
				if tr.released.Load() {
					observedReleased.Store(true)
				}
				if gen%7 == 0 {
					time.Sleep(50 * time.Microsecond)
				}
				if tr.released.Load() {
					observedReleased.Store(true)
				}
				tr.activeReaders.Add(-1)
				snap.Release()
				totalAcquires.Add(1)
			}
		}()
	}

	for g := uint64(2); g <= numGenerations; g++ {
		if err := eng.Publish(makeGen(g)); err != nil {
			t.Fatalf("Publish(%d): %v", g, err)
		}
		if g%5 == 0 {
			time.Sleep(100 * time.Microsecond)
		}
	}

	if err := eng.Close(); err != nil {
		t.Fatalf("Engine.Close: %v", err)
	}
	readerWG.Wait()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := eng.WaitDrained(ctx); err != nil {
		t.Fatalf("WaitDrained: %v", err)
	}

	if observedReleased.Load() {
		t.Fatal("a pinned reader observed its snapshot already released")
	}
	if invalidGenOrder.Load() {
		t.Fatal("a reader observed generation moving backwards")
	}
	if totalAcquires.Load() == 0 {
		t.Fatal("expected readers to complete acquisitions")
	}

	for g := 1; g <= numGenerations; g++ {
		tr := trackers[g]
		if tr.releaseCalls.Load() != 1 {
			t.Fatalf("gen %d releaseCalls = %d, want 1", g, tr.releaseCalls.Load())
		}
		if tr.premature.Load() {
			t.Fatalf("gen %d released while activeReaders > 0", g)
		}
	}
	if ls := eng.LeaseStats(); ls.Active != 0 {
		t.Fatalf("post-drain active leases = %d, want 0", ls.Active)
	}
}

func TestEngineOnReleaseErrorAndAtomicPublishContract(t *testing.T) {
	errGen1 := errors.New("gen 1 cleanup error")
	errGen2 := errors.New("gen 2 cleanup error")

	var mu sync.Mutex
	reported := make(map[uint64]error)

	s1 := NewSnapshot(SnapshotOptions{
		Generation: 1,
		OnRelease:  []func() error{func() error { return errGen1 }},
	})
	eng, err := NewEngine(s1, EngineOptions{
		OnReleaseError: func(gen uint64, err error) {
			mu.Lock()
			reported[gen] = err
			mu.Unlock()
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	s2 := NewSnapshot(SnapshotOptions{
		Generation: 2,
		OnRelease:  []func() error{func() error { return errGen2 }},
	})
	if err := eng.Publish(s2); err != nil {
		t.Fatalf("Publish(s2) err = %v, want nil (atomic swap)", err)
	}
	<-s1.Done()
	if !errors.Is(s1.CleanupErr(), errGen1) {
		t.Fatalf("s1.CleanupErr = %v, want %v", s1.CleanupErr(), errGen1)
	}

	p2, err := eng.Acquire()
	if err != nil {
		t.Fatal(err)
	}
	if err := eng.Close(); err != nil {
		t.Fatalf("Engine.Close with active pin err = %v, want nil", err)
	}
	p2.Release()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := eng.WaitDrained(ctx); err != nil {
		t.Fatal(err)
	}
	if !s2.Released() || !errors.Is(s2.CleanupErr(), errGen2) {
		t.Fatalf("s2 released=%v err=%v, want true/%v", s2.Released(), s2.CleanupErr(), errGen2)
	}

	mu.Lock()
	defer mu.Unlock()
	if !errors.Is(reported[1], errGen1) || !errors.Is(reported[2], errGen2) {
		t.Fatalf("OnReleaseError reported = %v, want gen1 & gen2 errors", reported)
	}
}
