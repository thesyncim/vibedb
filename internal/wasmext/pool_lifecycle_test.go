//go:build !nowasm

package wasmext

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestInstancePoolDoubleReleaseAndForeignPoolSafe(t *testing.T) {
	ctx := context.Background()
	mod, err := Compile(ctx, buildSIMDBatchKernelModule(), Config{})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	defer func() { _ = mod.Close(ctx) }()

	p1, err := NewInstancePool(ctx, mod, PoolConfig{MaxInstances: 2, Prewarm: 1})
	if err != nil {
		t.Fatalf("NewInstancePool p1: %v", err)
	}
	defer p1.Close()

	p2, err := NewInstancePool(ctx, mod, PoolConfig{MaxInstances: 1, Prewarm: 1})
	if err != nil {
		t.Fatalf("NewInstancePool p2: %v", err)
	}
	defer p2.Close()

	inst1, err := p1.Acquire(ctx)
	if err != nil {
		t.Fatalf("p1.Acquire: %v", err)
	}
	// Releasing inst1 into p2 must be safely ignored.
	p2.Release(inst1)
	if s := p2.Stats(); s.DoubleReleases != 0 || s.Created != 1 || s.Idle != 1 {
		t.Fatalf("p2 corrupted by foreign release: %+v", s)
	}

	// Double release into owning pool must not spin/corrupt slots.
	p1.Release(inst1)
	p1.Release(inst1)

	s := p1.Stats()
	if s.DoubleReleases != 1 || s.Created != 1 || s.Idle != 1 || s.InUse != 0 {
		t.Fatalf("unexpected p1 stats after double release: %+v", s)
	}

	// Verify pool stays fully functional for subsequent acquire/release.
	instAgain, err := p1.Acquire(ctx)
	if err != nil {
		t.Fatalf("p1.Acquire after double release: %v", err)
	}
	p1.Release(instAgain)
}

func TestInstancePoolAcquireHonorsContextCancel(t *testing.T) {
	ctx := context.Background()
	mod, err := Compile(ctx, buildSIMDBatchKernelModule(), Config{})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	defer func() { _ = mod.Close(ctx) }()

	pool, err := NewInstancePool(ctx, mod, PoolConfig{MaxInstances: 1, Prewarm: 1})
	if err != nil {
		t.Fatalf("NewInstancePool: %v", err)
	}
	defer pool.Close()

	held, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("Acquire held: %v", err)
	}

	waitCtx, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
	defer cancel()
	if _, err := pool.Acquire(waitCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Acquire with exhausted pool err = %v, want DeadlineExceeded", err)
	}

	pool.Release(held)
	next, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("Acquire after release: %v", err)
	}
	pool.Release(next)
}

func TestInstancePoolDrainWaitsForInFlightRelease(t *testing.T) {
	ctx := context.Background()
	mod, err := Compile(ctx, buildSIMDBatchKernelModule(), Config{})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	defer func() { _ = mod.Close(ctx) }()

	pool, err := NewInstancePool(ctx, mod, PoolConfig{MaxInstances: 2, Prewarm: 2})
	if err != nil {
		t.Fatalf("NewInstancePool: %v", err)
	}

	held, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}

	shortCtx, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	if err := pool.Drain(shortCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Drain while held err = %v, want DeadlineExceeded", err)
	}
	if _, err := pool.Acquire(ctx); !errors.Is(err, ErrPoolClosed) {
		t.Fatalf("Acquire after Drain started err = %v, want ErrPoolClosed", err)
	}

	drained := make(chan error, 1)
	go func() {
		drainCtx, drainCancel := context.WithTimeout(ctx, 2*time.Second)
		defer drainCancel()
		drained <- pool.Drain(drainCtx)
	}()

	time.Sleep(15 * time.Millisecond)
	select {
	case err := <-drained:
		t.Fatalf("Drain returned before held instance released: %v", err)
	default:
	}

	pool.Release(held)
	if err := <-drained; err != nil {
		t.Fatalf("Drain after release: %v", err)
	}
	if s := pool.Stats(); !s.Closed || s.Created != 0 || s.Idle != 0 || s.InUse != 0 {
		t.Fatalf("unexpected stats after Drain: %+v", s)
	}
	if !held.Poisoned() {
		t.Fatalf("expected released instance after Close to be closed/poisoned")
	}
}

func TestModuleCloseClearsWASIRegistry(t *testing.T) {
	ctx := context.Background()
	mod, err := Compile(ctx, buildSIMDBatchKernelModule(), Config{})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	inst, err := mod.NewInstance(ctx)
	if err != nil {
		t.Fatalf("NewInstance: %v", err)
	}
	if mod.wasi == nil || mod.wasi.lookup(inst.wasmMod) == nil {
		t.Fatalf("expected WASI state attached before Module.Close")
	}
	if err := mod.Close(ctx); err != nil {
		t.Fatalf("Module.Close: %v", err)
	}
	if got := mod.wasi.snap.Load(); got != nil {
		t.Fatalf("expected WASI registry cleared on Module.Close, got %d entries", len(*got))
	}
	inst.Close(ctx)
}

func TestInstancePoolAcquireCloseRace(t *testing.T) {
	ctx := context.Background()
	mod, err := Compile(ctx, buildSIMDBatchKernelModule(), Config{})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	defer func() { _ = mod.Close(ctx) }()

	for range 10 {
		pool, err := NewInstancePool(ctx, mod, PoolConfig{MaxInstances: 4, Prewarm: 1})
		if err != nil {
			t.Fatalf("NewInstancePool: %v", err)
		}
		var wg sync.WaitGroup
		for range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for range 50 {
					wctx, cancel := context.WithTimeout(ctx, 10*time.Millisecond)
					inst, err := pool.Acquire(wctx)
					cancel()
					if err != nil {
						return
					}
					pool.Release(inst)
				}
			}()
		}
		time.Sleep(1 * time.Millisecond)
		drainCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		if err := pool.Drain(drainCtx); err != nil {
			cancel()
			t.Fatalf("Drain: %v", err)
		}
		cancel()
		wg.Wait()
		if s := pool.Stats(); !s.Closed || s.Created != 0 || s.Idle != 0 || s.InUse != 0 {
			t.Fatalf("leaked instance after concurrent Drain: %+v", s)
		}
	}
}
