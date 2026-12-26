//go:build !nowasm

package wasmext

import (
	"context"
	"sync"
	"testing"
)

func TestWASIRegistryAndPoolZeroAllocsAndStress(t *testing.T) {
	ctx := context.Background()
	mod, err := Compile(ctx, buildSIMDBatchKernelModule(), Config{})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	defer func() { _ = mod.Close(ctx) }()

	t.Run("wasi_lookup_warm", func(t *testing.T) {
		reg := newWASIRegistry(Config{})
		inst, err := mod.NewInstance(ctx)
		if err != nil {
			t.Fatalf("NewInstance: %v", err)
		}
		defer inst.Close(ctx)
		st := &wasiInstanceState{}
		reg.attach(inst.wasmMod, st)
		defer reg.detach(inst.wasmMod)
		allocs := testing.AllocsPerRun(100, func() {
			if got := reg.lookup(inst.wasmMod); got != st {
				t.Fatal("miss")
			}
		})
		if allocs != 0 {
			t.Fatalf("allocs = %v, want 0", allocs)
		}
	})

	t.Run("pool_acquire_release_warm", func(t *testing.T) {
		pool, err := NewInstancePool(ctx, mod, PoolConfig{MaxInstances: 16, Prewarm: 16})
		if err != nil {
			t.Fatalf("NewInstancePool: %v", err)
		}
		defer pool.Close()
		allocs := testing.AllocsPerRun(100, func() {
			inst, err := pool.Acquire(ctx)
			if err != nil {
				t.Fatal(err)
			}
			pool.Release(inst)
		})
		if allocs != 0 {
			t.Fatalf("allocs = %v, want 0", allocs)
		}
	})

	t.Run("pool_concurrent_16g_stress", func(t *testing.T) {
		pool, err := NewInstancePool(ctx, mod, PoolConfig{MaxInstances: 8, Prewarm: 4})
		if err != nil {
			t.Fatalf("NewInstancePool: %v", err)
		}
		defer pool.Close()
		var wg sync.WaitGroup
		wg.Add(16)
		for w := 0; w < 16; w++ {
			go func() {
				defer wg.Done()
				for i := 0; i < 200; i++ {
					inst, err := pool.Acquire(ctx)
					if err != nil {
						t.Errorf("Acquire: %v", err)
						return
					}
					pool.Release(inst)
				}
			}()
		}
		wg.Wait()
		if s := pool.Stats(); s.Idle != s.Created || s.Created > 8 {
			t.Fatalf("unexpected pool stats after stress: %+v", s)
		}
	})

	t.Run("wasi_concurrent_16g_stress", func(t *testing.T) {
		reg := newWASIRegistry(Config{})
		inst, err := mod.NewInstance(ctx)
		if err != nil {
			t.Fatalf("NewInstance: %v", err)
		}
		defer inst.Close(ctx)
		st := &wasiInstanceState{}
		reg.attach(inst.wasmMod, st)
		var wg sync.WaitGroup
		wg.Add(16)
		for w := 0; w < 15; w++ {
			go func() {
				defer wg.Done()
				for i := 0; i < 500; i++ {
					_ = reg.lookup(inst.wasmMod)
				}
			}()
		}
		go func() {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				reg.detach(inst.wasmMod)
				reg.attach(inst.wasmMod, st)
			}
		}()
		wg.Wait()
	})
}

func BenchmarkWASIRegistryLookupParallel(b *testing.B) {
	ctx := context.Background()
	mod, err := Compile(ctx, buildSIMDBatchKernelModule(), Config{})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = mod.Close(ctx) }()
	reg := newWASIRegistry(Config{})
	inst, err := mod.NewInstance(ctx)
	if err != nil {
		b.Fatal(err)
	}
	defer inst.Close(ctx)
	st := &wasiInstanceState{}
	reg.attach(inst.wasmMod, st)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if got := reg.lookup(inst.wasmMod); got != st {
				b.Fatal("miss")
			}
		}
	})
}

func BenchmarkInstancePoolAcquireReleaseParallel(b *testing.B) {
	ctx := context.Background()
	mod, err := Compile(ctx, buildSIMDBatchKernelModule(), Config{})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = mod.Close(ctx) }()
	pool, err := NewInstancePool(ctx, mod, PoolConfig{MaxInstances: 16, Prewarm: 16})
	if err != nil {
		b.Fatal(err)
	}
	defer pool.Close()
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			inst, err := pool.Acquire(ctx)
			if err != nil {
				b.Fatal(err)
			}
			pool.Release(inst)
		}
	})
}

func BenchmarkModuleResolveFunc(b *testing.B) {
	ctx := context.Background()
	mod, err := Compile(ctx, buildSIMDBatchKernelModule(), Config{})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = mod.Close(ctx) }()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		h, err := mod.ResolveFunc(ExportEvalI64Batch)
		if err != nil || !h.Valid() {
			b.Fatalf("ResolveFunc failed: %v", err)
		}
	}
}
