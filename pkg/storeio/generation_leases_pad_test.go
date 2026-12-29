package storeio

import (
	"sync"
	"testing"
)

func TestGenerationLeasesZeroAllocs(t *testing.T) {
	leases, err := NewGenerationLeases(GenerationLeaseOptions{MaxLeases: 1024})
	if err != nil {
		t.Fatal(err)
	}
	// Warm up.
	l, err := leases.Acquire(42)
	if err != nil {
		t.Fatal(err)
	}
	l.Release()

	if allocs := testing.AllocsPerRun(1000, func() {
		lease, acquireErr := leases.Acquire(42)
		if acquireErr != nil {
			t.Fatal(acquireErr)
		}
		lease.Release()
	}); allocs != 0 {
		t.Fatalf("GenerationLeases Acquire+Release allocs/run = %v, want 0", allocs)
	}
}

func TestReadEpochsZeroAllocs(t *testing.T) {
	epochs := NewReadEpochs()
	// Warm up.
	ep, ok := epochs.Enter(42)
	if !ok {
		t.Fatal("Enter failed")
	}
	ep.Exit()

	if allocs := testing.AllocsPerRun(1000, func() {
		epoch, entered := epochs.Enter(42)
		if !entered {
			t.Fatal("Enter failed")
		}
		epoch.Exit()
	}); allocs != 0 {
		t.Fatalf("ReadEpochs Enter+Exit allocs/run = %v, want 0", allocs)
	}
}

func TestGenerationLeasesConcurrentStress(t *testing.T) {
	leases, err := NewGenerationLeases(GenerationLeaseOptions{MaxLeases: 1024})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	// 16 concurrent Acquire/Release readers + 2 scanners (Minimum/Stats/Pins/AnyActive).
	for g := range 16 {
		wg.Add(1)
		go func(id uint64) {
			defer wg.Done()
			for i := uint64(1); i <= 10_000; i++ {
				gen := id*10_000 + i
				l, aErr := leases.Acquire(gen)
				if aErr != nil {
					t.Errorf("Acquire(%d): %v", gen, aErr)
					return
				}
				if i&255 == 0 && !leases.Pins(gen) {
					t.Errorf("Pins(%d) returned false while held", gen)
				}
				l.Release()
			}
		}(uint64(g))
	}
	done := make(chan struct{})
	var scanWG sync.WaitGroup
	for range 2 {
		scanWG.Add(1)
		go func() {
			defer scanWG.Done()
			for {
				select {
				case <-done:
					return
				default:
					_ = leases.Minimum(1 << 40)
					_ = leases.AnyActive()
					_ = leases.Stats(1 << 40)
				}
			}
		}()
	}
	wg.Wait()
	close(done)
	scanWG.Wait()
	if leases.AnyActive() {
		t.Fatal("leases leaked after concurrent stress")
	}
}

func BenchmarkGenerationLeasesParallel(b *testing.B) {
	leases, err := NewGenerationLeases(GenerationLeaseOptions{MaxLeases: 1024})
	if err != nil {
		b.Fatal(err)
	}
	// Warm up one lease.
	w, err := leases.Acquire(100)
	if err != nil {
		b.Fatal(err)
	}
	w.Release()

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			lease, acquireErr := leases.Acquire(100)
			if acquireErr != nil {
				b.Fatal(acquireErr)
			}
			lease.Release()
		}
	})
}

func BenchmarkReadEpochsParallel(b *testing.B) {
	epochs := NewReadEpochs()
	ep, ok := epochs.Enter(100)
	if !ok {
		b.Fatal("Enter failed")
	}
	ep.Exit()

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			epoch, entered := epochs.Enter(100)
			if entered {
				epoch.Exit()
			}
		}
	})
}
