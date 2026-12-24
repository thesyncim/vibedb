package exchange

import (
	"errors"
	"sync"
	"testing"
	"time"
)

func sotaTestSpec(stage uint32) Spec {
	spec := testSpec()
	spec.Key.Stage = stage
	spec.BufferedBytes = 1024
	spec.TotalBytes = 1 << 20
	return spec
}

func TestRegistryLookupZeroAllocs(t *testing.T) {
	reg := NewRegistry(RegistryOptions{})
	defer reg.Close()
	spec := sotaTestSpec(1)
	want, err := reg.Open(spec)
	if err != nil {
		t.Fatal(err)
	}
	var got *Mailbox
	var ok bool
	run := func() {
		got, ok = reg.Lookup(spec.Key)
		if !ok || got != want {
			t.Fatal("lookup mismatch")
		}
	}
	run()
	if allocs := testing.AllocsPerRun(100, run); allocs != 0 {
		t.Fatalf("Lookup warm allocs = %v, want 0", allocs)
	}
	// Missing key lookup must also allocate nothing.
	miss := spec.Key
	miss.Stage = 999
	runMiss := func() {
		if b, found := reg.Lookup(miss); found || b != nil {
			t.Fatal("unexpected hit")
		}
	}
	runMiss()
	if allocs := testing.AllocsPerRun(100, runMiss); allocs != 0 {
		t.Fatalf("Lookup miss warm allocs = %v, want 0", allocs)
	}
}

func TestRegistryConcurrentStress(t *testing.T) {
	reg := NewRegistry(RegistryOptions{MaxMailboxes: 256, MaxReservedBufferBytes: 1 << 24})
	defer reg.Close()

	const workers = 16
	const ops = 250
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for w := range workers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range ops {
				stage := uint32(id*1024 + i%8 + 1)
				spec := sotaTestSpec(stage)
				box, err := reg.Open(spec)
				if err != nil {
					errs <- err
					return
				}
				if got, ok := reg.Lookup(spec.Key); !ok || got != box {
					errs <- errors.New("opened mailbox missing from Lookup")
					return
				}
				if i%3 == 0 {
					// Duplicate idempotent Open must return the same mailbox.
					again, err := reg.Open(spec)
					if err != nil || again != box {
						errs <- errors.New("idempotent Open mismatch")
						return
					}
				}
				if i%2 == 0 {
					if !reg.Delete(spec.Key, ErrClosed) {
						errs <- errors.New("Delete returned false for live mailbox")
						return
					}
					if _, ok := reg.Lookup(spec.Key); ok {
						errs <- errors.New("deleted mailbox still visible in Lookup")
						return
					}
				}
				if i%17 == 0 {
					reg.Reap(time.Now())
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

func BenchmarkRegistryLookupHotParallel(b *testing.B) {
	reg := NewRegistry(RegistryOptions{})
	defer reg.Close()
	for i := range uint32(16) {
		if _, err := reg.Open(sotaTestSpec(i + 1)); err != nil {
			b.Fatal(err)
		}
	}
	key := sotaTestSpec(1).Key
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			box, ok := reg.Lookup(key)
			if !ok || box == nil {
				b.Fatal("missing")
			}
		}
	})
}

func BenchmarkRegistryLookupSpreadParallel(b *testing.B) {
	reg := NewRegistry(RegistryOptions{})
	defer reg.Close()
	var keys [16]Key
	for i := range keys {
		spec := sotaTestSpec(uint32(i + 1))
		if _, err := reg.Open(spec); err != nil {
			b.Fatal(err)
		}
		keys[i] = spec.Key
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var i int
		for pb.Next() {
			box, ok := reg.Lookup(keys[i&15])
			if !ok || box == nil {
				b.Fatal("missing")
			}
			i++
		}
	})
}

func BenchmarkRegistryOpenDelete(b *testing.B) {
	for _, live := range []struct {
		name string
		n    int
	}{{"live16", 16}, {"live256", 256}} {
		b.Run(live.name, func(b *testing.B) {
			reg := NewRegistry(RegistryOptions{MaxMailboxes: live.n + 16})
			defer reg.Close()
			for i := range live.n {
				if _, err := reg.Open(sotaTestSpec(uint32(i + 1))); err != nil {
					b.Fatal(err)
				}
			}
			spec := sotaTestSpec(uint32(live.n + 1))
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if _, err := reg.Open(spec); err != nil {
					b.Fatal(err)
				}
				if !reg.Delete(spec.Key, ErrClosed) {
					b.Fatal("delete failed")
				}
			}
		})
	}
}
