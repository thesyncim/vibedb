package ext

import (
	"fmt"
	"sync"
	"testing"
)

func TestRegistryRCUZeroAllocsAndStress(t *testing.T) {
	reg := NewRegistry()
	if err := reg.Register(&Extension{Name: "pg_trgm", Version: "1.6"}); err != nil {
		t.Fatal(err)
	}
	if allocs := testing.AllocsPerRun(500, func() {
		if _, ok := reg.Get("pg_trgm"); !ok {
			t.Fatal("missing pg_trgm")
		}
		if _, ok := reg.Get("PG_TRGM"); !ok {
			t.Fatal("missing PG_TRGM")
		}
	}); allocs != 0 {
		t.Fatalf("Registry.Get allocated %.2f", allocs)
	}

	var wg sync.WaitGroup
	for g := range 16 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			name := fmt.Sprintf("custom_ext_%d", id)
			if err := reg.Register(&Extension{Name: name, Version: "1.0"}); err != nil {
				t.Errorf("Register %s: %v", name, err)
				return
			}
			for range 500 {
				if _, ok := reg.Get(name); !ok {
					t.Errorf("Get %s failed", name)
					return
				}
				if _, ok := reg.Get("pg_trgm"); !ok {
					t.Errorf("Get pg_trgm failed")
					return
				}
			}
			_ = reg.List()
			_ = reg.Clone()
		}(g)
	}
	wg.Wait()
	if got := len(reg.List()); got != 17 {
		t.Fatalf("len(List())=%d want 17", got)
	}
}

func BenchmarkRegistryGetParallel(b *testing.B) {
	reg := DefaultRegistry()
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			if i&1 == 0 {
				if _, ok := reg.Get("pg_trgm"); !ok {
					b.Fatal("missing pg_trgm")
				}
			} else {
				if _, ok := reg.Get("vector"); !ok {
					b.Fatal("missing vector")
				}
			}
			i++
		}
	})
}
