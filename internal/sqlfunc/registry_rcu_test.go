package sqlfunc

import (
	"fmt"
	"sync"
	"testing"
)

func TestSQLFuncRegistryRCUZeroAllocsAndStress(t *testing.T) {
	reg := NewRegistry()
	for i := range 8 {
		_, err := reg.RegisterDDL(fmt.Sprintf(
			`CREATE FUNCTION add_%d(a bigint, b bigint) RETURNS bigint LANGUAGE SQL AS $$ SELECT a + b + %d $$`, i, i,
		))
		if err != nil {
			t.Fatalf("RegisterDDL %d: %v", i, err)
		}
	}
	t.Run("lookup_exact_warm", func(t *testing.T) {
		allocs := testing.AllocsPerRun(100, func() {
			for _, name := range [...]string{"add_3", "AdD_3", ` "PuBlIc" . "ADD_3" `} {
				if fn, ok := reg.Lookup(name, 2); !ok || fn == nil {
					t.Fatalf("missing %s", name)
				}
			}
		})
		if allocs != 0 {
			t.Fatalf("allocs = %v, want 0", allocs)
		}
	})
	t.Run("count_warm", func(t *testing.T) {
		allocs := testing.AllocsPerRun(100, func() {
			if got := reg.Count(); got < 8 {
				t.Fatalf("count = %d", got)
			}
		})
		if allocs != 0 {
			t.Fatalf("allocs = %v, want 0", allocs)
		}
	})
	t.Run("concurrent_16g_stress", func(t *testing.T) {
		var wg sync.WaitGroup
		wg.Add(17)
		for w := 0; w < 16; w++ {
			go func(id int) {
				defer wg.Done()
				name := fmt.Sprintf("add_%d", id&7)
				for i := 0; i < 1000; i++ {
					fn, ok := reg.Lookup(name, 2)
					if !ok || fn == nil {
						t.Errorf("worker %d iter %d lost %s", id, i, name)
						return
					}
					_ = reg.Count()
				}
			}(w)
		}
		go func() {
			defer wg.Done()
			for i := 0; i < 10; i++ {
				spec := FuncSpec{
					Name:       fmt.Sprintf("dyn_%d", i),
					Language:   "sql",
					ReturnType: "bigint",
					Body:       "SELECT 1",
					OrReplace:  true,
				}
				if _, err := reg.Register(spec); err != nil {
					t.Errorf("Register dyn_%d: %v", i, err)
					return
				}
				_ = reg.DropIfExists(fmt.Sprintf("dyn_%d", i), 0)
			}
		}()
		wg.Wait()
	})
}

func BenchmarkSQLFuncRegistryLookupParallel(b *testing.B) {
	reg := NewRegistry()
	for i := range 8 {
		_, err := reg.RegisterDDL(fmt.Sprintf(
			`CREATE FUNCTION add_%d(a bigint, b bigint) RETURNS bigint LANGUAGE SQL AS $$ SELECT a + b + %d $$`, i, i,
		))
		if err != nil {
			b.Fatalf("RegisterDDL %d: %v", i, err)
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if fn, ok := reg.Lookup("add_3", 2); !ok || fn == nil {
				b.Fatal("miss")
			}
		}
	})
}
