package store

import (
	"fmt"
	"reflect"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"
)

func TestStoreNoscanGCPause(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping GC pause measurement in short mode")
	}
	const n = 65536
	keys := make([]string, n)
	for i := range n {
		keys[i] = fmt.Sprintf("field_key_%06d_payload", i)
	}
	t.Run("KeyInterner", func(t *testing.T) {
		var in KeyInterner
		for i := range n {
			in.InternString(keys[i])
		}
		runtime.GC()
		var pauses [5]time.Duration
		for i := range pauses {
			start := time.Now()
			runtime.GC()
			pauses[i] = time.Since(start)
		}
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		slices.Sort(pauses[:])
		t.Logf("entries=%d alloc=%dB heapObjects=%d medianGC=%v minGC=%v maxGC=%v",
			in.Len(), ms.HeapAlloc, ms.HeapObjects, pauses[2], pauses[0], pauses[4])
		runtime.KeepAlive(&in)
	})
	t.Run("ValueInterner", func(t *testing.T) {
		var in ValueInterner
		for i := range n {
			in.InternString(keys[i])
		}
		runtime.GC()
		var pauses [5]time.Duration
		for i := range pauses {
			start := time.Now()
			runtime.GC()
			pauses[i] = time.Since(start)
		}
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		slices.Sort(pauses[:])
		t.Logf("entries=%d bytes=%dB alloc=%dB heapObjects=%d medianGC=%v minGC=%v maxGC=%v",
			in.Len(), in.Bytes(), ms.HeapAlloc, ms.HeapObjects, pauses[2], pauses[0], pauses[4])
		runtime.KeepAlive(&in)
	})
	runtime.KeepAlive(keys)
}

func TestDatabaseTableRCUStressAndZeroAllocs(t *testing.T) {
	var db Database
	for i := range 32 {
		if _, err := db.CreateTable(fmt.Sprintf("tbl_%02d", i), Options{}); err != nil {
			t.Fatal(err)
		}
	}
	// Warm 0-alloc lookup gate.
	lookup := func() {
		tbl, ok := db.Table("tbl_17")
		if !ok || tbl == nil {
			t.Fatal("missing tbl_17")
		}
	}
	lookup()
	if n := testing.AllocsPerRun(50, lookup); n != 0 {
		t.Fatalf("Database.Table expected 0 allocs warm, got %.2f", n)
	}
	var infos []TableInfo
	appendRun := func() {
		infos = db.AppendTables(infos[:0])
		if len(infos) != 32 {
			t.Fatalf("got %d tables, want 32", len(infos))
		}
	}
	appendRun()
	if n := testing.AllocsPerRun(50, appendRun); n != 0 {
		t.Fatalf("Database.AppendTables expected 0 allocs warm, got %.2f", n)
	}
	// 16-goroutine concurrent reader/writer stress.
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for g := range 15 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			name := fmt.Sprintf("tbl_%02d", id%32)
			for {
				select {
				case <-stop:
					return
				default:
					if tbl, ok := db.Table(name); ok && tbl.Name() != name {
						t.Errorf("name mismatch: got %q want %q", tbl.Name(), name)
					}
					var buf [64]TableInfo
					_ = db.AppendTables(buf[:0])
				}
			}
		}(g)
	}
	for i := range 64 {
		name := fmt.Sprintf("dyn_%02d", i%8)
		if _, err := db.CreateTable(name, Options{}); err != nil && err != ErrTableExists {
			t.Fatal(err)
		}
		if i%2 == 0 {
			db.DropTable(name)
		}
	}
	close(stop)
	wg.Wait()
}

func TestInternerZeroAllocsWarm(t *testing.T) {
	spanType := reflect.TypeFor[internSpan]()
	for i := range spanType.NumField() {
		k := spanType.Field(i).Type.Kind()
		if k == reflect.Pointer || k == reflect.UnsafePointer || k == reflect.Slice || k == reflect.String || k == reflect.Map {
			t.Fatalf("internSpan field %s has GC pointer kind %v", spanType.Field(i).Name, k)
		}
	}
	const n = 2048
	keys := make([]string, n)
	raw := make([][]byte, n)
	for i := range n {
		keys[i] = fmt.Sprintf(`"val_%06d"`, i)
		raw[i] = []byte(keys[i])
	}
	t.Run("KeyInterner", func(t *testing.T) {
		var in KeyInterner
		for i := range n {
			in.InternString(keys[i])
		}
		in.Reset()
		fill := func() {
			in.Reset()
			for i := range n {
				id := in.Intern(raw[i])
				if id != uint32(i) {
					t.Fatalf("id=%d want %d", id, i)
				}
			}
			for i := range n {
				id, ok := in.Lookup(raw[i])
				if !ok || id != uint32(i) || string(in.Key(id)) != keys[i] {
					t.Fatalf("lookup %d failed: %d %v", i, id, ok)
				}
			}
		}
		fill()
		if a := testing.AllocsPerRun(20, fill); a != 0 {
			t.Fatalf("KeyInterner warm allocs=%v, want 0", a)
		}
	})
	t.Run("ValueInterner", func(t *testing.T) {
		var in ValueInterner
		for i := range n {
			if id := in.Intern(raw[i]); id != uint32(i) {
				t.Fatalf("id=%d want %d", id, i)
			}
		}
		lookup := func() {
			for i := range n {
				id, ok := in.Lookup(raw[i])
				if !ok || id != uint32(i) || string(in.Value(id)) != keys[i] {
					t.Fatalf("lookup %d failed: %d %v", i, id, ok)
				}
			}
		}
		lookup()
		if a := testing.AllocsPerRun(20, lookup); a != 0 {
			t.Fatalf("ValueInterner warm lookup allocs=%v, want 0", a)
		}
	})
}

func BenchmarkDatabaseTableLookup(b *testing.B) {
	var db Database
	names := make([]string, 32)
	for i := range names {
		names[i] = fmt.Sprintf("tbl_%02d", i)
		if _, err := db.CreateTable(names[i], Options{}); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			name := names[i&31]
			i++
			tbl, ok := db.Table(name)
			if !ok || tbl == nil {
				b.Fatal("missing table")
			}
		}
	})
}

func BenchmarkInternerLookup(b *testing.B) {
	const n = 4096
	keys := make([][]byte, n)
	var ki KeyInterner
	var vi ValueInterner
	for i := range n {
		keys[i] = fmt.Appendf(nil, `"val_%06d"`, i)
		ki.Intern(keys[i])
		vi.Intern(keys[i])
	}
	b.Run("KeyInterner", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			k := keys[i&(n-1)]
			id, ok := ki.Lookup(k)
			if !ok || len(ki.Key(id)) == 0 {
				b.Fatal("miss")
			}
		}
	})
	b.Run("ValueInterner", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			k := keys[i&(n-1)]
			id, ok := vi.Lookup(k)
			if !ok || len(vi.Value(id)) == 0 {
				b.Fatal("miss")
			}
		}
	})
}
