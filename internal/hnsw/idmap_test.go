package hnsw

import (
	"math"
	"runtime"
	"testing"

	"github.com/thesyncim/vibedb/internal/idxutil"
)

func TestU64ToU32TableEdgeCasesChurnAndZeroAllocs(t *testing.T) {
	tbl := idxutil.NewIDMap(0)
	// Edge keys and values: 0 and Max.
	edges := [][2]uint64{
		{0, 0},
		{math.MaxUint64, math.MaxUint32},
		{1, 42},
		{1 << 40, 7},
	}
	for _, e := range edges {
		if _, dup := tbl.Set(e[0], uint32(e[1])); dup {
			t.Fatalf("unexpected dup for %d", e[0])
		}
	}
	for _, e := range edges {
		v, ok := tbl.Get(e[0])
		if !ok || v != uint32(e[1]) {
			t.Fatalf("get(%d) = (%d,%v) want (%d,true)", e[0], v, ok, e[1])
		}
	}
	// Replace existing key.
	if prev, dup := tbl.Set(0, 99); !dup || prev != 0 {
		t.Fatalf("replace 0 got (%d,%v) want (0,true)", prev, dup)
	}
	if prev, ok := tbl.Delete(0); !ok || prev != 99 {
		t.Fatalf("del 0 got (%d,%v) want (99,true)", prev, ok)
	}
	if _, ok := tbl.Get(0); ok {
		t.Fatal("deleted key 0 still present")
	}
	// Heavy insert/delete churn to exercise backward-shift deletion and growth.
	ref := make(map[uint64]uint32, 2000)
	var live idxutil.IDMap
	for i := uint64(0); i < 5000; i++ {
		live.Set(i*17+3, uint32(i))
		ref[i*17+3] = uint32(i)
		if i >= 200 && i%2 == 0 {
			dk := (i-200)*17 + 3
			live.Delete(dk)
			delete(ref, dk)
		}
	}
	if live.Len() != len(ref) {
		t.Fatalf("len=%d want=%d", live.Len(), len(ref))
	}
	for k, want := range ref {
		got, ok := live.Get(k)
		if !ok || got != want {
			t.Fatalf("get(%d) = (%d,%v) want (%d,true)", k, got, ok, want)
		}
	}
	// Warm zero-alloc gate.
	key := uint64(4999*17 + 3)
	if allocs := testing.AllocsPerRun(1000, func() {
		v, ok := live.Get(key)
		if !ok || v != 4999 {
			t.Fatal("miss")
		}
	}); allocs != 0 {
		t.Fatalf("get allocs=%v want=0", allocs)
	}
	if allocs := testing.AllocsPerRun(1000, func() {
		live.Set(key, 4999)
	}); allocs != 0 {
		t.Fatalf("replace set allocs=%v want=0", allocs)
	}
}

func TestU64ToU32TableGCAndMemory(t *testing.T) {
	const n = 200_000
	runtime.GC()
	var m0, m1 runtime.MemStats
	runtime.ReadMemStats(&m0)
	tbl := idxutil.NewIDMap(n)
	for i := uint64(0); i < n; i++ {
		tbl.Set(i*11400714819323198485+1, uint32(i))
	}
	runtime.GC()
	runtime.ReadMemStats(&m1)
	if tbl.Len() != n {
		t.Fatalf("len=%d want=%d", tbl.Len(), n)
	}
	t.Logf("idxutil.IDMap n=%d bytes=%d heapObjectsDelta=%d heapAllocDelta=%d",
		n, tbl.Bytes(), int64(m1.HeapObjects)-int64(m0.HeapObjects), int64(m1.HeapAlloc)-int64(m0.HeapAlloc))
}

func BenchmarkU64ToU32TableLookup(b *testing.B) {
	const n = 100_000
	keys := make([]uint64, n)
	tbl := idxutil.NewIDMap(n)
	gomap := make(map[uint64]uint32, n)
	for i := range n {
		k := uint64(i)*11400714819323198485 + 1
		keys[i] = k
		tbl.Set(k, uint32(i))
		gomap[k] = uint32(i)
	}
	b.Run("FlatTable", func(b *testing.B) {
		b.ReportAllocs()
		var sum uint32
		for i := 0; i < b.N; i++ {
			v, _ := tbl.Get(keys[i%n])
			sum += v
		}
		_ = sum
	})
	b.Run("GoMap", func(b *testing.B) {
		b.ReportAllocs()
		var sum uint32
		for i := 0; i < b.N; i++ {
			sum += gomap[keys[i%n]]
		}
		_ = sum
	})
	b.Run("FlatTableParallel", func(b *testing.B) {
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			i := 0
			var sum uint32
			for pb.Next() {
				v, _ := tbl.Get(keys[i%n])
				sum += v
				i++
			}
			_ = sum
		})
	})
	b.Run("GoMapParallel", func(b *testing.B) {
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			i := 0
			var sum uint32
			for pb.Next() {
				sum += gomap[keys[i%n]]
				i++
			}
			_ = sum
		})
	})
}
