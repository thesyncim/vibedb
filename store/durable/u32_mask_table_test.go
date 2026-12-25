package durable

import (
	"math"
	"runtime"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func TestU32MaskTableEdgeCasesAndZeroAllocs(t *testing.T) {
	var stack [16]u32MaskSlot
	var tbl u32MaskTable
	tbl.initStack(stack[:])

	tbl.or(0, 1)
	tbl.or(0, 4)
	tbl.or(math.MaxUint32, 1<<63)
	tbl.set(7, 0xaa)
	if v, ok := tbl.get(0); !ok || v != 5 {
		t.Fatalf("get(0) = (%#x,%v) want (0x5,true)", v, ok)
	}
	if v, ok := tbl.get(math.MaxUint32); !ok || v != 1<<63 {
		t.Fatalf("get(max) = (%#x,%v) want (1<<63,true)", v, ok)
	}
	if v, ok := tbl.get(7); !ok || v != 0xaa {
		t.Fatalf("get(7) = (%#x,%v) want (0xaa,true)", v, ok)
	}
	if _, ok := tbl.get(9); ok {
		t.Fatal("absent key found")
	}
	// Stack-backed warm ops must allocate zero.
	if allocs := alloctest.PerRun(1000, func() {
		tbl.initStack(stack[:])
		tbl.or(0, 1)
		tbl.or(42, 2)
		tbl.or(math.MaxUint32, 4)
		if v, ok := tbl.get(42); !ok || v != 2 {
			t.Fatal("miss")
		}
	}); allocs != 0 {
		t.Fatalf("stack u32MaskTable allocs=%v want=0", allocs)
	}
	// Trigger growth past stack buffer cleanly.
	for i := uint32(1); i <= 500; i++ {
		tbl.set(i*13, uint64(i))
	}
	for i := uint32(1); i <= 500; i++ {
		if v, ok := tbl.get(i * 13); !ok || v != uint64(i) {
			t.Fatalf("after grow get(%d) = (%d,%v) want (%d,true)", i*13, v, ok, i)
		}
	}
}

func TestU32MaskTableHeapObjects(t *testing.T) {
	const n = 100_000
	runtime.GC()
	var m0, m1 runtime.MemStats
	runtime.ReadMemStats(&m0)
	var tbl u32MaskTable
	tbl.init(n)
	for i := uint32(0); i < n; i++ {
		tbl.set(i*2654435761, uint64(i))
	}
	runtime.GC()
	runtime.ReadMemStats(&m1)
	if tbl.count != n {
		t.Fatalf("count=%d want=%d", tbl.count, n)
	}
	t.Logf("u32MaskTable n=%d slots=%d bytes=%d heapObjectsDelta=%d heapAllocDelta=%d",
		n, len(tbl.slots), len(tbl.slots)*16, int64(m1.HeapObjects)-int64(m0.HeapObjects), int64(m1.HeapAlloc)-int64(m0.HeapAlloc))
}

func TestNewFieldProbeNoDeadCache(t *testing.T) {
	var m0, m1 runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&m0)
	p, err := NewFieldProbe("/a/b")
	if err != nil || p == nil {
		t.Fatalf("NewFieldProbe: %v", err)
	}
	runtime.ReadMemStats(&m1)
	t.Logf("NewFieldProbe allocs=%d bytes=%d", m1.Mallocs-m0.Mallocs, m1.TotalAlloc-m0.TotalAlloc)
}

func BenchmarkU32MaskTable(b *testing.B) {
	const n = 65_536
	keys := make([]uint32, n)
	var tbl u32MaskTable
	tbl.init(n)
	gm := make(map[uint32]uint64, n)
	for i := range n {
		k := uint32(i) * 2654435761
		keys[i] = k
		tbl.set(k, uint64(i))
		gm[k] = uint64(i)
	}
	b.Run("FlatTableGet", func(b *testing.B) {
		b.ReportAllocs()
		var sum uint64
		for i := 0; i < b.N; i++ {
			v, _ := tbl.get(keys[i&(n-1)])
			sum += v
		}
		_ = sum
	})
	b.Run("GoMapGet", func(b *testing.B) {
		b.ReportAllocs()
		var sum uint64
		for i := 0; i < b.N; i++ {
			sum += gm[keys[i&(n-1)]]
		}
		_ = sum
	})
}

func BenchmarkNewFieldProbe(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		p, err := NewFieldProbe("/user/email")
		if err != nil || p == nil {
			b.Fatal(err)
		}
	}
}
