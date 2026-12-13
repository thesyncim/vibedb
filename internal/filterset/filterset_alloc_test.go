//go:build !race

package filterset

import (
	"runtime"
	"runtime/debug"
	"testing"
)

func assertZeroAllocsExact(t *testing.T, name string, runs int, fn func()) {
	t.Helper()
	if allocs := testing.AllocsPerRun(runs, fn); allocs != 0 {
		t.Fatalf("%s allocated %v allocs/op, want 0", name, allocs)
	}
	prev := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(prev)
	prevGC := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(prevGC)
	fn()
	var lastDelta uint64
	for range 3 {
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		for range runs {
			fn()
		}
		runtime.ReadMemStats(&after)
		lastDelta = after.Mallocs - before.Mallocs
		if lastDelta == 0 {
			return
		}
		runtime.Gosched()
	}
	t.Fatalf("%s caused %d total mallocs across %d runs, want 0", name, lastDelta, runs)
}

func TestFilterSetZeroAlloc(t *testing.T) {
	const N = 65536
	a := New(N)
	b := New(N)
	dst := New(N)
	for i := uint32(0); i < N; i += 17 {
		a.Set(i)
	}
	for i := uint32(0); i < N; i += 31 {
		b.Set(i)
	}
	del := make([]uint64, WordLen(N))
	del[0] = 0x5555555555555555
	ords := make([]uint32, 0, N)

	assertZeroAllocsExact(t, "FilterSet.Has", 1000, func() {
		if !a.Has(170) || a.Has(171) {
			panic("unexpected Has")
		}
	})
	assertZeroAllocsExact(t, "FilterSet.NextSet", 200, func() {
		count := 0
		for cur := uint32(0); ; {
			ord, ok := a.NextSet(cur)
			if !ok {
				break
			}
			count++
			cur = ord + 1
		}
		if count != a.Popcount() {
			panic("unexpected NextSet count")
		}
	})
	assertZeroAllocsExact(t, "FilterSet.AnyInWordRange", 1000, func() {
		if !a.AnyInWordRange(0, 64) {
			panic("expected non-empty window")
		}
	})
	assertZeroAllocsExact(t, "FilterSet.AndInto", 200, func() {
		AndInto(dst, a, b)
		if dst.Popcount() == 0 {
			panic("expected non-empty intersection")
		}
	})
	assertZeroAllocsExact(t, "FilterSet.OrInto", 200, func() {
		OrInto(dst, a, b)
	})
	assertZeroAllocsExact(t, "FilterSet.AndNotWordsInto", 200, func() {
		AndNotWordsInto(dst, a, del)
	})
	assertZeroAllocsExact(t, "FilterSet.AppendLiveOrdinals", 200, func() {
		ords = a.AppendLiveOrdinals(del, N, ords[:0])
		if len(ords) == 0 {
			panic("expected live ordinals")
		}
	})
	assertZeroAllocsExact(t, "FilterSet.Reset+SetRange+ClearRange", 200, func() {
		dst.Reset(N)
		dst.SetRange(100, 5000)
		dst.ClearRange(1000, 2000)
		if dst.Popcount() != 3900 {
			panic("unexpected range popcount")
		}
	})
}
