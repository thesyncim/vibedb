package idxutil

import (
	"math"
	"testing"
)

func TestHitOrders(t *testing.T) {
	nan := float32(math.NaN())
	finite := Hit{10, 0}
	unordered := Hit{1, nan}
	if FloatOrder.Better(finite, unordered) || FloatOrder.Better(unordered, finite) {
		t.Fatal("unordered scores must compare false in either direction")
	}
	input := []Hit{{6, nan}, {3, -1}, {2, -1}, {9, 7}, unordered, {4, float32(math.Inf(-1))}, {5, float32(math.Inf(1))}}
	want := []uint64{5, 9, 2, 3, 4, 1, 6}
	for k := 1; k <= len(input); k++ {
		heap := make([]Hit, 0, k)
		for _, h := range input {
			if len(heap) < k {
				heap = NaNLast.Push(heap, h)
			} else if NaNLast.Better(h, heap[0]) {
				NaNLast.ReplaceRoot(heap, h)
			}
		}
		got := NaNLast.DrainInto(nil, heap)
		if len(got) != k {
			t.Fatalf("top %d has %d hits", k, len(got))
		}
		for i, hit := range got {
			if hit.DocID != want[i] {
				t.Fatalf("top %d at %d = %d, want %d", k, i, hit.DocID, want[i])
			}
		}
	}
}

func TestHitHeapZeroAlloc(t *testing.T) {
	var buf, dst [32]Hit
	for _, order := range []HitOrder{FloatOrder, NaNLast} {
		if got := testing.AllocsPerRun(1000, func() {
			heap := buf[:0]
			for i := range buf {
				heap = order.Push(heap, Hit{uint64(i), float32(i)})
			}
			order.ReplaceRoot(heap, Hit{42, 42})
			out := order.DrainInto(dst[:0], heap)
			if &out[0] != &dst[0] || out[0].DocID != 42 || out[len(out)-1].DocID != 1 {
				t.Fatal("unexpected output or storage")
			}
		}); got != 0 {
			t.Fatalf("heap allocated %v times", got)
		}
	}
}
