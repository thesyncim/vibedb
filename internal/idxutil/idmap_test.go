package idxutil

import (
	"math"
	"testing"
)

func TestTableCapacity(t *testing.T) {
	for _, n := range []int{0, 1, 8, 9, 12, 16, 25, 1000, 1 << 20, maxSlots / 2} {
		if got := IDCapacity(n); got < 2*n || got&(got-1) != 0 {
			t.Fatalf("IDCapacity(%d) = %d", n, got)
		}
		if got := FlatCapacity(n); got < n+n/4 || got&(got-1) != 0 {
			t.Fatalf("FlatCapacity(%d) = %d", n, got)
		}
	}
	if IDCapacity(math.MaxInt) != maxSlots || FlatCapacity(math.MaxInt) != maxSlots {
		t.Fatal("large capacity hints must saturate before rounding")
	}
}

func TestFlatMapWrappedCluster(t *testing.T) {
	var m FlatMap
	var keys [12]uint64
	// Fill the initial table to its growth threshold with one cluster
	// whose home slot is the last in the array.
	for k, n := uint64(0), 0; n < len(keys); k++ {
		if Mix64(k)&15 == 15 {
			keys[n] = k
			m.Set(k, uint32(n))
			n++
		}
	}
	if prev, ok := m.Set(keys[1], math.MaxUint32); !ok || prev != 1 || m.Bytes() != 16*16 {
		t.Fatalf("replacement (%d, %v) in %d bytes", prev, ok, m.Bytes())
	}
	for _, i := range []int{0, 6, 11} {
		if prev, ok := m.Delete(keys[i]); !ok || prev != uint32(i) {
			t.Fatalf("delete %d = (%d, %v)", i, prev, ok)
		}
	}
	for i, k := range keys {
		value, ok := m.Get(k)
		if i == 0 || i == 6 || i == 11 {
			if ok {
				t.Fatalf("deleted key %d is still present", k)
			}
			continue
		}
		want := uint32(i)
		if i == 1 {
			want = math.MaxUint32
		}
		if !ok || value != want {
			t.Fatalf("get %d = (%d, %v), want %d", k, value, ok, want)
		}
	}
}

func TestTableZeroAlloc(t *testing.T) {
	var ids IDMap
	var terms TermMap
	for i := uint32(0); i < 12; i++ {
		ids.Set(uint64(i), i)
		terms.Set(i, i)
	}
	size := len(terms.slots)
	if got := testing.AllocsPerRun(1000, func() {
		ids.Set(math.MaxUint64, math.MaxUint32)
		v, ok := ids.Get(math.MaxUint64)
		terms.Set(0, v-1)
		w, found := terms.Get(0)
		if !ok || !found || w != math.MaxUint32-1 {
			t.Fatal("missing entry")
		}
		ids.Delete(math.MaxUint64)
	}); got != 0 || len(terms.slots) != size {
		t.Fatalf("warm updates allocated %v times, capacity %d -> %d", got, size, len(terms.slots))
	}
}
