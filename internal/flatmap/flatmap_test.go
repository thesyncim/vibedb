package flatmap

import (
	"math/rand/v2"
	"slices"
	"testing"
)

type customID uint64

func TestTableBasicAndZeroKey(t *testing.T) {
	var tbl Table[int64, string]
	if tbl.Len() != 0 || tbl.Cap() != 0 {
		t.Fatalf("zero Table = (%d, %d), want (0, 0)", tbl.Len(), tbl.Cap())
	}
	if _, ok := tbl.Get(0); ok {
		t.Fatal("Get(0) on empty table succeeded")
	}
	if tbl.Has(42) {
		t.Fatal("Has(42) on empty table succeeded")
	}
	if tbl.Delete(0) {
		t.Fatal("Delete(0) on empty table succeeded")
	}

	keys := []int64{0, -1, -1 << 62, 1, 42, 1 << 62}
	for _, k := range keys {
		tbl.Set(k, "v")
	}
	if tbl.Len() != len(keys) {
		t.Fatalf("Len() = %d, want %d", tbl.Len(), len(keys))
	}
	for _, k := range keys {
		v, ok := tbl.Get(k)
		if !ok || v != "v" {
			t.Fatalf("Get(%d) = (%q, %v), want (\"v\", true)", k, v, ok)
		}
		if !tbl.Has(k) {
			t.Fatalf("Has(%d) = false, want true", k)
		}
	}

	// PutIfAbsent keeps existing value and inserts absent value.
	if v, inserted := tbl.PutIfAbsent(0, "new"); inserted || v != "v" {
		t.Fatalf("PutIfAbsent(0) = (%q, %v), want (\"v\", false)", v, inserted)
	}
	if v, inserted := tbl.PutIfAbsent(-99, "added"); !inserted || v != "added" {
		t.Fatalf("PutIfAbsent(-99) = (%q, %v), want (\"added\", true)", v, inserted)
	}

	// SlotAt must cover every live entry including key 0.
	seen := make(map[int64]string, tbl.Len())
	for i := range tbl.Cap() {
		if k, v, ok := tbl.SlotAt(i); ok {
			seen[k] = v
		}
	}
	if len(seen) != tbl.Len() {
		t.Fatalf("SlotAt visited %d entries, want %d", len(seen), tbl.Len())
	}
	if seen[0] != "v" || seen[-99] != "added" {
		t.Fatalf("SlotAt missing entries: %+v", seen)
	}
	if _, _, ok := tbl.SlotAt(-1); ok {
		t.Fatal("SlotAt(-1) succeeded")
	}
	if _, _, ok := tbl.SlotAt(tbl.Cap()); ok {
		t.Fatal("SlotAt(Cap) succeeded")
	}

	// Range full and early exit.
	count := 0
	tbl.Range(func(k int64, v string) bool {
		count++
		return true
	})
	if count != tbl.Len() {
		t.Fatalf("Range visited %d, want %d", count, tbl.Len())
	}
	stopped := 0
	tbl.Range(func(k int64, v string) bool {
		stopped++
		return stopped < 2
	})
	if stopped != 2 {
		t.Fatalf("Range early stop visited %d, want 2", stopped)
	}

	// Reset retains capacity; Clear drops it.
	prevCap := tbl.Cap()
	tbl.Reset()
	if tbl.Len() != 0 || tbl.Cap() != prevCap {
		t.Fatalf("after Reset: len=%d cap=%d, want 0/%d", tbl.Len(), tbl.Cap(), prevCap)
	}
	tbl.Clear()
	if tbl.Len() != 0 || tbl.Cap() != 0 {
		t.Fatalf("after Clear: len=%d cap=%d, want 0/0", tbl.Len(), tbl.Cap())
	}
}

func TestTableDefinedKeyType(t *testing.T) {
	tbl := NewTable[customID, uint32](12)
	if tbl.Cap() != 16 {
		t.Fatalf("Cap() = %d, want 16", tbl.Cap())
	}
	for i := range customID(12) {
		tbl.Set(i, uint32(i*10))
	}
	if tbl.Cap() != 16 {
		t.Fatalf("unexpected resize: Cap() = %d, want 16", tbl.Cap())
	}
	// Updating an existing key at maxLoad must not trigger resize.
	tbl.Set(0, 999)
	tbl.PutIfAbsent(5, 777)
	if tbl.Cap() != 16 {
		t.Fatalf("update at maxLoad resized: Cap() = %d, want 16", tbl.Cap())
	}
	if v, ok := tbl.Get(0); !ok || v != 999 {
		t.Fatalf("Get(0) = (%d, %v), want (999, true)", v, ok)
	}
	if v, ok := tbl.Get(5); !ok || v != 50 {
		t.Fatalf("Get(5) = (%d, %v), want (50, true)", v, ok)
	}
}

func TestTableBackwardShiftWrapAround(t *testing.T) {
	tbl := NewTable[uint64, uint64](8)
	mask := tbl.mask
	// Pick 5 distinct keys whose home slot is the last slot (mask) so linear
	// probing wraps around from mask -> 0 -> 1 -> 2 -> 3.
	var wrapped []uint64
	for cand := uint64(1); len(wrapped) < 5; cand++ {
		if hashKey(cand)&mask == mask {
			wrapped = append(wrapped, cand)
		}
	}
	for i, k := range wrapped {
		tbl.Set(k, uint64(i+100))
	}
	// Also place a key whose natural home is slot 1 so shifting must skip it.
	var blocker uint64
	for cand := uint64(1); ; cand++ {
		if hashKey(cand)&mask == 1 {
			blocker = cand
			break
		}
	}
	// Delete wrapped[0] (at mask) and wrapped[2] (at 1) in sequence and verify
	// all remaining wrapped keys stay reachable.
	if !tbl.Delete(wrapped[0]) {
		t.Fatal("Delete(wrapped[0]) failed")
	}
	if tbl.Delete(blocker) {
		t.Fatal("Delete(absent blocker) succeeded")
	}
	for i := 1; i < len(wrapped); i++ {
		if v, ok := tbl.Get(wrapped[i]); !ok || v != uint64(i+100) {
			t.Fatalf("after wrap delete, Get(wrapped[%d]) = (%d, %v)", i, v, ok)
		}
	}
	if !tbl.Delete(wrapped[2]) {
		t.Fatal("Delete(wrapped[2]) failed")
	}
	for _, idx := range []int{1, 3, 4} {
		if v, ok := tbl.Get(wrapped[idx]); !ok || v != uint64(idx+100) {
			t.Fatalf("after second wrap delete, Get(wrapped[%d]) = (%d, %v)", idx, v, ok)
		}
	}
}

func TestSetBackwardShiftWrapAround(t *testing.T) {
	s := NewSet[uint64](8)
	mask := s.mask
	var wrapped []uint64
	for cand := uint64(1); len(wrapped) < 5; cand++ {
		if hashKey(cand)&mask == mask {
			wrapped = append(wrapped, cand)
		}
	}
	for _, k := range wrapped {
		if !s.Add(k) {
			t.Fatalf("Add(%d) returned false", k)
		}
	}
	if !s.Delete(wrapped[0]) {
		t.Fatal("Delete(wrapped[0]) failed")
	}
	for i := 1; i < len(wrapped); i++ {
		if !s.Has(wrapped[i]) {
			t.Fatalf("Has(wrapped[%d]) = false after wrap delete", i)
		}
	}
	if !s.Delete(wrapped[2]) {
		t.Fatal("Delete(wrapped[2]) failed")
	}
	for _, idx := range []int{1, 3, 4} {
		if !s.Has(wrapped[idx]) {
			t.Fatalf("Has(wrapped[%d]) = false after second wrap delete", idx)
		}
	}
}

func TestTableDifferentialVsGoMap(t *testing.T) {
	t.Run("int32", func(t *testing.T) { runTableDiff[int32](t, 1) })
	t.Run("uint32", func(t *testing.T) { runTableDiff[uint32](t, 2) })
	t.Run("int64", func(t *testing.T) { runTableDiff[int64](t, 3) })
	t.Run("uint64", func(t *testing.T) { runTableDiff[uint64](t, 4) })
}

func runTableDiff[K IntKey](t *testing.T, seed uint64) {
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b9))
	tbl := NewTable[K, uint64](0)
	ref := make(map[K]uint64)

	nextKey := func() K {
		switch rng.IntN(6) {
		case 0:
			return 0
		case 1:
			return K(rng.IntN(32) - 16)
		case 2:
			return K(rng.IntN(256) - 128)
		default:
			return K(rng.IntN(1024))
		}
	}

	for step := range 20_000 {
		k := nextKey()
		op := rng.IntN(100)
		switch {
		case op < 35:
			v := uint64(step + 1)
			tbl.Set(k, v)
			ref[k] = v
		case op < 55:
			v := uint64(step + 1)
			gotV, gotIns := tbl.PutIfAbsent(k, v)
			wantV, exists := ref[k]
			if exists {
				if gotIns || gotV != wantV {
					t.Fatalf("step %d PutIfAbsent(%v) = (%d,%v), want (%d,false)", step, k, gotV, gotIns, wantV)
				}
			} else {
				ref[k] = v
				if !gotIns || gotV != v {
					t.Fatalf("step %d PutIfAbsent(%v) = (%d,%v), want (%d,true)", step, k, gotV, gotIns, v)
				}
			}
		case op < 80:
			got := tbl.Delete(k)
			_, want := ref[k]
			delete(ref, k)
			if got != want {
				t.Fatalf("step %d Delete(%v) = %v, want %v", step, k, got, want)
			}
		case op < 97:
			gotV, gotOK := tbl.Get(k)
			wantV, wantOK := ref[k]
			if gotOK != wantOK || gotV != wantV {
				t.Fatalf("step %d Get(%v) = (%d,%v), want (%d,%v)", step, k, gotV, gotOK, wantV, wantOK)
			}
		case op == 97:
			tbl.Reset()
			clear(ref)
		case op == 98:
			tbl.Reserve(rng.IntN(300))
		default:
			tbl.Clear()
			clear(ref)
		}

		if tbl.Len() != len(ref) {
			t.Fatalf("step %d Len() = %d, want %d", step, tbl.Len(), len(ref))
		}
		if step%200 == 0 {
			checkTableMatches(t, tbl, ref)
		}
	}
	checkTableMatches(t, tbl, ref)
}

func checkTableMatches[K IntKey](t *testing.T, tbl *Table[K, uint64], ref map[K]uint64) {
	t.Helper()
	if tbl.Len() != len(ref) {
		t.Fatalf("Len() = %d, want %d", tbl.Len(), len(ref))
	}
	seen := make(map[K]uint64, len(ref))
	tbl.Range(func(k K, v uint64) bool {
		if want, ok := ref[k]; !ok || want != v {
			t.Fatalf("Range entry (%v,%d) mismatch with ref (%d,%v)", k, v, want, ok)
		}
		seen[k] = v
		return true
	})
	if len(seen) != len(ref) {
		t.Fatalf("Range saw %d, want %d", len(seen), len(ref))
	}
	slotCount := 0
	for i := range tbl.Cap() {
		if k, v, ok := tbl.SlotAt(i); ok {
			if want, exists := ref[k]; !exists || want != v {
				t.Fatalf("SlotAt(%d) = (%v,%d) mismatch with ref (%d,%v)", i, k, v, want, exists)
			}
			slotCount++
		}
	}
	if slotCount != len(ref) {
		t.Fatalf("SlotAt saw %d, want %d", slotCount, len(ref))
	}
}

func TestSetDifferentialVsGoMap(t *testing.T) {
	rng := rand.New(rand.NewPCG(77, 99))
	s := NewSet[int64](0)
	ref := make(map[int64]struct{})

	for step := range 20_000 {
		var k int64
		switch rng.IntN(5) {
		case 0:
			k = 0
		case 1:
			k = int64(rng.IntN(32) - 16)
		default:
			k = int64(rng.IntN(512) - 256)
		}
		op := rng.IntN(100)
		switch {
		case op < 45:
			got := s.Add(k)
			_, exists := ref[k]
			ref[k] = struct{}{}
			if got == exists {
				t.Fatalf("step %d Add(%d) = %v, existed=%v", step, k, got, exists)
			}
		case op < 80:
			got := s.Delete(k)
			_, exists := ref[k]
			delete(ref, k)
			if got != exists {
				t.Fatalf("step %d Delete(%d) = %v, existed=%v", step, k, got, exists)
			}
		case op < 97:
			got := s.Has(k)
			_, exists := ref[k]
			if got != exists {
				t.Fatalf("step %d Has(%d) = %v, want %v", step, k, got, exists)
			}
		case op == 97:
			s.Reset()
			clear(ref)
		case op == 98:
			s.Reserve(rng.IntN(256))
		default:
			s.Clear()
			clear(ref)
		}
		if s.Len() != len(ref) {
			t.Fatalf("step %d Len() = %d, want %d", step, s.Len(), len(ref))
		}
	}
	got := s.AppendTo(nil)
	slices.Sort(got)
	want := make([]int64, 0, len(ref))
	for k := range ref {
		want = append(want, k)
	}
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("AppendTo mismatch: got %v want %v", got, want)
	}
}

func TestSmallSetSpillAndDifferential(t *testing.T) {
	var ss SmallSet[int64]
	// Insert 8 distinct keys including 0 and negative.
	initial := []int64{0, -1, 1, -2, 2, -3, 3, 4}
	for _, k := range initial {
		if !ss.Add(k) {
			t.Fatalf("Add(%d) returned false", k)
		}
	}
	if ss.spilled || ss.Len() != 8 {
		t.Fatalf("at 8 items: spilled=%v len=%d, want false/8", ss.spilled, ss.Len())
	}
	if ss.Add(0) || ss.Add(4) {
		t.Fatal("duplicate Add succeeded before spill")
	}
	// 9th triggers spill seamlessly while preserving all 8 items.
	if !ss.Add(99) {
		t.Fatal("9th Add(99) failed")
	}
	if !ss.spilled || ss.Len() != 9 {
		t.Fatalf("at 9 items: spilled=%v len=%d, want true/9", ss.spilled, ss.Len())
	}
	for _, k := range append(slices.Clone(initial), 99) {
		if !ss.Has(k) {
			t.Fatalf("Has(%d) = false after spill", k)
		}
	}
	// Delete all down to 0 while spilled.
	for _, k := range append(slices.Clone(initial), 99) {
		if !ss.Delete(k) {
			t.Fatalf("Delete(%d) = false while spilled", k)
		}
	}
	if ss.Len() != 0 {
		t.Fatalf("Len() = %d after deleting all, want 0", ss.Len())
	}
	// Reset returns to inline mode while keeping warm big Set capacity.
	ss.Reset()
	if ss.spilled || ss.Len() != 0 {
		t.Fatalf("after Reset: spilled=%v len=%d, want false/0", ss.spilled, ss.Len())
	}
	// Differential test against Go map across inline and spilled regimes.
	rng := rand.New(rand.NewPCG(123, 456))
	ref := make(map[int64]struct{})
	for step := range 5_000 {
		k := int64(rng.IntN(24) - 8)
		op := rng.IntN(100)
		switch {
		case op < 45:
			got := ss.Add(k)
			_, exists := ref[k]
			ref[k] = struct{}{}
			if got == exists {
				t.Fatalf("step %d Add(%d) = %v, existed=%v", step, k, got, exists)
			}
		case op < 85:
			got := ss.Delete(k)
			_, exists := ref[k]
			delete(ref, k)
			if got != exists {
				t.Fatalf("step %d Delete(%d) = %v, existed=%v", step, k, got, exists)
			}
		case op < 97:
			got := ss.Has(k)
			_, exists := ref[k]
			if got != exists {
				t.Fatalf("step %d Has(%d) = %v, want %v", step, k, got, exists)
			}
		default:
			ss.Reset()
			clear(ref)
		}
		if ss.Len() != len(ref) {
			t.Fatalf("step %d Len() = %d, want %d", step, ss.Len(), len(ref))
		}
	}
	got := ss.AppendTo(nil)
	slices.Sort(got)
	want := make([]int64, 0, len(ref))
	for k := range ref {
		want = append(want, k)
	}
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("AppendTo mismatch: got %v want %v", got, want)
	}
}

func TestZeroAllocsSteadyState(t *testing.T) {
	t.Run("Table", func(t *testing.T) {
		tbl := NewTable[uint64, uint64](128)
		allocs := testing.AllocsPerRun(200, func() {
			tbl.Reset()
			for i := range uint64(64) {
				tbl.Set(i, i*3)
			}
			for i := range uint64(64) {
				v, ok := tbl.Get(i)
				if !ok || v != i*3 {
					t.Fatalf("Get(%d) = (%d, %v)", i, v, ok)
				}
			}
			for i := range uint64(32) {
				tbl.Delete(i)
			}
		})
		if allocs != 0 {
			t.Fatalf("Table steady-state allocs = %v, want 0", allocs)
		}
	})

	t.Run("Set", func(t *testing.T) {
		s := NewSet[uint64](128)
		allocs := testing.AllocsPerRun(200, func() {
			s.Reset()
			for i := range uint64(64) {
				s.Add(i)
			}
			for i := range uint64(64) {
				if !s.Has(i) {
					t.Fatalf("Has(%d) = false", i)
				}
			}
			for i := range uint64(32) {
				s.Delete(i)
			}
		})
		if allocs != 0 {
			t.Fatalf("Set steady-state allocs = %v, want 0", allocs)
		}
	})

	t.Run("SmallSetInline", func(t *testing.T) {
		var ss SmallSet[uint64]
		allocs := testing.AllocsPerRun(500, func() {
			ss.Reset()
			for i := range uint64(8) {
				ss.Add(i)
			}
			for i := range uint64(8) {
				if !ss.Has(i) {
					t.Fatalf("Has(%d) = false", i)
				}
			}
			ss.Delete(3)
		})
		if allocs != 0 {
			t.Fatalf("SmallSet inline allocs = %v, want 0", allocs)
		}
	})

	t.Run("SmallSetWarmSpill", func(t *testing.T) {
		var ss SmallSet[uint64]
		for i := range uint64(12) {
			ss.Add(i)
		}
		ss.Reset()
		allocs := testing.AllocsPerRun(500, func() {
			ss.Reset()
			for i := range uint64(12) {
				ss.Add(i)
			}
			if !ss.Has(11) {
				t.Fatal("Has(11) = false")
			}
		})
		if allocs != 0 {
			t.Fatalf("SmallSet warm spill allocs = %v, want 0", allocs)
		}
	})
}

func TestTablePutGetPtrDeleteGetCloneAndSetRange(t *testing.T) {
	var tbl Table[uint64, int]
	if tbl.GetPtr(0) != nil {
		t.Fatal("empty GetPtr(0) != nil")
	}
	if _, rep := tbl.Put(0, 10); rep {
		t.Fatal("first Put(0) reported replace")
	}
	if prev, rep := tbl.Put(0, 20); !rep || prev != 10 {
		t.Fatalf("second Put(0) = (%d, %v), want (10, true)", prev, rep)
	}
	ptr := tbl.GetPtr(0)
	if ptr == nil || *ptr != 20 {
		t.Fatalf("GetPtr(0) = %v, want 20", ptr)
	}
	*ptr = 30
	if v, ok := tbl.Get(0); !ok || v != 30 {
		t.Fatalf("Get(0) after GetPtr mutation = (%d, %v), want (30, true)", v, ok)
	}
	for i := uint64(1); i < 64; i++ {
		tbl.Put(i, int(i*2))
	}
	cp := tbl.Clone()
	if prev, del := tbl.DeleteGet(0); !del || prev != 30 {
		t.Fatalf("DeleteGet(0) = (%d, %v), want (30, true)", prev, del)
	}
	if _, del := tbl.DeleteGet(0); del {
		t.Fatal("second DeleteGet(0) reported deleted")
	}
	if v, ok := cp.Get(0); !ok || v != 30 {
		t.Fatalf("Clone mutated: Get(0) = (%d, %v), want (30, true)", v, ok)
	}
	// Sparse clone compacts backing slices.
	for i := uint64(1); i < 60; i++ {
		tbl.Delete(i)
	}
	sparse := tbl.Clone()
	if sparse.Len() != tbl.Len() || sparse.Cap() >= tbl.Cap() {
		t.Fatalf("sparse Clone len=%d/%d cap=%d/%d", sparse.Len(), tbl.Len(), sparse.Cap(), tbl.Cap())
	}

	var s Set[uint32]
	s.Add(0)
	s.Add(7)
	s.Add(42)
	var seen []uint32
	s.Range(func(k uint32) bool {
		seen = append(seen, k)
		return true
	})
	slices.Sort(seen)
	if !slices.Equal(seen, []uint32{0, 7, 42}) {
		t.Fatalf("Set.Range = %v, want [0 7 42]", seen)
	}
	stopped := 0
	s.Range(func(uint32) bool {
		stopped++
		return false
	})
	if stopped != 1 {
		t.Fatalf("Set.Range early stop called %d times, want 1", stopped)
	}
}
