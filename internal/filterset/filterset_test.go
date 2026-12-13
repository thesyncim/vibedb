package filterset

import (
	"math/rand"
	"testing"
)

func TestFilterSetBasicAndBoundaries(t *testing.T) {
	// Nil safety.
	var nilFS *FilterSet
	if nilFS.Has(0) || nilFS.HasUint64(0) || nilFS.Popcount() != 0 || !nilFS.IsEmpty() || nilFS.MaxOrd() != 0 || nilFS.WordCount() != 0 || nilFS.Word(0) != 0 {
		t.Fatal("nil FilterSet read methods did not return empty defaults")
	}
	if _, ok := nilFS.NextSet(0); ok {
		t.Fatal("nil FilterSet NextSet must return false")
	}
	if nilFS.AnyInWordRange(0, 4) || nilFS.AnyInRange(0, 64) {
		t.Fatal("nil FilterSet range probes must return false")
	}

	// Non-multiple-of-64 boundary (130 ordinals -> 3 words, last word has 2 valid bits).
	fs := New(130)
	if fs.MaxOrd() != 130 || fs.WordCount() != 3 || fs.Popcount() != 0 || !fs.IsEmpty() {
		t.Fatalf("unexpected initial state: maxOrd=%d words=%d pop=%d", fs.MaxOrd(), fs.WordCount(), fs.Popcount())
	}

	if !fs.Set(0) || fs.Set(0) {
		t.Fatal("Set(0) idempotency failed")
	}
	if !fs.Set(63) || !fs.Set(64) || !fs.Set(129) {
		t.Fatal("boundary Set calls failed")
	}
	if fs.Set(130) || fs.Set(999) {
		t.Fatal("out-of-range Set must return false")
	}
	if fs.Popcount() != 4 {
		t.Fatalf("Popcount = %d, want 4", fs.Popcount())
	}
	if !fs.Has(0) || !fs.Has(63) || !fs.Has(64) || !fs.Has(129) || fs.Has(130) || fs.Has(1) {
		t.Fatal("Has boundary checks failed")
	}
	if !fs.HasUint64(129) || fs.HasUint64(130) || fs.HasUint64(1<<40) {
		t.Fatal("HasUint64 boundary checks failed")
	}

	// NextSet traversal.
	want := []uint32{0, 63, 64, 129}
	var got []uint32
	for cur := uint32(0); ; {
		ord, ok := fs.NextSet(cur)
		if !ok {
			break
		}
		got = append(got, ord)
		cur = ord + 1
	}
	if len(got) != len(want) {
		t.Fatalf("NextSet got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("NextSet[%d] = %d, want %d", i, got[i], want[i])
		}
	}

	// Clear and ClearAll.
	if !fs.Clear(63) || fs.Clear(63) || fs.Popcount() != 3 || fs.Has(63) {
		t.Fatal("Clear(63) failed")
	}
	fs.ClearAll()
	if fs.Popcount() != 0 || !fs.IsEmpty() || fs.Has(0) || fs.Has(129) {
		t.Fatal("ClearAll failed")
	}

	// SetAll masks trailing bits beyond maxOrd.
	fs.SetAll()
	if fs.Popcount() != 130 {
		t.Fatalf("SetAll popcount = %d, want 130", fs.Popcount())
	}
	if fs.Word(2) != 0x3 {
		t.Fatalf("trailing word = 0x%x, want 0x3", fs.Word(2))
	}
	if fs.Recount() != 130 {
		t.Fatalf("Recount = %d, want 130", fs.Recount())
	}

	// FromWords masks dirty trailing bits.
	dirty := FromWords(130, []uint64{^uint64(0), ^uint64(0), ^uint64(0)})
	if dirty.Popcount() != 130 || dirty.Word(2) != 0x3 {
		t.Fatalf("FromWords did not mask trailing bits: pop=%d w2=0x%x", dirty.Popcount(), dirty.Word(2))
	}
}

func TestFilterSetRangesAndBitwiseOps(t *testing.T) {
	a := New(500)
	a.SetRange(10, 15)   // single word
	a.SetRange(60, 200)  // multi word
	a.SetRange(490, 600) // clamped to 500
	wantA := (15 - 10) + (200 - 60) + (500 - 490)
	if a.Popcount() != wantA {
		t.Fatalf("SetRange popcount = %d, want %d", a.Popcount(), wantA)
	}
	if a.Recount() != wantA {
		t.Fatalf("SetRange Recount = %d, want %d", a.Recount(), wantA)
	}

	a.ClearRange(70, 140)
	wantA -= (140 - 70)
	if a.Popcount() != wantA || a.Recount() != wantA {
		t.Fatalf("ClearRange popcount = %d, want %d", a.Popcount(), wantA)
	}
	if a.AnyInRange(70, 140) {
		t.Fatal("AnyInRange must be false over cleared span")
	}
	if !a.AnyInRange(69, 71) || !a.AnyInRange(139, 141) {
		t.Fatal("AnyInRange must be true on boundary edges")
	}
	if a.AnyInWordRange(4, 7) {
		t.Fatal("AnyInWordRange(4, 7) must be false on empty words")
	}
	if !a.AnyInWordRange(7, 8) {
		t.Fatal("AnyInWordRange(7, 8) must be true on word covering 490..499")
	}

	// Randomized oracle check for AndInto, OrInto, AndNotInto, AndNotWordsInto, AppendLiveOrdinals.
	rng := rand.New(rand.NewSource(42))
	const N = 4096 + 37
	setA := make([]bool, N)
	setB := make([]bool, N)
	del := make([]uint64, WordLen(N))
	fa := New(N)
	fb := New(N)
	for i := 0; i < N; i++ {
		if rng.Intn(5) == 0 {
			setA[i] = true
			fa.Set(uint32(i))
		}
		if rng.Intn(3) == 0 {
			setB[i] = true
			fb.Set(uint32(i))
		}
		if rng.Intn(7) == 0 {
			del[i>>6] |= 1 << (uint(i) & 63)
		}
	}

	dst := New(N)
	AndInto(dst, fa, fb)
	for i := 0; i < N; i++ {
		if dst.Has(uint32(i)) != (setA[i] && setB[i]) {
			t.Fatalf("AndInto mismatch at %d", i)
		}
	}
	if dst.Popcount() != dst.Recount() {
		t.Fatalf("AndInto popcount mismatch")
	}

	// Aliasing dst == a.
	aAlias := fa.Clone()
	AndInto(aAlias, aAlias, fb)
	if !aAlias.Equal(dst) {
		t.Fatal("AndInto in-place aliasing mismatch")
	}

	OrInto(dst, fa, fb)
	for i := 0; i < N; i++ {
		if dst.Has(uint32(i)) != (setA[i] || setB[i]) {
			t.Fatalf("OrInto mismatch at %d", i)
		}
	}

	AndNotInto(dst, fa, fb)
	for i := 0; i < N; i++ {
		if dst.Has(uint32(i)) != (setA[i] && !setB[i]) {
			t.Fatalf("AndNotInto mismatch at %d", i)
		}
	}

	AndNotWordsInto(dst, fa, del)
	live := fa.AppendLiveOrdinals(del, N, nil)
	if len(live) != dst.Popcount() {
		t.Fatalf("AppendLiveOrdinals len=%d != AndNotWordsInto pop=%d", len(live), dst.Popcount())
	}
	for _, ord := range live {
		if !dst.Has(ord) {
			t.Fatalf("AppendLiveOrdinals returned %d not in AndNotWordsInto", ord)
		}
	}

	// Large Tier-A scale check (1.95M docs -> ~244 KB).
	const tierA = 1_950_000
	big := New(tierA)
	bytesFootprint := big.WordCount() * 8
	if bytesFootprint > 256*1024 {
		t.Fatalf("1.95M FilterSet footprint = %d bytes, want <= 256 KiB", bytesFootprint)
	}
	big.Set(1_949_999)
	if ord, ok := big.NextSet(0); !ok || ord != 1_949_999 {
		t.Fatalf("NextSet(0) on 1.95M bitset = (%d, %v), want (1949999, true)", ord, ok)
	}
}
