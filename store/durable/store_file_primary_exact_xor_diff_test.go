package durable

import (
	"bytes"
	"fmt"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func unionSortedExactDiffTermRefs(
	scratch []uint32,
	finalContrib, baseContrib exactBucketIndexContribution,
) []uint32 {
	union := slices.Grow(scratch[:0], len(finalContrib.masks)+len(baseContrib.masks))
	for i := range finalContrib.masks {
		union = append(union, uint32(i))
	}
	for i := range baseContrib.masks {
		termBytes := baseContrib.termBytes(uint16(i))
		h := exactContribHash(termBytes)
		if i < len(baseContrib.hashes) {
			h = baseContrib.hashes[i]
		}
		if _, ok := finalContrib.lookupIDHash(termBytes, h); !ok {
			union = append(union, (1<<16)|uint32(i))
		}
	}
	refBytes := func(ref uint32) []byte {
		if ref&(1<<16) == 0 {
			return finalContrib.termBytes(uint16(ref))
		}
		return baseContrib.termBytes(uint16(ref))
	}
	slices.SortFunc(union, func(a, b uint32) int {
		return bytes.Compare(refBytes(a), refBytes(b))
	})
	return union
}

func TestExactContributionXORDiffParityAndLargeSeenSet(t *testing.T) {
	// Exercise >256 terms to cover the heap-backed seenBase branch alongside
	// the stack [4]uint64 path, plus unchanged, updated, removed, and added terms.
	const baseCount = 300
	var base, final exactBucketIndexContribution
	for i := range baseCount {
		term := fmt.Appendf(nil, "term-%04d", i)
		id := base.intern(term, baseCount, i+1)
		base.masks[id][i&3] = uint64(1) << uint(i&63)
	}
	wantTermRecords := 0
	wantTerms := baseCount
	wantTermBytes := 0
	for i := range baseCount {
		term := fmt.Appendf(nil, "term-%04d", i)
		wantTermBytes += len(term)
	}
	// Keep 0..199 unchanged, mutate 200..249 across quadrants, drop 250..299.
	for i := range 250 {
		term := fmt.Appendf(nil, "term-%04d", i)
		id := final.intern(term, 290, i+1)
		final.masks[id][i&3] = uint64(1) << uint(i&63)
		if i >= 200 {
			final.masks[id][(i+1)&3] |= uint64(1) << uint((i+7)&63)
			wantTermRecords++
		}
	}
	wantTermRecords += 50 // dropped 250..299
	// Add 40 new terms touching 2 quadrants each.
	for i := range 40 {
		term := fmt.Appendf(nil, "new-%04d", i)
		id := final.intern(term, 290, 250+i+1)
		final.masks[id][0] = uint64(1) << uint(i&63)
		final.masks[id][2] = uint64(1) << uint((i+3)&63)
		wantTerms++
		wantTermBytes += len(term)
		wantTermRecords += 2
	}

	baseLive := [4]uint64{0x0f, 0x0f, 0x0f, 0x0f}
	finalLive := [4]uint64{0x0f, 0x1f, 0x0f, 0x07}
	cost := countExactContributionDiff(
		baseLive, finalLive,
		[]exactBucketIndexContribution{base},
		[]exactBucketIndexContribution{final},
	)
	if cost.tiles != 4 || cost.tileRecords != 2 {
		t.Fatalf("tiles=%d tileRecords=%d, want 4, 2", cost.tiles, cost.tileRecords)
	}
	if cost.terms != wantTerms || cost.termRecords != wantTermRecords || cost.termBytes != wantTermBytes {
		t.Fatalf("cost=%+v, want terms=%d termRecords=%d termBytes=%d",
			cost, wantTerms, wantTermRecords, wantTermBytes)
	}

	// Verify unionSortedExactDiffTermRefs for both len(base)>len(final) and len(base)<=len(final).
	for _, tc := range []struct {
		name string
		f, b exactBucketIndexContribution
	}{
		{name: "baseLarger", f: final, b: base},
		{name: "finalLarger", f: base, b: final},
	} {
		union := unionSortedExactDiffTermRefs(nil, tc.f, tc.b)
		if len(union) != wantTerms {
			t.Fatalf("%s: union len=%d want %d", tc.name, len(union), wantTerms)
		}
		get := func(ref uint32) []byte {
			if ref&(1<<16) == 0 {
				return tc.f.termBytes(uint16(ref))
			}
			return tc.b.termBytes(uint16(ref))
		}
		for i := 1; i < len(union); i++ {
			if bytes.Compare(get(union[i-1]), get(union[i])) >= 0 {
				t.Fatalf("%s: union not strictly sorted at %d", tc.name, i)
			}
		}
	}
}

func TestStructuralPostingScratchMultiIndexRetention(t *testing.T) {
	for _, nIndexes := range []int{1, 4, 8} {
		w := new(structuralPostingScratch)
		by := w.take(nIndexes)
		for i := range by {
			by[i].intern([]byte("alpha"), 8, 1)
		}
		if !w.put(by) {
			t.Fatalf("nIndexes=%d: expected workspace to be retained", nIndexes)
		}
		got := alloctest.PerRun(100, func() {
			reused := w.take(nIndexes)
			if len(reused) != nIndexes {
				t.Fatalf("len=%d want %d", len(reused), nIndexes)
			}
			if !w.put(reused) {
				t.Fatalf("nIndexes=%d: expected warm put to succeed", nIndexes)
			}
		})
		if got != 0 {
			t.Fatalf("nIndexes=%d: warm take/put allocs=%v want 0", nIndexes, got)
		}
	}
}

func TestEmitPrimaryExactTermDeltaSkipsNoOpAndRespectsRebase(t *testing.T) {
	var tbl Table
	e := newPrimaryExactEpoch(1)
	e.ensureOverlayLocked()
	prepared := primaryExactPrepared{active: true, gen: 1}
	term := []byte("region:us-east-1")
	route := storeio.IndexTermRouteHash(tbl.storeID, term)
	chainHash := primaryExactTermChainHash(route, 0)
	const tileID = uint32(4)
	bit := uint64(1) << 3

	// Removing an absent bit must emit zero records and allocate nothing.
	ok, err := tbl.emitPrimaryExactTermDelta(e, &prepared, 0, route, chainHash, term, tileID, 0, 1, bit, false)
	if err != nil || !ok || prepared.termRecordsAdded != 0 {
		t.Fatalf("remove absent: ok=%v err=%v added=%d", ok, err, prepared.termRecordsAdded)
	}

	// Adding sets the bit once; adding the same bit again is a no-op.
	ok, err = tbl.emitPrimaryExactTermDelta(e, &prepared, 0, route, chainHash, term, tileID, 0, 1, bit, true)
	if err != nil || !ok || prepared.termRecordsAdded != 1 {
		t.Fatalf("first add: ok=%v err=%v added=%d", ok, err, prepared.termRecordsAdded)
	}
	ok, err = tbl.emitPrimaryExactTermDelta(e, &prepared, 0, route, chainHash, term, tileID, 0, 2, bit, true)
	if err != nil || !ok || prepared.termRecordsAdded != 1 {
		t.Fatalf("duplicate add: ok=%v err=%v added=%d", ok, err, prepared.termRecordsAdded)
	}

	// With rebase floor above generation 1, the older record reads as 0:
	// removing it is a no-op, and adding emits a new record at generation 5.
	ok, err = tbl.emitPrimaryExactTermDelta(e, &prepared, 0, route, chainHash, term, tileID, 4, 5, bit, false)
	if err != nil || !ok || prepared.termRecordsAdded != 1 {
		t.Fatalf("remove voided by rebase: ok=%v err=%v added=%d", ok, err, prepared.termRecordsAdded)
	}
	ok, err = tbl.emitPrimaryExactTermDelta(e, &prepared, 0, route, chainHash, term, tileID, 4, 5, bit, true)
	if err != nil || !ok || prepared.termRecordsAdded != 2 {
		t.Fatalf("add after rebase: ok=%v err=%v added=%d", ok, err, prepared.termRecordsAdded)
	}
}

func TestRetainExactPacksRespectsByteBudget(t *testing.T) {
	a := storeio.PageRef{Kind: storeio.PagePrimaryExactPack, Length: 4096, LogicalID: 1}
	b := storeio.PageRef{Kind: storeio.PagePrimaryExactPack, Length: 4096, LogicalID: 2}
	c := storeio.PageRef{Kind: storeio.PagePrimaryExactPack, Length: 4096, LogicalID: 3}
	// Dirty leaf gives budget = 100 + 8 = 108 bytes. Each pack has 60 + 8 = 68 bytes live,
	// so only the first pack fits in the budget; b and c must remain carried.
	leaves := []primaryExactLeaf{
		{ref: a, member: 0, encoded: make([]byte, 60)},
		{ref: b, member: 0, encoded: make([]byte, 60)},
		{ref: c, member: 0, encoded: make([]byte, 60)},
		{encoded: make([]byte, 100)},
	}
	live := make(map[storeio.PageRef]int)
	retainExactPacks(leaves, live)
	if leaves[0].ref != (storeio.PageRef{}) {
		t.Fatalf("expected pack a to be rewritten")
	}
	if leaves[1].ref != b || leaves[2].ref != c {
		t.Fatalf("budget overrun: b=%v c=%v", leaves[1].ref, leaves[2].ref)
	}
	if _, deleted := live[a]; deleted {
		t.Fatalf("rewritten pack a stayed in live map")
	}
	if len(live) != 2 || live[b] != 68 || live[c] != 68 {
		t.Fatalf("unexpected live map: %v", live)
	}
}
