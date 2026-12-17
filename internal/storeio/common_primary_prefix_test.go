package storeio

import (
	"errors"
	"fmt"
	"testing"
)

// Use the original candidate-by-candidate search as an independent oracle
// for the bit-mask search. Slot identity matters to persisted index postings.
func referenceLeafPlacement(seed [16]byte, rows []CommonPrimaryLeafRecord, limit int) (int, [CommonPrimaryLeafWideSlots]uint8) {
	var owners [CommonPrimaryLeafNormalSlots]int
	var slots [CommonPrimaryLeafWideSlots]uint8
	var seen [CommonPrimaryLeafNormalSlots]int
	var search func(int, int) bool
	search = func(i, epoch int) bool {
		h := commonPrimaryLeafHash(seed, rows[i].Key)
		for j := range 2 * commonPrimaryLeafGroupSize {
			slot := commonPrimaryLeafCandidate(h, j)
			if seen[slot] == epoch {
				continue
			}
			seen[slot] = epoch
			if owners[slot] == 0 || search(owners[slot]-1, epoch) {
				owners[slot] = i + 1
				slots[i] = slot
				return true
			}
		}
		return false
	}
	stash := CommonPrimaryLeafNormalSlots
	for i := range rows {
		if search(i, i+1) {
			continue
		}
		if stash == limit {
			return i, slots
		}
		slots[i] = uint8(stash)
		stash++
	}
	return len(rows), slots
}

func TestCommonPrimaryPrefixMatchesCandidateOrder(t *testing.T) {
	for trial := range 16 {
		seed := [16]byte{byte(trial + 1), 82, 41}
		var records [CommonPrimaryLeafWideSlots]CommonPrimaryLeafRecord
		for i := range records {
			key := fmt.Appendf(nil, "%08d", trial*1000+i)
			if trial%4 == 0 {
				// Force every key into the same two groups and overflow both stashes.
				for j := i; ; j += len(records) {
					key = fmt.Appendf(key[:0], "long-key-%08d", j)
					a, b := commonPrimaryLeafGroups(commonPrimaryLeafHash(seed, key))
					if a == 0 && b == 1 {
						break
					}
				}
			}
			records[i].Key = key
		}
		for _, class := range []CommonPrimaryLeafClass{CommonPrimaryLeafNarrow, CommonPrimaryLeafWide} {
			for _, size := range []int{1, 32, 191, 192, 193, class.slots()} {
				rows := records[:size]
				for i := range rows {
					rows[i].Slot = 239
				}
				want, slots := referenceLeafPlacement(seed, rows, class.slots())
				if want < size {
					full := ErrCommonPrimaryLeafFull
					if class == CommonPrimaryLeafNarrow {
						full = ErrCommonPrimaryLeafNeedsWide
					}
					if err := PlaceCommonPrimaryLeafRecords(class, seed, rows); !errors.Is(err, full) {
						t.Fatalf("expected full leaf, got %v", err)
					}
					for _, r := range rows {
						if r.Slot != 239 {
							t.Fatal("failed placement modified a slot")
						}
					}
				}
				got, err := placeCommonPrimaryPrefix(class, seed, rows, true)
				if err != nil || got != want {
					t.Fatalf("trial %d size %d got %d,%v want %d", trial, size, got, err, want)
				}
				for i := range got {
					if rows[i].Slot != slots[i] {
						t.Fatalf("trial %d row %d got slot %d want %d", trial, i, rows[i].Slot, slots[i])
					}
				}
			}
		}
	}
}

func TestUnifiedSplitPrefixWarmAllocations(t *testing.T) {
	records, _ := unifiedTestCorpus(CommonPrimaryLeafWideSlots)
	seed := unifiedTestStoreID()
	builder := NewUnifiedPrimaryLeafBuilder()
	if allocs := testing.AllocsPerRun(25, func() {
		if _, _, err := planUnifiedLeaf(builder, seed, records); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("warm planning allocated %g objects", allocs)
	}
}
