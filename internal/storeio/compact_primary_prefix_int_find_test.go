package storeio

import (
	"bytes"
	"fmt"
	"math/rand"
	"slices"
	"testing"
)

func compactPrefixIntFindStripe(t *testing.T, keys [][]byte) CompactPrimaryStripeView {
	t.Helper()
	records := make([]CommonPrimaryLeafRecord, len(keys))
	for row, key := range keys {
		records[row] = CommonPrimaryLeafRecord{
			Key:   key,
			Value: CommonPrimaryLeafValue{Inline: fmt.Appendf(nil, `{"r":%d}`, row)},
		}
	}
	storeID := unifiedTestStoreID()
	page, err := EncodeBestCompactPrimaryStripe(
		make([]byte, CommonPrimaryLeafMaxExtentBytes),
		CommonPrimaryLeafHeader{StoreID: storeID, Generation: 1, Bucket: 0},
		storeID, records, NewUnifiedPrimaryLeafBuilder(),
	)
	if err != nil {
		t.Fatal(err)
	}
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	view, err := OpenCompactPrimaryStripe(
		page, storeID, 0,
		PageRef{
			Offset: 4096, Length: uint32(len(page)), LogicalID: logicalID,
			Generation: 1, Kind: PagePrimaryLeaf,
		},
		1, unifiedTestBounds(),
	)
	if err != nil {
		t.Fatal(err)
	}
	return view
}

// TestCompactPrimaryFindKeyVariableWidthPrefixInt pins point lookup of keys
// whose integer component varies in width. Byte order sorts "k-13" before
// "k-2", so the stored integers are not ascending; a numeric binary search
// over them misses rows a scan still returns.
func TestCompactPrimaryFindKeyVariableWidthPrefixInt(t *testing.T) {
	variable := 0
	for _, ids := range [][]int{
		{13, 17, 2, 23, 28, 31, 4, 5, 7},
		{1, 10, 11, 12, 2, 3, 30, 4, 9},
		{100, 2, 30},
	} {
		keys := make([][]byte, 0, len(ids))
		for _, id := range ids {
			keys = append(keys, fmt.Appendf(nil, "@lost-%d\x00\x00", id))
		}
		slices.SortFunc(keys, bytes.Compare)
		view := compactPrefixIntFindStripe(t, keys)
		if view.key.kind == compactStreamPrefixInt && view.key.data[0]&3 == 0 {
			variable++
		}
		for row, key := range keys {
			if rank, found := view.FindKey(key); !found || rank != row {
				t.Errorf("ids %v key %q: FindKey = %d/%v, want %d/true", ids, key, rank, found, row)
			}
		}
		if _, found := view.FindKey([]byte("@lost-6\x00\x00")); found {
			t.Errorf("ids %v: FindKey found an absent key", ids)
		}
	}
	if variable == 0 {
		t.Fatal("no case produced a variable-width prefix-integer key stream")
	}
}

// TestCompactPrimaryFindKeyPrefixIntDifferential compares FindKey with the
// row order of random integer-keyed leaves: mixed and equal widths, suffixes
// that sort below, above and away from the digits, and leaves past one
// 64-row restart block.
func TestCompactPrimaryFindKeyPrefixIntDifferential(t *testing.T) {
	rng := rand.New(rand.NewSource(20261201))
	variable := 0
	for trial := range 400 {
		suffix := []string{"", "\x00\x00", "z", "-x"}[trial%4]
		limit := []int{40, 1000, 100000}[trial%3]
		rows := 1 + rng.Intn(180)
		taken := make(map[int]bool, rows)
		for len(taken) < min(rows, limit) {
			taken[rng.Intn(limit)] = true
		}
		keys := make([][]byte, 0, len(taken))
		for id := range taken {
			keys = append(keys, fmt.Appendf(nil, "@k-%d%s", id, suffix))
		}
		slices.SortFunc(keys, bytes.Compare)
		view := compactPrefixIntFindStripe(t, keys)
		if view.key.kind == compactStreamPrefixInt && view.key.data[0]&3 == 0 {
			variable++
		}
		for row, key := range keys {
			if rank, found := view.FindKey(key); !found || rank != row {
				t.Fatalf("trial %d (%d rows, suffix %q, kind %d): FindKey(%q) = %d/%v, want %d/true",
					trial, len(keys), suffix, view.key.kind, key, rank, found, row)
			}
		}
		for probe := range 20 {
			id := rng.Intn(limit + 10)
			if probe == 0 {
				id = limit + 1
			}
			if taken[id] {
				continue
			}
			key := fmt.Appendf(nil, "@k-%d%s", id, suffix)
			if rank, found := view.FindKey(key); found {
				t.Fatalf("trial %d: FindKey(%q) found absent key at %d", trial, key, rank)
			}
		}
	}
	if variable == 0 {
		t.Fatal("no trial produced a variable-width prefix-integer key stream")
	}
}
