//go:build !race

package storeio

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/benchcorpus"
)

func TestCompactPrimaryStripeFinerExtentZeroAlloc(t *testing.T) {
	targets := []struct {
		targetMin int
		targetMax int
	}{
		{4600, 5600},
		{9500, 11000},
		{17400, 19400},
		{21500, 23500},
		{34500, 37500},
		{43000, 46500},
	}

	corpus := benchcorpus.Corpus(2048, true)
	builder := NewUnifiedPrimaryLeafBuilder()
	storeID := unifiedTestStoreID()
	dst := make([]byte, CommonPrimaryLeafMaxExtentBytes)

	recordSets := make([][]CommonPrimaryLeafRecord, len(targets))
	for i, tc := range targets {
		records, _ := buildRecordsForTargetLeafNeed(t, corpus, builder, tc.targetMin, tc.targetMax)
		recordSets[i] = records
		if _, err := EncodeBestCompactPrimaryStripe(
			dst,
			CommonPrimaryLeafHeader{StoreID: storeID, Generation: 1, Bucket: 0},
			storeID,
			records,
			builder,
		); err != nil {
			t.Fatal(err)
		}
	}
	if got := testing.AllocsPerRun(10, func() {
		for _, records := range recordSets {
			if _, err := EncodeBestCompactPrimaryStripe(
				dst,
				CommonPrimaryLeafHeader{StoreID: storeID, Generation: 1, Bucket: 0},
				storeID,
				records,
				builder,
			); err != nil {
				panic(err)
			}
		}
	}); got != 0 {
		t.Fatalf("EncodeBestCompactPrimaryStripe steady-state allocs/run = %v, want 0", got)
	}
}
