package storeio

import (
	"fmt"
	"slices"
	"testing"
)

func TestIndexedSpansUseCompactWireSize(t *testing.T) {
	seed := unifiedTestStoreID()
	records := make([]CommonPrimaryLeafRecord, 2*CommonPrimaryLeafWideSlots+1)
	for i := range records {
		records[i].Key = fmt.Appendf(nil, "%06d", i)
		records[i].Value.Inline = []byte(`{"team":"blue","score":1}`)
	}
	builder := NewUnifiedPrimaryLeafBuilder()
	starts, err := AppendCommonPrimaryUnifiedLeafStarts(nil, builder, seed, records)
	if err != nil {
		t.Fatal(err)
	}
	if want := []int{0, CommonPrimaryLeafWideSlots, 2 * CommonPrimaryLeafWideSlots}; !slices.Equal(starts, want) {
		t.Fatalf("span starts %v, want %v", starts, want)
	}
	for _, first := range starts {
		window := records[first:min(first+CommonPrimaryLeafWideSlots, len(records))]
		var used [CommonPrimaryLeafWideSlots]bool
		for _, row := range window {
			if used[row.Slot] {
				t.Fatalf("duplicate posting slot %d", row.Slot)
			}
			used[row.Slot] = true
		}
		payload, err := BuildCompactPrimaryStripePayload(window, builder)
		if err != nil || len(payload)+PageHeaderSize+PageTrailerSize > CommonPrimaryLeafNarrowBytes {
			t.Fatalf("compact span bytes %d, err %v", len(payload), err)
		}
	}
}

func TestPrimaryMutationScratchHighWater(t *testing.T) {
	s := NewPrimaryLeafMutationScratch(CommonPrimaryLeafMaxExtentBytes)
	if cap(s.records) != 2*CommonPrimaryLeafWideSlots {
		t.Fatal("small leaf reserved maximum stripe scratch")
	}
	for _, size := range []int{1, CommonPrimaryLeafWideSlots + 1, 16, CompactPrimaryStripeMaxRows, 0} {
		if !s.reset(size) || cap(s.records) < min(CompactPrimaryStripeMaxRows, size+CommonPrimaryLeafWideSlots) || len(s.spans) < size || len(s.overflowRefs) < size {
			t.Fatalf("reset(%d) failed", size)
		}
		s.records = s.records[:size]
	}
	if s.reset(CompactPrimaryStripeMaxRows+1) || s.reset(-1) {
		t.Fatal("accepted out-of-range length")
	}
}
