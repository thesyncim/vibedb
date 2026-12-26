package storeio

import (
	"bytes"
	"fmt"
	"testing"
)

func TestGroupByScratchByteMapParityAndZeroAllocs(t *testing.T) {
	specs := []LeafAggSpec{
		{Op: LeafAggCountStar},
		{Op: LeafAggSumInt},
	}
	const card = 2048
	keys := make([][]byte, card)
	for i := range card {
		switch i {
		case 0:
			keys[i] = []byte{} // empty non-NULL key
		case 1:
			keys[i] = []byte(`"café-東京-🚀"`) // Unicode key
		default:
			keys[i] = fmt.Appendf(nil, `"tenant-%04d-region-eu-west-%02d"`, i, i%17)
		}
	}

	var gs GroupByScratch
	for round := range 3 {
		gs.Reset(len(specs))
		var aggs [MaxLateMatGroupAggs]LeafAggAcc
		// Merge NULL, empty, Unicode, and high-cardinality keys twice to exercise hits & inserts.
		aggs[0] = LeafAggAcc{Count: 1}
		aggs[1] = LeafAggAcc{HasValue: true, IntVal: 7}
		if !gs.mergeGroup(true, false, 0, nil, 1, &aggs, specs, MaxLateMatGroupCardinality) {
			t.Fatalf("round %d: null insert failed", round)
		}
		if !gs.mergeGroup(true, false, 0, nil, 2, &aggs, specs, MaxLateMatGroupCardinality) {
			t.Fatalf("round %d: null merge failed", round)
		}
		for i, k := range keys {
			aggs[0] = LeafAggAcc{Count: int64(i + 1)}
			aggs[1] = LeafAggAcc{HasValue: true, IntVal: int64(i * 3)}
			if !gs.mergeGroup(false, false, 0, k, 1, &aggs, specs, MaxLateMatGroupCardinality) {
				t.Fatalf("round %d: insert key %d failed", round, i)
			}
		}
		for i, k := range keys {
			aggs[0] = LeafAggAcc{Count: 1}
			aggs[1] = LeafAggAcc{HasValue: true, IntVal: 5}
			if !gs.mergeGroup(false, false, 0, k, 1, &aggs, specs, MaxLateMatGroupCardinality) {
				t.Fatalf("round %d: merge key %d failed", round, i)
			}
		}
		// Intermix an int64 group key in the same scratch.
		aggs[0] = LeafAggAcc{Count: 1}
		aggs[1] = LeafAggAcc{HasValue: true, IntVal: 11}
		if !gs.mergeGroup(false, true, 42, nil, 1, &aggs, specs, MaxLateMatGroupCardinality) {
			t.Fatalf("round %d: int insert failed", round)
		}
		rows := gs.Finalize()
		if len(rows) != card+2 {
			t.Fatalf("round %d: len(rows)=%d, want %d", round, len(rows), card+2)
		}
		if !rows[0].IsNull || rows[0].Matched != 3 || rows[0].Aggs[1].IntVal != 14 {
			t.Fatalf("round %d: bad null row %+v", round, rows[0])
		}
		if rows[1].IsNull || rows[1].IsIntKey || len(rows[1].KeyRaw) != 0 || rows[1].Matched != 2 {
			t.Fatalf("round %d: bad empty-key row %+v", round, rows[1])
		}
		if !bytes.Equal(rows[2].KeyRaw, keys[1]) || rows[2].Matched != 2 || rows[2].Aggs[1].IntVal != 8 {
			t.Fatalf("round %d: bad unicode-key row %+v", round, rows[2])
		}
		last := rows[len(rows)-1]
		if !last.IsIntKey || last.KeyInt != 42 || last.Aggs[1].IntVal != 11 {
			t.Fatalf("round %d: bad int-key row %+v", round, last)
		}
	}

	// Verify strict 0.00 allocs/run warm on Reset + mergeGroup hits/inserts + Finalize.
	var aggs [MaxLateMatGroupAggs]LeafAggAcc
	aggs[0] = LeafAggAcc{Count: 1}
	aggs[1] = LeafAggAcc{HasValue: true, IntVal: 1}
	allocs := testing.AllocsPerRun(50, func() {
		gs.Reset(len(specs))
		for _, k := range keys {
			if !gs.mergeGroup(false, false, 0, k, 1, &aggs, specs, MaxLateMatGroupCardinality) {
				t.Fatal("warm insert failed")
			}
		}
		for _, k := range keys {
			if !gs.mergeGroup(false, false, 0, k, 1, &aggs, specs, MaxLateMatGroupCardinality) {
				t.Fatal("warm hit failed")
			}
		}
		_ = gs.Finalize()
	})
	if allocs != 0 {
		t.Fatalf("GroupByScratch warm allocs = %.2f, want 0", allocs)
	}
	if err := gs.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := gs.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if gs.Groups != nil || gs.keyBuf != nil || gs.local != nil || gs.byteTable.Len() != 0 {
		t.Fatalf("GroupByScratch.Close left state attached")
	}
}

func BenchmarkGroupByScratchByteKeyMerge(b *testing.B) {
	specs := []LeafAggSpec{
		{Op: LeafAggCountStar},
		{Op: LeafAggSumInt},
	}
	const card = 2048
	keys := make([][]byte, card)
	for i := range card {
		keys[i] = fmt.Appendf(nil, `"tenant-%04d-region-eu-west-%02d-service-catalog-primary"`, i, i%17)
	}
	var gs GroupByScratch
	var aggs [MaxLateMatGroupAggs]LeafAggAcc
	aggs[0] = LeafAggAcc{Count: 1}
	aggs[1] = LeafAggAcc{HasValue: true, IntVal: 3}
	// Warm once.
	gs.Reset(len(specs))
	for _, k := range keys {
		gs.mergeGroup(false, false, 0, k, 1, &aggs, specs, MaxLateMatGroupCardinality)
	}
	b.Run("bytemap_swar", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			gs.Reset(len(specs))
			for _, k := range keys {
				gs.mergeGroup(false, false, 0, k, 1, &aggs, specs, MaxLateMatGroupCardinality)
			}
			for _, k := range keys {
				gs.mergeGroup(false, false, 0, k, 1, &aggs, specs, MaxLateMatGroupCardinality)
			}
			_ = gs.Finalize()
		}
	})
	// Reference baseline mirroring the previous FNV-1a linear-probing merge.
	var legacyTable [groupGlobalTableSlots]int32
	var legacyUsed [MaxLateMatGroupCardinality]uint16
	legacyGroups := make([]LeafGroupRow, 0, card)
	legacyKeyBuf := make([]byte, 0, card*64)
	legacyMerge := func(keyRaw []byte) {
		h := groupKeyHash(false, false, 0, keyRaw)
		slot := int(h & (groupGlobalTableSlots - 1))
		for {
			entry := legacyTable[slot]
			if entry == 0 {
				row := LeafGroupRow{
					KeyOff:  int32(len(legacyKeyBuf)),
					KeyLen:  int32(len(keyRaw)),
					Matched: 1,
					Aggs:    aggs,
				}
				legacyKeyBuf = append(legacyKeyBuf, keyRaw...)
				legacyGroups = append(legacyGroups, row)
				legacyTable[slot] = int32(len(legacyGroups))
				legacyUsed[len(legacyGroups)-1] = uint16(slot)
				return
			}
			dst := &legacyGroups[entry-1]
			if int(dst.KeyLen) == len(keyRaw) && bytes.Equal(legacyKeyBuf[dst.KeyOff:dst.KeyOff+dst.KeyLen], keyRaw) {
				dst.Matched++
				mergeGroupAggs(&dst.Aggs, &aggs, specs)
				return
			}
			slot = (slot + 1) & (groupGlobalTableSlots - 1)
		}
	}
	b.Run("legacy_fnv1a_linear", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			for i := range legacyGroups {
				legacyTable[legacyUsed[i]] = 0
			}
			legacyGroups = legacyGroups[:0]
			legacyKeyBuf = legacyKeyBuf[:0]
			for _, k := range keys {
				legacyMerge(k)
			}
			for _, k := range keys {
				legacyMerge(k)
			}
		}
	})
}
