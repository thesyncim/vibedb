package storeio

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"testing"

	"github.com/thesyncim/vibedb/internal/bitmap"
)

func TestDeleteVectorTier0WholeLeafDropAndMVCC(t *testing.T) {
	const rowsPerLeaf = 65536
	zones := make([]LeafZoneMap, 16)
	for i := range zones {
		base := int64(i) * rowsPerLeaf
		zones[i] = LeafZoneMap{
			ID:       uint64(i + 1),
			RowCount: rowsPerLeaf,
			MinKey:   base,
			MaxKey:   base + rowsPerLeaf - 1,
		}
	}
	dt := NewDeleteTable(zones)

	// Delete first 8 leaves (524,288 rows) with cutoff right between leaf 7 and 8.
	st, err := dt.DeleteWhereLT(int64(8*rowsPerLeaf), 10)
	if err != nil {
		t.Fatal(err)
	}
	if st.LeavesDropped != 8 || st.LeavesSkipped != 8 || st.LeavesPartial != 0 || st.RowsDroppedFast != 8*rowsPerLeaf {
		t.Fatalf("unexpected DeleteWhereLT stats: %+v", st)
	}

	// MVCC snapshot visibility: readTx < 10 sees all rows; readTx >= 10 skips dropped leaves.
	if dt.LeafVector(0).IsDroppedAt(9) || dt.LeafVector(0).IsDeleted(0, 9) {
		t.Fatal("readTx 9 must still see leaf 0")
	}
	if !dt.LeafVector(7).IsDroppedAt(10) || !dt.LeafVector(7).IsDeleted(rowsPerLeaf-1, 10) {
		t.Fatal("readTx 10 must skip leaf 7")
	}
	if dt.LeafVector(8).IsDroppedAt(10) || dt.LeafVector(8).IsDeleted(0, 10) {
		t.Fatal("readTx 10 must still see leaf 8")
	}

	// O(1) abort rollback restores every dropped leaf instantly.
	if got := dt.RollbackTx(10); got != 8 {
		t.Fatalf("RollbackTx(10) removed %d entries, want 8", got)
	}
	if dt.LeafVector(0).IsDroppedAt(10) || dt.LeafVector(7).IsDeleted(42, 10) {
		t.Fatal("rolled-back delete must not be visible")
	}

	// Constant-key leaf drop via DeleteWhereEq.
	eqZones := []LeafZoneMap{
		{ID: 1, RowCount: 1000, MinKey: 7, MaxKey: 7},
		{ID: 2, RowCount: 1000, MinKey: 7, MaxKey: 9},
		{ID: 3, RowCount: 1000, MinKey: 10, MaxKey: 20},
	}
	eqDT := NewDeleteTable(eqZones)
	eqStats, err := eqDT.DeleteWhereEq(7, 20)
	if err != nil {
		t.Fatal(err)
	}
	if eqStats.LeavesDropped != 1 || eqStats.LeavesPartial != 1 || eqStats.LeavesSkipped != 1 {
		t.Fatalf("unexpected DeleteWhereEq stats: %+v", eqStats)
	}
	if !eqDT.LeafVector(0).IsDroppedAt(20) {
		t.Fatal("constant leaf should be dropped at tx 20")
	}

	// Range drop across full + partial leaves.
	rngStats, err := dt.DeleteWhereRange(int64(2*rowsPerLeaf), int64(5*rowsPerLeaf+100), 30)
	if err != nil {
		t.Fatal(err)
	}
	if rngStats.LeavesDropped != 3 || rngStats.LeavesPartial != 1 {
		t.Fatalf("unexpected DeleteWhereRange stats: %+v", rngStats)
	}
}

func TestDeleteVectorTier1RoaringRunCompressionAndMVCC(t *testing.T) {
	const rowCount = 65536
	var dv LeafDeleteVector
	var sc DeleteScanScratch
	dv.Reset(42, rowCount)

	// Delete contiguous range [1000, 50000): should compress to a single 4B Run entry.
	rangePos := make([]uint32, 49000)
	for i := range rangePos {
		rangePos[i] = uint32(1000 + i)
	}
	if err := dv.ApplySortedDeletes(rangePos, 100, &sc); err != nil {
		t.Fatal(err)
	}
	if dv.EstimatedBytes() > 64 {
		t.Fatalf("contiguous 49K-row delete used %d bytes, want compact run <= 64 B", dv.EstimatedBytes())
	}

	// Delete overlapping + disjoint positions in a later transaction tx=200.
	sparsePos := []uint32{5, 10, 1000, 1500, 65535}
	if err := dv.ApplySortedDeletes(sparsePos, 200, &sc); err != nil {
		t.Fatal(err)
	}

	// Exact MVCC visibility across tx 99, 100, 200.
	if got := dv.DeadCountAt(rowCount, 99, &sc); got != 0 {
		t.Fatalf("dead(tx=99) = %d, want 0", got)
	}
	if got := dv.DeadCountAt(rowCount, 100, &sc); got != 49000 {
		t.Fatalf("dead(tx=100) = %d, want 49000", got)
	}
	if got := dv.DeadCountAt(rowCount, 200, &sc); got != 49003 {
		t.Fatalf("dead(tx=200) = %d, want 49003", got)
	}
	if dv.IsDeleted(5, 100) || !dv.IsDeleted(5, 200) {
		t.Fatal("row 5 visibility mismatch across tx 100/200")
	}
	if dv.IsDeleted(999, 200) || !dv.IsDeleted(1000, 100) {
		t.Fatal("boundary row visibility mismatch")
	}

	// Rollback tx=200 restores tx=100 state exactly.
	if got := dv.RollbackTx(200); got != 1 {
		t.Fatalf("RollbackTx(200) = %d, want 1", got)
	}
	if got := dv.DeadCountAt(rowCount, 200, &sc); got != 49000 {
		t.Fatalf("dead after rollback(200) = %d, want 49000", got)
	}
}

func TestDeleteVectorCodecRoundTripAndFailClosed(t *testing.T) {
	var src LeafDeleteVector
	var sc DeleteScanScratch
	src.Reset(777, 10000)

	if err := src.ApplySortedDeletes([]uint32{1, 2, 3, 4, 5, 100, 5000, 9999}, 11, &sc); err != nil {
		t.Fatal(err)
	}
	if err := src.MarkDropped(25); err != nil {
		t.Fatal(err)
	}

	raw, err := src.MarshalAppend(nil)
	if err != nil {
		t.Fatal(err)
	}

	var decoded LeafDeleteVector
	if err := UnmarshalDeleteVectorInto(raw, &decoded); err != nil {
		t.Fatalf("UnmarshalDeleteVectorInto: %v", err)
	}
	if decoded.LeafID != 777 || decoded.RowCount != 10000 || decoded.EntryCount() != 2 {
		t.Fatalf("decoded metadata mismatch: id=%d rows=%d entries=%d", decoded.LeafID, decoded.RowCount, decoded.EntryCount())
	}
	if !decoded.IsDeleted(5000, 11) || decoded.IsDeleted(5000, 10) || !decoded.IsDroppedAt(25) || decoded.IsDroppedAt(24) {
		t.Fatal("decoded MVCC semantics mismatch")
	}

	// Fail-closed corruption checks.
	corruptCases := []struct {
		name string
		edit func(b []byte) []byte
	}{
		{"truncated", func(b []byte) []byte { return b[:len(b)-1] }},
		{"bad_magic", func(b []byte) []byte { b[0] = 'X'; return b }},
		{"bad_version", func(b []byte) []byte { b[4] = 99; return b }},
		{"bad_reserved", func(b []byte) []byte { b[5] = 1; return b }},
		{"bad_crc", func(b []byte) []byte { b[len(b)-1] ^= 0xff; return b }},
		{"trailing_byte", func(b []byte) []byte { return append(b, 0) }},
		{"bad_entry_count", func(b []byte) []byte {
			binary.LittleEndian.PutUint32(b[20:24], 999999)
			return b
		}},
		{"out_of_order_tx", func(b []byte) []byte {
			entry0Payload := int(binary.LittleEndian.Uint32(b[vdvHeaderLen+12 : vdvHeaderLen+16]))
			entry1Off := vdvHeaderLen + vdvEntryHdr + entry0Payload
			binary.LittleEndian.PutUint64(b[entry1Off:entry1Off+8], 1)
			crcOff := len(b) - vdvTrailerLen
			binary.LittleEndian.PutUint32(b[crcOff:], crc32.Checksum(b[:crcOff], vdvCRCTable))
			return b
		}},
		{"bad_entry_flag_valid_crc", func(b []byte) []byte {
			b[vdvHeaderLen+8] = 0x80
			crcOff := len(b) - vdvTrailerLen
			binary.LittleEndian.PutUint32(b[crcOff:], crc32.Checksum(b[:crcOff], vdvCRCTable))
			return b
		}},
		{"dropped_with_payload_valid_crc", func(b []byte) []byte {
			b[vdvHeaderLen+8] |= entryFlagDropped
			crcOff := len(b) - vdvTrailerLen
			binary.LittleEndian.PutUint32(b[crcOff:], crc32.Checksum(b[:crcOff], vdvCRCTable))
			return b
		}},
		{"corrupt_vbm1_valid_crc", func(b []byte) []byte {
			b[vdvHeaderLen+vdvEntryHdr] = 'X'
			crcOff := len(b) - vdvTrailerLen
			binary.LittleEndian.PutUint32(b[crcOff:], crc32.Checksum(b[:crcOff], vdvCRCTable))
			return b
		}},
	}
	for _, tc := range corruptCases {
		t.Run(tc.name, func(t *testing.T) {
			buf := append([]byte(nil), raw...)
			buf = tc.edit(buf)
			if err := UnmarshalDeleteVectorInto(buf, &decoded); !errors.Is(err, ErrDeleteVectorCorrupt) {
				t.Fatalf("case %s: err = %v, want ErrDeleteVectorCorrupt", tc.name, err)
			}
		})
	}
	// Crafted valid-CRC frame with out-of-order txIDs must still fail closed.
	var bad LeafDeleteVector
	bad.LeafID = 1
	bad.RowCount = 10
	bad.entries = []deleteVersionEntry{
		{txID: 10, flags: entryFlagDropped},
		{txID: 5, flags: entryFlagDropped},
	}
	if _, err := bad.MarshalAppend(nil); !errors.Is(err, ErrDeleteVectorTxOrder) {
		t.Fatalf("expected ErrDeleteVectorTxOrder, got %v", err)
	}
}

func TestDeleteVectorTier2ThresholdLazyCompaction(t *testing.T) {
	const n = 2000
	zones := []LeafZoneMap{{ID: 1, RowCount: n, MinKey: 0, MaxKey: n - 1}}
	dt := NewDeleteTable(zones)
	var sc DeleteScanScratch

	values := make([]int64, n)
	for i := range values {
		values[i] = int64(i * 10)
	}
	// Delete 40%: below 50% threshold.
	del := make([]uint32, 0, 1000)
	for i := 0; i < 800; i++ {
		del = append(del, uint32(i*2))
	}
	if err := dt.LeafVector(0).ApplySortedDeletes(del, 10, &sc); err != nil {
		t.Fatal(err)
	}
	if dt.ShouldCompact(0, 10, 50, &sc) {
		t.Fatal("40% dead must not trigger 50% compaction")
	}
	// Delete another 10%: reaches 50% threshold.
	del2 := make([]uint32, 0, 200)
	for i := 800; i < 1000; i++ {
		del2 = append(del2, uint32(i*2))
	}
	if err := dt.LeafVector(0).ApplySortedDeletes(del2, 11, &sc); err != nil {
		t.Fatal(err)
	}
	if !dt.ShouldCompact(0, 11, 50, &sc) {
		t.Fatal("50% dead must trigger 50% compaction")
	}

	compacted, stats := CompactSliceInto(values, dt.LeafVector(0), 11, make([]int64, 0, n), &sc)
	if stats.InputRows != n || stats.SurvivingRows != 1000 || stats.DeadRows != 1000 {
		t.Fatalf("unexpected CompactStats: %+v", stats)
	}
	for i, v := range compacted {
		want := int64((i*2 + 1) * 10)
		if v != want {
			t.Fatalf("compacted[%d] = %d, want %d", i, v, want)
		}
	}
}

func TestDeleteVectorZeroAllocsWarm(t *testing.T) {
	const n = 4096
	var dv LeafDeleteVector
	var sc DeleteScanScratch
	dv.Reset(1, n)
	del := make([]uint32, 0, 1024)
	for i := uint32(0); i < n; i += 4 {
		del = append(del, i)
	}
	if err := dv.ApplySortedDeletes(del, 10, &sc); err != nil {
		t.Fatal(err)
	}

	raw, err := dv.MarshalAppend(nil)
	if err != nil {
		t.Fatal(err)
	}
	var decoded LeafDeleteVector
	encBuf := make([]byte, 0, len(raw)+64)
	liveDst := make([]uint32, 0, n)
	var mask [bitmap.ChunkWords]uint64

	// Warm up.
	_ = dv.IsDeleted(4, 10)
	_ = dv.LiveMaskChunkInto(0, n, 10, &mask)
	liveDst = dv.ScanLiveInto(n, 10, liveDst, &sc)
	if err := UnmarshalDeleteVectorInto(raw, &decoded); err != nil {
		t.Fatal(err)
	}
	encBuf, err = dv.MarshalAppend(encBuf[:0])
	if err != nil {
		t.Fatal(err)
	}

	if a := testing.AllocsPerRun(200, func() { _ = dv.IsDeleted(1234, 10) }); a != 0 {
		t.Fatalf("IsDeleted allocs = %.2f, want 0", a)
	}
	if a := testing.AllocsPerRun(200, func() { _ = dv.LiveMaskChunkInto(0, n, 10, &mask) }); a != 0 {
		t.Fatalf("LiveMaskChunkInto allocs = %.2f, want 0", a)
	}
	if a := testing.AllocsPerRun(200, func() { liveDst = dv.ScanLiveInto(n, 10, liveDst, &sc) }); a != 0 {
		t.Fatalf("ScanLiveInto allocs = %.2f, want 0", a)
	}
	if a := testing.AllocsPerRun(200, func() {
		if uErr := UnmarshalDeleteVectorInto(raw, &decoded); uErr != nil {
			t.Fatal(uErr)
		}
	}); a != 0 {
		t.Fatalf("UnmarshalDeleteVectorInto allocs = %.2f, want 0", a)
	}
	if a := testing.AllocsPerRun(200, func() {
		var mErr error
		encBuf, mErr = dv.MarshalAppend(encBuf[:0])
		if mErr != nil {
			t.Fatal(mErr)
		}
	}); a != 0 {
		t.Fatalf("MarshalAppend allocs = %.2f, want 0", a)
	}
}

func BenchmarkBulkDelete1M(b *testing.B) {
	const totalRows = 1 << 20 // 1,048,576 rows
	const rowsPerLeaf = bitmap.ChunkSize
	const numLeaves = totalRows / rowsPerLeaf // 16 leaves

	zones := make([]LeafZoneMap, numLeaves)
	for i := range zones {
		base := int64(i) * rowsPerLeaf
		zones[i] = LeafZoneMap{
			ID:       uint64(i + 1),
			RowCount: rowsPerLeaf,
			MinKey:   base,
			MaxKey:   base + rowsPerLeaf - 1,
		}
	}

	b.Run("tier0_zone_drop_512k", func(b *testing.B) {
		dt := NewDeleteTable(zones)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			dt.RollbackTx(10)
			st, err := dt.DeleteWhereLT(int64(8*rowsPerLeaf), 10)
			if err != nil || st.RowsDroppedFast != 8*rowsPerLeaf {
				b.Fatalf("stats=%+v err=%v", st, err)
			}
		}
	})

	b.Run("baseline_row_tombstone_512k", func(b *testing.B) {
		tomb := make([]bool, totalRows)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			for r := range 8 * rowsPerLeaf {
				tomb[r] = true
			}
			for r := range 8 * rowsPerLeaf {
				tomb[r] = false
			}
		}
	})

	b.Run("tier1_roaring_selective_scan_64k", func(b *testing.B) {
		var dv LeafDeleteVector
		var sc DeleteScanScratch
		dv.Reset(1, rowsPerLeaf)
		del := make([]uint32, 0, rowsPerLeaf/4)
		for i := uint32(0); i < rowsPerLeaf; i += 4 {
			del = append(del, i)
		}
		if err := dv.ApplySortedDeletes(del, 10, &sc); err != nil {
			b.Fatal(err)
		}
		dst := make([]uint32, 0, rowsPerLeaf)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			dst = dv.ScanLiveInto(rowsPerLeaf, 10, dst, &sc)
			if len(dst) != rowsPerLeaf-len(del) {
				b.Fatalf("got %d live", len(dst))
			}
		}
	})

	b.Run("tier2_compact_64k_50pct", func(b *testing.B) {
		var dv LeafDeleteVector
		var sc DeleteScanScratch
		dv.Reset(1, rowsPerLeaf)
		del := make([]uint32, 0, rowsPerLeaf/2)
		for i := uint32(0); i < rowsPerLeaf; i += 2 {
			del = append(del, i)
		}
		if err := dv.ApplySortedDeletes(del, 10, &sc); err != nil {
			b.Fatal(err)
		}
		vals := make([]int64, rowsPerLeaf)
		dst := make([]int64, 0, rowsPerLeaf)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			var st CompactStats
			dst, st = CompactSliceInto(vals, &dv, 10, dst, &sc)
			if st.SurvivingRows != rowsPerLeaf/2 {
				b.Fatalf("got %d surviving", st.SurvivingRows)
			}
		}
	})
}
