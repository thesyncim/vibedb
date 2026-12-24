package store

import (
	"bytes"
	"errors"
	"math"
	"testing"

	"github.com/thesyncim/vibedb/internal/colview"
	"github.com/thesyncim/vibedb/internal/paxblock"
)

func makeTestPAXSchema(withNulls bool, blockRows int) PAXTableSchema {
	return PAXTableSchema{
		PKCol:     0,
		BlockRows: blockRows,
		Cols: []PAXColSpec{
			{Name: "id", Kind: paxblock.ColInt64, Nullable: false},
			{Name: "metric", Kind: paxblock.ColInt64, Nullable: withNulls},
			{Name: "price", Kind: paxblock.ColFloat64, Nullable: withNulls},
			{Name: "active", Kind: paxblock.ColBool, Nullable: withNulls},
			{Name: "region", Kind: paxblock.ColBytes, Nullable: withNulls},
		},
	}
}

var testPAXRegions = [][]byte{
	[]byte("us-east-1"),
	[]byte("eu-central-1"),
	[]byte("ap-south-1"),
	[]byte("us-west-2"),
}

func fillPAXRow(dst []PAXCell, i int, withNulls bool) {
	pk := int64(10_000 + i*7)
	dst[0] = PAXInt64(pk)
	if withNulls && i%17 == 0 {
		dst[1] = PAXNull(paxblock.ColInt64)
	} else {
		dst[1] = PAXInt64(int64(500 + (i*13)%1000))
	}
	if withNulls && i%19 == 0 {
		dst[2] = PAXNull(paxblock.ColFloat64)
	} else {
		dst[2] = PAXFloat64(12.5 + float64(i%50)*0.25)
	}
	if withNulls && i%23 == 0 {
		dst[3] = PAXNull(paxblock.ColBool)
	} else {
		dst[3] = PAXBool(i%3 == 0)
	}
	if withNulls && i%29 == 0 {
		dst[4] = PAXNull(paxblock.ColBytes)
	} else {
		dst[4] = PAXBytes(testPAXRegions[i%len(testPAXRegions)])
	}
}

func TestPAXTableEmptyAndSingleRow(t *testing.T) {
	tbl, err := NewPAXTable(makeTestPAXSchema(true, 1024))
	if err != nil {
		t.Fatal(err)
	}
	var qs paxblock.QueryScratch
	if tbl.RowCount() != 0 || tbl.SealedBlockCount() != 0 || tbl.HotRowCount() != 0 {
		t.Fatalf("empty counts mismatch: total=%d sealed=%d hot=%d",
			tbl.RowCount(), tbl.SealedBlockCount(), tbl.HotRowCount())
	}
	if _, found, err := tbl.LookupPK(42, &qs); err != nil || found {
		t.Fatalf("empty LookupPK = (%v, %v), want (false, nil)", found, err)
	}
	if sum, cnt, err := tbl.SumColI64(1, &qs); err != nil || sum != 0 || cnt != 0 {
		t.Fatalf("empty SumColI64 = (%d, %d, %v), want (0, 0, nil)", sum, cnt, err)
	}
	if c, err := tbl.CountNonNull(1, &qs); err != nil || c != 0 {
		t.Fatalf("empty CountNonNull = (%d, %v), want (0, nil)", c, err)
	}
	if err := tbl.Flush(); err != nil {
		t.Fatalf("empty Flush: %v", err)
	}

	// Insert single row and verify both hot and flushed sealed states.
	var row [5]PAXCell
	row[0] = PAXInt64(777)
	row[1] = PAXInt64(99)
	row[2] = PAXFloat64(3.5)
	row[3] = PAXBool(true)
	row[4] = PAXBytes([]byte("eu-central-1"))
	if err := tbl.InsertRow(row[:]); err != nil {
		t.Fatal(err)
	}
	if tbl.RowCount() != 1 || tbl.HotRowCount() != 1 || tbl.SealedBlockCount() != 0 {
		t.Fatalf("single-row hot counts mismatch")
	}
	if rid, ok, err := tbl.LookupPK(777, &qs); err != nil || !ok || rid != 0 {
		t.Fatalf("single-row hot LookupPK = (%d, %v, %v), want (0, true, nil)", rid, ok, err)
	}
	if err := tbl.Flush(); err != nil {
		t.Fatalf("single-row Flush: %v", err)
	}
	if tbl.SealedBlockCount() != 1 || tbl.HotRowCount() != 0 {
		t.Fatalf("expected 1 sealed block and 0 hot rows after Flush")
	}
	if rid, ok, err := tbl.LookupPK(777, &qs); err != nil || !ok || rid != 0 {
		t.Fatalf("single-row sealed LookupPK = (%d, %v, %v), want (0, true, nil)", rid, ok, err)
	}
	if sum, cnt, err := tbl.SumColI64(1, &qs); err != nil || sum != 99 || cnt != 1 {
		t.Fatalf("single-row sealed SumColI64 = (%d, %d, %v), want (99, 1, nil)", sum, cnt, err)
	}
}

func TestPAXTableMultiBlockParityNullsDuplicatesAndSnapshotIsolation(t *testing.T) {
	const blockRows = 256
	const totalRows = 2*blockRows + 113 // 2 sealed blocks + 113 hot rows
	tbl, err := NewPAXTable(makeTestPAXSchema(true, blockRows))
	if err != nil {
		t.Fatal(err)
	}

	var wantSum int64
	var wantCnt uint64
	var wantNonNullBool uint64
	var wantNonNullBytes uint64
	var wantRange []uint32
	var row [5]PAXCell

	var midSnap *PAXSnapshot
	midCount := 0
	var midSum int64
	var midNonNull uint64

	for i := range totalRows {
		fillPAXRow(row[:], i, true)
		if err := tbl.InsertRow(row[:]); err != nil {
			t.Fatalf("InsertRow(%d): %v", i, err)
		}
		if !row[1].Null {
			wantSum += row[1].I64
			wantCnt++
			if row[1].I64 >= 600 && row[1].I64 <= 900 {
				wantRange = append(wantRange, uint32(i))
			}
		}
		if !row[3].Null {
			wantNonNullBool++
		}
		if !row[4].Null {
			wantNonNullBytes++
		}
		if i == blockRows+37 {
			// Capture snapshot spanning 1 sealed block + 38 hot rows.
			midSnap = tbl.Snapshot()
			midCount = i + 1
			midSum = wantSum
			midNonNull = wantCnt
		}
	}

	if got := tbl.SealedBlockCount(); got != 2 {
		t.Fatalf("SealedBlockCount = %d, want 2", got)
	}
	if got := tbl.HotRowCount(); got != 113 {
		t.Fatalf("HotRowCount = %d, want 113", got)
	}

	// Duplicate PK rejected in both sealed block and hot tail without mutating count.
	dupRow := row
	dupRow[0] = PAXInt64(10_000 + 5*7) // inside sealed block 0
	if err := tbl.InsertRow(dupRow[:]); !errors.Is(err, paxblock.ErrDuplicatePK) {
		t.Fatalf("expected ErrDuplicatePK (sealed), got %v", err)
	}
	dupRow[0] = PAXInt64(10_000 + (totalRows-1)*7) // inside hot tail
	if err := tbl.InsertRow(dupRow[:]); !errors.Is(err, paxblock.ErrDuplicatePK) {
		t.Fatalf("expected ErrDuplicatePK (hot), got %v", err)
	}
	if err := tbl.InsertRow(row[:3]); !errors.Is(err, ErrPAXSchemaMismatch) {
		t.Fatalf("expected ErrPAXSchemaMismatch, got %v", err)
	}
	badNull := row
	badNull[0] = PAXNull(paxblock.ColInt64)
	if err := tbl.InsertRow(badNull[:]); !errors.Is(err, ErrPAXNullNotAllowed) {
		t.Fatalf("expected ErrPAXNullNotAllowed, got %v", err)
	}
	if tbl.RowCount() != totalRows {
		t.Fatalf("RowCount mutated after rejected inserts: got %d, want %d", tbl.RowCount(), totalRows)
	}

	var qs paxblock.QueryScratch
	// Snapshot isolation: midSnap must still see exactly midCount rows and midSum.
	if midSnap.Len() != midCount || midSnap.SealedBlockCount() != 1 || midSnap.HotRowCount() != 38 {
		t.Fatalf("midSnap counts corrupted: len=%d sealed=%d hot=%d",
			midSnap.Len(), midSnap.SealedBlockCount(), midSnap.HotRowCount())
	}
	if s, c, err := midSnap.SumColI64(1, &qs); err != nil || s != midSum || c != midNonNull {
		t.Fatalf("midSnap SumColI64 = (%d, %d, %v), want (%d, %d, nil)", s, c, err, midSum, midNonNull)
	}
	if _, found, err := midSnap.LookupPK(int64(10_000+(totalRows-1)*7), &qs); err != nil || found {
		t.Fatalf("midSnap unexpectedly contains later hot row")
	}

	// Full table parity across live table, immutable snapshot, TableReader, and Cursor.
	snap := tbl.Snapshot()
	if tbl.Snapshot() != snap {
		t.Fatal("cached Snapshot() should return identical pointer when clean")
	}
	if sum, cnt, err := tbl.SumColI64(1, &qs); err != nil || sum != wantSum || cnt != wantCnt {
		t.Fatalf("table SumColI64 = (%d, %d, %v), want (%d, %d, nil)", sum, cnt, err, wantSum, wantCnt)
	}
	if sum, cnt, err := snap.SumColI64(1, &qs); err != nil || sum != wantSum || cnt != wantCnt {
		t.Fatalf("snap SumColI64 = (%d, %d, %v), want (%d, %d, nil)", sum, cnt, err, wantSum, wantCnt)
	}
	if c, err := snap.CountNonNull(3, &qs); err != nil || c != wantNonNullBool {
		t.Fatalf("CountNonNull(bool) = (%d, %v), want (%d, nil)", c, err, wantNonNullBool)
	}
	if c, err := snap.CountNonNull(4, &qs); err != nil || c != wantNonNullBytes {
		t.Fatalf("CountNonNull(bytes) = (%d, %v), want (%d, nil)", c, err, wantNonNullBytes)
	}

	// Range scan parity + zone-map skip.
	var rangeDst []uint32
	var tmp []uint16
	rangeDst, tmp, skipped, err := snap.ScanRange(1, 600, 900, rangeDst[:0], tmp[:0], &qs)
	if err != nil || skipped != 0 || len(rangeDst) != len(wantRange) {
		t.Fatalf("ScanRange mismatch: len=%d want=%d skipped=%d err=%v", len(rangeDst), len(wantRange), skipped, err)
	}
	for i := range wantRange {
		if rangeDst[i] != wantRange[i] {
			t.Fatalf("ScanRange[%d] = %d, want %d", i, rangeDst[i], wantRange[i])
		}
	}
	rangeDst, tmp, skipped, err = snap.ScanRange(1, 999_999, 1_000_000, rangeDst[:0], tmp[:0], &qs)
	if err != nil || len(rangeDst) != 0 || skipped != 3 {
		t.Fatalf("expected all 3 blocks skipped by zone map, got len=%d skipped=%d err=%v", len(rangeDst), skipped, err)
	}

	// Cell-by-cell parity via colview.TableReader AND PAXSnapshotCursor.
	reader := snap.AsColView()
	cursor := snap.NewCursor()
	if reader.Len() != totalRows || reader.NumCols() != 5 || cursor.Len() != totalRows {
		t.Fatalf("colview metadata mismatch")
	}
	if reader.Kind(0) != colview.ColInt64 || reader.Kind(2) != colview.ColFloat64 ||
		reader.Kind(3) != colview.ColBool || reader.Kind(4) != colview.ColDictText ||
		reader.ColName(4) != "region" {
		t.Fatalf("colview kind/name mismatch")
	}
	for i := range totalRows {
		fillPAXRow(row[:], i, true)
		rid, found, err := snap.LookupPK(row[0].I64, &qs)
		if err != nil || !found || int(rid) != i {
			t.Fatalf("LookupPK(%d) = (%d, %v, %v), want (%d, true, nil)", row[0].I64, rid, found, err, i)
		}
		for _, cv := range []colview.TableReader{reader, cursor} {
			if v, ok := cv.Int64(1, i); ok == row[1].Null || (ok && v != row[1].I64) {
				t.Fatalf("row %d col 1 = (%d, %v), want (%d, %v)", i, v, ok, row[1].I64, !row[1].Null)
			}
			if v, ok := cv.Float64(2, i); ok == row[2].Null || (ok && math.Float64bits(v) != math.Float64bits(row[2].F64)) {
				t.Fatalf("row %d col 2 = (%v, %v), want (%v, %v)", i, v, ok, row[2].F64, !row[2].Null)
			}
			if v, ok := cv.Bool(3, i); ok == row[3].Null || (ok && v != row[3].Bool) {
				t.Fatalf("row %d col 3 = (%v, %v), want (%v, %v)", i, v, ok, row[3].Bool, !row[3].Null)
			}
			if v, ok := cv.DictBytes(4, i); ok == row[4].Null || (ok && !bytes.Equal(v, row[4].Bytes)) {
				t.Fatalf("row %d col 4 = (%q, %v), want (%q, %v)", i, v, ok, row[4].Bytes, !row[4].Null)
			}
			if cv.IsNull(1, i) != row[1].Null {
				t.Fatalf("row %d IsNull(1) mismatch", i)
			}
		}
	}
	// Non-existent PK misses across both sealed and hot.
	for miss := int64(10_001); miss < 10_500; miss += 7 {
		if _, found, err := snap.LookupPK(miss, &qs); err != nil || found {
			t.Fatalf("false PK hit for %d", miss)
		}
	}
}

func TestPAXTableHotColViewZeroCopy(t *testing.T) {
	tbl, err := NewPAXTable(PAXTableSchema{
		PKCol:     0,
		BlockRows: 64,
		Cols: []PAXColSpec{
			{Name: "id", Kind: paxblock.ColInt64, Nullable: false},
			{Name: "val", Kind: paxblock.ColFloat64, Nullable: true},
			{Name: "flag", Kind: paxblock.ColBool, Nullable: false},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 10 {
		row := [3]PAXCell{PAXInt64(int64(i)), PAXFloat64(float64(i) * 1.5), PAXBool(i%2 == 0)}
		if i == 5 {
			row[1] = PAXNull(paxblock.ColFloat64)
		}
		if err := tbl.InsertRow(row[:]); err != nil {
			t.Fatal(err)
		}
	}
	var cols [3]colview.ColView
	tv := tbl.HotColView(cols[:])
	if err := tv.Validate(); err != nil {
		t.Fatalf("HotColView.Validate: %v", err)
	}
	if tv.Len() != 10 || tv.NumCols() != 3 {
		t.Fatalf("HotColView shape mismatch: rows=%d cols=%d", tv.Len(), tv.NumCols())
	}
	if v, ok := tv.Int64(0, 7); !ok || v != 7 {
		t.Fatalf("HotColView.Int64 = (%d, %v)", v, ok)
	}
	if _, ok := tv.Float64(1, 5); ok {
		t.Fatal("expected NULL float at row 5")
	}
	if v, ok := tv.Bool(2, 4); !ok || !v {
		t.Fatalf("HotColView.Bool = (%v, %v)", v, ok)
	}
}

func buildPAXBenchTable(tb testing.TB, totalRows int, blockRows int) *PAXTable {
	tb.Helper()
	tbl, err := NewPAXTable(makeTestPAXSchema(false, blockRows))
	if err != nil {
		tb.Fatal(err)
	}
	var row [5]PAXCell
	for i := range totalRows {
		fillPAXRow(row[:], i, false)
		if err := tbl.InsertRow(row[:]); err != nil {
			tb.Fatal(err)
		}
	}
	return tbl
}

func TestPAXTableWarmZeroAllocs(t *testing.T) {
	// 10 sealed blocks (10,240 rows) + 256 hot tail rows.
	tbl := buildPAXBenchTable(t, 10*1024+256, 1024)
	snap := tbl.Snapshot()
	var qs paxblock.QueryScratch
	var rangeDst = make([]uint32, 0, 1024)
	var tmp = make([]uint16, 0, 1024)
	var cols [5]colview.ColView
	hotPK := int64(10_000 + (10*1024+100)*7)
	missPK := int64(10_001 + 500*7)
	cursor := snap.NewCursor()

	cases := []struct {
		name string
		fn   func()
	}{
		{"hot_LookupPK_hit", func() {
			if _, ok, _ := tbl.LookupPK(hotPK, &qs); !ok {
				panic("miss")
			}
		}},
		{"snap_hot_LookupPK_hit", func() {
			if _, ok, _ := snap.LookupPK(hotPK, &qs); !ok {
				panic("miss")
			}
		}},
		{"sealed_BFF1_miss", func() {
			if _, ok, _ := snap.LookupPK(missPK, &qs); ok {
				panic("hit")
			}
		}},
		{"zone_map_skip", func() {
			var skipped int
			rangeDst, tmp, skipped, _ = snap.ScanRange(1, 999_999, 1_000_000, rangeDst[:0], tmp[:0], &qs)
			if skipped != 11 {
				panic("not skipped")
			}
		}},
		{"sealed_SumColI64", func() {
			if _, cnt, _ := snap.SumColI64(1, &qs); cnt == 0 {
				panic("zero")
			}
		}},
		{"cached_Snapshot", func() {
			if tbl.Snapshot() != snap {
				panic("stale")
			}
		}},
		{"hot_ColView", func() {
			if tbl.HotColView(cols[:]).Len() != 256 {
				panic("bad len")
			}
		}},
		{"cursor_Int64_sealed", func() {
			if _, ok := cursor.Int64(1, 100); !ok {
				panic("missing")
			}
		}},
		{"cursor_DictBytes_sealed", func() {
			if v, ok := cursor.DictBytes(4, 100); !ok || len(v) == 0 {
				panic("missing")
			}
		}},
	}
	for _, tc := range cases {
		for range 5 {
			tc.fn()
		}
		if allocs := testing.AllocsPerRun(50, tc.fn); allocs != 0 {
			t.Fatalf("%s warm allocs = %.2f, want 0.00", tc.name, allocs)
		}
	}
}

func BenchmarkPAXTable(b *testing.B) {
	// 96 sealed blocks (98,304 rows) + 512 hot tail rows (~99k rows total).
	const sealedRows = 96 * 1024
	const hotRows = 512
	tbl := buildPAXBenchTable(b, sealedRows+hotRows, 1024)
	snap := tbl.Snapshot()
	st := snap.Stats()
	b.Logf("rows=%d sealed=%d hot=%d sealedRaw=%dB sealed=%dB (%.2fx) full=%dB (%.2fx) [uct=%d bff=%d post=%d]",
		st.Rows, st.SealedBlocks, st.HotRows, st.SealedRawBytes, st.SealedBytes, st.SealedRatio,
		st.SealedBytes+st.HotRawBytes, st.CompressionRatio, st.UCTBytes, st.PKFilterBytes, st.PostingsBytes)

	var qs paxblock.QueryScratch
	var rangeDst = make([]uint32, 0, sealedRows+hotRows)
	var tmp = make([]uint16, 0, 1024)
	hotPK := int64(10_000 + (sealedRows+123)*7)

	b.Run("Hot_LookupPK_Hit", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if _, ok, _ := snap.LookupPK(hotPK, &qs); !ok {
				b.Fatal("miss")
			}
		}
	})
	b.Run("Live_Hot_LookupPK_Hit", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if _, ok, _ := tbl.LookupPK(hotPK, &qs); !ok {
				b.Fatal("miss")
			}
		}
	})
	b.Run("Sealed_BFF1_Miss", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			if _, ok, _ := snap.LookupPK(int64(10_001+(i%sealedRows)*7), &qs); ok {
				b.Fatal("false hit")
			}
		}
	})
	b.Run("ZoneMap_SkipAll", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			var skipped int
			rangeDst, tmp, skipped, _ = snap.ScanRange(1, 999_999, 1_000_000, rangeDst[:0], tmp[:0], &qs)
			if skipped != 97 {
				b.Fatalf("skipped=%d", skipped)
			}
		}
	})
	b.Run("SealedAndHot_SumColI64", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if _, cnt, _ := snap.SumColI64(1, &qs); cnt == 0 {
				b.Fatal("zero")
			}
		}
	})
}
