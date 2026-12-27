package store

import (
	"bytes"
	"fmt"
	"math"
	"reflect"
	"testing"

	"github.com/thesyncim/vibedb/internal/paxblock"
)

func hasPtrField(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Ptr, reflect.UnsafePointer, reflect.Slice, reflect.Map, reflect.Func, reflect.Chan, reflect.Interface, reflect.String:
		return true
	case reflect.Array:
		return hasPtrField(t.Elem())
	case reflect.Struct:
		for i := 0; i < t.NumField(); i++ {
			if hasPtrField(t.Field(i).Type) {
				return true
			}
		}
	}
	return false
}

func buildInMemBenchTable(t testing.TB, rows int) (*InMemColumnarTable, *InMemSnapshot) {
	t.Helper()
	tbl, err := NewInMemColumnarTable(InMemSchema{
		PKCol: 0,
		Cols: []InMemColSpec{
			{Name: "id", Kind: InMemColInt64},
			{Name: "grp", Kind: InMemColInt64},
			{Name: "price_cents", Kind: InMemColInt64},
			{Name: "active", Kind: InMemColBool},
			{Name: "region", Kind: InMemColDictString},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	regions := [][]byte{
		[]byte("us-east-1"),
		[]byte("us-west-2"),
		[]byte("eu-west-1"),
		[]byte("eu-central-1"),
		[]byte("ap-northeast-1"),
		[]byte("ap-southeast-1"),
		[]byte("sa-east-1"),
		[]byte("ca-central-1"),
	}
	b := tbl.NewBuilder()
	for i := range rows {
		b.SetInt64(0, int64(i+1))
		b.SetInt64(1, int64((i*7)%100))
		b.SetInt64(2, int64(100+(i*37)%50000))
		b.SetBool(3, i&1 == 0)
		b.SetDictBytes(4, regions[i&7])
		b.CommitRow()
	}
	snap, err := b.Publish()
	if err != nil {
		t.Fatal(err)
	}
	return tbl, snap
}

func TestInMemColumnarPointerFreeAndParity(t *testing.T) {
	// Verify core index structs are strictly pointer-free (noscan).
	if hasPtrField(reflect.TypeOf(inMemSwissGroup{})) {
		t.Fatal("inMemSwissGroup must be pointer-free")
	}

	const rows = 5000
	tbl, snap := buildInMemBenchTable(t, rows)
	stats := snap.Stats()
	if stats.CompressionRatio < 4.0 {
		t.Fatalf("expected >= 4.0x RAM savings vs raw JSON, got %.2fx (%d B vs %d B JSON)",
			stats.CompressionRatio, stats.TotalBytes, stats.RawJSONBytes)
	}
	t.Logf("InMemStats: rows=%d stripes=%d data=%dB idx=%dB total=%dB rawJSON=%dB ratio=%.2fx",
		stats.Rows, stats.Stripes, stats.DataBytes, stats.IndexBytes, stats.TotalBytes, stats.RawJSONBytes, stats.CompressionRatio)

	// Point lookup parity across all rows.
	for i := range rows {
		pk := int64(i + 1)
		rowID, ok := snap.LookupInt64PK(pk)
		if !ok || int(rowID) != i {
			t.Fatalf("LookupInt64PK(%d) = (%d, %v), want (%d, true)", pk, rowID, ok, i)
		}
		gotP, ok := snap.GetInt64(2, rowID)
		wantP := int64(100 + (i*37)%50000)
		if !ok || gotP != wantP {
			t.Fatalf("GetInt64(price, %d) = (%d, %v), want (%d, true)", rowID, gotP, ok, wantP)
		}
		if _, ok := snap.GetDictBytes(4, rowID); !ok {
			t.Fatalf("GetDictBytes(region, %d) missing", rowID)
		}
	}
	if _, ok := snap.LookupInt64PK(999999); ok {
		t.Fatal("unexpected hit for absent PK")
	}

	// Range scan & FilterSumInt64 parity vs naive reference.
	var wantCount, wantSum int64
	var wantIDs []uint32
	for i := range rows {
		g := int64((i * 7) % 100)
		if g >= 10 && g <= 39 {
			wantCount++
			wantSum += int64(100 + (i*37)%50000)
			wantIDs = append(wantIDs, uint32(i))
		}
	}
	gotCount, gotSum := snap.FilterSumInt64(1, 10, 39, 2)
	if gotCount != wantCount || gotSum != wantSum {
		t.Fatalf("FilterSumInt64 = (%d, %d), want (%d, %d)", gotCount, gotSum, wantCount, wantSum)
	}
	gotIDs := snap.RangeScanInt64(1, 10, 39, nil)
	if len(gotIDs) != len(wantIDs) {
		t.Fatalf("RangeScanInt64 len = %d, want %d", len(gotIDs), len(wantIDs))
	}

	// GroupByDictSumInt64 parity.
	var counts, sums [8]int64
	if !snap.GroupByDictSumInt64(4, 2, counts[:], sums[:]) {
		t.Fatal("GroupByDictSumInt64 failed")
	}
	var wantC, wantS [8]int64
	for i := range rows {
		wantC[i&7]++
		wantS[i&7] += int64(100 + (i*37)%50000)
	}
	if counts != wantC || sums != wantS {
		t.Fatalf("GroupByDictSumInt64 mismatch:\n got c=%v s=%v\nwant c=%v s=%v", counts, sums, wantC, wantS)
	}

	// COW Delete preserves old snapshot immutability.
	oldSnap := tbl.Snapshot()
	if !tbl.Delete(42) {
		t.Fatal("Delete(42) returned false")
	}
	if _, ok := oldSnap.LookupInt64PK(42); !ok {
		t.Fatal("old snapshot mutated by Delete")
	}
	newSnap := tbl.Snapshot()
	if _, ok := newSnap.LookupInt64PK(42); ok {
		t.Fatal("new snapshot still contains deleted PK 42")
	}
	c2, _ := newSnap.FilterSumInt64(1, 0, 99, 2)
	if c2 != rows-1 {
		t.Fatalf("live count after delete = %d, want %d", c2, rows-1)
	}

	// Warm zero-alloc gates.
	var rangeBuf = make([]uint32, 0, rows)
	if allocs := testing.AllocsPerRun(100, func() {
		s := tbl.Snapshot()
		id, ok := s.LookupInt64PK(1234)
		if !ok {
			panic("missing")
		}
		if _, ok := s.GetInt64(2, id); !ok {
			panic("missing col")
		}
	}); allocs != 0 {
		t.Fatalf("warm Lookup+GetInt64 allocated %.2f allocs/run, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(50, func() {
		if c, _ := newSnap.FilterSumInt64(1, 10, 39, 2); c != wantCount {
			panic(fmt.Sprintf("bad count %d", c))
		}
	}); allocs != 0 {
		t.Fatalf("warm FilterSumInt64 allocated %.2f allocs/run, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(50, func() {
		out := newSnap.RangeScanInt64(1, 10, 39, rangeBuf[:0])
		if len(out) != len(wantIDs) {
			panic("bad range len")
		}
	}); allocs != 0 {
		t.Fatalf("warm RangeScanInt64 allocated %.2f allocs/run, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(50, func() {
		if !newSnap.GroupByDictSumInt64(4, 2, counts[:], sums[:]) {
			panic("group by failed")
		}
	}); allocs != 0 {
		t.Fatalf("warm GroupByDictSumInt64 allocated %.2f allocs/run, want 0", allocs)
	}

	// Duplicate PK rejection.
	dupTbl, _ := NewInMemColumnarTable(InMemSchema{PKCol: 0, Cols: []InMemColSpec{{Name: "id", Kind: InMemColInt64}}})
	db := dupTbl.NewBuilder()
	db.SetInt64(0, 7)
	db.CommitRow()
	db.SetInt64(0, 7)
	db.CommitRow()
	if _, err := db.Publish(); err != ErrInMemDuplicatePK {
		t.Fatalf("expected ErrInMemDuplicatePK, got %v", err)
	}

	// Nullable columns parity.
	nTbl, _ := NewInMemColumnarTable(InMemSchema{
		PKCol: -1,
		Cols: []InMemColSpec{
			{Name: "x", Kind: InMemColInt64},
			{Name: "s", Kind: InMemColDictString},
		},
	})
	nb := nTbl.NewBuilder()
	nb.SetInt64(0, 10)
	nb.SetDictBytes(1, []byte("ok"))
	nb.CommitRow()
	nb.CommitRow() // all NULL row
	nSnap, err := nb.Publish()
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := nSnap.GetInt64(0, 1); ok {
		t.Fatal("expected NULL int64")
	}
	if v, ok := nSnap.GetDictBytes(1, 0); !ok || !bytes.Equal(v, []byte("ok")) {
		t.Fatalf("GetDictBytes(1, 0) = (%q, %v), want (\"ok\", true)", v, ok)
	}
	if _, ok := nSnap.GetDictBytes(1, 1); ok {
		t.Fatal("expected NULL dict string")
	}
}

func TestInMemSnapshotToPAXTableParity(t *testing.T) {
	const rows = 2500
	tbl, _ := buildInMemBenchTable(t, rows)
	// Delete one row to ensure tombstones are omitted on conversion.
	if !tbl.Delete(42) {
		t.Fatal("Delete(42) failed")
	}
	liveSnap := tbl.Snapshot()
	paxTbl, err := liveSnap.ToPAXTable(1024)
	if err != nil {
		t.Fatalf("ToPAXTable: %v", err)
	}
	if paxTbl.RowCount() != rows-1 {
		t.Fatalf("paxTbl.RowCount = %d, want %d", paxTbl.RowCount(), rows-1)
	}
	if paxTbl.SealedBlockCount() != 2 || paxTbl.HotRowCount() != rows-1-2048 {
		t.Fatalf("unexpected block split: sealed=%d hot=%d", paxTbl.SealedBlockCount(), paxTbl.HotRowCount())
	}
	paxSnap := paxTbl.Snapshot()
	if got := paxTbl.ToInMemSchema(); len(got.Cols) != len(liveSnap.schema.Cols) {
		t.Fatalf("ToInMemSchema col count mismatch")
	}
	_, wantSum := liveSnap.FilterSumInt64(1, 0, 99, 2)
	var qs paxblock.QueryScratch
	gotSum, gotCnt, err := paxSnap.SumColI64(2, &qs)
	if err != nil || gotCnt != rows-1 || gotSum != wantSum {
		t.Fatalf("SumColI64 = (%d, %d, %v), want (%d, %d, nil)", gotSum, gotCnt, err, wantSum, rows-1)
	}
	if _, found, err := paxSnap.LookupPK(42, &qs); err != nil || found {
		t.Fatalf("deleted PK 42 unexpectedly present in PAXTable")
	}
	if _, found, err := paxSnap.LookupPK(1234, &qs); err != nil || !found {
		t.Fatalf("expected PK 1234 in PAXTable")
	}
}

func TestInMemValidityBoundaries(t *testing.T) {
	tbl, err := NewInMemColumnarTable(InMemSchema{
		PKCol: -1,
		Cols:  []InMemColSpec{{Name: "score", Kind: InMemColFloat64}, {Name: "flag", Kind: InMemColBool}},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, rows := range []int{63, 64, 65, InMemStripeSize, InMemStripeSize + 1} {
		for _, missing := range []int{-1, 0, 63, 64, rows - 1} {
			b := tbl.NewBuilder()
			for i := range rows {
				if i != missing {
					b.SetFloat64(0, float64(i)+0.5)
					b.SetBool(1, i%2 == 0)
				}
				b.CommitRow()
			}
			snap, err := b.Publish()
			if err != nil {
				t.Fatal(err)
			}
			for i := range rows {
				valid := i != missing
				score, ok := snap.Float64(0, i)
				if ok != valid || snap.IsNull(0, i) == valid || (ok && score != float64(i)+0.5) {
					t.Fatalf("rows=%d missing=%d Float64(%d) = %v, %v", rows, missing, i, score, ok)
				}
				flag, ok := snap.Bool(1, i)
				if ok != valid || snap.IsNull(1, i) == valid || (ok && flag != (i%2 == 0)) {
					t.Fatalf("rows=%d missing=%d Bool(%d) = %v, %v", rows, missing, i, flag, ok)
				}
			}
		}
	}
}

func TestInMemColumnarBoundsAndOverflow(t *testing.T) {
	schema := InMemSchema{
		Cols: []InMemColSpec{
			{Name: "id", Kind: InMemColInt64},
			{Name: "val", Kind: InMemColInt64},
			{Name: "tag", Kind: InMemColDictString},
		},
		PKCol: 0,
	}
	tbl, err := NewInMemColumnarTable(schema)
	if err != nil {
		t.Fatalf("NewInMemColumnarTable: %v", err)
	}
	vals := []int64{-100, -50, 0, 50, 100}
	b := tbl.NewBuilder()
	for i, v := range vals {
		b.SetInt64(0, int64(i+1))
		b.SetInt64(1, v)
		b.SetDictBytes(2, []byte("t"))
		b.CommitRow()
	}
	snap, err := b.Publish()
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	// Signed int64 subtraction overflow: fBase < 0, hi == math.MaxInt64.
	c, s := snap.FilterSumInt64(1, -100, math.MaxInt64, 1)
	if c != int64(len(vals)) || s != 0 {
		t.Fatalf("FilterSumInt64(-100, MaxInt64) = (%d, %d), want (%d, 0)", c, s, len(vals))
	}
	c, s = snap.FilterSumInt64(1, math.MinInt64, 50, 1)
	if c != 4 || s != -100 {
		t.Fatalf("FilterSumInt64(MinInt64, 50) = (%d, %d), want (4, -100)", c, s)
	}
	// Bounds and column-kind guards must fail closed without panicking.
	if _, ok := snap.GetInt64(-1, 0); ok {
		t.Fatal("GetInt64(-1) succeeded")
	}
	if _, ok := snap.GetInt64(2, 0); ok {
		t.Fatal("GetInt64 on dict string col succeeded")
	}
	if _, ok := snap.GetDictBytes(1, 0); ok {
		t.Fatal("GetDictBytes on int64 col succeeded")
	}
	if c, s := snap.FilterSumInt64(-1, 0, 1, 1); c != 0 || s != 0 {
		t.Fatal("FilterSumInt64(-1) returned non-zero")
	}
	if c, s := snap.FilterSumInt64(2, 0, 1, 1); c != 0 || s != 0 {
		t.Fatal("FilterSumInt64 on dict string col returned non-zero")
	}
	var dc, ds [4]int64
	if snap.GroupByDictSumInt64(1, 1, dc[:], ds[:]) {
		t.Fatal("GroupByDictSumInt64 with int64 dictCol succeeded")
	}
	if snap.GroupByDictSumInt64(2, 2, dc[:], ds[:]) {
		t.Fatal("GroupByDictSumInt64 with dict string sumCol succeeded")
	}
	if snap.GroupByDictSumInt64(99, 1, dc[:], ds[:]) {
		t.Fatal("GroupByDictSumInt64 out-of-bounds col succeeded")
	}
}

func BenchmarkInMemColumnar(b *testing.B) {
	const rows = 100_000
	tbl, snap := buildInMemBenchTable(b, rows)
	stats := snap.Stats()

	b.Run("PointLookupPK", func(b *testing.B) {
		b.ReportAllocs()
		for i := range b.N {
			s := tbl.Snapshot()
			id, ok := s.LookupInt64PK(int64(i%rows) + 1)
			if !ok {
				b.Fatal("miss")
			}
			_, _ = s.GetInt64(2, id)
		}
	})
	b.Run("FilterSum_50pct", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			c, _ := snap.FilterSumInt64(1, 0, 49, 2)
			if c == 0 {
				b.Fatal("empty")
			}
		}
		b.ReportMetric(float64(rows)*float64(b.N)/b.Elapsed().Seconds()/1e9, "Brows/s")
	})
	b.Run("FilterSum_ZoneMapSkip", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			c, _ := snap.FilterSumInt64(0, 50_000, 60_000, 2)
			if c == 0 {
				b.Fatal("empty")
			}
		}
		b.ReportMetric(float64(rows)*float64(b.N)/b.Elapsed().Seconds()/1e9, "Brows/s")
	})
	b.Run("GroupByDictSum", func(b *testing.B) {
		var counts, sums [8]int64
		b.ReportAllocs()
		for range b.N {
			if !snap.GroupByDictSumInt64(4, 2, counts[:], sums[:]) {
				b.Fatal("fail")
			}
		}
		b.ReportMetric(float64(rows)*float64(b.N)/b.Elapsed().Seconds()/1e9, "Brows/s")
	})
	b.Logf("100k rows: total=%dB (%.2f B/row) vs rawJSON=%dB (%.2fx smaller)",
		stats.TotalBytes, float64(stats.TotalBytes)/float64(rows), stats.RawJSONBytes, stats.CompressionRatio)
}
