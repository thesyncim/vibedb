package storeio

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"math"
	"slices"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/internal/bitmap"
)

func buildWideTestTable(tb testing.TB, rows int) (*ColumnSwapTable, []ColumnKind) {
	tb.Helper()
	// 16-column wide relational table (10 int64, 4 float64, 2 variable-width string/bytes).
	const nCols = 16
	schema := make([]ColumnKind, nCols)
	for i := range 10 {
		schema[i] = ColumnInt64
	}
	for i := 10; i < 14; i++ {
		schema[i] = ColumnFloat64
	}
	schema[14] = ColumnBytes
	schema[15] = ColumnBytes

	chunks := make([]*ColumnChunk, nCols)
	ints := make([]int64, rows)
	floats := make([]float64, rows)
	strs := make([][]byte, rows)
	for i := range 10 {
		for r := range rows {
			if i == 0 {
				ints[r] = int64(r) // primary id
			} else if i == 1 {
				ints[r] = int64(r % 100) // bucket predicate column
			} else {
				ints[r] = int64(r*3 + i*7)
			}
		}
		ch, err := BuildInt64Chunk(1, ints)
		if err != nil {
			tb.Fatal(err)
		}
		chunks[i] = ch
	}
	for i := 10; i < 14; i++ {
		for r := range rows {
			floats[r] = float64(r%1000)*0.5 + float64(i)
		}
		ch, err := BuildFloat64Chunk(1, floats)
		if err != nil {
			tb.Fatal(err)
		}
		chunks[i] = ch
	}
	statusPool := [][]byte{[]byte("active"), []byte("pending"), []byte("review")}
	tagPool := [][]byte{[]byte("region-us-east-1"), []byte("region-eu-west-1"), []byte("region-ap-south-1")}
	for r := range rows {
		strs[r] = statusPool[r%3]
	}
	ch14, err := BuildBytesChunk(1, strs)
	if err != nil {
		tb.Fatal(err)
	}
	chunks[14] = ch14
	for r := range rows {
		strs[r] = tagPool[r%3]
	}
	ch15, err := BuildBytesChunk(1, strs)
	if err != nil {
		tb.Fatal(err)
	}
	chunks[15] = ch15

	tbl, err := NewColumnSwapTable(schema, uint32(rows), chunks)
	if err != nil {
		tb.Fatal(err)
	}
	return tbl, schema
}

func TestColumnSwapMVCCAndZeroCopySharing(t *testing.T) {
	const rows = 100_000
	tbl, _ := buildWideTestTable(t, rows)

	snap1 := tbl.AcquireSnapshot()
	defer snap1.Release()

	// Select buckets [10, 29] (20% of rows) via internal/bitmap.
	var mask bitmap.Bitmap
	var bmSc bitmap.Scratch
	if err := PredicateRangeInt64Into(snap1.Chunk(1), 10, 29, &mask, &bmSc); err != nil {
		t.Fatal(err)
	}
	if mask.Card != 20_000 {
		t.Fatalf("expected 20,000 matched rows, got %d", mask.Card)
	}

	// Mutate ONLY 3 of 16 columns: col 2 (int64 +10), col 10 (float64 *1.5), col 14 (bytes='archived').
	muts := []ColumnMutation{
		{Col: 2, Op: MutAddInt64, DeltaInt: 10},
		{Col: 10, Op: MutScaleFloat64, DeltaFloat: 1.5},
		{Col: 14, Op: MutSetBytes, ValueBytes: []byte("archived")},
	}
	staged, err := tbl.StageBulkUpdate(&mask, muts)
	if err != nil {
		t.Fatal(err)
	}
	stats, err := staged.Commit()
	if err != nil {
		t.Fatal(err)
	}
	if stats.ColumnsSwapped != 3 || stats.ColumnsUnchanged != 13 {
		t.Fatalf("unexpected column counts: %+v", stats)
	}
	if stats.WriteAmpReduction() < 5.0 {
		t.Fatalf("expected >5x write-amp reduction, got %.2fx (%d / %d B)",
			stats.WriteAmpReduction(), stats.BytesWritten, stats.FullTableBytes)
	}
	t.Logf("3/16 column swap: written=%d B vs full=%d B (%.2fx write-amp reduction)",
		stats.BytesWritten, stats.FullTableBytes, stats.WriteAmpReduction())

	snap2 := tbl.AcquireSnapshot()
	defer snap2.Release()

	// Verify ALL 13 untouched columns are literally the exact same pointer (100% zero-copy!).
	for c := range 16 {
		if c == 2 || c == 10 || c == 14 {
			if snap2.Chunk(c) == snap1.Chunk(c) {
				t.Fatalf("mutated col %d unexpectedly reused old chunk pointer", c)
			}
			continue
		}
		if snap2.Chunk(c) != snap1.Chunk(c) {
			t.Fatalf("untouched col %d was copied instead of sharing pointer", c)
		}
	}

	// Verify exact MVCC snapshot parity: snap1 sees pre-update, snap2 sees post-update.
	for r := range uint32(rows) {
		match := (r%100) >= 10 && (r%100) <= 29
		oldI := snap1.Chunk(2).Int64At(r)
		newI := snap2.Chunk(2).Int64At(r)
		wantI := oldI
		if match {
			wantI += 10
		}
		if newI != wantI {
			t.Fatalf("row %d col 2: got %d want %d", r, newI, wantI)
		}
		oldF := snap1.Chunk(10).Float64At(r)
		newF := snap2.Chunk(10).Float64At(r)
		wantF := oldF
		if match {
			wantF *= 1.5
		}
		if math.Float64bits(newF) != math.Float64bits(wantF) {
			t.Fatalf("row %d col 10: got %v want %v", r, newF, wantF)
		}
		newS := snap2.Chunk(14).BytesAt(r)
		wantS := snap1.Chunk(14).BytesAt(r)
		if match {
			wantS = []byte("archived")
		}
		if !bytes.Equal(newS, wantS) {
			t.Fatalf("row %d col 14: got %q want %q", r, newS, wantS)
		}
	}

	// Rollback-by-pointer-drop: stage another swap and abort it.
	aborted, err := tbl.StageBulkUpdate(&mask, []ColumnMutation{{Col: 2, Op: MutSetInt64, DeltaInt: -999}})
	if err != nil {
		t.Fatal(err)
	}
	aborted.Rollback()
	snap3 := tbl.AcquireSnapshot()
	defer snap3.Release()
	if snap3.Version() != snap2.Version() || snap3.Chunk(2) != snap2.Chunk(2) {
		t.Fatalf("rollback modified live manifest: v=%d want %d", snap3.Version(), snap2.Version())
	}

	// Stale commit conflict detection.
	staleStage, err := tbl.StageBulkUpdate(&mask, []ColumnMutation{{Col: 3, Op: MutAddInt64, DeltaInt: 1}})
	if err != nil {
		t.Fatal(err)
	}
	freshStage, err := tbl.StageBulkUpdate(&mask, []ColumnMutation{{Col: 4, Op: MutAddInt64, DeltaInt: 1}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := freshStage.Commit(); err != nil {
		t.Fatal(err)
	}
	if _, err := staleStage.Commit(); err != ErrVCSWStaleVersion {
		t.Fatalf("expected ErrVCSWStaleVersion, got %v", err)
	}

	// Verify serialized VCSW chunks round-trip cleanly.
	for _, c := range []int{2, 10, 14} {
		dec, err := UnmarshalColumnChunk(snap2.Chunk(c).Raw())
		if err != nil {
			t.Fatalf("UnmarshalColumnChunk col %d: %v", c, err)
		}
		if dec.Version != snap2.Chunk(c).Version || dec.Rows != snap2.Chunk(c).Rows {
			t.Fatalf("round-trip metadata mismatch col %d", c)
		}
	}
}

func TestColumnSwapFailClosedCorruption(t *testing.T) {
	cInt, err := BuildInt64Chunk(7, []int64{1, 2, 3, 4})
	if err != nil {
		t.Fatal(err)
	}
	cStr, err := BuildBytesChunk(7, [][]byte{[]byte("a"), []byte("bb"), []byte("ccc")})
	if err != nil {
		t.Fatal(err)
	}
	for _, raw := range [][]byte{cInt.Raw(), cStr.Raw()} {
		if _, err := UnmarshalColumnChunk(raw); err != nil {
			t.Fatalf("valid VCSW rejected: %v", err)
		}
		for _, cut := range []int{0, 4, vcswHeaderSize - 1, len(raw) - 1} {
			if _, err := UnmarshalColumnChunk(raw[:cut]); err == nil {
				t.Fatalf("expected error on truncation len=%d", cut)
			}
		}
		if _, err := UnmarshalColumnChunk(append(slices.Clone(raw), 0)); err == nil {
			t.Fatal("expected error on trailing byte")
		}
		badCRC := slices.Clone(raw)
		badCRC[vcswHeaderSize] ^= 1
		if _, err := UnmarshalColumnChunk(badCRC); err == nil {
			t.Fatal("expected error on CRC mismatch")
		}
	}
	// Forged CRC with non-monotonic string offsets must fail closed.
	forged := slices.Clone(cStr.Raw())
	binary.LittleEndian.PutUint32(forged[vcswHeaderSize+4:vcswHeaderSize+8], 5)
	binary.LittleEndian.PutUint32(forged[vcswHeaderSize+8:vcswHeaderSize+12], 2)
	crc := crc32.Checksum(forged[:len(forged)-vcswCRCSize], vcswCRCTable)
	binary.LittleEndian.PutUint32(forged[len(forged)-vcswCRCSize:], crc)
	if _, err := UnmarshalColumnChunk(forged); err == nil {
		t.Fatal("expected error on non-monotonic offsets with valid CRC")
	}
}

func TestColumnSwapConcurrentReadersAndZeroAllocsWarm(t *testing.T) {
	const rows = 16_384
	tbl, _ := buildWideTestTable(t, rows)
	snap := tbl.AcquireSnapshot()
	var mask bitmap.Bitmap
	var sc ColumnSwapScratch
	if err := PredicateRangeInt64Into(snap.Chunk(1), 0, 9, &mask, &sc.BM); err != nil {
		t.Fatal(err)
	}
	snap.Release()

	// Concurrent readers vs writer under -race.
	var wg sync.WaitGroup
	done := make(chan struct{})
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-done:
					return
				default:
					s := tbl.AcquireSnapshot()
					_ = s.Chunk(2).Int64At(10)
					_ = s.Chunk(14).BytesAt(10)
					s.Release()
				}
			}
		}()
	}
	for i := range 20 {
		st, err := tbl.StageBulkUpdate(&mask, []ColumnMutation{{Col: 2, Op: MutAddInt64, DeltaInt: int64(i + 1)}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := st.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	close(done)
	wg.Wait()

	// Strict 0.00 allocs/run warm via ApplyBulkUpdateInto.
	muts := []ColumnMutation{
		{Col: 2, Op: MutAddInt64, DeltaInt: 1},
		{Col: 14, Op: MutSetBytes, ValueBytes: []byte("archived")},
	}
	// Warm twice to fill both alternating manifest scratch slots.
	for range 2 {
		if _, err := tbl.ApplyBulkUpdateInto(&mask, muts, &sc); err != nil {
			t.Fatal(err)
		}
	}
	allocs := testing.AllocsPerRun(50, func() {
		if _, err := tbl.ApplyBulkUpdateInto(&mask, muts, &sc); err != nil {
			panic(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("ApplyBulkUpdateInto warm allocated %.2f allocs/run, want 0.00", allocs)
	}
}

func BenchmarkColumnSwap1MRows16Cols(b *testing.B) {
	const rows = 1_000_000
	tbl, schema := buildWideTestTable(b, rows)
	snap := tbl.AcquireSnapshot()
	var mask bitmap.Bitmap
	var sc ColumnSwapScratch
	if err := PredicateRangeInt64Into(snap.Chunk(1), 0, 19, &mask, &sc.BM); err != nil {
		b.Fatal(err)
	}
	fullBytes := snap.Manifest().FullByteSize()
	snap.Release()

	b.Run("FullRowRewrite_16Cols", func(b *testing.B) {
		var allMuts []ColumnMutation
		allMuts = append(allMuts, ColumnMutation{Col: 2, Op: MutAddInt64, DeltaInt: 10})
		for c := range schema {
			if c == 2 {
				continue
			}
			switch schema[c] {
			case ColumnInt64:
				allMuts = append(allMuts, ColumnMutation{Col: c, Op: MutAddInt64, DeltaInt: 0})
			case ColumnFloat64:
				allMuts = append(allMuts, ColumnMutation{Col: c, Op: MutAddFloat64, DeltaFloat: 0})
			case ColumnBytes:
				allMuts = append(allMuts, ColumnMutation{Col: c, Op: MutSetBytes, ValueBytes: []byte("archived")})
			}
		}
		var rwSc ColumnSwapScratch
		if _, err := tbl.ApplyBulkUpdateInto(&mask, allMuts, &rwSc); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		var lastWritten int64
		for range b.N {
			st, err := tbl.ApplyBulkUpdateInto(&mask, allMuts, &rwSc)
			if err != nil {
				b.Fatal(err)
			}
			lastWritten = st.BytesWritten
		}
		b.ReportMetric(float64(lastWritten)/(1024*1024), "MiB/upd")
	})

	for _, tc := range []struct {
		name string
		muts []ColumnMutation
	}{
		{"VCSW_1Col_Int64Add10", []ColumnMutation{
			{Col: 2, Op: MutAddInt64, DeltaInt: 10},
		}},
		{"VCSW_1Col_BytesArchived", []ColumnMutation{
			{Col: 14, Op: MutSetBytes, ValueBytes: []byte("archived")},
		}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			st0, err := tbl.ApplyBulkUpdateInto(&mask, tc.muts, &sc)
			if err != nil {
				b.Fatal(err)
			}
			b.Logf("%s: written=%d B vs full=%d B (%.2fx less I/O/WAL!)",
				tc.name, st0.BytesWritten, fullBytes, st0.WriteAmpReduction())
			b.ReportAllocs()
			b.ResetTimer()
			var lastWritten int64
			for range b.N {
				st, err := tbl.ApplyBulkUpdateInto(&mask, tc.muts, &sc)
				if err != nil {
					b.Fatal(err)
				}
				lastWritten = st.BytesWritten
			}
			b.ReportMetric(float64(lastWritten)/(1024*1024), "MiB/upd")
			b.ReportMetric(float64(fullBytes)/float64(lastWritten), "x_less_io")
		})
	}
}
