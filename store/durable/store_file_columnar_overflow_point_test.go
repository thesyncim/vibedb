package durable

import (
	"fmt"
	"os"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibekit/orderedkey"
)

func buildDualOverflow64ColTable(tb testing.TB, rows int) (*Table, [][]byte, func()) {
	tb.Helper()
	path := tb.TempDir() + "/ov64_uuid.vjc"
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		tb.Fatal(err)
	}

	specs := make([]columnbatch.ColSpec, 64)
	specs[0] = columnbatch.ColSpec{Name: "tenant_id", Type: columnbatch.TypeInt64}
	specs[1] = columnbatch.ColSpec{Name: "u1", Type: columnbatch.TypeBytes}
	specs[2] = columnbatch.ColSpec{Name: "u2", Type: columnbatch.TypeBytes}
	for c := 3; c < 64; c++ {
		if c%3 == 0 {
			specs[c] = columnbatch.ColSpec{Name: fmt.Sprintf("i%d", c), Type: columnbatch.TypeInt64}
		} else if c%3 == 1 {
			specs[c] = columnbatch.ColSpec{Name: fmt.Sprintf("f%d", c), Type: columnbatch.TypeFloat64}
		} else {
			specs[c] = columnbatch.ColSpec{Name: fmt.Sprintf("s%d", c), Type: columnbatch.TypeBytes}
		}
	}

	tbl, err := Create(f, Options{
		ColumnarCols: specs,
		Durability:   DurabilitySync,
	})
	if err != nil {
		_ = f.Close()
		tb.Fatal(err)
	}

	var wb columnbatch.WideBatch
	wb.ResetSchema(specs...)
	nw := columnbatch.NullWords(rows)
	for c := range wb.Cols {
		wb.Cols[c].Rows = rows
		wb.Cols[c].Nulls = make([]uint64, nw)
		switch specs[c].Type {
		case columnbatch.TypeInt64:
			wb.Cols[c].I64 = make([]int64, rows)
		case columnbatch.TypeFloat64:
			wb.Cols[c].F64 = make([]float64, rows)
		case columnbatch.TypeBytes:
			wb.Cols[c].Refs = make([]uint64, rows)
		}
	}
	keys := make([][]byte, rows)
	var kbuf [128]byte
	setStr := func(c, r int, s string) {
		off := len(wb.Cols[c].Arena)
		wb.Cols[c].Arena = append(wb.Cols[c].Arena, s...)
		wb.Cols[c].Refs[r] = columnbatch.PackRef(off, len(s))
	}
	for i := range rows {
		tid := int64(i / 256)
		u1 := fmt.Sprintf("%08x-%04x-4%03x-8%03x-%012x", i, (i*31)&0xffff, (i*17)&0xfff, (i*13)&0xfff, uint64(i)*0x9e3779b97f4a&0xffffffffffff)
		u2 := fmt.Sprintf("%08x-%04x-4%03x-a%03x-%012x", i^0x5a5a5a, (i*53)&0xffff, (i*23)&0xfff, (i*7)&0xfff, uint64(i)*0xbf58476d1ce4&0xffffffffffff)
		k := orderedkey.AppendInt64Ascending(kbuf[:0], tid)
		k, _ = orderedkey.AppendString(k, []byte(u1), orderedkey.Ascending)
		k, _ = orderedkey.AppendString(k, []byte(u2), orderedkey.Ascending)
		kc := make([]byte, len(k))
		copy(kc, k)
		keys[i] = kc

		wb.Cols[0].I64[i] = tid
		setStr(1, i, u1)
		setStr(2, i, u2)
		for c := 3; c < 64; c++ {
			if c%3 == 0 {
				wb.Cols[c].I64[i] = int64(i)*100 + int64(c)
			} else if c%3 == 1 {
				wb.Cols[c].F64[i] = float64(i+c) * 0.25
			} else {
				// Moderate entropy text so overflow pages exercise both raw and LZ4 paths.
				setStr(c, i, fmt.Sprintf("payload-col-%02d-row-%06d-tag-%d", c, i, i%19))
			}
		}
	}
	wb.Rows = rows
	if err := tbl.PutColumnarWideBatch(keys, &wb, nil, []int{5, 8, 11}); err != nil {
		_ = tbl.Close()
		_ = f.Close()
		tb.Fatalf("PutColumnarWideBatch: %v", err)
	}
	cleanup := func() {
		_ = tbl.Close()
		_ = f.Close()
	}
	return tbl, keys, cleanup
}

func TestColumnarOverflowSelectivePoint(t *testing.T) {
	const rows = 4096
	tbl, keys, cleanup := buildDualOverflow64ColTable(t, rows)
	defer cleanup()

	fullDst := columnbatch.GetBatch()
	defer columnbatch.PutBatch(fullDst)
	selDst := columnbatch.GetBatch()
	defer columnbatch.PutBatch(selDst)

	proj := []int{3, 5}
	for _, idx := range []int{0, 1, 15, 16, 17, 511, 2048, 4094, 4095} {
		okFull, err := tbl.GetColumnarInto(keys[idx], nil, fullDst)
		if err != nil || !okFull || fullDst.Rows != 1 {
			t.Fatalf("full(%d): ok=%v rows=%d err=%v", idx, okFull, fullDst.Rows, err)
		}
		okSel, err := tbl.GetColumnarInto(keys[idx], proj, selDst)
		if err != nil || !okSel || selDst.Rows != 1 || len(selDst.Cols) != 2 {
			t.Fatalf("sel(%d): ok=%v rows=%d cols=%d err=%v", idx, okSel, selDst.Rows, len(selDst.Cols), err)
		}
		if selDst.Cols[0].I64[0] != fullDst.Cols[3].I64[0] {
			t.Fatalf("row %d col 3 mismatch: got %d want %d", idx, selDst.Cols[0].I64[0], fullDst.Cols[3].I64[0])
		}
		if string(selDst.Cols[1].Bytes(0)) != string(fullDst.Cols[5].Bytes(0)) {
			t.Fatalf("row %d col 5 mismatch: got %q want %q", idx, selDst.Cols[1].Bytes(0), fullDst.Cols[5].Bytes(0))
		}
		// 0-col existence check reads zero stripe pages.
		okEmpty, err := tbl.GetColumnarInto(keys[idx], []int{}, selDst)
		if err != nil || !okEmpty || selDst.Rows != 1 || len(selDst.Cols) != 0 {
			t.Fatalf("empty-proj(%d): ok=%v rows=%d cols=%d err=%v", idx, okEmpty, selDst.Rows, len(selDst.Cols), err)
		}
	}

	// Verify authoritative misses (before first key, between keys, after last key).
	var kbuf [128]byte
	missKey := orderedkey.AppendInt64Ascending(kbuf[:0], 2)
	missKey, _ = orderedkey.AppendString(missKey, []byte("ffffffff-ffff-4fff-8fff-ffffffffffff"), orderedkey.Ascending)
	missKey, _ = orderedkey.AppendString(missKey, []byte("ffffffff-ffff-4fff-afff-ffffffffffff"), orderedkey.Ascending)
	if ok, err := tbl.GetColumnarInto(missKey, proj, selDst); err != nil || ok {
		t.Fatalf("miss: ok=%v err=%v", ok, err)
	}

	// Warm 0 allocs/op on selective overflow point read.
	if !raceDetectorEnabled {
		if ok, err := tbl.GetColumnarInto(keys[2048], proj, selDst); err != nil || !ok {
			t.Fatalf("warmup: ok=%v err=%v", ok, err)
		}
		allocs := testing.AllocsPerRun(200, func() {
			ok, err := tbl.GetColumnarInto(keys[2048], proj, selDst)
			if err != nil || !ok {
				t.Fatalf("hot selective overflow point: ok=%v err=%v", ok, err)
			}
		})
		if allocs != 0 {
			t.Fatalf("selective overflow point warm allocs = %.2f, want 0", allocs)
		}
	}
}

func BenchmarkColumnarOverflowSelectivePoint(b *testing.B) {
	const rows = 4096
	tbl, keys, cleanup := buildDualOverflow64ColTable(b, rows)
	defer cleanup()

	dst := columnbatch.GetBatch()
	defer columnbatch.PutBatch(dst)
	proj := []int{5}

	b.Run("FullAllCols", func(b *testing.B) {
		if _, err := tbl.GetColumnarInto(keys[2048], nil, dst); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			k := keys[(i*997)%len(keys)]
			ok, err := tbl.GetColumnarInto(k, nil, dst)
			if err != nil || !ok {
				b.Fatalf("ok=%v err=%v", ok, err)
			}
		}
	})
	b.Run("Selective1Col", func(b *testing.B) {
		if _, err := tbl.GetColumnarInto(keys[2048], proj, dst); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			k := keys[(i*997)%len(keys)]
			ok, err := tbl.GetColumnarInto(k, proj, dst)
			if err != nil || !ok {
				b.Fatalf("ok=%v err=%v", ok, err)
			}
		}
	})
}
