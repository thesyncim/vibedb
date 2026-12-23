package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"slices"
	"testing"
)

func buildDML1TestLeaf(tb testing.TB, rows int) (schema VPK1Schema, raw []byte, view VPK1View, cols []VPK1ColumnInput) {
	tb.Helper()
	schema = VPK1Schema{
		Cols: []VPK1ColSchema{
			{Name: "id", Kind: VPK1Int64},
			{Name: "bucket", Kind: VPK1Int64},
			{Name: "amount", Kind: VPK1Int64},
			{Name: "price", Kind: VPK1Float64},
			{Name: "active", Kind: VPK1Bool},
			{Name: "tag", Kind: VPK1String},
		},
	}
	ids := make([]int64, rows)
	buckets := make([]int64, rows)
	amounts := make([]int64, rows)
	prices := make([]float64, rows)
	actives := make([]bool, rows)
	tags := make([][]byte, rows)
	vInt := make([]bool, rows)
	vAmt := make([]bool, rows)
	vStr := make([]bool, rows)
	for i := range rows {
		ids[i] = int64(i)
		buckets[i] = int64(i % 20)
		amounts[i] = int64((i*7 + 3) % 1000)
		prices[i] = float64(i%500) * 0.25
		actives[i] = i%2 == 0
		tags[i] = []byte(fmt.Sprintf("tag-%02d", i%16))
		vInt[i] = true
		vAmt[i] = i%37 != 0 // include real NULLs in sumCol!
		vStr[i] = i%29 != 0
	}
	cols = []VPK1ColumnInput{
		{Ints: ids, Valid: vInt},
		{Ints: buckets, Valid: vInt},
		{Ints: amounts, Valid: vAmt},
		{Floats: prices, Valid: vInt},
		{Bools: actives, Valid: vInt},
		{Strings: tags, Valid: vStr},
	}
	var sc VPK1EncodeScratch
	raw, err := EncodeVPK1Into(nil, schema, true, cols, &sc)
	if err != nil {
		tb.Fatal(err)
	}
	if err := OpenVPK1Into(raw, schema.Hash(), &view); err != nil {
		tb.Fatal(err)
	}
	return schema, raw, view, cols
}

func naiveFilterSum(p *DML1PatchLog, base *VPK1View, filterCol int, lo, hi int64, sumCol int, snapTx uint64) (cnt, sum int64) {
	for r := range base.Rows() {
		alive, fv, fok := p.GetInt64(base, filterCol, r, snapTx)
		if !alive || !fok || fv < lo || fv > hi {
			continue
		}
		_, sv, sok := p.GetInt64(base, sumCol, r, snapTx)
		if sok {
			cnt++
			sum += sv
		}
	}
	return cnt, sum
}

func TestDML1MVCCSnapshotIsolationAndCompaction(t *testing.T) {
	const rows = 512
	schema, _, base, _ := buildDML1TestLeaf(t, rows)
	p, err := NewDML1PatchLog(rows, uint16(len(schema.Cols)), schema.Hash())
	if err != nil {
		t.Fatal(err)
	}

	// Clean leaf parity (nil and empty patch log).
	var nilP *DML1PatchLog
	wc, ws := base.FilterSumInt64(1, 5, 10, 2)
	if c, s := nilP.FilterSumInt64(&base, 1, 5, 10, 2, 0); c != wc || s != ws {
		t.Fatalf("nil patch FilterSum mismatch: got (%d,%d) want (%d,%d)", c, s, wc, ws)
	}
	if c, s := p.FilterSumInt64(&base, 1, 5, 10, 2, 0); c != wc || s != ws {
		t.Fatalf("empty patch FilterSum mismatch: got (%d,%d) want (%d,%d)", c, s, wc, ws)
	}

	// Tx 10: multi-column updates on row 5 (moves into bucket 7, updates amount/price/bool/tag).
	if err := p.UpdateInt64(5, 1, 10, 7); err != nil {
		t.Fatal(err)
	}
	if err := p.UpdateInt64(5, 2, 10, 9000); err != nil {
		t.Fatal(err)
	}
	if err := p.UpdateFloat64(5, 3, 10, 123.5); err != nil {
		t.Fatal(err)
	}
	if err := p.UpdateBool(5, 4, 10, true); err != nil {
		t.Fatal(err)
	}
	if err := p.UpdateBytes(5, 5, 10, []byte("tx10-updated")); err != nil {
		t.Fatal(err)
	}
	// Tx 10: set row 37's NULL amount to non-NULL 500 and move row 7 out of range.
	if err := p.UpdateInt64(37, 1, 10, 6); err != nil {
		t.Fatal(err)
	}
	if err := p.UpdateInt64(37, 2, 10, 500); err != nil {
		t.Fatal(err)
	}
	if err := p.UpdateInt64(7, 1, 10, 19); err != nil {
		t.Fatal(err)
	}
	// Tx 20: update row 5 again, delete row 25, set row 6 amount to NULL.
	if err := p.UpdateInt64(5, 2, 20, 4000); err != nil {
		t.Fatal(err)
	}
	if err := p.Delete(25, 20); err != nil {
		t.Fatal(err)
	}
	if err := p.UpdateNull(6, 2, 20); err != nil {
		t.Fatal(err)
	}
	// Tx 30: delete-then-reinsert row 25 with fresh value (Restore THEN Set*).
	if err := p.Restore(25, 30); err != nil {
		t.Fatal(err)
	}
	if err := p.UpdateInt64(25, 1, 30, 8); err != nil {
		t.Fatal(err)
	}
	if err := p.UpdateInt64(25, 2, 30, 777); err != nil {
		t.Fatal(err)
	}
	if err := p.UpdateBytes(25, 5, 30, []byte("reinserted-tx30")); err != nil {
		t.Fatal(err)
	}
	// Tx 40: update-then-delete row 5 permanently.
	if err := p.Delete(5, 40); err != nil {
		t.Fatal(err)
	}

	// Verify exact MVCC visibility at every snapshot cut: 5, 15, 25, 35, 45.
	for _, snap := range []uint64{5, 15, 25, 35, 45} {
		gotC, gotS := p.FilterSumInt64(&base, 1, 5, 10, 2, snap)
		wantC, wantS := naiveFilterSum(p, &base, 1, 5, 10, 2, snap)
		if gotC != wantC || gotS != wantS {
			t.Fatalf("snap=%d FilterSum mismatch: got (%d,%d) want (%d,%d)", snap, gotC, gotS, wantC, wantS)
		}
	}

	// Point checks across snapshot cuts.
	_, amt15, ok := p.GetInt64(&base, 2, 5, 15)
	if !ok || amt15 != 9000 {
		t.Fatalf("snap=15 row=5 amt got (%d,%v), want (9000,true)", amt15, ok)
	}
	_, amt25, ok := p.GetInt64(&base, 2, 5, 25)
	if !ok || amt25 != 4000 {
		t.Fatalf("snap=25 row=5 amt got (%d,%v), want (4000,true)", amt25, ok)
	}
	alive45, _, _ := p.GetInt64(&base, 2, 5, 45)
	if alive45 {
		t.Fatalf("snap=45 row=5 should be deleted")
	}
	alive25del, _, _ := p.GetInt64(&base, 2, 25, 25)
	if alive25del {
		t.Fatalf("snap=25 row=25 should be deleted")
	}
	alive35res, amt35res, ok := p.GetInt64(&base, 2, 25, 35)
	if !alive35res || !ok || amt35res != 777 {
		t.Fatalf("snap=35 row=25 reinserted amt got (%v,%d,%v)", alive35res, amt35res, ok)
	}
	var sb []byte
	_, sb, ok = p.GetStringInto(&base, 5, 25, 35, sb[:0])
	if !ok || string(sb) != "reinserted-tx30" {
		t.Fatalf("snap=35 row=25 tag got (%q,%v)", sb, ok)
	}
	_, pr15, ok := p.GetFloat64(&base, 3, 5, 15)
	if !ok || pr15 != 123.5 {
		t.Fatalf("snap=15 row=5 price got (%v,%v)", pr15, ok)
	}
	_, b15, ok := p.GetBool(&base, 4, 5, 15)
	if !ok || !b15 {
		t.Fatalf("snap=15 row=5 active got (%v,%v)", b15, ok)
	}

	// Non-monotonic txID must fail cleanly.
	if err := p.UpdateInt64(1, 2, 10, 1); err != ErrDML1NonMonotonicTx {
		t.Fatalf("expected ErrDML1NonMonotonicTx, got %v", err)
	}
	// Out-of-bounds row/col must fail cleanly.
	if err := p.UpdateInt64(rows, 2, 50, 1); err != ErrDML1InvalidRow {
		t.Fatalf("expected ErrDML1InvalidRow on row OOB, got %v", err)
	}
	if err := p.UpdateInt64(0, uint16(len(schema.Cols)), 50, 1); err != ErrDML1InvalidRow {
		t.Fatalf("expected ErrDML1InvalidRow on col OOB, got %v", err)
	}

	// Serialize + deserialize round-trip with strict schema hash check.
	ser, err := p.MarshalAppend(nil)
	if err != nil {
		t.Fatal(err)
	}
	p2, err := UnmarshalDML1(ser, schema.Hash())
	if err != nil {
		t.Fatal(err)
	}
	for _, snap := range []uint64{5, 15, 25, 35, 45} {
		c1, s1 := p.FilterSumInt64(&base, 1, 5, 10, 2, snap)
		c2, s2 := p2.FilterSumInt64(&base, 1, 5, 10, 2, snap)
		if c1 != c2 || s1 != s2 {
			t.Fatalf("reopened snap=%d mismatch: (%d,%d) vs (%d,%d)", snap, c1, s1, c2, s2)
		}
	}

	// Compaction into clean VPK1 leaf at snap=45 (1 deleted row: row 5).
	var encSc VPK1EncodeScratch
	compRaw, liveRows, err := p2.CompactToVPK1Into(&base, schema, true, 45, nil, &encSc)
	if err != nil {
		t.Fatal(err)
	}
	if liveRows != rows-1 {
		t.Fatalf("compacted liveRows=%d, want %d", liveRows, rows-1)
	}
	var compView VPK1View
	if err := OpenVPK1Into(compRaw, schema.Hash(), &compView); err != nil {
		t.Fatal(err)
	}
	cc, cs := compView.FilterSumInt64(1, 5, 10, 2)
	wc45, ws45 := p2.FilterSumInt64(&base, 1, 5, 10, 2, 45)
	if cc != wc45 || cs != ws45 {
		t.Fatalf("compacted FilterSum mismatch: got (%d,%d) want (%d,%d)", cc, cs, wc45, ws45)
	}
}

func TestDML1FailClosedCorruption(t *testing.T) {
	schema, _, base, _ := buildDML1TestLeaf(t, 64)
	p, err := NewDML1PatchLog(64, uint16(len(schema.Cols)), schema.Hash())
	if err != nil {
		t.Fatal(err)
	}
	_ = p.UpdateBytes(3, 5, 1, []byte("hello"))
	_ = p.Delete(9, 2)
	valid, err := p.MarshalAppend(nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := UnmarshalDML1(valid, schema.Hash()); err != nil {
		t.Fatalf("valid DML1 failed: %v", err)
	}
	if _, err := UnmarshalDML1(valid, schema.Hash()^1); err != ErrDML1SchemaMismatch {
		t.Fatalf("expected schema mismatch, got %v", err)
	}
	for _, cut := range []int{0, 1, 16, 31, 32, len(valid) - 1} {
		if _, err := UnmarshalDML1(valid[:cut], 0); err == nil {
			t.Fatalf("expected error on truncation len=%d", cut)
		}
	}
	if _, err := UnmarshalDML1(append(slices.Clone(valid), 0), 0); err == nil {
		t.Fatalf("expected error on trailing byte")
	}
	for _, pos := range []int{0, 4, 6, 8, 12, 16, 20, 28, 32, len(valid) - 1} {
		bad := slices.Clone(valid)
		bad[pos] ^= 0x01
		if _, err := UnmarshalDML1(bad, 0); err == nil {
			t.Fatalf("expected error on bit-flip at offset %d", pos)
		}
	}
	// Forged CRC with invalid rowID.
	forged := slices.Clone(valid)
	binary.LittleEndian.PutUint32(forged[dml1HdrLen+16:dml1HdrLen+20], uint32(base.Rows()+5))
	sum := dml1CRC32(forged[:dml1CRCOffset], forged[dml1HdrLen:])
	binary.LittleEndian.PutUint32(forged[dml1CRCOffset:dml1HdrLen], sum)
	if _, err := UnmarshalDML1(forged, 0); err == nil {
		t.Fatalf("expected error on forged CRC invalid rowID")
	}
	// Forged CRC with OOB string length.
	forgedStr := slices.Clone(valid)
	binary.LittleEndian.PutUint64(forgedStr[dml1HdrLen+8:dml1HdrLen+16], uint64(0)|(uint64(999)<<32))
	sumStr := dml1CRC32(forgedStr[:dml1CRCOffset], forgedStr[dml1HdrLen:])
	binary.LittleEndian.PutUint32(forgedStr[dml1CRCOffset:dml1HdrLen], sumStr)
	if _, err := UnmarshalDML1(forgedStr, 0); err == nil {
		t.Fatalf("expected error on forged CRC OOB string slice")
	}
	if !bytes.Equal(valid[:4], []byte("DML1")) {
		t.Fatalf("bad magic")
	}
}

func TestDML1ZeroAllocsWarm(t *testing.T) {
	schema, _, base, _ := buildDML1TestLeaf(t, 4096)
	p, err := NewDML1PatchLog(4096, uint16(len(schema.Cols)), schema.Hash())
	if err != nil {
		t.Fatal(err)
	}
	p.Reserve(64, 256)
	for i := range 16 {
		_ = p.UpdateInt64(uint32(i*100), 2, uint64(i+1), int64(1000+i))
	}
	_ = p.UpdateBytes(7, 5, 20, []byte("warm-str"))
	var sb []byte

	for _, tc := range []struct {
		name string
		fn   func()
	}{
		{"GetInt64_unpatched", func() { _, _, _ = p.GetInt64(&base, 2, 123, 100) }},
		{"GetInt64_patched", func() { _, _, _ = p.GetInt64(&base, 2, 200, 100) }},
		{"GetString_patched", func() { _, sb, _ = p.GetStringInto(&base, 5, 7, 100, sb[:0]) }},
		{"FilterSumInt64_delta", func() { _, _ = p.FilterSumInt64(&base, 1, 2, 8, 2, 100) }},
		{"UpdateInt64_and_Reset", func() {
			p.Reset()
			_ = p.UpdateInt64(42, 2, 1, 999)
		}},
	} {
		for range 5 {
			tc.fn()
		}
		if allocs := testing.AllocsPerRun(100, tc.fn); allocs != 0 {
			t.Fatalf("%s warm allocs = %.2f, want 0", tc.name, allocs)
		}
	}
}

func BenchmarkDML1VsVPK1Rewrite(b *testing.B) {
	const rows = 4096
	schema, _, base, cols := buildDML1TestLeaf(b, rows)

	b.Run("vpk1_full_leaf_rewrite_1row", func(b *testing.B) {
		var sc VPK1EncodeScratch
		var dst []byte
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			cols[2].Ints[i%rows] = int64(i)
			var err error
			dst, err = EncodeVPK1Into(dst[:0], schema, true, cols, &sc)
			if err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("dml1_o1_update_1row", func(b *testing.B) {
		p, err := NewDML1PatchLog(rows, uint16(len(schema.Cols)), schema.Hash())
		if err != nil {
			b.Fatal(err)
		}
		p.Reserve(16, 64)
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			p.Reset()
			if err := p.UpdateInt64(uint32(i%rows), 2, uint64(i+1), int64(i)); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("scan_clean_vpk1_4096r", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			_, _ = base.FilterSumInt64(1, 2, 10, 2)
		}
	})

	b.Run("scan_dml1_16_patched_4096r", func(b *testing.B) {
		p, err := NewDML1PatchLog(rows, uint16(len(schema.Cols)), schema.Hash())
		if err != nil {
			b.Fatal(err)
		}
		for i := range 16 {
			_ = p.UpdateInt64(uint32(i*250), 2, uint64(i+1), int64(500+i))
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			_, _ = p.FilterSumInt64(&base, 1, 2, 10, 2, 100)
		}
	})
}
