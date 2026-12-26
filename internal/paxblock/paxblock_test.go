package paxblock

import (
	"bytes"
	"encoding/binary"
	"math"
	"reflect"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/crc32c"
)

func typeHasPointer(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Ptr, reflect.UnsafePointer, reflect.Slice, reflect.Map, reflect.Chan, reflect.Func, reflect.Interface, reflect.String:
		return true
	case reflect.Array:
		return typeHasPointer(t.Elem())
	case reflect.Struct:
		for i := range t.NumField() {
			if typeHasPointer(t.Field(i).Type) {
				return true
			}
		}
	}
	return false
}

func makeTestBlock(tb testing.TB, rows int, withNulls bool, withFloat bool) *Block {
	tb.Helper()
	var schema []ColSchema
	if withFloat {
		schema = []ColSchema{
			{Kind: ColInt64, Nullable: false},     // 0: pk
			{Kind: ColInt64, Nullable: withNulls}, // 1: metric
			{Kind: ColFloat64, Nullable: false},   // 2: price
			{Kind: ColBool, Nullable: withNulls},  // 3: active
			{Kind: ColBytes, Nullable: withNulls}, // 4: region
		}
	} else {
		schema = []ColSchema{
			{Kind: ColInt64, Nullable: false},     // 0: pk
			{Kind: ColInt64, Nullable: withNulls}, // 1: metric
			{Kind: ColBool, Nullable: withNulls},  // 2: active
			{Kind: ColBytes, Nullable: withNulls}, // 3: region
		}
	}
	b, err := NewBlock(schema, 0, rows)
	if err != nil {
		tb.Fatal(err)
	}
	regions := [][]byte{
		[]byte("us-east-1"),
		[]byte("eu-central-1"),
		[]byte("ap-south-1"),
		[]byte("us-west-2"),
	}
	for i := range rows {
		r, err := b.ReserveRow()
		if err != nil {
			tb.Fatal(err)
		}
		pk := int64(10_000 + i*7)
		if err := b.SetInt64(0, r, pk); err != nil {
			tb.Fatal(err)
		}
		if withNulls && i%19 == 0 {
			if err := b.SetNull(1, r); err != nil {
				tb.Fatal(err)
			}
		} else {
			if err := b.SetInt64(1, r, int64(500+(i*13)%1000)); err != nil {
				tb.Fatal(err)
			}
		}
		boolCol := 2
		strCol := 3
		if withFloat {
			if err := b.SetFloat64(2, r, 12.5+float64(i%50)*0.25); err != nil {
				tb.Fatal(err)
			}
			boolCol = 3
			strCol = 4
		}
		if withNulls && i%23 == 0 {
			if err := b.SetNull(boolCol, r); err != nil {
				tb.Fatal(err)
			}
		} else {
			if err := b.SetBool(boolCol, r, i%3 == 0); err != nil {
				tb.Fatal(err)
			}
		}
		if withNulls && i%29 == 0 {
			if err := b.SetNull(strCol, r); err != nil {
				tb.Fatal(err)
			}
		} else {
			if err := b.SetBytes(strCol, r, regions[i%len(regions)]); err != nil {
				tb.Fatal(err)
			}
		}
	}
	return b
}

func TestPAXBlockPointerFree(t *testing.T) {
	if typeHasPointer(reflect.TypeOf(ZoneMap{})) {
		t.Fatal("ZoneMap contains a Go pointer")
	}
	if typeHasPointer(reflect.TypeOf(ColSchema{})) {
		t.Fatal("ColSchema contains a Go pointer")
	}
}

func TestPAXBlockHotVsSealedParityAndSnapshot(t *testing.T) {
	for _, tc := range []struct {
		name      string
		rows      int
		withNulls bool
		withFloat bool
	}{
		{"256_nullfree_float_CTR1", 256, false, true},
		{"1024_nullfree_float_CTR1", 1024, false, true},
		{"1024_nullable_XCR1", 1024, true, false},
		{"256_nullable_float_Raw", 256, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := makeTestBlock(t, tc.rows, tc.withNulls, tc.withFloat)
			if b.IsSealed() {
				t.Fatal("new block must start hot")
			}
			if err := b.SetInt64(0, 0, 10_000); err != nil {
				t.Fatalf("idempotent same-row PK update failed: %v", err)
			}
			if err := b.SetInt64(0, 1, 10_000); err != ErrDuplicatePK {
				t.Fatalf("expected ErrDuplicatePK, got %v", err)
			}

			// Capture hot results across entire unified query surface.
			var qs QueryScratch
			var hotScan []uint16
			hotScan, hotSkip, err := b.ScanRange(1, 600, 900, hotScan[:0], &qs)
			if err != nil || hotSkip {
				t.Fatalf("hot ScanRange failed: skip=%v err=%v", hotSkip, err)
			}
			hotScanCopy := slices.Clone(hotScan)
			boolCol := 2
			strCol := 3
			if tc.withFloat {
				boolCol = 3
				strCol = 4
			}
			hotBool, _, err := b.ScanRange(boolCol, 1, 1, nil, &qs)
			if err != nil {
				t.Fatal(err)
			}
			hotSum, hotCnt, err := b.SumColI64(1, &qs)
			if err != nil {
				t.Fatal(err)
			}
			if !b.CanSkipZoneMap(1, 99999, 100000) || b.CanSkipZoneMap(1, 600, 900) {
				t.Fatal("hot zone-map skip mismatch")
			}
			if tc.withFloat && (!b.CanSkipZoneMapF64(2, 9999.0, 10000.0) || b.CanSkipZoneMapF64(2, 12.0, 15.0)) {
				t.Fatal("hot float zone-map skip mismatch")
			}
			type cellSnap struct {
				i1   int64
				i1N  bool
				f2   float64
				bVal bool
				bN   bool
				sVal []byte
				sN   bool
			}
			hotCells := make([]cellSnap, tc.rows)
			var sb []byte
			for r := range tc.rows {
				i1, i1N, err := b.ReadCellI64(1, r, &qs)
				if err != nil {
					t.Fatal(err)
				}
				var f2 float64
				if tc.withFloat {
					f2, _, err = b.ReadCellF64(2, r, &qs)
					if err != nil {
						t.Fatal(err)
					}
				}
				bv, bN, err := b.ReadCellBool(boolCol, r, &qs)
				if err != nil {
					t.Fatal(err)
				}
				sb, sN, err := b.ReadCellBytesInto(strCol, r, sb[:0], &qs)
				if err != nil {
					t.Fatal(err)
				}
				hotCells[r] = cellSnap{i1: i1, i1N: i1N, f2: f2, bVal: bv, bN: bN, sVal: slices.Clone(sb), sN: sN}
			}

			// Seal synchronously (zero background goroutines).
			var ss SealScratch
			sealed, st, err := b.Seal(&ss)
			if err != nil {
				t.Fatalf("Seal: %v", err)
			}
			t.Logf("%s: backend=%d raw=%d B -> sealed=%d B (%.2fx) [uct=%d bff=%d post=%d]",
				tc.name, st.Backend, st.RawBytes, st.SealedBytes, st.Ratio(),
				st.UCTBytes, st.PKFilterBytes, st.PostingsBytes)

			// Mutation on sealed block must fail cleanly.
			if _, err := b.ReserveRow(); err != ErrBlockSealed {
				t.Fatalf("expected ErrBlockSealed, got %v", err)
			}

			// Verify zero-encode raw snapshot round-trip.
			rawSnap, err := b.WriteRawSealedBlock(nil)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(rawSnap, sealed) {
				t.Fatal("WriteRawSealedBlock did not copy sealed bytes verbatim")
			}
			var sink bytes.Buffer
			nw, err := b.WriteRawSealedTo(&sink)
			if err != nil || int(nw) != len(sealed) || !bytes.Equal(sink.Bytes(), sealed) {
				t.Fatalf("WriteRawSealedTo mismatch: n=%d err=%v", nw, err)
			}
			if err := VerifyRawSealedBlock(rawSnap); err != nil {
				t.Fatalf("VerifyRawSealedBlock: %v", err)
			}
			var loaded Block
			if err := LoadRawSealedBlock(rawSnap, &loaded); err != nil {
				t.Fatalf("LoadRawSealedBlock: %v", err)
			}

			// Verify exact parity on BOTH b (sealed) and loaded (snapshot copy).
			for label, target := range map[string]*Block{"sealed": b, "snapshot": &loaded} {
				var q QueryScratch
				if !target.CanSkipZoneMap(1, 99999, 100000) || target.CanSkipZoneMap(1, 600, 900) {
					t.Fatalf("%s zone-map mismatch", label)
				}
				if tc.withFloat && (!target.CanSkipZoneMapF64(2, 9999.0, 10000.0) || target.CanSkipZoneMapF64(2, 12.0, 15.0)) {
					t.Fatalf("%s float zone-map mismatch", label)
				}
				// Every PK hit & non-existent miss.
				for i := range tc.rows {
					pk := int64(10_000 + i*7)
					row, found, err := target.LookupPK(pk, &q)
					if err != nil || !found || row != i {
						t.Fatalf("%s LookupPK(%d) = (%d,%v,%v), want (%d,true,nil)", label, pk, row, found, err, i)
					}
				}
				for miss := int64(10_001); miss < 10_500; miss += 7 {
					if _, found, err := target.LookupPK(miss, &q); err != nil || found {
						t.Fatalf("%s false hit for missing PK %d", label, miss)
					}
				}
				// Range scan parity + skipped flag.
				gotScan, skipped, err := target.ScanRange(1, 600, 900, nil, &q)
				if err != nil || skipped || !slices.Equal(gotScan, hotScanCopy) {
					t.Fatalf("%s ScanRange parity mismatch (skipped=%v err=%v)", label, skipped, err)
				}
				if _, skipped, err := target.ScanRange(1, 99999, 100000, nil, &q); err != nil || !skipped {
					t.Fatalf("%s expected zone-map skip", label)
				}
				gotBool, _, err := target.ScanRange(boolCol, 1, 1, nil, &q)
				if err != nil || !slices.Equal(gotBool, hotBool) {
					t.Fatalf("%s bool mini-posting parity mismatch", label)
				}
				gotSum, gotCnt, err := target.SumColI64(1, &q)
				if err != nil || gotSum != hotSum || gotCnt != hotCnt {
					t.Fatalf("%s SumColI64 mismatch: got (%d,%d) want (%d,%d)", label, gotSum, gotCnt, hotSum, hotCnt)
				}
				// Cell-by-cell parity.
				for r := range tc.rows {
					i1, i1N, err := target.ReadCellI64(1, r, &q)
					if err != nil || i1N != hotCells[r].i1N || (!i1N && i1 != hotCells[r].i1) {
						t.Fatalf("%s row %d int mismatch", label, r)
					}
					if tc.withFloat {
						f2, _, err := target.ReadCellF64(2, r, &q)
						if err != nil || math.Float64bits(f2) != math.Float64bits(hotCells[r].f2) {
							t.Fatalf("%s row %d float mismatch", label, r)
						}
					}
					bv, bN, err := target.ReadCellBool(boolCol, r, &q)
					if err != nil || bN != hotCells[r].bN || (!bN && bv != hotCells[r].bVal) {
						t.Fatalf("%s row %d bool mismatch", label, r)
					}
					sb, sN, err := target.ReadCellBytesInto(strCol, r, sb[:0], &q)
					if err != nil || sN != hotCells[r].sN || (!sN && !bytes.Equal(sb, hotCells[r].sVal)) {
						t.Fatalf("%s row %d bytes mismatch", label, r)
					}
				}
			}
		})
	}
}

func TestPAXBlockFailClosedCorruptionMatrix(t *testing.T) {
	b := makeTestBlock(t, 256, false, true)
	var ss SealScratch
	raw, _, err := b.Seal(&ss)
	if err != nil {
		t.Fatal(err)
	}
	valid := slices.Clone(raw)

	// Truncation at every prefix up to len-1.
	for _, cut := range []int{0, 1, 16, paxHeaderLen - 1, paxHeaderLen, paxHeaderLen + 20, len(valid) - 5, len(valid) - 1} {
		var dst Block
		if err := LoadRawSealedBlock(valid[:cut], &dst); err == nil {
			t.Fatalf("truncation len=%d unexpectedly succeeded", cut)
		}
	}
	// Trailing byte rejected.
	var dst Block
	if err := LoadRawSealedBlock(append(slices.Clone(valid), 0x00), &dst); err == nil {
		t.Fatal("trailing byte unexpectedly succeeded")
	}
	// Every single byte offset bit-flip must fail closed.
	for off := range len(valid) {
		bad := slices.Clone(valid)
		bad[off] ^= 0x01
		if err := VerifyRawSealedBlock(bad); err == nil {
			t.Fatalf("bit-flip at offset %d unexpectedly passed VerifyRawSealedBlock", off)
		}
	}
	// Forged CRC with invalid zone map (min > max) must fail closed.
	forged := slices.Clone(valid)
	binary.LittleEndian.PutUint64(forged[paxHeaderLen+4:paxHeaderLen+12], 500)
	binary.LittleEndian.PutUint64(forged[paxHeaderLen+12:paxHeaderLen+20], 100)
	bodyEnd := len(forged) - paxTrailerLen
	binary.LittleEndian.PutUint32(forged[bodyEnd:], crc32c.Checksum(forged[paxHeaderLen:bodyEnd]))
	if err := VerifyRawSealedBlock(forged); err == nil {
		t.Fatal("forged CRC min>max zone map unexpectedly succeeded")
	}
	// Forged header CRC with bad pkCol must fail closed.
	badPK := slices.Clone(valid)
	binary.LittleEndian.PutUint32(badPK[12:16], 99)
	binary.LittleEndian.PutUint32(badPK[28:32], crc32c.Checksum(badPK[0:28]))
	if err := VerifyRawSealedBlock(badPK); err == nil {
		t.Fatal("forged header with OOB pkCol unexpectedly succeeded")
	}
}

func TestPAXBlockZeroAllocsWarm(t *testing.T) {
	hot := makeTestBlock(t, 1024, false, true)
	sealed := makeTestBlock(t, 1024, false, true)
	var ss SealScratch
	raw, _, err := sealed.Seal(&ss)
	if err != nil {
		t.Fatal(err)
	}
	var qs QueryScratch
	var loaded Block
	var snapBuf = make([]byte, len(raw))
	var scanDst = make([]uint16, 0, 1024)

	for _, tc := range []struct {
		name string
		fn   func()
	}{
		{"hot_LookupPK_hit", func() { _, _, _ = hot.LookupPK(10_000+500*7, &qs) }},
		{"hot_LookupPK_miss", func() { _, _, _ = hot.LookupPK(999_999, &qs) }},
		{"hot_CanSkipZoneMap", func() { _ = hot.CanSkipZoneMap(1, 99999, 100000) }},
		{"sealed_CanSkipZoneMap", func() { _ = sealed.CanSkipZoneMap(1, 99999, 100000) }},
		{"sealed_LookupPK_miss_BFF1", func() { _, _, _ = sealed.LookupPK(10_001+50*7, &qs) }},
		{"sealed_LookupPK_hit", func() { _, _, _ = sealed.LookupPK(10_000+500*7, &qs) }},
		{"sealed_VerifyRaw", func() { _ = VerifyRawSealedBlock(raw) }},
		{"sealed_WriteRawSnapshot", func() { snapBuf, _ = sealed.WriteRawSealedBlock(snapBuf[:0]) }},
		{"sealed_LoadRawSnapshot", func() { _ = LoadRawSealedBlock(raw, &loaded) }},
		{"sealed_SumColI64", func() { _, _, _ = sealed.SumColI64(1, &qs) }},
		{"sealed_ScanRange", func() { scanDst, _, _ = sealed.ScanRange(1, 600, 900, scanDst[:0], &qs) }},
	} {
		for range 5 {
			tc.fn()
		}
		if allocs := testing.AllocsPerRun(50, tc.fn); allocs != 0 {
			t.Fatalf("%s warm allocs = %.2f, want 0.00", tc.name, allocs)
		}
	}
}

func BenchmarkPAXBlock(b *testing.B) {
	hot := makeTestBlock(b, 1024, false, true)
	sealed := makeTestBlock(b, 1024, false, true)
	var ss SealScratch
	raw, st, err := sealed.Seal(&ss)
	if err != nil {
		b.Fatal(err)
	}
	b.Logf("1024 rows: raw=%d B -> sealed=%d B (%.2fx) [uct=%d bff=%d post=%d]",
		st.RawBytes, st.SealedBytes, st.Ratio(), st.UCTBytes, st.PKFilterBytes, st.PostingsBytes)

	var qs QueryScratch
	snapBuf := make([]byte, len(raw))
	var loaded Block
	var scanDst = make([]uint16, 0, 1024)

	b.Run("Hot_LookupPK_Hit", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			_, _, _ = hot.LookupPK(int64(10_000+(i%1024)*7), &qs)
		}
	})
	b.Run("Hot_LookupPK_Miss", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			_, _, _ = hot.LookupPK(int64(10_001+(i%1024)*7), &qs)
		}
	})
	b.Run("Sealed_ZoneMapSkip", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			_ = sealed.CanSkipZoneMap(1, 99999, 100000)
		}
	})
	b.Run("Sealed_LookupPK_Miss_BFF1", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			_, _, _ = sealed.LookupPK(int64(10_001+(i%1024)*7), &qs)
		}
	})
	b.Run("Sealed_LookupPK_Hit", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			_, _, _ = sealed.LookupPK(int64(10_000+(i%1024)*7), &qs)
		}
	})
	b.Run("Sealed_WriteRawSnapshot", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			snapBuf, _ = sealed.WriteRawSealedBlock(snapBuf[:0])
		}
	})
	b.Run("Sealed_LoadRawSnapshot", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			_ = LoadRawSealedBlock(raw, &loaded)
		}
	})
	b.Run("Sealed_SumColI64", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			_, _, _ = sealed.SumColI64(1, &qs)
		}
	})
	b.Run("Sealed_ScanRange", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			scanDst, _, _ = sealed.ScanRange(1, 600, 900, scanDst[:0], &qs)
		}
	})
}

func TestQueryScratchNoStaleCacheAcrossReset(t *testing.T) {
	schema := []ColSchema{{Kind: ColInt64}, {Kind: ColInt64}}
	blk, err := NewBlock(schema, 0, 8)
	if err != nil {
		t.Fatal(err)
	}
	var sc SealScratch
	var qs QueryScratch

	fillAndSeal := func(pk, val int64) {
		blk.Reset()
		r, err := blk.ReserveRow()
		if err != nil {
			t.Fatal(err)
		}
		if err := blk.SetInt64(0, r, pk); err != nil {
			t.Fatal(err)
		}
		if err := blk.SetInt64(1, r, val); err != nil {
			t.Fatal(err)
		}
		if _, _, err := blk.Seal(&sc); err != nil {
			t.Fatal(err)
		}
	}

	fillAndSeal(10, 100)
	got, _, err := blk.ReadCellI64(1, 0, &qs)
	if err != nil || got != 100 {
		t.Fatalf("first block read = %d, %v; want 100", got, err)
	}

	fillAndSeal(20, 200)
	got, _, err = blk.ReadCellI64(1, 0, &qs)
	if err != nil || got != 200 {
		t.Fatalf("second block read after Reset+Seal = %d, %v; want 200", got, err)
	}
}

func TestPKOverwriteAndSetNullRemoveOldEntry(t *testing.T) {
	schema := []ColSchema{{Kind: ColInt64, Nullable: true}, {Kind: ColInt64}}
	blk, err := NewBlock(schema, 0, 8)
	if err != nil {
		t.Fatal(err)
	}
	r, err := blk.ReserveRow()
	if err != nil {
		t.Fatal(err)
	}
	if err := blk.SetInt64(0, r, 10); err != nil {
		t.Fatal(err)
	}
	if err := blk.SetInt64(0, r, 20); err != nil {
		t.Fatal(err)
	}
	if _, found, err := blk.LookupPK(10, nil); err != nil || found {
		t.Fatalf("old PK 10 still found after overwrite: found=%v err=%v", found, err)
	}
	if gotRow, found, err := blk.LookupPK(20, nil); err != nil || !found || gotRow != r {
		t.Fatalf("new PK 20 lookup = (%d, %v, %v), want (%d, true, nil)", gotRow, found, err, r)
	}
	if err := blk.SetNull(0, r); err != nil {
		t.Fatal(err)
	}
	if _, found, err := blk.LookupPK(20, nil); err != nil || found {
		t.Fatalf("PK 20 still found after SetNull: found=%v err=%v", found, err)
	}
}
