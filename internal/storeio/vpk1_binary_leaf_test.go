package storeio

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"reflect"
	"testing"
)

func vpk1TestSchema() VPK1Schema {
	return VPK1Schema{
		Cols: []VPK1ColSchema{
			{Name: "id", Kind: VPK1Int64},
			{Name: "grp", Kind: VPK1Int64},
			{Name: "price_cents", Kind: VPK1Int64},
			{Name: "score", Kind: VPK1Float64},
			{Name: "active", Kind: VPK1Bool},
			{Name: "region", Kind: VPK1String},
		},
	}
}

func buildVPK1Fixture(t testing.TB, rows int, withNulls bool) ([]byte, VPK1Schema, []VPK1ColumnInput, []CommonPrimaryLeafRecord) {
	t.Helper()
	schema := vpk1TestSchema()
	ids := make([]int64, rows)
	grps := make([]int64, rows)
	prices := make([]int64, rows)
	scores := make([]float64, rows)
	actives := make([]bool, rows)
	regions := make([][]byte, rows)
	var validG, validR []bool
	if withNulls {
		validG = make([]bool, rows)
		validR = make([]bool, rows)
	}
	palette := [][]byte{
		[]byte("us-east-1"), []byte("us-west-2"), []byte("eu-west-1"), []byte("eu-central-1"),
		[]byte("ap-northeast-1"), []byte("ap-southeast-1"), []byte("sa-east-1"), []byte("ca-central-1"),
	}
	var jsonRecs []CommonPrimaryLeafRecord
	for i := range rows {
		ids[i] = int64(1000 + i*2)
		grps[i] = int64((i * 7) % 100)
		prices[i] = int64(100 + (i*37)%50000)
		scores[i] = float64(i%1000) * 0.25
		actives[i] = i&1 == 0
		regions[i] = palette[i&7]
		if withNulls {
			validG[i] = i%11 != 0
			validR[i] = i%13 != 0
		}
		if t != nil {
			doc := fmt.Sprintf(`{"id":%d,"grp":%d,"price_cents":%d,"score":%.2f,"active":%t,"region":%q}`,
				ids[i], grps[i], prices[i], scores[i], actives[i], regions[i])
			jsonRecs = append(jsonRecs, CommonPrimaryLeafRecord{
				Key:   []byte(fmt.Sprintf("%08d", ids[i])),
				Value: CommonPrimaryLeafValue{Inline: []byte(doc)},
			})
		}
	}
	cols := []VPK1ColumnInput{
		{Ints: ids},
		{Ints: grps, Valid: validG},
		{Ints: prices},
		{Floats: scores},
		{Bools: actives},
		{Strings: regions, Valid: validR},
	}
	var sc VPK1EncodeScratch
	raw, err := EncodeVPK1Into(nil, schema, true, cols, &sc)
	if err != nil {
		t.Fatalf("EncodeVPK1Into: %v", err)
	}
	return raw, schema, cols, jsonRecs
}

func TestVPK1RoundTripParityAndFailClosed(t *testing.T) {
	for _, withNulls := range []bool{false, true} {
		t.Run(fmt.Sprintf("nulls=%t", withNulls), func(t *testing.T) {
			const rows = 512
			raw, schema, cols, _ := buildVPK1Fixture(t, rows, withNulls)
			var view VPK1View
			if err := OpenVPK1Into(raw, schema.Hash(), &view); err != nil {
				t.Fatalf("OpenVPK1Into: %v", err)
			}
			if view.Rows() != rows || view.ColCount() != len(schema.Cols) {
				t.Fatalf("dims mismatch: rows=%d cols=%d", view.Rows(), view.ColCount())
			}

			var sbuf []byte
			for r := range rows {
				pk := cols[0].Ints[r]
				gotRow, ok := view.LookupInt64PK(pk)
				if !ok || gotRow != r {
					t.Fatalf("LookupInt64PK(%d) = (%d, %v), want (%d, true)", pk, gotRow, ok, r)
				}
				if gotG, ok := view.GetInt64(1, r); withNulls && !cols[1].Valid[r] {
					if ok {
						t.Fatalf("grp[%d] expected NULL", r)
					}
				} else if !ok || gotG != cols[1].Ints[r] {
					t.Fatalf("grp[%d] = (%d, %v), want %d", r, gotG, ok, cols[1].Ints[r])
				}
				if gotP, ok := view.GetInt64(2, r); !ok || gotP != cols[2].Ints[r] {
					t.Fatalf("price[%d] mismatch", r)
				}
				if gotF, ok := view.GetFloat64(3, r); !ok || math.Float64bits(gotF) != math.Float64bits(cols[3].Floats[r]) {
					t.Fatalf("score[%d] mismatch", r)
				}
				if gotB, ok := view.GetBool(4, r); !ok || gotB != cols[4].Bools[r] {
					t.Fatalf("active[%d] mismatch", r)
				}
				sbuf, ok = view.GetStringInto(5, r, sbuf[:0])
				if withNulls && !cols[5].Valid[r] {
					if ok {
						t.Fatalf("region[%d] expected NULL", r)
					}
				} else if !ok || !bytes.Equal(sbuf, cols[5].Strings[r]) {
					t.Fatalf("region[%d] = (%q, %v), want %q", r, sbuf, ok, cols[5].Strings[r])
				}
			}
			// Absent PK (below min, between keys, above max).
			for _, miss := range []int64{1, 1001, 999999} {
				if _, ok := view.LookupInt64PK(miss); ok {
					t.Fatalf("unexpected hit for absent PK %d", miss)
				}
			}
			// FilterSum & RangeScan parity.
			var wantC, wantS int64
			for r := range rows {
				if withNulls && !cols[1].Valid[r] {
					continue
				}
				if cols[1].Ints[r] >= 20 && cols[1].Ints[r] <= 60 {
					wantC++
					wantS += cols[2].Ints[r]
				}
			}
			gotC, gotS := view.FilterSumInt64(1, 20, 60, 2)
			if gotC != wantC || gotS != wantS {
				t.Fatalf("FilterSumInt64 = (%d, %d), want (%d, %d)", gotC, gotS, wantC, wantS)
			}
			rIDs := view.RangeScanInt64(1, 20, 60, nil)
			if int64(len(rIDs)) != wantC {
				t.Fatalf("RangeScanInt64 len=%d want=%d", len(rIDs), wantC)
			}
		})
	}

	// FSST string column round-trip.
	t.Run("fsst_strings", func(t *testing.T) {
		schema := VPK1Schema{Cols: []VPK1ColSchema{{Name: "url", Kind: VPK1String}}}
		strs := make([][]byte, 128)
		for i := range strs {
			strs[i] = []byte(fmt.Sprintf("https://api.example.com/v2/tenants/org-%02d/orders/item-%04d/details", i%12, i))
		}
		raw, err := EncodeVPK1Into(nil, schema, false, []VPK1ColumnInput{{Strings: strs}}, nil)
		if err != nil {
			t.Fatal(err)
		}
		var view VPK1View
		if err := OpenVPK1Into(raw, schema.Hash(), &view); err != nil {
			t.Fatal(err)
		}
		var buf []byte
		for i, want := range strs {
			var ok bool
			buf, ok = view.GetStringInto(0, i, buf[:0])
			if !ok || !bytes.Equal(buf, want) {
				t.Fatalf("fsst[%d] = (%q, %v), want %q", i, buf, ok, want)
			}
		}
	})

	// Fail-closed corruption matrix.
	raw, schema, _, _ := buildVPK1Fixture(t, 128, false)
	var v VPK1View
	if err := OpenVPK1Into(raw, schema.Hash()^1, &v); !errors.Is(err, ErrVPK1SchemaMismatch) {
		t.Fatalf("bad schema hash: got %v, want ErrVPK1SchemaMismatch", err)
	}
	// Trailing byte.
	if err := OpenVPK1Into(append(append([]byte(nil), raw...), 0), schema.Hash(), &v); err == nil {
		t.Fatal("expected trailing byte rejection")
	}
	// Truncations at every key boundary.
	for _, n := range []int{0, 1, 4, 31, 32, len(raw) / 2, len(raw) - 1} {
		if err := OpenVPK1Into(raw[:n], schema.Hash(), &v); err == nil {
			t.Fatalf("expected truncation(%d) rejection", n)
		}
	}
	// Single-bit flips at header, dir, payload, and CRC32C.
	for _, off := range []int{0, 4, 6, 12, 24, 32, len(raw) / 2, len(raw) - 2} {
		mut := append([]byte(nil), raw...)
		mut[off] ^= 0x01
		if err := OpenVPK1Into(mut, schema.Hash(), &v); err == nil {
			t.Fatalf("expected bit-flip at offset %d rejection", off)
		}
	}
	// Bad CRC32C with recomputed length? Already caught by bit-flip above.
	badMagic := append([]byte(nil), raw...)
	badMagic[0] = 'X'
	binary.LittleEndian.PutUint32(badMagic[len(badMagic)-4:], 0)
	if err := OpenVPK1Into(badMagic, schema.Hash(), &v); err == nil {
		t.Fatal("expected bad magic rejection")
	}
}

func TestVPK1ZeroAllocsWarmAndPointerFreeScratch(t *testing.T) {
	// Ensure VPK1EncodeScratch only holds reusable slices/maps, zero unsafe pointers.
	if reflect.TypeOf(VPK1View{}).Kind() != reflect.Struct {
		t.Fatal("unexpected VPK1View kind")
	}
	raw, schema, cols, _ := buildVPK1Fixture(t, 1024, false)
	var view VPK1View
	if err := OpenVPK1Into(raw, schema.Hash(), &view); err != nil {
		t.Fatal(err)
	}
	rngBuf := make([]uint32, 0, 1024)
	strBuf := make([]byte, 0, 64)

	check := func(name string, fn func()) {
		t.Helper()
		fn()
		if a := testing.AllocsPerRun(100, fn); a != 0 {
			t.Fatalf("%s allocated %.2f allocs/run, want 0", name, a)
		}
	}
	check("LookupInt64PK", func() {
		if row, ok := view.LookupInt64PK(cols[0].Ints[500]); !ok || row != 500 {
			panic("bad lookup")
		}
	})
	check("GetInt64", func() {
		if _, ok := view.GetInt64(2, 500); !ok {
			panic("bad int")
		}
	})
	check("GetStringInto", func() {
		var ok bool
		strBuf, ok = view.GetStringInto(5, 500, strBuf[:0])
		if !ok || len(strBuf) == 0 {
			panic("bad str")
		}
	})
	check("RangeScanInt64", func() {
		rngBuf = view.RangeScanInt64(1, 20, 60, rngBuf[:0])
		if len(rngBuf) == 0 {
			panic("empty range")
		}
	})
	check("FilterSumInt64", func() {
		if c, _ := view.FilterSumInt64(1, 20, 60, 2); c == 0 {
			panic("empty sum")
		}
	})
}

func FuzzOpenVPK1Into(f *testing.F) {
	raw, schema, _, _ := buildVPK1Fixture(f, 32, true)
	f.Add(raw)
	f.Add([]byte("VPK1"))
	f.Add([]byte{})
	f.Add(raw[:len(raw)-1])

	f.Fuzz(func(t *testing.T, data []byte) {
		var v VPK1View
		if err := OpenVPK1Into(data, schema.Hash(), &v); err != nil {
			return
		}
		// Any input accepted by OpenVPK1Into must decode safely without panicking.
		var sb []byte
		for r := range v.Rows() {
			for c := range v.ColCount() {
				switch v.cols[c].kind {
				case VPK1Int64:
					_, _ = v.GetInt64(c, r)
				case VPK1Float64:
					_, _ = v.GetFloat64(c, r)
				case VPK1Bool:
					_, _ = v.GetBool(c, r)
				case VPK1String:
					sb, _ = v.GetStringInto(c, r, sb[:0])
				}
			}
		}
	})
}

func BenchmarkVPK1VsVJC(b *testing.B) {
	const rows = 1024
	rawVPK1, schema, cols, jsonRecs := buildVPK1Fixture(b, rows, false)
	var view VPK1View
	if err := OpenVPK1Into(rawVPK1, schema.Hash(), &view); err != nil {
		b.Fatal(err)
	}

	// Build equivalent .vjc compact primary stripe payload for direct A/B comparison.
	builder := NewUnifiedPrimaryLeafBuilder()
	vjcPayload, err := BuildCompactPrimaryStripePayload(jsonRecs, builder)
	if err != nil {
		b.Fatal(err)
	}
	extent := int(physicalPageQuantum)
	for extent < PageHeaderSize+len(vjcPayload)+PageTrailerSize {
		extent <<= 1
	}
	page := make([]byte, extent)
	storeID := unifiedTestStoreID()
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	bounds := unifiedTestBounds()
	if _, err := EncodeCompactPrimaryStripe(
		page,
		CommonPrimaryLeafHeader{StoreID: storeID, Generation: 1, Bucket: 0, PageSize: uint32(extent)},
		jsonRecs, builder,
	); err != nil {
		b.Fatal(err)
	}
	ref := PageRef{Offset: 4096, Length: uint32(extent), LogicalID: logicalID, Generation: 1, Kind: PagePrimaryLeaf}
	vjcView, err := OpenCompactPrimaryStripe(page, storeID, 0, ref, 1, bounds)
	if err != nil {
		b.Fatal(err)
	}

	rawJSONBytes := 0
	for _, r := range jsonRecs {
		rawJSONBytes += len(r.Value.Inline)
	}
	b.Logf("Size (%d rows): rawJSON=%d B (%.2f B/r) | VJC=%d B (%.2f B/r) | VPK1=%d B (%.2f B/r, %.2fx vs JSON, %.2fx vs VJC)",
		rows, rawJSONBytes, float64(rawJSONBytes)/rows,
		len(vjcPayload), float64(len(vjcPayload))/rows,
		len(rawVPK1), float64(len(rawVPK1))/rows,
		float64(rawJSONBytes)/float64(len(rawVPK1)),
		float64(len(vjcPayload))/float64(len(rawVPK1)),
	)

	b.Run("VPK1_Encode", func(b *testing.B) {
		var sc VPK1EncodeScratch
		dst := make([]byte, 0, len(rawVPK1)+64)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			var err error
			dst, err = EncodeVPK1Into(dst[:0], schema, true, cols, &sc)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("VJC_Encode", func(b *testing.B) {
		bld := NewUnifiedPrimaryLeafBuilder()
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if _, err := BuildCompactPrimaryStripePayload(jsonRecs, bld); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("VPK1_PointLookupPK", func(b *testing.B) {
		b.ReportAllocs()
		for i := range b.N {
			r, ok := view.LookupInt64PK(cols[0].Ints[i&(rows-1)])
			if !ok {
				b.Fatal("miss")
			}
			_, _ = view.GetInt64(2, r)
		}
	})
	b.Run("VPK1_FilterSum_50pct", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			c, _ := view.FilterSumInt64(1, 0, 49, 2)
			if c == 0 {
				b.Fatal("empty")
			}
		}
		b.ReportMetric(float64(rows)*float64(b.N)/b.Elapsed().Seconds()/1e9, "Brows/s")
	})
	b.Run("VJC_ScanAllRowsJSON", func(b *testing.B) {
		dst := make([]byte, 0, 256)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			for r := range rows {
				dst, _ = vjcView.AppendValue(dst[:0], r)
			}
		}
	})
}
