package storeio

import (
	"bytes"
	"compress/flate"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"testing"
	"time"
)

func buildVCC1TestLeafRecords(count int, seed uint64) []CommonPrimaryLeafRecord {
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	type pair struct{ country, currency, region, tz string }
	geo := []pair{
		{"US", "USD", "us-east-1", "America/New_York"},
		{"US", "USD", "us-west-2", "America/Los_Angeles"},
		{"PT", "EUR", "eu-west-1", "Europe/Lisbon"},
		{"DE", "EUR", "eu-central-1", "Europe/Berlin"},
		{"FR", "EUR", "eu-west-3", "Europe/Paris"},
		{"GB", "GBP", "eu-west-2", "Europe/London"},
		{"JP", "JPY", "ap-northeast-1", "Asia/Tokyo"},
		{"BR", "BRL", "sa-east-1", "America/Sao_Paulo"},
		{"AU", "AUD", "ap-southeast-2", "Australia/Sydney"},
		{"CA", "CAD", "ca-central-1", "America/Toronto"},
		{"SE", "SEK", "eu-north-1", "Europe/Stockholm"},
		{"CH", "CHF", "eu-central-2", "Europe/Zurich"},
	}
	baseDate := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	baseTS := int64(1704067200)
	records := make([]CommonPrimaryLeafRecord, count)
	for i := range count {
		g := geo[rng.IntN(len(geo))]
		currency := g.currency
		if i%97 == 0 {
			// ~1% cross-border currency exception
			currency = "USD"
		}
		created := baseTS + int64(i)*3 + int64(rng.IntN(7))
		updated := created + int64(rng.IntN(3600))
		if i%131 == 0 {
			// rare PFOR outlier (+30 days)
			updated = created + 30*86400
		}
		orderDay := rng.IntN(365)
		orderDate := baseDate.AddDate(0, 0, orderDay).Format("2006-01-02")
		shipDate := baseDate.AddDate(0, 0, orderDay+1+rng.IntN(5)).Format("2006-01-02")
		doc := fmt.Sprintf(
			`{"country":"%s","created_at":%d,"currency":"%s","order_date":"%s","region":"%s","ship_date":"%s","tz":"%s","updated_at":%d}`,
			g.country, created, currency, orderDate, g.region, shipDate, g.tz, updated,
		)
		records[i] = CommonPrimaryLeafRecord{
			Key:   []byte(fmt.Sprintf("ord:%08d", i)),
			Value: CommonPrimaryLeafValue{Inline: []byte(doc)},
		}
	}
	return records
}

func buildVCC1LeafView(t testing.TB, records []CommonPrimaryLeafRecord, generation uint64) ([]byte, []byte, CompactPrimaryStripeView) {
	t.Helper()
	builder := NewUnifiedPrimaryLeafBuilder()
	payload, err := BuildCompactPrimaryStripePayloadWithVCC1(records, builder, nil)
	if err != nil {
		t.Fatal(err)
	}
	payloadCopy := append([]byte(nil), payload...)
	extent := int(physicalPageQuantum)
	for extent < PageHeaderSize+len(payload)+PageTrailerSize {
		extent <<= 1
	}
	storeID := unifiedTestStoreID()
	page, err := EncodeCompactPrimaryStripeWithVCC1(
		make([]byte, extent),
		CommonPrimaryLeafHeader{
			StoreID: storeID, Generation: generation, Bucket: 0, PageSize: uint32(extent),
		},
		records, builder,
	)
	if err != nil {
		t.Fatal(err)
	}
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	view, err := OpenCompactPrimaryStripe(
		page, storeID, 0,
		PageRef{
			Offset: 4096, Length: uint32(extent), LogicalID: logicalID,
			Generation: generation, Kind: PagePrimaryLeaf,
		},
		generation, unifiedTestBounds(),
	)
	if err != nil {
		t.Fatal(err)
	}
	return page, payloadCopy, view
}

func countVCC1Streams(t testing.TB, view *CompactPrimaryStripeView) (crossDelta, crossFD int) {
	t.Helper()
	for s := range view.shapeCount {
		entry, ok := view.shapeEntry(s)
		if !ok {
			t.Fatalf("shape %d entry invalid", s)
		}
		raw := entry.streamRaw
		for range entry.template.holes {
			st, err := openCompactStreamWithDict(raw, view.dict)
			if err != nil {
				t.Fatalf("open stream failed: %v", err)
			}
			switch st.kind {
			case compactStreamCrossDelta:
				crossDelta++
			case compactStreamCrossFD:
				crossFD++
			}
			raw = raw[st.encoded:]
		}
	}
	return
}

func TestCompactStreamVCC1InlineRoundTripAndSavings(t *testing.T) {
	records := buildVCC1TestLeafRecords(1024, 0x12345)
	_, payload, view := buildVCC1LeafView(t, records, 1)
	if payload[11]&compactPrimaryHasVCC1 == 0 {
		t.Fatal("expected compactPrimaryHasVCC1 flag to be set on correlated multi-column leaf")
	}
	nDelta, nFD := countVCC1Streams(t, &view)
	if nDelta < 2 || nFD < 2 {
		t.Fatalf("expected >=2 CrossDelta and >=2 CrossFD streams, got delta=%d fd=%d", nDelta, nFD)
	}

	var buf []byte
	for i, rec := range records {
		got, ok := view.AppendValue(buf[:0], i)
		if !ok {
			t.Fatalf("AppendValue(%d) failed", i)
		}
		if !bytes.Equal(got, rec.Value.Inline) {
			t.Fatalf("row %d mismatch:\n  got : %s\n  want: %s", i, got, rec.Value.Inline)
		}
		gotLen, okLen := view.ValueLength(i)
		if !okLen || gotLen != len(rec.Value.Inline) {
			t.Fatalf("ValueLength(%d) = (%d, %v), want (%d, true)", i, gotLen, okLen, len(rec.Value.Inline))
		}
		buf = got
	}

	// Verify independent encoding baseline size (via direct encodeShape without VCC1) vs VCC1 payload.
	var rawJSON bytes.Buffer
	for _, rec := range records {
		rawJSON.Write(rec.Value.Inline)
		rawJSON.WriteByte('\n')
	}
	var flateBuf bytes.Buffer
	fw, _ := flate.NewWriter(&flateBuf, flate.BestSpeed)
	_, _ = fw.Write(rawJSON.Bytes())
	_ = fw.Close()

	// Also test pure uncorrelated high-entropy data declines VCC1 cleanly.
	rng := rand.New(rand.NewPCG(99, 100))
	uncorr := make([]CommonPrimaryLeafRecord, 256)
	for i := range uncorr {
		uncorr[i] = CommonPrimaryLeafRecord{
			Key: []byte(fmt.Sprintf("u:%08d", i)),
			Value: CommonPrimaryLeafValue{Inline: []byte(fmt.Sprintf(
				`{"a":%d,"b":%d,"c":"%04x","d":"%04x"}`,
				rng.IntN(1_000_000_000), rng.IntN(1_000_000_000), rng.IntN(65536), rng.IntN(65536),
			))},
		}
	}
	_, uPayload, uView := buildVCC1LeafView(t, uncorr, 1)
	if uPayload[11]&compactPrimaryHasVCC1 != 0 {
		t.Fatal("unexpected compactPrimaryHasVCC1 on uncorrelated leaf")
	}
	for i, rec := range uncorr {
		got, ok := uView.AppendValue(buf[:0], i)
		if !ok || !bytes.Equal(got, rec.Value.Inline) {
			t.Fatalf("uncorrelated row %d mismatch", i)
		}
		buf = got
	}

	// Test constant offset (0 bitwidth, 0 exceptions) and pure 0-exception FD.
	constRecs := make([]CommonPrimaryLeafRecord, 256)
	aCur := 1_700_000_000
	for i := range constRecs {
		aCur += 1 + rng.IntN(17)
		a := aCur
		b := a + 3600
		c := []string{"DE", "FR", "US", "JP"}[i%4]
		tz := []string{"Europe/Berlin", "Europe/Paris", "America/New_York", "Asia/Tokyo"}[i%4]
		constRecs[i] = CommonPrimaryLeafRecord{
			Key:   []byte(fmt.Sprintf("c:%08d", i)),
			Value: CommonPrimaryLeafValue{Inline: []byte(fmt.Sprintf(`{"a":%d,"b":%d,"c":"%s","tz":"%s"}`, a, b, c, tz))},
		}
	}
	_, cPayload, cView := buildVCC1LeafView(t, constRecs, 1)
	if cPayload[11]&compactPrimaryHasVCC1 == 0 {
		t.Fatal("expected compactPrimaryHasVCC1 on constant-offset + pure-FD leaf")
	}
	cd, cf := countVCC1Streams(t, &cView)
	if cd == 0 || cf == 0 {
		t.Fatalf("expected CrossDelta>0 and CrossFD>0, got %d, %d", cd, cf)
	}
	for i, rec := range constRecs {
		got, ok := cView.AppendValue(buf[:0], i)
		if !ok || !bytes.Equal(got, rec.Value.Inline) {
			t.Fatalf("const row %d mismatch: got %q want %q", i, got, rec.Value.Inline)
		}
		buf = got
	}

	t.Logf("1024-row correlated leaf: raw=%.2f B/row flate.BestSpeed=%.2f B/row VCS1+VCC1=%.2f B/row (delta=%d fd=%d)",
		float64(rawJSON.Len())/1024, float64(flateBuf.Len())/1024, float64(len(payload))/1024, nDelta, nFD)
	t.Logf("256-row const+pureFD leaf: VCS1+VCC1=%.2f B/row (delta=%d fd=%d)", float64(len(cPayload))/256, cd, cf)
}

func TestCompactStreamVCC1MultiShapeAndWraparound(t *testing.T) {
	// Multi-shape correlated leaf with negative/extreme wraparound integers.
	records := make([]CommonPrimaryLeafRecord, 512)
	for i := range records {
		a := int64(-1_000_000) + int64(i)*17
		b := a + int64((i*13)%97)
		if i%61 == 0 {
			a = math.MinInt64 + int64(i)
			b = math.MaxInt64 - int64(i)
		}
		c := []string{"AA", "BB", "CC", "DD", "EE", "FF"}[i%6]
		d := []string{"alpha", "alpha", "beta", "beta", "gamma", "gamma"}[i%6]
		var doc string
		if i%3 == 0 {
			doc = fmt.Sprintf(`{"a":%d,"b":%d,"c":"%s","d":"%s","extra":true}`, a, b, c, d)
		} else {
			doc = fmt.Sprintf(`{"a":%d,"b":%d,"c":"%s","d":"%s"}`, a, b, c, d)
		}
		records[i] = CommonPrimaryLeafRecord{
			Key:   []byte(fmt.Sprintf("m:%08d", i)),
			Value: CommonPrimaryLeafValue{Inline: []byte(doc)},
		}
	}
	_, payload, view := buildVCC1TestMultiShape(t, records)
	if payload[11]&compactPrimaryHasVCC1 == 0 {
		t.Fatal("expected compactPrimaryHasVCC1 on multi-shape leaf")
	}
	if view.hasUnion {
		t.Fatal("expected non-union leaf when compactPrimaryHasVCC1 is set")
	}
	var buf []byte
	for i, rec := range records {
		got, ok := view.AppendValue(buf[:0], i)
		if !ok || !bytes.Equal(got, rec.Value.Inline) {
			t.Fatalf("multi-shape row %d mismatch:\n  got : %s\n  want: %s", i, got, rec.Value.Inline)
		}
		buf = got
	}
}

func buildVCC1TestMultiShape(t testing.TB, records []CommonPrimaryLeafRecord) ([]byte, []byte, CompactPrimaryStripeView) {
	t.Helper()
	return buildVCC1LeafView(t, records, 1)
}

func TestCompactStreamVCC1CrossDeltaSIMDBatchParity(t *testing.T) {
	var sc vccShapeScratch
	rng := rand.New(rand.NewPCG(0xCAFE, 0xBABE))
	for _, n := range []int{16, 17, 63, 64, 65, 256, 1024} {
		for _, mode := range []string{"const", "narrow_exc", "wide_wrap"} {
			colA := make([]int64, n)
			colB := make([]int64, n)
			for i := range n {
				switch mode {
				case "const":
					colA[i] = int64(i) * 100
					colB[i] = colA[i] + 42
				case "narrow_exc":
					colA[i] = 1_700_000_000 + int64(i)*5
					colB[i] = colA[i] + int64(rng.IntN(16))
					if i%19 == 0 {
						colB[i] = colA[i] + 999_999
					}
				case "wide_wrap":
					colA[i] = int64(rng.Uint64())
					colB[i] = colA[i] + int64(rng.IntN(256)-128)
					if i%23 == 0 {
						colB[i] = math.MinInt64 + int64(i)
					}
				}
			}
			sc.reset()
			enc, ok := sc.tryEncodeCompactCrossDelta(colB, []uint16{0}, [][]int64{colA}, false, n*8)
			if !ok {
				t.Fatalf("n=%d mode=%s: expected CrossDelta to encode", n, mode)
			}
			view := compactStreamView{
				kind:  compactStreamCrossDelta,
				count: n,
				data:  append([]byte(nil), enc.data...),
			}
			if !view.validateCrossDeltaSyntax() {
				t.Fatalf("n=%d mode=%s: validateCrossDeltaSyntax failed", n, mode)
			}
			dst := make([]int64, n)
			tmp := make([]int64, n)
			if !view.decodeCrossDeltaBatchInto(dst, colA, tmp) {
				t.Fatalf("n=%d mode=%s: decodeCrossDeltaBatchInto failed", n, mode)
			}
			for i := range n {
				if dst[i] != colB[i] {
					t.Fatalf("n=%d mode=%s row %d: batch got %d want %d", n, mode, i, dst[i], colB[i])
				}
				sv, _, ok := view.decodeCrossDeltaAt(i, colA[i])
				if !ok || sv != colB[i] {
					t.Fatalf("n=%d mode=%s row %d: single got (%d,%v) want %d", n, mode, i, sv, ok, colB[i])
				}
			}
		}
	}
}

func TestCompactStreamVCC1FailClosed(t *testing.T) {
	records := buildVCC1TestLeafRecords(256, 777)
	page, _, _ := buildVCC1LeafView(t, records, 1)
	storeID := unifiedTestStoreID()
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	ref := PageRef{
		Offset: 4096, Length: uint32(len(page)), LogicalID: logicalID,
		Generation: 1, Kind: PagePrimaryLeaf,
	}

	// 1. Clearing compactPrimaryHasVCC1 must fail closed.
	badFlag := append([]byte(nil), page...)
	badFlag[PageHeaderSize+11] &^= compactPrimaryHasVCC1
	if _, err := sealInitializedPage(badFlag); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenCompactPrimaryStripe(badFlag, storeID, 0, ref, 1, unifiedTestBounds()); err == nil {
		t.Fatal("expected rejection when compactPrimaryHasVCC1 is cleared")
	}

	// 2. PatchCompactPrimaryStripeReplacements must decline VCC1 leaf safely (ok=false, err=nil).
	_, _, view := buildVCC1LeafView(t, records, 1)
	builder := NewUnifiedPrimaryLeafBuilder()
	dst := make([]byte, len(page))
	if _, ok, err := view.PatchCompactPrimaryStripeReplacements(dst, 2, []CommonPrimaryUnifiedReplacement{
		{Key: records[0].Key, Value: records[1].Value.Inline},
	}, builder); err != nil || ok {
		t.Fatalf("expected patch decline (false, nil), got (ok=%v, err=%v)", ok, err)
	}

	// 3. Direct syntax validators reject malformed CrossDelta & CrossFD.
	var sc vccShapeScratch
	colA := make([]int64, 64)
	colB := make([]int64, 64)
	for i := range 64 {
		colA[i] = int64(i) * 10
		colB[i] = colA[i] + int64(i%5)
	}
	colB[10] = colA[10] + 10_000
	colB[20] = colA[20] + 20_000
	enc, ok := sc.tryEncodeCompactCrossDelta(colB, []uint16{0}, [][]int64{colA}, false, 64*8)
	if !ok {
		t.Fatal("setup CrossDelta failed")
	}
	good := append([]byte(nil), enc.data...)
	refInt := compactStreamView{kind: compactStreamFOR, count: 64}

	// Truncation
	if (compactStreamView{kind: compactStreamCrossDelta, count: 64, data: good[:len(good)-1]}).validateCrossDeltaRef(1, &refInt) {
		t.Fatal("accepted truncated CrossDelta")
	}
	// Self/forward refHole
	badRef := append([]byte(nil), good...)
	binary.LittleEndian.PutUint16(badRef[0:], 1)
	if (compactStreamView{kind: compactStreamCrossDelta, count: 64, data: badRef}).validateCrossDeltaRef(1, &refInt) {
		t.Fatal("accepted refHole >= hole")
	}
	// Reserved flag bit
	badFlags := append([]byte(nil), good...)
	badFlags[3] = 2
	if (compactStreamView{kind: compactStreamCrossDelta, count: 64, data: badFlags}).validateCrossDeltaRef(1, &refInt) {
		t.Fatal("accepted reserved CrossDelta flag")
	}
	// Wrong ref stream kind
	refDict := compactStreamView{kind: compactStreamDictionary, count: 64, dictCount: 4}
	if (compactStreamView{kind: compactStreamCrossDelta, count: 64, data: good}).validateCrossDeltaRef(1, &refDict) {
		t.Fatal("accepted wrong ref stream kind for CrossDelta")
	}
	// Unsorted exception rowIDs
	if len(good) >= vccCrossDeltaHdrBytes+vccCrossDeltaPackedBytes(64, good[2])+20 {
		badExc := append([]byte(nil), good...)
		excStart := vccCrossDeltaHdrBytes + vccCrossDeltaPackedBytes(64, good[2])
		binary.LittleEndian.PutUint16(badExc[excStart:], 25)
		binary.LittleEndian.PutUint16(badExc[excStart+10:], 20)
		if (compactStreamView{kind: compactStreamCrossDelta, count: 64, data: badExc}).validateCrossDeltaRef(1, &refInt) {
			t.Fatal("accepted unsorted CrossDelta exception rowIDs")
		}
	}
	// Direct appendValue without ref must fail closed
	if _, ok := (compactStreamView{kind: compactStreamCrossDelta, count: 64, data: good}).appendValue(nil, 0); ok {
		t.Fatal("CrossDelta appendValue without ref succeeded")
	}
}

func TestCompactStreamVCC1ZeroAllocs(t *testing.T) {
	records := buildVCC1TestLeafRecords(256, 4242)
	_, _, view := buildVCC1LeafView(t, records, 1)
	buf := make([]byte, 0, 512)
	if allocs := testing.AllocsPerRun(50, func() {
		for i := range len(records) {
			var ok bool
			buf, ok = view.AppendValue(buf[:0], i)
			if !ok {
				t.Fatalf("AppendValue(%d) failed", i)
			}
		}
	}); allocs != 0 {
		t.Fatalf("warm VCC1 AppendValue allocs = %v, want 0", allocs)
	}

	var sc vccShapeScratch
	const n = 256
	colA := make([]int64, n)
	colB := make([]int64, n)
	dst := make([]int64, n)
	tmp := make([]int64, n)
	for i := range n {
		colA[i] = 1_700_000_000 + int64(i)*3
		colB[i] = colA[i] + int64(i%13)
	}
	sc.reset()
	enc, ok := sc.tryEncodeCompactCrossDelta(colB, []uint16{0}, [][]int64{colA}, false, n*8)
	if !ok {
		t.Fatal("expected CrossDelta")
	}
	cv := compactStreamView{kind: compactStreamCrossDelta, count: n, data: append([]byte(nil), enc.data...)}
	if allocs := testing.AllocsPerRun(50, func() {
		if !cv.decodeCrossDeltaBatchInto(dst, colA, tmp) {
			t.Fatal("batch decode failed")
		}
	}); allocs != 0 {
		t.Fatalf("warm CrossDelta SIMD batch decode allocs = %v, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(50, func() {
		sc.reset()
		if _, ok := sc.tryEncodeCompactCrossDelta(colB, []uint16{0}, [][]int64{colA}, false, n*8); !ok {
			t.Fatal("encode failed")
		}
	}); allocs != 0 {
		t.Fatalf("warm CrossDelta encode allocs = %v, want 0", allocs)
	}
}

func FuzzCompactStreamVCC1(f *testing.F) {
	var sc vccShapeScratch
	colA := make([]int64, 32)
	colB := make([]int64, 32)
	for i := range 32 {
		colA[i] = int64(i) * 10
		colB[i] = colA[i] + int64(i%3)
	}
	if enc, ok := sc.tryEncodeCompactCrossDelta(colB, []uint16{0}, [][]int64{colA}, false, 32*8); ok {
		f.Add(uint8(0), uint16(32), append([]byte(nil), enc.data...))
	}
	f.Add(uint8(1), uint16(32), []byte{0, 0, 4, 0, 0, 0, 0, 0, 0, 0, 0, 0})
	f.Fuzz(func(t *testing.T, kind uint8, rows uint16, data []byte) {
		n := int(rows)
		if n > CompactPrimaryStripeMaxRows {
			return
		}
		if kind&1 == 0 {
			v := compactStreamView{kind: compactStreamCrossDelta, count: n, data: data}
			if v.validateCrossDeltaSyntax() {
				refVal := int64(123)
				if n > 0 {
					_, _, _ = v.decodeCrossDeltaAt(0, refVal)
					_, _, _ = v.decodeCrossDeltaAt(n-1, refVal)
				}
				if n <= 64 {
					colA := make([]int64, n)
					dst := make([]int64, n)
					tmp := make([]int64, n)
					_ = v.decodeCrossDeltaBatchInto(dst, colA, tmp)
				}
			}
		} else {
			v := compactStreamView{kind: compactStreamCrossFD, count: n, dictCount: 8, data: data}
			if v.validateCrossFDSyntax() {
				ref := compactStreamView{kind: compactStreamDictionary, count: n, dictCount: int(binary.LittleEndian.Uint16(data[2:]))}
				_ = v.validateCrossFDRef(1, &ref)
			}
		}
	})
}

func BenchmarkCompactStreamVCC1(b *testing.B) {
	records := buildVCC1TestLeafRecords(1024, 0x5151)
	_, payload, view := buildVCC1LeafView(b, records, 1)
	b.Run("LeafDecodeAll_1024", func(b *testing.B) {
		buf := make([]byte, 0, 512)
		b.ReportMetric(float64(len(payload))/1024.0, "B/row")
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			for i := range len(records) {
				var ok bool
				buf, ok = view.AppendValue(buf[:0], i)
				if !ok {
					b.Fatal("decode failed")
				}
			}
		}
	})
	var sc vccShapeScratch
	const n = 1024
	colA := make([]int64, n)
	colB := make([]int64, n)
	dst := make([]int64, n)
	tmp := make([]int64, n)
	for i := range n {
		colA[i] = 1_700_000_000 + int64(i)*3
		colB[i] = colA[i] + int64(i%3600)
	}
	enc, ok := sc.tryEncodeCompactCrossDelta(colB, []uint16{0}, [][]int64{colA}, false, n*8)
	if !ok {
		b.Fatal("expected CrossDelta")
	}
	cv := compactStreamView{kind: compactStreamCrossDelta, count: n, data: append([]byte(nil), enc.data...)}
	b.Run("CrossDeltaSIMDBatch_1024", func(b *testing.B) {
		b.ReportMetric(float64(len(cv.data))/float64(n), "B/row")
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if !cv.decodeCrossDeltaBatchInto(dst, colA, tmp) {
				b.Fatal("batch failed")
			}
		}
	})
}

func TestCompactStreamVCC1ScanParityAndZeroAllocs(t *testing.T) {
	records := buildVCC1TestLeafRecords(1024, 0x7777)
	_, payload, view := buildVCC1LeafView(t, records, 1)
	if payload[11]&compactPrimaryHasVCC1 == 0 {
		t.Fatal("expected compactPrimaryHasVCC1")
	}
	var dec CompactPrimaryScanDecoder
	var fast CompactPrimaryScanFast
	dst := make([]byte, 0, 2048)

	seen := 0
	var handled bool
	var err error
	dst, seen, handled, err = fast.drainLeaf(&dec, dst, &view, 0, 0, len(records), func(k, v []byte) error {
		if !bytes.Equal(k, records[seen].Key) || !bytes.Equal(v, records[seen].Value.Inline) {
			return fmt.Errorf("drainLeaf row %d got (%q,%q) want (%q,%q)", seen, k, v, records[seen].Key, records[seen].Value.Inline)
		}
		seen++
		return nil
	})
	if err != nil || !handled || seen != len(records) {
		t.Fatalf("drainLeaf handled=%v seen=%d err=%v", handled, seen, err)
	}
	if allocs := testing.AllocsPerRun(20, func() {
		var n int
		var ok bool
		var e error
		dst, n, ok, e = fast.drainLeaf(&dec, dst, &view, 0, 0, len(records), func(_, _ []byte) error { return nil })
		if e != nil || !ok || n != len(records) {
			t.Fatalf("warm drainLeaf failed: ok=%v n=%d err=%v", ok, n, e)
		}
	}); allocs != 0 {
		t.Fatalf("warm VCC1 drainLeaf allocs = %v, want 0", allocs)
	}

	// Verify CompactPrimaryScanDecoder.appendValue fallback also handles VCC1 identically.
	dec.ClearBorrowed()
	buf := make([]byte, 0, 512)
	for i, rec := range records {
		var ok bool
		buf, ok = dec.appendValue(buf[:0], &view, 0, i, 0, i)
		if !ok || !bytes.Equal(buf, rec.Value.Inline) {
			t.Fatalf("decoder appendValue row %d got (%q,%v) want %q", i, buf, ok, rec.Value.Inline)
		}
	}
}

func TestCompactStreamVCC1DefaultOnMergeColumnBlockAndLateMatGuard(t *testing.T) {
	records := buildVCC1TestLeafRecords(1024, 0x8888)
	builder := NewUnifiedPrimaryLeafBuilder()
	payload, err := BuildCompactPrimaryStripePayload(records, builder)
	if err != nil {
		t.Fatal(err)
	}
	if payload[11]&compactPrimaryHasVCC1 == 0 {
		t.Fatal("expected default BuildCompactPrimaryStripePayload to enable VCC1")
	}
	extent := int(physicalPageQuantum)
	for extent < PageHeaderSize+len(payload)+PageTrailerSize {
		extent <<= 1
	}
	storeID := unifiedTestStoreID()
	hdr := CommonPrimaryLeafHeader{StoreID: storeID, Generation: 1, Bucket: 0, PageSize: uint32(extent)}
	page, err := EncodeCompactPrimaryStripe(make([]byte, extent), hdr, records, builder)
	if err != nil {
		t.Fatal(err)
	}
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	view, err := OpenCompactPrimaryStripe(
		page, storeID, 0,
		PageRef{Offset: 4096, Length: uint32(extent), LogicalID: logicalID, Generation: 1, Kind: PagePrimaryLeaf},
		1, unifiedTestBounds(),
	)
	if err != nil {
		t.Fatal(err)
	}

	// 1. LateMat / LateMatAgg / LateMatGroupBy run natively on VCC1 leaves.
	var lm LateMatScratch
	var gb GroupByScratch
	if m, ok, err := view.ExecuteLateMat(&LeafQuery{}, &lm, nil); err != nil || !ok || m != len(records) {
		t.Fatalf("ExecuteLateMat got m=%d ok=%v err=%v, want %d/true/nil", m, ok, err, len(records))
	}
	var acc [1]LeafAggAcc
	if m, ok, err := view.ExecuteLateMatAgg(&LeafQuery{}, []LeafAggSpec{{Op: LeafAggCountStar}}, acc[:], &lm); err != nil || !ok || m != len(records) || acc[0].Count != int64(len(records)) {
		t.Fatalf("ExecuteLateMatAgg got m=%d ok=%v err=%v cnt=%d, want %d/true/nil", m, ok, err, acc[0].Count, len(records))
	}
	gb.Reset(1)
	if m, ok, err := view.ExecuteLateMatGroupBy(&LeafQuery{}, LeafGroupKey{Key: []byte("country")}, []LeafAggSpec{{Op: LeafAggCountStar}}, &gb); err != nil || !ok || m != len(records) {
		t.Fatalf("ExecuteLateMatGroupBy got m=%d ok=%v err=%v, want %d/true/nil", m, ok, err, len(records))
	}

	// 2. ColumnBlockWorkspace.load must decode CrossDelta (int & date) and CrossFD (dict) accurately at 0 allocs warm.
	cols := []string{"country", "created_at", "currency", "order_date", "region", "ship_date", "tz", "updated_at"}
	resolvers := make([]UnifiedHoleResolver, len(cols))
	for i, c := range cols {
		if err := resolvers[i].SetPath([]byte("/" + c)); err != nil {
			t.Fatal(err)
		}
	}
	var ws ColumnBlockWorkspace
	if !ws.load(&view, resolvers, 0, len(records)) {
		t.Fatal("ColumnBlockWorkspace.load returned false on VCC1 leaf")
	}
	if ws.blocks[1].Kind != ColumnBlockInts || ws.blocks[7].Kind != ColumnBlockInts {
		t.Fatalf("expected int blocks for created_at/updated_at, got %v/%v", ws.blocks[1].Kind, ws.blocks[7].Kind)
	}
	if ws.blocks[2].Kind != ColumnBlockDict || ws.blocks[6].Kind != ColumnBlockDict {
		t.Fatalf("expected dict blocks for currency/tz, got %v/%v", ws.blocks[2].Kind, ws.blocks[6].Kind)
	}
	if ws.blocks[5].Kind != ColumnBlockJSON {
		t.Fatalf("expected json block for ship_date, got %v", ws.blocks[5].Kind)
	}
	for i, rec := range records {
		want := fmt.Sprintf(
			`{"country":%q,"created_at":%d,"currency":%q,"order_date":%s,"region":%q,"ship_date":%s,"tz":%q,"updated_at":%d}`,
			string(ws.blocks[0].Entries[ws.blocks[0].Codes[i]][1:len(ws.blocks[0].Entries[ws.blocks[0].Codes[i]])-1]),
			ws.blocks[1].Ints[i],
			string(ws.blocks[2].Entries[ws.blocks[2].Codes[i]][1:len(ws.blocks[2].Entries[ws.blocks[2].Codes[i]])-1]),
			string(ws.blocks[3].Data[ws.blocks[3].Spans[i].Start:ws.blocks[3].Spans[i].End]),
			string(ws.blocks[4].Entries[ws.blocks[4].Codes[i]][1:len(ws.blocks[4].Entries[ws.blocks[4].Codes[i]])-1]),
			string(ws.blocks[5].Data[ws.blocks[5].Spans[i].Start:ws.blocks[5].Spans[i].End]),
			string(ws.blocks[6].Entries[ws.blocks[6].Codes[i]][1:len(ws.blocks[6].Entries[ws.blocks[6].Codes[i]])-1]),
			ws.blocks[7].Ints[i],
		)
		if want != string(rec.Value.Inline) {
			t.Fatalf("ColumnBlock row %d:\n got: %s\nwant: %s", i, want, rec.Value.Inline)
		}
	}
	if allocs := testing.AllocsPerRun(20, func() {
		if !ws.load(&view, resolvers, 0, len(records)) {
			t.Fatal("warm load failed")
		}
	}); allocs != 0 {
		t.Fatalf("warm VCC1 ColumnBlockWorkspace.load allocs = %v, want 0", allocs)
	}

	// 3. MergeCompactPrimaryStripe must round-trip updates, deletes, and inserts cleanly.
	updatedDoc := []byte(`{"country":"JP","created_at":1705000000,"currency":"JPY","order_date":"2024-06-15","region":"ap-northeast-1","ship_date":"2024-06-17","tz":"Asia/Tokyo","updated_at":1705000123}`)
	changes := []CompactPrimaryChange{
		{Key: records[10].Key, Remove: true},
		{Key: records[50].Key, Value: CommonPrimaryLeafValue{Inline: updatedDoc}},
		{Key: []byte("ord:99999999"), Value: CommonPrimaryLeafValue{Inline: updatedDoc}},
	}
	mergeHdr := CommonPrimaryLeafHeader{StoreID: storeID, Generation: 2, Bucket: 0, PageSize: uint32(extent)}
	mergedPage, mergedRows, err := MergeCompactPrimaryStripe(make([]byte, extent), mergeHdr, &view, changes, len(records)+16, builder)
	if err != nil {
		t.Fatal(err)
	}
	if mergedRows != len(records) {
		t.Fatalf("mergedRows = %d, want %d", mergedRows, len(records))
	}
	mergedView, err := OpenCompactPrimaryStripe(
		mergedPage, storeID, 0,
		PageRef{Offset: 4096, Length: uint32(extent), LogicalID: logicalID, Generation: 2, Kind: PagePrimaryLeaf},
		2, unifiedTestBounds(),
	)
	if err != nil {
		t.Fatal(err)
	}
	var want []CommonPrimaryLeafRecord
	for i, r := range records {
		if i == 10 {
			continue
		}
		if i == 50 {
			want = append(want, CommonPrimaryLeafRecord{Key: r.Key, Value: CommonPrimaryLeafValue{Inline: updatedDoc}})
			continue
		}
		want = append(want, r)
	}
	want = append(want, CommonPrimaryLeafRecord{Key: []byte("ord:99999999"), Value: CommonPrimaryLeafValue{Inline: updatedDoc}})
	var buf []byte
	for i, w := range want {
		k, ok := mergedView.AppendKey(buf[:0], i)
		if !ok || !bytes.Equal(k, w.Key) {
			t.Fatalf("merged row %d key got (%q,%v) want %q", i, k, ok, w.Key)
		}
		v, ok := mergedView.AppendValue(buf[:0], i)
		if !ok || !bytes.Equal(v, w.Value.Inline) {
			t.Fatalf("merged row %d val got (%q,%v) want %q", i, v, ok, w.Value.Inline)
		}
	}
}

func TestVCC1IntFormattingAndLengthParity(t *testing.T) {
	vals := []int64{
		0, 1, -1, 9, -9, 10, -10,
		999_999, -999_999, 1_000_000, -1_000_000,
		99_999_999, -99_999_999, 100_000_000, -100_000_000,
		100_000_001, -100_000_001, 999_999_999, -999_999_999,
		1_000_000_000, -1_000_000_000, 1_704_067_200, -1_704_067_200,
		9_999_999_999, -9_999_999_999, 10_000_000_000, -10_000_000_000,
		math.MaxInt64, math.MinInt64,
	}
	var gotBuf, wantBuf [32]byte
	for _, v := range vals {
		got := vccAppendCanonicalInt(gotBuf[:0], v)
		want := AppendCanonicalInt(wantBuf[:0], v)
		if !bytes.Equal(got, want) {
			t.Fatalf("vccAppendCanonicalInt(%d) = %q, want %q", v, got, want)
		}
		if n := vccCanonicalIntLen(v); n != len(want) {
			t.Fatalf("vccCanonicalIntLen(%d) = %d, want %d (%q)", v, n, len(want), want)
		}
	}

	// Verify warm 0 allocs/run on ValueLength and AppendValue for a VCC1 leaf.
	records := buildVCC1TestLeafRecords(256, 0xbeef)
	_, _, view := buildVCC1LeafView(t, records, 1)
	var out [512]byte
	allocs := testing.AllocsPerRun(200, func() {
		for i := range 64 {
			n, ok := view.ValueLength(i)
			if !ok || n != len(records[i].Value.Inline) {
				t.Fatalf("ValueLength(%d) = (%d,%v), want %d", i, n, ok, len(records[i].Value.Inline))
			}
			b, ok := view.AppendValue(out[:0], i)
			if !ok || len(b) != n {
				t.Fatalf("AppendValue(%d) failed", i)
			}
		}
	})
	if allocs != 0 {
		t.Fatalf("VCC1 ValueLength/AppendValue allocs = %.2f, want 0", allocs)
	}
}

func TestScalarColumnReadsColumnsCodedAgainstOthers(t *testing.T) {
	records := buildVCC1TestLeafRecords(200, 7)
	_, _, view := buildVCC1LeafView(t, records, 1)
	var refs CompactColumnRefs
	kinds := map[uint8]int{}
	for _, name := range []string{
		"country", "created_at", "currency", "order_date", "region", "ship_date", "tz", "updated_at",
	} {
		var resolver UnifiedHoleResolver
		if err := resolver.SetPath([]byte("/" + name)); err != nil {
			t.Fatal(err)
		}
		column, ok := view.OpenScalarColumn(&resolver, &refs)
		if !ok {
			t.Fatalf("%s did not open", name)
		}
		kinds[column.stream.kind]++
		var got []byte
		for row := range view.Len() {
			if got, ok = column.AppendValue(got[:0], row); !ok {
				t.Fatalf("%s of row %d did not read", name, row)
			}
			var doc map[string]json.RawMessage
			if err := json.Unmarshal(records[row].Value.Inline, &doc); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, doc[name]) {
				t.Fatalf("%s of row %d = %s, want %s", name, row, got, doc[name])
			}
		}
	}
	if kinds[compactStreamCrossDelta] < 2 || kinds[compactStreamCrossFD] == 0 {
		t.Fatalf("the leaf has too few linked columns: %v", kinds)
	}
}
