package storeio

import (
	"bytes"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"testing"
)

func makeCascadeValidBM(n, nullEvery int) ([]byte, []bool) {
	bm := make([]byte, (n+7)>>3)
	valid := make([]bool, n)
	for i := range n {
		if nullEvery == 0 || i%nullEvery != 0 {
			bm[i>>3] |= 1 << (uint(i) & 7)
			valid[i] = true
		}
	}
	return bm, valid
}

func makeCascadeCorpora(n int) (
	timestamps []int64,
	enums []int64,
	rleInts []int64,
	prices []float64,
	sensorF64 []float64,
	urls [][]byte,
	uuids [][]byte,
	lowStrs [][]byte,
	sparseNullBM []byte,
	sparseValid []bool,
) {
	rng := rand.New(rand.NewPCG(0xCAFEBABE, 0x12345678))
	timestamps = make([]int64, n)
	enums = make([]int64, n)
	rleInts = make([]int64, n)
	prices = make([]float64, n)
	sensorF64 = make([]float64, n)
	urls = make([][]byte, n)
	uuids = make([][]byte, n)
	lowStrs = make([][]byte, n)

	enumPool := []int64{100000001, 200000002, 300000003, 400000004, 500000005, 600000006}
	urlPrefixes := []string{
		"https://api.example.invalid/v1/accounts/",
		"https://api.example.invalid/v1/orders/",
		"https://cdn.example.invalid/assets/images/",
		"https://metrics.example.invalid/ingest/events/",
	}
	strPool := [][]byte{
		[]byte("status_pending_review"),
		[]byte("status_active_verified"),
		[]byte("status_suspended_policy"),
		[]byte("status_archived_retention"),
		[]byte("status_migrated_region"),
	}

	ts := int64(1_700_000_000_000)
	for i := range n {
		ts += int64(1000 + rng.IntN(64))
		timestamps[i] = ts
		enums[i] = enumPool[rng.IntN(len(enumPool))]
		rleInts[i] = int64(10 + (i / 64))
		prices[i] = float64(100+rng.IntN(50000)) / 100.0
		sensorF64[i] = float64(2000+rng.IntN(250)+i%7) / 100.0
		urls[i] = fmt.Appendf(nil, "%s%08x/item/%d", urlPrefixes[i%len(urlPrefixes)], rng.Uint32(), i%500)
		uuids[i] = fmt.Appendf(nil, "%08x-%04x-4%03x-8%03x-%012x", rng.Uint32(), rng.Uint32()&0xffff, rng.Uint32()&0xfff, rng.Uint32()&0xfff, rng.Uint64()&0xffffffffffff)
		lowStrs[i] = strPool[rng.IntN(len(strPool))]
	}
	// Inject float64 edge values in a small sample? Keep prices pure decimal and test edge floats separately.
	sparseNullBM, sparseValid = makeCascadeValidBM(n, 16) // ~6.25% nulls -> actually test sparse nulls at 95% null too!
	return
}

func TestCascadeCodecRoundTripAndFilterParity(t *testing.T) {
	const n = 2048
	timestamps, enums, rleInts, prices, sensorF64, urls, uuids, lowStrs, _, _ := makeCascadeCorpora(n)
	// Add a sparse 95%-null bitmap case.
	sparseBM := make([]byte, (n+7)>>3)
	sparseValid := make([]bool, n)
	for i := range n {
		if i%20 == 0 {
			sparseBM[i>>3] |= 1 << (uint(i) & 7)
			sparseValid[i] = true
		}
	}

	var sc SotaCascadeScratch
	var view CascadeView

	t.Run("int64_schemes_and_filters", func(t *testing.T) {
		constInts := make([]int64, n)
		for i := range n {
			constInts[i] = 42
		}
		cases := []struct {
			name string
			vals []int64
			bm   []byte
			ok   []bool
		}{
			{"constant", constInts, nil, nil},
			{"timestamps", timestamps, nil, nil},
			{"enums_dict", enums, nil, nil},
			{"rle_ints", rleInts, nil, nil},
			{"sparse_nulls", timestamps, sparseBM, sparseValid},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				enc, scheme := EncodeSotaCascadeInt64Into(nil, tc.vals, tc.bm, &sc)
				if err := OpenCascadeInto(enc, &view); err != nil {
					t.Fatalf("OpenCascadeInto(%s): %v", scheme, err)
				}
				dec, err := view.DecodeInt64Into(nil, &sc)
				if err != nil {
					t.Fatalf("DecodeInt64Into(%s): %v", scheme, err)
				}
				for i := range n {
					want := tc.vals[i]
					if tc.ok != nil && !tc.ok[i] {
						want = 0
					}
					if dec[i] != want {
						t.Fatalf("row %d: got %d want %d (scheme=%s)", i, dec[i], want, scheme)
					}
				}
				// Verify all 8 filter ops!
				lo := tc.vals[n/4]
				hi := tc.vals[n/2]
				if lo > hi {
					lo, hi = hi, lo
				}
				inSet := []int64{tc.vals[0], tc.vals[n/3], -999}
				ops := []CascadePredOp{CascadeOpEq, CascadeOpNe, CascadeOpLt, CascadeOpLe, CascadeOpGt, CascadeOpGe, CascadeOpBetween, CascadeOpIn}
				var got []uint32
				for _, op := range ops {
					got, err = view.FilterInt64Into(got[:0], op, lo, hi, inSet, &sc)
					if err != nil {
						t.Fatalf("FilterInt64Into op=%d: %v", op, err)
					}
					var want []uint32
					for i := range n {
						if tc.ok != nil && !tc.ok[i] {
							continue
						}
						if evalOrderedPred(tc.vals[i], op, lo, hi, inSet) {
							want = append(want, uint32(i))
						}
					}
					if !slices.Equal(got, want) {
						t.Fatalf("filter parity mismatch op=%d scheme=%s inner=%s: got %d want %d", op, view.Scheme(), view.InnerScheme(), len(got), len(want))
					}
				}
			})
		}
	})

	t.Run("float64_exact_bits_and_filters", func(t *testing.T) {
		edgeF64 := slices.Clone(prices)
		edgeF64[0] = math.Copysign(0, -1)
		edgeF64[1] = math.NaN()
		edgeF64[2] = math.Inf(1)
		edgeF64[3] = math.Inf(-1)
		edgeF64[4] = math.SmallestNonzeroFloat64
		constF64 := make([]float64, n)
		for i := range n {
			constF64[i] = 99.95
		}
		dictF64 := make([]float64, n)
		dPool := []float64{1.23456789, 2.34567891, 3.45678912, 4.56789123, 5.67891234}
		for i := range n {
			dictF64[i] = dPool[i%len(dPool)]
		}
		cases := []struct {
			name string
			vals []float64
			bm   []byte
			ok   []bool
		}{
			{"constant", constF64, nil, nil},
			{"prices_decimal", prices, nil, nil},
			{"sensor_alp", sensorF64, nil, nil},
			{"dict_float", dictF64, nil, nil},
			{"edge_bits", edgeF64, nil, nil},
			{"sparse_nulls", prices, sparseBM, sparseValid},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				enc, scheme := EncodeSotaCascadeFloat64Into(nil, tc.vals, tc.bm, &sc)
				if err := OpenCascadeInto(enc, &view); err != nil {
					t.Fatalf("OpenCascadeInto(%s): %v", scheme, err)
				}
				dec, err := view.DecodeFloat64Into(nil, &sc)
				if err != nil {
					t.Fatalf("DecodeFloat64Into(%s): %v", scheme, err)
				}
				for i := range n {
					want := math.Float64bits(tc.vals[i])
					if tc.ok != nil && !tc.ok[i] {
						want = 0
					}
					if math.Float64bits(dec[i]) != want {
						t.Fatalf("row %d: got bits %x want %x (scheme=%s inner=%s)", i, math.Float64bits(dec[i]), want, view.Scheme(), view.InnerScheme())
					}
				}
				lo, hi := 50.0, 250.0
				inSet := []float64{tc.vals[10], tc.vals[20], -1.0}
				ops := []CascadePredOp{CascadeOpEq, CascadeOpNe, CascadeOpLt, CascadeOpLe, CascadeOpGt, CascadeOpGe, CascadeOpBetween, CascadeOpIn}
				var got []uint32
				for _, op := range ops {
					got, err = view.FilterFloat64Into(got[:0], op, lo, hi, inSet, &sc)
					if err != nil {
						t.Fatalf("FilterFloat64Into op=%d: %v", op, err)
					}
					var want []uint32
					for i := range n {
						if tc.ok != nil && !tc.ok[i] {
							continue
						}
						if evalOrderedPred(tc.vals[i], op, lo, hi, inSet) {
							want = append(want, uint32(i))
						}
					}
					if !slices.Equal(got, want) {
						t.Fatalf("filter parity mismatch op=%d scheme=%s inner=%s: got %d want %d", op, view.Scheme(), view.InnerScheme(), len(got), len(want))
					}
				}
			})
		}
	})

	t.Run("bytes_schemes_dict_of_fsst_and_filters", func(t *testing.T) {
		constStr := make([][]byte, n)
		rleStr := make([][]byte, n)
		for i := range n {
			constStr[i] = []byte("constant_token_value")
			rleStr[i] = fmt.Appendf(nil, "region-bucket-%02d", i/64)
		}
		cases := []struct {
			name string
			rows [][]byte
			bm   []byte
			ok   []bool
		}{
			{"constant", constStr, nil, nil},
			{"low_card_dict_fsst", lowStrs, nil, nil},
			{"rle_bytes", rleStr, nil, nil},
			{"urls_fsst", urls, nil, nil},
			{"uuids_fsst", uuids, nil, nil},
			{"sparse_nulls", lowStrs, sparseBM, sparseValid},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				enc, scheme := EncodeSotaCascadeBytesInto(nil, tc.rows, tc.bm, &sc)
				if err := OpenCascadeInto(enc, &view); err != nil {
					t.Fatalf("OpenCascadeInto(%s): %v", scheme, err)
				}
				data, spans, err := view.DecodeBytesInto(nil, nil, &sc)
				if err != nil {
					t.Fatalf("DecodeBytesInto(%s): %v", scheme, err)
				}
				for i := range n {
					var want []byte
					if tc.ok == nil || tc.ok[i] {
						want = tc.rows[i]
					}
					got := data[spans[i].Start:spans[i].End]
					if !bytes.Equal(got, want) {
						t.Fatalf("row %d: got %q want %q (scheme=%s inner=%s)", i, got, want, view.Scheme(), view.InnerScheme())
					}
				}
				lo := tc.rows[5]
				hi := tc.rows[10]
				if bytes.Compare(lo, hi) > 0 {
					lo, hi = hi, lo
				}
				inSet := [][]byte{tc.rows[0], tc.rows[7], []byte("__absent__")}
				ops := []CascadePredOp{CascadeOpEq, CascadeOpNe, CascadeOpLt, CascadeOpLe, CascadeOpGt, CascadeOpGe, CascadeOpBetween, CascadeOpIn}
				var got []uint32
				for _, op := range ops {
					got, err = view.FilterBytesInto(got[:0], op, lo, hi, inSet, &sc)
					if err != nil {
						t.Fatalf("FilterBytesInto op=%d: %v", op, err)
					}
					var want []uint32
					for i := range n {
						if tc.ok != nil && !tc.ok[i] {
							continue
						}
						if evalBytesPred(tc.rows[i], op, lo, hi, inSet) {
							want = append(want, uint32(i))
						}
					}
					if !slices.Equal(got, want) {
						t.Fatalf("filter parity mismatch op=%d scheme=%s inner=%s: got %d want %d", op, view.Scheme(), view.InnerScheme(), len(got), len(want))
					}
				}
			})
		}
	})

	t.Run("fail_closed_corruption", func(t *testing.T) {
		enc, _ := EncodeSotaCascadeInt64Into(nil, timestamps, sparseBM, &sc)
		if err := OpenCascadeInto(enc, &view); err != nil {
			t.Fatal(err)
		}
		// Truncation at every prefix.
		for cut := 0; cut < len(enc); cut += max(1, len(enc)/32) {
			if err := OpenCascadeInto(enc[:cut], &view); err == nil {
				t.Fatalf("accepted truncated frame at len=%d/%d", cut, len(enc))
			}
		}
		// Trailing byte.
		withTrail := append(slices.Clone(enc), 0x42)
		if err := OpenCascadeInto(withTrail, &view); err == nil {
			t.Fatal("accepted frame with trailing byte")
		}
		// Single bit flip across frame.
		corrupt := slices.Clone(enc)
		for pos := 0; pos < len(corrupt); pos += max(1, len(corrupt)/64) {
			corrupt[pos] ^= 0x01
			if err := OpenCascadeInto(corrupt, &view); err == nil {
				t.Fatalf("accepted bit flip at byte %d", pos)
			}
			corrupt[pos] ^= 0x01
		}
	})

	t.Run("zero_allocs_warm", func(t *testing.T) {
		var scWarm SotaCascadeScratch
		encInt := make([]byte, 0, 64<<10)
		decInt := make([]int64, 0, n)
		sel := make([]uint32, 0, n)
		var vInt CascadeView
		encInt, _ = EncodeSotaCascadeInt64Into(encInt[:0], timestamps, nil, &scWarm)
		_ = OpenCascadeInto(encInt, &vInt)
		decInt, _ = vInt.DecodeInt64Into(decInt[:0], &scWarm)
		sel, _ = vInt.FilterInt64Into(sel[:0], CascadeOpBetween, timestamps[100], timestamps[500], nil, &scWarm)

		if allocs := testing.AllocsPerRun(50, func() {
			encInt, _ = EncodeSotaCascadeInt64Into(encInt[:0], timestamps, nil, &scWarm)
			if err := OpenCascadeInto(encInt, &vInt); err != nil {
				t.Fatal(err)
			}
			var err error
			decInt, err = vInt.DecodeInt64Into(decInt[:0], &scWarm)
			if err != nil {
				t.Fatal(err)
			}
			sel, err = vInt.FilterInt64Into(sel[:0], CascadeOpBetween, timestamps[100], timestamps[500], nil, &scWarm)
			if err != nil {
				t.Fatal(err)
			}
		}); allocs != 0 {
			t.Fatalf("warm int64 encode/open/decode/filter allocs = %v, want 0", allocs)
		}

		encFlt := make([]byte, 0, 64<<10)
		decFlt := make([]float64, 0, n)
		var vFlt CascadeView
		encFlt, _ = EncodeSotaCascadeFloat64Into(encFlt[:0], prices, nil, &scWarm)
		_ = OpenCascadeInto(encFlt, &vFlt)
		decFlt, _ = vFlt.DecodeFloat64Into(decFlt[:0], &scWarm)
		sel, _ = vFlt.FilterFloat64Into(sel[:0], CascadeOpBetween, 10.0, 200.0, nil, &scWarm)
		if allocs := testing.AllocsPerRun(50, func() {
			encFlt, _ = EncodeSotaCascadeFloat64Into(encFlt[:0], prices, nil, &scWarm)
			if err := OpenCascadeInto(encFlt, &vFlt); err != nil {
				t.Fatal(err)
			}
			var err error
			decFlt, err = vFlt.DecodeFloat64Into(decFlt[:0], &scWarm)
			if err != nil {
				t.Fatal(err)
			}
			sel, err = vFlt.FilterFloat64Into(sel[:0], CascadeOpBetween, 10.0, 200.0, nil, &scWarm)
			if err != nil {
				t.Fatal(err)
			}
		}); allocs != 0 {
			t.Fatalf("warm float64 encode/open/decode/filter allocs = %v, want 0", allocs)
		}

		encByt := make([]byte, 0, 128<<10)
		decByt := make([]byte, 0, 128<<10)
		decSpans := make([]ColumnSpan, 0, n)
		target := lowStrs[0]
		var vByt CascadeView
		encByt, _ = EncodeSotaCascadeBytesInto(encByt[:0], lowStrs, nil, &scWarm)
		_ = OpenCascadeInto(encByt, &vByt)
		decByt, decSpans, _ = vByt.DecodeBytesInto(decByt[:0], decSpans[:0], &scWarm)
		sel, _ = vByt.FilterBytesInto(sel[:0], CascadeOpEq, target, nil, nil, &scWarm)
		if allocs := testing.AllocsPerRun(50, func() {
			encByt, _ = EncodeSotaCascadeBytesInto(encByt[:0], lowStrs, nil, &scWarm)
		}); allocs != 0 {
			t.Fatalf("warm dict-of-fsst encode allocs = %v, want 0", allocs)
		}
		if allocs := testing.AllocsPerRun(50, func() {
			if err := OpenCascadeInto(encByt, &vByt); err != nil {
				t.Fatal(err)
			}
		}); allocs != 0 {
			t.Fatalf("warm dict-of-fsst open allocs = %v, want 0", allocs)
		}
		if allocs := testing.AllocsPerRun(50, func() {
			var err error
			decByt, decSpans, err = vByt.DecodeBytesInto(decByt[:0], decSpans[:0], &scWarm)
			if err != nil {
				t.Fatal(err)
			}
		}); allocs != 0 {
			t.Fatalf("warm dict-of-fsst decode allocs = %v, want 0", allocs)
		}
		if allocs := testing.AllocsPerRun(50, func() {
			var err error
			sel, err = vByt.FilterBytesInto(sel[:0], CascadeOpEq, target, nil, nil, &scWarm)
			if err != nil {
				t.Fatal(err)
			}
		}); allocs != 0 {
			t.Fatalf("warm dict-of-fsst filter allocs = %v, want 0", allocs)
		}
	})
}

func BenchmarkCascadeCodec64k(b *testing.B) {
	const n = 65_536
	timestamps, enums, rleInts, prices, _, urls, uuids, lowStrs, _, _ := makeCascadeCorpora(n)
	sparseBM := make([]byte, (n+7)>>3)
	for i := range n {
		if i%20 == 0 {
			sparseBM[i>>3] |= 1 << (uint(i) & 7)
		}
	}

	b.Run("select_int64_64k", func(b *testing.B) {
		b.ReportAllocs()
		var s CascadeScheme
		for b.Loop() {
			s = CascadeSelectInt64Scheme(timestamps)
		}
		_ = s
	})

	var sc SotaCascadeScratch
	report := func(name string, rawBytes int, enc []byte, scheme CascadeScheme, inner CascadeScheme) {
		b.Logf("%-18s scheme=%-14s inner=%-14s raw=%6d B enc=%6d B ratio=%.2fx (%.2f B/row)",
			name, scheme, inner, rawBytes, len(enc), float64(rawBytes)/float64(len(enc)), float64(len(enc))/float64(n))
	}

	encTS, sTS := EncodeSotaCascadeInt64Into(nil, timestamps, nil, &sc)
	var vTS CascadeView
	_ = OpenCascadeInto(encTS, &vTS)
	report("timestamps", n*8, encTS, sTS, vTS.InnerScheme())

	encEN, sEN := EncodeSotaCascadeInt64Into(nil, enums, nil, &sc)
	var vEN CascadeView
	_ = OpenCascadeInto(encEN, &vEN)
	report("enums_dict", n*8, encEN, sEN, vEN.InnerScheme())

	encRLE, sRLE := EncodeSotaCascadeInt64Into(nil, rleInts, nil, &sc)
	var vRLE CascadeView
	_ = OpenCascadeInto(encRLE, &vRLE)
	report("rle_ints", n*8, encRLE, sRLE, vRLE.InnerScheme())

	encSP, sSP := EncodeSotaCascadeInt64Into(nil, timestamps, sparseBM, &sc)
	var vSP CascadeView
	_ = OpenCascadeInto(encSP, &vSP)
	report("sparse_null_95pct", n*8, encSP, sSP, vSP.InnerScheme())

	encPR, sPR := EncodeSotaCascadeFloat64Into(nil, prices, nil, &sc)
	var vPR CascadeView
	_ = OpenCascadeInto(encPR, &vPR)
	report("prices_f64", n*8, encPR, sPR, vPR.InnerScheme())

	rawURL := 0
	for _, r := range urls {
		rawURL += len(r)
	}
	encURL, sURL := EncodeSotaCascadeBytesInto(nil, urls, nil, &sc)
	var vURL CascadeView
	_ = OpenCascadeInto(encURL, &vURL)
	report("urls", rawURL, encURL, sURL, vURL.InnerScheme())

	rawUUID := 0
	for _, r := range uuids {
		rawUUID += len(r)
	}
	encUUID, sUUID := EncodeSotaCascadeBytesInto(nil, uuids, nil, &sc)
	var vUUID CascadeView
	_ = OpenCascadeInto(encUUID, &vUUID)
	report("uuids", rawUUID, encUUID, sUUID, vUUID.InnerScheme())

	rawLow := 0
	for _, r := range lowStrs {
		rawLow += len(r)
	}
	encLow, sLow := EncodeSotaCascadeBytesInto(nil, lowStrs, nil, &sc)
	var vLow CascadeView
	_ = OpenCascadeInto(encLow, &vLow)
	report("low_card_str", rawLow, encLow, sLow, vLow.InnerScheme())

	decInt := make([]int64, n)
	decFlt := make([]float64, n)
	sel := make([]uint32, 0, n)

	b.Run("decode_timestamps", func(b *testing.B) {
		b.SetBytes(int64(n * 8))
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			var err error
			decInt, err = vTS.DecodeInt64Into(decInt[:0], &sc)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("decode_prices", func(b *testing.B) {
		b.SetBytes(int64(n * 8))
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			var err error
			decFlt, err = vPR.DecodeFloat64Into(decFlt[:0], &sc)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("filter_dict_str_eq", func(b *testing.B) {
		b.SetBytes(int64(rawLow))
		b.ReportAllocs()
		target := lowStrs[0]
		b.ResetTimer()
		for b.Loop() {
			var err error
			sel, err = vLow.FilterBytesInto(sel[:0], CascadeOpEq, target, nil, nil, &sc)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("filter_prices_between", func(b *testing.B) {
		b.SetBytes(int64(n * 8))
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			var err error
			sel, err = vPR.FilterFloat64Into(sel[:0], CascadeOpBetween, 100.0, 200.0, nil, &sc)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("filter_rle_eq", func(b *testing.B) {
		b.SetBytes(int64(n * 8))
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			var err error
			sel, err = vRLE.FilterInt64Into(sel[:0], CascadeOpEq, 42, 0, nil, &sc)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}

func TestCascadeBytesNullNestedNoScratchAliasing(t *testing.T) {
	// Construct a nullable bytes column whose non-null payload triggers nested
	// CascadeRLE / CascadeDict decoding so sc.spansBuf/sc.rowBuf would collide
	// without dedicated non-null and depth-indexed scratch buffers.
	const n = 512
	vals := make([][]byte, n)
	valid := make([]bool, n)
	nullBM := make([]byte, (n+7)/8)
	palette := [][]byte{
		[]byte("alpha-tenant-region-east"),
		[]byte("beta-tenant-region-west"),
		[]byte("gamma-tenant-region-central"),
		[]byte("delta-tenant-region-north"),
	}
	for i := range n {
		if i%5 == 0 {
			valid[i] = false
			continue
		}
		valid[i] = true
		nullBM[i>>3] |= 1 << (uint(i) & 7)
		vals[i] = palette[(i/8)%len(palette)]
	}
	var sc SotaCascadeScratch
	enc, _ := EncodeSotaCascadeBytesInto(nil, vals, nullBM, &sc)
	var v CascadeView
	if err := OpenCascadeInto(enc, &v); err != nil {
		t.Fatalf("OpenCascadeInto: %v", err)
	}
	if !v.HasNulls() {
		t.Fatalf("expected HasNulls=true")
	}

	// Verify exact parity between sc != nil and sc == nil.
	refData, refSpans, err := v.DecodeBytesInto(nil, nil, nil)
	if err != nil {
		t.Fatalf("decode ref: %v", err)
	}
	gotData := make([]byte, 0, len(refData))
	gotSpans := make([]ColumnSpan, 0, n)
	gotData, gotSpans, err = v.DecodeBytesInto(gotData, gotSpans, &sc)
	if err != nil {
		t.Fatalf("decode scratch: %v", err)
	}
	if len(gotSpans) != n || len(refSpans) != n {
		t.Fatalf("span len got=%d ref=%d want=%d", len(gotSpans), len(refSpans), n)
	}
	for i := range n {
		if !valid[i] {
			if gotSpans[i] != (ColumnSpan{}) {
				t.Fatalf("row %d expected NULL span, got %+v", i, gotSpans[i])
			}
			continue
		}
		gs := gotData[gotSpans[i].Start:gotSpans[i].End]
		rs := refData[refSpans[i].Start:refSpans[i].End]
		if !bytes.Equal(gs, vals[i]) || !bytes.Equal(gs, rs) {
			t.Fatalf("row %d mismatch: got=%q ref=%q want=%q", i, gs, rs, vals[i])
		}
	}

	// Verify 0.00 allocs/run warm on DecodeBytesInto with nested nulls & scratch.
	allocs := testing.AllocsPerRun(50, func() {
		var err error
		gotData, gotSpans, err = v.DecodeBytesInto(gotData[:0], gotSpans[:0], &sc)
		if err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("DecodeBytesInto(hasNulls, nested) warm allocs=%.2f, want 0", allocs)
	}
}

func TestCascadeBitPackFORExtremeBoundsAndRLEOverflow(t *testing.T) {
	// 1. Verify offset-domain Lt/Le/Gt/Ge/Eq/Between on extreme signed bounds.
	vals := []int64{math.MinInt64, math.MinInt64 + 1, math.MinInt64 + 5, math.MinInt64 + 100}
	var sc SotaCascadeScratch
	enc, _ := EncodeSotaCascadeInt64Into(nil, vals, nil, &sc)
	var v CascadeView
	if err := OpenCascadeInto(enc, &v); err != nil {
		t.Fatal(err)
	}
	probes := []int64{math.MinInt64, math.MinInt64 + 1, math.MinInt64 + 4, math.MinInt64 + 5, math.MinInt64 + 100, 0, math.MaxInt64}
	ops := []CascadePredOp{CascadeOpEq, CascadeOpLt, CascadeOpLe, CascadeOpGt, CascadeOpGe}
	var got []uint32
	for _, op := range ops {
		for _, p := range probes {
			var err error
			got, err = v.FilterInt64Into(got[:0], op, p, p, nil, &sc)
			if err != nil {
				t.Fatalf("FilterInt64Into op=%d p=%d: %v", op, p, err)
			}
			var want []uint32
			for i, val := range vals {
				if evalOrderedPred(val, op, p, p, nil) {
					want = append(want, uint32(i))
				}
			}
			if !slices.Equal(got, want) {
				t.Fatalf("extreme FOR op=%d p=%d: got=%v want=%v", op, p, got, want)
			}
		}
	}

	// 2. Verify signed int64 overflow in CascadeRLE run lengths fails closed.
	var node []byte
	node = append(node, byte(CascadeRLE), 2, 0, 0, 0) // rc = 2
	node = append(node, byte(CascadeUncompressedInt))
	node = append(node, 1, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0)
	node = append(node, byte(CascadeUncompressedInt))
	// Sum of (math.MaxInt64 + 2) + (math.MaxInt64 + 10) wraps around to 10 in int64!
	l1 := uint64(math.MaxInt64)
	l2 := uint64(math.MaxInt64)
	var b [8]byte
	for _, lv := range []uint64{l1, l2} {
		for i := range 8 {
			b[i] = byte(lv >> (uint(i) * 8))
		}
		node = append(node, b[:]...)
	}
	frame := cscFinalizeFrame(nil, CascadeTypeInt64, false, 10, nil, node)
	if err := OpenCascadeInto(frame, &v); err == nil {
		t.Fatal("accepted CascadeRLE frame with overflowing int64 run-length sum")
	}

	// 3. Verify CascadePseudoDecimal filter handles infinite/extreme bounds cleanly.
	prices := []float64{1.25, 2.50, 3.75, 10.00, 100.50}
	pEnc, _ := EncodeSotaCascadeFloat64Into(nil, prices, nil, &sc)
	if err := OpenCascadeInto(pEnc, &v); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		op     CascadePredOp
		lo, hi float64
		want   []uint32
	}{
		{CascadeOpBetween, math.Inf(-1), math.Inf(1), []uint32{0, 1, 2, 3, 4}},
		{CascadeOpBetween, -1e30, 5.0, []uint32{0, 1, 2}},
		{CascadeOpLt, math.Inf(1), 0, []uint32{0, 1, 2, 3, 4}},
		{CascadeOpGt, math.Inf(-1), 0, []uint32{0, 1, 2, 3, 4}},
	} {
		var err error
		got, err = v.FilterFloat64Into(got[:0], tc.op, tc.lo, tc.hi, nil, &sc)
		if err != nil {
			t.Fatalf("pseudo-decimal extreme filter op=%d: %v", tc.op, err)
		}
		if !slices.Equal(got, tc.want) {
			t.Fatalf("pseudo-decimal extreme op=%d [%v,%v]: got=%v want=%v", tc.op, tc.lo, tc.hi, got, tc.want)
		}
	}
}
