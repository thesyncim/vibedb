package storeio

import (
	"bytes"
	"compress/flate"
	"encoding/binary"
	"fmt"
	"math"
	"math/rand"
	"slices"
	"strconv"
	"testing"

	"github.com/pierrec/lz4/v4"
)

func makeALPCorpora(n int) map[string]struct {
	floats   []float64
	decimals [][]byte
	lo, hi   float64
	decLo    ALPDecimal
	decHi    ALPDecimal
} {
	out := make(map[string]struct {
		floats   []float64
		decimals [][]byte
		lo, hi   float64
		decLo    ALPDecimal
		decHi    ALPDecimal
	})

	// 1. prices_2dp: typical e-commerce prices (19.99, 100.00, 0.49..999.99)
	{
		rng := rand.New(rand.NewSource(11))
		fs := make([]float64, n)
		ds := make([][]byte, n)
		for i := range n {
			cents := int64(50 + rng.Intn(99950))
			ds[i] = formatCanonicalDecimal(nil, cents, 2)
			f, _ := strconv.ParseFloat(string(ds[i]), 64)
			fs[i] = f
		}
		out["prices_2dp"] = struct {
			floats   []float64
			decimals [][]byte
			lo, hi   float64
			decLo    ALPDecimal
			decHi    ALPDecimal
		}{fs, ds, 100.0, 250.0, ALPDecimal{10000, 2}, ALPDecimal{25000, 2}}
	}

	// 2. geo_lat_6dp: GPS latitude cluster around San Francisco (37.700000..37.820000)
	{
		rng := rand.New(rand.NewSource(22))
		fs := make([]float64, n)
		ds := make([][]byte, n)
		for i := range n {
			micro := int64(37_700_000 + rng.Intn(120_000))
			ds[i] = formatCanonicalDecimal(nil, micro, 6)
			f, _ := strconv.ParseFloat(string(ds[i]), 64)
			fs[i] = f
		}
		out["geo_lat_6dp"] = struct {
			floats   []float64
			decimals [][]byte
			lo, hi   float64
			decLo    ALPDecimal
			decHi    ALPDecimal
		}{fs, ds, 37.74, 37.78, ALPDecimal{37_740_000, 6}, ALPDecimal{37_780_000, 6}}
	}

	// 3. cpu_pct_1dp: CPU utilization 0.0..100.0
	{
		rng := rand.New(rand.NewSource(33))
		fs := make([]float64, n)
		ds := make([][]byte, n)
		for i := range n {
			tenths := int64(rng.Intn(1001))
			ds[i] = formatCanonicalDecimal(nil, tenths, 1)
			f, _ := strconv.ParseFloat(string(ds[i]), 64)
			fs[i] = f
		}
		out["cpu_pct_1dp"] = struct {
			floats   []float64
			decimals [][]byte
			lo, hi   float64
			decLo    ALPDecimal
			decHi    ALPDecimal
		}{fs, ds, 25.0, 50.0, ALPDecimal{250, 1}, ALPDecimal{500, 1}}
	}

	// 4. sensor_monotonic_3dp: slowly drifting temperature/pressure telemetry
	{
		rng := rand.New(rand.NewSource(44))
		fs := make([]float64, n)
		ds := make([][]byte, n)
		milli := int64(21_500)
		for i := range n {
			milli += int64(rng.Intn(11) - 4)
			ds[i] = formatCanonicalDecimal(nil, milli, 3)
			f, _ := strconv.ParseFloat(string(ds[i]), 64)
			fs[i] = f
		}
		out["sensor_monotonic_3dp"] = struct {
			floats   []float64
			decimals [][]byte
			lo, hi   float64
			decLo    ALPDecimal
			decHi    ALPDecimal
		}{fs, ds, 22.0, 26.0, ALPDecimal{22000, 3}, ALPDecimal{26000, 3}}
	}

	// 5. mixed_sci_exceptions: 95% 2dp prices + 5% scientific notation / -0.00 / trailing zeros
	{
		rng := rand.New(rand.NewSource(55))
		fs := make([]float64, n)
		ds := make([][]byte, n)
		specials := []string{"1.5e-4", "19.990", "-0.00", "2.5E+3", "0.0001"}
		for i := range n {
			if i%20 == 7 {
				s := specials[(i/20)%len(specials)]
				ds[i] = []byte(s)
				f, _ := strconv.ParseFloat(s, 64)
				fs[i] = f
			} else {
				cents := int64(-5000 + rng.Intn(50000))
				if cents == 0 {
					cents = 1
				}
				ds[i] = formatCanonicalDecimal(nil, cents, 2)
				f, _ := strconv.ParseFloat(string(ds[i]), 64)
				fs[i] = f
			}
		}
		out["mixed_sci_exceptions"] = struct {
			floats   []float64
			decimals [][]byte
			lo, hi   float64
			decLo    ALPDecimal
			decHi    ALPDecimal
		}{fs, ds, 10.0, 100.0, ALPDecimal{1000, 2}, ALPDecimal{10000, 2}}
	}

	// 6. random_ieee754: high-entropy random floats (must fall back cleanly to raw)
	{
		rng := rand.New(rand.NewSource(66))
		fs := make([]float64, n)
		ds := make([][]byte, n)
		for i := range n {
			b := rng.Uint64()
			// Avoid NaN in decimal string conversion; keep some NaN/+Inf/-Inf/-0.0 in float tests.
			f := math.Float64frombits(b)
			if math.IsNaN(f) || math.IsInf(f, 0) {
				f = rng.NormFloat64() * 1e6
			}
			fs[i] = f
			ds[i] = strconv.AppendFloat(nil, f, 'g', -1, 64)
		}
		out["random_ieee754"] = struct {
			floats   []float64
			decimals [][]byte
			lo, hi   float64
			decLo    ALPDecimal
			decHi    ALPDecimal
		}{fs, ds, -1000.0, 1000.0, ALPDecimal{-1000, 0}, ALPDecimal{1000, 0}}
	}

	return out
}

func TestALPFloat64RoundTripAndEdgeCases(t *testing.T) {
	// Edge values: -0.0, +0.0, quiet/signaling NaN payloads, +Inf, -Inf, subnormals, Max/SmallestNonzero.
	edges := []float64{
		0.0, math.Copysign(0.0, -1),
		math.NaN(),
		math.Float64frombits(0x7ff8000000000001),
		math.Float64frombits(0x7ff80000deadbeef),
		math.Inf(1), math.Inf(-1),
		math.SmallestNonzeroFloat64, -math.SmallestNonzeroFloat64,
		math.MaxFloat64, -math.MaxFloat64,
		19.99, 19.99, 0.29, -123.456, 100.0,
	}
	// Repeat decimals to dominate sampling so ALP chooses FOR with exceptions for all weird IEEE bits.
	vals := make([]float64, 0, 256)
	for i := range 200 {
		vals = append(vals, float64(1000+i*3)/100.0)
	}
	vals = append(vals, edges...)

	var scratch ALPScratch
	for _, withCRC := range []bool{false, true} {
		enc, mode := EncodeALPFloat64Into(nil, vals, withCRC, &scratch)
		var v ALPView
		rest, err := OpenALP(enc, &v)
		if err != nil || len(rest) != 0 {
			t.Fatalf("OpenALP(crc=%v, mode=%v): err=%v rest=%d", withCRC, mode, err, len(rest))
		}
		got, err := v.DecodeALPFloat64Into(nil, &scratch)
		if err != nil {
			t.Fatalf("DecodeALPFloat64Into: %v", err)
		}
		if len(got) != len(vals) {
			t.Fatalf("len mismatch: %d vs %d", len(got), len(vals))
		}
		for i := range vals {
			if math.Float64bits(got[i]) != math.Float64bits(vals[i]) {
				t.Fatalf("crc=%v row %d bit mismatch: got %x (%g) want %x (%g)",
					withCRC, i, math.Float64bits(got[i]), got[i], math.Float64bits(vals[i]), vals[i])
			}
		}

		// Verify range filter matches naive IEEE-754 filter on NaN/Inf/-0.0/boundaries.
		queries := [][4]any{
			{math.NaN(), 10.0, true, true},
			{10.0, math.NaN(), true, true},
			{math.Inf(-1), math.Inf(1), true, true},
			{0.0, 0.0, true, true},
			{0.0, 0.0, false, true},
			{10.0, 12.0, true, true},
			{10.0, 12.0, false, false},
			{11.0, 11.0, true, true},
			{100.0, 50.0, true, true},
			{math.MaxFloat64, math.MaxFloat64, true, true},
		}
		var sel []uint32
		for _, q := range queries {
			lo, hi := q[0].(float64), q[1].(float64)
			li, hiI := q[2].(bool), q[3].(bool)
			var want []uint32
			for i, x := range vals {
				if alpInFloatRange(x, lo, hi, li, hiI) {
					want = append(want, uint32(i))
				}
			}
			cnt, err := v.CountALPFloat64Range(lo, hi, li, hiI)
			if err != nil {
				t.Fatal(err)
			}
			sel, err = v.FilterALPFloat64RangeInto(sel, lo, hi, li, hiI)
			if err != nil {
				t.Fatal(err)
			}
			if cnt != len(want) || !slices.Equal(sel, want) {
				t.Fatalf("range [%g,%g] (%v,%v): got cnt=%d sel=%v want %v", lo, hi, li, hiI, cnt, sel, want)
			}
		}
	}

	// Verify all corpora round-trip bit-for-bit and byte-for-byte.
	corpora := makeALPCorpora(512)
	for name, c := range corpora {
		t.Run(name, func(t *testing.T) {
			encF, modeF := EncodeALPFloat64Into(nil, c.floats, true, &scratch)
			var vf ALPView
			if _, err := OpenALP(encF, &vf); err != nil {
				t.Fatal(err)
			}
			gotF, err := vf.DecodeALPFloat64Into(nil, &scratch)
			if err != nil {
				t.Fatal(err)
			}
			for i := range c.floats {
				if math.Float64bits(gotF[i]) != math.Float64bits(c.floats[i]) {
					t.Fatalf("float mismatch row %d (mode=%v)", i, modeF)
				}
			}
			var sel []uint32
			var wantF []uint32
			for i, x := range c.floats {
				if alpInFloatRange(x, c.lo, c.hi, true, true) {
					wantF = append(wantF, uint32(i))
				}
			}
			cntF, err := vf.CountALPFloat64Range(c.lo, c.hi, true, true)
			if err != nil {
				t.Fatal(err)
			}
			sel, err = vf.FilterALPFloat64RangeInto(sel, c.lo, c.hi, true, true)
			if err != nil {
				t.Fatal(err)
			}
			if cntF != len(wantF) || !slices.Equal(sel, wantF) {
				t.Fatalf("float range mismatch: cnt=%d len=%d want=%d", cntF, len(sel), len(wantF))
			}

			encD, modeD := EncodeALPDecimalStringsInto(nil, c.decimals, true, &scratch)
			var vd ALPView
			if _, err := OpenALP(encD, &vd); err != nil {
				t.Fatal(err)
			}
			data, spans, err := vd.DecodeAllALPDecimalStringsInto(nil, nil, &scratch)
			if err != nil {
				t.Fatal(err)
			}
			var one []byte
			for i, sp := range spans {
				if !bytes.Equal(data[sp.Start:sp.End], c.decimals[i]) {
					t.Fatalf("dec all mismatch row %d (mode=%v): got %q want %q", i, modeD, data[sp.Start:sp.End], c.decimals[i])
				}
				if i%31 == 0 {
					one, err = vd.DecodeALPDecimalStringInto(one[:0], i)
					if err != nil || !bytes.Equal(one, c.decimals[i]) {
						t.Fatalf("dec single mismatch row %d: got %q want %q err=%v", i, one, c.decimals[i], err)
					}
				}
			}
			var wantD []uint32
			for i, raw := range c.decimals {
				if decimalSpellingInRange(raw, c.decLo, c.decHi, true, true) {
					wantD = append(wantD, uint32(i))
				}
			}
			sel, err = vd.FilterALPDecimalRangeInto(sel, c.decLo, c.decHi, true, true)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(sel, wantD) {
				t.Fatalf("dec range mismatch (mode=%v): got %d want %d", modeD, len(sel), len(wantD))
			}
		})
	}
}

func TestALPCorruptFailsClosed(t *testing.T) {
	corpora := makeALPCorpora(64)
	c := corpora["mixed_sci_exceptions"]
	var scratch ALPScratch
	var v ALPView
	for _, enc := range [][]byte{
		func() []byte { b, _ := EncodeALPFloat64Into(nil, c.floats, true, &scratch); return b }(),
		func() []byte { b, _ := EncodeALPDecimalStringsInto(nil, c.decimals, true, &scratch); return b }(),
	} {
		for cut := range len(enc) {
			if _, err := OpenALP(enc[:cut], &v); err == nil {
				t.Fatalf("expected error on truncation cut=%d/%d", cut, len(enc))
			}
		}
		bad := bytes.Clone(enc)
		bad[len(bad)-1] ^= 0x01
		if _, err := OpenALP(bad, &v); err == nil {
			t.Fatal("expected CRC failure")
		}
		bad = bytes.Clone(enc)
		bad[6] = 1 << 3 // unknown flag
		if _, err := OpenALP(bad, &v); err == nil {
			t.Fatal("expected unknown flag failure")
		}
		bad = bytes.Clone(enc)
		bad[5] = 99 // unknown mode
		if _, err := OpenALP(bad, &v); err == nil {
			t.Fatal("expected unknown mode failure")
		}
	}
}

func FuzzALPCodec(f *testing.F) {
	corpora := makeALPCorpora(64)
	var scratch ALPScratch
	if b, _ := EncodeALPFloat64Into(nil, corpora["prices_2dp"].floats, true, &scratch); len(b) > 0 {
		f.Add(b)
	}
	if b, _ := EncodeALPDecimalStringsInto(nil, corpora["mixed_sci_exceptions"].decimals, true, &scratch); len(b) > 0 {
		f.Add(b)
	}
	var v ALPView
	var fdst []float64
	var ddata []byte
	var dspans []ColumnSpan
	var sel []uint32
	f.Fuzz(func(t *testing.T, data []byte) {
		if _, err := OpenALP(data, &v); err != nil {
			return
		}
		if v.Mode() < ALPModeDecimalRaw {
			got, err := v.DecodeALPFloat64Into(fdst, &scratch)
			if err != nil {
				t.Fatalf("DecodeALPFloat64Into failed on validated frame: %v", err)
			}
			fdst = got
			if v.Mode() != ALPModeFloat64Raw && len(got) > 0 {
				// Differential check: SIMD decode == scalar decode bit-for-bit.
				work := make([]int64, v.Rows())
				copy(work, scratch.decWork[:v.Rows()])
				scalar := make([]float64, v.Rows())
				alpInt64ToFloat64Scalar(scalar, work, v.exp, v.fac)
				for i := range v.excCount {
					p := v.excPosAt(i)
					scalar[p] = math.Float64frombits(binary.LittleEndian.Uint64(v.excBits[i*8:]))
				}
				for i := range got {
					if math.Float64bits(got[i]) != math.Float64bits(scalar[i]) {
						t.Fatalf("simd!=scalar at row %d", i)
					}
				}
			}
			_, _ = v.CountALPFloat64Range(-100, 1000, true, true)
			sel, _ = v.FilterALPFloat64RangeInto(sel, -100, 1000, true, true)
		} else {
			var err error
			ddata, dspans, err = v.DecodeAllALPDecimalStringsInto(ddata, dspans, &scratch)
			if err != nil {
				t.Fatalf("DecodeAllALPDecimalStringsInto failed on validated frame: %v", err)
			}
			sel, _ = v.FilterALPDecimalRangeInto(sel, ALPDecimal{-100, 0}, ALPDecimal{1000, 0}, true, true)
		}
	})
}

func TestALPCodecZeroAllocs(t *testing.T) {
	const n = 4096
	corpora := makeALPCorpora(n)
	prices := corpora["prices_2dp"]
	sensor := corpora["sensor_monotonic_3dp"]

	var scratch ALPScratch
	fBuf := make([]byte, 0, n*10)
	fOut := make([]float64, n)
	sel := make([]uint32, 0, n)
	var vf ALPView

	fEncDec := func() {
		fBuf, _ = EncodeALPFloat64Into(fBuf[:0], prices.floats, true, &scratch)
		if _, err := OpenALP(fBuf, &vf); err != nil {
			t.Fatal(err)
		}
		var err error
		if fOut, err = vf.DecodeALPFloat64Into(fOut, &scratch); err != nil {
			t.Fatal(err)
		}
		if _, err = vf.CountALPFloat64Range(prices.lo, prices.hi, true, true); err != nil {
			t.Fatal(err)
		}
		if sel, err = vf.FilterALPFloat64RangeInto(sel, prices.lo, prices.hi, true, true); err != nil {
			t.Fatal(err)
		}
	}
	for range 4 {
		fEncDec()
	}
	if allocs := testing.AllocsPerRun(50, fEncDec); allocs != 0 {
		t.Fatalf("ALP float64 FOR enc/dec/filter: %.1f allocs/run, want 0", allocs)
	}

	sBuf := make([]byte, 0, n*10)
	var vs ALPView
	fDeltaRun := func() {
		sBuf, _ = EncodeALPFloat64Into(sBuf[:0], sensor.floats, false, &scratch)
		if _, err := OpenALP(sBuf, &vs); err != nil {
			t.Fatal(err)
		}
		var err error
		if fOut, err = vs.DecodeALPFloat64Into(fOut, &scratch); err != nil {
			t.Fatal(err)
		}
		if sel, err = vs.FilterALPFloat64RangeInto(sel, sensor.lo, sensor.hi, true, true); err != nil {
			t.Fatal(err)
		}
	}
	for range 4 {
		fDeltaRun()
	}
	if allocs := testing.AllocsPerRun(50, fDeltaRun); allocs != 0 {
		t.Fatalf("ALP float64 Delta enc/dec/filter: %.1f allocs/run, want 0", allocs)
	}

	dBuf := make([]byte, 0, n*16)
	dData := make([]byte, 0, n*16)
	dSpans := make([]ColumnSpan, n)
	var vd ALPView
	dRun := func() {
		dBuf, _ = EncodeALPDecimalStringsInto(dBuf[:0], prices.decimals, true, &scratch)
		if _, err := OpenALP(dBuf, &vd); err != nil {
			t.Fatal(err)
		}
		var err error
		if dData, dSpans, err = vd.DecodeAllALPDecimalStringsInto(dData, dSpans, &scratch); err != nil {
			t.Fatal(err)
		}
		if sel, err = vd.FilterALPDecimalRangeInto(sel, prices.decLo, prices.decHi, true, true); err != nil {
			t.Fatal(err)
		}
	}
	for range 4 {
		dRun()
	}
	if allocs := testing.AllocsPerRun(50, dRun); allocs != 0 {
		t.Fatalf("ALP decimal enc/dec/filter: %.1f allocs/run, want 0", allocs)
	}
}

func TestALPCorpusMatrix(t *testing.T) {
	if testing.Short() {
		t.Skip("short")
	}
	const n = 4096
	corpora := makeALPCorpora(n)
	names := []string{"prices_2dp", "geo_lat_6dp", "cpu_pct_1dp", "sensor_monotonic_3dp", "mixed_sci_exceptions", "random_ieee754"}
	var scratch ALPScratch
	lz4Buf := make([]byte, lz4.CompressBlockBound(n*16))
	var flateBuf bytes.Buffer
	t.Logf("%-22s %6s %6s %7s %7s %8s %8s %10s", "corpus", "jsonB", "raw8B", "lz4B", "flateB", "alpFB", "alpDB", "modes")
	for _, name := range names {
		c := corpora[name]
		rawJSON := bytes.Join(c.decimals, []byte(","))
		rawF64 := make([]byte, n*8)
		for i, x := range c.floats {
			binary.LittleEndian.PutUint64(rawF64[i*8:], math.Float64bits(x))
		}
		var cLz4 lz4.Compressor
		ln, _ := cLz4.CompressBlock(rawF64, lz4Buf)
		lz4B := float64(ln) / n
		if ln == 0 {
			lz4B = 8.0
		}
		flateBuf.Reset()
		fw, _ := flate.NewWriter(&flateBuf, flate.BestSpeed)
		_, _ = fw.Write(rawF64)
		_ = fw.Close()
		alpF, modeF := EncodeALPFloat64Into(nil, c.floats, false, &scratch)
		alpD, modeD := EncodeALPDecimalStringsInto(nil, c.decimals, false, &scratch)
		t.Logf("%-22s %6.2f %6.2f %7.2f %7.2f %8.2f %8.2f  F=%d D=%d",
			name, float64(len(rawJSON))/n, 8.0, lz4B, float64(flateBuf.Len())/n,
			float64(len(alpF))/n, float64(len(alpD))/n, modeF, modeD)
	}
}

func BenchmarkALPCodec(b *testing.B) {
	const n = 4096
	corpora := makeALPCorpora(n)
	names := []string{"prices_2dp", "geo_lat_6dp", "cpu_pct_1dp", "sensor_monotonic_3dp", "mixed_sci_exceptions", "random_ieee754"}
	var scratch ALPScratch
	for _, name := range names {
		c := corpora[name]
		fBuf := make([]byte, 0, n*10)
		fBuf, _ = EncodeALPFloat64Into(fBuf[:0], c.floats, false, &scratch)
		var vf ALPView
		_, _ = OpenALP(fBuf, &vf)
		fOut := make([]float64, n)
		sel := make([]uint32, 0, n)
		b.Run(fmt.Sprintf("%s/f64_enc", name), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				fBuf, _ = EncodeALPFloat64Into(fBuf[:0], c.floats, false, &scratch)
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
			b.ReportMetric(float64(len(fBuf))/float64(n), "B/row")
		})
		b.Run(fmt.Sprintf("%s/f64_dec", name), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				fOut, _ = vf.DecodeALPFloat64Into(fOut, &scratch)
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
			b.ReportMetric(float64(len(fBuf))/float64(n), "B/row")
		})
		b.Run(fmt.Sprintf("%s/f64_filter_pushdown", name), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				sel, _ = vf.FilterALPFloat64RangeInto(sel, c.lo, c.hi, true, true)
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
		})
		b.Run(fmt.Sprintf("%s/f64_decode_then_filter", name), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				fOut, _ = vf.DecodeALPFloat64Into(fOut, &scratch)
				sel = sel[:0]
				for i, x := range fOut {
					if x >= c.lo && x <= c.hi {
						sel = append(sel, uint32(i))
					}
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
		})
	}
}
