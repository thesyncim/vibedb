package storeio

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"math/rand/v2"
	"testing"
)

func assertFloat64BitsEqual(t *testing.T, label string, got, want []float64) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s len got=%d want=%d", label, len(got), len(want))
	}
	for i := range want {
		gb, wb := math.Float64bits(got[i]), math.Float64bits(want[i])
		if gb != wb {
			t.Fatalf("%s [%d] bits got=%#016x (%g) want=%#016x (%g)", label, i, gb, got[i], wb, want[i])
		}
	}
}

func TestVPC2AllCodecsAndBitExactFloat64(t *testing.T) {
	var sc CascadeScratch
	var frame []byte
	var gotI []int64
	var gotF []float64
	var gotB [][]byte

	// 1. Float64 bit-exact special values: -0.0, +0.0, custom NaN payloads, +-Inf, subnormals.
	specials := []float64{
		math.Copysign(0, -1),                     // -0.0
		0.0,                                      // +0.0
		math.Float64frombits(0x7ff8000000000001), // quiet NaN payload 1
		math.Float64frombits(0x7ff8000000123456), // quiet NaN payload 2
		math.Float64frombits(0xfff8000000abcdef), // negative quiet NaN payload
		math.Inf(1),
		math.Inf(-1),
		math.SmallestNonzeroFloat64,
		-math.SmallestNonzeroFloat64,
		math.MaxFloat64,
		-math.MaxFloat64,
		1.0 / 3.0,
		1.0 / 3.0,
		1.0/3.0 + 1e-12,
	}
	// Repeat to exercise Gorilla, RLE, and Dict paths on specials.
	wide := make([]float64, 0, len(specials)*16)
	for range 16 {
		wide = append(wide, specials...)
	}
	var err error
	var codec CascadeCodec
	var wrapped bool
	frame, codec, wrapped, err = EncodeCascadeFloat64Into(frame, wide, &sc)
	if err != nil {
		t.Fatalf("specials encode: %v", err)
	}
	gotF, _, err = DecodeCascadeFloat64Into(gotF, frame, &sc)
	if err != nil {
		t.Fatalf("specials decode: %v", err)
	}
	assertFloat64BitsEqual(t, fmt.Sprintf("specials(%s,lz4=%v)", codec, wrapped), gotF, wide)

	// Explicitly exercise Gorilla XOR directly on specials!
	body, ok := tryEncodeGorillaXOR(nil, func() []uint64 {
		u := make([]uint64, len(wide))
		for i, f := range wide {
			u[i] = math.Float64bits(f)
		}
		return u
	}(), len(wide)*8)
	if !ok {
		t.Fatalf("Gorilla failed to compress repeated specials")
	}
	uOut := make([]uint64, len(wide))
	if err := decodeU64Body(uOut, body, CascadeCodecGorilla, &sc); err != nil {
		t.Fatalf("Gorilla decode specials: %v", err)
	}
	fOut := make([]float64, len(wide))
	for i, u := range uOut {
		fOut[i] = math.Float64frombits(u)
	}
	assertFloat64BitsEqual(t, "gorilla_direct_specials", fOut, wide)

	// 2. Int64 codecs: Const, RLE, DoubleDelta (timestamps), DeltaFOR, Dict, Raw.
	intCases := []struct {
		name string
		vals []int64
	}{
		{"empty", nil},
		{"single", []int64{math.MinInt64}},
		{"const", func() []int64 {
			v := make([]int64, 1024)
			for i := range v {
				v[i] = 42
			}
			return v
		}()},
		{"rle", func() []int64 {
			v := make([]int64, 1024)
			for i := range v {
				v[i] = int64(i / 64)
			}
			return v
		}()},
		{"double_delta_eventtime", func() []int64 {
			v := make([]int64, 1024)
			for i := range v {
				v[i] = 1734970000 + int64(i)
			}
			return v
		}()},
		{"delta_for_extremes", []int64{math.MinInt64, math.MaxInt64, math.MinInt64, 0, -1, 1, math.MaxInt64}},
		{"dict_userid", func() []int64 {
			rng := rand.New(rand.NewPCG(1, 2))
			v := make([]int64, 2048)
			for i := range v {
				v[i] = 1_000_000 + int64(rng.IntN(16))*1337
			}
			return v
		}()},
		{"raw_random", func() []int64 {
			rng := rand.New(rand.NewPCG(3, 4))
			v := make([]int64, 1024)
			for i := range v {
				v[i] = int64(rng.Uint64())
			}
			return v
		}()},
	}
	for _, tc := range intCases {
		t.Run("int64_"+tc.name, func(t *testing.T) {
			frame, codec, wrapped, err = EncodeCascadeInt64Into(frame, tc.vals, &sc)
			if err != nil {
				t.Fatalf("encode: %v", err)
			}
			gotI, gotCodec, err := DecodeCascadeInt64Into(gotI, frame, &sc)
			if err != nil {
				t.Fatalf("decode(%s): %v", codec, err)
			}
			if gotCodec != codec || len(gotI) != len(tc.vals) {
				t.Fatalf("meta mismatch codec=(%s/%s) len=(%d/%d)", gotCodec, codec, len(gotI), len(tc.vals))
			}
			for i := range tc.vals {
				if gotI[i] != tc.vals[i] {
					t.Fatalf("[%d] got=%d want=%d", i, gotI[i], tc.vals[i])
				}
			}
			t.Logf("%s: codec=%s lz4=%v %d B (%.2f B/row)", tc.name, codec, wrapped, len(frame), float64(len(frame))/float64(max(1, len(tc.vals))))
		})
	}

	// 3. Bytes codecs: empty, single, Const, RLE, Dict, Raw + LZ4 URLs.
	bytesCases := []struct {
		name string
		vals [][]byte
	}{
		{"empty", nil},
		{"single_empty_str", [][]byte{{}}},
		{"const", func() [][]byte {
			v := make([][]byte, 512)
			for i := range v {
				v[i] = []byte("https://example.com/")
			}
			return v
		}()},
		{"rle", func() [][]byte {
			v := make([][]byte, 512)
			for i := range v {
				v[i] = []byte(fmt.Sprintf("region-%d", i/64))
			}
			return v
		}()},
		{"dict_urls", func() [][]byte {
			pool := [][]byte{
				[]byte("https://vibedb.io/"),
				[]byte("https://vibedb.io/docs/sql"),
				[]byte("https://vibedb.io/benchmarks/clickbench"),
				[]byte("https://vibedb.io/pricing"),
			}
			rng := rand.New(rand.NewPCG(7, 8))
			v := make([][]byte, 2048)
			for i := range v {
				v[i] = pool[rng.IntN(len(pool))]
			}
			return v
		}()},
		{"raw_unique_urls_lz4", func() [][]byte {
			v := make([][]byte, 1024)
			for i := range v {
				v[i] = fmt.Appendf(nil, "https://shop.example.com/products/category-%02d/item-%06d?utm_source=newsletter&ref=home", i%10, i)
			}
			return v
		}()},
	}
	for _, tc := range bytesCases {
		t.Run("bytes_"+tc.name, func(t *testing.T) {
			frame, codec, wrapped, err = EncodeCascadeBytesInto(frame, tc.vals, &sc)
			if err != nil {
				t.Fatalf("encode: %v", err)
			}
			gotB, gotCodec, err := DecodeCascadeBytesViewInto(gotB, frame, &sc)
			if err != nil {
				t.Fatalf("decode(%s): %v", codec, err)
			}
			if gotCodec != codec || len(gotB) != len(tc.vals) {
				t.Fatalf("meta mismatch codec=(%s/%s) len=(%d/%d)", gotCodec, codec, len(gotB), len(tc.vals))
			}
			for i := range tc.vals {
				if !bytes.Equal(gotB[i], tc.vals[i]) {
					t.Fatalf("[%d] got=%q want=%q", i, gotB[i], tc.vals[i])
				}
			}
			t.Logf("%s: codec=%s lz4=%v %d B (%.2f B/row)", tc.name, codec, wrapped, len(frame), float64(len(frame))/float64(max(1, len(tc.vals))))
		})
	}
}

func TestVPC2Property100kRows(t *testing.T) {
	rng := rand.New(rand.NewPCG(20261223, 0x517cc1b727220a95))
	var sc CascadeScratch
	var frame []byte
	var gotI []int64
	var gotF []float64
	var gotB [][]byte

	sizes := []int{1, 2, 3, 7, 8, 9, 15, 16, 17, 63, 64, 65, 255, 256, 1024, 4096}
	total := 0
	for iter := 0; total < 120_000; iter++ {
		n := sizes[iter%len(sizes)]
		mode := iter % 6

		// Int64 round-trip.
		ints := make([]int64, n)
		base := int64(rng.Uint64())
		for i := range n {
			switch mode {
			case 0:
				ints[i] = base + int64(i)
			case 1:
				ints[i] = base + int64(i*5) + int64(rng.IntN(7)-3)
			case 2:
				ints[i] = base
			case 3:
				ints[i] = int64(i / max(1, n/4))
			case 4:
				ints[i] = int64(rng.IntN(16)) * 100
			default:
				if i%3 == 0 {
					ints[i] = math.MinInt64 + int64(i)
				} else if i%3 == 1 {
					ints[i] = math.MaxInt64 - int64(i)
				} else {
					ints[i] = int64(rng.Uint64())
				}
			}
		}
		var err error
		frame, _, _, err = EncodeCascadeInt64Into(frame, ints, &sc)
		if err != nil {
			t.Fatal(err)
		}
		gotI, _, err = DecodeCascadeInt64Into(gotI, frame, &sc)
		if err != nil {
			t.Fatalf("iter=%d mode=%d n=%d int decode: %v", iter, mode, n, err)
		}
		for i := range n {
			if gotI[i] != ints[i] {
				t.Fatalf("iter=%d mode=%d int[%d] got=%d want=%d", iter, mode, i, gotI[i], ints[i])
			}
		}

		// Float64 bit-exact round-trip.
		flts := make([]float64, n)
		cur := 100.25
		for i := range n {
			switch mode {
			case 0:
				cur += float64(rng.IntN(3)-1) * 0.001
				flts[i] = cur
			case 1:
				flts[i] = math.Copysign(0, -1)
			case 2:
				flts[i] = math.Float64frombits(0x7ff8000000000000 | uint64(i%8+1))
			case 3:
				flts[i] = float64(rng.IntN(8)) * 1.5
			case 4:
				flts[i] = math.Float64frombits(rng.Uint64())
			default:
				flts[i] = math.Inf(1 - 2*(i%2))
			}
		}
		frame, _, _, err = EncodeCascadeFloat64Into(frame, flts, &sc)
		if err != nil {
			t.Fatal(err)
		}
		gotF, _, err = DecodeCascadeFloat64Into(gotF, frame, &sc)
		if err != nil {
			t.Fatalf("iter=%d mode=%d n=%d float decode: %v", iter, mode, n, err)
		}
		assertFloat64BitsEqual(t, fmt.Sprintf("iter=%d/mode=%d", iter, mode), gotF, flts)

		// Bytes round-trip.
		bs := make([][]byte, n)
		for i := range n {
			switch mode {
			case 0:
				bs[i] = []byte("const-str")
			case 1:
				bs[i] = fmt.Appendf(nil, "run-%d", i/max(1, n/3))
			case 2:
				bs[i] = fmt.Appendf(nil, "dict-%d", rng.IntN(8))
			default:
				bs[i] = fmt.Appendf(nil, "https://example.com/p/%d/%04x", i, rng.Uint32()&0xffff)
			}
		}
		frame, _, _, err = EncodeCascadeBytesInto(frame, bs, &sc)
		if err != nil {
			t.Fatal(err)
		}
		gotB, _, err = DecodeCascadeBytesViewInto(gotB, frame, &sc)
		if err != nil {
			t.Fatalf("iter=%d mode=%d n=%d bytes decode: %v", iter, mode, n, err)
		}
		for i := range n {
			if !bytes.Equal(gotB[i], bs[i]) {
				t.Fatalf("iter=%d mode=%d bytes[%d] got=%q want=%q", iter, mode, i, gotB[i], bs[i])
			}
		}
		total += n
	}
	t.Logf("verified %d rows x 3 types = %d values across all codecs", total, total*3)
}

func TestVPC2FailClosedCorruptionAndOverflow(t *testing.T) {
	var sc CascadeScratch
	vals := make([]int64, 128)
	for i := range vals {
		vals[i] = 1734970000 + int64(i)
	}
	valid, _, _, err := EncodeCascadeInt64Into(nil, vals, &sc)
	if err != nil {
		t.Fatal(err)
	}
	var out []int64
	for cut := range len(valid) {
		if _, _, err := DecodeCascadeInt64Into(out, valid[:cut], &sc); err == nil {
			t.Fatalf("truncation cut=%d/%d accepted", cut, len(valid))
		}
	}
	bad := make([]byte, len(valid))
	for i := range valid {
		copy(bad, valid)
		bad[i] ^= 0x01
		if _, _, err := DecodeCascadeInt64Into(out, bad, &sc); err == nil {
			t.Fatalf("bit flip at byte %d accepted", i)
		}
	}
	resign := func(b []byte) []byte {
		c := append([]byte(nil), b...)
		end := len(c) - vpc2TrailerLen
		binary.LittleEndian.PutUint32(c[end:], crc32.Checksum(c[:end], cascadeCRCTable))
		return c
	}
	// Oversized row count with valid CRC.
	over := append([]byte(nil), valid...)
	binary.LittleEndian.PutUint32(over[8:12], vpc2MaxRows+1)
	if _, _, err := DecodeCascadeInt64Into(out, resign(over), &sc); !errors.Is(err, ErrCascadeLimit) {
		t.Fatalf("oversized rows err=%v want ErrCascadeLimit", err)
	}
	// Unknown flag bit.
	flagBad := append([]byte(nil), valid...)
	flagBad[7] = 1 << 3
	if _, _, err := DecodeCascadeInt64Into(out, resign(flagBad), &sc); !errors.Is(err, ErrCascadeCorrupt) {
		t.Fatalf("bad flag err=%v want ErrCascadeCorrupt", err)
	}
	// Wrong colKind.
	kindBad := append([]byte(nil), valid...)
	kindBad[5] = uint8(CascadeColBytes)
	if _, _, err := DecodeCascadeInt64Into(out, resign(kindBad), &sc); !errors.Is(err, ErrCascadeCorrupt) {
		t.Fatalf("wrong kind err=%v want ErrCascadeCorrupt", err)
	}
	// Non-zero reserved word.
	resBad := append([]byte(nil), valid...)
	resBad[20] = 1
	if _, _, err := DecodeCascadeInt64Into(out, resign(resBad), &sc); !errors.Is(err, ErrCascadeCorrupt) {
		t.Fatalf("nonzero reserved err=%v want ErrCascadeCorrupt", err)
	}
}

func makeClickBenchColumns(n int) (eventTime, userID, clientIP []int64, metrics []float64, urls [][]byte) {
	rng := rand.New(rand.NewPCG(4242, 9999))
	eventTime = make([]int64, n)
	userID = make([]int64, n)
	clientIP = make([]int64, n)
	metrics = make([]float64, n)
	urls = make([][]byte, n)

	urlPool := make([][]byte, 32)
	for i := range urlPool {
		urlPool[i] = fmt.Appendf(nil, "https://www.clickbench.example.com/articles/2026/12/topic-%02d/page-%03d?lang=en", i%8, i)
	}
	cur := 42.5
	for i := range n {
		eventTime[i] = 1734970000 + int64(i) + int64(i/16)*0 // monotonic 1s ticks
		userID[i] = 1_000_000_000 + int64(rng.IntN(64))*997
		clientIP[i] = 0x0a000000 + int64(i/8)*256 + int64(rng.IntN(256))
		if i%4 == 0 {
			cur += float64(rng.IntN(5)-2) * 0.01
		}
		metrics[i] = cur
		urls[i] = urlPool[rng.IntN(len(urlPool))]
	}
	return
}

func TestVPC2WarmZeroAllocs(t *testing.T) {
	const n = 4096
	eventTime, _, _, metrics, urls := makeClickBenchColumns(n)
	var sc CascadeScratch
	var fI, fF, fB []byte
	var dI []int64
	var dF []float64
	var dB [][]byte

	// Warmup all paths.
	fI, _, _, _ = EncodeCascadeInt64Into(fI, eventTime, &sc)
	dI, _, _ = DecodeCascadeInt64Into(dI, fI, &sc)
	fF, _, _, _ = EncodeCascadeFloat64Into(fF, metrics, &sc)
	dF, _, _ = DecodeCascadeFloat64Into(dF, fF, &sc)
	fB, _, _, _ = EncodeCascadeBytesInto(fB, urls, &sc)
	dB, _, _ = DecodeCascadeBytesViewInto(dB, fB, &sc)

	checks := []struct {
		name string
		fn   func()
	}{
		{"select_int64", func() { _ = SelectInt64Codec(eventTime, &sc) }},
		{"encode_int64", func() { fI, _, _, _ = EncodeCascadeInt64Into(fI, eventTime, &sc) }},
		{"decode_int64", func() { dI, _, _ = DecodeCascadeInt64Into(dI, fI, &sc) }},
		{"encode_float64", func() { fF, _, _, _ = EncodeCascadeFloat64Into(fF, metrics, &sc) }},
		{"decode_float64", func() { dF, _, _ = DecodeCascadeFloat64Into(dF, fF, &sc) }},
		{"encode_bytes", func() { fB, _, _, _ = EncodeCascadeBytesInto(fB, urls, &sc) }},
		{"decode_bytes", func() { dB, _, _ = DecodeCascadeBytesViewInto(dB, fB, &sc) }},
	}
	for _, ch := range checks {
		if allocs := testing.AllocsPerRun(50, ch.fn); allocs != 0 {
			t.Fatalf("%s warm allocs=%.1f, want 0", ch.name, allocs)
		}
	}
}

func BenchmarkVPC2ClickBenchCascade(b *testing.B) {
	const n = 16384
	eventTime, userID, clientIP, metrics, urls := makeClickBenchColumns(n)
	rawURLBytes := int64(0)
	for _, u := range urls {
		rawURLBytes += int64(len(u) + 4)
	}
	rawI64Bytes := int64(n * 8)
	var sc CascadeScratch

	b.Run("selector_int64_chunk", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_ = SelectInt64Codec(eventTime, &sc)
		}
	})

	intBench := []struct {
		name string
		vals []int64
	}{
		{"EventTime", eventTime},
		{"UserID", userID},
		{"ClientIP", clientIP},
	}
	for _, tc := range intBench {
		var frame []byte
		var out []int64
		frame, codec, wrapped, err := EncodeCascadeInt64Into(frame, tc.vals, &sc)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(tc.name+"/enc", func(b *testing.B) {
			b.SetBytes(rawI64Bytes)
			b.ReportAllocs()
			for b.Loop() {
				frame, _, _, _ = EncodeCascadeInt64Into(frame, tc.vals, &sc)
			}
			b.ReportMetric(float64(len(frame))/n, "B/row")
			b.ReportMetric(float64(rawI64Bytes)/float64(len(frame)), "ratio_x")
			_ = codec
			_ = wrapped
		})
		b.Run(tc.name+"/dec", func(b *testing.B) {
			b.SetBytes(rawI64Bytes)
			b.ReportAllocs()
			for b.Loop() {
				out, _, _ = DecodeCascadeInt64Into(out, frame, &sc)
			}
			b.ReportMetric(float64(len(frame))/n, "B/row")
			b.ReportMetric(float64(rawI64Bytes)/float64(len(frame)), "ratio_x")
		})
	}

	var fFrame []byte
	var fOut []float64
	fFrame, _, _, err := EncodeCascadeFloat64Into(fFrame, metrics, &sc)
	if err != nil {
		b.Fatal(err)
	}
	b.Run("FloatMetrics_Gorilla/enc", func(b *testing.B) {
		b.SetBytes(rawI64Bytes)
		b.ReportAllocs()
		for b.Loop() {
			fFrame, _, _, _ = EncodeCascadeFloat64Into(fFrame, metrics, &sc)
		}
		b.ReportMetric(float64(len(fFrame))/n, "B/row")
		b.ReportMetric(float64(rawI64Bytes)/float64(len(fFrame)), "ratio_x")
	})
	b.Run("FloatMetrics_Gorilla/dec", func(b *testing.B) {
		b.SetBytes(rawI64Bytes)
		b.ReportAllocs()
		for b.Loop() {
			fOut, _, _ = DecodeCascadeFloat64Into(fOut, fFrame, &sc)
		}
		b.ReportMetric(float64(len(fFrame))/n, "B/row")
		b.ReportMetric(float64(rawI64Bytes)/float64(len(fFrame)), "ratio_x")
	})

	var bFrame []byte
	var bOut [][]byte
	bFrame, _, _, err = EncodeCascadeBytesInto(bFrame, urls, &sc)
	if err != nil {
		b.Fatal(err)
	}
	b.Run("URL_Dict/enc", func(b *testing.B) {
		b.SetBytes(rawURLBytes)
		b.ReportAllocs()
		for b.Loop() {
			bFrame, _, _, _ = EncodeCascadeBytesInto(bFrame, urls, &sc)
		}
		b.ReportMetric(float64(len(bFrame))/n, "B/row")
		b.ReportMetric(float64(rawURLBytes)/float64(len(bFrame)), "ratio_x")
	})
	b.Run("URL_Dict/dec", func(b *testing.B) {
		b.SetBytes(rawURLBytes)
		b.ReportAllocs()
		for b.Loop() {
			bOut, _, _ = DecodeCascadeBytesViewInto(bOut, bFrame, &sc)
		}
		b.ReportMetric(float64(len(bFrame))/n, "B/row")
		b.ReportMetric(float64(rawURLBytes)/float64(len(bFrame)), "ratio_x")
	})
}

func TestVPC2RANSFixedHexAndALP(t *testing.T) {
	var sc CascadeScratch
	rng := rand.New(rand.NewPCG(701, 709))

	// 1. Lowercase 32-hex strings -> FixedHex (2:1 nibble packing, 0 allocs warm).
	const n = 2048
	lowerHex := make([][]byte, n)
	const hexChars = "0123456789abcdef"
	for i := range n {
		b := make([]byte, 32)
		for j := range b {
			b[j] = hexChars[rng.IntN(16)]
		}
		lowerHex[i] = b
	}
	frame, codec, _, err := EncodeCascadeBytesInto(nil, lowerHex, &sc)
	if err != nil {
		t.Fatal(err)
	}
	if codec != CascadeCodecFixedHex {
		t.Fatalf("lowerHex codec = %s, want fixed_hex", codec)
	}
	rawStrBytes := n * 32
	if len(frame) >= rawStrBytes*6/10 {
		t.Fatalf("lowerHex frame=%d B did not achieve ~2x packing over %d B", len(frame), rawStrBytes)
	}
	var outB [][]byte
	outB, gotCodec, err := DecodeCascadeBytesViewInto(outB[:0], frame, &sc)
	if err != nil || gotCodec != CascadeCodecFixedHex || len(outB) != n {
		t.Fatalf("lowerHex decode: codec=%s len=%d err=%v", gotCodec, len(outB), err)
	}
	for i := range n {
		if !bytes.Equal(outB[i], lowerHex[i]) {
			t.Fatalf("lowerHex[%d] mismatch", i)
		}
	}
	if a := testing.AllocsPerRun(50, func() {
		outB, _, err = DecodeCascadeBytesViewInto(outB[:0], frame, &sc)
		if err != nil {
			panic(err)
		}
	}); a != 0 {
		t.Fatalf("FixedHex warm decode allocated %.2f allocs/run, want 0", a)
	}

	// 2. Odd-length uppercase hex strings -> FixedHex + fail-closed trailing nibble check.
	upperOdd := make([][]byte, 128)
	const hexUpper = "0123456789ABCDEF"
	for i := range upperOdd {
		b := make([]byte, 15)
		for j := range b {
			b[j] = hexUpper[rng.IntN(16)]
		}
		upperOdd[i] = b
	}
	uFrame, uCodec, _, err := EncodeCascadeBytesInto(nil, upperOdd, &sc)
	if err != nil || uCodec != CascadeCodecFixedHex {
		t.Fatalf("upperOdd encode: codec=%s err=%v", uCodec, err)
	}
	outB, _, err = DecodeCascadeBytesViewInto(outB[:0], uFrame, &sc)
	if err != nil || len(outB) != len(upperOdd) {
		t.Fatalf("upperOdd decode failed: err=%v", err)
	}
	for i := range upperOdd {
		if !bytes.Equal(outB[i], upperOdd[i]) {
			t.Fatalf("upperOdd[%d] mismatch", i)
		}
	}
	// Flip trailing odd nibble (must fail closed).
	badOdd := bytes.Clone(uFrame)
	badOdd[vpc2HeaderLen+5+7] |= 0x01
	binary.LittleEndian.PutUint32(badOdd[len(badOdd)-vpc2TrailerLen:], crc32.Checksum(badOdd[:len(badOdd)-vpc2TrailerLen], cascadeCRCTable))
	if _, _, err := DecodeCascadeBytesViewInto(outB[:0], badOdd, &sc); !errors.Is(err, ErrCascadeCorrupt) {
		t.Fatalf("dirty odd nibble: got %v want ErrCascadeCorrupt", err)
	}

	// 3. Reject mutually exclusive LZ4|RANS flags.
	badFlags := bytes.Clone(frame)
	badFlags[7] = vpc2FlagLZ4 | vpc2FlagRANS
	binary.LittleEndian.PutUint32(badFlags[len(badFlags)-vpc2TrailerLen:], crc32.Checksum(badFlags[:len(badFlags)-vpc2TrailerLen], cascadeCRCTable))
	if _, _, err := DecodeCascadeBytesViewInto(outB[:0], badFlags, &sc); !errors.Is(err, ErrCascadeCorrupt) {
		t.Fatalf("LZ4|RANS flags: got %v want ErrCascadeCorrupt", err)
	}

	// 4. Fixed-length dashed UUID-style strings -> FixedRaw (zero +4 B/row offset bloat).
	dashed := make([][]byte, 256)
	for i := range dashed {
		b := make([]byte, 36)
		for j := range b {
			if j == 8 || j == 13 || j == 18 || j == 23 {
				b[j] = '-'
			} else {
				b[j] = hexChars[rng.IntN(16)]
			}
		}
		dashed[i] = b
	}
	dFrame, dCodec, _, err := EncodeCascadeBytesInto(nil, dashed, &sc)
	if err != nil || dCodec != CascadeCodecFixedRaw {
		t.Fatalf("dashed encode: codec=%s err=%v", dCodec, err)
	}
	outB, _, err = DecodeCascadeBytesViewInto(outB[:0], dFrame, &sc)
	if err != nil || len(outB) != len(dashed) {
		t.Fatalf("dashed decode: err=%v", err)
	}
	for i := range dashed {
		if !bytes.Equal(outB[i], dashed[i]) {
			t.Fatalf("dashed[%d] mismatch", i)
		}
	}

	// 5. Decimal telemetry floats -> bit-exact ALP (incl. -0.0, NaN payload, +-Inf) + 0 allocs warm.
	floats := make([]float64, 4096)
	for i := range floats {
		floats[i] = float64(rng.IntN(10_000)) / 100.0
	}
	floats[0] = math.Copysign(0, -1)
	floats[1] = math.Inf(1)
	floats[2] = math.Inf(-1)
	floats[3] = math.Float64frombits(0x7ff8000000005678)
	fFrame, fCodec, _, err := EncodeCascadeFloat64Into(nil, floats, &sc)
	if err != nil {
		t.Fatal(err)
	}
	var fOut []float64
	fOut, gotFC, err := DecodeCascadeFloat64Into(fOut[:0], fFrame, &sc)
	if err != nil || gotFC != fCodec || len(fOut) != len(floats) {
		t.Fatalf("floats decode: codec=%s len=%d err=%v", gotFC, len(fOut), err)
	}
	for i := range floats {
		if math.Float64bits(fOut[i]) != math.Float64bits(floats[i]) {
			t.Fatalf("floats[%d] bit mismatch: got %x want %x", i, math.Float64bits(fOut[i]), math.Float64bits(floats[i]))
		}
	}
	if a := testing.AllocsPerRun(50, func() {
		fOut, _, err = DecodeCascadeFloat64Into(fOut[:0], fFrame, &sc)
		if err != nil {
			panic(err)
		}
	}); a != 0 {
		t.Fatalf("float64 warm decode (codec=%s) allocated %.2f allocs/run, want 0", fCodec, a)
	}
	t.Logf("decimal telemetry floats (4096 rows): raw=%d B -> VPC2=%d B (%.2fx, codec=%s)",
		len(floats)*8, len(fFrame), float64(len(floats)*8)/float64(len(fFrame)), fCodec)
}
