package codec

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/binary"
	"math"
	"math/rand/v2"
	"os"
	"strings"
	"testing"

	"github.com/pierrec/lz4/v4"
	"github.com/thesyncim/vibedb/internal/crc32c"
)

func TestALPFrameChecksumsAndDeclaredLength(t *testing.T) {
	for _, n := range []int{0, 1, 32, 128, 513} {
		end := afmHdrLen + 8*n
		frame := make([]byte, end+4)
		for i := afmHdrLen; i < end; i++ {
			frame[i] = byte(i*37 + 1)
		}
		writeAFMHdr(frame, afmModeRaw, 0, 0, uint32(n), 0, uint32(8*n))
		if binary.LittleEndian.Uint32(frame[20:]) != crc32c.Checksum(frame[:20]) ||
			binary.LittleEndian.Uint32(frame[end:]) != crc32c.Checksum(frame[afmHdrLen:end]) {
			t.Fatalf("incorrect CRC32C for %d values", n)
		}
		if _, err := OpenALPFrame(frame); err != nil {
			t.Fatalf("opening %d values failed with %v", n, err)
		}
		for _, short := range []int{0, afmHdrLen - 1, len(frame) - 1} {
			if _, err := OpenALPFrame(frame[:short]); err != ErrALPCorrupt {
				t.Fatalf("truncation to %d bytes returned %v", short, err)
			}
		}
		// Keep the header checksum valid so the decoder has to check the length.
		binary.LittleEndian.PutUint32(frame[16:], math.MaxUint32)
		binary.LittleEndian.PutUint32(frame[20:], crc32c.Checksum(frame[:20]))
		if _, err := OpenALPFrame(frame); err != ErrALPCorrupt {
			t.Fatalf("oversized body length returned %v", err)
		}
	}
}

func TestALPNoUnsafeNoGoroutines(t *testing.T) {
	data, err := os.ReadFile("alp_markov.go")
	if err != nil {
		t.Fatal(err)
	}
	src := string(data)
	if strings.Contains(src, `"unsafe"`) {
		t.Fatal("alp_markov.go must not import unsafe")
	}
	if strings.Contains(src, "go func") {
		t.Fatal("alp_markov.go must not spawn goroutines")
	}
}

func makeALPDatasets(n int) map[string][]float64 {
	rng := rand.New(rand.NewPCG(101, 202))
	fin := make([]float64, n)
	gps := make([]float64, n)
	sensor := make([]float64, n)
	sparse := make([]float64, n)
	rnd := make([]float64, n)

	var ctr [8]byte
	for i := range n {
		fin[i] = math.Round(10000+float64(rng.IntN(50000))) / 100.0
		gps[i] = math.Round(37_774929+float64((i%5000)-2500)) / 1_000_000.0
		sensor[i] = math.Round((21.5+math.Sin(float64(i)*0.01)*3.0)*1000) / 1000.0
		// Sparse mixed with -0.0, NaN with custom payload, +Inf, -Inf, subnormal.
		switch i {
		case 0:
			sparse[i] = math.Copysign(0, -1) // -0.0
		case 7:
			sparse[i] = math.Float64frombits(0x7ff8000000001234) // NaN payload
		case 19:
			sparse[i] = math.Inf(1)
		case 41:
			sparse[i] = math.Inf(-1)
		case 113:
			sparse[i] = math.SmallestNonzeroFloat64
		default:
			sparse[i] = math.Round(float64(1000+i%1000)) / 100.0
		}
		binary.LittleEndian.PutUint64(ctr[:], uint64(i))
		sum := sha256.Sum256(ctr[:])
		rnd[i] = math.Float64frombits(binary.LittleEndian.Uint64(sum[:8]))
	}
	return map[string][]float64{
		"financial_prices": fin,
		"gps_telemetry":    gps,
		"sensor_smooth":    sensor,
		"sparse_special":   sparse,
		"random_entropy":   rnd,
	}
}

func alpRawBytes(vals []float64) []byte {
	b := make([]byte, len(vals)*8)
	for i, v := range vals {
		binary.LittleEndian.PutUint64(b[i*8:], math.Float64bits(v))
	}
	return b
}

func alpLZ4Size(raw []byte) int {
	dst := make([]byte, lz4.CompressBlockBound(len(raw)))
	var c lz4.Compressor
	n, err := c.CompressBlock(raw, dst)
	if err != nil || n == 0 || n >= len(raw) {
		return len(raw)
	}
	return n
}

func alpGzipSize(raw []byte) int {
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	_, _ = w.Write(raw)
	_ = w.Close()
	return min(buf.Len(), len(raw))
}

func TestALPRoundtripBitExactAndFailClosed(t *testing.T) {
	datasets := makeALPDatasets(4096)
	var sc ALPDecodeScratch
	var out []float64

	for name, vals := range datasets {
		framed := MarshalALPInto(nil, vals)
		maxAllowed := len(vals)*8 + afmHdrLen + frameCRCLen
		if len(framed) > maxAllowed {
			t.Fatalf("%s: MDL expansion framed=%d > maxAllowed=%d", name, len(framed), maxAllowed)
		}
		f, err := OpenALPFrame(framed)
		if err != nil {
			t.Fatalf("%s: OpenALPFrame: %v", name, err)
		}
		out, err = f.DecodeALPBatchInto(out, &sc)
		if err != nil {
			t.Fatalf("%s: DecodeALPBatchInto: %v", name, err)
		}
		for i, want := range vals {
			if math.Float64bits(out[i]) != math.Float64bits(want) {
				t.Fatalf("%s: row %d bit mismatch got=%x want=%x", name, i, math.Float64bits(out[i]), math.Float64bits(want))
			}
		}
		// Spot-check point decode including special rows.
		for _, r := range []int{0, 7, 19, 41, 113, len(vals) - 1} {
			got, err := f.DecodeALPAtInto(r, &sc)
			if err != nil {
				t.Fatalf("%s: DecodeALPAtInto(%d): %v", name, r, err)
			}
			if math.Float64bits(got) != math.Float64bits(vals[r]) {
				t.Fatalf("%s: point row %d bit mismatch got=%x want=%x", name, r, math.Float64bits(got), math.Float64bits(vals[r]))
			}
		}
	}

	// Empty & constant fast paths.
	if f, err := OpenALPFrame(MarshalALPInto(nil, nil)); err != nil || f.Count() != 0 {
		t.Fatalf("empty failed: f=%v err=%v", f, err)
	}
	negZero := []float64{math.Copysign(0, -1), math.Copysign(0, -1), math.Copysign(0, -1)}
	fz, err := OpenALPFrame(MarshalALPInto(nil, negZero))
	if err != nil {
		t.Fatal(err)
	}
	zv, err := fz.DecodeALPAtInto(1, &sc)
	if err != nil || math.Float64bits(zv) != math.Float64bits(math.Copysign(0, -1)) {
		t.Fatalf("negative zero constant failed: %x err=%v", math.Float64bits(zv), err)
	}

	// Fail-closed CRC32C and truncation checks.
	framed := MarshalALPInto(nil, datasets["financial_prices"])
	badHdr := append([]byte(nil), framed...)
	badHdr[9] ^= 0x01
	if _, err := OpenALPFrame(badHdr); err == nil {
		t.Fatal("expected error for header bit flip")
	}
	badBody := append([]byte(nil), framed...)
	badBody[len(badBody)-2] ^= 0x40
	if _, err := OpenALPFrame(badBody); err == nil {
		t.Fatal("expected error for body bit flip")
	}
	if _, err := OpenALPFrame(framed[:12]); err == nil {
		t.Fatal("expected error for truncated frame")
	}
	f, _ := OpenALPFrame(framed)
	if _, err := f.DecodeALPAtInto(len(datasets["financial_prices"]), &sc); err == nil {
		t.Fatal("expected out-of-range error")
	}
}

func TestALPZeroAllocsWarm(t *testing.T) {
	ds := makeALPDatasets(4096)
	framed := MarshalALPInto(nil, ds["financial_prices"])
	f, err := OpenALPFrame(framed)
	if err != nil {
		t.Fatal(err)
	}
	var sc ALPDecodeScratch
	buf := make([]float64, 0, 4096)
	buf, err = f.DecodeALPBatchInto(buf, &sc)
	if err != nil {
		t.Fatal(err)
	}
	var encSc alpEncodeScratch
	framed = encSc.marshalInto(framed[:0], ds["financial_prices"])
	if allocs := testing.AllocsPerRun(50, func() {
		framed = encSc.marshalInto(framed[:0], ds["financial_prices"])
	}); allocs != 0 {
		t.Fatalf("MarshalALPInto warm allocs=%.2f, want 0.00", allocs)
	}
	if allocs := testing.AllocsPerRun(50, func() {
		buf, _ = f.DecodeALPBatchInto(buf, &sc)
	}); allocs != 0 {
		t.Fatalf("DecodeALPBatchInto warm allocs=%.2f, want 0.00", allocs)
	}
	if f.Mode() == ALPMode(afmModeALP) && f.subMode == afmSubFOR && !f.ransEncoded {
		if allocs := testing.AllocsPerRun(100, func() {
			_, _ = f.DecodeALPAtInto(123, &sc)
		}); allocs != 0 {
			t.Fatalf("DecodeALPAtInto warm allocs=%.2f, want 0.00", allocs)
		}
	}
}

func TestALPFailClosedMalformedALPBody(t *testing.T) {
	makeFrame := func(subMode, flags, forWidth uint8, count uint32, data []byte) []byte {
		bodyLen := 15 + len(data)
		out := make([]byte, afmHdrLen+bodyLen+frameCRCLen)
		body := out[afmHdrLen : afmHdrLen+bodyLen]
		body[0] = subMode
		body[1] = flags
		binary.LittleEndian.PutUint64(body[2:10], 0)
		body[10] = forWidth
		binary.LittleEndian.PutUint32(body[11:15], uint32(len(data)))
		copy(body[15:], data)
		writeAFMHdr(out, afmModeALP, 2, 0, count, 0, uint32(bodyLen))
		return out
	}
	cases := []struct {
		name  string
		frame []byte
	}{
		{"bitpacked_and_rans", makeFrame(afmSubFOR, 0x03, 8, 4, make([]byte, 4))},
		{"width0_with_data", makeFrame(afmSubFOR, 0x00, 0, 4, make([]byte, 1))},
		{"width0_bitpacked", makeFrame(afmSubFOR, 0x01, 0, 4, nil)},
		{"width0_rans", makeFrame(afmSubFOR, 0x02, 0, 4, nil)},
		{"bitpacked_width65", makeFrame(afmSubFOR, 0x01, 65, 4, make([]byte, 64))},
		{"bitpacked_truncated", makeFrame(afmSubFOR, 0x01, 16, 4, make([]byte, 7))},
		{"raw_width9", makeFrame(afmSubFOR, 0x00, 9, 2, make([]byte, 18))},
		{"raw_wrong_len", makeFrame(afmSubFOR, 0x00, 4, 4, make([]byte, 12))},
	}
	for _, tc := range cases {
		if _, err := OpenALPFrame(tc.frame); err == nil {
			t.Fatalf("%s: OpenALPFrame accepted malformed AFM1 frame", tc.name)
		}
		var af ALPFrame
		if err := af.open(tc.frame); err == nil {
			t.Fatalf("%s: openALPFrameValue accepted malformed AFM1 frame", tc.name)
		}
	}
}

var alpBenchSink float64

func BenchmarkAFM1VsLZ4AndGzip64K(b *testing.B) {
	const n = 65536
	datasets := makeALPDatasets(n)
	order := []string{"financial_prices", "gps_telemetry", "sensor_smooth", "sparse_special", "random_entropy"}
	for _, name := range order {
		vals := datasets[name]
		raw := alpRawBytes(vals)
		lz4B := alpLZ4Size(raw)
		gzB := alpGzipSize(raw)
		framed := MarshalALPInto(nil, vals)
		f, err := OpenALPFrame(framed)
		if err != nil {
			b.Fatal(err)
		}
		var sc ALPDecodeScratch
		buf := make([]float64, 0, n)
		exp, fac, pc := f.Params()
		b.Run(name, func(b *testing.B) {
			b.ReportMetric(float64(len(framed))/float64(n), "AFM1_B/val")
			b.ReportMetric(float64(len(raw))/float64(len(framed)), "AFM1_x")
			b.ReportMetric(float64(len(raw))/float64(gzB), "gzip_x")
			b.ReportMetric(float64(len(raw))/float64(lz4B), "lz4_x")
			b.Logf("%-16s | raw=8.00 B | LZ4=%.2f B (%.2fx) | gzip=%.2f B (%.2fx) | AFM1=%.2f B (%.2fx) mode=%d exp=%d fac=%d patches=%d",
				name, float64(lz4B)/float64(n), float64(len(raw))/float64(lz4B),
				float64(gzB)/float64(n), float64(len(raw))/float64(gzB),
				float64(len(framed))/float64(n), float64(len(raw))/float64(len(framed)),
				f.Mode(), exp, fac, pc)
			b.SetBytes(int64(len(raw)))
			b.ReportAllocs()
			for range b.N {
				buf, _ = f.DecodeALPBatchInto(buf, &sc)
				alpBenchSink = buf[0]
			}
		})
	}
}

func TestALPEncoderPoolBounds(t *testing.T) {
	sc := alpEncodeScratch{raw: make([]byte, 8, 64), tx: make([]byte, alpPoolMaxBytes+1)}
	if !sc.resetForPool() || len(sc.raw) != 0 || cap(sc.raw) != 64 || sc.tx != nil {
		t.Fatal("unexpected ALP scratch retention")
	}
	sc.raw = make([]byte, alpPoolMaxBytes+1)
	sc.tx = make([]byte, 64)
	if sc.resetForPool() || sc.raw != nil || sc.tx != nil {
		t.Fatal("pool retained an oversized ALP workspace")
	}
}
