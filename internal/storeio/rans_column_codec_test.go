package storeio

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"math/rand/v2"
	"testing"
)

func makeRANSCorpora(n int) map[string][]byte {
	rng := rand.New(rand.NewPCG(42, 99))
	out := make(map[string][]byte)

	// Constant.
	c := make([]byte, n)
	for i := range c {
		c[i] = 7
	}
	out["constant"] = c

	// Heavily skewed enum (92% 0, 5% 1, 2% 2, 1% 3..7).
	skew := make([]byte, n)
	for i := range skew {
		p := rng.IntN(1000)
		switch {
		case p < 920:
			skew[i] = 0
		case p < 970:
			skew[i] = 1
		case p < 990:
			skew[i] = 2
		default:
			skew[i] = byte(3 + rng.IntN(5))
		}
	}
	out["skewed_enum"] = skew

	// Zipfian-like codes (0..31).
	zipf := make([]byte, n)
	for i := range zipf {
		r := rng.Float64()
		switch {
		case r < 0.55:
			zipf[i] = 0
		case r < 0.78:
			zipf[i] = 1
		case r < 0.89:
			zipf[i] = 2
		case r < 0.94:
			zipf[i] = 3
		case r < 0.97:
			zipf[i] = byte(4 + rng.IntN(4))
		default:
			zipf[i] = byte(8 + rng.IntN(24))
		}
	}
	out["zipf_codes"] = zipf

	// HTTP status codes encoded as 1-byte indices (88% 200, 6% 304, 3% 404, 2% 302, 1% 500/503).
	http := make([]byte, n)
	for i := range http {
		p := rng.IntN(1000)
		switch {
		case p < 880:
			http[i] = 200
		case p < 940:
			http[i] = 44 // 304 mod 256
		case p < 970:
			http[i] = 148 // 404 mod 256
		case p < 990:
			http[i] = 46 // 302 mod 256
		case p < 996:
			http[i] = 244 // 500 mod 256
		default:
			http[i] = 247 // 503 mod 256
		}
	}
	out["http_status"] = http

	// Smooth delta residuals (tests order-1 delta pre-conditioning).
	delta := make([]byte, n)
	cur := byte(100)
	for i := range delta {
		step := rng.IntN(100)
		switch {
		case step < 70:
			cur += 1
		case step < 90:
			cur += 0
		case step < 98:
			cur += 2
		default:
			cur -= 1
		}
		delta[i] = cur
	}
	out["delta_smooth"] = delta

	// Uniform random (must fall back to RANSModeRaw cleanly without expansion).
	rnd := make([]byte, n)
	for i := range rnd {
		rnd[i] = byte(rng.IntN(256))
	}
	out["uniform_random"] = rnd
	return out
}

func TestVRA1RoundTripAllDistributions(t *testing.T) {
	var sc RANSScratch
	var enc, dec []byte

	// Edge lengths: empty, 1, 7, 8, 9, 31, 32, 33, 4096.
	for _, n := range []int{0, 1, 7, 8, 9, 31, 32, 33, 4096} {
		src := make([]byte, n)
		for i := range src {
			src[i] = byte((i * 3) % 5)
		}
		var err error
		enc, _, err = EncodeRANSInto(enc[:0], src, &sc)
		if err != nil {
			t.Fatalf("len=%d encode: %v", n, err)
		}
		dec, _, err = DecodeRANSInto(dec[:0], enc, 1<<20, &sc)
		if err != nil || !bytes.Equal(dec, src) {
			t.Fatalf("len=%d roundtrip mismatch: err=%v", n, err)
		}
	}

	corpora := makeRANSCorpora(65536)
	for name, src := range corpora {
		for _, mode := range []RANSMode{RANSModeRaw, RANSModeRANS, RANSModeDeltaRANS, RANSModeXorRANS} {
			var err error
			enc, err = EncodeRANSModeInto(enc[:0], src, mode, &sc)
			if err != nil {
				t.Fatalf("%s mode=%d encode: %v", name, mode, err)
			}
			dec, gotMode, err := DecodeRANSInto(dec[:0], enc, 1<<20, &sc)
			if err != nil || !bytes.Equal(dec, src) {
				t.Fatalf("%s mode=%d(got=%d) decode mismatch: err=%v", name, mode, gotMode, err)
			}
		}
		var err error
		autoEnc, autoMode, err := EncodeRANSInto(enc[:0], src, &sc)
		if err != nil {
			t.Fatalf("%s auto encode: %v", name, err)
		}
		dec, _, err = DecodeRANSInto(dec[:0], autoEnc, 1<<20, &sc)
		if err != nil || !bytes.Equal(dec, src) {
			t.Fatalf("%s auto decode mismatch: err=%v", name, err)
		}
		ratio := float64(len(src)) / float64(len(autoEnc))
		t.Logf("%-14s raw=%d enc=%d mode=%d ratio=%.2fx (%.3f b/sym)",
			name, len(src), len(autoEnc), autoMode, ratio, 8.0*float64(len(autoEnc))/float64(len(src)))
		if name == "uniform_random" && autoMode != RANSModeRaw {
			t.Fatalf("expected uniform_random to fall back to raw, got mode=%d", autoMode)
		}
		if name == "skewed_enum" && ratio < 8.0 {
			t.Fatalf("expected skewed_enum ratio >= 8x, got %.2fx", ratio)
		}
		if name == "delta_smooth" && ratio < 5.0 {
			t.Fatalf("expected delta_smooth ratio >= 5x, got %.2fx", ratio)
		}
	}
}

func TestVRA1FailClosedValidation(t *testing.T) {
	var sc RANSScratch
	src := bytes.Repeat([]byte{0, 0, 0, 1, 2, 0, 0, 3}, 128)
	enc, _, err := EncodeRANSInto(nil, src, &sc)
	if err != nil {
		t.Fatal(err)
	}
	resign := func(b []byte) []byte {
		cp := bytes.Clone(b)
		crc := crc32.Checksum(cp[:len(cp)-4], ransCRCTable)
		binary.LittleEndian.PutUint32(cp[len(cp)-4:], crc)
		return cp
	}

	// Single bit-flip anywhere fails closed via CRC32C.
	for i := range enc {
		bad := bytes.Clone(enc)
		bad[i] ^= 0x01
		if _, _, err := DecodeRANSInto(nil, bad, 1<<20, &sc); err == nil {
			t.Fatalf("bit flip at offset %d unexpectedly succeeded", i)
		}
	}
	// Truncation, bad magic, non-zero flags, unknown mode, maxOrigLen exceeded.
	if _, _, err := DecodeRANSInto(nil, enc[:5], 1<<20, &sc); err == nil {
		t.Fatal("truncated frame accepted")
	}
	badMagic := bytes.Clone(enc)
	badMagic[0] = 'X'
	if _, _, err := DecodeRANSInto(nil, resign(badMagic), 1<<20, &sc); err == nil {
		t.Fatal("bad magic accepted")
	}
	badFlags := bytes.Clone(enc)
	badFlags[5] = 1
	if _, _, err := DecodeRANSInto(nil, resign(badFlags), 1<<20, &sc); err == nil {
		t.Fatal("non-zero flags accepted")
	}
	badMode := bytes.Clone(enc)
	badMode[4] = 99
	if _, _, err := DecodeRANSInto(nil, resign(badMode), 1<<20, &sc); err == nil {
		t.Fatal("unknown mode accepted")
	}
	if _, _, err := DecodeRANSInto(nil, enc, len(src)-1, &sc); err != ErrRANSInputLimit {
		t.Fatalf("expected ErrRANSInputLimit, got %v", err)
	}
	// Bad initial state (< ransL).
	numSyms := int(binary.LittleEndian.Uint16(enc[ransHeaderSize : ransHeaderSize+2]))
	stOff := ransHeaderSize + 2 + numSyms*3
	badState := bytes.Clone(enc)
	binary.LittleEndian.PutUint32(badState[stOff:stOff+4], ransL-1)
	if _, _, err := DecodeRANSInto(nil, resign(badState), 1<<20, &sc); err == nil {
		t.Fatal("underflow initial state accepted")
	}
	// Bad frequency table sum.
	badFreq := bytes.Clone(enc)
	f := binary.LittleEndian.Uint16(badFreq[ransHeaderSize+3 : ransHeaderSize+5])
	binary.LittleEndian.PutUint16(badFreq[ransHeaderSize+3:ransHeaderSize+5], f+1)
	if _, _, err := DecodeRANSInto(nil, resign(badFreq), 1<<20, &sc); err == nil {
		t.Fatal("bad frequency sum accepted")
	}
}

func TestVRA1WarmZeroAllocs(t *testing.T) {
	corpora := makeRANSCorpora(16384)
	src := corpora["skewed_enum"]
	var sc RANSScratch
	enc := make([]byte, 0, len(src)+1024)
	dec := make([]byte, 0, len(src))
	if allocs := testing.AllocsPerRun(100, func() {
		var err error
		enc, _, err = EncodeRANSInto(enc[:0], src, &sc)
		if err != nil {
			t.Fatal(err)
		}
		dec, _, err = DecodeRANSInto(dec[:0], enc, len(src), &sc)
		if err != nil || len(dec) != len(src) {
			t.Fatalf("err=%v len=%d", err, len(dec))
		}
	}); allocs != 0 {
		t.Fatalf("VRA1 encode+decode warm allocs=%v, want 0", allocs)
	}
}

func TestVRA1NilScratchPooledRoundTrip(t *testing.T) {
	corpora := makeRANSCorpora(4096)
	src := corpora["delta_smooth"]
	refEnc, refMode, err := EncodeRANSInto(nil, src, nil)
	if err != nil {
		t.Fatal(err)
	}
	dec, gotMode, err := DecodeRANSInto(nil, refEnc, len(src), nil)
	if err != nil || gotMode != refMode || !bytes.Equal(dec, src) {
		t.Fatalf("nil-scratch roundtrip failed: err=%v mode=%d/%d", err, gotMode, refMode)
	}
	// Concurrent nil-scratch encode+decode safety check (exercised under -race).
	done := make(chan error, 4)
	for range 4 {
		go func() {
			var eBuf, dBuf []byte
			for range 16 {
				var e error
				eBuf, _, e = EncodeRANSInto(eBuf[:0], src, nil)
				if e != nil {
					done <- e
					return
				}
				dBuf, _, e = DecodeRANSInto(dBuf[:0], eBuf, len(src), nil)
				if e != nil || !bytes.Equal(dBuf, src) {
					done <- ErrRANSCorrupt
					return
				}
			}
			done <- nil
		}()
	}
	for range 4 {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
}

func BenchmarkVRA1EncodeDecode(b *testing.B) {
	const size = 65536
	corpora := makeRANSCorpora(size)
	for _, name := range []string{"skewed_enum", "zipf_codes", "http_status", "delta_smooth"} {
		src := corpora[name]
		var sc RANSScratch
		enc, mode, err := EncodeRANSInto(nil, src, &sc)
		if err != nil {
			b.Fatal(err)
		}
		encDst := make([]byte, 0, size+1024)
		decDst := make([]byte, 0, size)
		b.Run("Encode/"+name, func(b *testing.B) {
			b.SetBytes(int64(len(src)))
			b.ReportAllocs()
			for b.Loop() {
				var e error
				encDst, _, e = EncodeRANSInto(encDst[:0], src, &sc)
				if e != nil {
					b.Fatal(e)
				}
			}
			b.ReportMetric(float64(len(src))/float64(len(enc)), "ratio")
		})
		b.Run("Decode/"+name, func(b *testing.B) {
			b.SetBytes(int64(len(src)))
			b.ReportAllocs()
			for b.Loop() {
				var e error
				decDst, _, e = DecodeRANSInto(decDst[:0], enc, size, &sc)
				if e != nil {
					b.Fatal(e)
				}
			}
			b.ReportMetric(float64(mode), "mode")
		})
	}
}
