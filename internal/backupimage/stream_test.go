package backupimage

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math/rand"
	"testing"
)

func makeSnapshotFixture(size int) []byte {
	var buf bytes.Buffer
	for i := 0; buf.Len() < size; i++ {
		fmt.Fprintf(&buf, `{"id":%d,"tenant":"acme-corp","region":"us-east-1","status":"active","amount":%d,"note":"order snapshot record payload"}`+"\n", i, (i*17)%10000)
	}
	return buf.Bytes()[:size]
}

func makeIncompressibleFixture(size int) []byte {
	rng := rand.New(rand.NewSource(42))
	out := make([]byte, size)
	rng.Read(out)
	return out
}

func TestBackupImageStreamRoundTripAndRatio(t *testing.T) {
	sizes := []int{0, 1, 17, DefaultChunkBytes - 1, DefaultChunkBytes, DefaultChunkBytes + 1, 1 << 20}
	codec, err := NewCodec(Options{})
	if err != nil {
		t.Fatal(err)
	}

	for _, sz := range sizes {
		src := makeSnapshotFixture(sz)
		enc, encStats, err := codec.EncodeAllInto(nil, src)
		if err != nil {
			t.Fatalf("size %d EncodeAllInto: %v", sz, err)
		}
		dec, decStats, err := codec.DecodeAllInto(nil, enc)
		if err != nil {
			t.Fatalf("size %d DecodeAllInto: %v", sz, err)
		}
		if !bytes.Equal(dec, src) {
			t.Fatalf("size %d round-trip mismatch", sz)
		}
		if encStats != decStats {
			t.Fatalf("size %d stats mismatch: %+v vs %+v", sz, encStats, decStats)
		}
		if sz >= 1<<20 && encStats.Ratio() < 3.0 {
			t.Fatalf("1 MiB snapshot ratio = %.2fx, want >= 3.0x", encStats.Ratio())
		}

		// Streaming writer + reader parity with odd write/read chunk sizes.
		var wire bytes.Buffer
		sw, err := NewStreamWriter(&wire, Options{})
		if err != nil {
			t.Fatal(err)
		}
		for off := 0; off < len(src); {
			step := 1337
			if off+step > len(src) {
				step = len(src) - off
			}
			if _, err := sw.Write(src[off : off+step]); err != nil {
				t.Fatalf("size %d Write: %v", sz, err)
			}
			off += step
		}
		if err := sw.Close(); err != nil {
			t.Fatalf("size %d Close: %v", sz, err)
		}
		sr, err := NewStreamReader(bytes.NewReader(wire.Bytes()))
		if err != nil {
			t.Fatal(err)
		}
		got, err := io.ReadAll(sr)
		if err != nil {
			t.Fatalf("size %d ReadAll: %v", sz, err)
		}
		if !bytes.Equal(got, src) {
			t.Fatalf("size %d streaming round-trip mismatch", sz)
		}
		if sr.Stats().RawBytes != uint64(sz) {
			t.Fatalf("size %d sr raw bytes = %d", sz, sr.Stats().RawBytes)
		}
	}

	// Incompressible random data must auto-skip LZ4 and stay raw.
	rnd := makeIncompressibleFixture(256 << 10)
	enc, stats, err := codec.EncodeAllInto(nil, rnd)
	if err != nil {
		t.Fatal(err)
	}
	if stats.CompressedChunks != 0 {
		t.Fatalf("expected 0 compressed chunks on random data, got %d", stats.CompressedChunks)
	}
	if len(enc) > len(rnd)+256 {
		t.Fatalf("incompressible overhead too high: raw=%d enc=%d", len(rnd), len(enc))
	}
	dec, _, err := codec.DecodeAllInto(nil, enc)
	if err != nil || !bytes.Equal(dec, rnd) {
		t.Fatalf("incompressible decode failed: err=%v", err)
	}
}

func TestBackupImageFailClosedCorruption(t *testing.T) {
	codec, err := NewCodec(Options{ChunkBytes: 4096})
	if err != nil {
		t.Fatal(err)
	}
	src := makeSnapshotFixture(16384)
	enc, _, err := codec.EncodeAllInto(nil, src)
	if err != nil {
		t.Fatal(err)
	}

	// All truncations fail closed.
	for _, cut := range []int{0, 4, streamHeaderLen - 1, streamHeaderLen, streamHeaderLen + 10, len(enc) - eofTrailerLen, len(enc) - 1} {
		if _, _, err := codec.DecodeAllInto(nil, enc[:cut]); err == nil {
			t.Fatalf("truncation at %d was accepted", cut)
		}
		sr, _ := NewStreamReader(bytes.NewReader(enc[:cut]))
		if _, err := io.ReadAll(sr); err == nil {
			t.Fatalf("streaming truncation at %d was accepted", cut)
		}
	}

	// Trailing byte rejected.
	trail := append(append([]byte(nil), enc...), 0xaa)
	if _, _, err := codec.DecodeAllInto(nil, trail); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("trailing byte got %v, want ErrCorrupt", err)
	}
	sr, _ := NewStreamReader(bytes.NewReader(trail))
	if _, err := io.ReadAll(sr); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("streaming trailing byte got %v, want ErrCorrupt", err)
	}

	// Every sampled byte flip must be rejected by CRC32C.
	buf := make([]byte, len(enc))
	for i := 0; i < len(enc); i += 13 {
		copy(buf, enc)
		buf[i] ^= 0x10
		if _, _, err := codec.DecodeAllInto(nil, buf); err == nil {
			t.Fatalf("byte flip at %d was accepted", i)
		}
	}

	// Decompression-bomb check: resigned chunk claiming rawLen > chunkSize fails.
	copy(buf, enc)
	binary.LittleEndian.PutUint32(buf[streamHeaderLen:streamHeaderLen+4], 8192)
	storedLen := binary.LittleEndian.Uint32(buf[streamHeaderLen+4 : streamHeaderLen+8])
	cEnd := streamHeaderLen + chunkHeaderLen + int(storedLen)
	crc := crc32.Update(0, castagnoliTable, buf[streamHeaderLen:cEnd])
	binary.LittleEndian.PutUint32(buf[cEnd:cEnd+4], crc)
	if _, _, err := codec.DecodeAllInto(nil, buf); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("bomb chunk got %v, want ErrCorrupt", err)
	}

	// Invalid options rejected.
	for _, bad := range []int{-1, 1024, 5000, MaxChunkBytes * 2} {
		if _, err := NewCodec(Options{ChunkBytes: bad}); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("bad chunk size %d got %v, want ErrInvalidConfig", bad, err)
		}
	}
}

func TestBackupImageWarmZeroAllocs(t *testing.T) {
	codec, err := NewCodec(Options{})
	if err != nil {
		t.Fatal(err)
	}
	src := makeSnapshotFixture(256 << 10)
	enc := make([]byte, 0, len(src)+1024)
	dec := make([]byte, 0, len(src))
	enc, _, err = codec.EncodeAllInto(enc[:0], src)
	if err != nil {
		t.Fatal(err)
	}
	dec, _, err = codec.DecodeAllInto(dec[:0], enc)
	if err != nil {
		t.Fatal(err)
	}

	// Reusable chunk-level buffers.
	chunkRaw := src[:DefaultChunkBytes]
	chunkEnc := make([]byte, 0, DefaultChunkBytes+chunkHeaderLen+chunkCRCLen)
	chunkDec := make([]byte, 0, DefaultChunkBytes)
	chunkEnc, _, err = codec.EncodeChunkInto(chunkEnc[:0], chunkRaw)
	if err != nil {
		t.Fatal(err)
	}
	var chdr [chunkHeaderLen]byte
	copy(chdr[:], chunkEnc[:chunkHeaderLen])
	cPayload := chunkEnc[chunkHeaderLen : len(chunkEnc)-chunkCRCLen]
	cCRC := binary.LittleEndian.Uint32(chunkEnc[len(chunkEnc)-chunkCRCLen:])

	check := func(name string, fn func()) {
		t.Helper()
		fn()
		if a := testing.AllocsPerRun(50, fn); a != 0 {
			t.Fatalf("%s allocs/run = %.2f, want 0", name, a)
		}
	}
	check("EncodeChunkInto", func() {
		chunkEnc, _, err = codec.EncodeChunkInto(chunkEnc[:0], chunkRaw)
		if err != nil {
			t.Fatal(err)
		}
	})
	check("DecodeChunkInto", func() {
		chunkDec, err = codec.DecodeChunkInto(chunkDec[:0], chdr, cPayload, cCRC)
		if err != nil {
			t.Fatal(err)
		}
	})
	check("EncodeAllInto(256KiB)", func() {
		enc, _, err = codec.EncodeAllInto(enc[:0], src)
		if err != nil {
			t.Fatal(err)
		}
	})
	check("DecodeAllInto(256KiB)", func() {
		dec, _, err = codec.DecodeAllInto(dec[:0], enc)
		if err != nil {
			t.Fatal(err)
		}
	})

	// Reusable StreamWriter + StreamReader with zero allocs.
	var sink fixedBufWriter
	sink.buf = make([]byte, 0, len(enc)+64)
	sw, _ := NewStreamWriter(&sink, Options{})
	var rr bytes.Reader
	sr, _ := NewStreamReader(&rr)
	readBuf := make([]byte, 32<<10)
	check("StreamWriter(256KiB)", func() {
		sink.buf = sink.buf[:0]
		sw.Reset(&sink)
		if _, err := sw.Write(src); err != nil {
			t.Fatal(err)
		}
		if err := sw.Close(); err != nil {
			t.Fatal(err)
		}
	})
	check("StreamReader(256KiB)", func() {
		rr.Reset(enc)
		sr.Reset(&rr)
		for {
			_, err := sr.Read(readBuf)
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				t.Fatal(err)
			}
		}
	})
}

type fixedBufWriter struct{ buf []byte }

func (w *fixedBufWriter) Write(p []byte) (int, error) {
	w.buf = append(w.buf, p...)
	return len(p), nil
}

func FuzzBackupImageStream(f *testing.F) {
	codec, _ := NewCodec(Options{ChunkBytes: 4096})
	seed, _, _ := codec.EncodeAllInto(nil, makeSnapshotFixture(8192))
	f.Add(seed)
	f.Add([]byte("BKI1"))
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		var dst []byte
		dec, _, err := codec.DecodeAllInto(dst[:0], data)
		if err != nil {
			return
		}
		// StreamReader must decode identically.
		sr, _ := NewStreamReader(bytes.NewReader(data))
		sdec, serr := io.ReadAll(sr)
		if serr != nil || !bytes.Equal(sdec, dec) {
			t.Fatalf("DecodeAllInto vs StreamReader mismatch: serr=%v", serr)
		}
	})
}

func BenchmarkBackupImage1MiB(b *testing.B) {
	src := makeSnapshotFixture(1 << 20)
	rawCodec, _ := NewCodec(Options{DisableCompression: true})
	lz4Codec, _ := NewCodec(Options{})

	rawEnc, rawStats, _ := rawCodec.EncodeAllInto(nil, src)
	lz4Enc, lz4Stats, _ := lz4Codec.EncodeAllInto(nil, src)
	b.Logf("1 MiB snapshot: raw=%d B, bki1-lz4=%d B (%.2fx smaller, %d/%d chunks compressed)",
		rawStats.StoredBytes, lz4Stats.StoredBytes, lz4Stats.Ratio(), lz4Stats.CompressedChunks, lz4Stats.Chunks)

	encDst := make([]byte, 0, len(rawEnc)+1024)
	decDst := make([]byte, 0, len(src))

	b.Run("RawCRC32C_Encode", func(b *testing.B) {
		b.SetBytes(int64(len(src)))
		b.ReportAllocs()
		for range b.N {
			encDst, _, _ = rawCodec.EncodeAllInto(encDst[:0], src)
		}
	})
	b.Run("BKI1_LZ4_Encode", func(b *testing.B) {
		b.SetBytes(int64(len(src)))
		b.ReportAllocs()
		for range b.N {
			encDst, _, _ = lz4Codec.EncodeAllInto(encDst[:0], src)
		}
	})
	b.Run("RawCRC32C_Decode", func(b *testing.B) {
		b.SetBytes(int64(len(src)))
		b.ReportAllocs()
		for range b.N {
			decDst, _, _ = rawCodec.DecodeAllInto(decDst[:0], rawEnc)
		}
	})
	b.Run("BKI1_LZ4_Decode", func(b *testing.B) {
		b.SetBytes(int64(len(src)))
		b.ReportAllocs()
		for range b.N {
			decDst, _, _ = lz4Codec.DecodeAllInto(decDst[:0], lz4Enc)
		}
	})
}
