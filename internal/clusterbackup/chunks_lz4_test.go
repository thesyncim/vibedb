package clusterbackup

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"math/rand/v2"
	"testing"
)

func TestChunkBlobCRC32CAndCorruption(t *testing.T) {
	// 1. Repetitive compressible payload compresses cleanly with v2 CRC32C.
	rep := make([]byte, DefaultDedupChunkBytes)
	for i := range rep {
		rep[i] = byte(i % 29)
	}
	repHash := sha256.Sum256(rep)
	enc, compressed, compBuf, err := encodeChunkBlob(nil, rep, repHash, true, nil, nil)
	if err != nil {
		t.Fatalf("encodeChunkBlob repetitive: %v", err)
	}
	if !compressed {
		t.Fatalf("expected repetitive 64KiB payload to compress with LZ4")
	}
	if len(enc) >= len(rep)/10 {
		t.Fatalf("expected >10x compression on repetitive payload, got %d/%d", len(enc), len(rep))
	}
	dec, hdr, err := decodeChunkBlob(enc, repHash, nil)
	if err != nil {
		t.Fatalf("decodeChunkBlob valid: %v", err)
	}
	if hdr.Version != 2 || !hdr.CompressedLZ4() || hdr.RawBytes != uint32(len(rep)) || !bytes.Equal(dec, rep) {
		t.Fatalf("decoded header/payload mismatch: %+v", hdr)
	}

	// 2. Incompressible random payload is stored raw (no LZ4 expansion).
	rng := rand.New(rand.NewPCG(20261223, 0x9e3779b97f4a7c15))
	rnd := make([]byte, DefaultDedupChunkBytes)
	for i := range len(rnd) {
		rnd[i] = byte(rng.Uint64())
	}
	rndHash := sha256.Sum256(rnd)
	encRaw, compressedRaw, _, err := encodeChunkBlob(nil, rnd, rndHash, true, nil, compBuf)
	if err != nil {
		t.Fatalf("encodeChunkBlob random: %v", err)
	}
	if compressedRaw {
		t.Fatalf("expected incompressible random payload to stay raw")
	}
	if len(encRaw) != chunkBlobHeaderBytes+len(rnd) {
		t.Fatalf("expected raw blob len %d, got %d", chunkBlobHeaderBytes+len(rnd), len(encRaw))
	}
	decRaw, hdrRaw, err := decodeChunkBlob(encRaw, rndHash, nil)
	if err != nil || hdrRaw.CompressedLZ4() || !bytes.Equal(decRaw, rnd) {
		t.Fatalf("decodeChunkBlob random failed: compressed=%v err=%v", hdrRaw.CompressedLZ4(), err)
	}

	// 3. Content-addressed SHA-256 deduplication invariant: identical raw yields identical hash & bytes.
	enc2, _, _, err := encodeChunkBlob(nil, rep, repHash, true, nil, compBuf)
	if err != nil || !bytes.Equal(enc, enc2) {
		t.Fatalf("expected deterministic chunk encoding for identical raw payload")
	}

	// 4. Truncations at every boundary fail closed.
	for _, n := range []int{0, 1, 7, 55, 56, len(enc) / 2, len(enc) - 1} {
		if _, _, err := decodeChunkBlob(enc[:n], repHash, nil); err == nil {
			t.Fatalf("expected truncation at %d bytes to fail closed", n)
		}
	}

	// 5. Trailing garbage fails closed.
	extra := append(append([]byte(nil), enc...), 0x00)
	if _, _, err := decodeChunkBlob(extra, repHash, nil); err == nil {
		t.Fatalf("expected trailing byte to fail closed")
	}

	// 6. Single-bit flip in EVERY header byte and payload byte fails closed.
	buf := make([]byte, len(enc))
	for i := range enc {
		copy(buf, enc)
		buf[i] ^= 0x01
		if _, _, err := decodeChunkBlob(buf, repHash, nil); err == nil {
			t.Fatalf("bit-flip at offset %d was not rejected", i)
		}
	}

	// 7. Wrong expectedRawHash fails closed.
	wrongHash := repHash
	wrongHash[0] ^= 0xFF
	if _, _, err := decodeChunkBlob(enc, wrongHash, nil); err == nil {
		t.Fatalf("expected wrong expectedRawHash to fail closed")
	}

	// 8. Oversized RawBytes > MaxDedupChunkBytes fails closed even with valid CRC32C.
	copy(buf, enc)
	binary.BigEndian.PutUint32(buf[12:16], MaxDedupChunkBytes+1)
	binary.BigEndian.PutUint32(buf[20:24], computeChunkBlobCRC32C(buf))
	if _, _, err := decodeChunkBlob(buf, [sha256.Size]byte{}, nil); err == nil {
		t.Fatalf("expected oversized RawBytes to fail closed")
	}

	// 9. Re-CRC'd bad LZ4 stream fails closed in LZ4 decoder.
	copy(buf, enc)
	buf[chunkBlobHeaderBytes] ^= 0xFF
	binary.BigEndian.PutUint32(buf[20:24], computeChunkBlobCRC32C(buf))
	if _, _, err := decodeChunkBlob(buf, repHash, nil); err == nil {
		t.Fatalf("expected re-CRC'd corrupt LZ4 payload to fail closed")
	}
}

func TestChunkBlobPooledZeroAllocs(t *testing.T) {
	raw := make([]byte, DefaultDedupChunkBytes)
	for i := range raw {
		raw[i] = byte(i % 29)
	}
	rawHash := sha256.Sum256(raw)

	sc := acquireChunkCodecScratch()
	sc.encBuf, _, sc.compBuf, _ = encodeChunkBlob(sc.encBuf[:0], raw, rawHash, true, &sc.comp, sc.compBuf)
	sc.decBuf = make([]byte, len(raw))
	_, _, _ = decodeChunkBlob(sc.encBuf, rawHash, sc.decBuf)
	defer releaseChunkCodecScratch(sc)

	allocs := testing.AllocsPerRun(100, func() {
		var err error
		sc.encBuf, _, sc.compBuf, err = encodeChunkBlob(sc.encBuf[:0], raw, rawHash, true, &sc.comp, sc.compBuf)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err = decodeChunkBlob(sc.encBuf, rawHash, sc.decBuf); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("pooled encode+decodeChunkBlob warm allocs=%v, want 0", allocs)
	}
}

func TestChunkBlobFuzz60K(t *testing.T) {
	raw := make([]byte, 8192)
	for i := range raw {
		raw[i] = byte((i*7 + i/13) % 31)
	}
	rawHash := sha256.Sum256(raw)
	valid, _, _, err := encodeChunkBlob(nil, raw, rawHash, true, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewPCG(0xD5F022, 0xCAFEBABE))
	mut := make([]byte, 0, len(valid)+64)
	dec := make([]byte, len(raw))
	for i := range 60_000 {
		mut = mut[:len(valid)]
		copy(mut, valid)
		switch i % 6 {
		case 0: // random truncation
			cut := int(rng.Uint64() % uint64(len(mut)))
			mut = mut[:cut]
		case 1: // single bit flip
			pos := int(rng.Uint64() % uint64(len(mut)))
			mut[pos] ^= byte(1 << (rng.Uint64() & 7))
		case 2: // multi-byte corruption + recomputed CRC32C
			pos := int(rng.Uint64() % uint64(len(mut)-chunkBlobHeaderBytes))
			mut[chunkBlobHeaderBytes+pos] ^= byte(1 + rng.Uint64()%255)
			if len(mut) >= chunkBlobHeaderBytes {
				binary.BigEndian.PutUint32(mut[20:24], computeChunkBlobCRC32C(mut))
			}
		case 3: // header tweak + recomputed CRC32C
			field := rng.Uint64() % 4
			switch field {
			case 0:
				mut[8] = byte(rng.Uint64()) // version
			case 1:
				mut[9] ^= 1 << (rng.Uint64() & 7) // flags
			case 2:
				binary.BigEndian.PutUint32(mut[12:16], uint32(rng.Uint64())) // RawBytes
			case 3:
				binary.BigEndian.PutUint32(mut[16:20], uint32(rng.Uint64())) // PayloadBytes
			}
			binary.BigEndian.PutUint32(mut[20:24], computeChunkBlobCRC32C(mut))
		case 4: // trailing garbage
			mut = append(mut, byte(rng.Uint64()))
		case 5: // completely random bytes
			ln := int(rng.Uint64() % 128)
			mut = mut[:ln]
			for j := range ln {
				mut[j] = byte(rng.Uint64())
			}
		}
		if bytes.Equal(mut, valid) {
			continue
		}
		if got, _, err := decodeChunkBlob(mut, rawHash, dec); err == nil {
			// LZ4 permits rare non-canonical encodings that decompress to the
			// exact same bytes; SHA-256 guarantees the output is byte-identical.
			if i%6 != 2 || !bytes.Equal(got, raw) {
				t.Fatalf("fuzz iter %d accepted mutated blob (case %d, len=%d)", i, i%6, len(mut))
			}
		}
	}
}

func BenchmarkChunkPackUnpack64K(b *testing.B) {
	rep := make([]byte, DefaultDedupChunkBytes)
	for i := range rep {
		rep[i] = byte(i % 29)
	}
	rng := rand.New(rand.NewPCG(77, 88))
	rnd := make([]byte, DefaultDedupChunkBytes)
	for i := range rnd {
		rnd[i] = byte(rng.Uint64())
	}
	for _, tc := range []struct {
		name string
		data []byte
	}{
		{"repetitive_compressible", rep},
		{"random_incompressible", rnd},
	} {
		rawHash := sha256.Sum256(tc.data)
		sc := acquireChunkCodecScratch()
		sc.decBuf = make([]byte, len(tc.data))
		var compressed bool
		var err error
		sc.encBuf, compressed, sc.compBuf, err = encodeChunkBlob(sc.encBuf[:0], tc.data, rawHash, true, &sc.comp, sc.compBuf)
		if err != nil {
			b.Fatal(err)
		}
		ratio := float64(len(tc.data)) / float64(len(sc.encBuf))
		b.Run(tc.name, func(b *testing.B) {
			b.ReportMetric(ratio, "x_ratio")
			b.ReportMetric(float64(len(sc.encBuf)), "stored_B")
			b.SetBytes(int64(len(tc.data)))
			b.ReportAllocs()
			for b.Loop() {
				sc.encBuf, _, sc.compBuf, err = encodeChunkBlob(sc.encBuf[:0], tc.data, rawHash, true, &sc.comp, sc.compBuf)
				if err != nil {
					b.Fatal(err)
				}
				if _, _, err = decodeChunkBlob(sc.encBuf, rawHash, sc.decBuf); err != nil {
					b.Fatal(err)
				}
			}
			_ = compressed
		})
		releaseChunkCodecScratch(sc)
	}
}

func TestParseChunkTempNameReturnsDigest(t *testing.T) {
	want := sha256.Sum256([]byte("chunk-temp-digest"))
	name := chunkTempName(want, 0x1a)
	got, ok := parseChunkTempName(name)
	if !ok || got != want {
		t.Fatalf("parseChunkTempName(%q) = (%x, %v), want (%x, true)", name, got, ok, want)
	}
}
