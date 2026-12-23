package sparsevec

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"math/rand"
	"testing"
)

func TestPackUnpackBP32AllWidthsAndFailClosed(t *testing.T) {
	rng := rand.New(rand.NewSource(2026))
	lengths := []int{0, 1, 2, 3, 7, 8, 9, 15, 16, 63, 64, 127}
	var packed []byte
	var got [127]uint32
	var src [127]uint32

	for width := 0; width <= 32; width++ {
		var maxVal uint32
		if width == 32 {
			maxVal = math.MaxUint32
		} else if width > 0 {
			maxVal = (uint32(1) << uint(width)) - 1
		}
		for _, n := range lengths {
			for i := 0; i < n; i++ {
				switch {
				case width == 0:
					src[i] = 0
				case i == 0:
					src[i] = maxVal
				case i == n-1:
					src[i] = maxVal
				default:
					if width == 32 {
						src[i] = rng.Uint32()
					} else {
						src[i] = rng.Uint32() & maxVal
					}
				}
			}
			packed = packBP32(packed[:0], src[:n], width)
			wantBytes := (n*width + 7) / 8
			if len(packed) != wantBytes {
				t.Fatalf("width=%d n=%d: len=%d, want %d", width, n, len(packed), wantBytes)
			}
			if !unpackBP32(packed, got[:n], width) {
				t.Fatalf("width=%d n=%d: unpackBP32 rejected valid payload", width, n)
			}
			for i := 0; i < n; i++ {
				if got[i] != src[i] {
					t.Fatalf("width=%d n=%d [%d]: got %d, want %d", width, n, i, got[i], src[i])
				}
			}
			// Any non-zero padding bit in the final byte must fail closed.
			if rem := (n * width) & 7; rem != 0 {
				bad := append([]byte(nil), packed...)
				bad[len(bad)-1] |= byte(1) << uint(rem)
				if unpackBP32(bad, got[:n], width) {
					t.Fatalf("width=%d n=%d: unpackBP32 accepted non-zero padding bit", width, n)
				}
			}
		}
	}
}

func TestPersistenceBP128HeaderAndFailClosedGuards(t *testing.T) {
	// Contiguous docIDs use width=0 (zero delta bytes).
	idx, err := NewIndex(Config{Dim: 64, Quantization: QuantU16})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 300; i++ {
		v := SparseVec{Dim: 64, Indices: []uint32{0, 1}, Values: []float32{1.0, 0.5}}
		if err := idx.Insert(uint64(i+1), v); err != nil {
			t.Fatal(err)
		}
	}
	var buf bytes.Buffer
	if _, err := idx.WriteTo(&buf); err != nil {
		t.Fatal(err)
	}
	raw := buf.Bytes()
	flags := binary.LittleEndian.Uint32(raw[12:16])
	if flags&vspvFlagBP128 == 0 {
		t.Fatalf("WriteTo flags = 0x%x, expected vspvFlagBP128 set", flags)
	}
	reopened, err := ReadFrom(bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("ReadFrom BP128: %v", err)
	}
	if reopened.Len() != 300 {
		t.Fatalf("reopened Len = %d, want 300", reopened.Len())
	}

	// Verify signed + BP128 round-trip.
	sIdx, err := NewIndex(Config{Dim: 32, Quantization: QuantU8})
	if err != nil {
		t.Fatal(err)
	}
	_ = sIdx.Insert(1, SparseVec{Dim: 32, Indices: []uint32{1, 5}, Values: []float32{2.0, -1.5}})
	_ = sIdx.Insert(2, SparseVec{Dim: 32, Indices: []uint32{1, 5}, Values: []float32{-0.5, 3.0}})
	_ = sIdx.Insert(3, SparseVec{Dim: 32, Indices: []uint32{1, 5}, Values: []float32{0.25, 1.0}})
	buf.Reset()
	if _, err := sIdx.WriteTo(&buf); err != nil {
		t.Fatal(err)
	}
	sRe, err := ReadFrom(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatalf("ReadFrom signed BP128: %v", err)
	}
	h1, _ := sIdx.Search(SparseVec{Dim: 32, Indices: []uint32{1, 5}, Values: []float32{1, 1}}, 3)
	h2, _ := sRe.Search(SparseVec{Dim: 32, Indices: []uint32{1, 5}, Values: []float32{1, 1}}, 3)
	if len(h1) != len(h2) || h1[0] != h2[0] || h1[1] != h2[1] || h1[2] != h2[2] {
		t.Fatalf("signed BP128 hits mismatch: %v vs %v", h1, h2)
	}

	// Structural fail-closed: corrupt BP128 width byte (>32) with valid CRC32C+SHA-256.
	// Layout: hdr(64) | docIDs(3*8=24) | tombstones(8) | term0: termDelta(1), lenAndFlag(1),
	// blockMaxW(4), firstDoc(1), width(1) -> offset 64+24+8+1+1+4+1 = 103.
	badWidth := append([]byte(nil), buf.Bytes()...)
	widthOff := vspvHeaderSize + 24 + 8 + 1 + 1 + 4 + 1
	badWidth[widthOff] = 33
	resealVSPVForTest(badWidth)
	if _, err := ReadFrom(bytes.NewReader(badWidth)); !errors.Is(err, ErrCorruptFile) {
		t.Fatalf("BP128 width=33: err = %v, want ErrCorruptFile", err)
	}

	// Structural fail-closed: non-zero padding bit in BP128 trailing byte.
	// With 3 docs at slots 0,1,2 -> deltas [0,0], width=0. Use docIDs 0,2 -> gap=1, width=1.
	pIdx, err := NewIndex(Config{Dim: 16, Quantization: QuantU8})
	if err != nil {
		t.Fatal(err)
	}
	_ = pIdx.Insert(1, SparseVec{Dim: 16, Indices: []uint32{0}, Values: []float32{1}})
	_ = pIdx.Insert(2, SparseVec{Dim: 16, Indices: []uint32{1}, Values: []float32{1}})
	_ = pIdx.Insert(3, SparseVec{Dim: 16, Indices: []uint32{0}, Values: []float32{2}})
	buf.Reset()
	if _, err := pIdx.WriteTo(&buf); err != nil {
		t.Fatal(err)
	}
	badPad := append([]byte(nil), buf.Bytes()...)
	padOff := vspvHeaderSize + 24 + 8 + 1 + 1 + 4 + 1 + 1
	badPad[padOff] |= 0x02 // upper 7 bits must be zero for n=2, width=1
	resealVSPVForTest(badPad)
	if _, err := ReadFrom(bytes.NewReader(badPad)); !errors.Is(err, ErrCorruptFile) {
		t.Fatalf("BP128 non-zero pad: err = %v, want ErrCorruptFile", err)
	}
}

func TestPersistenceLegacyUvarintCompat(t *testing.T) {
	// Build a legacy VSPV0001 payload (flags=0, no vspvFlagBP128) with delta-uvarint docIDs.
	var body bytes.Buffer
	for i := uint64(1); i <= 4; i++ {
		_ = binary.Write(&body, binary.LittleEndian, i)
	}
	_ = binary.Write(&body, binary.LittleEndian, uint64(0)) // 1 tombstone word
	// One term (termID=3), listLen=3 (slots 0, 2, 3), unsigned QuantU8.
	body.Write(binary.AppendUvarint(nil, 3))
	body.Write(binary.AppendUvarint(nil, 3<<1))
	_ = binary.Write(&body, binary.LittleEndian, math.Float32bits(2.0))
	body.Write(binary.AppendUvarint(nil, 0)) // slot 0
	body.Write(binary.AppendUvarint(nil, 1)) // slot 2 (delta-1 = 1)
	body.Write(binary.AppendUvarint(nil, 0)) // slot 3 (delta-1 = 0)
	body.Write([]byte{128, 200, 255})

	var hdr [vspvHeaderSize]byte
	copy(hdr[0:8], vspvHeaderMagic[:])
	binary.LittleEndian.PutUint32(hdr[8:12], vspvFormatVersion)
	binary.LittleEndian.PutUint32(hdr[12:16], 0) // legacy delta-uvarint
	binary.LittleEndian.PutUint32(hdr[16:20], 16)
	hdr[20] = uint8(QuantU8)
	hdr[21] = uint8(BlockSize)
	binary.LittleEndian.PutUint32(hdr[24:28], 4)
	binary.LittleEndian.PutUint32(hdr[28:32], 0)
	binary.LittleEndian.PutUint32(hdr[32:36], 1)
	binary.LittleEndian.PutUint64(hdr[40:48], 3)
	binary.LittleEndian.PutUint64(hdr[48:56], 1)
	binary.LittleEndian.PutUint32(hdr[56:60], crc32.Checksum(hdr[0:56], crc32cTable))

	var full bytes.Buffer
	full.Write(hdr[:])
	full.Write(body.Bytes())
	full.Write(make([]byte, vspvFooterSize))
	raw := full.Bytes()
	resealVSPVForTest(raw)

	idx, err := ReadFrom(bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("legacy uvarint ReadFrom failed: %v", err)
	}
	hits, err := idx.Search(SparseVec{Dim: 16, Indices: []uint32{3}, Values: []float32{1}}, 3)
	if err != nil || len(hits) != 3 {
		t.Fatalf("legacy uvarint Search = (%v, %v), want 3 hits", hits, err)
	}
	if hits[0].DocID != 4 || hits[1].DocID != 3 || hits[2].DocID != 1 {
		t.Fatalf("legacy uvarint hit order = %v, want docIDs [4, 3, 1]", hits)
	}
}

func resealVSPVForTest(raw []byte) {
	payload := raw[:len(raw)-vspvFooterSize]
	footer := raw[len(raw)-vspvFooterSize:]
	binary.LittleEndian.PutUint32(footer[0:4], crc32.Checksum(payload, crc32cTable))
	sum := sha256.Sum256(payload)
	copy(footer[4:36], sum[:])
	copy(footer[36:44], vspvFooterMagic[:])
}

func BenchmarkOpen_10k_BGEM3(b *testing.B) {
	rng := rand.New(rand.NewSource(10001))
	docs := makeBGEM3Corpus(rng, 10_000, DefaultBGEM3Dim, 64)
	for _, quant := range []Quantization{QuantU16, QuantU8} {
		idx, err := NewIndex(Config{Dim: DefaultBGEM3Dim, Quantization: quant, InitialCapacity: 10_000})
		if err != nil {
			b.Fatal(err)
		}
		for i, d := range docs {
			if err := idx.Insert(uint64(i+1), d); err != nil {
				b.Fatal(err)
			}
		}
		idx.Seal()
		var buf bytes.Buffer
		if _, err := idx.WriteTo(&buf); err != nil {
			b.Fatal(err)
		}
		raw := buf.Bytes()
		b.Run(quant.String(), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(raw)))
			for i := 0; i < b.N; i++ {
				if _, err := ReadFrom(bytes.NewReader(raw)); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
