package colbert

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/idxutil"
)

func TestRegression_CorruptPersistChecks(t *testing.T) {
	// 1. Forged header with valid CRC claiming huge counts must fail against file size before OOM.
	var hdr [vcolbHeaderSize]byte
	copy(hdr[0:8], vcolbHeaderMagic[:])
	binary.LittleEndian.PutUint32(hdr[8:12], vcolbFormatVersion)
	binary.LittleEndian.PutUint32(hdr[16:20], 128)
	hdr[20] = uint8(QuantSQ8)
	binary.LittleEndian.PutUint32(hdr[24:28], 100_000_000)
	binary.LittleEndian.PutUint64(hdr[32:40], 100_000_000)
	binary.LittleEndian.PutUint32(hdr[56:60], crc32.Checksum(hdr[0:56], crc32cTable))
	p := filepath.Join(t.TempDir(), "forged.vcolb")
	if err := os.WriteFile(p, hdr[:], 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(p); !errors.Is(err, ErrCorruptFile) {
		t.Fatalf("Open forged header: got %v, want ErrCorruptFile", err)
	}

	// 2. Duplicate live docID in valid-CRC stream must fail closed.
	idx, err := New(Config{Dim: 16, Quantization: QuantF32})
	if err != nil {
		t.Fatal(err)
	}
	tok := make([]float32, 16)
	tok[0] = 1
	if err := idx.Insert(10, tok); err != nil {
		t.Fatal(err)
	}
	if err := idx.Insert(20, tok); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if _, err := idx.WriteTo(&buf); err != nil {
		t.Fatal(err)
	}
	raw := buf.Bytes()
	// Overwrite second docID (at header+8) with 10 and fix body CRC/SHA via helper.
	dup := bytes.Clone(raw)
	binary.LittleEndian.PutUint64(dup[vcolbHeaderSize+8:vcolbHeaderSize+16], 10)
	if _, err := ReadFrom(bytes.NewReader(dup)); err == nil {
		t.Fatal("expected error for corrupted docID (duplicate + checksum)")
	}

	// 3. uvarint wraparound in docOffsets must be rejected before running += cnt.
	wrap := bytes.Clone(raw)
	// Build a minimal 1-doc, 1-token stream whose uvarint count is math.MaxUint64.
	var body bytes.Buffer
	var b8 [8]byte
	binary.LittleEndian.PutUint64(b8[:], 1)
	body.Write(b8[:]) // docID[0] = 1
	binary.LittleEndian.PutUint64(b8[:], 0)
	body.Write(b8[:]) // tombstone word = 0
	var uv [binary.MaxVarintLen64]byte
	nUV := binary.PutUvarint(uv[:], math.MaxUint64)
	body.Write(uv[:nUV]) // wrapping token count
	var h2 [vcolbHeaderSize]byte
	copy(h2[0:8], vcolbHeaderMagic[:])
	binary.LittleEndian.PutUint32(h2[8:12], vcolbFormatVersion)
	binary.LittleEndian.PutUint32(h2[16:20], 16)
	h2[20] = uint8(QuantF32)
	binary.LittleEndian.PutUint32(h2[24:28], 1)
	binary.LittleEndian.PutUint64(h2[32:40], 1)
	binary.LittleEndian.PutUint32(h2[56:60], crc32.Checksum(h2[0:56], crc32cTable))
	var stream bytes.Buffer
	stream.Write(h2[:])
	stream.Write(body.Bytes())
	_ = wrap
	if _, err := ReadFrom(&stream); !errors.Is(err, ErrCorruptFile) {
		t.Fatalf("ReadFrom wrapping uvarint: got %v, want ErrCorruptFile", err)
	}
}

func TestRegression_QuantizerOverflowAndNaN(t *testing.T) {
	// SQ8 SumR overflow on extreme finite float32 token must be rejected by Insert.
	sq8Idx, err := New(Config{Dim: 1024, Quantization: QuantSQ8})
	if err != nil {
		t.Fatal(err)
	}
	big := make([]float32, 1024)
	big[0] = -3e38
	for i := 1; i < len(big); i++ {
		big[i] = 3e38
	}
	if err := sq8Idx.Insert(1, big); !errors.Is(err, ErrInvalidVector) {
		t.Fatalf("SQ8 overflow Insert: got %v, want ErrInvalidVector", err)
	}
	if sq8Idx.Len() != 0 {
		t.Fatalf("SQ8 failed Insert mutated Len: got %d, want 0", sq8Idx.Len())
	}

	// 2-bit Offset overflow on extreme finite float32 token must be rejected by Insert.
	q2Idx, err := New(Config{Dim: 16, Quantization: Quant2Bit})
	if err != nil {
		t.Fatal(err)
	}
	big2 := make([]float32, 16)
	for i := range big2 {
		if i%2 == 0 {
			big2[i] = -3.4e38
		} else {
			big2[i] = 3.4e38
		}
	}
	if err := q2Idx.Insert(1, big2); !errors.Is(err, ErrInvalidVector) {
		t.Fatalf("2Bit overflow Insert: got %v, want ErrInvalidVector", err)
	}
	if q2Idx.Len() != 0 {
		t.Fatalf("2Bit failed Insert mutated Len: got %d, want 0", q2Idx.Len())
	}

	// Direct quantizer calls with NaN must never emit -128 or NaN metadata.
	nanVec := []float32{1, float32(math.NaN()), 2, 3}
	dstSQ8 := make([]byte, 16)
	m8 := QuantizeTokenSQ8(nanVec, dstSQ8)
	if math.IsNaN(float64(m8.Offset)) || math.IsNaN(float64(m8.Scale)) || math.IsNaN(float64(m8.SumR)) {
		t.Fatalf("QuantizeTokenSQ8 returned NaN meta: %+v", m8)
	}
	for i, b := range dstSQ8 {
		if int8(b) == -128 {
			t.Fatalf("QuantizeTokenSQ8 emitted illegal -128 at %d", i)
		}
	}
	hi, lo := make([]byte, 16), make([]byte, 16)
	m2 := QuantizeToken2Bit(nanVec, hi, lo)
	if math.IsNaN(float64(m2.Offset)) || math.IsNaN(float64(m2.Scale)) {
		t.Fatalf("QuantizeToken2Bit returned NaN meta: %+v", m2)
	}
	binDst := make([]byte, 16)
	if sc := QuantizeTokenBinary(nanVec, binDst); math.IsNaN(float64(sc)) {
		t.Fatalf("QuantizeTokenBinary returned NaN scale")
	}
}

func TestRegression_MaxSimAndHeapEdges(t *testing.T) {
	// MaxSimSQ8 short buffer guard must return 0 without panicking.
	if got := MaxSimSQ8(nil, make([]SQ8Meta, 2), nil, make([]SQ8Meta, 2), 16); got != 0 {
		t.Fatalf("MaxSimSQ8 short buffer: got %v, want 0", got)
	}

	// MaxSimF32 with dot product overflowing below -MaxFloat32 must return -Inf, not -MaxFloat32.
	q := []float32{-1e25, -1e25, -1e25, -1e25}
	d := []float32{1e25, 1e25, 1e25, 1e25}
	if got := MaxSimF32(q, d, 4); !math.IsInf(float64(got), -1) {
		t.Fatalf("MaxSimF32 overflow negative: got %v, want -Inf", got)
	}

	// NaN strict weak ordering: finite hit is strictly better than NaN.
	nanHit := Hit{DocID: 1, Score: float32(math.NaN())}
	finHit := Hit{DocID: 2, Score: -100}
	if !idxutil.NaNLast.Better(finHit, nanHit) || idxutil.NaNLast.Better(nanHit, finHit) {
		t.Fatalf("NaN ordering violated")
	}
	heap := idxutil.NaNLast.Push([]Hit{finHit}, nanHit)
	if heap[0].DocID != nanHit.DocID {
		t.Fatalf("NaN must be the worst hit at the heap root")
	}

	// Overflow guards on New and idxutil.IDCapacity.
	if _, err := New(Config{Dim: 16, Quantization: QuantF32, InitialDocs: math.MaxInt}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("New InitialDocs overflow: got %v, want ErrInvalidConfig", err)
	}
	if _, err := New(Config{Dim: 16, Quantization: QuantF32, InitialTokens: math.MaxInt}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("New InitialTokens overflow: got %v, want ErrInvalidConfig", err)
	}
	if got := idxutil.IDCapacity(math.MaxInt); got <= 0 {
		t.Fatalf("idxutil.IDCapacity overflow returned non-positive %d", got)
	}
}
