package sparsevec

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/idxutil"
)

func TestRegression_CollectWindowCandsZeroesNegAndNaN(t *testing.T) {
	scores := make([]float32, 48)
	// Chunk 0: negative only. Chunk 1: NaN only. Chunk 2: positive hit.
	scores[3] = -2.5
	scores[20] = float32(math.NaN())
	scores[35] = 3.0

	cands := collectCandsImpl(scores, 0.5, nil)
	if len(cands) != 1 || cands[0].off != 35 || cands[0].score != 3.0 {
		t.Fatalf("collectCandsImpl: got %+v, want [{off:35 score:3}]", cands)
	}
	for i, v := range scores {
		if v != 0 || math.IsNaN(float64(v)) {
			t.Fatalf("scores[%d] = %v not zeroed", i, v)
		}
	}

	// chunkMaxes16Scalar must propagate NaN so chunk teardown clears it.
	dst := make([]float32, 3)
	s2 := make([]float32, 48)
	s2[19] = float32(math.NaN())
	s2[4] = -1.0
	chunkMaxes16Scalar(s2, dst)
	if !math.IsNaN(float64(dst[1])) {
		t.Fatalf("chunkMaxes16Scalar did not propagate NaN: got %v", dst[1])
	}
	if dst[0] != 0 {
		t.Fatalf("chunkMaxes16Scalar chunk 0 max = %v, want 0", dst[0])
	}
}

func TestRegression_WANDNaNAndExtremeCosine(t *testing.T) {
	idx, err := NewIndex(Config{Dim: 64, Quantization: QuantU16})
	if err != nil {
		t.Fatal(err)
	}
	if err := idx.Insert(1, SparseVec{Dim: 64, Indices: []uint32{1, 5}, Values: []float32{1, 2}}); err != nil {
		t.Fatal(err)
	}
	if err := idx.Insert(2, SparseVec{Dim: 64, Indices: []uint32{1, 9}, Values: []float32{3, 1}}); err != nil {
		t.Fatal(err)
	}
	q := SparseVec{Dim: 64, Indices: []uint32{1}, Values: []float32{1}}
	sc := NewSearchScratch()
	hits, err := idx.SearchWithOptionsInto(q, 2, nil, SearchOptions{
		PruningFactor: float32(math.NaN()),
	}, sc)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 2 || hits[0].DocID != 2 {
		t.Fatalf("PruningFactor=NaN pruned valid results: %+v", hits)
	}

	if got := computePruneThresh(float32(math.NaN()), 0.9); got != 0 {
		t.Fatalf("computePruneThresh(NaN) = %v, want 0", got)
	}
	if got := computePruneThresh(1.0, 1e-45); math.IsInf(float64(got), 0) {
		t.Fatalf("computePruneThresh overflowed to Inf: %v", got)
	}

	nanHit := Hit{DocID: 1, Score: float32(math.NaN())}
	finHit := Hit{DocID: 2, Score: 0.1}
	if !idxutil.NaNLast.Better(finHit, nanHit) || idxutil.NaNLast.Better(nanHit, finHit) {
		t.Fatal("NaN ordering violated")
	}
	heap := idxutil.NaNLast.Push([]Hit{finHit}, nanHit)
	if heap[0].DocID != nanHit.DocID {
		t.Fatal("NaN must be the worst hit at the heap root")
	}

	// CosineDistance extreme finite vectors (overflow and underflow in float32 normSq).
	big := SparseVec{Dim: 16, Indices: []uint32{0, 1, 2, 3}, Values: []float32{1e20, 1e20, 1e20, 1e20}}
	if d := CosineDistance(big, big); math.IsNaN(float64(d)) || d > 1e-5 {
		t.Fatalf("CosineDistance(big, big) = %v, want ~0", d)
	}
	tiny := SparseVec{Dim: 16, Indices: []uint32{0, 1, 2, 3}, Values: []float32{1e-25, 1e-25, 1e-25, 1e-25}}
	if d := CosineDistance(tiny, tiny); math.IsNaN(float64(d)) || d > 1e-5 {
		t.Fatalf("CosineDistance(tiny, tiny) = %v, want ~0", d)
	}
}

func TestRegression_CodecFloat16PersistAndNilSealed(t *testing.T) {
	// FormatAppend must not panic if len(Indices) > len(Values).
	out := FormatAppend(nil, SparseVec{Dim: 10, Indices: []uint32{1, 2, 3}, Values: []float32{1}})
	if string(out) != "{2:1}/10" {
		t.Fatalf("FormatAppend mismatched lengths: got %q", out)
	}

	// Float32ToFloat16 subnormal rounding around 2^-25.
	halfTie := float32(math.Ldexp(1, -25))
	if got := Float32ToFloat16(halfTie); got != 0 {
		t.Fatalf("Float32ToFloat16(2^-25) = 0x%04x, want 0 (round-to-even)", got)
	}
	aboveTie := math.Nextafter32(halfTie, 1)
	if got := Float32ToFloat16(aboveTie); got != 0x0001 {
		t.Fatalf("Float32ToFloat16(nextafter(2^-25)) = 0x%04x, want 0x0001", got)
	}

	// Forged header file-size rejection in Open.
	var hdr [vspvHeaderSize]byte
	copy(hdr[0:8], vspvHeaderMagic[:])
	binary.LittleEndian.PutUint32(hdr[8:12], vspvFormatVersion)
	binary.LittleEndian.PutUint32(hdr[16:20], 1024)
	hdr[20] = uint8(QuantU16)
	binary.LittleEndian.PutUint16(hdr[22:24], uint16(BlockSize))
	binary.LittleEndian.PutUint32(hdr[24:28], 10_000_000)
	binary.LittleEndian.PutUint64(hdr[40:48], 100_000_000)
	binary.LittleEndian.PutUint32(hdr[56:60], crc32.Checksum(hdr[0:56], crc32cTable))
	p := filepath.Join(t.TempDir(), "forged.vspv")
	if err := os.WriteFile(p, hdr[:], 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(p); !errors.Is(err, ErrCorruptFile) {
		t.Fatalf("Open forged header: got %v, want ErrCorruptFile", err)
	}

	// Nil SealedIndexV2.Len() must not panic.
	var sNil *SealedIndexV2
	if sNil.Len() != 0 {
		t.Fatalf("nil SealedIndexV2.Len() = %d, want 0", sNil.Len())
	}

	// idxutil.FlatCapacity extreme count overflow guard.
	if got := idxutil.FlatCapacity(math.MaxInt); got <= 0 {
		t.Fatalf("idxutil.FlatCapacity(MaxInt) = %d, want > 0", got)
	}
}
