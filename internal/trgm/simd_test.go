package trgm

import (
	"bytes"
	"math"
	"math/rand"
	"slices"
	"testing"
)

func makeSortedUniqueUint32(rng *rand.Rand, n int, maxVal uint32) []uint32 {
	if n == 0 {
		return nil
	}
	if uint64(n) > uint64(maxVal)+1 {
		n = int(maxVal) + 1
	}
	out := make([]uint32, 0, n)
	seen := make(map[uint32]struct{}, n)
	for len(out) < n {
		v := uint32(rng.Int63n(int64(maxVal) + 1))
		if _, dup := seen[v]; dup {
			continue
		}
		seen[v] = struct{}{}
		out = append(out, v)
	}
	sortUint32s(out)
	return out
}

func TestSIMDIntersectDifferentialOracle(t *testing.T) {
	rng := rand.New(rand.NewSource(20261212))
	sizes := []int{0, 1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 31, 32, 33, 64, 127, 128, 129, 257, 1024}

	var dstSIMD, dstScalar []uint32

	checkPair := func(a, b []uint32) {
		t.Helper()
		wantCnt := intersectSortedUint32CountMergeScalar(a, b)
		gotCnt := IntersectSortedUint32Count(a, b)
		if gotCnt != wantCnt {
			t.Fatalf("IntersectSortedUint32Count(len=%d, len=%d) = %d, want %d", len(a), len(b), gotCnt, wantCnt)
		}
		// Symmetry check.
		gotCntRev := IntersectSortedUint32Count(b, a)
		if gotCntRev != wantCnt {
			t.Fatalf("IntersectSortedUint32Count reversed = %d, want %d", gotCntRev, wantCnt)
		}

		dstScalar = intersectSortedUint32AppendMergeScalar(dstScalar[:0], a, b)
		dstSIMD = IntersectSortedUint32Into(dstSIMD, a, b)
		if !slices.Equal(dstSIMD, dstScalar) {
			t.Fatalf("IntersectSortedUint32Into mismatch (lenA=%d lenB=%d): got len=%d want len=%d",
				len(a), len(b), len(dstSIMD), len(dstScalar))
		}
		dstSIMD = IntersectSortedUint32Into(dstSIMD, b, a)
		if !slices.Equal(dstSIMD, dstScalar) {
			t.Fatalf("IntersectSortedUint32Into reversed mismatch")
		}
	}

	// Edge boundary values including 0 and MaxUint32.
	edgeCases := [][2][]uint32{
		{nil, nil},
		{{0}, {0}},
		{{math.MaxUint32}, {math.MaxUint32}},
		{{0, 1, 2, 3, math.MaxUint32 - 1, math.MaxUint32}, {0, 2, 4, math.MaxUint32}},
		{{0, 1, 2, 3, 4, 5, 6, 7}, {8, 9, 10, 11, 12, 13, 14, 15}},
		{{0, 1, 2, 3, 4, 5, 6, 7}, {0, 1, 2, 3, 4, 5, 6, 7}},
		{{10, 20, 30, 40, 50, 60, 70, 80}, {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 80, 90, 100, 110, 120, 130, 140, 150, 160, 170, 180, 190, 200, 210, 220, 230, 240, 250, 260, 270, 280, 290, 300}},
	}
	for _, tc := range edgeCases {
		checkPair(tc[0], tc[1])
	}

	// Exhaustive size combinations across multiple universe densities (hits both balanced SIMD and skewed galloping!).
	for _, na := range sizes {
		for _, nb := range []int{0, 1, 3, 4, 7, 8, 16, 32, 64, 256, 1500} {
			for _, maxVal := range []uint32{uint32(max(na, nb) + 5), uint32(max(na, nb)*3 + 10), 100000} {
				a := makeSortedUniqueUint32(rng, na, maxVal)
				b := makeSortedUniqueUint32(rng, nb, maxVal)
				checkPair(a, b)
			}
		}
	}

	// Extreme skew (1:1000) specifically exercising SIMD galloping across all positions.
	big := makeSortedUniqueUint32(rng, 4096, 50000)
	for trial := 0; trial < 50; trial++ {
		small := make([]uint32, 0, 12)
		for k := 0; k < 6; k++ {
			small = append(small, big[rng.Intn(len(big))])
			small = append(small, uint32(rng.Intn(60000)))
		}
		sortUint32s(small)
		small = dedupSortedUint32s(small)
		checkPair(small, big)
	}
}

func TestBP128DifferentialOracleAllBitWidths(t *testing.T) {
	rng := rand.New(rand.NewSource(7777))

	var encSIMD, encScalar [512]byte
	var decSIMD, decScalar [BP128BlockSize]uint32

	for bwWant := 0; bwWant <= 32; bwWant++ {
		for _, firstSlot := range []uint32{0, 1, 42, 65535, 1_000_000} {
			var slots [BP128BlockSize]uint32
			slots[0] = firstSlot
			prev := firstSlot
			var maxDelta uint32
			if bwWant == 0 {
				maxDelta = 0
			} else if bwWant == 32 {
				maxDelta = 0x00FFFFFF // keep sum within uint32, force bit 31 in one lane below
			} else {
				maxDelta = (uint32(1) << bwWant) - 1
			}

			for i := 1; i < BP128BlockSize; i++ {
				var d uint32
				if bwWant == 0 {
					d = 0
				} else if bwWant == 32 {
					if i == 77 && firstSlot == 0 {
						d = 0x80000000 // forces bitWidth == 32 without overflowing uint32 sum
					} else {
						d = uint32(rng.Intn(256))
					}
				} else {
					if i == 63 {
						// Guarantee exact bit width bwWant is exercised.
						d = uint32(1) << (bwWant - 1)
					} else {
						d = uint32(rng.Int63n(int64(maxDelta) + 1))
					}
				}
				// Guard against uint32 overflow for large bwWant.
				if uint64(prev)+uint64(d)+1 > math.MaxUint32 {
					d = 0
				}
				prev += d + 1
				slots[i] = prev
			}

			bwS, bytesS := encodeBP128BlockScalar(encScalar[:0], &slots)
			bwV, bytesV := EncodeBP128Block(encSIMD[:0], &slots)
			if bwV != bwS {
				t.Fatalf("bwWant=%d first=%d: bitWidth SIMD=%d != scalar=%d", bwWant, firstSlot, bwV, bwS)
			}
			if !bytes.Equal(bytesV, bytesS) {
				t.Fatalf("bwWant=%d first=%d: encoded bytes SIMD != scalar (len=%d)", bwWant, firstSlot, len(bytesV))
			}

			decodeBP128BlockScalar(&decScalar, bytesS, slots[0], bwS)
			if err := DecodeBP128Block(&decSIMD, bytesV, slots[0], bwV); err != nil {
				t.Fatalf("DecodeBP128Block(bw=%d): %v", bwV, err)
			}
			if decScalar != slots {
				t.Fatalf("bwWant=%d first=%d: scalar roundtrip mismatch", bwWant, firstSlot)
			}
			if decSIMD != slots {
				t.Fatalf("bwWant=%d first=%d: SIMD roundtrip mismatch (got[0..7]=%v want[0..7]=%v)",
					bwWant, firstSlot, decSIMD[:8], slots[:8])
			}
		}
	}

	// Fail-closed codec checks.
	if err := DecodeBP128Block(&decSIMD, nil, 0, 33); err == nil {
		t.Fatal("expected error for bitWidth=33")
	}
	if err := DecodeBP128Block(&decSIMD, make([]byte, 15), 0, 1); err == nil {
		t.Fatal("expected error for truncated BP128 payload")
	}
}

func TestDeltaVarintAndTrigramsCodecs(t *testing.T) {
	rng := rand.New(rand.NewSource(999))
	var enc []byte
	var dec []uint32

	for _, n := range []int{0, 1, 2, 15, 64, 127, 500} {
		slots := makeSortedUniqueUint32(rng, n, 1<<24)
		enc = EncodePostingDeltaVarint(enc, slots)
		var err error
		dec, err = DecodePostingDeltaVarint(dec, enc, len(slots))
		if err != nil {
			t.Fatalf("DecodePostingDeltaVarint(n=%d): %v", n, err)
		}
		if !slices.Equal(dec, slots) {
			t.Fatalf("posting delta-varint mismatch for n=%d", n)
		}

		enc = EncodeTrigramsInto(enc, slots)
		dec, err = DecodeTrigramsInto(dec, enc)
		if err != nil {
			t.Fatalf("DecodeTrigramsInto(n=%d): %v", n, err)
		}
		if !slices.Equal(dec, slots) {
			t.Fatalf("trigrams codec mismatch for n=%d", n)
		}
	}

	// Truncation checks.
	if _, err := DecodePostingDeltaVarint(dec, nil, 1); err == nil {
		t.Fatal("expected truncation error for empty src with count=1")
	}
	if _, err := DecodeTrigramsInto(dec, nil); err == nil {
		t.Fatal("expected truncation error for empty trigrams src")
	}
}
