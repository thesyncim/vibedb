package storeio

import (
	"encoding/binary"
	"math"
	"math/rand"
	"testing"
)

func packTestValues(values []uint64, width int) []byte {
	out := make([]byte, (len(values)*width+7)/8)
	for i, v := range values {
		compactPutBits(out, i*width, width, v)
	}
	return out
}

func oracleCountLess(data []byte, count, width int, threshold uint64) int {
	n := 0
	for i := range count {
		if compactReadBits(data, i*width, width) < threshold {
			n++
		}
	}
	return n
}

func oracleCountBetween(data []byte, count, width int, lower, upper uint64) int {
	if upper <= lower {
		return 0
	}
	n := 0
	for i := range count {
		v := compactReadBits(data, i*width, width)
		if v >= lower && v < upper {
			n++
		}
	}
	return n
}

func TestCompactPackedSWARRangeParity(t *testing.T) {
	rng := rand.New(rand.NewSource(3507))
	counts := []int{0, 1, 3, 4, 5, 7, 8, 9, 15, 16, 33, 64, 129}
	specs := []struct {
		width   int
		less    func([]byte, int, uint64) int
		between func([]byte, int, uint64, uint64) int
	}{
		{7, countCompactPacked7LessScalar, countCompactPacked7BetweenScalar},
		{8, countCompactPacked8LessScalar, countCompactPacked8BetweenScalar},
		{10, countCompactPacked10LessScalar, countCompactPacked10BetweenScalar},
		{16, countCompactPacked16LessScalar, countCompactPacked16BetweenScalar},
	}
	for _, sp := range specs {
		limit := uint64(1) << sp.width
		half := limit / 2
		thresholds := []uint64{0, 1, 2, half - 1, half, half + 1, limit - 2, limit - 1, limit, limit + 5}
		bounds := [][2]uint64{
			{0, 0},
			{0, 1},
			{0, half},
			{0, half + 1},
			{0, limit},
			{1, half},
			{1, half + 1},
			{half - 1, half},
			{half - 1, half + 1},
			{half, limit - 1},
			{half, limit},
			{limit - 1, limit},
			{limit - 1, limit + 5},
			{limit, limit + 5},
			{5, 3},
		}
		for _, count := range counts {
			vals := make([]uint64, count)
			for i := range vals {
				vals[i] = uint64(rng.Int63n(int64(limit)))
			}
			// Inject boundary values to stress carry/borrow isolation between lanes.
			for i := 0; i < count && i < 6; i++ {
				switch i {
				case 0:
					vals[i] = 0
				case 1:
					vals[i] = limit - 1
				case 2:
					vals[i] = half - 1
				case 3:
					vals[i] = half
				case 4:
					vals[i] = half + 1
				case 5:
					vals[i] = 1
				}
			}
			data := packTestValues(vals, sp.width)
			for _, thr := range thresholds {
				got := sp.less(data, count, thr)
				want := oracleCountLess(data, count, sp.width, thr)
				if got != want {
					t.Fatalf("less width=%d count=%d thr=%d: got=%d want=%d", sp.width, count, thr, got, want)
				}
			}
			for _, b := range bounds {
				got := sp.between(data, count, b[0], b[1])
				want := oracleCountBetween(data, count, sp.width, b[0], b[1])
				if got != want {
					t.Fatalf("between width=%d count=%d [%d,%d): got=%d want=%d", sp.width, count, b[0], b[1], got, want)
				}
			}
		}
	}
}

func TestCompactUvarintPrimitives(t *testing.T) {
	values := []uint64{0, 1, 127, 128, 129, 16383, 16384, 1<<21 - 1, 1 << 21, 1<<32 - 1, 1 << 32, math.MaxUint64}
	var gotBuf, wantBuf [binary.MaxVarintLen64]byte
	for _, v := range values {
		wantN := binary.PutUvarint(wantBuf[:], v)
		gotN := putCompactUvarint(gotBuf[:], v)
		lenN := compactUvarintLen(v)
		if gotN != wantN || lenN != wantN {
			t.Fatalf("v=%d: putN=%d lenN=%d wantN=%d", v, gotN, lenN, wantN)
		}
		if string(gotBuf[:gotN]) != string(wantBuf[:wantN]) {
			t.Fatalf("v=%d: bytes mismatch", v)
		}
		if commonIndexTermLeafPrefix(wantBuf[:wantN], gotBuf[:gotN]) != wantN {
			t.Fatalf("v=%d: prefix delegate mismatch", v)
		}
	}
}

func BenchmarkCompactPackedSWARRange(b *testing.B) {
	const count = 4096
	rng := rand.New(rand.NewSource(99))
	for _, sp := range []struct {
		name    string
		width   int
		less    func([]byte, int, uint64) int
		between func([]byte, int, uint64, uint64) int
	}{
		{"w7", 7, countCompactPacked7LessScalar, countCompactPacked7BetweenScalar},
		{"w8", 8, countCompactPacked8LessScalar, countCompactPacked8BetweenScalar},
		{"w10", 10, countCompactPacked10LessScalar, countCompactPacked10BetweenScalar},
		{"w16", 16, countCompactPacked16LessScalar, countCompactPacked16BetweenScalar},
	} {
		limit := uint64(1) << sp.width
		vals := make([]uint64, count)
		for i := range vals {
			vals[i] = uint64(rng.Int63n(int64(limit)))
		}
		data := packTestValues(vals, sp.width)
		lo := limit / 4
		hi := (limit * 3) / 4
		b.Run(sp.name+"_Less", func(b *testing.B) {
			b.ReportAllocs()
			for range b.N {
				_ = sp.less(data, count, hi)
			}
		})
		b.Run(sp.name+"_Between", func(b *testing.B) {
			b.ReportAllocs()
			for range b.N {
				_ = sp.between(data, count, lo, hi)
			}
		})
	}
}
