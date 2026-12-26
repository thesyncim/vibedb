package sparsevec

import (
	"encoding/binary"
	"math"
)

// Dispatch hooks overridden in distance_arm64.go (NEON) and distance_amd64.go
// (AVX2+FMA) when GOEXPERIMENT=simd is enabled.
var (
	dotImpl          = dotScalar
	l2SqImpl         = l2SqScalar
	normSqImpl       = normSqScalar
	collectCandsImpl = collectWindowCandsScalar
	chunkMaxes16Impl = chunkMaxes16Scalar
)

type windowCand struct {
	off   uint32
	score float32
}

// chunkMaxes16Scalar computes max(scores[c*16 : c*16+16]) into dst[c] for every
// complete 16-element chunk in scores.
func chunkMaxes16Scalar(scores []float32, dst []float32) {
	chunks := len(scores) >> 4
	dst = dst[:chunks]
	for c := 0; c < chunks; c++ {
		base := c << 4
		s := scores[base : base+16]
		m := s[0]
		for j := 1; j < 16; j++ {
			v := s[j]
			if v != v {
				m = v
				break
			}
			if v > m {
				m = v
			}
		}
		dst[c] = m
	}
}

// collectWindowCandsScalar scans scores[0..n), appends entries strictly greater
// than cutoff to dst, and zeroes scores[0..n) in a single cache-hot pass.
func collectWindowCandsScalar(scores []float32, cutoff float32, dst []windowCand) []windowCand {
	for i, s := range scores {
		if s > cutoff {
			dst = append(dst, windowCand{off: uint32(i), score: s})
		}
		if s != 0 {
			scores[i] = 0
		}
	}
	return dst
}

// Dot computes the exact sparse inner product sum(a[k] * b[k]) over matching
// sorted 0-based indices. Runs with 0 B/op, 0 allocs/op using NEON on arm64,
// AVX2+FMA on amd64, or branchless galloping/merge scalar fallback.
func Dot(a, b SparseVec) float32 {
	return dotImpl(a.Indices, a.Values, b.Indices, b.Values)
}

// NegativeInnerProduct computes pgvector's <#> operator (-Dot(a, b)), where
// smaller values indicate higher similarity. Runs with 0 B/op, 0 allocs/op.
func NegativeInnerProduct(a, b SparseVec) float32 {
	d := dotImpl(a.Indices, a.Values, b.Indices, b.Values)
	if d == 0 {
		return 0
	}
	return -d
}

// NormSq computes the squared L2 norm sum(v[k]^2). Runs with 0 B/op, 0 allocs/op.
func NormSq(v SparseVec) float32 {
	return normSqImpl(v.Values)
}

// CosineDistance computes pgvector's <=> cosine distance 1 - (a·b)/(||a||*||b||).
// Returns 1 if either vector has zero norm, and clamps rounding noise to [0, 2].
// Runs with 0 B/op, 0 allocs/op.
func CosineDistance(a, b SparseVec) float32 {
	if len(a.Indices) == 0 || len(b.Indices) == 0 {
		return 1
	}
	na := float64(normSqImpl(a.Values))
	nb := float64(normSqImpl(b.Values))
	fallback := false
	if na == 0 || nb == 0 || math.IsNaN(na) || math.IsInf(na, 0) || math.IsNaN(nb) || math.IsInf(nb, 0) {
		fallback = true
		var sa, sb float64
		for _, v := range a.Values {
			fv := float64(v)
			sa += fv * fv
		}
		for _, v := range b.Values {
			fv := float64(v)
			sb += fv * fv
		}
		na, nb = sa, sb
	}
	denom := math.Sqrt(na) * math.Sqrt(nb)
	if denom == 0 {
		return 1
	}
	var dot float64
	if !fallback {
		dot = float64(dotImpl(a.Indices, a.Values, b.Indices, b.Values))
	}
	if fallback || math.IsInf(dot, 0) || math.IsNaN(dot) {
		dot = 0
		i, j := 0, 0
		for i < len(a.Indices) && j < len(b.Indices) {
			ai, bj := a.Indices[i], b.Indices[j]
			if ai == bj {
				dot += float64(a.Values[i]) * float64(b.Values[j])
				i++
				j++
			} else if ai < bj {
				i++
			} else {
				j++
			}
		}
	}
	cos := dot / denom
	if cos > 1 {
		cos = 1
	} else if cos < -1 {
		cos = -1
	}
	return float32(1 - cos)
}

// L2SqDistance computes the squared Euclidean distance sum((a[k] - b[k])^2)
// directly without norm-cancellation loss. Runs with 0 B/op, 0 allocs/op.
func L2SqDistance(a, b SparseVec) float32 {
	return l2SqImpl(a.Indices, a.Values, b.Indices, b.Values)
}

// L2Distance computes pgvector's <-> Euclidean distance sqrt(sum((a[k] - b[k])^2)).
// Runs with 0 B/op, 0 allocs/op.
func L2Distance(a, b SparseVec) float32 {
	sq := l2SqImpl(a.Indices, a.Values, b.Indices, b.Values)
	if sq <= 0 {
		return 0
	}
	return float32(math.Sqrt(float64(sq)))
}

// DotView computes the inner product directly over two zero-alloc borrowed
// SparseVecView payloads without unpacking into slices. Runs with 0 B/op, 0 allocs/op.
func DotView(a, b SparseVecView) float32 {
	if a.nnz == 0 || b.nnz == 0 {
		return 0
	}
	var ia, ib uint32
	var offA, offB int
	var idxA, idxB uint32

	dA, nA := binary.Uvarint(a.idxData[offA:])
	offA += nA
	idxA = uint32(dA)

	dB, nB := binary.Uvarint(b.idxData[offB:])
	offB += nB
	idxB = uint32(dB)

	var sum float64
	for {
		if idxA == idxB {
			sum += float64(a.valueAt(ia)) * float64(b.valueAt(ib))
			ia++
			ib++
			if ia >= a.nnz || ib >= b.nnz {
				break
			}
			dA, nA = binary.Uvarint(a.idxData[offA:])
			offA += nA
			idxA += uint32(dA) + 1

			dB, nB = binary.Uvarint(b.idxData[offB:])
			offB += nB
			idxB += uint32(dB) + 1
		} else if idxA < idxB {
			ia++
			if ia >= a.nnz {
				break
			}
			dA, nA = binary.Uvarint(a.idxData[offA:])
			offA += nA
			idxA += uint32(dA) + 1
		} else {
			ib++
			if ib >= b.nnz {
				break
			}
			dB, nB = binary.Uvarint(b.idxData[offB:])
			offB += nB
			idxB += uint32(dB) + 1
		}
	}
	return float32(sum)
}

func (v SparseVecView) valueAt(i uint32) float32 {
	if v.enc == ValueFloat16 {
		pos := int(i) * 2
		return Float16ToFloat32(binary.LittleEndian.Uint16(v.valData[pos : pos+2]))
	}
	pos := int(i) * 4
	return math.Float32frombits(binary.LittleEndian.Uint32(v.valData[pos : pos+4]))
}

// --- Portable scalar reference & galloping kernels ---------------------------

func dotScalar(aIdx []uint32, aVal []float32, bIdx []uint32, bVal []float32) float32 {
	na, nb := len(aIdx), len(bIdx)
	if na == 0 || nb == 0 {
		return 0
	}
	if na > len(aVal) {
		na = len(aVal)
	}
	if nb > len(bVal) {
		nb = len(bVal)
	}
	aIdx, aVal = aIdx[:na], aVal[:na]
	bIdx, bVal = bIdx[:nb], bVal[:nb]

	// Disjoint range fast reject.
	if aIdx[na-1] < bIdx[0] || bIdx[nb-1] < aIdx[0] {
		return 0
	}

	// Skewed lengths: gallop the shorter vector into the longer vector.
	if na*8 < nb {
		return dotGallop(aIdx, aVal, bIdx, bVal)
	}
	if nb*8 < na {
		return dotGallop(bIdx, bVal, aIdx, aVal)
	}

	var sum float64
	i, j := 0, 0
	na4, nb4 := na-3, nb-3
	for i < na4 && j < nb4 {
		bFirst := bIdx[j]
		for aIdx[i+3] < bFirst {
			i += 4
			if i >= na4 {
				goto tail
			}
		}
		aFirst := aIdx[i]
		if bIdx[j+3] < aFirst {
			j += 4
			for j < nb4 && bIdx[j+3] < aFirst {
				j += 4
			}
			continue
		}
		iEnd, jEnd := i+4, j+4
		for i < iEnd && j < jEnd {
			ai := aIdx[i]
			bj := bIdx[j]
			if ai == bj {
				sum += float64(aVal[i]) * float64(bVal[j])
				i++
				j++
			} else if ai < bj {
				i++
			} else {
				j++
			}
		}
	}

tail:
	for i < na && j < nb {
		ai := aIdx[i]
		bj := bIdx[j]
		if ai == bj {
			sum += float64(aVal[i]) * float64(bVal[j])
			i++
			j++
		} else if ai < bj {
			i++
		} else {
			j++
		}
	}
	return float32(sum)
}

// dotGallop intersects short (sIdx, sVal) into long (lIdx, lVal) via exponential
// galloping search. Both slices must be non-empty and strictly ascending.
func dotGallop(sIdx []uint32, sVal []float32, lIdx []uint32, lVal []float32) float32 {
	var sum float64
	nl := len(lIdx)
	j := 0
	for i, target := range sIdx {
		if j >= nl {
			break
		}
		if lIdx[j] < target {
			j = gallopGE(lIdx, j, target)
			if j >= nl {
				break
			}
		}
		if lIdx[j] == target {
			sum += float64(sVal[i]) * float64(lVal[j])
			j++
		}
	}
	return float32(sum)
}

// gallopGE returns the smallest index >= start in strictly ascending ids where
// ids[idx] >= target, or len(ids) if all remaining elements are < target.
func gallopGE(ids []uint32, start int, target uint32) int {
	n := len(ids)
	if start >= n || ids[start] >= target {
		return start
	}
	step := 1
	lo := start
	hi := start + step
	for hi < n && ids[hi] < target {
		lo = hi
		step <<= 1
		hi = lo + step
	}
	if hi > n {
		hi = n
	}
	// Branchless-style binary search in (lo, hi].
	lo++
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if ids[mid] < target {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

func normSqScalar(vals []float32) float32 {
	n := len(vals)
	var s0, s1, s2, s3 float32
	i := 0
	for ; i+4 <= n; i += 4 {
		v0, v1, v2, v3 := vals[i], vals[i+1], vals[i+2], vals[i+3]
		s0 += v0 * v0
		s1 += v1 * v1
		s2 += v2 * v2
		s3 += v3 * v3
	}
	sum := float64(s0) + float64(s1) + float64(s2) + float64(s3)
	for ; i < n; i++ {
		v := float64(vals[i])
		sum += v * v
	}
	return float32(sum)
}

func l2SqScalar(aIdx []uint32, aVal []float32, bIdx []uint32, bVal []float32) float32 {
	na, nb := len(aIdx), len(bIdx)
	if na > len(aVal) {
		na = len(aVal)
	}
	if nb > len(bVal) {
		nb = len(bVal)
	}
	aIdx, aVal = aIdx[:na], aVal[:na]
	bIdx, bVal = bIdx[:nb], bVal[:nb]

	if na == 0 {
		return normSqImpl(bVal)
	}
	if nb == 0 {
		return normSqImpl(aVal)
	}
	if aIdx[na-1] < bIdx[0] || bIdx[nb-1] < aIdx[0] {
		return float32(float64(normSqImpl(aVal)) + float64(normSqImpl(bVal)))
	}

	var sum float64
	i, j := 0, 0
	for i < na && j < nb {
		ai := aIdx[i]
		bj := bIdx[j]
		if ai == bj {
			d := float64(aVal[i]) - float64(bVal[j])
			sum += d * d
			i++
			j++
		} else if ai < bj {
			v := float64(aVal[i])
			sum += v * v
			i++
		} else {
			v := float64(bVal[j])
			sum += v * v
			j++
		}
	}
	if i < na {
		sum += float64(normSqImpl(aVal[i:]))
	}
	if j < nb {
		sum += float64(normSqImpl(bVal[j:]))
	}
	return float32(sum)
}
