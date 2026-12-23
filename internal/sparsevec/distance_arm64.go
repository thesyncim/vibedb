//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package sparsevec

import "simd/archsimd"

func init() {
	dotImpl = dotNEON
	l2SqImpl = l2SqNEON
	normSqImpl = normSqNEON
	collectCandsImpl = collectWindowCandsNEON
	chunkMaxes16Impl = chunkMaxes16NEON
}

func chunkMaxes16NEON(scores []float32, dst []float32) {
	chunks := len(scores) >> 4
	dst = dst[:chunks]
	for c := 0; c < chunks; c++ {
		base := c << 4
		ps := (*[16]float32)(scores[base : base+16])
		v0 := archsimd.LoadFloat32x4Array((*[4]float32)(ps[0:4]))
		v1 := archsimd.LoadFloat32x4Array((*[4]float32)(ps[4:8]))
		v2 := archsimd.LoadFloat32x4Array((*[4]float32)(ps[8:12]))
		v3 := archsimd.LoadFloat32x4Array((*[4]float32)(ps[12:16]))
		dst[c] = v0.Max(v1).Max(v2.Max(v3)).ReduceMax()
	}
}

// collectWindowCandsNEON scans 16 float32 window accumulators per iteration via
// NEON FMAXV, skipping 16-doc chunks whose max <= cutoff in one reduction while
// zeroing non-zero chunks in-place for the next window.
func collectWindowCandsNEON(scores []float32, cutoff float32, dst []windowCand) []windowCand {
	n := len(scores)
	zero := archsimd.BroadcastFloat32x4(0)
	i := 0
	for ; i+16 <= n; i += 16 {
		ps := (*[16]float32)(scores[i : i+16])
		v0 := archsimd.LoadFloat32x4Array((*[4]float32)(ps[0:4]))
		v1 := archsimd.LoadFloat32x4Array((*[4]float32)(ps[4:8]))
		v2 := archsimd.LoadFloat32x4Array((*[4]float32)(ps[8:12]))
		v3 := archsimd.LoadFloat32x4Array((*[4]float32)(ps[12:16]))
		m := v0.Max(v1).Max(v2.Max(v3)).ReduceMax()
		if m > 0 {
			if m > cutoff {
				for k := i; k < i+16; k++ {
					if s := scores[k]; s > cutoff {
						dst = append(dst, windowCand{off: uint32(k), score: s})
					}
				}
			}
			zero.StoreArray((*[4]float32)(ps[0:4]))
			zero.StoreArray((*[4]float32)(ps[4:8]))
			zero.StoreArray((*[4]float32)(ps[8:12]))
			zero.StoreArray((*[4]float32)(ps[12:16]))
		}
	}
	for ; i < n; i++ {
		s := scores[i]
		if s > cutoff {
			dst = append(dst, windowCand{off: uint32(i), score: s})
		}
		if s != 0 {
			scores[i] = 0
		}
	}
	return dst
}

func sumF32x4ToF64(v archsimd.Float32x4) float64 {
	return float64(v.GetElem(0)) + float64(v.GetElem(1)) +
		float64(v.GetElem(2)) + float64(v.GetElem(3))
}

func normSqNEON(vals []float32) float32 {
	n := len(vals)
	if n < 4 {
		return normSqScalar(vals)
	}
	acc0 := archsimd.BroadcastFloat32x4(0)
	acc1 := archsimd.BroadcastFloat32x4(0)
	acc2 := archsimd.BroadcastFloat32x4(0)
	acc3 := archsimd.BroadcastFloat32x4(0)
	i := 0
	vals = vals[:n]
	for ; i+16 <= n; i += 16 {
		pv := (*[16]float32)(vals[i : i+16])
		v0 := archsimd.LoadFloat32x4Array((*[4]float32)(pv[0:4]))
		v1 := archsimd.LoadFloat32x4Array((*[4]float32)(pv[4:8]))
		v2 := archsimd.LoadFloat32x4Array((*[4]float32)(pv[8:12]))
		v3 := archsimd.LoadFloat32x4Array((*[4]float32)(pv[12:16]))
		acc0 = v0.MulAdd(v0, acc0)
		acc1 = v1.MulAdd(v1, acc1)
		acc2 = v2.MulAdd(v2, acc2)
		acc3 = v3.MulAdd(v3, acc3)
	}
	for ; i+4 <= n; i += 4 {
		v := archsimd.LoadFloat32x4Array((*[4]float32)(vals[i : i+4]))
		acc0 = v.MulAdd(v, acc0)
	}
	sum := sumF32x4ToF64(acc0.Add(acc1).Add(acc2.Add(acc3)))
	for ; i < n; i++ {
		v := float64(vals[i])
		sum += v * v
	}
	return float32(sum)
}

// dotNEON computes sparse inner product via 4x4 branchless NEON block intersection
// + FMA accumulation. Disjoint 4-element blocks skip in 1 scalar check; overlapping
// blocks evaluate all 16 index pairs in 4 VCMEQ + 4 masked selects + 1 FMLA with
// zero inner branches and zero double-counting.
func dotNEON(aIdx []uint32, aVal []float32, bIdx []uint32, bVal []float32) float32 {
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

	if aIdx[na-1] < bIdx[0] || bIdx[nb-1] < aIdx[0] {
		return 0
	}
	if na < 4 || nb < 4 {
		return dotScalar(aIdx, aVal, bIdx, bVal)
	}
	if na*8 < nb {
		return dotGallop(aIdx, aVal, bIdx, bVal)
	}
	if nb*8 < na {
		return dotGallop(bIdx, bVal, aIdx, aVal)
	}

	acc := archsimd.BroadcastFloat32x4(0)
	i, j := 0, 0
	na4 := na - 3
	nb4 := nb - 3

	for i < na4 && j < nb4 {
		// Hint bounds check elimination once per iteration.
		aLast := aIdx[i+3]
		bFirst := bIdx[j]
		if aLast < bFirst {
			i += 4
			continue
		}
		bLast := bIdx[j+3]
		aFirst := aIdx[i]
		if bLast < aFirst {
			j += 4
			continue
		}

		// Blocks [i..i+3] and [j..j+3] overlap: match all 4 lanes of A against B.
		vb := archsimd.LoadUint32x4Array((*[4]uint32)(bIdx[j : j+4]))

		m0 := archsimd.BroadcastUint32x4(aFirst).Equal(vb)
		m1 := archsimd.BroadcastUint32x4(aIdx[i+1]).Equal(vb)
		m2 := archsimd.BroadcastUint32x4(aIdx[i+2]).Equal(vb)
		m3 := archsimd.BroadcastUint32x4(aLast).Equal(vb)

		// Fast skip float loads and FMAs when none of the 16 pairs match (common
		// for 250k-dim sparse vectors). Mask32x4 true lanes are -1 in Int32x4.
		if m0.Or(m1).Or(m2.Or(m3)).ToInt32x4().ReduceMin() != 0 {
			_ = aVal[i+3]
			vbf := archsimd.LoadFloat32x4Array((*[4]float32)(bVal[j : j+4]))
			p0 := archsimd.BroadcastFloat32x4(aVal[i]).Masked(m0)
			p1 := archsimd.BroadcastFloat32x4(aVal[i+1]).Masked(m1)
			p2 := archsimd.BroadcastFloat32x4(aVal[i+2]).Masked(m2)
			p3 := archsimd.BroadcastFloat32x4(aVal[i+3]).Masked(m3)

			matchedA := p0.Add(p1).Add(p2.Add(p3))
			acc = matchedA.MulAdd(vbf, acc)
		}

		if aLast <= bLast {
			i += 4
		}
		if bLast <= aLast {
			j += 4
		}
	}

	sum := sumF32x4ToF64(acc)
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

// l2SqNEON computes exact squared L2 distance without norm-cancellation loss,
// accelerating disjoint 4-element blocks with NEON FMA while merging overlapping
// blocks directly via (a - b)^2.
func l2SqNEON(aIdx []uint32, aVal []float32, bIdx []uint32, bVal []float32) float32 {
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
		return normSqNEON(bVal)
	}
	if nb == 0 {
		return normSqNEON(aVal)
	}
	if aIdx[na-1] < bIdx[0] || bIdx[nb-1] < aIdx[0] {
		return float32(float64(normSqNEON(aVal)) + float64(normSqNEON(bVal)))
	}

	acc := archsimd.BroadcastFloat32x4(0)
	var sum float64
	i, j := 0, 0
	for i < na && j < nb {
		if i+4 <= na && aIdx[i+3] < bIdx[j] {
			va := archsimd.LoadFloat32x4Array((*[4]float32)(aVal[i : i+4]))
			acc = va.MulAdd(va, acc)
			i += 4
			continue
		}
		if j+4 <= nb && bIdx[j+3] < aIdx[i] {
			vb := archsimd.LoadFloat32x4Array((*[4]float32)(bVal[j : j+4]))
			acc = vb.MulAdd(vb, acc)
			j += 4
			continue
		}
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
	sum += sumF32x4ToF64(acc)
	if i < na {
		sum += float64(normSqNEON(aVal[i:]))
	}
	if j < nb {
		sum += float64(normSqNEON(bVal[j:]))
	}
	return float32(sum)
}
