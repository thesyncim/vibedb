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
	if chunks == 0 {
		return
	}
	dst = dst[:chunks]
	_ = scores[(chunks<<4)-1]
	c := 0
	for ; c+2 <= chunks; c += 2 {
		base := c << 4
		p0 := (*[16]float32)(scores[base : base+16])
		p1 := (*[16]float32)(scores[base+16 : base+32])
		a0 := archsimd.LoadFloat32x4Array((*[4]float32)(p0[0:4]))
		a1 := archsimd.LoadFloat32x4Array((*[4]float32)(p0[4:8]))
		a2 := archsimd.LoadFloat32x4Array((*[4]float32)(p0[8:12]))
		a3 := archsimd.LoadFloat32x4Array((*[4]float32)(p0[12:16]))
		b0 := archsimd.LoadFloat32x4Array((*[4]float32)(p1[0:4]))
		b1 := archsimd.LoadFloat32x4Array((*[4]float32)(p1[4:8]))
		b2 := archsimd.LoadFloat32x4Array((*[4]float32)(p1[8:12]))
		b3 := archsimd.LoadFloat32x4Array((*[4]float32)(p1[12:16]))
		dst[c] = a0.Max(a1).Max(a2.Max(a3)).ReduceMax()
		dst[c+1] = b0.Max(b1).Max(b2.Max(b3)).ReduceMax()
	}
	for ; c < chunks; c++ {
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
		allZero := v0.Equal(zero).And(v1.Equal(zero)).And(v2.Equal(zero).And(v3.Equal(zero))).ToInt32x4().ReduceMax() != 0
		if !allZero {
			m01 := v0.Max(v1)
			m23 := v2.Max(v3)
			if m01.Max(m23).ReduceMax() > cutoff {
				if m01.ReduceMax() > cutoff {
					if v0.ReduceMax() > cutoff {
						for k := 0; k < 4; k++ {
							if s := ps[k]; s > cutoff {
								dst = append(dst, windowCand{off: uint32(i + k), score: s})
							}
						}
					}
					if v1.ReduceMax() > cutoff {
						for k := 4; k < 8; k++ {
							if s := ps[k]; s > cutoff {
								dst = append(dst, windowCand{off: uint32(i + k), score: s})
							}
						}
					}
				}
				if m23.ReduceMax() > cutoff {
					if v2.ReduceMax() > cutoff {
						for k := 8; k < 12; k++ {
							if s := ps[k]; s > cutoff {
								dst = append(dst, windowCand{off: uint32(i + k), score: s})
							}
						}
					}
					if v3.ReduceMax() > cutoff {
						for k := 12; k < 16; k++ {
							if s := ps[k]; s > cutoff {
								dst = append(dst, windowCand{off: uint32(i + k), score: s})
							}
						}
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
		aLast := aIdx[i+3]
		bLast := bIdx[j+3]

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

tail:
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
// using 4x4 NEON block intersection to square unmatched blocks via FMLA and
// merging only matching blocks directly via (a - b)^2.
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

	accA := archsimd.BroadcastFloat32x4(0)
	accB := archsimd.BroadcastFloat32x4(0)
	var sum float64
	i, j := 0, 0
	na4 := na - 3
	nb4 := nb - 3
	for i < na4 && j < nb4 {
		bFirst := bIdx[j]
		for aIdx[i+3] < bFirst {
			va := archsimd.LoadFloat32x4Array((*[4]float32)(aVal[i : i+4]))
			accA = va.MulAdd(va, accA)
			i += 4
			if i >= na4 {
				goto tail
			}
		}
		aFirst := aIdx[i]
		if bIdx[j+3] < aFirst {
			for j < nb4 && bIdx[j+3] < aFirst {
				vb := archsimd.LoadFloat32x4Array((*[4]float32)(bVal[j : j+4]))
				accB = vb.MulAdd(vb, accB)
				j += 4
			}
			continue
		}
		aLast := aIdx[i+3]
		bLast := bIdx[j+3]
		vb := archsimd.LoadUint32x4Array((*[4]uint32)(bIdx[j : j+4]))
		m0 := archsimd.BroadcastUint32x4(aFirst).Equal(vb)
		m1 := archsimd.BroadcastUint32x4(aIdx[i+1]).Equal(vb)
		m2 := archsimd.BroadcastUint32x4(aIdx[i+2]).Equal(vb)
		m3 := archsimd.BroadcastUint32x4(aLast).Equal(vb)
		if m0.Or(m1).Or(m2.Or(m3)).ToInt32x4().ReduceMin() == 0 {
			// No index in [i..i+3] matches any index in [j..j+3]. Because both
			// slices are strictly ascending, aLast != bLast and the smaller block
			// is strictly disjoint from all remaining elements of the other slice.
			if aLast < bLast {
				va := archsimd.LoadFloat32x4Array((*[4]float32)(aVal[i : i+4]))
				accA = va.MulAdd(va, accA)
				i += 4
			} else {
				vbf := archsimd.LoadFloat32x4Array((*[4]float32)(bVal[j : j+4]))
				accB = vbf.MulAdd(vbf, accB)
				j += 4
			}
			continue
		}
		// Compute exact zero-cancellation L2Sq for all indices <= lim = min(aLast, bLast)
		// using NEON masks: matched lanes accumulate (a - b)^2 directly, unmatched
		// lanes accumulate a^2 or b^2. Elements > lim stay for the next block.
		lim := aLast
		if bLast < lim {
			lim = bLast
		}
		_ = aVal[i+3]
		vbf := archsimd.LoadFloat32x4Array((*[4]float32)(bVal[j : j+4]))
		p0 := archsimd.BroadcastFloat32x4(aVal[i]).Masked(m0)
		p1 := archsimd.BroadcastFloat32x4(aVal[i+1]).Masked(m1)
		p2 := archsimd.BroadcastFloat32x4(aVal[i+2]).Masked(m2)
		p3 := archsimd.BroadcastFloat32x4(aVal[i+3]).Masked(m3)
		bMatch := m0.Or(m1).Or(m2.Or(m3))
		diff := p0.Add(p1).Add(p2.Add(p3)).Sub(vbf).Masked(bMatch)
		accA = diff.MulAdd(diff, accA)

		bOnly := vb.LessEqual(archsimd.BroadcastUint32x4(lim)).And(bMatch.Not())
		vbOnly := vbf.Masked(bOnly)
		accB = vbOnly.MulAdd(vbOnly, accB)

		if aFirst <= lim && m0.ToInt32x4().ReduceMin() == 0 {
			v := float64(aVal[i])
			sum += v * v
		}
		if aIdx[i+1] <= lim && m1.ToInt32x4().ReduceMin() == 0 {
			v := float64(aVal[i+1])
			sum += v * v
		}
		if aIdx[i+2] <= lim && m2.ToInt32x4().ReduceMin() == 0 {
			v := float64(aVal[i+2])
			sum += v * v
		}
		if aLast <= lim && m3.ToInt32x4().ReduceMin() == 0 {
			v := float64(aVal[i+3])
			sum += v * v
		}

		if aLast <= bLast {
			i += 4
		} else {
			for i < na && aIdx[i] <= lim {
				i++
			}
		}
		if bLast <= aLast {
			j += 4
		} else {
			for j < nb && bIdx[j] <= lim {
				j++
			}
		}
	}

tail:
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
	sum += sumF32x4ToF64(accA.Add(accB))
	if i < na {
		sum += float64(normSqNEON(aVal[i:]))
	}
	if j < nb {
		sum += float64(normSqNEON(bVal[j:]))
	}
	return float32(sum)
}
