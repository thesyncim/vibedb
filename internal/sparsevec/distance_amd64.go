//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package sparsevec

import "simd/archsimd"

func init() {
	if !archsimd.X86.AVX2() || !archsimd.X86.FMA() {
		return
	}
	dotImpl = dotAVX2
	l2SqImpl = l2SqAVX2
	normSqImpl = normSqAVX2
	collectCandsImpl = collectWindowCandsAVX2
	chunkMaxes16Impl = chunkMaxes16AVX2
}

func chunkMaxes16AVX2(scores []float32, dst []float32) {
	chunks := len(scores) >> 4
	dst = dst[:chunks]
	var tmp [8]float32
	for c := 0; c < chunks; c++ {
		base := c << 4
		ps := (*[16]float32)(scores[base : base+16])
		v0 := archsimd.LoadFloat32x8Array((*[8]float32)(ps[0:8]))
		v1 := archsimd.LoadFloat32x8Array((*[8]float32)(ps[8:16]))
		v0.Max(v1).StoreArray(&tmp)
		m := tmp[0]
		if tmp[1] > m {
			m = tmp[1]
		}
		if tmp[2] > m {
			m = tmp[2]
		}
		if tmp[3] > m {
			m = tmp[3]
		}
		if tmp[4] > m {
			m = tmp[4]
		}
		if tmp[5] > m {
			m = tmp[5]
		}
		if tmp[6] > m {
			m = tmp[6]
		}
		if tmp[7] > m {
			m = tmp[7]
		}
		dst[c] = m
	}
	archsimd.ClearAVXUpperBits()
}

// collectWindowCandsAVX2 scans 16 float32 window accumulators per iteration via
// AVX2 VCMPPS + VMOVMSKPS, skipping 16-doc chunks whose max <= cutoff while
// zeroing non-zero chunks in-place for the next window.
func collectWindowCandsAVX2(scores []float32, cutoff float32, dst []windowCand) []windowCand {
	n := len(scores)
	zero := archsimd.BroadcastFloat32x8(0)
	vCut := archsimd.BroadcastFloat32x8(cutoff)
	i := 0
	for ; i+16 <= n; i += 16 {
		ps := (*[16]float32)(scores[i : i+16])
		v0 := archsimd.LoadFloat32x8Array((*[8]float32)(ps[0:8]))
		v1 := archsimd.LoadFloat32x8Array((*[8]float32)(ps[8:16]))
		nz := v0.Greater(zero).ToBits() | v1.Greater(zero).ToBits()
		if nz != 0 {
			hit := v0.Greater(vCut).ToBits() | v1.Greater(vCut).ToBits()
			if hit != 0 {
				for k := i; k < i+16; k++ {
					if s := scores[k]; s > cutoff {
						dst = append(dst, windowCand{off: uint32(k), score: s})
					}
				}
			}
			zero.StoreArray((*[8]float32)(ps[0:8]))
			zero.StoreArray((*[8]float32)(ps[8:16]))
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
	archsimd.ClearAVXUpperBits()
	return dst
}

func sumF32x8ToF64(v archsimd.Float32x8) float64 {
	var tmp [8]float32
	v.StoreArray(&tmp)
	return (float64(tmp[0]) + float64(tmp[1]) + float64(tmp[2]) + float64(tmp[3])) +
		(float64(tmp[4]) + float64(tmp[5]) + float64(tmp[6]) + float64(tmp[7]))
}

func normSqAVX2(vals []float32) float32 {
	n := len(vals)
	if n < 8 {
		return normSqScalar(vals)
	}
	acc0 := archsimd.BroadcastFloat32x8(0)
	acc1 := archsimd.BroadcastFloat32x8(0)
	acc2 := archsimd.BroadcastFloat32x8(0)
	acc3 := archsimd.BroadcastFloat32x8(0)
	i := 0
	vals = vals[:n]
	for ; i+32 <= n; i += 32 {
		pv := (*[32]float32)(vals[i : i+32])
		v0 := archsimd.LoadFloat32x8Array((*[8]float32)(pv[0:8]))
		v1 := archsimd.LoadFloat32x8Array((*[8]float32)(pv[8:16]))
		v2 := archsimd.LoadFloat32x8Array((*[8]float32)(pv[16:24]))
		v3 := archsimd.LoadFloat32x8Array((*[8]float32)(pv[24:32]))
		acc0 = v0.MulAdd(v0, acc0)
		acc1 = v1.MulAdd(v1, acc1)
		acc2 = v2.MulAdd(v2, acc2)
		acc3 = v3.MulAdd(v3, acc3)
	}
	for ; i+8 <= n; i += 8 {
		v := archsimd.LoadFloat32x8Array((*[8]float32)(vals[i : i+8]))
		acc0 = v.MulAdd(v, acc0)
	}
	sum := sumF32x8ToF64(acc0.Add(acc1).Add(acc2.Add(acc3)))
	for ; i < n; i++ {
		v := float64(vals[i])
		sum += v * v
	}
	archsimd.ClearAVXUpperBits()
	return float32(sum)
}

// dotAVX2 computes sparse inner product via 4x8 branchless AVX2+FMA block
// intersection (4 A indices broadcast against 8 B indices via VPCMPEQD + masked
// select + VFMADD231PS).
func dotAVX2(aIdx []uint32, aVal []float32, bIdx []uint32, bVal []float32) float32 {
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
	if na < 4 || nb < 8 {
		return dotScalar(aIdx, aVal, bIdx, bVal)
	}
	if na*8 < nb {
		return dotGallop(aIdx, aVal, bIdx, bVal)
	}
	if nb*8 < na {
		return dotGallop(bIdx, bVal, aIdx, aVal)
	}

	acc := archsimd.BroadcastFloat32x8(0)
	i, j := 0, 0
	na4 := na - 3
	nb8 := nb - 7

	for i < na4 && j < nb8 {
		bFirst := bIdx[j]
		for aIdx[i+3] < bFirst {
			i += 4
			if i >= na4 {
				goto tail
			}
		}
		aFirst := aIdx[i]
		if bIdx[j+7] < aFirst {
			j += 8
			for j < nb8 && bIdx[j+7] < aFirst {
				j += 8
			}
			continue
		}
		aLast := aIdx[i+3]
		bLast := bIdx[j+7]

		vb := archsimd.LoadUint32x8Array((*[8]uint32)(bIdx[j : j+8]))

		m0 := archsimd.BroadcastUint32x8(aFirst).Equal(vb)
		m1 := archsimd.BroadcastUint32x8(aIdx[i+1]).Equal(vb)
		m2 := archsimd.BroadcastUint32x8(aIdx[i+2]).Equal(vb)
		m3 := archsimd.BroadcastUint32x8(aLast).Equal(vb)

		if m0.Or(m1).Or(m2.Or(m3)).ToBits() != 0 {
			_ = aVal[i+3]
			vbf := archsimd.LoadFloat32x8Array((*[8]float32)(bVal[j : j+8]))
			p0 := archsimd.BroadcastFloat32x8(aVal[i]).Masked(m0)
			p1 := archsimd.BroadcastFloat32x8(aVal[i+1]).Masked(m1)
			p2 := archsimd.BroadcastFloat32x8(aVal[i+2]).Masked(m2)
			p3 := archsimd.BroadcastFloat32x8(aVal[i+3]).Masked(m3)

			matchedA := p0.Add(p1).Add(p2.Add(p3))
			acc = matchedA.MulAdd(vbf, acc)
		}

		if aLast <= bLast {
			i += 4
		}
		if bLast <= aLast {
			j += 8
		}
	}

tail:
	sum := sumF32x8ToF64(acc)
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
	archsimd.ClearAVXUpperBits()
	return float32(sum)
}

func l2SqAVX2(aIdx []uint32, aVal []float32, bIdx []uint32, bVal []float32) float32 {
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
		return normSqAVX2(bVal)
	}
	if nb == 0 {
		return normSqAVX2(aVal)
	}
	if aIdx[na-1] < bIdx[0] || bIdx[nb-1] < aIdx[0] {
		return float32(float64(normSqAVX2(aVal)) + float64(normSqAVX2(bVal)))
	}

	acc := archsimd.BroadcastFloat32x8(0)
	var sum float64
	i, j := 0, 0
	for i < na && j < nb {
		if i+8 <= na && aIdx[i+7] < bIdx[j] {
			va := archsimd.LoadFloat32x8Array((*[8]float32)(aVal[i : i+8]))
			acc = va.MulAdd(va, acc)
			i += 8
			continue
		}
		if j+8 <= nb && bIdx[j+7] < aIdx[i] {
			vb := archsimd.LoadFloat32x8Array((*[8]float32)(bVal[j : j+8]))
			acc = vb.MulAdd(vb, acc)
			j += 8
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
	sum += sumF32x8ToF64(acc)
	if i < na {
		sum += float64(normSqAVX2(aVal[i:]))
	}
	if j < nb {
		sum += float64(normSqAVX2(bVal[j:]))
	}
	archsimd.ClearAVXUpperBits()
	return float32(sum)
}
