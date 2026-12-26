//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package trgm

import (
	"math/bits"
	"simd/archsimd"
)

var (
	avx2CompressLUT [256][8]uint32
	avx2Popcnt8     [256]uint8
	avx2Ramp0123    = [4]uint32{0, 1, 2, 3}
	avx2FirstOnes   = [4]uint32{0, 1, 1, 1}
)

func init() {
	if !archsimd.X86.AVX2() {
		return
	}
	for m := 0; m < 256; m++ {
		out := 0
		for lane := 0; lane < 8; lane++ {
			if (m>>lane)&1 != 0 {
				avx2CompressLUT[m][out] = uint32(lane)
				out++
			}
		}
		avx2Popcnt8[m] = uint8(out)
	}

	intersectCountImpl = intersectSortedUint32CountAVX2
	intersectIntoImpl = intersectSortedUint32IntoAVX2
	intersectIntoAppendImpl = intersectSortedUint32AppendAVX2
	encodeBP128Impl = encodeBP128BlockAVX2
	decodeBP128Impl = decodeBP128BlockAVX2
}

func intersectSortedUint32CountAVX2(a, b []uint32) int {
	na, nb := len(a), len(b)
	if nb >= 64 && na*8 <= nb {
		return intersectCountGallopAVX2(a, b)
	}
	if na < 8 || nb < 8 {
		return intersectSortedUint32CountScalar(a, b)
	}

	count := 0
	i, j := 0, 0
	for i+8 <= na && j+8 <= nb {
		aMax := a[i+7]
		if aMax < b[j] {
			i += 8
			continue
		}
		bMax := b[j+7]
		if bMax < a[i] {
			j += 8
			continue
		}

		va := archsimd.LoadUint32x8(a[i : i+8])
		vb := archsimd.LoadUint32x8(b[j : j+8])

		// Rotate vb within each 128-bit half (VPSHUFD).
		vb1 := vb.PermuteScalarsGrouped(1, 2, 3, 0)
		vb2 := vb.PermuteScalarsGrouped(2, 3, 0, 1)
		vb3 := vb.PermuteScalarsGrouped(3, 0, 1, 2)
		m := va.Equal(vb).Or(va.Equal(vb1)).Or(va.Equal(vb2)).Or(va.Equal(vb3))

		// Swap the two 128-bit halves of vb (VPERM2I128) and check the remaining 4 rotations.
		vbSwap := vb.ConcatPermute128Scalars(1, 0, vb)
		vs1 := vbSwap.PermuteScalarsGrouped(1, 2, 3, 0)
		vs2 := vbSwap.PermuteScalarsGrouped(2, 3, 0, 1)
		vs3 := vbSwap.PermuteScalarsGrouped(3, 0, 1, 2)
		m = m.Or(va.Equal(vbSwap)).Or(va.Equal(vs1)).Or(va.Equal(vs2)).Or(va.Equal(vs3))

		count += bits.OnesCount8(m.ToBits())

		if aMax < bMax {
			i += 8
		} else if bMax < aMax {
			j += 8
		} else {
			i += 8
			j += 8
		}
	}

	if i < na && j < nb {
		count += intersectSortedUint32CountScalar(a[i:], b[j:])
	}
	archsimd.ClearAVXUpperBits()
	return count
}

func intersectCountGallopAVX2(a, b []uint32) int {
	count := 0
	j := 0
	nb := len(b)

	for i := 0; i < len(a); i++ {
		target := a[i]
		if j >= nb {
			break
		}
		if b[j] > target {
			continue
		}
		if b[j] == target {
			count++
			j++
			continue
		}
		prev := j
		step := 8
		cur := j + step
		for cur < nb && b[cur] < target {
			prev = cur
			step <<= 1
			cur += step
		}
		hi := cur + 1
		if hi > nb {
			hi = nb
		}
		lo := prev + 1
		for hi-lo > 32 {
			mid := int(uint(lo+hi) >> 1)
			if b[mid] < target {
				lo = mid + 1
			} else {
				hi = mid + 1
			}
		}
		vx := archsimd.BroadcastUint32x8(target)
		matched := false
		for lo+8 <= hi {
			if b[lo+7] < target {
				lo += 8
				continue
			}
			bm := vx.Equal(archsimd.LoadUint32x8(b[lo : lo+8])).ToBits()
			if bm != 0 {
				count++
				j = lo + bits.TrailingZeros8(bm) + 1
			} else {
				j = lo
			}
			matched = true
			break
		}
		if !matched {
			for lo < hi && b[lo] < target {
				lo++
			}
			if lo < hi && b[lo] == target {
				count++
				j = lo + 1
			} else {
				j = lo
			}
		}
	}
	archsimd.ClearAVXUpperBits()
	return count
}

func intersectSortedUint32IntoAVX2(dst, a, b []uint32) []uint32 {
	return intersectSortedUint32AppendAVX2(dst[:0], a, b)
}

func intersectSortedUint32AppendAVX2(dst, a, b []uint32) []uint32 {
	na, nb := len(a), len(b)
	if nb >= 64 && na*8 <= nb {
		return intersectAppendGallopAVX2(dst, a, b)
	}
	if na < 8 || nb < 8 {
		return intersectSortedUint32AppendScalar(dst, a, b)
	}

	i, j := 0, 0
	for i+8 <= na && j+8 <= nb {
		aMax := a[i+7]
		if aMax < b[j] {
			i += 8
			continue
		}
		bMax := b[j+7]
		if bMax < a[i] {
			j += 8
			continue
		}

		va := archsimd.LoadUint32x8(a[i : i+8])
		vb := archsimd.LoadUint32x8(b[j : j+8])

		vb1 := vb.PermuteScalarsGrouped(1, 2, 3, 0)
		vb2 := vb.PermuteScalarsGrouped(2, 3, 0, 1)
		vb3 := vb.PermuteScalarsGrouped(3, 0, 1, 2)
		m := va.Equal(vb).Or(va.Equal(vb1)).Or(va.Equal(vb2)).Or(va.Equal(vb3))

		vbSwap := vb.ConcatPermute128Scalars(1, 0, vb)
		vs1 := vbSwap.PermuteScalarsGrouped(1, 2, 3, 0)
		vs2 := vbSwap.PermuteScalarsGrouped(2, 3, 0, 1)
		vs3 := vbSwap.PermuteScalarsGrouped(3, 0, 1, 2)
		m = m.Or(va.Equal(vbSwap)).Or(va.Equal(vs1)).Or(va.Equal(vs2)).Or(va.Equal(vs3))

		bm := m.ToBits()
		if bm != 0 {
			idx := archsimd.LoadUint32x8Array(&avx2CompressLUT[bm])
			packed := va.Permute(idx)
			nMatch := int(avx2Popcnt8[bm])
			if len(dst)+8 <= cap(dst) {
				start := len(dst)
				packed.Store(dst[start : start+8])
				dst = dst[:start+nMatch]
			} else {
				var tmp [8]uint32
				packed.StoreArray(&tmp)
				dst = append(dst, tmp[:nMatch]...)
			}
		}

		if aMax < bMax {
			i += 8
		} else if bMax < aMax {
			j += 8
		} else {
			i += 8
			j += 8
		}
	}

	if i < na && j < nb {
		dst = intersectSortedUint32AppendScalar(dst, a[i:], b[j:])
	}
	archsimd.ClearAVXUpperBits()
	return dst
}

func intersectAppendGallopAVX2(dst, a, b []uint32) []uint32 {
	j := 0
	nb := len(b)

	for i := 0; i < len(a); i++ {
		target := a[i]
		if j >= nb {
			break
		}
		if b[j] > target {
			continue
		}
		if b[j] == target {
			dst = append(dst, target)
			j++
			continue
		}
		prev := j
		step := 8
		cur := j + step
		for cur < nb && b[cur] < target {
			prev = cur
			step <<= 1
			cur += step
		}
		hi := cur + 1
		if hi > nb {
			hi = nb
		}
		lo := prev + 1
		for hi-lo > 32 {
			mid := int(uint(lo+hi) >> 1)
			if b[mid] < target {
				lo = mid + 1
			} else {
				hi = mid + 1
			}
		}
		vx := archsimd.BroadcastUint32x8(target)
		matched := false
		for lo+8 <= hi {
			if b[lo+7] < target {
				lo += 8
				continue
			}
			bm := vx.Equal(archsimd.LoadUint32x8(b[lo : lo+8])).ToBits()
			if bm != 0 {
				dst = append(dst, target)
				j = lo + bits.TrailingZeros8(bm) + 1
			} else {
				j = lo
			}
			matched = true
			break
		}
		if !matched {
			for lo < hi && b[lo] < target {
				lo++
			}
			if lo < hi && b[lo] == target {
				dst = append(dst, target)
				j = lo + 1
			} else {
				j = lo
			}
		}
	}
	archsimd.ClearAVXUpperBits()
	return dst
}

// encodeBP128BlockAVX2 compresses 128 sorted uint32 slots into 4-lane vertical BP128
// format using AVX/AVX2 vectorized delta subtraction and bit-packing.
func encodeBP128BlockAVX2(dst []byte, slots *[BP128BlockSize]uint32) (uint8, []byte) {
	var deltas [BP128BlockSize]uint32
	ones := archsimd.BroadcastUint32x4(1)
	orVec := archsimd.BroadcastUint32x4(0)

	v0 := archsimd.LoadUint32x4(slots[0:4])
	v0Bytes := v0.ReshapeToUint8s()
	prev0 := v0Bytes.ConcatShiftBytesRight(v0Bytes, 12).ReshapeToUint32s()
	d0 := v0.Sub(prev0).Sub(ones).SetElem(0, 0)
	d0.Store(deltas[0:4])
	orVec = orVec.Or(d0)
	prevVecBytes := v0Bytes

	for t := 1; t < 32; t++ {
		base := t * 4
		v := archsimd.LoadUint32x4(slots[base : base+4])
		vBytes := v.ReshapeToUint8s()
		prevV := vBytes.ConcatShiftBytesRight(prevVecBytes, 12).ReshapeToUint32s()
		d := v.Sub(prevV).Sub(ones)
		d.Store(deltas[base : base+4])
		orVec = orVec.Or(d)
		prevVecBytes = vBytes
	}

	orAll := orVec.GetElem(0) | orVec.GetElem(1) | orVec.GetElem(2) | orVec.GetElem(3)
	bw := uint8(bits.Len32(orAll))
	if bw == 0 {
		return 0, dst[:0]
	}

	outBytes := int(bw) * 16
	if cap(dst) < outBytes {
		dst = make([]byte, outBytes)
	} else {
		dst = dst[:outBytes]
	}

	if bw == 32 {
		for t := 0; t < 32; t++ {
			archsimd.LoadUint32x4(deltas[t*4 : t*4+4]).ReshapeToUint8s().Store(dst[t*16 : t*16+16])
		}
		return 32, dst
	}

	b := uint64(bw)
	cur := archsimd.BroadcastUint32x4(0)
	wIdx := 0
	bitPos := uint64(0)

	for t := 0; t < 32; t++ {
		d := archsimd.LoadUint32x4(deltas[t*4 : t*4+4])
		if bitPos == 0 {
			cur = d
			bitPos = b
		} else if bitPos+b < 32 {
			cur = cur.Or(d.ShiftAllLeft(bitPos))
			bitPos += b
		} else if bitPos+b == 32 {
			cur = cur.Or(d.ShiftAllLeft(bitPos))
			cur.ReshapeToUint8s().Store(dst[wIdx*16 : wIdx*16+16])
			wIdx++
			cur = archsimd.BroadcastUint32x4(0)
			bitPos = 0
		} else {
			cur = cur.Or(d.ShiftAllLeft(bitPos))
			cur.ReshapeToUint8s().Store(dst[wIdx*16 : wIdx*16+16])
			wIdx++
			rem := 32 - bitPos
			cur = d.ShiftAllRight(rem)
			bitPos = b - rem
		}
	}
	if bitPos != 0 {
		cur.ReshapeToUint8s().Store(dst[wIdx*16 : wIdx*16+16])
	}
	return bw, dst
}

// decodeBP128BlockAVX2 decompresses 128 uint32 slots from 4-lane vertical BP128 format
// using fused AVX/AVX2 bit-unpacking, Hillis-Steele SIMD prefix sum (VPALIGNR), and
// single-cycle in-register lane-3 carry broadcast (VPSHUFD $0xFF).
func decodeBP128BlockAVX2(dst *[BP128BlockSize]uint32, src []byte, firstSlot uint32, bitWidth uint8) {
	if bitWidth == 0 {
		base := archsimd.BroadcastUint32x4(firstSlot).Add(archsimd.LoadUint32x4Array(&avx2Ramp0123))
		step := archsimd.BroadcastUint32x4(4)
		for t := 0; t < 32; t++ {
			base.Store(dst[t*4 : t*4+4])
			base = base.Add(step)
		}
		return
	}

	zeroBytes := archsimd.BroadcastUint8x16(0)
	ones := archsimd.BroadcastUint32x4(1)
	firstAdd := archsimd.LoadUint32x4Array(&avx2FirstOnes)
	carry := archsimd.BroadcastUint32x4(firstSlot)

	prefixStore := func(v archsimd.Uint32x4, outOff int, isFirst bool) {
		if isFirst {
			v = v.Add(firstAdd)
		} else {
			v = v.Add(ones)
		}
		v = v.Add(v.ReshapeToUint8s().ConcatShiftBytesRight(zeroBytes, 12).ReshapeToUint32s())
		v = v.Add(v.ReshapeToUint8s().ConcatShiftBytesRight(zeroBytes, 8).ReshapeToUint32s())
		v = v.Add(carry)
		v.Store(dst[outOff : outOff+4])
		carry = v.PermuteScalars(3, 3, 3, 3)
	}

	switch bitWidth {
	case 1:
		w := archsimd.LoadUint8x16(src[0:16]).ReshapeToUint32s()
		mask := archsimd.BroadcastUint32x4(1)
		prefixStore(w.And(mask), 0, true)
		for t := 1; t < 32; t++ {
			w = w.ShiftAllRight(1)
			prefixStore(w.And(mask), t*4, false)
		}
		return

	case 2:
		mask := archsimd.BroadcastUint32x4(3)
		for wi := 0; wi < 2; wi++ {
			w := archsimd.LoadUint8x16(src[wi*16 : wi*16+16]).ReshapeToUint32s()
			base := wi * 64
			prefixStore(w.And(mask), base, wi == 0)
			for k := 1; k < 16; k++ {
				w = w.ShiftAllRight(2)
				prefixStore(w.And(mask), base+k*4, false)
			}
		}
		return

	case 4:
		mask := archsimd.BroadcastUint32x4(15)
		for wi := 0; wi < 4; wi++ {
			w := archsimd.LoadUint8x16(src[wi*16 : wi*16+16]).ReshapeToUint32s()
			base := wi * 32
			prefixStore(w.And(mask), base, wi == 0)
			prefixStore(w.ShiftAllRight(4).And(mask), base+4, false)
			prefixStore(w.ShiftAllRight(8).And(mask), base+8, false)
			prefixStore(w.ShiftAllRight(12).And(mask), base+12, false)
			prefixStore(w.ShiftAllRight(16).And(mask), base+16, false)
			prefixStore(w.ShiftAllRight(20).And(mask), base+20, false)
			prefixStore(w.ShiftAllRight(24).And(mask), base+24, false)
			prefixStore(w.ShiftAllRight(28), base+28, false)
		}
		return

	case 5:
		mask := archsimd.BroadcastUint32x4(31)
		w0 := archsimd.LoadUint8x16(src[0:16]).ReshapeToUint32s()
		w1 := archsimd.LoadUint8x16(src[16:32]).ReshapeToUint32s()
		w2 := archsimd.LoadUint8x16(src[32:48]).ReshapeToUint32s()
		w3 := archsimd.LoadUint8x16(src[48:64]).ReshapeToUint32s()
		w4 := archsimd.LoadUint8x16(src[64:80]).ReshapeToUint32s()
		prefixStore(w0.And(mask), 0, true)
		prefixStore(w0.ShiftAllRight(5).And(mask), 4, false)
		prefixStore(w0.ShiftAllRight(10).And(mask), 8, false)
		prefixStore(w0.ShiftAllRight(15).And(mask), 12, false)
		prefixStore(w0.ShiftAllRight(20).And(mask), 16, false)
		prefixStore(w0.ShiftAllRight(25).And(mask), 20, false)
		prefixStore(w0.ShiftAllRight(30).Or(w1.ShiftAllLeft(2)).And(mask), 24, false)
		prefixStore(w1.ShiftAllRight(3).And(mask), 28, false)
		prefixStore(w1.ShiftAllRight(8).And(mask), 32, false)
		prefixStore(w1.ShiftAllRight(13).And(mask), 36, false)
		prefixStore(w1.ShiftAllRight(18).And(mask), 40, false)
		prefixStore(w1.ShiftAllRight(23).And(mask), 44, false)
		prefixStore(w1.ShiftAllRight(28).Or(w2.ShiftAllLeft(4)).And(mask), 48, false)
		prefixStore(w2.ShiftAllRight(1).And(mask), 52, false)
		prefixStore(w2.ShiftAllRight(6).And(mask), 56, false)
		prefixStore(w2.ShiftAllRight(11).And(mask), 60, false)
		prefixStore(w2.ShiftAllRight(16).And(mask), 64, false)
		prefixStore(w2.ShiftAllRight(21).And(mask), 68, false)
		prefixStore(w2.ShiftAllRight(26).And(mask), 72, false)
		prefixStore(w2.ShiftAllRight(31).Or(w3.ShiftAllLeft(1)).And(mask), 76, false)
		prefixStore(w3.ShiftAllRight(4).And(mask), 80, false)
		prefixStore(w3.ShiftAllRight(9).And(mask), 84, false)
		prefixStore(w3.ShiftAllRight(14).And(mask), 88, false)
		prefixStore(w3.ShiftAllRight(19).And(mask), 92, false)
		prefixStore(w3.ShiftAllRight(24).And(mask), 96, false)
		prefixStore(w3.ShiftAllRight(29).Or(w4.ShiftAllLeft(3)).And(mask), 100, false)
		prefixStore(w4.ShiftAllRight(2).And(mask), 104, false)
		prefixStore(w4.ShiftAllRight(7).And(mask), 108, false)
		prefixStore(w4.ShiftAllRight(12).And(mask), 112, false)
		prefixStore(w4.ShiftAllRight(17).And(mask), 116, false)
		prefixStore(w4.ShiftAllRight(22).And(mask), 120, false)
		prefixStore(w4.ShiftAllRight(27), 124, false)
		return

	case 6:
		mask := archsimd.BroadcastUint32x4(63)
		for g := 0; g < 2; g++ {
			off := g * 48
			w0 := archsimd.LoadUint8x16(src[off : off+16]).ReshapeToUint32s()
			w1 := archsimd.LoadUint8x16(src[off+16 : off+32]).ReshapeToUint32s()
			w2 := archsimd.LoadUint8x16(src[off+32 : off+48]).ReshapeToUint32s()
			base := g * 64
			prefixStore(w0.And(mask), base, g == 0)
			prefixStore(w0.ShiftAllRight(6).And(mask), base+4, false)
			prefixStore(w0.ShiftAllRight(12).And(mask), base+8, false)
			prefixStore(w0.ShiftAllRight(18).And(mask), base+12, false)
			prefixStore(w0.ShiftAllRight(24).And(mask), base+16, false)
			prefixStore(w0.ShiftAllRight(30).Or(w1.ShiftAllLeft(2)).And(mask), base+20, false)
			prefixStore(w1.ShiftAllRight(4).And(mask), base+24, false)
			prefixStore(w1.ShiftAllRight(10).And(mask), base+28, false)
			prefixStore(w1.ShiftAllRight(16).And(mask), base+32, false)
			prefixStore(w1.ShiftAllRight(22).And(mask), base+36, false)
			prefixStore(w1.ShiftAllRight(28).Or(w2.ShiftAllLeft(4)).And(mask), base+40, false)
			prefixStore(w2.ShiftAllRight(2).And(mask), base+44, false)
			prefixStore(w2.ShiftAllRight(8).And(mask), base+48, false)
			prefixStore(w2.ShiftAllRight(14).And(mask), base+52, false)
			prefixStore(w2.ShiftAllRight(20).And(mask), base+56, false)
			prefixStore(w2.ShiftAllRight(26), base+60, false)
		}
		return

	case 7:
		mask := archsimd.BroadcastUint32x4(127)
		w0 := archsimd.LoadUint8x16(src[0:16]).ReshapeToUint32s()
		w1 := archsimd.LoadUint8x16(src[16:32]).ReshapeToUint32s()
		w2 := archsimd.LoadUint8x16(src[32:48]).ReshapeToUint32s()
		w3 := archsimd.LoadUint8x16(src[48:64]).ReshapeToUint32s()
		w4 := archsimd.LoadUint8x16(src[64:80]).ReshapeToUint32s()
		w5 := archsimd.LoadUint8x16(src[80:96]).ReshapeToUint32s()
		w6 := archsimd.LoadUint8x16(src[96:112]).ReshapeToUint32s()
		prefixStore(w0.And(mask), 0, true)
		prefixStore(w0.ShiftAllRight(7).And(mask), 4, false)
		prefixStore(w0.ShiftAllRight(14).And(mask), 8, false)
		prefixStore(w0.ShiftAllRight(21).And(mask), 12, false)
		prefixStore(w0.ShiftAllRight(28).Or(w1.ShiftAllLeft(4)).And(mask), 16, false)
		prefixStore(w1.ShiftAllRight(3).And(mask), 20, false)
		prefixStore(w1.ShiftAllRight(10).And(mask), 24, false)
		prefixStore(w1.ShiftAllRight(17).And(mask), 28, false)
		prefixStore(w1.ShiftAllRight(24).And(mask), 32, false)
		prefixStore(w1.ShiftAllRight(31).Or(w2.ShiftAllLeft(1)).And(mask), 36, false)
		prefixStore(w2.ShiftAllRight(6).And(mask), 40, false)
		prefixStore(w2.ShiftAllRight(13).And(mask), 44, false)
		prefixStore(w2.ShiftAllRight(20).And(mask), 48, false)
		prefixStore(w2.ShiftAllRight(27).Or(w3.ShiftAllLeft(5)).And(mask), 52, false)
		prefixStore(w3.ShiftAllRight(2).And(mask), 56, false)
		prefixStore(w3.ShiftAllRight(9).And(mask), 60, false)
		prefixStore(w3.ShiftAllRight(16).And(mask), 64, false)
		prefixStore(w3.ShiftAllRight(23).And(mask), 68, false)
		prefixStore(w3.ShiftAllRight(30).Or(w4.ShiftAllLeft(2)).And(mask), 72, false)
		prefixStore(w4.ShiftAllRight(5).And(mask), 76, false)
		prefixStore(w4.ShiftAllRight(12).And(mask), 80, false)
		prefixStore(w4.ShiftAllRight(19).And(mask), 84, false)
		prefixStore(w4.ShiftAllRight(26).Or(w5.ShiftAllLeft(6)).And(mask), 88, false)
		prefixStore(w5.ShiftAllRight(1).And(mask), 92, false)
		prefixStore(w5.ShiftAllRight(8).And(mask), 96, false)
		prefixStore(w5.ShiftAllRight(15).And(mask), 100, false)
		prefixStore(w5.ShiftAllRight(22).And(mask), 104, false)
		prefixStore(w5.ShiftAllRight(29).Or(w6.ShiftAllLeft(3)).And(mask), 108, false)
		prefixStore(w6.ShiftAllRight(4).And(mask), 112, false)
		prefixStore(w6.ShiftAllRight(11).And(mask), 116, false)
		prefixStore(w6.ShiftAllRight(18).And(mask), 120, false)
		prefixStore(w6.ShiftAllRight(25), 124, false)
		return

	case 8:
		mask := archsimd.BroadcastUint32x4(255)
		for wi := 0; wi < 8; wi++ {
			w := archsimd.LoadUint8x16(src[wi*16 : wi*16+16]).ReshapeToUint32s()
			base := wi * 16
			prefixStore(w.And(mask), base, wi == 0)
			prefixStore(w.ShiftAllRight(8).And(mask), base+4, false)
			prefixStore(w.ShiftAllRight(16).And(mask), base+8, false)
			prefixStore(w.ShiftAllRight(24), base+12, false)
		}
		return

	case 12:
		mask := archsimd.BroadcastUint32x4(4095)
		for g := 0; g < 4; g++ {
			off := g * 48
			w0 := archsimd.LoadUint8x16(src[off : off+16]).ReshapeToUint32s()
			w1 := archsimd.LoadUint8x16(src[off+16 : off+32]).ReshapeToUint32s()
			w2 := archsimd.LoadUint8x16(src[off+32 : off+48]).ReshapeToUint32s()
			base := g * 32
			prefixStore(w0.And(mask), base, g == 0)
			prefixStore(w0.ShiftAllRight(12).And(mask), base+4, false)
			prefixStore(w0.ShiftAllRight(24).Or(w1.ShiftAllLeft(8)).And(mask), base+8, false)
			prefixStore(w1.ShiftAllRight(4).And(mask), base+12, false)
			prefixStore(w1.ShiftAllRight(16).And(mask), base+16, false)
			prefixStore(w1.ShiftAllRight(28).Or(w2.ShiftAllLeft(4)).And(mask), base+20, false)
			prefixStore(w2.ShiftAllRight(8).And(mask), base+24, false)
			prefixStore(w2.ShiftAllRight(20), base+28, false)
		}
		return

	case 16:
		mask := archsimd.BroadcastUint32x4(0xFFFF)
		for wi := 0; wi < 16; wi++ {
			w := archsimd.LoadUint8x16(src[wi*16 : wi*16+16]).ReshapeToUint32s()
			base := wi * 8
			prefixStore(w.And(mask), base, wi == 0)
			prefixStore(w.ShiftAllRight(16), base+4, false)
		}
		return

	case 32:
		prefixStore(archsimd.LoadUint8x16(src[0:16]).ReshapeToUint32s(), 0, true)
		for t := 1; t < 32; t++ {
			prefixStore(archsimd.LoadUint8x16(src[t*16:t*16+16]).ReshapeToUint32s(), t*4, false)
		}
		return
	}

	b := uint64(bitWidth)
	mask := archsimd.BroadcastUint32x4((uint32(1) << bitWidth) - 1)
	cur := archsimd.LoadUint8x16(src[0:16]).ReshapeToUint32s()
	wIdx := 0
	bitPos := uint64(0)

	for t := 0; t < 32; t++ {
		var v archsimd.Uint32x4
		if bitPos == 0 {
			v = cur.And(mask)
			bitPos = b
		} else if bitPos+b <= 32 {
			v = cur.ShiftAllRight(bitPos).And(mask)
			bitPos += b
			if bitPos == 32 && t < 31 {
				wIdx++
				cur = archsimd.LoadUint8x16(src[wIdx*16 : wIdx*16+16]).ReshapeToUint32s()
				bitPos = 0
			}
		} else {
			lo := cur.ShiftAllRight(bitPos)
			rem := 32 - bitPos
			wIdx++
			cur = archsimd.LoadUint8x16(src[wIdx*16 : wIdx*16+16]).ReshapeToUint32s()
			v = lo.Or(cur.ShiftAllLeft(rem)).And(mask)
			bitPos = b - rem
		}
		prefixStore(v, t*4, t == 0)
	}
}
