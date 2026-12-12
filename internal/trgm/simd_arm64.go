//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package trgm

import (
	"math/bits"
	"simd/archsimd"
)

var (
	neonCompressLUT    [16][16]uint8
	neonPopcnt4        [16]uint8
	neonMaskBitsI32    = [4]int32{1, 2, 4, 8}
	neonRamp0123       = [4]uint32{0, 1, 2, 3}
	neonFirstOnes      = [4]uint32{0, 1, 1, 1}
	neonBroadcastLane3 = [16]uint8{12, 13, 14, 15, 12, 13, 14, 15, 12, 13, 14, 15, 12, 13, 14, 15}
)

func init() {
	for m := 0; m < 16; m++ {
		out := 0
		var cnt uint8
		for lane := 0; lane < 4; lane++ {
			if (m>>lane)&1 != 0 {
				base := uint8(lane * 4)
				neonCompressLUT[m][out] = base
				neonCompressLUT[m][out+1] = base + 1
				neonCompressLUT[m][out+2] = base + 2
				neonCompressLUT[m][out+3] = base + 3
				out += 4
				cnt++
			}
		}
		for ; out < 16; out++ {
			neonCompressLUT[m][out] = 0xFF
		}
		neonPopcnt4[m] = cnt
	}

	intersectCountImpl = intersectSortedUint32CountNEON
	intersectIntoImpl = intersectSortedUint32IntoNEON
	intersectIntoAppendImpl = intersectSortedUint32AppendNEON
	encodeBP128Impl = encodeBP128BlockNEON
	decodeBP128Impl = decodeBP128BlockNEON
}

func intersectSortedUint32CountNEON(a, b []uint32) int {
	na, nb := len(a), len(b)
	if nb >= 32 && na*8 <= nb {
		return intersectCountGallopNEON(a, b)
	}
	if na < 4 || nb < 4 {
		return intersectSortedUint32CountMergeScalar(a, b)
	}

	acc := archsimd.BroadcastInt32x4(0)
	i, j := 0, 0
	for i+4 <= na && j+4 <= nb {
		aMax := a[i+3]
		if aMax < b[j] {
			i += 4
			continue
		}
		bMax := b[j+3]
		if bMax < a[i] {
			j += 4
			continue
		}

		va := archsimd.LoadUint32x4(a[i : i+4])
		vb := archsimd.LoadUint32x4(b[j : j+4])
		vbBytes := vb.ReshapeToUint8s()
		vb1 := vbBytes.ConcatShiftBytesRight(vbBytes, 4).ReshapeToUint32s()
		vb2 := vbBytes.ConcatShiftBytesRight(vbBytes, 8).ReshapeToUint32s()
		vb3 := vbBytes.ConcatShiftBytesRight(vbBytes, 12).ReshapeToUint32s()

		m := va.Equal(vb).Or(va.Equal(vb1)).Or(va.Equal(vb2)).Or(va.Equal(vb3))
		// Matched lanes are -1 (0xFFFFFFFF); subtracting -1 adds +1 per match.
		acc = acc.Sub(m.ToInt32x4())

		if aMax < bMax {
			i += 4
		} else if bMax < aMax {
			j += 4
		} else {
			i += 4
			j += 4
		}
	}

	count := int(uint32(acc.ReduceSum()))
	if i < na && j < nb {
		count += intersectSortedUint32CountScalar(a[i:], b[j:])
	}
	return count
}

func intersectCountGallopNEON(a, b []uint32) int {
	count := 0
	j := 0
	nb := len(b)
	maskBits := archsimd.LoadInt32x4Array(&neonMaskBitsI32)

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
		// Exponential gallop by 4-element vectors.
		prev := j
		step := 4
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
		// Narrow bracket down to <= 16 elements with binary search.
		for hi-lo > 16 {
			mid := int(uint(lo+hi) >> 1)
			if b[mid] < target {
				lo = mid + 1
			} else {
				hi = mid + 1
			}
		}
		// Finish the remaining <= 16 elements with NEON 4-wide scans.
		vx := archsimd.BroadcastUint32x4(target)
		matched := false
		for lo+4 <= hi {
			if b[lo+3] < target {
				lo += 4
				continue
			}
			v := archsimd.LoadUint32x4(b[lo : lo+4])
			bm := vx.Equal(v).ToInt32x4().And(maskBits).ReduceSum()
			if bm != 0 {
				count++
				j = lo + bits.TrailingZeros32(uint32(bm)) + 1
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
	return count
}

func intersectSortedUint32IntoNEON(dst, a, b []uint32) []uint32 {
	return intersectSortedUint32AppendNEON(dst[:0], a, b)
}

func intersectSortedUint32AppendNEON(dst, a, b []uint32) []uint32 {
	na, nb := len(a), len(b)
	if nb >= 32 && na*8 <= nb {
		return intersectAppendGallopNEON(dst, a, b)
	}
	if na < 4 || nb < 4 {
		return intersectSortedUint32AppendMergeScalar(dst, a, b)
	}

	maskBits := archsimd.LoadInt32x4Array(&neonMaskBitsI32)
	i, j := 0, 0
	for i+4 <= na && j+4 <= nb {
		aMax := a[i+3]
		if aMax < b[j] {
			i += 4
			continue
		}
		bMax := b[j+3]
		if bMax < a[i] {
			j += 4
			continue
		}

		va := archsimd.LoadUint32x4(a[i : i+4])
		vb := archsimd.LoadUint32x4(b[j : j+4])
		vbBytes := vb.ReshapeToUint8s()
		vb1 := vbBytes.ConcatShiftBytesRight(vbBytes, 4).ReshapeToUint32s()
		vb2 := vbBytes.ConcatShiftBytesRight(vbBytes, 8).ReshapeToUint32s()
		vb3 := vbBytes.ConcatShiftBytesRight(vbBytes, 12).ReshapeToUint32s()

		m := va.Equal(vb).Or(va.Equal(vb1)).Or(va.Equal(vb2)).Or(va.Equal(vb3))
		bm := uint32(m.ToInt32x4().And(maskBits).ReduceSum())
		if bm != 0 {
			idx := archsimd.LoadUint8x16Array(&neonCompressLUT[bm])
			packed := va.ReshapeToUint8s().LookupOrZero(idx).ReshapeToUint32s()
			nMatch := int(neonPopcnt4[bm])
			if len(dst)+4 <= cap(dst) {
				start := len(dst)
				packed.Store(dst[start : start+4])
				dst = dst[:start+nMatch]
			} else {
				var tmp [4]uint32
				packed.StoreArray(&tmp)
				dst = append(dst, tmp[:nMatch]...)
			}
		}

		if aMax < bMax {
			i += 4
		} else if bMax < aMax {
			j += 4
		} else {
			i += 4
			j += 4
		}
	}

	if i < na && j < nb {
		dst = intersectSortedUint32AppendScalar(dst, a[i:], b[j:])
	}
	return dst
}

func intersectAppendGallopNEON(dst, a, b []uint32) []uint32 {
	j := 0
	nb := len(b)
	maskBits := archsimd.LoadInt32x4Array(&neonMaskBitsI32)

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
		step := 4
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
		for hi-lo > 16 {
			mid := int(uint(lo+hi) >> 1)
			if b[mid] < target {
				lo = mid + 1
			} else {
				hi = mid + 1
			}
		}
		vx := archsimd.BroadcastUint32x4(target)
		matched := false
		for lo+4 <= hi {
			if b[lo+3] < target {
				lo += 4
				continue
			}
			v := archsimd.LoadUint32x4(b[lo : lo+4])
			bm := vx.Equal(v).ToInt32x4().And(maskBits).ReduceSum()
			if bm != 0 {
				dst = append(dst, target)
				j = lo + bits.TrailingZeros32(uint32(bm)) + 1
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
	return dst
}

// encodeBP128BlockNEON compresses 128 sorted uint32 slots into 4-lane vertical BP128
// format using NEON delta subtraction and vectorized bit-packing.
func encodeBP128BlockNEON(dst []byte, slots *[BP128BlockSize]uint32) (uint8, []byte) {
	var deltas [BP128BlockSize]uint32
	ones := archsimd.BroadcastUint32x4(1)
	orVec := archsimd.BroadcastUint32x4(0)

	// t = 0: lane 0 delta is 0; lanes 1..3 are slots[k] - slots[k-1] - 1.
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
		// ConcatShiftBytesRight(v, prev, 12) = {prev[3], v[0], v[1], v[2]}.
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

// decodeBP128BlockNEON decompresses 128 uint32 slots from 4-lane vertical BP128 format
// using fused NEON bit-unpacking, Hillis-Steele SIMD prefix sum (VEXT), and pure
// in-register lane-3 carry broadcast (VTBL, avoiding NEON->GPR->NEON stalls).
func decodeBP128BlockNEON(dst *[BP128BlockSize]uint32, src []byte, firstSlot uint32, bitWidth uint8) {
	if bitWidth == 0 {
		base := archsimd.BroadcastUint32x4(firstSlot).Add(archsimd.LoadUint32x4Array(&neonRamp0123))
		step := archsimd.BroadcastUint32x4(4)
		for t := 0; t < 32; t++ {
			base.Store(dst[t*4 : t*4+4])
			base = base.Add(step)
		}
		return
	}

	zeroBytes := archsimd.BroadcastUint8x16(0)
	ones := archsimd.BroadcastUint32x4(1)
	firstAdd := archsimd.LoadUint32x4Array(&neonFirstOnes)
	bcast3 := archsimd.LoadUint8x16Array(&neonBroadcastLane3)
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
		carry = v.ReshapeToUint8s().LookupOrZero(bcast3).ReshapeToUint32s()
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
