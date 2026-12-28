//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package columnbatch

import (
	"encoding/binary"
	"simd/archsimd"
)

// forShuffle holds, for one width, how to bring eight consecutive packed values
// to the 64-bit lanes of two vectors: where each half's two loads start, which
// bytes each lane takes from its load, and how far to shift them.
type forShuffle struct {
	at    [4]int
	bytes [2][32]int8
	shift [2][4]uint64
}

// forShuffles covers every width whose values span at most 8 bytes at any bit
// offset, which are also those whose pairs span at most 16.
var forShuffles = func() (t [58]forShuffle) {
	for width := 1; width < len(t); width++ {
		s := &t[width]
		for v := range 8 {
			half, lane := v/4, v%4
			if v%2 == 0 {
				s.at[v/2] = v * width / 8
			}
			bit := v*width - 8*s.at[v/2]
			s.shift[half][lane] = uint64(bit % 8)
			for b := range 8 {
				s.bytes[half][8*lane+b] = int8(bit/8 + b)
				if bit/8+b > 15 { // past the value's last byte
					s.bytes[half][8*lane+b] = -1
				}
			}
		}
	}
	return t
}()

// unpackFORInt64Shuffled unpacks groups of eight values of any width up to 57
// and returns how many values it wrote; it stops where a load would pass the
// end of packed.
func unpackFORInt64Shuffled(dst []int64, packed []byte, baseU uint64, bw int) int {
	if bw >= len(forShuffles) || !archsimd.X86.AVX2() {
		return 0
	}
	s := &forShuffles[bw]
	shuffle0, shuffle1 := archsimd.LoadInt8x32Array(&s.bytes[0]), archsimd.LoadInt8x32Array(&s.bytes[1])
	shift0, shift1 := archsimd.LoadUint64x4Array(&s.shift[0]), archsimd.LoadUint64x4Array(&s.shift[1])
	mask, base := archsimd.BroadcastUint64x4(1<<uint(bw)-1), archsimd.BroadcastUint64x4(baseU)
	i := 0
	for p := packed; i+8 <= len(dst) && s.at[3]+16 <= len(p); i, p = i+8, p[bw:] {
		d := (*[8]int64)(dst[i : i+8])
		var none archsimd.Uint8x32
		a := none.SetLo(archsimd.LoadUint8x16Array((*[16]uint8)(p[s.at[0]:]))).SetHi(archsimd.LoadUint8x16Array((*[16]uint8)(p[s.at[1]:])))
		b := none.SetLo(archsimd.LoadUint8x16Array((*[16]uint8)(p[s.at[2]:]))).SetHi(archsimd.LoadUint8x16Array((*[16]uint8)(p[s.at[3]:])))
		a.PermuteOrZeroGrouped(shuffle0).ReshapeToUint64s().ShiftRight(shift0).And(mask).Add(base).BitsToInt64().StoreArray((*[4]int64)(d[0:4]))
		b.PermuteOrZeroGrouped(shuffle1).ReshapeToUint64s().ShiftRight(shift1).And(mask).Add(base).BitsToInt64().StoreArray((*[4]int64)(d[4:8]))
	}
	archsimd.ClearAVXUpperBits()
	return i
}

func widenFORBytes(d *[16]int64, v archsimd.Uint8x16, base archsimd.Uint64x4) {
	v.ExtendLo4ToUint64().Add(base).BitsToInt64().StoreArray((*[4]int64)(d[0:4]))
	v.ConcatShiftBytesRight(v, 4).ExtendLo4ToUint64().Add(base).BitsToInt64().StoreArray((*[4]int64)(d[4:8]))
	v.ConcatShiftBytesRight(v, 8).ExtendLo4ToUint64().Add(base).BitsToInt64().StoreArray((*[4]int64)(d[8:12]))
	v.ConcatShiftBytesRight(v, 12).ExtendLo4ToUint64().Add(base).BitsToInt64().StoreArray((*[4]int64)(d[12:16]))
}

func unpackFORInt64BW4(dst []int64, packed []byte, baseU uint64) {
	if !archsimd.X86.AVX2() {
		unpackFORInt64BW4Scalar(dst, packed, baseU)
		return
	}
	n := len(dst)
	nibbles := archsimd.BroadcastUint16x8(0x0f0f)
	baseVec := archsimd.BroadcastUint64x4(baseU)
	i := 0
	for ; i+32 <= n; i += 32 {
		// Widening each byte to 16 bits leaves room for its high nibble in the
		// upper byte, so one shift and mask yield 16 values a byte apart.
		b := archsimd.LoadUint8x16Array((*[16]uint8)(packed[i>>1 : (i>>1)+16]))
		lo, hi := b.ExtendLo8ToUint16(), b.ConcatShiftBytesRight(b, 8).ExtendLo8ToUint16()
		d := (*[32]int64)(dst[i : i+32])
		widenFORBytes((*[16]int64)(d[:16]), lo.Or(lo.ShiftAllLeft(4)).And(nibbles).ReshapeToUint8s(), baseVec)
		widenFORBytes((*[16]int64)(d[16:]), hi.Or(hi.ShiftAllLeft(4)).And(nibbles).ReshapeToUint8s(), baseVec)
	}
	if i < n {
		unpackFORInt64BW4Scalar(dst[i:], packed[i>>1:], baseU)
	}
	archsimd.ClearAVXUpperBits()
}

func unpackFORInt64BW10(dst []int64, packed []byte, baseU uint64) {
	unpackFORInt64BW10Scalar(dst, packed, baseU)
}

func unpackFORInt64BW12(dst []int64, packed []byte, baseU uint64) {
	unpackFORInt64BW12Scalar(dst, packed, baseU)
}

func unpackFORInt64BW8(dst []int64, packed []byte, baseU uint64) {
	if !archsimd.X86.AVX2() {
		unpackFORInt64BW8Scalar(dst, packed, baseU)
		return
	}
	n := len(dst)
	baseVec := archsimd.BroadcastUint64x4(baseU)
	i := 0
	for ; i+16 <= n; i += 16 {
		v := archsimd.LoadUint8x16Array((*[16]uint8)(packed[i : i+16]))
		d := (*[16]int64)(dst[i : i+16])
		v.ExtendLo4ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[4]int64)(d[0:4]))
		v.ConcatShiftBytesRight(v, 4).ExtendLo4ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[4]int64)(d[4:8]))
		v.ConcatShiftBytesRight(v, 8).ExtendLo4ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[4]int64)(d[8:12]))
		v.ConcatShiftBytesRight(v, 12).ExtendLo4ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[4]int64)(d[12:16]))
	}
	for ; i < n; i++ {
		dst[i] = int64(baseU + uint64(packed[i]))
	}
	archsimd.ClearAVXUpperBits()
}

func unpackFORInt64BW16(dst []int64, packed []byte, baseU uint64) {
	if !archsimd.X86.AVX2() {
		unpackFORInt64BW16Scalar(dst, packed, baseU)
		return
	}
	n := len(dst)
	baseVec := archsimd.BroadcastUint64x4(baseU)
	i := 0
	for ; i+8 <= n; i += 8 {
		raw := archsimd.LoadUint8x16Array((*[16]uint8)(packed[i*2 : i*2+16]))
		d := (*[8]int64)(dst[i : i+8])
		raw.ReshapeToUint16s().ExtendLo4ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[4]int64)(d[0:4]))
		raw.ConcatShiftBytesRight(raw, 8).ReshapeToUint16s().ExtendLo4ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[4]int64)(d[4:8]))
	}
	for ; i < n; i++ {
		dst[i] = int64(baseU + uint64(binary.LittleEndian.Uint16(packed[i*2:i*2+2])))
	}
	archsimd.ClearAVXUpperBits()
}

func unpackFORInt64BW32(dst []int64, packed []byte, baseU uint64) {
	if !archsimd.X86.AVX2() {
		unpackFORInt64BW32Scalar(dst, packed, baseU)
		return
	}
	n := len(dst)
	baseVec := archsimd.BroadcastUint64x4(baseU)
	i := 0
	for ; i+4 <= n; i += 4 {
		u := archsimd.LoadUint8x16Array((*[16]uint8)(packed[i*4 : i*4+16])).ReshapeToUint32s()
		u.ExtendToUint64().Add(baseVec).BitsToInt64().StoreArray((*[4]int64)(dst[i : i+4]))
	}
	for ; i < n; i++ {
		dst[i] = int64(baseU + uint64(binary.LittleEndian.Uint32(packed[i*4:i*4+4])))
	}
	archsimd.ClearAVXUpperBits()
}

func unpackUint32BW4(dst []uint32, packed []byte) {
	if !archsimd.X86.AVX2() {
		unpackUint32BW4Scalar(dst, packed)
		return
	}
	n := len(dst)
	mask0f := archsimd.BroadcastUint32x4(0x0f)
	i := 0
	for ; i+32 <= n; i += 32 {
		b := archsimd.LoadUint8x16Array((*[16]uint8)(packed[i>>1 : (i>>1)+16]))
		d := (*[32]uint32)(dst[i : i+32])

		v0 := b.ExtendLo4ToUint32()
		lo0 := v0.And(mask0f)
		hi0 := v0.ShiftAllRight(4)
		lo0.InterleaveLo(hi0).StoreArray((*[4]uint32)(d[0:4]))
		lo0.InterleaveHi(hi0).StoreArray((*[4]uint32)(d[4:8]))

		v1 := b.ConcatShiftBytesRight(b, 4).ExtendLo4ToUint32()
		lo1 := v1.And(mask0f)
		hi1 := v1.ShiftAllRight(4)
		lo1.InterleaveLo(hi1).StoreArray((*[4]uint32)(d[8:12]))
		lo1.InterleaveHi(hi1).StoreArray((*[4]uint32)(d[12:16]))

		v2 := b.ConcatShiftBytesRight(b, 8).ExtendLo4ToUint32()
		lo2 := v2.And(mask0f)
		hi2 := v2.ShiftAllRight(4)
		lo2.InterleaveLo(hi2).StoreArray((*[4]uint32)(d[16:20]))
		lo2.InterleaveHi(hi2).StoreArray((*[4]uint32)(d[20:24]))

		v3 := b.ConcatShiftBytesRight(b, 12).ExtendLo4ToUint32()
		lo3 := v3.And(mask0f)
		hi3 := v3.ShiftAllRight(4)
		lo3.InterleaveLo(hi3).StoreArray((*[4]uint32)(d[24:28]))
		lo3.InterleaveHi(hi3).StoreArray((*[4]uint32)(d[28:32]))
	}
	if i < n {
		unpackUint32BW4Scalar(dst[i:], packed[i>>1:])
	}
}

func unpackUint32BW8(dst []uint32, packed []byte) {
	if !archsimd.X86.AVX2() {
		unpackUint32BW8Scalar(dst, packed)
		return
	}
	n := len(dst)
	i := 0
	for ; i+16 <= n; i += 16 {
		b := archsimd.LoadUint8x16Array((*[16]uint8)(packed[i : i+16]))
		d := (*[16]uint32)(dst[i : i+16])
		b.ExtendLo8ToUint32().StoreArray((*[8]uint32)(d[0:8]))
		b.ConcatShiftBytesRight(b, 8).ExtendLo8ToUint32().StoreArray((*[8]uint32)(d[8:16]))
	}
	for ; i < n; i++ {
		dst[i] = uint32(packed[i])
	}
	archsimd.ClearAVXUpperBits()
}

func unpackUint32BW16(dst []uint32, packed []byte) {
	if !archsimd.X86.AVX2() {
		unpackUint32BW16Scalar(dst, packed)
		return
	}
	n := len(dst)
	i := 0
	for ; i+8 <= n; i += 8 {
		w := archsimd.LoadUint8x16Array((*[16]uint8)(packed[i*2 : i*2+16])).ReshapeToUint16s()
		w.ExtendToUint32().StoreArray((*[8]uint32)(dst[i : i+8]))
	}
	for ; i < n; i++ {
		dst[i] = uint32(binary.LittleEndian.Uint16(packed[i*2 : i*2+2]))
	}
	archsimd.ClearAVXUpperBits()
}

func maxUint32Slice(vals []uint32) uint32 {
	n := len(vals)
	if !archsimd.X86.AVX2() || n < 16 {
		return maxUint32SliceScalar(vals)
	}
	m0 := archsimd.LoadUint32x8(vals[0:8])
	m1 := archsimd.LoadUint32x8(vals[8:16])
	i := 16
	for ; i+16 <= n; i += 16 {
		m0 = m0.Max(archsimd.LoadUint32x8(vals[i : i+8]))
		m1 = m1.Max(archsimd.LoadUint32x8(vals[i+8 : i+16]))
	}
	var buf [8]uint32
	m0.Max(m1).StoreArray(&buf)
	mx := buf[0]
	for k := 1; k < 8; k++ {
		if buf[k] > mx {
			mx = buf[k]
		}
	}
	for ; i < n; i++ {
		if vals[i] > mx {
			mx = vals[i]
		}
	}
	archsimd.ClearAVXUpperBits()
	return mx
}
