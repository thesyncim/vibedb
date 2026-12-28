//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package columnbatch

import (
	"encoding/binary"
	"simd/archsimd"
)

// forShuffleARM64 holds NEON TBL indices and negative USHL right-shift counts
// to unpack 8 consecutive packed values (4 pairs of 2 values) for widths 1..57.
type forShuffleARM64 struct {
	at    [4]int
	bytes [4][16]uint8
	shift [4][2]int64
}

var forShufflesARM64 = func() (t [58]forShuffleARM64) {
	for width := 1; width < len(t); width++ {
		s := &t[width]
		for pair := range 4 {
			at := (2 * pair * width) / 8
			s.at[pair] = at
			for lane := range 2 {
				v := 2*pair + lane
				bit := v*width - 8*at
				s.shift[pair][lane] = -int64(bit % 8)
				byteStart := bit / 8
				for b := range 8 {
					idx := byteStart + b
					if idx > 15 {
						s.bytes[pair][8*lane+b] = 0xff // LookupOrZero returns 0 for >= 16
					} else {
						s.bytes[pair][8*lane+b] = uint8(idx)
					}
				}
			}
		}
	}
	return t
}()

// Precomputed single-load NEON TBL + USHL tables for 8 values of bw=10 (10 B)
// and bw=12 (12 B). All 8 values fit in one 16-byte LoadUint8x16Array.
var (
	forBW10Bytes = func() (out [4][16]uint8) {
		for pair := range 4 {
			for lane := range 2 {
				bit := (2*pair + lane) * 10
				byteStart := bit / 8
				for b := range 8 {
					idx := byteStart + b
					if idx >= 10 {
						out[pair][8*lane+b] = 0xff
					} else {
						out[pair][8*lane+b] = uint8(idx)
					}
				}
			}
		}
		return out
	}()
	forBW10Shifts = [4][2]int64{{0, -2}, {-4, -6}, {0, -2}, {-4, -6}}

	forBW12Bytes = func() (out [4][16]uint8) {
		for pair := range 4 {
			for lane := range 2 {
				bit := (2*pair + lane) * 12
				byteStart := bit / 8
				for b := range 8 {
					idx := byteStart + b
					if idx >= 12 {
						out[pair][8*lane+b] = 0xff
					} else {
						out[pair][8*lane+b] = uint8(idx)
					}
				}
			}
		}
		return out
	}()
	forBW12Shifts = [4][2]int64{{0, -4}, {0, -4}, {0, -4}, {0, -4}}
)

// unpackFORInt64Shuffled unpacks groups of 8 values of any bit width 1..57
// using ARM64 NEON TBL (LookupOrZero) + variable right shift (USHL).
func unpackFORInt64Shuffled(dst []int64, packed []byte, baseU uint64, bw int) int {
	if bw <= 0 || bw >= len(forShufflesARM64) {
		return 0
	}
	s := &forShufflesARM64[bw]
	a0, a1, a2, a3 := s.at[0], s.at[1], s.at[2], s.at[3]
	if a0 < 0 || a1 < a0 || a2 < a1 || a3 < a2 {
		return 0
	}
	winLen := a3 + 16
	idx0 := archsimd.LoadUint8x16Array(&s.bytes[0])
	idx1 := archsimd.LoadUint8x16Array(&s.bytes[1])
	idx2 := archsimd.LoadUint8x16Array(&s.bytes[2])
	idx3 := archsimd.LoadUint8x16Array(&s.bytes[3])
	sh0 := archsimd.LoadInt64x2Array(&s.shift[0])
	sh1 := archsimd.LoadInt64x2Array(&s.shift[1])
	sh2 := archsimd.LoadInt64x2Array(&s.shift[2])
	sh3 := archsimd.LoadInt64x2Array(&s.shift[3])
	mask := archsimd.BroadcastUint64x2((uint64(1) << uint(bw)) - 1)
	base := archsimd.BroadcastUint64x2(baseU)
	i := 0
	for p := packed; i+8 <= len(dst) && winLen <= len(p); i, p = i+8, p[bw:] {
		win := p[:winLen]
		d := (*[8]int64)(dst[i : i+8])
		l0 := archsimd.LoadUint8x16Array((*[16]uint8)(win[a0 : a0+16]))
		l1 := archsimd.LoadUint8x16Array((*[16]uint8)(win[a1 : a1+16]))
		l2 := archsimd.LoadUint8x16Array((*[16]uint8)(win[a2 : a2+16]))
		l3 := archsimd.LoadUint8x16Array((*[16]uint8)(win[a3 : a3+16]))
		l0.LookupOrZero(idx0).ReshapeToUint64s().Shift(sh0).And(mask).Add(base).BitsToInt64().StoreArray((*[2]int64)(d[0:2]))
		l1.LookupOrZero(idx1).ReshapeToUint64s().Shift(sh1).And(mask).Add(base).BitsToInt64().StoreArray((*[2]int64)(d[2:4]))
		l2.LookupOrZero(idx2).ReshapeToUint64s().Shift(sh2).And(mask).Add(base).BitsToInt64().StoreArray((*[2]int64)(d[4:6]))
		l3.LookupOrZero(idx3).ReshapeToUint64s().Shift(sh3).And(mask).Add(base).BitsToInt64().StoreArray((*[2]int64)(d[6:8]))
	}
	return i
}

func unpackFORInt64BW4(dst []int64, packed []byte, baseU uint64) {
	n := len(dst)
	mask0f := archsimd.BroadcastUint8x16(0x0f)
	baseVec := archsimd.BroadcastUint64x2(baseU)
	i := 0
	for ; i+32 <= n; i += 32 {
		b := archsimd.LoadUint8x16Array((*[16]uint8)(packed[i>>1 : (i>>1)+16]))
		loNib := b.And(mask0f)
		hiNib := b.ShiftAllRight(4)
		pair0 := loNib.InterleaveLo(hiNib)
		pair1 := loNib.InterleaveHi(hiNib)

		w0 := pair0.ExtendLo8ToUint16()
		w1 := pair0.HiToLo().ExtendLo8ToUint16()
		w2 := pair1.ExtendLo8ToUint16()
		w3 := pair1.HiToLo().ExtendLo8ToUint16()

		u0 := w0.ExtendLo4ToUint32()
		u1 := w0.HiToLo().ExtendLo4ToUint32()
		u2 := w1.ExtendLo4ToUint32()
		u3 := w1.HiToLo().ExtendLo4ToUint32()
		u4 := w2.ExtendLo4ToUint32()
		u5 := w2.HiToLo().ExtendLo4ToUint32()
		u6 := w3.ExtendLo4ToUint32()
		u7 := w3.HiToLo().ExtendLo4ToUint32()

		d := (*[32]int64)(dst[i : i+32])
		u0.ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[0:2]))
		u0.HiToLo().ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[2:4]))
		u1.ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[4:6]))
		u1.HiToLo().ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[6:8]))
		u2.ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[8:10]))
		u2.HiToLo().ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[10:12]))
		u3.ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[12:14]))
		u3.HiToLo().ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[14:16]))
		u4.ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[16:18]))
		u4.HiToLo().ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[18:20]))
		u5.ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[20:22]))
		u5.HiToLo().ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[22:24]))
		u6.ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[24:26]))
		u6.HiToLo().ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[26:28]))
		u7.ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[28:30]))
		u7.HiToLo().ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[30:32]))
	}
	if i < n {
		unpackFORInt64BW4Scalar(dst[i:], packed[i>>1:], baseU)
	}
}

func unpackFORInt64BW10(dst []int64, packed []byte, baseU uint64) {
	n := len(dst)
	if n < 8 || len(packed) < 16 {
		unpackFORInt64BW10Scalar(dst, packed, baseU)
		return
	}
	idx0 := archsimd.LoadUint8x16Array(&forBW10Bytes[0])
	idx1 := archsimd.LoadUint8x16Array(&forBW10Bytes[1])
	idx2 := archsimd.LoadUint8x16Array(&forBW10Bytes[2])
	idx3 := archsimd.LoadUint8x16Array(&forBW10Bytes[3])
	sh0 := archsimd.LoadInt64x2Array(&forBW10Shifts[0])
	sh1 := archsimd.LoadInt64x2Array(&forBW10Shifts[1])
	sh2 := archsimd.LoadInt64x2Array(&forBW10Shifts[2])
	sh3 := archsimd.LoadInt64x2Array(&forBW10Shifts[3])
	mask := archsimd.BroadcastUint64x2(0x3ff)
	baseVec := archsimd.BroadcastUint64x2(baseU)

	i := 0
	p := packed
	for ; i+8 <= n && len(p) >= 16; i, p = i+8, p[10:] {
		raw := archsimd.LoadUint8x16Array((*[16]uint8)(p[0:16]))
		d := (*[8]int64)(dst[i : i+8])
		raw.LookupOrZero(idx0).ReshapeToUint64s().Shift(sh0).And(mask).Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[0:2]))
		raw.LookupOrZero(idx1).ReshapeToUint64s().Shift(sh1).And(mask).Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[2:4]))
		raw.LookupOrZero(idx2).ReshapeToUint64s().Shift(sh2).And(mask).Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[4:6]))
		raw.LookupOrZero(idx3).ReshapeToUint64s().Shift(sh3).And(mask).Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[6:8]))
	}
	if i < n {
		unpackFORInt64BW10Scalar(dst[i:], p, baseU)
	}
}

func unpackFORInt64BW12(dst []int64, packed []byte, baseU uint64) {
	n := len(dst)
	if n < 8 || len(packed) < 16 {
		unpackFORInt64BW12Scalar(dst, packed, baseU)
		return
	}
	idx0 := archsimd.LoadUint8x16Array(&forBW12Bytes[0])
	idx1 := archsimd.LoadUint8x16Array(&forBW12Bytes[1])
	idx2 := archsimd.LoadUint8x16Array(&forBW12Bytes[2])
	idx3 := archsimd.LoadUint8x16Array(&forBW12Bytes[3])
	sh0 := archsimd.LoadInt64x2Array(&forBW12Shifts[0])
	sh1 := archsimd.LoadInt64x2Array(&forBW12Shifts[1])
	sh2 := archsimd.LoadInt64x2Array(&forBW12Shifts[2])
	sh3 := archsimd.LoadInt64x2Array(&forBW12Shifts[3])
	mask := archsimd.BroadcastUint64x2(0xfff)
	baseVec := archsimd.BroadcastUint64x2(baseU)

	i := 0
	p := packed
	for ; i+8 <= n && len(p) >= 16; i, p = i+8, p[12:] {
		raw := archsimd.LoadUint8x16Array((*[16]uint8)(p[0:16]))
		d := (*[8]int64)(dst[i : i+8])
		raw.LookupOrZero(idx0).ReshapeToUint64s().Shift(sh0).And(mask).Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[0:2]))
		raw.LookupOrZero(idx1).ReshapeToUint64s().Shift(sh1).And(mask).Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[2:4]))
		raw.LookupOrZero(idx2).ReshapeToUint64s().Shift(sh2).And(mask).Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[4:6]))
		raw.LookupOrZero(idx3).ReshapeToUint64s().Shift(sh3).And(mask).Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[6:8]))
	}
	if i < n {
		unpackFORInt64BW12Scalar(dst[i:], p, baseU)
	}
}

func unpackFORInt64BW8(dst []int64, packed []byte, baseU uint64) {
	n := len(dst)
	baseVec := archsimd.BroadcastUint64x2(baseU)
	i := 0
	for ; i+16 <= n; i += 16 {
		b := archsimd.LoadUint8x16Array((*[16]uint8)(packed[i : i+16]))
		wLo := b.ExtendLo8ToUint16()
		wHi := b.HiToLo().ExtendLo8ToUint16()

		u0 := wLo.ExtendLo4ToUint32()
		u1 := wLo.HiToLo().ExtendLo4ToUint32()
		u2 := wHi.ExtendLo4ToUint32()
		u3 := wHi.HiToLo().ExtendLo4ToUint32()

		d := (*[16]int64)(dst[i : i+16])
		u0.ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[0:2]))
		u0.HiToLo().ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[2:4]))
		u1.ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[4:6]))
		u1.HiToLo().ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[6:8]))
		u2.ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[8:10]))
		u2.HiToLo().ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[10:12]))
		u3.ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[12:14]))
		u3.HiToLo().ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[14:16]))
	}
	for ; i < n; i++ {
		dst[i] = int64(baseU + uint64(packed[i]))
	}
}

func unpackFORInt64BW16(dst []int64, packed []byte, baseU uint64) {
	n := len(dst)
	baseVec := archsimd.BroadcastUint64x2(baseU)
	i := 0
	for ; i+8 <= n; i += 8 {
		w := archsimd.LoadUint8x16Array((*[16]uint8)(packed[i*2 : i*2+16])).ReshapeToUint16s()
		u0 := w.ExtendLo4ToUint32()
		u1 := w.HiToLo().ExtendLo4ToUint32()

		d := (*[8]int64)(dst[i : i+8])
		u0.ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[0:2]))
		u0.HiToLo().ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[2:4]))
		u1.ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[4:6]))
		u1.HiToLo().ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[6:8]))
	}
	for ; i < n; i++ {
		dst[i] = int64(baseU + uint64(binary.LittleEndian.Uint16(packed[i*2:i*2+2])))
	}
}

func unpackFORInt64BW32(dst []int64, packed []byte, baseU uint64) {
	n := len(dst)
	baseVec := archsimd.BroadcastUint64x2(baseU)
	i := 0
	for ; i+4 <= n; i += 4 {
		u := archsimd.LoadUint8x16Array((*[16]uint8)(packed[i*4 : i*4+16])).ReshapeToUint32s()
		d := (*[4]int64)(dst[i : i+4])
		u.ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[0:2]))
		u.HiToLo().ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[2:4]))
	}
	for ; i < n; i++ {
		dst[i] = int64(baseU + uint64(binary.LittleEndian.Uint32(packed[i*4:i*4+4])))
	}
}

func unpackUint32BW4(dst []uint32, packed []byte) {
	n := len(dst)
	mask0f := archsimd.BroadcastUint8x16(0x0f)
	i := 0
	for ; i+32 <= n; i += 32 {
		b := archsimd.LoadUint8x16Array((*[16]uint8)(packed[i>>1 : (i>>1)+16]))
		loNib := b.And(mask0f)
		hiNib := b.ShiftAllRight(4)
		pair0 := loNib.InterleaveLo(hiNib)
		pair1 := loNib.InterleaveHi(hiNib)

		w0 := pair0.ExtendLo8ToUint16()
		w1 := pair0.HiToLo().ExtendLo8ToUint16()
		w2 := pair1.ExtendLo8ToUint16()
		w3 := pair1.HiToLo().ExtendLo8ToUint16()

		d := (*[32]uint32)(dst[i : i+32])
		w0.ExtendLo4ToUint32().StoreArray((*[4]uint32)(d[0:4]))
		w0.HiToLo().ExtendLo4ToUint32().StoreArray((*[4]uint32)(d[4:8]))
		w1.ExtendLo4ToUint32().StoreArray((*[4]uint32)(d[8:12]))
		w1.HiToLo().ExtendLo4ToUint32().StoreArray((*[4]uint32)(d[12:16]))
		w2.ExtendLo4ToUint32().StoreArray((*[4]uint32)(d[16:20]))
		w2.HiToLo().ExtendLo4ToUint32().StoreArray((*[4]uint32)(d[20:24]))
		w3.ExtendLo4ToUint32().StoreArray((*[4]uint32)(d[24:28]))
		w3.HiToLo().ExtendLo4ToUint32().StoreArray((*[4]uint32)(d[28:32]))
	}
	if i < n {
		unpackUint32BW4Scalar(dst[i:], packed[i>>1:])
	}
}

func unpackUint32BW8(dst []uint32, packed []byte) {
	n := len(dst)
	i := 0
	for ; i+16 <= n; i += 16 {
		b := archsimd.LoadUint8x16Array((*[16]uint8)(packed[i : i+16]))
		wLo := b.ExtendLo8ToUint16()
		wHi := b.HiToLo().ExtendLo8ToUint16()

		d := (*[16]uint32)(dst[i : i+16])
		wLo.ExtendLo4ToUint32().StoreArray((*[4]uint32)(d[0:4]))
		wLo.HiToLo().ExtendLo4ToUint32().StoreArray((*[4]uint32)(d[4:8]))
		wHi.ExtendLo4ToUint32().StoreArray((*[4]uint32)(d[8:12]))
		wHi.HiToLo().ExtendLo4ToUint32().StoreArray((*[4]uint32)(d[12:16]))
	}
	for ; i < n; i++ {
		dst[i] = uint32(packed[i])
	}
}

func unpackUint32BW16(dst []uint32, packed []byte) {
	n := len(dst)
	i := 0
	for ; i+8 <= n; i += 8 {
		w := archsimd.LoadUint8x16Array((*[16]uint8)(packed[i*2 : i*2+16])).ReshapeToUint16s()
		d := (*[8]uint32)(dst[i : i+8])
		w.ExtendLo4ToUint32().StoreArray((*[4]uint32)(d[0:4]))
		w.HiToLo().ExtendLo4ToUint32().StoreArray((*[4]uint32)(d[4:8]))
	}
	for ; i < n; i++ {
		dst[i] = uint32(binary.LittleEndian.Uint16(packed[i*2 : i*2+2]))
	}
}

func maxUint32Slice(vals []uint32) uint32 {
	n := len(vals)
	if n < 16 {
		return maxUint32SliceScalar(vals)
	}
	m0 := archsimd.LoadUint32x4Array((*[4]uint32)(vals[0:4]))
	m1 := archsimd.LoadUint32x4Array((*[4]uint32)(vals[4:8]))
	m2 := archsimd.LoadUint32x4Array((*[4]uint32)(vals[8:12]))
	m3 := archsimd.LoadUint32x4Array((*[4]uint32)(vals[12:16]))
	i := 16
	for ; i+16 <= n; i += 16 {
		w := (*[16]uint32)(vals[i : i+16])
		m0 = m0.Max(archsimd.LoadUint32x4Array((*[4]uint32)(w[0:4])))
		m1 = m1.Max(archsimd.LoadUint32x4Array((*[4]uint32)(w[4:8])))
		m2 = m2.Max(archsimd.LoadUint32x4Array((*[4]uint32)(w[8:12])))
		m3 = m3.Max(archsimd.LoadUint32x4Array((*[4]uint32)(w[12:16])))
	}
	mx := m0.Max(m1).Max(m2.Max(m3)).ReduceMax()
	for ; i < n; i++ {
		if vals[i] > mx {
			mx = vals[i]
		}
	}
	return mx
}
