//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package storeio

import (
	"encoding/binary"
	"math"
	"math/bits"
	"simd/archsimd"
)

// sumMinMaxPacked8SIMD computes exact unsigned sum, min, and max of count
// 8-bit packed FOR deltas using 4-way unrolled NEON widened lane accumulation
// (overflow-free for any count <= 2^48).
func sumMinMaxPacked8SIMD(data []byte, count int) (sum uint64, mn, mx uint64) {
	if count < 16 || len(data) < count {
		return sumMinMaxPacked8Scalar(data, count)
	}
	data = data[:count]
	mnV0 := archsimd.BroadcastUint8x16(0xff)
	mnV1 := mnV0
	var mxV0, mxV1 archsimd.Uint8x16
	maskFF := archsimd.BroadcastUint16x8(0x00ff)
	var sum32 archsimd.Uint32x4
	var acc0, acc1 archsimd.Uint16x8
	i := 0
	// Each 16B vector adds <= 255 to each uint16 lane of acc0/acc1.
	// Flush every 255 lane-adds (255*255 = 65025 <= 65535) into uint32 lanes;
	// 64 bytes/iter adds 4 vectors per loop -> flush every 63 iterations (252 <= 255).
	const maxIters64 = 63
	iters := 0
	flush16 := func() {
		sum32 = sum32.Add(acc0.ExtendLo4ToUint32()).Add(acc0.HiToLo().ExtendLo4ToUint32())
		sum32 = sum32.Add(acc1.ExtendLo4ToUint32()).Add(acc1.HiToLo().ExtendLo4ToUint32())
		acc0 = archsimd.Uint16x8{}
		acc1 = archsimd.Uint16x8{}
		iters = 0
		// Each flush adds at most 4 * 255 * 255 = 260100 per uint32 lane;
		// flush sum32 into uint64 every 16384 flushes if ever hit (impossible under ~1GB).
	}
	const maxFlushes = 16000
	flushes := 0
	for ; i+64 <= count; i += 64 {
		v0 := archsimd.LoadUint8x16Array((*[16]uint8)(data[i : i+16]))
		v1 := archsimd.LoadUint8x16Array((*[16]uint8)(data[i+16 : i+32]))
		v2 := archsimd.LoadUint8x16Array((*[16]uint8)(data[i+32 : i+48]))
		v3 := archsimd.LoadUint8x16Array((*[16]uint8)(data[i+48 : i+64]))
		mnV0 = mnV0.Min(v0).Min(v2)
		mnV1 = mnV1.Min(v1).Min(v3)
		mxV0 = mxV0.Max(v0).Max(v2)
		mxV1 = mxV1.Max(v1).Max(v3)
		w0 := v0.ReshapeToUint16s()
		w1 := v1.ReshapeToUint16s()
		w2 := v2.ReshapeToUint16s()
		w3 := v3.ReshapeToUint16s()
		acc0 = acc0.Add(w0.And(maskFF)).Add(w2.And(maskFF))
		acc1 = acc1.Add(w0.ShiftAllRight(8)).Add(w2.ShiftAllRight(8))
		acc0 = acc0.Add(w1.And(maskFF)).Add(w3.And(maskFF))
		acc1 = acc1.Add(w1.ShiftAllRight(8)).Add(w3.ShiftAllRight(8))
		iters++
		if iters == maxIters64 {
			flush16()
			flushes++
			if flushes == maxFlushes {
				sum += uint64(sum32.GetElem(0)) + uint64(sum32.GetElem(1)) +
					uint64(sum32.GetElem(2)) + uint64(sum32.GetElem(3))
				sum32 = archsimd.Uint32x4{}
				flushes = 0
			}
		}
	}
	for ; i+16 <= count; i += 16 {
		v := archsimd.LoadUint8x16Array((*[16]uint8)(data[i : i+16]))
		mnV0 = mnV0.Min(v)
		mxV0 = mxV0.Max(v)
		w16 := v.ReshapeToUint16s()
		acc0 = acc0.Add(w16.And(maskFF))
		acc1 = acc1.Add(w16.ShiftAllRight(8))
		iters++
		if iters == maxIters64 {
			flush16()
			flushes++
			if flushes == maxFlushes {
				sum += uint64(sum32.GetElem(0)) + uint64(sum32.GetElem(1)) +
					uint64(sum32.GetElem(2)) + uint64(sum32.GetElem(3))
				sum32 = archsimd.Uint32x4{}
				flushes = 0
			}
		}
	}
	if iters > 0 {
		flush16()
	}
	sum += uint64(sum32.GetElem(0)) + uint64(sum32.GetElem(1)) +
		uint64(sum32.GetElem(2)) + uint64(sum32.GetElem(3))
	mn = uint64(mnV0.Min(mnV1).ReduceMin())
	mx = uint64(mxV0.Max(mxV1).ReduceMax())
	for ; i < count; i++ {
		v := uint64(data[i])
		sum += v
		if v < mn {
			mn = v
		}
		if v > mx {
			mx = v
		}
	}
	return sum, mn, mx
}

// sumMinMaxPacked16SIMD computes exact unsigned sum, min, and max of count
// little-endian 16-bit packed FOR deltas using 4-way unrolled NEON widened
// lane accumulation into uint64 lanes (never overflows for count < 2^32).
func sumMinMaxPacked16SIMD(data []byte, count int) (sum uint64, mn, mx uint64) {
	if count < 8 || count > math.MaxInt/2 || len(data) < count*2 {
		return sumMinMaxPacked16Scalar(data, count)
	}
	data = data[:count*2]
	mnV0 := archsimd.BroadcastUint16x8(0xffff)
	mnV1 := mnV0
	var mxV0, mxV1 archsimd.Uint16x8
	maskFFFF := archsimd.BroadcastUint32x4(0x0000ffff)
	var acc0, acc1 archsimd.Uint32x4
	i := 0
	// Each 16B vector adds <= 65535 per uint32 lane.
	// Flush every 16384 adds per lane (16384*65535 = 1073725440 <= MaxUint32/4).
	const maxIters32 = 8192
	iters := 0
	flush32 := func() {
		sum += uint64(acc0.GetElem(0)) + uint64(acc0.GetElem(1)) +
			uint64(acc0.GetElem(2)) + uint64(acc0.GetElem(3)) +
			uint64(acc1.GetElem(0)) + uint64(acc1.GetElem(1)) +
			uint64(acc1.GetElem(2)) + uint64(acc1.GetElem(3))
		acc0 = archsimd.Uint32x4{}
		acc1 = archsimd.Uint32x4{}
		iters = 0
	}
	for ; i+32 <= count; i += 32 {
		off := i * 2
		v0 := archsimd.LoadUint8x16Array((*[16]uint8)(data[off : off+16])).ReshapeToUint16s()
		v1 := archsimd.LoadUint8x16Array((*[16]uint8)(data[off+16 : off+32])).ReshapeToUint16s()
		v2 := archsimd.LoadUint8x16Array((*[16]uint8)(data[off+32 : off+48])).ReshapeToUint16s()
		v3 := archsimd.LoadUint8x16Array((*[16]uint8)(data[off+48 : off+64])).ReshapeToUint16s()
		mnV0 = mnV0.Min(v0).Min(v2)
		mnV1 = mnV1.Min(v1).Min(v3)
		mxV0 = mxV0.Max(v0).Max(v2)
		mxV1 = mxV1.Max(v1).Max(v3)
		w0 := v0.ReshapeToUint32s()
		w1 := v1.ReshapeToUint32s()
		w2 := v2.ReshapeToUint32s()
		w3 := v3.ReshapeToUint32s()
		acc0 = acc0.Add(w0.And(maskFFFF)).Add(w2.And(maskFFFF))
		acc1 = acc1.Add(w0.ShiftAllRight(16)).Add(w2.ShiftAllRight(16))
		acc0 = acc0.Add(w1.And(maskFFFF)).Add(w3.And(maskFFFF))
		acc1 = acc1.Add(w1.ShiftAllRight(16)).Add(w3.ShiftAllRight(16))
		iters++
		if iters == maxIters32 {
			flush32()
		}
	}
	for ; i+8 <= count; i += 8 {
		off := i * 2
		v := archsimd.LoadUint8x16Array((*[16]uint8)(data[off : off+16])).ReshapeToUint16s()
		mnV0 = mnV0.Min(v)
		mxV0 = mxV0.Max(v)
		w32 := v.ReshapeToUint32s()
		acc0 = acc0.Add(w32.And(maskFFFF))
		acc1 = acc1.Add(w32.ShiftAllRight(16))
		iters++
		if iters == maxIters32 {
			flush32()
		}
	}
	if iters > 0 {
		flush32()
	}
	mn = uint64(mnV0.Min(mnV1).ReduceMin())
	mx = uint64(mxV0.Max(mxV1).ReduceMax())
	for ; i < count; i++ {
		v := uint64(binary.LittleEndian.Uint16(data[i*2 : i*2+2]))
		sum += v
		if v < mn {
			mn = v
		}
		if v > mx {
			mx = v
		}
	}
	return sum, mn, mx
}

// sumMinMaxPacked32SIMD computes exact unsigned sum, min, and max of count
// little-endian 32-bit packed FOR deltas using NEON widened uint64 lanes
// (overflow-free for any count < 2^32).
func sumMinMaxPacked32SIMD(data []byte, count int) (sum uint64, mn, mx uint64) {
	if count < 4 || count > math.MaxInt/4 || len(data) < count*4 {
		return sumMinMaxPacked32Scalar(data, count)
	}
	data = data[:count*4]
	mnV0 := archsimd.BroadcastUint32x4(0xffffffff)
	mnV1 := mnV0
	var mxV0, mxV1 archsimd.Uint32x4
	var acc0, acc1, acc2, acc3 archsimd.Uint64x2
	i := 0
	for ; i+16 <= count; i += 16 {
		off := i * 4
		v0 := archsimd.LoadUint8x16Array((*[16]uint8)(data[off : off+16])).ReshapeToUint32s()
		v1 := archsimd.LoadUint8x16Array((*[16]uint8)(data[off+16 : off+32])).ReshapeToUint32s()
		v2 := archsimd.LoadUint8x16Array((*[16]uint8)(data[off+32 : off+48])).ReshapeToUint32s()
		v3 := archsimd.LoadUint8x16Array((*[16]uint8)(data[off+48 : off+64])).ReshapeToUint32s()
		mnV0 = mnV0.Min(v0).Min(v2)
		mnV1 = mnV1.Min(v1).Min(v3)
		mxV0 = mxV0.Max(v0).Max(v2)
		mxV1 = mxV1.Max(v1).Max(v3)
		acc0 = acc0.Add(v0.ExtendLo2ToUint64()).Add(v2.ExtendLo2ToUint64())
		acc1 = acc1.Add(v0.HiToLo().ExtendLo2ToUint64()).Add(v2.HiToLo().ExtendLo2ToUint64())
		acc2 = acc2.Add(v1.ExtendLo2ToUint64()).Add(v3.ExtendLo2ToUint64())
		acc3 = acc3.Add(v1.HiToLo().ExtendLo2ToUint64()).Add(v3.HiToLo().ExtendLo2ToUint64())
	}
	for ; i+4 <= count; i += 4 {
		off := i * 4
		v := archsimd.LoadUint8x16Array((*[16]uint8)(data[off : off+16])).ReshapeToUint32s()
		mnV0 = mnV0.Min(v)
		mxV0 = mxV0.Max(v)
		acc0 = acc0.Add(v.ExtendLo2ToUint64())
		acc1 = acc1.Add(v.HiToLo().ExtendLo2ToUint64())
	}
	acc0 = acc0.Add(acc2)
	acc1 = acc1.Add(acc3)
	sum = acc0.GetElem(0) + acc0.GetElem(1) + acc1.GetElem(0) + acc1.GetElem(1)
	mn = uint64(mnV0.Min(mnV1).ReduceMin())
	mx = uint64(mxV0.Max(mxV1).ReduceMax())
	for ; i < count; i++ {
		v := uint64(binary.LittleEndian.Uint32(data[i*4 : i*4+4]))
		sum += v
		if v < mn {
			mn = v
		}
		if v > mx {
			mx = v
		}
	}
	return sum, mn, mx
}

// popcountBytesSIMD counts set bits in data using 4-way unrolled 64-bit POPCNT words
// (on arm64 M-series, scalar OnesCount64 compiles to CNT + UADDLV in 1 cycle).
func popcountBytesSIMD(data []byte) uint64 {
	var t0, t1 uint64
	i := 0
	for ; i+32 <= len(data); i += 32 {
		t0 += uint64(bits.OnesCount64(binary.LittleEndian.Uint64(data[i:i+8]))) +
			uint64(bits.OnesCount64(binary.LittleEndian.Uint64(data[i+16:i+24])))
		t1 += uint64(bits.OnesCount64(binary.LittleEndian.Uint64(data[i+8:i+16]))) +
			uint64(bits.OnesCount64(binary.LittleEndian.Uint64(data[i+24:i+32])))
	}
	total := t0 + t1
	for ; i+8 <= len(data); i += 8 {
		total += uint64(bits.OnesCount64(binary.LittleEndian.Uint64(data[i : i+8])))
	}
	for ; i < len(data); i++ {
		total += uint64(bits.OnesCount8(data[i]))
	}
	return total
}
