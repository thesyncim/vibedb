//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package storeio

import (
	"encoding/binary"
	"math/bits"
	"simd/archsimd"
)

// sumMinMaxPacked8SIMD computes exact unsigned sum, min, and max of count
// 8-bit packed FOR deltas using NEON widened lane accumulation (overflow-free
// for any count <= 2^48).
func sumMinMaxPacked8SIMD(data []byte, count int) (sum uint64, mn, mx uint64) {
	if count < 16 || len(data) < 16 {
		return sumMinMaxPacked8Scalar(data, count)
	}
	mnV := archsimd.BroadcastUint8x16(0xff)
	mxV := archsimd.Uint8x16{}
	maskFF := archsimd.BroadcastUint16x8(0x00ff)
	var acc0, acc1 archsimd.Uint16x8
	i := 0
	// Process 16 bytes at a time; Uint16x8.ReduceSum returns uint16, so flush
	// every 32 steps (max total = 8 * 255 * 32 = 65280 <= 65535).
	const maxSteps = 32
	steps := 0
	for ; i+16 <= count; i += 16 {
		v := archsimd.LoadUint8x16Array((*[16]uint8)(data[i : i+16]))
		mnV = mnV.Min(v)
		mxV = mxV.Max(v)
		w16 := v.ReshapeToUint16s()
		acc0 = acc0.Add(w16.And(maskFF))
		acc1 = acc1.Add(w16.ShiftAllRight(8))
		steps++
		if steps == maxSteps {
			sum += uint64(acc0.ReduceSum()) + uint64(acc1.ReduceSum())
			acc0 = archsimd.Uint16x8{}
			acc1 = archsimd.Uint16x8{}
			steps = 0
		}
	}
	if steps > 0 {
		sum += uint64(acc0.ReduceSum()) + uint64(acc1.ReduceSum())
	}
	mn = uint64(mnV.ReduceMin())
	mx = uint64(mxV.ReduceMax())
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
// little-endian 16-bit packed FOR deltas using NEON lane accumulation.
func sumMinMaxPacked16SIMD(data []byte, count int) (sum uint64, mn, mx uint64) {
	if count < 8 || len(data) < 16 {
		return sumMinMaxPacked16Scalar(data, count)
	}
	mnV := archsimd.BroadcastUint16x8(0xffff)
	mxV := archsimd.Uint16x8{}
	maskFFFF := archsimd.BroadcastUint32x4(0x0000ffff)
	var acc0, acc1 archsimd.Uint32x4
	i := 0
	// Uint32x4.ReduceSum returns uint32, so flush every 16384 steps
	// (max total = 4 * 65535 * 16384 = 4294901760 <= math.MaxUint32).
	const maxSteps = 16384
	steps := 0
	for ; i+8 <= count; i += 8 {
		off := i * 2
		v := archsimd.LoadUint8x16Array((*[16]uint8)(data[off : off+16])).ReshapeToUint16s()
		mnV = mnV.Min(v)
		mxV = mxV.Max(v)
		w32 := v.ReshapeToUint32s()
		acc0 = acc0.Add(w32.And(maskFFFF))
		acc1 = acc1.Add(w32.ShiftAllRight(16))
		steps++
		if steps == maxSteps {
			sum += uint64(acc0.ReduceSum()) + uint64(acc1.ReduceSum())
			acc0 = archsimd.Uint32x4{}
			acc1 = archsimd.Uint32x4{}
			steps = 0
		}
	}
	if steps > 0 {
		sum += uint64(acc0.ReduceSum()) + uint64(acc1.ReduceSum())
	}
	mn = uint64(mnV.ReduceMin())
	mx = uint64(mxV.ReduceMax())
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

// popcountBytesSIMD counts set bits in data using unrolled 64-bit POPCNT words
// (on arm64 M-series, scalar OnesCount64 compiles to CNT + UADDLV in 1 cycle).
func popcountBytesSIMD(data []byte) uint64 {
	var total uint64
	i := 0
	for ; i+16 <= len(data); i += 16 {
		total += uint64(bits.OnesCount64(binary.LittleEndian.Uint64(data[i:i+8]))) +
			uint64(bits.OnesCount64(binary.LittleEndian.Uint64(data[i+8:i+16])))
	}
	for ; i+8 <= len(data); i += 8 {
		total += uint64(bits.OnesCount64(binary.LittleEndian.Uint64(data[i : i+8])))
	}
	for ; i < len(data); i++ {
		total += uint64(bits.OnesCount8(data[i]))
	}
	return total
}
