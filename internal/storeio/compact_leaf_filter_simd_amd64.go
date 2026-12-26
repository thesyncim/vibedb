//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package storeio

import (
	"encoding/binary"
	"math/bits"
	"simd/archsimd"
)

func sumMinMaxPacked8SIMD(data []byte, count int) (sum uint64, mn, mx uint64) {
	if count < 16 || len(data) < 16 {
		return sumMinMaxPacked8Scalar(data, count)
	}
	mnV := archsimd.BroadcastUint8x16(0xff)
	mxV := archsimd.Uint8x16{}
	i := 0
	for ; i+16 <= count; i += 16 {
		v := archsimd.LoadUint8x16Array((*[16]uint8)(data[i : i+16]))
		mnV = mnV.Min(v)
		mxV = mxV.Max(v)
		// Exact unsigned byte sum using two uint64 loads + horizontal scalar sum
		// (AVX2 archsimd lane min/max are vectorized; keep exact zero-overflow sum).
		lo := binary.LittleEndian.Uint64(data[i : i+8])
		hi := binary.LittleEndian.Uint64(data[i+8 : i+16])
		sum += uint64(lo&0xff) + uint64((lo>>8)&0xff) + uint64((lo>>16)&0xff) + uint64((lo>>24)&0xff) +
			uint64((lo>>32)&0xff) + uint64((lo>>40)&0xff) + uint64((lo>>48)&0xff) + uint64(lo>>56) +
			uint64(hi&0xff) + uint64((hi>>8)&0xff) + uint64((hi>>16)&0xff) + uint64((hi>>24)&0xff) +
			uint64((hi>>32)&0xff) + uint64((hi>>40)&0xff) + uint64((hi>>48)&0xff) + uint64(hi>>56)
	}
	mn = uint64(mnV.GetElem(0))
	mx = uint64(mxV.GetElem(0))
	for lane := uint8(1); lane < 16; lane++ {
		if a := uint64(mnV.GetElem(lane)); a < mn {
			mn = a
		}
		if b := uint64(mxV.GetElem(lane)); b > mx {
			mx = b
		}
	}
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

func sumMinMaxPacked16SIMD(data []byte, count int) (sum uint64, mn, mx uint64) {
	if count < 8 || len(data) < 16 {
		return sumMinMaxPacked16Scalar(data, count)
	}
	mnV := archsimd.BroadcastUint16x8(0xffff)
	mxV := archsimd.Uint16x8{}
	i := 0
	for ; i+8 <= count; i += 8 {
		off := i * 2
		v := archsimd.LoadUint8x16Array((*[16]uint8)(data[off : off+16])).ReshapeToUint16s()
		mnV = mnV.Min(v)
		mxV = mxV.Max(v)
		sum += uint64(binary.LittleEndian.Uint16(data[off:off+2])) +
			uint64(binary.LittleEndian.Uint16(data[off+2:off+4])) +
			uint64(binary.LittleEndian.Uint16(data[off+4:off+6])) +
			uint64(binary.LittleEndian.Uint16(data[off+6:off+8])) +
			uint64(binary.LittleEndian.Uint16(data[off+8:off+10])) +
			uint64(binary.LittleEndian.Uint16(data[off+10:off+12])) +
			uint64(binary.LittleEndian.Uint16(data[off+12:off+14])) +
			uint64(binary.LittleEndian.Uint16(data[off+14:off+16]))
	}
	mn = uint64(mnV.GetElem(0))
	mx = uint64(mxV.GetElem(0))
	for lane := uint8(1); lane < 8; lane++ {
		if a := uint64(mnV.GetElem(lane)); a < mn {
			mn = a
		}
		if b := uint64(mxV.GetElem(lane)); b > mx {
			mx = b
		}
	}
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

func sumMinMaxPacked32SIMD(data []byte, count int) (sum uint64, mn, mx uint64) {
	if count < 4 || len(data) < 16 {
		return sumMinMaxPacked32Scalar(data, count)
	}
	mnV := archsimd.BroadcastUint32x4(0xffffffff)
	mxV := archsimd.Uint32x4{}
	i := 0
	for ; i+4 <= count; i += 4 {
		off := i * 4
		v := archsimd.LoadUint8x16Array((*[16]uint8)(data[off : off+16])).ReshapeToUint32s()
		mnV = mnV.Min(v)
		mxV = mxV.Max(v)
		sum += uint64(binary.LittleEndian.Uint32(data[off:off+4])) +
			uint64(binary.LittleEndian.Uint32(data[off+4:off+8])) +
			uint64(binary.LittleEndian.Uint32(data[off+8:off+12])) +
			uint64(binary.LittleEndian.Uint32(data[off+12:off+16]))
	}
	mn = uint64(mnV.GetElem(0))
	mx = uint64(mxV.GetElem(0))
	for lane := uint8(1); lane < 4; lane++ {
		if a := uint64(mnV.GetElem(lane)); a < mn {
			mn = a
		}
		if b := uint64(mxV.GetElem(lane)); b > mx {
			mx = b
		}
	}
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

func popcountBytesSIMD(data []byte) uint64 {
	var total uint64
	i := 0
	for ; i+8 <= len(data); i += 8 {
		total += uint64(bits.OnesCount64(binary.LittleEndian.Uint64(data[i : i+8])))
	}
	for ; i < len(data); i++ {
		total += uint64(bits.OnesCount8(data[i]))
	}
	return total
}
