//go:build !nowasm && go1.27 && !go1.28 && goexperiment.simd && amd64

package wasmext

import (
	"encoding/binary"
	"math"
	"simd/archsimd"
)

// Hardware AMD64 256-bit AVX2 (+FMA when present) 4x-unrolled (32 float32s /
// 128 bytes per iteration) vector kernels directly over WASM linear memory
// with zero unsafe and automatic fallback on pre-AVX2 CPUs.

var (
	hostAMD64AVX2 = archsimd.X86.AVX2()
	hostAMD64FMA  = archsimd.X86.FMA()
)

func dotF32Bytes(a, b []byte) float32 {
	n := len(a)
	if !hostAMD64AVX2 || n < 32 {
		return dotF32BytesScalar(a, b)
	}
	var acc0, acc1, acc2, acc3 archsimd.Float32x8
	i := 0
	if hostAMD64FMA {
		for ; i+128 <= n; i += 128 {
			acc0 = archsimd.LoadUint8x32(a[i:i+32]).AsFloat32x8().MulAdd(archsimd.LoadUint8x32(b[i:i+32]).AsFloat32x8(), acc0)
			acc1 = archsimd.LoadUint8x32(a[i+32:i+64]).AsFloat32x8().MulAdd(archsimd.LoadUint8x32(b[i+32:i+64]).AsFloat32x8(), acc1)
			acc2 = archsimd.LoadUint8x32(a[i+64:i+96]).AsFloat32x8().MulAdd(archsimd.LoadUint8x32(b[i+64:i+96]).AsFloat32x8(), acc2)
			acc3 = archsimd.LoadUint8x32(a[i+96:i+128]).AsFloat32x8().MulAdd(archsimd.LoadUint8x32(b[i+96:i+128]).AsFloat32x8(), acc3)
		}
		acc0 = acc0.Add(acc1).Add(acc2.Add(acc3))
		for ; i+32 <= n; i += 32 {
			acc0 = archsimd.LoadUint8x32(a[i:i+32]).AsFloat32x8().MulAdd(archsimd.LoadUint8x32(b[i:i+32]).AsFloat32x8(), acc0)
		}
	} else {
		for ; i+128 <= n; i += 128 {
			acc0 = acc0.Add(archsimd.LoadUint8x32(a[i : i+32]).AsFloat32x8().Mul(archsimd.LoadUint8x32(b[i : i+32]).AsFloat32x8()))
			acc1 = acc1.Add(archsimd.LoadUint8x32(a[i+32 : i+64]).AsFloat32x8().Mul(archsimd.LoadUint8x32(b[i+32 : i+64]).AsFloat32x8()))
			acc2 = acc2.Add(archsimd.LoadUint8x32(a[i+64 : i+96]).AsFloat32x8().Mul(archsimd.LoadUint8x32(b[i+64 : i+96]).AsFloat32x8()))
			acc3 = acc3.Add(archsimd.LoadUint8x32(a[i+96 : i+128]).AsFloat32x8().Mul(archsimd.LoadUint8x32(b[i+96 : i+128]).AsFloat32x8()))
		}
		acc0 = acc0.Add(acc1).Add(acc2.Add(acc3))
		for ; i+32 <= n; i += 32 {
			acc0 = acc0.Add(archsimd.LoadUint8x32(a[i : i+32]).AsFloat32x8().Mul(archsimd.LoadUint8x32(b[i : i+32]).AsFloat32x8()))
		}
	}
	var lanes [8]float32
	acc0.StoreArray(&lanes)
	sum := ((lanes[0] + lanes[1]) + (lanes[2] + lanes[3])) + ((lanes[4] + lanes[5]) + (lanes[6] + lanes[7]))
	for ; i+4 <= n; i += 4 {
		sum += math.Float32frombits(binary.LittleEndian.Uint32(a[i:i+4])) *
			math.Float32frombits(binary.LittleEndian.Uint32(b[i:i+4]))
	}
	archsimd.ClearAVXUpperBits()
	return sum
}

func cosineF32Bytes(a, b []byte) float32 {
	n := len(a)
	if !hostAMD64AVX2 || n < 32 {
		return cosineF32BytesScalar(a, b)
	}
	var vDot, vNA, vNB archsimd.Float32x8
	i := 0
	if hostAMD64FMA {
		for ; i+32 <= n; i += 32 {
			va := archsimd.LoadUint8x32(a[i : i+32]).AsFloat32x8()
			vb := archsimd.LoadUint8x32(b[i : i+32]).AsFloat32x8()
			vDot = va.MulAdd(vb, vDot)
			vNA = va.MulAdd(va, vNA)
			vNB = vb.MulAdd(vb, vNB)
		}
	} else {
		for ; i+32 <= n; i += 32 {
			va := archsimd.LoadUint8x32(a[i : i+32]).AsFloat32x8()
			vb := archsimd.LoadUint8x32(b[i : i+32]).AsFloat32x8()
			vDot = vDot.Add(va.Mul(vb))
			vNA = vNA.Add(va.Mul(va))
			vNB = vNB.Add(vb.Mul(vb))
		}
	}
	var ld, lna, lnb [8]float32
	vDot.StoreArray(&ld)
	vNA.StoreArray(&lna)
	vNB.StoreArray(&lnb)
	dot := ((ld[0] + ld[1]) + (ld[2] + ld[3])) + ((ld[4] + ld[5]) + (ld[6] + ld[7]))
	na := ((lna[0] + lna[1]) + (lna[2] + lna[3])) + ((lna[4] + lna[5]) + (lna[6] + lna[7]))
	nb := ((lnb[0] + lnb[1]) + (lnb[2] + lnb[3])) + ((lnb[4] + lnb[5]) + (lnb[6] + lnb[7]))
	for ; i+4 <= n; i += 4 {
		af := math.Float32frombits(binary.LittleEndian.Uint32(a[i : i+4]))
		bf := math.Float32frombits(binary.LittleEndian.Uint32(b[i : i+4]))
		dot += af * bf
		na += af * af
		nb += bf * bf
	}
	denom := float32(math.Sqrt(float64(na) * float64(nb)))
	if denom == 0 {
		archsimd.ClearAVXUpperBits()
		return 0
	}
	archsimd.ClearAVXUpperBits()
	return dot / denom
}

func l2F32Bytes(a, b []byte) float32 {
	n := len(a)
	if !hostAMD64AVX2 || n < 32 {
		return l2F32BytesScalar(a, b)
	}
	var acc0, acc1 archsimd.Float32x8
	i := 0
	if hostAMD64FMA {
		for ; i+64 <= n; i += 64 {
			d0 := archsimd.LoadUint8x32(a[i : i+32]).AsFloat32x8().Sub(archsimd.LoadUint8x32(b[i : i+32]).AsFloat32x8())
			acc0 = d0.MulAdd(d0, acc0)
			d1 := archsimd.LoadUint8x32(a[i+32 : i+64]).AsFloat32x8().Sub(archsimd.LoadUint8x32(b[i+32 : i+64]).AsFloat32x8())
			acc1 = d1.MulAdd(d1, acc1)
		}
		acc0 = acc0.Add(acc1)
		for ; i+32 <= n; i += 32 {
			d0 := archsimd.LoadUint8x32(a[i : i+32]).AsFloat32x8().Sub(archsimd.LoadUint8x32(b[i : i+32]).AsFloat32x8())
			acc0 = d0.MulAdd(d0, acc0)
		}
	} else {
		for ; i+32 <= n; i += 32 {
			d0 := archsimd.LoadUint8x32(a[i : i+32]).AsFloat32x8().Sub(archsimd.LoadUint8x32(b[i : i+32]).AsFloat32x8())
			acc0 = acc0.Add(d0.Mul(d0))
		}
	}
	var lanes [8]float32
	acc0.StoreArray(&lanes)
	sum := ((lanes[0] + lanes[1]) + (lanes[2] + lanes[3])) + ((lanes[4] + lanes[5]) + (lanes[6] + lanes[7]))
	for ; i+4 <= n; i += 4 {
		d := math.Float32frombits(binary.LittleEndian.Uint32(a[i:i+4])) -
			math.Float32frombits(binary.LittleEndian.Uint32(b[i:i+4]))
		sum += d * d
	}
	archsimd.ClearAVXUpperBits()
	return sum
}

// Zero-unsafe AMD64 256-bit AVX2 (128 bytes/iter) typed-slice <-> WASM linear
// memory pack/unpack helpers with pre-AVX2 scalar fallback.

func packI64ToLE(dst []byte, src []int64) {
	if !hostAMD64AVX2 {
		packI64ToLEScalar(dst, src)
		return
	}
	n := len(src)
	i := 0
	for ; i+16 <= n; i += 16 {
		archsimd.LoadInt64x4(src[i : i+4]).ToBits().ReshapeToUint8s().Store(dst[i*8 : i*8+32])
		archsimd.LoadInt64x4(src[i+4 : i+8]).ToBits().ReshapeToUint8s().Store(dst[i*8+32 : i*8+64])
		archsimd.LoadInt64x4(src[i+8 : i+12]).ToBits().ReshapeToUint8s().Store(dst[i*8+64 : i*8+96])
		archsimd.LoadInt64x4(src[i+12 : i+16]).ToBits().ReshapeToUint8s().Store(dst[i*8+96 : i*8+128])
	}
	for ; i+4 <= n; i += 4 {
		archsimd.LoadInt64x4(src[i : i+4]).ToBits().ReshapeToUint8s().Store(dst[i*8 : i*8+32])
	}
	for ; i < n; i++ {
		binary.LittleEndian.PutUint64(dst[i*8:i*8+8], uint64(src[i]))
	}
	archsimd.ClearAVXUpperBits()
}

func unpackLEToI64(dst []int64, src []byte) {
	if !hostAMD64AVX2 {
		unpackLEToI64Scalar(dst, src)
		return
	}
	n := len(dst)
	i := 0
	for ; i+16 <= n; i += 16 {
		archsimd.LoadUint8x32(src[i*8 : i*8+32]).ReshapeToUint64s().BitsToInt64().Store(dst[i : i+4])
		archsimd.LoadUint8x32(src[i*8+32 : i*8+64]).ReshapeToUint64s().BitsToInt64().Store(dst[i+4 : i+8])
		archsimd.LoadUint8x32(src[i*8+64 : i*8+96]).ReshapeToUint64s().BitsToInt64().Store(dst[i+8 : i+12])
		archsimd.LoadUint8x32(src[i*8+96 : i*8+128]).ReshapeToUint64s().BitsToInt64().Store(dst[i+12 : i+16])
	}
	for ; i+4 <= n; i += 4 {
		archsimd.LoadUint8x32(src[i*8 : i*8+32]).ReshapeToUint64s().BitsToInt64().Store(dst[i : i+4])
	}
	for ; i < n; i++ {
		dst[i] = int64(binary.LittleEndian.Uint64(src[i*8 : i*8+8]))
	}
	archsimd.ClearAVXUpperBits()
}

func packF64ToLE(dst []byte, src []float64) {
	if !hostAMD64AVX2 {
		packF64ToLEScalar(dst, src)
		return
	}
	n := len(src)
	i := 0
	for ; i+16 <= n; i += 16 {
		archsimd.LoadFloat64x4(src[i : i+4]).ToBits().ReshapeToUint8s().Store(dst[i*8 : i*8+32])
		archsimd.LoadFloat64x4(src[i+4 : i+8]).ToBits().ReshapeToUint8s().Store(dst[i*8+32 : i*8+64])
		archsimd.LoadFloat64x4(src[i+8 : i+12]).ToBits().ReshapeToUint8s().Store(dst[i*8+64 : i*8+96])
		archsimd.LoadFloat64x4(src[i+12 : i+16]).ToBits().ReshapeToUint8s().Store(dst[i*8+96 : i*8+128])
	}
	for ; i+4 <= n; i += 4 {
		archsimd.LoadFloat64x4(src[i : i+4]).ToBits().ReshapeToUint8s().Store(dst[i*8 : i*8+32])
	}
	for ; i < n; i++ {
		binary.LittleEndian.PutUint64(dst[i*8:i*8+8], math.Float64bits(src[i]))
	}
	archsimd.ClearAVXUpperBits()
}

func unpackLEToF64(dst []float64, src []byte) {
	if !hostAMD64AVX2 {
		unpackLEToF64Scalar(dst, src)
		return
	}
	n := len(dst)
	i := 0
	for ; i+16 <= n; i += 16 {
		archsimd.LoadUint8x32(src[i*8 : i*8+32]).ReshapeToUint64s().BitsToFloat64().Store(dst[i : i+4])
		archsimd.LoadUint8x32(src[i*8+32 : i*8+64]).ReshapeToUint64s().BitsToFloat64().Store(dst[i+4 : i+8])
		archsimd.LoadUint8x32(src[i*8+64 : i*8+96]).ReshapeToUint64s().BitsToFloat64().Store(dst[i+8 : i+12])
		archsimd.LoadUint8x32(src[i*8+96 : i*8+128]).ReshapeToUint64s().BitsToFloat64().Store(dst[i+12 : i+16])
	}
	for ; i+4 <= n; i += 4 {
		archsimd.LoadUint8x32(src[i*8 : i*8+32]).ReshapeToUint64s().BitsToFloat64().Store(dst[i : i+4])
	}
	for ; i < n; i++ {
		dst[i] = math.Float64frombits(binary.LittleEndian.Uint64(src[i*8 : i*8+8]))
	}
	archsimd.ClearAVXUpperBits()
}

func packF32ToLE(dst []byte, src []float32) {
	if !hostAMD64AVX2 {
		packF32ToLEScalar(dst, src)
		return
	}
	n := len(src)
	i := 0
	for ; i+32 <= n; i += 32 {
		archsimd.LoadFloat32x8(src[i : i+8]).ToBits().ReshapeToUint8s().Store(dst[i*4 : i*4+32])
		archsimd.LoadFloat32x8(src[i+8 : i+16]).ToBits().ReshapeToUint8s().Store(dst[i*4+32 : i*4+64])
		archsimd.LoadFloat32x8(src[i+16 : i+24]).ToBits().ReshapeToUint8s().Store(dst[i*4+64 : i*4+96])
		archsimd.LoadFloat32x8(src[i+24 : i+32]).ToBits().ReshapeToUint8s().Store(dst[i*4+96 : i*4+128])
	}
	for ; i+8 <= n; i += 8 {
		archsimd.LoadFloat32x8(src[i : i+8]).ToBits().ReshapeToUint8s().Store(dst[i*4 : i*4+32])
	}
	for ; i < n; i++ {
		binary.LittleEndian.PutUint32(dst[i*4:i*4+4], math.Float32bits(src[i]))
	}
	archsimd.ClearAVXUpperBits()
}

func unpackLEToF32(dst []float32, src []byte) {
	if !hostAMD64AVX2 {
		unpackLEToF32Scalar(dst, src)
		return
	}
	n := len(dst)
	i := 0
	for ; i+32 <= n; i += 32 {
		archsimd.LoadUint8x32(src[i*4 : i*4+32]).ReshapeToUint32s().BitsToFloat32().Store(dst[i : i+8])
		archsimd.LoadUint8x32(src[i*4+32 : i*4+64]).ReshapeToUint32s().BitsToFloat32().Store(dst[i+8 : i+16])
		archsimd.LoadUint8x32(src[i*4+64 : i*4+96]).ReshapeToUint32s().BitsToFloat32().Store(dst[i+16 : i+24])
		archsimd.LoadUint8x32(src[i*4+96 : i*4+128]).ReshapeToUint32s().BitsToFloat32().Store(dst[i+24 : i+32])
	}
	for ; i+8 <= n; i += 8 {
		archsimd.LoadUint8x32(src[i*4 : i*4+32]).ReshapeToUint32s().BitsToFloat32().Store(dst[i : i+8])
	}
	for ; i < n; i++ {
		dst[i] = math.Float32frombits(binary.LittleEndian.Uint32(src[i*4 : i*4+4]))
	}
	archsimd.ClearAVXUpperBits()
}
