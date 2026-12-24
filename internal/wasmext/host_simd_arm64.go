//go:build !nowasm && go1.27 && !go1.28 && goexperiment.simd && arm64

package wasmext

import (
	"encoding/binary"
	"math"
	"simd/archsimd"
)

// Hardware ARM64 NEON 4x-unrolled (16 float32s / 64 bytes per iteration) vector
// kernels operating directly on WASM linear memory bytes with zero unsafe.

func dotF32Bytes(a, b []byte) float32 {
	n := len(a)
	if n < 16 {
		return dotF32BytesScalar(a, b)
	}
	var acc0, acc1, acc2, acc3 archsimd.Float32x4
	i := 0
	for ; i+64 <= n; i += 64 {
		a0 := archsimd.LoadUint8x16(a[i : i+16]).ReshapeToUint32s().BitsToFloat32()
		b0 := archsimd.LoadUint8x16(b[i : i+16]).ReshapeToUint32s().BitsToFloat32()
		acc0 = a0.MulAdd(b0, acc0)

		a1 := archsimd.LoadUint8x16(a[i+16 : i+32]).ReshapeToUint32s().BitsToFloat32()
		b1 := archsimd.LoadUint8x16(b[i+16 : i+32]).ReshapeToUint32s().BitsToFloat32()
		acc1 = a1.MulAdd(b1, acc1)

		a2 := archsimd.LoadUint8x16(a[i+32 : i+48]).ReshapeToUint32s().BitsToFloat32()
		b2 := archsimd.LoadUint8x16(b[i+32 : i+48]).ReshapeToUint32s().BitsToFloat32()
		acc2 = a2.MulAdd(b2, acc2)

		a3 := archsimd.LoadUint8x16(a[i+48 : i+64]).ReshapeToUint32s().BitsToFloat32()
		b3 := archsimd.LoadUint8x16(b[i+48 : i+64]).ReshapeToUint32s().BitsToFloat32()
		acc3 = a3.MulAdd(b3, acc3)
	}
	acc0 = acc0.Add(acc1).Add(acc2.Add(acc3))
	for ; i+16 <= n; i += 16 {
		a0 := archsimd.LoadUint8x16(a[i : i+16]).ReshapeToUint32s().BitsToFloat32()
		b0 := archsimd.LoadUint8x16(b[i : i+16]).ReshapeToUint32s().BitsToFloat32()
		acc0 = a0.MulAdd(b0, acc0)
	}
	var lanes [4]float32
	acc0.StoreArray(&lanes)
	sum := (lanes[0] + lanes[1]) + (lanes[2] + lanes[3])
	for ; i+4 <= n; i += 4 {
		sum += math.Float32frombits(binary.LittleEndian.Uint32(a[i:i+4])) *
			math.Float32frombits(binary.LittleEndian.Uint32(b[i:i+4]))
	}
	return sum
}

func cosineF32Bytes(a, b []byte) float32 {
	n := len(a)
	if n < 16 {
		return cosineF32BytesScalar(a, b)
	}
	var vDot0, vDot1, vNA0, vNA1, vNB0, vNB1 archsimd.Float32x4
	i := 0
	for ; i+32 <= n; i += 32 {
		a0 := archsimd.LoadUint8x16(a[i : i+16]).ReshapeToUint32s().BitsToFloat32()
		b0 := archsimd.LoadUint8x16(b[i : i+16]).ReshapeToUint32s().BitsToFloat32()
		vDot0 = a0.MulAdd(b0, vDot0)
		vNA0 = a0.MulAdd(a0, vNA0)
		vNB0 = b0.MulAdd(b0, vNB0)

		a1 := archsimd.LoadUint8x16(a[i+16 : i+32]).ReshapeToUint32s().BitsToFloat32()
		b1 := archsimd.LoadUint8x16(b[i+16 : i+32]).ReshapeToUint32s().BitsToFloat32()
		vDot1 = a1.MulAdd(b1, vDot1)
		vNA1 = a1.MulAdd(a1, vNA1)
		vNB1 = b1.MulAdd(b1, vNB1)
	}
	vDot0 = vDot0.Add(vDot1)
	vNA0 = vNA0.Add(vNA1)
	vNB0 = vNB0.Add(vNB1)
	for ; i+16 <= n; i += 16 {
		a0 := archsimd.LoadUint8x16(a[i : i+16]).ReshapeToUint32s().BitsToFloat32()
		b0 := archsimd.LoadUint8x16(b[i : i+16]).ReshapeToUint32s().BitsToFloat32()
		vDot0 = a0.MulAdd(b0, vDot0)
		vNA0 = a0.MulAdd(a0, vNA0)
		vNB0 = b0.MulAdd(b0, vNB0)
	}
	var ld, lna, lnb [4]float32
	vDot0.StoreArray(&ld)
	vNA0.StoreArray(&lna)
	vNB0.StoreArray(&lnb)
	dot := (ld[0] + ld[1]) + (ld[2] + ld[3])
	na := (lna[0] + lna[1]) + (lna[2] + lna[3])
	nb := (lnb[0] + lnb[1]) + (lnb[2] + lnb[3])
	for ; i+4 <= n; i += 4 {
		af := math.Float32frombits(binary.LittleEndian.Uint32(a[i : i+4]))
		bf := math.Float32frombits(binary.LittleEndian.Uint32(b[i : i+4]))
		dot += af * bf
		na += af * af
		nb += bf * bf
	}
	denom := float32(math.Sqrt(float64(na) * float64(nb)))
	if denom == 0 {
		return 0
	}
	return dot / denom
}

func l2F32Bytes(a, b []byte) float32 {
	n := len(a)
	if n < 16 {
		return l2F32BytesScalar(a, b)
	}
	var acc0, acc1, acc2, acc3 archsimd.Float32x4
	i := 0
	for ; i+64 <= n; i += 64 {
		d0 := archsimd.LoadUint8x16(a[i : i+16]).ReshapeToUint32s().BitsToFloat32().Sub(
			archsimd.LoadUint8x16(b[i : i+16]).ReshapeToUint32s().BitsToFloat32())
		acc0 = d0.MulAdd(d0, acc0)

		d1 := archsimd.LoadUint8x16(a[i+16 : i+32]).ReshapeToUint32s().BitsToFloat32().Sub(
			archsimd.LoadUint8x16(b[i+16 : i+32]).ReshapeToUint32s().BitsToFloat32())
		acc1 = d1.MulAdd(d1, acc1)

		d2 := archsimd.LoadUint8x16(a[i+32 : i+48]).ReshapeToUint32s().BitsToFloat32().Sub(
			archsimd.LoadUint8x16(b[i+32 : i+48]).ReshapeToUint32s().BitsToFloat32())
		acc2 = d2.MulAdd(d2, acc2)

		d3 := archsimd.LoadUint8x16(a[i+48 : i+64]).ReshapeToUint32s().BitsToFloat32().Sub(
			archsimd.LoadUint8x16(b[i+48 : i+64]).ReshapeToUint32s().BitsToFloat32())
		acc3 = d3.MulAdd(d3, acc3)
	}
	acc0 = acc0.Add(acc1).Add(acc2.Add(acc3))
	for ; i+16 <= n; i += 16 {
		d0 := archsimd.LoadUint8x16(a[i : i+16]).ReshapeToUint32s().BitsToFloat32().Sub(
			archsimd.LoadUint8x16(b[i : i+16]).ReshapeToUint32s().BitsToFloat32())
		acc0 = d0.MulAdd(d0, acc0)
	}
	var lanes [4]float32
	acc0.StoreArray(&lanes)
	sum := (lanes[0] + lanes[1]) + (lanes[2] + lanes[3])
	for ; i+4 <= n; i += 4 {
		d := math.Float32frombits(binary.LittleEndian.Uint32(a[i:i+4])) -
			math.Float32frombits(binary.LittleEndian.Uint32(b[i:i+4]))
		sum += d * d
	}
	return sum
}

// Zero-unsafe ARM64 NEON 4x-unrolled (64 bytes/iter) typed-slice <-> WASM linear
// memory pack/unpack helpers.

func packI64ToLE(dst []byte, src []int64) {
	n := len(src)
	i := 0
	for ; i+8 <= n; i += 8 {
		archsimd.LoadInt64x2(src[i : i+2]).ToBits().ReshapeToUint8s().Store(dst[i*8 : i*8+16])
		archsimd.LoadInt64x2(src[i+2 : i+4]).ToBits().ReshapeToUint8s().Store(dst[i*8+16 : i*8+32])
		archsimd.LoadInt64x2(src[i+4 : i+6]).ToBits().ReshapeToUint8s().Store(dst[i*8+32 : i*8+48])
		archsimd.LoadInt64x2(src[i+6 : i+8]).ToBits().ReshapeToUint8s().Store(dst[i*8+48 : i*8+64])
	}
	for ; i+2 <= n; i += 2 {
		archsimd.LoadInt64x2(src[i : i+2]).ToBits().ReshapeToUint8s().Store(dst[i*8 : i*8+16])
	}
	if i < n {
		binary.LittleEndian.PutUint64(dst[i*8:i*8+8], uint64(src[i]))
	}
}

func unpackLEToI64(dst []int64, src []byte) {
	n := len(dst)
	i := 0
	for ; i+8 <= n; i += 8 {
		archsimd.LoadUint8x16(src[i*8 : i*8+16]).ReshapeToUint64s().BitsToInt64().Store(dst[i : i+2])
		archsimd.LoadUint8x16(src[i*8+16 : i*8+32]).ReshapeToUint64s().BitsToInt64().Store(dst[i+2 : i+4])
		archsimd.LoadUint8x16(src[i*8+32 : i*8+48]).ReshapeToUint64s().BitsToInt64().Store(dst[i+4 : i+6])
		archsimd.LoadUint8x16(src[i*8+48 : i*8+64]).ReshapeToUint64s().BitsToInt64().Store(dst[i+6 : i+8])
	}
	for ; i+2 <= n; i += 2 {
		archsimd.LoadUint8x16(src[i*8 : i*8+16]).ReshapeToUint64s().BitsToInt64().Store(dst[i : i+2])
	}
	if i < n {
		dst[i] = int64(binary.LittleEndian.Uint64(src[i*8 : i*8+8]))
	}
}

func packF64ToLE(dst []byte, src []float64) {
	n := len(src)
	i := 0
	for ; i+8 <= n; i += 8 {
		archsimd.LoadFloat64x2(src[i : i+2]).ToBits().ReshapeToUint8s().Store(dst[i*8 : i*8+16])
		archsimd.LoadFloat64x2(src[i+2 : i+4]).ToBits().ReshapeToUint8s().Store(dst[i*8+16 : i*8+32])
		archsimd.LoadFloat64x2(src[i+4 : i+6]).ToBits().ReshapeToUint8s().Store(dst[i*8+32 : i*8+48])
		archsimd.LoadFloat64x2(src[i+6 : i+8]).ToBits().ReshapeToUint8s().Store(dst[i*8+48 : i*8+64])
	}
	for ; i+2 <= n; i += 2 {
		archsimd.LoadFloat64x2(src[i : i+2]).ToBits().ReshapeToUint8s().Store(dst[i*8 : i*8+16])
	}
	if i < n {
		binary.LittleEndian.PutUint64(dst[i*8:i*8+8], math.Float64bits(src[i]))
	}
}

func unpackLEToF64(dst []float64, src []byte) {
	n := len(dst)
	i := 0
	for ; i+8 <= n; i += 8 {
		archsimd.LoadUint8x16(src[i*8 : i*8+16]).ReshapeToUint64s().BitsToFloat64().Store(dst[i : i+2])
		archsimd.LoadUint8x16(src[i*8+16 : i*8+32]).ReshapeToUint64s().BitsToFloat64().Store(dst[i+2 : i+4])
		archsimd.LoadUint8x16(src[i*8+32 : i*8+48]).ReshapeToUint64s().BitsToFloat64().Store(dst[i+4 : i+6])
		archsimd.LoadUint8x16(src[i*8+48 : i*8+64]).ReshapeToUint64s().BitsToFloat64().Store(dst[i+6 : i+8])
	}
	for ; i+2 <= n; i += 2 {
		archsimd.LoadUint8x16(src[i*8 : i*8+16]).ReshapeToUint64s().BitsToFloat64().Store(dst[i : i+2])
	}
	if i < n {
		dst[i] = math.Float64frombits(binary.LittleEndian.Uint64(src[i*8 : i*8+8]))
	}
}

func packF32ToLE(dst []byte, src []float32) {
	n := len(src)
	i := 0
	for ; i+16 <= n; i += 16 {
		archsimd.LoadFloat32x4(src[i : i+4]).ToBits().ReshapeToUint8s().Store(dst[i*4 : i*4+16])
		archsimd.LoadFloat32x4(src[i+4 : i+8]).ToBits().ReshapeToUint8s().Store(dst[i*4+16 : i*4+32])
		archsimd.LoadFloat32x4(src[i+8 : i+12]).ToBits().ReshapeToUint8s().Store(dst[i*4+32 : i*4+48])
		archsimd.LoadFloat32x4(src[i+12 : i+16]).ToBits().ReshapeToUint8s().Store(dst[i*4+48 : i*4+64])
	}
	for ; i+4 <= n; i += 4 {
		archsimd.LoadFloat32x4(src[i : i+4]).ToBits().ReshapeToUint8s().Store(dst[i*4 : i*4+16])
	}
	for ; i < n; i++ {
		binary.LittleEndian.PutUint32(dst[i*4:i*4+4], math.Float32bits(src[i]))
	}
}

func unpackLEToF32(dst []float32, src []byte) {
	n := len(dst)
	i := 0
	for ; i+16 <= n; i += 16 {
		archsimd.LoadUint8x16(src[i*4 : i*4+16]).ReshapeToUint32s().BitsToFloat32().Store(dst[i : i+4])
		archsimd.LoadUint8x16(src[i*4+16 : i*4+32]).ReshapeToUint32s().BitsToFloat32().Store(dst[i+4 : i+8])
		archsimd.LoadUint8x16(src[i*4+32 : i*4+48]).ReshapeToUint32s().BitsToFloat32().Store(dst[i+8 : i+12])
		archsimd.LoadUint8x16(src[i*4+48 : i*4+64]).ReshapeToUint32s().BitsToFloat32().Store(dst[i+12 : i+16])
	}
	for ; i+4 <= n; i += 4 {
		archsimd.LoadUint8x16(src[i*4 : i*4+16]).ReshapeToUint32s().BitsToFloat32().Store(dst[i : i+4])
	}
	for ; i < n; i++ {
		dst[i] = math.Float32frombits(binary.LittleEndian.Uint32(src[i*4 : i*4+4]))
	}
}
