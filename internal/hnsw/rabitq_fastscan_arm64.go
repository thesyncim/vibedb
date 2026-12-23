//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package hnsw

import (
	"math/bits"
	"simd/archsimd"
	"unsafe"
)

// rabitqFastScan4Impl scores 4 contiguous RaBitQ code vectors simultaneously,
// loading each query bit-plane vector ONCE per 128 dimensions (4x fewer query
// loads than single-vector scoring) and accumulating in Uint8x16 lanes for up
// to 15 iterations (15 * 8 = 120 <= 255, zero overflow) before calling
// ReduceSum (addv.16b) — cutting cross-lane reductions by up to 15x.
func rabitqFastScan4Impl(codes4, planes []uint64, words int, out *[4]uint32) {
	if words < 2 {
		rabitqFastScan4Scalar(codes4, planes, words, out)
		return
	}
	var t [4][4]uint32 // [vec][plane]
	if len(planes) < 4*words || len(codes4) < 4*words {
		rabitqFastScan4Scalar(codes4, planes, words, out)
		return
	}
	p0Base := unsafe.Pointer(&planes[0])
	p1Base := unsafe.Pointer(&planes[words])
	p2Base := unsafe.Pointer(&planes[2*words])
	p3Base := unsafe.Pointer(&planes[3*words])
	c0Base := unsafe.Pointer(&codes4[0])
	c1Base := unsafe.Pointer(&codes4[words])
	c2Base := unsafe.Pointer(&codes4[2*words])
	c3Base := unsafe.Pointer(&codes4[3*words])

	w := 0
	for w+2 <= words {
		var a00, a01, a02, a03 archsimd.Uint8x16
		var a10, a11, a12, a13 archsimd.Uint8x16
		var a20, a21, a22, a23 archsimd.Uint8x16
		var a30, a31, a32, a33 archsimd.Uint8x16
		steps := 0
		for ; steps < 15 && w+2 <= words; steps, w = steps+1, w+2 {
			off := uintptr(w) * 8
			v0 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(p0Base, off)))
			v1 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(p1Base, off)))
			v2 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(p2Base, off)))
			v3 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(p3Base, off)))

			d0 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(c0Base, off)))
			a00 = a00.Add(d0.And(v0).OnesCount())
			a01 = a01.Add(d0.And(v1).OnesCount())
			a02 = a02.Add(d0.And(v2).OnesCount())
			a03 = a03.Add(d0.And(v3).OnesCount())

			d1 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(c1Base, off)))
			a10 = a10.Add(d1.And(v0).OnesCount())
			a11 = a11.Add(d1.And(v1).OnesCount())
			a12 = a12.Add(d1.And(v2).OnesCount())
			a13 = a13.Add(d1.And(v3).OnesCount())

			d2 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(c2Base, off)))
			a20 = a20.Add(d2.And(v0).OnesCount())
			a21 = a21.Add(d2.And(v1).OnesCount())
			a22 = a22.Add(d2.And(v2).OnesCount())
			a23 = a23.Add(d2.And(v3).OnesCount())

			d3 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(c3Base, off)))
			a30 = a30.Add(d3.And(v0).OnesCount())
			a31 = a31.Add(d3.And(v1).OnesCount())
			a32 = a32.Add(d3.And(v2).OnesCount())
			a33 = a33.Add(d3.And(v3).OnesCount())
		}
		var b [16]uint8
		flush := func(v archsimd.Uint8x16) uint32 {
			v.StoreArray(&b)
			return uint32(b[0]) + uint32(b[1]) + uint32(b[2]) + uint32(b[3]) +
				uint32(b[4]) + uint32(b[5]) + uint32(b[6]) + uint32(b[7]) +
				uint32(b[8]) + uint32(b[9]) + uint32(b[10]) + uint32(b[11]) +
				uint32(b[12]) + uint32(b[13]) + uint32(b[14]) + uint32(b[15])
		}
		t[0][0] += flush(a00)
		t[0][1] += flush(a01)
		t[0][2] += flush(a02)
		t[0][3] += flush(a03)
		t[1][0] += flush(a10)
		t[1][1] += flush(a11)
		t[1][2] += flush(a12)
		t[1][3] += flush(a13)
		t[2][0] += flush(a20)
		t[2][1] += flush(a21)
		t[2][2] += flush(a22)
		t[2][3] += flush(a23)
		t[3][0] += flush(a30)
		t[3][1] += flush(a31)
		t[3][2] += flush(a32)
		t[3][3] += flush(a33)
	}
	if w < words {
		q0 := planes[w]
		q1 := planes[words+w]
		q2 := planes[2*words+w]
		q3 := planes[3*words+w]
		for j, cv := range [4]uint64{codes4[w], codes4[words+w], codes4[2*words+w], codes4[3*words+w]} {
			t[j][0] += uint32(bits.OnesCount64(cv & q0))
			t[j][1] += uint32(bits.OnesCount64(cv & q1))
			t[j][2] += uint32(bits.OnesCount64(cv & q2))
			t[j][3] += uint32(bits.OnesCount64(cv & q3))
		}
	}
	for j := range 4 {
		out[j] = t[j][0] + (t[j][1] << 1) + (t[j][2] << 2) + (t[j][3] << 3)
	}
}

// rabitqLUTScan16Impl scores 16 RaBitQ-ex vectors simultaneously via NEON
// TBL.16B (LookupOrZero), accumulating into Uint16x8 lanes with periodic flush
// every 128 byteGroups (128 * 2 * 255 = 65,280 <= 65,535 — zero overflow).
// Matches rabitqLUTScan16Scalar bit-for-bit.
func rabitqLUTScan16Impl(blk, lut []byte, byteGroups int, out *[16]uint32) {
	*out = [16]uint32{}
	if byteGroups <= 0 || len(blk) < byteGroups*16 || len(lut) < byteGroups*32 {
		return
	}
	mask0F := archsimd.BroadcastUint8x16(0x0f)
	blkBase := unsafe.Pointer(&blk[0])
	lutBase := unsafe.Pointer(&lut[0])
	g := 0
	for g < byteGroups {
		var accLo, accHi archsimd.Uint16x8
		end := min(g+128, byteGroups)
		for ; g < end; g++ {
			bOff := uintptr(g) * 16
			lOff := uintptr(g) * 32
			packed := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(blkBase, bOff)))
			tabLo := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(lutBase, lOff)))
			tabHi := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(lutBase, lOff+16)))

			rLo := tabLo.LookupOrZero(packed.And(mask0F))
			rHi := tabHi.LookupOrZero(packed.ShiftAllRight(4))

			accLo = accLo.Add(rLo.ExtendLo8ToUint16()).Add(rHi.ExtendLo8ToUint16())
			accHi = accHi.Add(rLo.ConcatShiftBytesRight(rLo, 8).ExtendLo8ToUint16()).
				Add(rHi.ConcatShiftBytesRight(rHi, 8).ExtendLo8ToUint16())
		}
		var lo, hi [8]uint16
		accLo.StoreArray(&lo)
		accHi.StoreArray(&hi)
		for i := range 8 {
			out[i] += uint32(lo[i])
			out[8+i] += uint32(hi[i])
		}
	}
}
