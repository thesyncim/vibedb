//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package hnsw

import (
	"math/bits"
	"simd/archsimd"
)

// flushRaBitQVec4 widens and combines the 4 bit-plane uint8x16 accumulators
// for one vector into uint16x8, applying weights (1, 2, 4, 8) before a single
// horizontal ReduceSum. Safe after up to 31 loop steps:
// max lane in a_k is 31*8=248 <= 255 -> w_k <= 496 -> weighted <= 15*496=7440 ->
// sum across 8 lanes <= 59,520 <= 65,535 (zero overflow).
func flushRaBitQVec4(a0, a1, a2, a3 archsimd.Uint8x16) uint32 {
	w0 := a0.ExtendLo8ToUint16().Add(a0.HiToLo().ExtendLo8ToUint16())
	w1 := a1.ExtendLo8ToUint16().Add(a1.HiToLo().ExtendLo8ToUint16())
	w2 := a2.ExtendLo8ToUint16().Add(a2.HiToLo().ExtendLo8ToUint16())
	w3 := a3.ExtendLo8ToUint16().Add(a3.HiToLo().ExtendLo8ToUint16())
	return uint32(w0.Add(w1.ShiftAllLeft(1)).Add(w2.ShiftAllLeft(2)).Add(w3.ShiftAllLeft(3)).ReduceSum())
}

// rabitqFastScan4Impl scores 4 contiguous RaBitQ code vectors simultaneously,
// loading each query bit-plane vector ONCE per 128 dimensions (4x fewer query
// loads than single-vector scoring) and accumulating in Uint8x16 lanes for up
// to 31 iterations (31 * 8 = 248 <= 255, zero overflow) before flushing via 4
// weighted Uint16x8 reductions (zero stack spills, 4x fewer reductions).
func rabitqFastScan4Impl(codes4, planes []uint64, words int, out *[4]uint32) {
	if words < 2 || len(planes) < 4*words || len(codes4) < 4*words {
		rabitqFastScan4Scalar(codes4, planes, words, out)
		return
	}
	p0 := planes[0:words:words]
	p1 := planes[words : 2*words : 2*words]
	p2 := planes[2*words : 3*words : 3*words]
	p3 := planes[3*words : 4*words : 4*words]
	c0 := codes4[0:words:words]
	c1 := codes4[words : 2*words : 2*words]
	c2 := codes4[2*words : 3*words : 3*words]
	c3 := codes4[3*words : 4*words : 4*words]

	// Single-chunk fast path for 128-dim (words == 2): no accumulator init/loop.
	if words == 2 {
		v0 := archsimd.LoadUint64x2Array((*[2]uint64)(p0[0:2])).ReshapeToUint8s()
		v1 := archsimd.LoadUint64x2Array((*[2]uint64)(p1[0:2])).ReshapeToUint8s()
		v2 := archsimd.LoadUint64x2Array((*[2]uint64)(p2[0:2])).ReshapeToUint8s()
		v3 := archsimd.LoadUint64x2Array((*[2]uint64)(p3[0:2])).ReshapeToUint8s()

		d0 := archsimd.LoadUint64x2Array((*[2]uint64)(c0[0:2])).ReshapeToUint8s()
		out[0] = flushRaBitQVec4(
			d0.And(v0).OnesCount(),
			d0.And(v1).OnesCount(),
			d0.And(v2).OnesCount(),
			d0.And(v3).OnesCount(),
		)
		d1 := archsimd.LoadUint64x2Array((*[2]uint64)(c1[0:2])).ReshapeToUint8s()
		out[1] = flushRaBitQVec4(
			d1.And(v0).OnesCount(),
			d1.And(v1).OnesCount(),
			d1.And(v2).OnesCount(),
			d1.And(v3).OnesCount(),
		)
		d2 := archsimd.LoadUint64x2Array((*[2]uint64)(c2[0:2])).ReshapeToUint8s()
		out[2] = flushRaBitQVec4(
			d2.And(v0).OnesCount(),
			d2.And(v1).OnesCount(),
			d2.And(v2).OnesCount(),
			d2.And(v3).OnesCount(),
		)
		d3 := archsimd.LoadUint64x2Array((*[2]uint64)(c3[0:2])).ReshapeToUint8s()
		out[3] = flushRaBitQVec4(
			d3.And(v0).OnesCount(),
			d3.And(v1).OnesCount(),
			d3.And(v2).OnesCount(),
			d3.And(v3).OnesCount(),
		)
		return
	}

	var o0, o1, o2, o3 uint32
	done := false
	for !done && len(c0) >= 2 && len(c1) >= 2 && len(c2) >= 2 && len(c3) >= 2 &&
		len(p0) >= 2 && len(p1) >= 2 && len(p2) >= 2 && len(p3) >= 2 {
		var a00, a01, a02, a03 archsimd.Uint8x16
		var a10, a11, a12, a13 archsimd.Uint8x16
		var a20, a21, a22, a23 archsimd.Uint8x16
		var a30, a31, a32, a33 archsimd.Uint8x16
		for steps := 0; steps < 31 &&
			len(c0) >= 2 && len(c1) >= 2 && len(c2) >= 2 && len(c3) >= 2 &&
			len(p0) >= 2 && len(p1) >= 2 && len(p2) >= 2 && len(p3) >= 2; steps++ {
			v0 := archsimd.LoadUint64x2Array((*[2]uint64)(p0[:2])).ReshapeToUint8s()
			v1 := archsimd.LoadUint64x2Array((*[2]uint64)(p1[:2])).ReshapeToUint8s()
			v2 := archsimd.LoadUint64x2Array((*[2]uint64)(p2[:2])).ReshapeToUint8s()
			v3 := archsimd.LoadUint64x2Array((*[2]uint64)(p3[:2])).ReshapeToUint8s()

			d0 := archsimd.LoadUint64x2Array((*[2]uint64)(c0[:2])).ReshapeToUint8s()
			a00 = a00.Add(d0.And(v0).OnesCount())
			a01 = a01.Add(d0.And(v1).OnesCount())
			a02 = a02.Add(d0.And(v2).OnesCount())
			a03 = a03.Add(d0.And(v3).OnesCount())

			d1 := archsimd.LoadUint64x2Array((*[2]uint64)(c1[:2])).ReshapeToUint8s()
			a10 = a10.Add(d1.And(v0).OnesCount())
			a11 = a11.Add(d1.And(v1).OnesCount())
			a12 = a12.Add(d1.And(v2).OnesCount())
			a13 = a13.Add(d1.And(v3).OnesCount())

			d2 := archsimd.LoadUint64x2Array((*[2]uint64)(c2[:2])).ReshapeToUint8s()
			a20 = a20.Add(d2.And(v0).OnesCount())
			a21 = a21.Add(d2.And(v1).OnesCount())
			a22 = a22.Add(d2.And(v2).OnesCount())
			a23 = a23.Add(d2.And(v3).OnesCount())

			d3 := archsimd.LoadUint64x2Array((*[2]uint64)(c3[:2])).ReshapeToUint8s()
			a30 = a30.Add(d3.And(v0).OnesCount())
			a31 = a31.Add(d3.And(v1).OnesCount())
			a32 = a32.Add(d3.And(v2).OnesCount())
			a33 = a33.Add(d3.And(v3).OnesCount())

			if len(c0) <= 2 || len(c1) <= 2 || len(c2) <= 2 || len(c3) <= 2 ||
				len(p0) <= 2 || len(p1) <= 2 || len(p2) <= 2 || len(p3) <= 2 {
				done = true
				break
			}
			p0, p1, p2, p3 = p0[2:], p1[2:], p2[2:], p3[2:]
			c0, c1, c2, c3 = c0[2:], c1[2:], c2[2:], c3[2:]
		}
		o0 += flushRaBitQVec4(a00, a01, a02, a03)
		o1 += flushRaBitQVec4(a10, a11, a12, a13)
		o2 += flushRaBitQVec4(a20, a21, a22, a23)
		o3 += flushRaBitQVec4(a30, a31, a32, a33)
	}
	if !done && len(c0) > 0 && len(c1) > 0 && len(c2) > 0 && len(c3) > 0 &&
		len(p0) > 0 && len(p1) > 0 && len(p2) > 0 && len(p3) > 0 {
		q0, q1, q2, q3 := p0[0], p1[0], p2[0], p3[0]
		cv0, cv1, cv2, cv3 := c0[0], c1[0], c2[0], c3[0]
		o0 += uint32(bits.OnesCount64(cv0&q0) + (bits.OnesCount64(cv0&q1) << 1) + (bits.OnesCount64(cv0&q2) << 2) + (bits.OnesCount64(cv0&q3) << 3))
		o1 += uint32(bits.OnesCount64(cv1&q0) + (bits.OnesCount64(cv1&q1) << 1) + (bits.OnesCount64(cv1&q2) << 2) + (bits.OnesCount64(cv1&q3) << 3))
		o2 += uint32(bits.OnesCount64(cv2&q0) + (bits.OnesCount64(cv2&q1) << 1) + (bits.OnesCount64(cv2&q2) << 2) + (bits.OnesCount64(cv2&q3) << 3))
		o3 += uint32(bits.OnesCount64(cv3&q0) + (bits.OnesCount64(cv3&q1) << 1) + (bits.OnesCount64(cv3&q2) << 2) + (bits.OnesCount64(cv3&q3) << 3))
	}
	out[0], out[1], out[2], out[3] = o0, o1, o2, o3
}

// rabitqLUTScan16Impl scores 16 RaBitQ-ex vectors simultaneously via NEON
// TBL.16B (LookupOrZero), 2x unrolled, accumulating into dual Uint16x8 lanes
// with periodic flush every 256 byteGroups (each accumulator sees <= 128 groups:
// 128 * 2 * 255 = 65,280 <= 65,535 — zero overflow). Matches
// rabitqLUTScan16Scalar bit-for-bit.
func rabitqLUTScan16Impl(blk, lut []byte, byteGroups int, out *[16]uint32) {
	if byteGroups <= 0 || len(blk) < byteGroups*16 || len(lut) < byteGroups*32 {
		*out = [16]uint32{}
		return
	}
	mask0F := archsimd.BroadcastUint8x16(0x0f)
	blk = blk[: byteGroups*16 : byteGroups*16]
	lut = lut[: byteGroups*32 : byteGroups*32]
	if byteGroups <= 256 {
		var accLo0, accHi0, accLo1, accHi1 archsimd.Uint16x8
		b, l := blk, lut
		for len(b) >= 32 && len(l) >= 64 {
			b0 := (*[32]uint8)(b[:32])
			l0 := (*[64]uint8)(l[:64])

			packed0 := archsimd.LoadUint8x16Array((*[16]uint8)(b0[0:16]))
			rLo0 := archsimd.LoadUint8x16Array((*[16]uint8)(l0[0:16])).LookupOrZero(packed0.And(mask0F))
			rHi0 := archsimd.LoadUint8x16Array((*[16]uint8)(l0[16:32])).LookupOrZero(packed0.ShiftAllRight(4))
			accLo0 = accLo0.Add(rLo0.ExtendLo8ToUint16()).Add(rHi0.ExtendLo8ToUint16())
			accHi0 = accHi0.Add(rLo0.HiToLo().ExtendLo8ToUint16()).Add(rHi0.HiToLo().ExtendLo8ToUint16())

			packed1 := archsimd.LoadUint8x16Array((*[16]uint8)(b0[16:32]))
			rLo1 := archsimd.LoadUint8x16Array((*[16]uint8)(l0[32:48])).LookupOrZero(packed1.And(mask0F))
			rHi1 := archsimd.LoadUint8x16Array((*[16]uint8)(l0[48:64])).LookupOrZero(packed1.ShiftAllRight(4))
			accLo1 = accLo1.Add(rLo1.ExtendLo8ToUint16()).Add(rHi1.ExtendLo8ToUint16())
			accHi1 = accHi1.Add(rLo1.HiToLo().ExtendLo8ToUint16()).Add(rHi1.HiToLo().ExtendLo8ToUint16())

			if len(b) <= 32 || len(l) <= 64 {
				b, l = nil, nil
				break
			}
			b = b[32:]
			l = l[64:]
		}
		if len(b) >= 16 && len(l) >= 32 {
			packed := archsimd.LoadUint8x16Array((*[16]uint8)(b[:16]))
			rLo := archsimd.LoadUint8x16Array((*[16]uint8)(l[0:16])).LookupOrZero(packed.And(mask0F))
			rHi := archsimd.LoadUint8x16Array((*[16]uint8)(l[16:32])).LookupOrZero(packed.ShiftAllRight(4))
			accLo0 = accLo0.Add(rLo.ExtendLo8ToUint16()).Add(rHi.ExtendLo8ToUint16())
			accHi0 = accHi0.Add(rLo.HiToLo().ExtendLo8ToUint16()).Add(rHi.HiToLo().ExtendLo8ToUint16())
		}
		var lo0, hi0, lo1, hi1 [8]uint16
		accLo0.StoreArray(&lo0)
		accHi0.StoreArray(&hi0)
		accLo1.StoreArray(&lo1)
		accHi1.StoreArray(&hi1)
		for i := range 8 {
			out[i] = uint32(lo0[i]) + uint32(lo1[i])
			out[8+i] = uint32(hi0[i]) + uint32(hi1[i])
		}
		return
	}
	*out = [16]uint32{}
	remGroups := byteGroups
	b, l := blk, lut
	for remGroups > 0 {
		chunk := min(256, remGroups)
		remGroups -= chunk
		bc := b[: chunk*16 : chunk*16]
		lc := l[: chunk*32 : chunk*32]
		b = b[chunk*16:]
		l = l[chunk*32:]

		var accLo0, accHi0, accLo1, accHi1 archsimd.Uint16x8
		for len(bc) >= 32 && len(lc) >= 64 {
			b0 := (*[32]uint8)(bc[:32])
			l0 := (*[64]uint8)(lc[:64])

			packed0 := archsimd.LoadUint8x16Array((*[16]uint8)(b0[0:16]))
			rLo0 := archsimd.LoadUint8x16Array((*[16]uint8)(l0[0:16])).LookupOrZero(packed0.And(mask0F))
			rHi0 := archsimd.LoadUint8x16Array((*[16]uint8)(l0[16:32])).LookupOrZero(packed0.ShiftAllRight(4))
			accLo0 = accLo0.Add(rLo0.ExtendLo8ToUint16()).Add(rHi0.ExtendLo8ToUint16())
			accHi0 = accHi0.Add(rLo0.HiToLo().ExtendLo8ToUint16()).Add(rHi0.HiToLo().ExtendLo8ToUint16())

			packed1 := archsimd.LoadUint8x16Array((*[16]uint8)(b0[16:32]))
			rLo1 := archsimd.LoadUint8x16Array((*[16]uint8)(l0[32:48])).LookupOrZero(packed1.And(mask0F))
			rHi1 := archsimd.LoadUint8x16Array((*[16]uint8)(l0[48:64])).LookupOrZero(packed1.ShiftAllRight(4))
			accLo1 = accLo1.Add(rLo1.ExtendLo8ToUint16()).Add(rHi1.ExtendLo8ToUint16())
			accHi1 = accHi1.Add(rLo1.HiToLo().ExtendLo8ToUint16()).Add(rHi1.HiToLo().ExtendLo8ToUint16())

			if len(bc) <= 32 || len(lc) <= 64 {
				bc, lc = nil, nil
				break
			}
			bc = bc[32:]
			lc = lc[64:]
		}
		if len(bc) >= 16 && len(lc) >= 32 {
			packed := archsimd.LoadUint8x16Array((*[16]uint8)(bc[:16]))
			rLo := archsimd.LoadUint8x16Array((*[16]uint8)(lc[0:16])).LookupOrZero(packed.And(mask0F))
			rHi := archsimd.LoadUint8x16Array((*[16]uint8)(lc[16:32])).LookupOrZero(packed.ShiftAllRight(4))
			accLo0 = accLo0.Add(rLo.ExtendLo8ToUint16()).Add(rHi.ExtendLo8ToUint16())
			accHi0 = accHi0.Add(rLo.HiToLo().ExtendLo8ToUint16()).Add(rHi.HiToLo().ExtendLo8ToUint16())
		}
		var lo0, hi0, lo1, hi1 [8]uint16
		accLo0.StoreArray(&lo0)
		accHi0.StoreArray(&hi0)
		accLo1.StoreArray(&lo1)
		accHi1.StoreArray(&hi1)
		for i := range 8 {
			out[i] += uint32(lo0[i]) + uint32(lo1[i])
			out[8+i] += uint32(hi0[i]) + uint32(hi1[i])
		}
	}
}
