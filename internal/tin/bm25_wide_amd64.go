//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package tin

import "simd/archsimd"

// bm25Wide evaluates 8 BM25 scores per iteration on AVX2 using two independent
// 256-bit Float64x4 vector chains, writing directly into pre-extended out.
// Every lane executes the exact same IEEE 754 operation order as bm25Scalar
// (separate Mul and Add, never FMA; boost*idf hoisted as leftmost product),
// guaranteeing bit-for-bit parity with scalar and arm64 NEON.
func bm25Wide(idf, avg, boost float64, tf, dl, out []float64) []float64 {
	total := len(tf)
	if total == 0 {
		return out
	}
	baseIdx := len(out)
	out = extendN(out, total)
	dst := out[baseIdx : baseIdx+total]
	tf = tf[:total]
	dl = dl[:total]

	i := 0
	if total >= 4 {
		k1 := archsimd.BroadcastFloat64x4(bm25K1)
		base := archsimd.BroadcastFloat64x4(1 - bm25B)
		slope := archsimd.BroadcastFloat64x4(bm25B)
		avgv := archsimd.BroadcastFloat64x4(avg)
		boostIdfv := archsimd.BroadcastFloat64x4(boost).Mul(archsimd.BroadcastFloat64x4(idf))
		k1p1 := archsimd.BroadcastFloat64x4(bm25K1 + 1)

		for ; i+8 <= total; i += 8 {
			ptf := (*[8]float64)(tf[i : i+8])
			pdl := (*[8]float64)(dl[i : i+8])
			pd := (*[8]float64)(dst[i : i+8])
			fv0 := archsimd.LoadFloat64x4Array((*[4]float64)(ptf[0:4]))
			dv0 := archsimd.LoadFloat64x4Array((*[4]float64)(pdl[0:4]))
			fv1 := archsimd.LoadFloat64x4Array((*[4]float64)(ptf[4:8]))
			dv1 := archsimd.LoadFloat64x4Array((*[4]float64)(pdl[4:8]))

			norm0 := base.Add(slope.Mul(dv0.Div(avgv)))
			norm1 := base.Add(slope.Mul(dv1.Div(avgv)))
			den0 := fv0.Add(k1.Mul(norm0))
			den1 := fv1.Add(k1.Mul(norm1))
			sc0 := boostIdfv.Mul(fv0).Mul(k1p1).Div(den0)
			sc1 := boostIdfv.Mul(fv1).Mul(k1p1).Div(den1)

			sc0.StoreArray((*[4]float64)(pd[0:4]))
			sc1.StoreArray((*[4]float64)(pd[4:8]))
		}
		for ; i+4 <= total; i += 4 {
			fv := archsimd.LoadFloat64x4Array((*[4]float64)(tf[i : i+4]))
			dv := archsimd.LoadFloat64x4Array((*[4]float64)(dl[i : i+4]))
			norm := base.Add(slope.Mul(dv.Div(avgv)))
			den := fv.Add(k1.Mul(norm))
			sc := boostIdfv.Mul(fv).Mul(k1p1).Div(den)
			sc.StoreArray((*[4]float64)(dst[i : i+4]))
		}
	}
	if i < total {
		k1 := archsimd.BroadcastFloat64x2(bm25K1)
		base := archsimd.BroadcastFloat64x2(1 - bm25B)
		slope := archsimd.BroadcastFloat64x2(bm25B)
		avgv := archsimd.BroadcastFloat64x2(avg)
		boostIdfv := archsimd.BroadcastFloat64x2(boost).Mul(archsimd.BroadcastFloat64x2(idf))
		k1p1 := archsimd.BroadcastFloat64x2(bm25K1 + 1)

		for ; i+2 <= total; i += 2 {
			fv := archsimd.LoadFloat64x2Array((*[2]float64)(tf[i : i+2]))
			dv := archsimd.LoadFloat64x2Array((*[2]float64)(dl[i : i+2]))
			norm := base.Add(slope.Mul(dv.Div(avgv)))
			den := fv.Add(k1.Mul(norm))
			sc := boostIdfv.Mul(fv).Mul(k1p1).Div(den)
			sc.StoreArray((*[2]float64)(dst[i : i+2]))
		}
		if i < total {
			var tfp, dlp, pair [2]float64
			tfp[0], dlp[0] = tf[i], dl[i]
			fv := archsimd.LoadFloat64x2Array(&tfp)
			dv := archsimd.LoadFloat64x2Array(&dlp)
			norm := base.Add(slope.Mul(dv.Div(avgv)))
			den := fv.Add(k1.Mul(norm))
			sc := boostIdfv.Mul(fv).Mul(k1p1).Div(den)
			sc.StoreArray(&pair)
			dst[i] = pair[0]
		}
	}
	archsimd.ClearAVXUpperBits()
	return out
}
