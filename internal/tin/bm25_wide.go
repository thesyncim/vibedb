//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package tin

import "simd/archsimd"

var (
	bm25WideK1    = archsimd.BroadcastFloat64x2(bm25K1)
	bm25WideBase  = archsimd.BroadcastFloat64x2(1 - bm25B)
	bm25WideSlope = archsimd.BroadcastFloat64x2(bm25B)
	bm25WideK1P1  = archsimd.BroadcastFloat64x2(bm25K1 + 1)
)

// bm25Wide evaluates eight BM25 scores per iteration with four independent
// 128-bit Float64x2 NEON chains (hiding FP64 divide latency on wide OOO cores),
// writing directly into pre-extended out with zero per-pair append overhead.
// The op sequence per lane matches bm25Scalar exactly — separate Mul then
// Add, never MulAdd, with boost*idf hoisted as the exact leftmost product —
// so results are bit-identical across SIMD and scalar builds.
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

	k1 := bm25WideK1
	base := bm25WideBase
	slope := bm25WideSlope
	k1p1 := bm25WideK1P1
	avgv := archsimd.BroadcastFloat64x2(avg)
	boostIdfv := archsimd.BroadcastFloat64x2(boost).Mul(archsimd.BroadcastFloat64x2(idf))

	i := 0
	for ; i+8 <= total; i += 8 {
		ptf := (*[8]float64)(tf[i : i+8])
		pdl := (*[8]float64)(dl[i : i+8])
		pd := (*[8]float64)(dst[i : i+8])
		fv0 := archsimd.LoadFloat64x2Array((*[2]float64)(ptf[0:2]))
		dv0 := archsimd.LoadFloat64x2Array((*[2]float64)(pdl[0:2]))
		fv1 := archsimd.LoadFloat64x2Array((*[2]float64)(ptf[2:4]))
		dv1 := archsimd.LoadFloat64x2Array((*[2]float64)(pdl[2:4]))
		fv2 := archsimd.LoadFloat64x2Array((*[2]float64)(ptf[4:6]))
		dv2 := archsimd.LoadFloat64x2Array((*[2]float64)(pdl[4:6]))
		fv3 := archsimd.LoadFloat64x2Array((*[2]float64)(ptf[6:8]))
		dv3 := archsimd.LoadFloat64x2Array((*[2]float64)(pdl[6:8]))

		norm0 := base.Add(slope.Mul(dv0.Div(avgv)))
		norm1 := base.Add(slope.Mul(dv1.Div(avgv)))
		norm2 := base.Add(slope.Mul(dv2.Div(avgv)))
		norm3 := base.Add(slope.Mul(dv3.Div(avgv)))
		den0 := fv0.Add(k1.Mul(norm0))
		den1 := fv1.Add(k1.Mul(norm1))
		den2 := fv2.Add(k1.Mul(norm2))
		den3 := fv3.Add(k1.Mul(norm3))
		sc0 := boostIdfv.Mul(fv0).Mul(k1p1).Div(den0)
		sc1 := boostIdfv.Mul(fv1).Mul(k1p1).Div(den1)
		sc2 := boostIdfv.Mul(fv2).Mul(k1p1).Div(den2)
		sc3 := boostIdfv.Mul(fv3).Mul(k1p1).Div(den3)

		sc0.StoreArray((*[2]float64)(pd[0:2]))
		sc1.StoreArray((*[2]float64)(pd[2:4]))
		sc2.StoreArray((*[2]float64)(pd[4:6]))
		sc3.StoreArray((*[2]float64)(pd[6:8]))
	}
	for ; i+4 <= total; i += 4 {
		ptf := (*[4]float64)(tf[i : i+4])
		pdl := (*[4]float64)(dl[i : i+4])
		pd := (*[4]float64)(dst[i : i+4])
		fv0 := archsimd.LoadFloat64x2Array((*[2]float64)(ptf[0:2]))
		dv0 := archsimd.LoadFloat64x2Array((*[2]float64)(pdl[0:2]))
		fv1 := archsimd.LoadFloat64x2Array((*[2]float64)(ptf[2:4]))
		dv1 := archsimd.LoadFloat64x2Array((*[2]float64)(pdl[2:4]))

		norm0 := base.Add(slope.Mul(dv0.Div(avgv)))
		norm1 := base.Add(slope.Mul(dv1.Div(avgv)))
		den0 := fv0.Add(k1.Mul(norm0))
		den1 := fv1.Add(k1.Mul(norm1))
		sc0 := boostIdfv.Mul(fv0).Mul(k1p1).Div(den0)
		sc1 := boostIdfv.Mul(fv1).Mul(k1p1).Div(den1)

		sc0.StoreArray((*[2]float64)(pd[0:2]))
		sc1.StoreArray((*[2]float64)(pd[2:4]))
	}
	for ; i+2 <= total; i += 2 {
		fv := archsimd.LoadFloat64x2Array((*[2]float64)(tf[i : i+2]))
		dv := archsimd.LoadFloat64x2Array((*[2]float64)(dl[i : i+2]))
		norm := base.Add(slope.Mul(dv.Div(avgv)))
		den := fv.Add(k1.Mul(norm))
		sc := boostIdfv.Mul(fv).Mul(k1p1).Div(den)
		sc.StoreArray((*[2]float64)(dst[i : i+2]))
	}
	if i < total {
		// Odd tail: ride a stack-padded pair through identical lanes so
		// every document takes the exact same IEEE roundings regardless of
		// batching.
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
	return out
}
