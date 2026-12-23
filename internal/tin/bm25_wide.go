//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package tin

import "simd/archsimd"

// bm25Wide evaluates four BM25 scores per iteration with two independent
// 128-bit Float64x2 NEON chains (saturating dual FP pipelines), writing
// directly into pre-extended out with zero per-pair append overhead.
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

	k1 := archsimd.BroadcastFloat64x2(bm25K1)
	base := archsimd.BroadcastFloat64x2(1 - bm25B)
	slope := archsimd.BroadcastFloat64x2(bm25B)
	avgv := archsimd.BroadcastFloat64x2(avg)
	boostIdfv := archsimd.BroadcastFloat64x2(boost).Mul(archsimd.BroadcastFloat64x2(idf))
	k1p1 := archsimd.BroadcastFloat64x2(bm25K1 + 1)

	i := 0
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
