//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package lexstats

import "simd/archsimd"

func bm25BatchImpl(tfs, docLens []uint32, idf, avgDocLen, k1, b float64, out []float64) {
	if !archsimd.X86.AVX2() {
		bm25BatchScalar(tfs, docLens, idf, avgDocLen, k1, b, out)
		return
	}
	n := len(out)
	if n < 4 {
		bm25BatchScalar(tfs, docLens, idf, avgDocLen, k1, b, out)
		return
	}
	tfs = tfs[:n]
	docLens = docLens[:n]

	magicHi := archsimd.BroadcastUint32x4(0x43300000)
	bias := archsimd.BroadcastFloat64x2(1 << 52)
	vZero := archsimd.BroadcastFloat64x2(0)
	vOneMinusB := archsimd.BroadcastFloat64x2(1 - b)
	vB := archsimd.BroadcastFloat64x2(b)
	vAvg := archsimd.BroadcastFloat64x2(avgDocLen)
	vK1 := archsimd.BroadcastFloat64x2(k1)
	vK1p1 := archsimd.BroadcastFloat64x2(k1 + 1)
	vIDF := archsimd.BroadcastFloat64x2(idf)

	i := 0
	if bm25OverflowFree(idf, avgDocLen, k1, b) {
		for ; i+4 <= n; i += 4 {
			vtf := archsimd.LoadUint32x4Array((*[4]uint32)(tfs[i : i+4]))
			vdl := archsimd.LoadUint32x4Array((*[4]uint32)(docLens[i : i+4]))

			f0 := vtf.InterleaveLo(magicHi).ReshapeToUint64s().BitsToFloat64().Sub(bias)
			f1 := vtf.InterleaveHi(magicHi).ReshapeToUint64s().BitsToFloat64().Sub(bias)
			dl0 := vdl.InterleaveLo(magicHi).ReshapeToUint64s().BitsToFloat64().Sub(bias)
			dl1 := vdl.InterleaveHi(magicHi).ReshapeToUint64s().BitsToFloat64().Sub(bias)

			norm0 := vOneMinusB.Add(vB.Mul(dl0.Div(vAvg)))
			norm1 := vOneMinusB.Add(vB.Mul(dl1.Div(vAvg)))
			den0 := f0.Add(vK1.Mul(norm0))
			den1 := f1.Add(vK1.Mul(norm1))
			res0 := vIDF.Mul(f0).Mul(vK1p1).Div(den0)
			res1 := vIDF.Mul(f1).Mul(vK1p1).Div(den1)

			pd := (*[4]float64)(out[i : i+4])
			res0.Masked(f0.NotEqual(vZero)).StoreArray((*[2]float64)(pd[0:2]))
			res1.Masked(f1.NotEqual(vZero)).StoreArray((*[2]float64)(pd[2:4]))
		}
	} else {
		for ; i+4 <= n; i += 4 {
			vtf := archsimd.LoadUint32x4Array((*[4]uint32)(tfs[i : i+4]))
			vdl := archsimd.LoadUint32x4Array((*[4]uint32)(docLens[i : i+4]))

			f0 := vtf.InterleaveLo(magicHi).ReshapeToUint64s().BitsToFloat64().Sub(bias)
			f1 := vtf.InterleaveHi(magicHi).ReshapeToUint64s().BitsToFloat64().Sub(bias)
			dl0 := vdl.InterleaveLo(magicHi).ReshapeToUint64s().BitsToFloat64().Sub(bias)
			dl1 := vdl.InterleaveHi(magicHi).ReshapeToUint64s().BitsToFloat64().Sub(bias)

			norm0 := vOneMinusB.Add(vB.Mul(dl0.Div(vAvg)))
			norm1 := vOneMinusB.Add(vB.Mul(dl1.Div(vAvg)))
			den0 := f0.Add(vK1.Mul(norm0))
			den1 := f1.Add(vK1.Mul(norm1))
			res0 := vIDF.Mul(f0).Mul(vK1p1).Div(den0)
			res1 := vIDF.Mul(f1).Mul(vK1p1).Div(den1)

			nz0 := f0.NotEqual(vZero)
			nz1 := f1.NotEqual(vZero)
			bad0 := nz0.And(res0.Sub(res0).NotEqual(vZero))
			bad1 := nz1.And(res1.Sub(res1).NotEqual(vZero))
			if bad0.Or(bad1).ToBits() != 0 {
				bm25BatchScalar(tfs[i:i+4], docLens[i:i+4], idf, avgDocLen, k1, b, out[i:i+4])
				continue
			}
			pd := (*[4]float64)(out[i : i+4])
			res0.Masked(nz0).StoreArray((*[2]float64)(pd[0:2]))
			res1.Masked(nz1).StoreArray((*[2]float64)(pd[2:4]))
		}
	}
	if i < n {
		bm25BatchScalar(tfs[i:], docLens[i:], idf, avgDocLen, k1, b, out[i:])
	}
}

func bm25PlusBatchImpl(tfs, docLens []uint32, idf, avgDocLen, k1, b, deltaParam float64, out []float64) {
	if !archsimd.X86.AVX2() {
		bm25PlusBatchScalar(tfs, docLens, idf, avgDocLen, k1, b, deltaParam, out)
		return
	}
	n := len(out)
	if n < 4 {
		bm25PlusBatchScalar(tfs, docLens, idf, avgDocLen, k1, b, deltaParam, out)
		return
	}
	tfs = tfs[:n]
	docLens = docLens[:n]

	magicHi := archsimd.BroadcastUint32x4(0x43300000)
	bias := archsimd.BroadcastFloat64x2(1 << 52)
	vZero := archsimd.BroadcastFloat64x2(0)
	vOneMinusB := archsimd.BroadcastFloat64x2(1 - b)
	vB := archsimd.BroadcastFloat64x2(b)
	vAvg := archsimd.BroadcastFloat64x2(avgDocLen)
	vK1 := archsimd.BroadcastFloat64x2(k1)
	vK1p1 := archsimd.BroadcastFloat64x2(k1 + 1)
	vIDF := archsimd.BroadcastFloat64x2(idf)
	vDelta := archsimd.BroadcastFloat64x2(deltaParam)

	i := 0
	if bm25PlusOverflowFree(idf, avgDocLen, k1, b, deltaParam) {
		for ; i+4 <= n; i += 4 {
			vtf := archsimd.LoadUint32x4Array((*[4]uint32)(tfs[i : i+4]))
			vdl := archsimd.LoadUint32x4Array((*[4]uint32)(docLens[i : i+4]))

			f0 := vtf.InterleaveLo(magicHi).ReshapeToUint64s().BitsToFloat64().Sub(bias)
			f1 := vtf.InterleaveHi(magicHi).ReshapeToUint64s().BitsToFloat64().Sub(bias)
			dl0 := vdl.InterleaveLo(magicHi).ReshapeToUint64s().BitsToFloat64().Sub(bias)
			dl1 := vdl.InterleaveHi(magicHi).ReshapeToUint64s().BitsToFloat64().Sub(bias)

			norm0 := vOneMinusB.Add(vB.Mul(dl0.Div(vAvg)))
			norm1 := vOneMinusB.Add(vB.Mul(dl1.Div(vAvg)))
			den0 := f0.Add(vK1.Mul(norm0))
			den1 := f1.Add(vK1.Mul(norm1))
			res0 := vIDF.Mul(f0.Mul(vK1p1).Div(den0).Add(vDelta))
			res1 := vIDF.Mul(f1.Mul(vK1p1).Div(den1).Add(vDelta))

			pd := (*[4]float64)(out[i : i+4])
			res0.Masked(f0.NotEqual(vZero)).StoreArray((*[2]float64)(pd[0:2]))
			res1.Masked(f1.NotEqual(vZero)).StoreArray((*[2]float64)(pd[2:4]))
		}
	} else {
		for ; i+4 <= n; i += 4 {
			vtf := archsimd.LoadUint32x4Array((*[4]uint32)(tfs[i : i+4]))
			vdl := archsimd.LoadUint32x4Array((*[4]uint32)(docLens[i : i+4]))

			f0 := vtf.InterleaveLo(magicHi).ReshapeToUint64s().BitsToFloat64().Sub(bias)
			f1 := vtf.InterleaveHi(magicHi).ReshapeToUint64s().BitsToFloat64().Sub(bias)
			dl0 := vdl.InterleaveLo(magicHi).ReshapeToUint64s().BitsToFloat64().Sub(bias)
			dl1 := vdl.InterleaveHi(magicHi).ReshapeToUint64s().BitsToFloat64().Sub(bias)

			norm0 := vOneMinusB.Add(vB.Mul(dl0.Div(vAvg)))
			norm1 := vOneMinusB.Add(vB.Mul(dl1.Div(vAvg)))
			den0 := f0.Add(vK1.Mul(norm0))
			den1 := f1.Add(vK1.Mul(norm1))
			res0 := vIDF.Mul(f0.Mul(vK1p1).Div(den0).Add(vDelta))
			res1 := vIDF.Mul(f1.Mul(vK1p1).Div(den1).Add(vDelta))

			nz0 := f0.NotEqual(vZero)
			nz1 := f1.NotEqual(vZero)
			bad0 := nz0.And(res0.Sub(res0).NotEqual(vZero))
			bad1 := nz1.And(res1.Sub(res1).NotEqual(vZero))
			if bad0.Or(bad1).ToBits() != 0 {
				bm25PlusBatchScalar(tfs[i:i+4], docLens[i:i+4], idf, avgDocLen, k1, b, deltaParam, out[i:i+4])
				continue
			}
			pd := (*[4]float64)(out[i : i+4])
			res0.Masked(nz0).StoreArray((*[2]float64)(pd[0:2]))
			res1.Masked(nz1).StoreArray((*[2]float64)(pd[2:4]))
		}
	}
	if i < n {
		bm25PlusBatchScalar(tfs[i:], docLens[i:], idf, avgDocLen, k1, b, deltaParam, out[i:])
	}
}
