//go:build go1.27 && !go1.28 && goexperiment.simd && (arm64 || amd64)

package lexstats

import "math"

func bm25OverflowFree(idf, avgDocLen, k1, b float64) bool {
	if avgDocLen <= 0 || math.IsNaN(avgDocLen) || math.IsInf(avgDocLen, 0) ||
		math.IsNaN(idf) || math.IsInf(idf, 0) ||
		math.IsNaN(k1) || math.IsInf(k1, 0) ||
		math.IsNaN(b) || math.IsInf(b, 0) || k1 < 0 || b < 0 || b > 1 {
		return false
	}
	const maxF = float64(math.MaxUint32)
	return math.Abs(idf)*maxF*(k1+1) < 1e300 && maxF+k1*(1+maxF/avgDocLen) < 1e300
}

func bm25PlusOverflowFree(idf, avgDocLen, k1, b, deltaParam float64) bool {
	if !bm25OverflowFree(idf, avgDocLen, k1, b) || math.IsNaN(deltaParam) || math.IsInf(deltaParam, 0) {
		return false
	}
	return math.Abs(idf)*(k1+1+math.Abs(deltaParam)) < 1e300
}
