//go:build !(go1.27 && !go1.28 && goexperiment.simd && (arm64 || amd64))

package lexstats

func bm25BatchImpl(tfs, docLens []uint32, idf, avgDocLen, k1, b float64, out []float64) {
	bm25BatchScalar(tfs, docLens, idf, avgDocLen, k1, b, out)
}

func bm25PlusBatchImpl(tfs, docLens []uint32, idf, avgDocLen, k1, b, deltaParam float64, out []float64) {
	bm25PlusBatchScalar(tfs, docLens, idf, avgDocLen, k1, b, deltaParam, out)
}
