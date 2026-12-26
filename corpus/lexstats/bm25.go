package lexstats

import "math"

// Standard Okapi BM25 and BM25+ scoring parameters matching VibeDB's internal
// lexical scorer (internal/tin).
const (
	// DefaultBM25K1 is the default Okapi BM25 term-frequency saturation parameter.
	DefaultBM25K1 = 1.2

	// DefaultBM25B is the default Okapi BM25 document-length normalization parameter.
	DefaultBM25B = 0.75

	// DefaultBM25PlusDelta is the default Lv & Zhai BM25+ lower-bound shift.
	DefaultBM25PlusDelta = 1.0
)

// AvgDocLenFrom returns the exact average document length for a corpus with
// totalDocLen tokens across docCount live documents. Returns positive +0.0 when
// docCount == 0 or totalDocLen == 0.
func AvgDocLenFrom(totalDocLen, docCount uint64) float64 {
	if docCount == 0 || totalDocLen == 0 {
		return 0
	}
	return float64(totalDocLen) / float64(docCount)
}

// IDF computes the smoothed Lucene/BM25 inverse document frequency:
//
//	ln(1 + (N - df + 0.5) / (df + 0.5))
//
// using math.Log1p to match VibeDB's internal/tin scorer bit-for-bit. Returns 0
// when n == 0, df == 0, or df > n (preventing uint64 underflow and non-finite
// outputs). Always strictly positive and strictly decreasing in df for
// 1 <= df <= n. Zero allocations.
func IDF(df, n uint64) float64 {
	if n == 0 || df == 0 || df > n {
		return 0
	}
	return math.Log1p((float64(n-df) + 0.5) / (float64(df) + 0.5))
}

// RSJIDF computes the classic Robertson-Sparck Jones inverse document frequency:
//
//	ln((N - df + 0.5) / (df + 0.5))
//
// Returns 0 when n == 0, df == 0, or df > n. Note that classic RSJ IDF becomes
// negative when df > N/2; callers requiring non-negative weights should use IDF.
// Zero allocations.
func RSJIDF(df, n uint64) float64 {
	if n == 0 || df == 0 || df > n {
		return 0
	}
	return math.Log((float64(n-df) + 0.5) / (float64(df) + 0.5))
}

// BM25 computes the exact Okapi BM25 single-term score for term frequency tf and
// document length docLen under precomputed idf and avgDocLen:
//
//	norm = (1 - b) + b * (docLen / avgDocLen)
//	den  = tf + k1 * norm
//	s    = idf * tf * (k1 + 1) / den
//
// Explicit float64 conversions around each product feeding an addition prevent
// architecture-dependent FMA contraction so scalar and vectorized paths agree
// bit-for-bit with internal/tin.bm25One (at boost = 1.0). For extreme finite k1
// where intermediate products would overflow float64, falls back to a scaled
// finite form so BM25 never returns NaN or Inf. Returns 0 on zero tf, zero idf,
// non-positive avgDocLen, or invalid/non-finite parameters. Zero allocations.
func BM25(tf, docLen uint32, idf, avgDocLen, k1, b float64) float64 {
	if tf == 0 || idf == 0 || !validBM25Params(idf, avgDocLen, k1, b) {
		return 0
	}
	f := float64(tf)
	dl := float64(docLen)
	norm := (1 - b) + float64(b*(dl/avgDocLen))
	den := f + float64(k1*norm)
	res := idf * f * (k1 + 1) / den
	if math.IsInf(res, 0) || math.IsNaN(res) {
		return bm25OverflowSafe(idf, 1.0, f, norm, k1)
	}
	return res
}

// BM25Boosted computes the boost-scaled Okapi BM25 score matching
// internal/tin.bm25One(idf, avgDocLen, boost, float64(tf), float64(docLen))
// bit-for-bit. Returns 0 on non-positive/non-finite boost or invalid inputs,
// and guards huge finite parameters against float64 overflow. Zero allocations.
func BM25Boosted(tf, docLen uint32, idf, avgDocLen, boost, k1, b float64) float64 {
	if tf == 0 || idf == 0 || boost <= 0 || math.IsNaN(boost) || math.IsInf(boost, 0) {
		return 0
	}
	if !validBM25Params(idf, avgDocLen, k1, b) {
		return 0
	}
	f := float64(tf)
	dl := float64(docLen)
	norm := (1 - b) + float64(b*(dl/avgDocLen))
	den := f + float64(k1*norm)
	res := boost * idf * f * (k1 + 1) / den
	if math.IsInf(res, 0) || math.IsNaN(res) {
		return bm25OverflowSafe(idf, boost, f, norm, k1)
	}
	return res
}

// BM25Plus computes the Lv & Zhai BM25+ single-term score:
//
//	s = idf * (tf * (k1 + 1) / (tf + k1 * ((1 - b) + b * (docLen / avgDocLen))) + delta)
//
// Returns 0 when tf == 0, idf == 0, deltaParam < 0, or any parameter is invalid
// or non-finite, and guards huge finite parameters against float64 overflow.
// Zero allocations.
func BM25Plus(tf, docLen uint32, idf, avgDocLen, k1, b, deltaParam float64) float64 {
	if tf == 0 || idf == 0 || deltaParam < 0 || math.IsNaN(deltaParam) || math.IsInf(deltaParam, 0) {
		return 0
	}
	if !validBM25Params(idf, avgDocLen, k1, b) {
		return 0
	}
	f := float64(tf)
	dl := float64(docLen)
	norm := (1 - b) + float64(b*(dl/avgDocLen))
	den := f + float64(k1*norm)
	res := idf * (f*(k1+1)/den + deltaParam)
	if math.IsInf(res, 0) || math.IsNaN(res) {
		return bm25PlusOverflowSafe(idf, f, norm, k1, deltaParam)
	}
	return res
}

// BM25Batch evaluates Okapi BM25 over parallel (tfs, docLens) slices into dst,
// processing n = min(len(tfs), len(docLens)) elements. Reuses dst's backing
// array with 0 allocs/op whenever cap(dst) >= n. Every output element agrees
// bit-for-bit with BM25(tfs[i], docLens[i], idf, avgDocLen, k1, b).
func BM25Batch(tfs, docLens []uint32, idf, avgDocLen, k1, b float64, dst []float64) []float64 {
	n := len(tfs)
	if len(docLens) < n {
		n = len(docLens)
	}
	if n == 0 {
		return dst[:0]
	}
	var out []float64
	if cap(dst) >= n {
		out = dst[:n]
	} else {
		out = make([]float64, n)
	}
	if idf == 0 || !validBM25Params(idf, avgDocLen, k1, b) {
		clear(out)
		return out
	}
	bm25BatchImpl(tfs[:n], docLens[:n], idf, avgDocLen, k1, b, out)
	return out
}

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

func bm25BatchScalar(tfs, docLens []uint32, idf, avgDocLen, k1, b float64, out []float64) {
	n := len(out)
	if n == 0 {
		return
	}
	tfs = tfs[:n]
	docLens = docLens[:n]
	oneMinusB := 1 - b
	k1p1 := k1 + 1
	for i := 0; i < n; i++ {
		tf := tfs[i]
		if tf == 0 {
			out[i] = 0
			continue
		}
		f := float64(tf)
		dl := float64(docLens[i])
		norm := oneMinusB + float64(b*(dl/avgDocLen))
		den := f + float64(k1*norm)
		res := idf * f * k1p1 / den
		if math.IsInf(res, 0) || math.IsNaN(res) {
			res = bm25OverflowSafe(idf, 1.0, f, norm, k1)
		}
		out[i] = res
	}
}

// BM25PlusBatch evaluates BM25+ over parallel (tfs, docLens) slices into dst,
// processing n = min(len(tfs), len(docLens)) elements. Reuses dst's backing
// array with 0 allocs/op whenever cap(dst) >= n. Every output element agrees
// bit-for-bit with BM25Plus(tfs[i], docLens[i], idf, avgDocLen, k1, b, deltaParam).
func BM25PlusBatch(tfs, docLens []uint32, idf, avgDocLen, k1, b, deltaParam float64, dst []float64) []float64 {
	n := len(tfs)
	if len(docLens) < n {
		n = len(docLens)
	}
	if n == 0 {
		return dst[:0]
	}
	var out []float64
	if cap(dst) >= n {
		out = dst[:n]
	} else {
		out = make([]float64, n)
	}
	if idf == 0 || deltaParam < 0 || math.IsNaN(deltaParam) || math.IsInf(deltaParam, 0) ||
		!validBM25Params(idf, avgDocLen, k1, b) {
		clear(out)
		return out
	}
	bm25PlusBatchImpl(tfs[:n], docLens[:n], idf, avgDocLen, k1, b, deltaParam, out)
	return out
}

func bm25PlusBatchScalar(tfs, docLens []uint32, idf, avgDocLen, k1, b, deltaParam float64, out []float64) {
	n := len(out)
	if n == 0 {
		return
	}
	tfs = tfs[:n]
	docLens = docLens[:n]
	oneMinusB := 1 - b
	k1p1 := k1 + 1
	for i := 0; i < n; i++ {
		tf := tfs[i]
		if tf == 0 {
			out[i] = 0
			continue
		}
		f := float64(tf)
		dl := float64(docLens[i])
		norm := oneMinusB + float64(b*(dl/avgDocLen))
		den := f + float64(k1*norm)
		res := idf * (f*k1p1/den + deltaParam)
		if math.IsInf(res, 0) || math.IsNaN(res) {
			res = bm25PlusOverflowSafe(idf, f, norm, k1, deltaParam)
		}
		out[i] = res
	}
}

// bm25ScaledTermFactor computes f*(k1+1)/(f+k1*norm) in a scaled form that
// stays finite for arbitrarily large finite k1 (including k1 ~ MaxFloat64)
// whenever norm > 0. Returns (0, false) if the true mathematical value itself
// overflows float64 (for example norm == 0 with k1 == MaxFloat64).
func bm25ScaledTermFactor(f, norm, k1 float64) (float64, bool) {
	if norm == 0 {
		// Exact value is k1 + 1.
		v := k1 + 1
		if math.IsInf(v, 0) || math.IsNaN(v) {
			return 0, false
		}
		return v, true
	}
	// Divide numerator and denominator by k1 (valid here since overflow requires k1 > 0):
	// f*(1 + 1/k1) / (f/k1 + norm).
	if k1 > 0 {
		invK1 := 1.0 / k1
		num := float64(f) * float64(1.0+invK1)
		den := float64(f*invK1) + norm
		v := num / den
		if !math.IsInf(v, 0) && !math.IsNaN(v) {
			return v, true
		}
	}
	return 0, false
}

func bm25OverflowSafe(idf, boost, f, norm, k1 float64) float64 {
	tfFactor, ok := bm25ScaledTermFactor(f, norm, k1)
	if !ok {
		return 0
	}
	res := (boost * idf) * tfFactor
	if math.IsInf(res, 0) || math.IsNaN(res) {
		res = boost * (idf * tfFactor)
		if math.IsInf(res, 0) || math.IsNaN(res) {
			return 0
		}
	}
	return res
}

func bm25PlusOverflowSafe(idf, f, norm, k1, deltaParam float64) float64 {
	tfFactor, ok := bm25ScaledTermFactor(f, norm, k1)
	if !ok {
		return 0
	}
	res := idf * (tfFactor + deltaParam)
	if math.IsInf(res, 0) || math.IsNaN(res) {
		return 0
	}
	return res
}

func validBM25Params(idf, avgDocLen, k1, b float64) bool {
	if avgDocLen <= 0 || math.IsNaN(avgDocLen) || math.IsInf(avgDocLen, 0) {
		return false
	}
	if math.IsNaN(idf) || math.IsInf(idf, 0) {
		return false
	}
	if k1 < 0 || math.IsNaN(k1) || math.IsInf(k1, 0) {
		return false
	}
	if b < 0 || b > 1 || math.IsNaN(b) || math.IsInf(b, 0) {
		return false
	}
	return true
}
