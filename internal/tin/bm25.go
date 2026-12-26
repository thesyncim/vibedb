package tin

// BM25 arithmetic dispatch: bm25Scores evaluates the Okapi formula over
// parallel tf/dl slices. The vector kernel (bm25_wide.go) handles pairs with
// Float64x2; everywhere else bm25Scalar runs. Every spelling performs the
// same IEEE operations in the same order, one rounding each:
//
//	norm = (1-b) + b*(dl/avg)
//	den  = f + k1*norm
//	s    = boost*idf*f*(k1+1) / den
//
// The scalar forms wrap each product that feeds an addition in an explicit
// float64 conversion: Go may otherwise fuse x*y+z into one FMA (it does on
// arm64), which rounds once where the vector lanes round twice. With that,
// the vector kernel, bm25Scalar, and bm25One agree bit for bit, so a score
// never depends on which path (full sort, top-K, WAND, sharded) computed it.
// The vector kernel still pads odd tails through its own lanes.

// bm25Impl is the scoring kernel in force, selected by per-arch enable
// files exactly like the fold kernel.
var bm25Impl = bm25Scalar

// bm25Scores appends boost-scaled BM25 for len(tf) documents. tf holds term
// frequencies, dl document lengths; out receives the scores (appended, so it
// may be a reused scratch buffer).
func bm25Scores(idf, avg, boost float64, tf, dl, out []float64) []float64 {
	return bm25Impl(idf, avg, boost, tf, dl, out)
}

// bm25Scalar is the portable spelling and the differential oracle.
// It pre-extends out once and unrolls 4x to keep multiple independent FP64
// division chains in flight while preserving exact bm25One rounding order.
func bm25Scalar(idf, avg, boost float64, tf, dl, out []float64) []float64 {
	total := len(tf)
	if total == 0 {
		return out
	}
	baseIdx := len(out)
	out = extendN(out, total)
	dst := out[baseIdx : baseIdx+total]
	tf = tf[:total]
	dl = dl[:total]

	const base = 1 - bm25B
	const k1p1 = bm25K1 + 1
	boostIdf := boost * idf

	i := 0
	for ; i+4 <= total; i += 4 {
		f0, f1, f2, f3 := tf[i], tf[i+1], tf[i+2], tf[i+3]
		d0, d1, d2, d3 := dl[i], dl[i+1], dl[i+2], dl[i+3]

		n0 := base + float64(bm25B*(d0/avg))
		n1 := base + float64(bm25B*(d1/avg))
		n2 := base + float64(bm25B*(d2/avg))
		n3 := base + float64(bm25B*(d3/avg))

		den0 := f0 + float64(bm25K1*n0)
		den1 := f1 + float64(bm25K1*n1)
		den2 := f2 + float64(bm25K1*n2)
		den3 := f3 + float64(bm25K1*n3)

		dst[i] = boostIdf * f0 * k1p1 / den0
		dst[i+1] = boostIdf * f1 * k1p1 / den1
		dst[i+2] = boostIdf * f2 * k1p1 / den2
		dst[i+3] = boostIdf * f3 * k1p1 / den3
	}
	for ; i < total; i++ {
		f := tf[i]
		norm := base + float64(bm25B*(dl[i]/avg))
		den := f + float64(bm25K1*norm)
		dst[i] = boostIdf * f * k1p1 / den
	}
	return out
}

// bm25One evaluates a single document, shared by tails.
func bm25One(idf, avg, boost, f, dl float64) float64 {
	norm := (1 - bm25B) + float64(bm25B*(dl/avg))
	den := f + float64(bm25K1*norm)
	return boost * idf * f * (bm25K1 + 1) / den
}
