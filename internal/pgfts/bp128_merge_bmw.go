package pgfts

import "math"

// A nil prev disables incremental bounds. The table covers the most
// common document frequencies without repeated logarithms.
type bp128MergeBounds struct {
	prev               *BP128BMWIndex
	avgRatio, avgDrift float64
	idfRatio           [129]float64
	blockMaxQ          []uint8
	termMaxSc          []float64
	maxima             []float64
}

func (m *bp128Merge) prepareBounds(prev *BP128BMWIndex, sc *BP128MergeScratch) {
	base, out := &m.base, m.out
	if base.numDocs == 0 || base.avgDocLen <= 0 ||
		len(prev.termMaxSc) != len(base.termDF) || len(prev.blockMaxQ) != len(base.blockMeta) {
		return
	}
	m.avgRatio, m.avgDrift = 1, max(prev.avgDrift, 1)
	if out.avgDocLen > base.avgDocLen {
		m.avgRatio = out.avgDocLen / base.avgDocLen
	} else if out.avgDocLen > 0 && out.avgDocLen < base.avgDocLen {
		m.avgDrift *= base.avgDocLen / out.avgDocLen
	}
	// Rebuild when repeated conservative rescaling would prune poorly.
	if m.avgDrift > 1.25 {
		return
	}
	m.prev = prev
	for df := 1; df < len(m.idfRatio) && df <= base.numDocs; df++ {
		m.idfRatio[df] = bm25IDF(out.numDocs, df) / bm25IDF(base.numDocs, df)
	}
	m.blockMaxQ = sc.blockMaxQ[:0]
	if blocks := len(base.blockMeta) + m.delta.termDict.Len(); cap(m.blockMaxQ) < blocks {
		m.blockMaxQ = make([]uint8, 0, max(blocks, 2*cap(m.blockMaxQ)))
	}
	m.termMaxSc = sc.termMaxSc[:0]
	if terms := len(base.termDF) + m.delta.termDict.Len(); cap(m.termMaxSc) < terms {
		m.termMaxSc = make([]float64, 0, max(terms, 2*cap(m.termMaxSc)))
	}
	m.maxima = sc.touchedBlockMax[:0]
}

func nextafterPosInf(x float64) float64 {
	if x <= 0 || math.IsInf(x, 1) || math.IsNaN(x) {
		return math.Nextafter(x, math.Inf(1))
	}
	return math.Float64frombits(math.Float64bits(x) + 1)
}

// copyRunBounds preserves the batch path's rounding order, including
// the precomputed scale for terms that occur in a single document.
func (m *bp128Merge) copyRunBounds(start, end int, bs, be uint32) {
	m.blockMaxQ = append(m.blockMaxQ, m.prev.blockMaxQ[bs:be]...)
	src := m.prev.termMaxSc[start:end]
	if m.out.numDocs == m.base.numDocs && m.avgRatio == 1 {
		m.termMaxSc = append(m.termMaxSc, src...)
		return
	}
	scale := m.avgRatio * (1 + 1e-12)
	single := m.idfRatio[1] * scale
	n := len(m.termMaxSc)
	m.termMaxSc = m.termMaxSc[:n+len(src)]
	dst := m.termMaxSc[n:]
	dfs := m.base.termDF[start:end]
	for i, old := range src {
		if old <= 0 {
			dst[i] = 0
			continue
		}
		df := dfs[i]
		factor := single
		if df != 1 {
			if df < uint32(len(m.idfRatio)) && int(df) <= m.base.numDocs {
				factor = m.idfRatio[df] * scale
			} else {
				factor = m.largeDFRatio(int(df)) * scale
			}
		}
		dst[i] = nextafterPosInf(old * factor)
	}
}

func (m *bp128Merge) largeDFRatio(df int) float64 {
	if old := bm25IDF(m.base.numDocs, df); old > 0 {
		return bm25IDF(m.out.numDocs, df) / old
	}
	return 0
}

// copyTermBounds handles an unchanged term in a base with tombstones.
func (m *bp128Merge) copyTermBounds(ti, bs, be int) {
	m.blockMaxQ = append(m.blockMaxQ, m.prev.blockMaxQ[bs:be]...)
	bound := m.prev.termMaxSc[ti]
	if bound <= 0 {
		bound = 0
	} else if m.out.numDocs != m.base.numDocs || m.avgRatio != 1 {
		df := m.base.termDF[ti]
		var ratio float64
		if df < uint32(len(m.idfRatio)) && int(df) <= m.base.numDocs {
			ratio = m.idfRatio[df]
		} else {
			ratio = m.largeDFRatio(int(df))
		}
		bound = math.Nextafter(bound*(ratio*m.avgRatio)*(1+1e-12), math.Inf(1))
	}
	m.termMaxSc = append(m.termMaxSc, bound)
}

// Rescale the copied prefix of a changed term. A saturated maxTF cannot
// tighten a bound because the true frequency may exceed its 16-bit field.
func (m *bp128Merge) prefixBounds(ti, start, end int, idf float64) {
	oldIDF := bm25IDF(m.base.numDocs, int(m.base.termDF[ti]))
	var ratio float64
	if oldIDF > 0 && idf > 0 {
		ratio = idf / oldIDF
	}
	for bi := start; bi < end; bi++ {
		blk := m.base.blockMeta[bi]
		bound := m.prev.BlockMaxScore(ti, bi) * ratio * m.avgRatio
		bound = math.Nextafter(bound*(1+1e-12), math.Inf(1))
		if blk.maxTF < math.MaxUint16 {
			limit := bm25Score(idf, uint32(blk.maxTF), uint32(blk.minDocLen), m.out.avgDocLen)
			bound = min(bound, math.Nextafter(limit, math.Inf(1)))
		}
		m.maxima = append(m.maxima, bound)
	}
}

func (b *bp128MergeBounds) quantizeTerm() {
	var peak float64
	for _, v := range b.maxima {
		if v > peak {
			peak = v
		}
	}
	var scale float64
	if peak > 0 {
		peak = math.Nextafter(peak, math.Inf(1))
		scale = 255 / peak
	}
	b.termMaxSc = append(b.termMaxSc, peak)
	for _, v := range b.maxima {
		b.blockMaxQ = append(b.blockMaxQ, quantizeBlockMax(v, peak, scale))
	}
}
