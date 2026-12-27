package pgfts

import "math"

// A binding lives only for the initial query walk. Reusable scratch keeps
// cursor indices and decoded values, never the source index or the query.
// A zero document count selects document-only decoding for exact counts.
type bp128Binding struct {
	base   *BP128Index
	delta  *BP128DeltaOverlay
	global *BP128GlobalParams
	// Only the global scoring path can pass a lexeme to a caller's
	// TermDF function. Keep that reference out of count and delta queries.
	globalQuery      *TSQuery
	docs, avg        float64
	deadMin, deadMax uint32
}

func (b *bp128Binding) bind(q *TSQuery, sc *BP128Scratch) {
	n := len(q.Nodes)
	if b.base != nil {
		sc.nodeTerm = resetNodeTerms(sc.nodeTerm, n)
		sc.cursors = resizeCursors(sc.cursors, n)[:0]
	}
	if b.delta != nil {
		sc.deltaNodeTerm = resetNodeTerms(sc.deltaNodeTerm, n)
		if cap(sc.deltaCursors) < n {
			sc.deltaCursors = make([]bp128DeltaCursor, 0, n)
		} else {
			sc.deltaCursors = sc.deltaCursors[:0]
		}
		if b.base != nil && b.delta.deadBaseCount > 0 {
			b.deadMin, b.deadMax, _ = bp128DeadBitRange(b.delta.deadBase)
		}
	}
	b.walk(q, sc, q.Root, false)
}

func resetNodeTerms(dst []int, n int) []int {
	if cap(dst) < n {
		dst = make([]int, n)
	} else {
		dst = dst[:n]
	}
	for i := range dst {
		dst[i] = -1
	}
	return dst
}

func resizeCursors(dst []bp128Cursor, n int) []bp128Cursor {
	if cap(dst) < n {
		return make([]bp128Cursor, n)
	}
	return dst[:n]
}

// Walk left to right to preserve the order of floating-point contributions.
// Repeated terms share one cursor per source. A positive occurrence wins
// even if the first occurrence was under NOT.
func (b *bp128Binding) walk(q *TSQuery, sc *BP128Scratch, i int32, negated bool) {
	n := q.Nodes[i]
	switch n.Op {
	case OpLexeme:
		b.bindTerm(sc, i, q.Arena[n.LexOff:n.LexOff+n.LexLen], !negated)
	case OpNot:
		b.walk(q, sc, n.Left, !negated)
	case OpAnd, OpOr:
		b.walk(q, sc, n.Left, negated)
		b.walk(q, sc, n.Right, negated)
	}
}

func (b *bp128Binding) bindTerm(sc *BP128Scratch, node int32, lex []byte, positive bool) {
	base, delta := b.base, b.delta
	ti, tid := -1, -1
	if base != nil && base.numDocs > 0 {
		ti = base.findTerm(lex)
		if ti >= 0 {
			for i := range sc.cursors {
				c := &sc.cursors[i]
				if c.termIdx == ti {
					c.positive = c.positive || positive
					sc.nodeTerm[node] = i
					ti = -1
					break
				}
			}
		}
	}
	if delta != nil && delta.LiveDeltaDocs() > 0 {
		tid = delta.lookupTerm(lex)
		if tid >= 0 && delta.termLiveDF[tid] == 0 {
			tid = -1
		}
		if tid >= 0 {
			for i := range sc.deltaCursors {
				c := &sc.deltaCursors[i]
				if c.termID == tid {
					c.positive = c.positive || positive
					sc.deltaNodeTerm[node] = i
					tid = -1
					break
				}
			}
		}
	}
	if ti < 0 && tid < 0 {
		return
	}

	var idf float64
	if b.docs > 0 {
		// When both layers are bound they share one live IDF, including
		// terms present in only one layer after filtering tombstones.
		var df float64
		if ti >= 0 {
			df = float64(base.termDF[ti])
			if delta != nil {
				if delta.deadBaseCount > 0 {
					df -= float64(base.countDeadInTerm(ti, delta.deadBase, b.deadMin, b.deadMax))
				}
				if df <= 0 {
					ti, df = -1, 0
				}
			} else if g := b.global; g != nil && (g.TermDF != nil || len(g.Terms) > 0) {
				df = float64(g.lookupDF(b.globalQuery.LexemeBytes(node)))
			}
		}
		if tid >= 0 {
			df += float64(delta.termLiveDF[tid])
		}
		if df > 0 {
			idf = math.Log1p((b.docs - df + 0.5) / (df + 0.5))
			if idf < 0 {
				idf = 0
			}
		}
	}

	if ti >= 0 {
		start, end := int(base.termBlockOffs[ti]), int(base.termBlockOffs[ti+1])
		if start < end {
			i := len(sc.cursors)
			sc.nodeTerm[node] = i
			sc.cursors = sc.cursors[:i+1]
			c := &sc.cursors[i]
			c.termIdx, c.blockStart, c.blockEnd = ti, start, end
			c.positive, c.exhausted = positive, false
			if b.docs == 0 {
				base.loadBlockDocs(c, start)
			} else {
				c.idf = idf
				c.termMax = base.termUpperBound(start, end, idf, b.avg)
				base.loadBlock(c, start, b.avg)
			}
		}
	}
	if tid >= 0 {
		i := len(sc.deltaCursors)
		sc.deltaNodeTerm[node] = i
		sc.deltaCursors = sc.deltaCursors[:i+1]
		delta.loadCursor(&sc.deltaCursors[i], tid, positive, idf)
	}
}
