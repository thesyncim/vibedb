package tin

import (
	"math"

	"github.com/thesyncim/vibedb/internal/filterset"
)

// BlockMax WAND top-K for all-term ORs.
//
// Streaming OR scores every matching document; WAND skips documents no
// heap candidate can beat. Each kid carries a cursor over its postings
// plus the current 128-row block's upper bound — peak frequency over
// minimum length through blockBound, the same bound the top-K skips use
// — and the pivot loop advances losers past the first document whose
// cumulative bound clears the heap threshold. Pivot candidates score
// exactly (bm25One per kid, bit-identical to the kernel lanes) and enter
// the same worst-first heap. Cursors at a pivot sum in query-kid order
// (they sort by (doc, kidIdx)), which is the canonical fold the streaming
// pipeline also uses, so WAND and streaming agree bit for bit.
//
// Block statistics are single-visit by construction: cursors advance
// monotonically, so each block's peak and minimum length compute once,
// on entry, into cursor fields — never into cross-call caches, so
// mutations cannot stale them. Open blocks scan offset deltas and probe
// lengths; sealed blocks read the count width free and probe lengths
// from the just-decoded ids. Sealed cache arrays obey the no-hold rule:
// every sealedBlock result is consumed before the next sealed call.
//
// The pre-gate mirrors the AND path: an unselective disjunction never
// pays cursor overhead on top of near-total scoring.

// wandGatePre bounds WAND's work change like andGatePre bounds the AND
// path: the smallest kid against the total without matching.
const wandGatePre = 2

// wandGateMinDocs floors the pre-gate: below this union size the
// streaming-vs-WAND delta is sub-microsecond noise either way, so WAND
// always proceeds — which also keeps small unions exercising the pivot
// path in tests instead of declining out of coverage.
const wandGateMinDocs = 1024

// wandExhausted marks a cursor past its list's end; it sorts after every
// real document. Pivot arithmetic never touches it: candidates always
// come from a live head, so pivot+1 cannot wrap.
const wandExhausted = DocID(math.MaxUint64)

// wandCursor is one OR kid's traversal state: a monotonic position, the
// current block number (open and sealed alike, in 128-row units), and
// that block's upper bound with the kid's boost folded in.
type wandCursor struct {
	p      *postings
	idfV   float64
	avg    float64
	boost  float64
	doc    DocID
	ub     float64
	blkEnd DocID // upper bound on docs in current block (wandExhausted on last block)
	idx    int   // open row
	blk    int   // current 128-row block, open or sealed
	wrow   int   // sealed row within blk
	kidIdx int   // original query-kid order for bit-identical multi-shard sums
}

// scoreOrTopK is a convenience wrapper for tests calling WAND directly.
func (ix *Index) scoreOrTopK(q Query, topK int, out []Scored) ([]Scored, bool) {
	sc := ix.getQueryScratch()
	defer ix.putQueryScratch(sc)
	return ix.scoreOrTopKWithScratch(sc, q, topK, out)
}

// scoreOrTopKWithScratch routes an all-term OR through WAND under the index's
// own corpus statistics, mirroring scoreAndTopK.
func (ix *Index) scoreOrTopKWithScratch(sc *queryScratch, q Query, topK int, out []Scored) ([]Scored, bool) {
	return ix.scoreOrTopKFiltered(sc, q, topK, nil, nil, out)
}

func (ix *Index) scoreOrTopKFiltered(sc *queryScratch, q Query, topK int, fs *filterset.FilterSet, res OrdinalResolver, out []Scored) ([]Scored, bool) {
	kids := q.Kids
	if topK <= 0 || len(kids) == 0 || !allTerms(kids) {
		return out, false
	}
	if fs != nil && fs.Popcount() == 0 {
		return out, true
	}
	if fs != nil {
		if q.boostOf() <= 0 {
			return out, false
		}
		for _, k := range kids {
			if k.boostOf() < 0 {
				return out, false
			}
		}
	}
	return ix.scoreOrWandTopKImpl(sc, kids, q.boostOf(), topK, fs, res, out, ix.nDocs,
		float64(ix.tokens)/float64(max(ix.nDocs, 1)), nil, fs == nil)
}

// scoreOrWandTopK appends an all-term OR's best topK hits in rank order,
// reporting false when the shape or selectivity favors streaming:
// unexpanded term kids only, topK > 0, and the pre-gate must pass. df is
// the shared view's document frequency (global for one index).
func (ix *Index) scoreOrWandTopK(sc *queryScratch, kids []Query, boost float64, topK int, out []Scored,
	nDocs int, avg float64, df func(term uint64) int) ([]Scored, bool) {
	return ix.scoreOrWandTopKImpl(sc, kids, boost, topK, nil, nil, out, nDocs, avg, df, true)
}

// scoreOrWandTopKAlways runs Block-Max WAND unconditionally for all-term ORs
// under caller-supplied global corpus statistics (used by distributed shard
// search so no shard ever declines a valid all-term OR).
func (ix *Index) scoreOrWandTopKAlways(sc *queryScratch, kids []Query, boost float64, topK int, out []Scored,
	nDocs int, avg float64, df func(term uint64) int) ([]Scored, bool) {
	return ix.scoreOrWandTopKImpl(sc, kids, boost, topK, nil, nil, out, nDocs, avg, df, false)
}

func (ix *Index) scoreOrWandTopKImpl(sc *queryScratch, kids []Query, boost float64, topK int, fs *filterset.FilterSet, res OrdinalResolver, out []Scored,
	nDocs int, avg float64, df func(term uint64) int, gate bool) ([]Scored, bool) {
	if topK <= 0 || len(kids) == 0 || !allTerms(kids) {
		return out, false
	}
	if fs != nil && fs.Popcount() == 0 {
		return out, true
	}
	total, smallest, present := 0, 0, 0
	lists := sc.termLists[:0]
	for _, k := range kids {
		p := ix.postingsOf(k.Term)
		lists = append(lists, p)
		if p == nil || p.docCount() == 0 {
			// A missing kid contributes nothing to the union.
			continue
		}
		n := p.docCount()
		if smallest == 0 || n < smallest {
			smallest = n
		}
		total += n
		present++
	}
	sc.termLists = lists
	if total == 0 || nDocs == 0 {
		return out, true
	}
	if gate && total > wandGateMinDocs && smallest*present > total/wandGatePre {
		return out, false
	}
	curs := sc.wandCurs[:0]
	for ki, k := range kids {
		p := lists[ki]
		if p == nil || p.docCount() == 0 {
			continue
		}
		dfVal := p.docCount()
		if df != nil {
			dfVal = df(k.Term)
		}
		c := wandCursor{p: p, idfV: idf(nDocs, dfVal), avg: avg, boost: k.boostOf(), kidIdx: ki}
		ix.wandEnter(sc, &c)
		curs = append(curs, c)
	}
	sc.wandCurs = curs[:0]
	h := sc.topHeap[:0]
	nCurs := len(curs)
	thresh := 0.0
	bar := 0.0
	threshValid := false
	for {
		// Cursors stay sorted by (doc ASC, kidIdx ASC): equal docs always
		// sum in original query-kid order regardless of prior cursor motion,
		// so sharded and single-node WAND sums are bit-for-bit identical.
		if nCurs == 2 {
			if curs[1].doc < curs[0].doc || (curs[1].doc == curs[0].doc && curs[1].kidIdx < curs[0].kidIdx) {
				curs[0], curs[1] = curs[1], curs[0]
			}
		} else {
			for i := 1; i < nCurs; i++ {
				cur := curs[i]
				j := i - 1
				if !(cur.doc < curs[j].doc || (cur.doc == curs[j].doc && cur.kidIdx < curs[j].kidIdx)) {
					continue
				}
				for j >= 0 && (cur.doc < curs[j].doc || (cur.doc == curs[j].doc && cur.kidIdx < curs[j].kidIdx)) {
					curs[j+1] = curs[j]
					j--
				}
				curs[j+1] = cur
			}
		}
		if curs[0].doc == wandExhausted {
			break
		}
		var pivot DocID
		pivotIdx := 0
		if len(h) < topK {
			pivot = curs[0].doc
		} else {
			if !threshValid {
				thresh = h[0].Score
				limit := thresh
				if boost != 0 {
					limit = thresh / boost
				}
				// Margin matches blockSkippable: advance while the
				// cumulative bound clears the threshold by less than
				// the rounding margin.
				bar = limit * (1 - 1e-9)
				threshValid = true
			}
			cum := 0.0
			pivot = wandExhausted
			for i := range curs {
				if curs[i].doc == wandExhausted {
					break
				}
				cum += curs[i].ub
				if cum > bar {
					pivot = curs[i].doc
					pivotIdx = i
					break
				}
			}
			if pivot == wandExhausted {
				// Current blocks cannot beat the threshold, but a later
				// block on an active cursor may hold higher frequencies.
				// Jump past the earliest current block end; terminate
				// once every active cursor is on its final block.
				minEnd := wandExhausted
				for i := range curs {
					if curs[i].doc == wandExhausted {
						break
					}
					if curs[i].blkEnd < minEnd {
						minEnd = curs[i].blkEnd
					}
				}
				if minEnd == wandExhausted {
					break
				}
				target := minEnd + 1
				for i := range curs {
					if curs[i].doc >= target {
						break
					}
					ix.wandAdvance(sc, &curs[i], target)
				}
				continue
			}
		}
		if curs[0].doc == pivot {
			if fs != nil {
				if res == nil {
					if !fs.HasUint64(uint64(pivot)) {
						if uint64(pivot) >= uint64(fs.MaxOrd()) {
							break
						}
						nextSet, ok := fs.NextSet(uint32(pivot) + 1)
						if !ok {
							break
						}
						target := DocID(nextSet)
						for k := range curs {
							if curs[k].doc >= target {
								break
							}
							ix.wandAdvance(sc, &curs[k], target)
						}
						continue
					}
				} else if !filterAllowsDoc(fs, res, pivot) {
					i := 0
					for i < len(curs) && curs[i].doc == pivot {
						i++
					}
					for j := 0; j < i; j++ {
						ix.wandAdvance(sc, &curs[j], pivot+1)
					}
					continue
				}
			}
			// Candidate: every cursor at the pivot contributes its
			// exact kid score; the document length probes once.
			dl := float64(sc.docLength(ix, pivot))
			sum := 0.0
			i := 0
			for i < len(curs) && curs[i].doc == pivot {
				sum += bm25One(curs[i].idfV, avg, curs[i].boost, ix.wandFreq(sc, &curs[i]), dl)
				i++
			}
			score := sum * boost
			if len(h) < topK {
				h = heapPush(h, topK, Scored{Doc: pivot, Score: score})
				threshValid = false
			} else if score > h[0].Score || (score == h[0].Score && pivot < h[0].Doc) {
				h = heapPush(h, topK, Scored{Doc: pivot, Score: score})
				threshValid = false
			}
			for j := 0; j < i; j++ {
				ix.wandAdvance(sc, &curs[j], pivot+1)
			}
		} else {
			// Never skip past a cursor's current block boundary without
			// re-evaluating the next block's upper bound.
			target := pivot
			for i := 0; i < pivotIdx; i++ {
				if curs[i].blkEnd < target {
					target = curs[i].blkEnd + 1
				}
			}
			for i := range curs {
				if curs[i].doc >= target {
					break
				}
				ix.wandAdvance(sc, &curs[i], target)
			}
		}
	}
	sc.topHeap = h[:0]
	sortScored(h)
	return append(out, h...), true
}

func wandOpenBlkEnd(p *postings, blk int) DocID {
	b1 := (blk + 1) * sealedBlockRows
	if b1 >= len(p.ids) {
		return wandExhausted
	}
	return p.ids[b1-1]
}

func wandSealedBlkEnd(s *sealedPostings, blk int) DocID {
	if blk+1 >= len(s.blk) {
		return wandExhausted
	}
	return DocID(s.first[blk+1]) - 1
}

// wandEnter positions a cursor at its first row and bounds that block.
func (ix *Index) wandEnter(sc *queryScratch, c *wandCursor) {
	p := c.p
	if p.sealed == nil {
		c.idx, c.blk = 0, 0
		if len(p.ids) == 0 {
			c.doc = wandExhausted
			c.ub = 0
			c.blkEnd = wandExhausted
			return
		}
		c.doc = p.ids[0]
		c.ub = ix.wandOpenBound(sc, c)
		c.blkEnd = wandOpenBlkEnd(p, 0)
		return
	}
	s := p.sealed
	c.blk, c.wrow = 0, 0
	if len(s.blk) > 0 {
		c.doc = DocID(s.first[0])
		c.ub = ix.wandSealedBound(c)
		c.blkEnd = wandSealedBlkEnd(s, 0)
		return
	}
	c.doc = wandExhausted
	c.ub = 0
	c.blkEnd = wandExhausted
}

// wandOpenBound bounds the cursor's current 128-row block: peak offset
// delta over minimum probed length, through the shared blockBound.
func (ix *Index) wandOpenBound(sc *queryScratch, c *wandCursor) float64 {
	p := c.p
	b0 := c.blk * sealedBlockRows
	b1 := b0 + sealedBlockRows
	if b1 > len(p.ids) {
		b1 = len(p.ids)
	}
	maxTF, minLen := uint32(0), uint32(0)
	for i := b0; i < b1; i++ {
		if f := p.off[i+1] - p.off[i]; f > maxTF {
			maxTF = f
		}
		if d := sc.docLength(ix, p.ids[i]); minLen == 0 || d < minLen {
			minLen = d
		}
	}
	return blockBound(c.idfV, c.avg, c.boost, float64(maxTF), minLen)
}

// wandSealedBound bounds the cursor's current sealed block in O(1) using the
// exact (maxTF, minDocLen) recorded at seal time — zero docID unpacking and
// zero docLength probes.
func (ix *Index) wandSealedBound(c *wandCursor) float64 {
	bl := &c.p.sealed.blk[c.blk]
	minLen := bl.minDocLen
	if minLen == 0 {
		minLen = ix.minDocLen
	}
	return blockBound(c.idfV, c.avg, c.boost, float64(bl.maxTF), minLen)
}

// wandAdvance moves a cursor to the first document at or past target,
// rebounding on block changes. Forward-only, like the traversal.
func (ix *Index) wandAdvance(sc *queryScratch, c *wandCursor, target DocID) {
	p := c.p
	if p.sealed == nil {
		n := len(p.ids)
		lo := c.idx
		if lo+1 < n && p.ids[lo+1] >= target {
			lo++
		} else {
			// Exponential gallop forward from c.idx.
			step := 1
			for step < n-lo && p.ids[lo+step] < target {
				lo += step
				step <<= 1
			}
			hi := n
			if step < n-lo {
				hi = lo + step
			}
			lo++
			for lo < hi {
				m := lo + (hi-lo)/2
				if p.ids[m] < target {
					lo = m + 1
				} else {
					hi = m
				}
			}
		}
		c.idx = lo
		if lo >= n {
			c.doc = wandExhausted
			c.ub = 0
			c.blkEnd = wandExhausted
			return
		}
		c.doc = p.ids[lo]
		if nb := lo / sealedBlockRows; nb != c.blk {
			c.blk = nb
			c.ub = ix.wandOpenBound(sc, c)
			c.blkEnd = wandOpenBlkEnd(p, nb)
		}
		return
	}
	s := p.sealed
	nBlk := len(s.blk)
	// Advance across sealed block firstDocIDs without decoding skipped
	// intermediate blocks: O(1) next-block check, then exponential gallop.
	if c.blk+1 < nBlk && DocID(s.first[c.blk+1]) <= target {
		if c.blk+2 >= nBlk || DocID(s.first[c.blk+2]) > target {
			c.blk++
		} else {
			lo := c.blk + 1
			step := 1
			for step < nBlk-lo && DocID(s.first[lo+step]) <= target {
				lo += step
				step <<= 1
			}
			hi := nBlk
			if step < nBlk-lo {
				hi = lo + step
			}
			lo++
			for lo < hi {
				m := lo + (hi-lo)/2
				if DocID(s.first[m]) <= target {
					lo = m + 1
				} else {
					hi = m
				}
			}
			c.blk = lo - 1
		}
		c.wrow = 0
		c.ub = ix.wandSealedBound(c)
		c.blkEnd = wandSealedBlkEnd(s, c.blk)
		if first := DocID(s.first[c.blk]); first == target {
			c.doc = first
			return
		}
	}
	bl := &s.blk[c.blk]
	if bl.idW == 0 {
		// Contiguous block: O(1) arithmetic seek with zero unpacking.
		first := DocID(s.first[c.blk])
		if target <= first {
			c.wrow = 0
			c.doc = first
			return
		}
		if uint64(target-first) < uint64(bl.rows) {
			c.wrow = int(target - first)
			c.doc = target
			return
		}
	} else {
		ids, _, _ := ix.sealedBlock(sc, s, c.blk)
		nIDs := len(ids)
		lo := c.wrow
		if lo+1 < nIDs && ids[lo+1] >= target {
			c.wrow = lo + 1
			c.doc = ids[lo+1]
			return
		}
		// Exponential gallop inside decoded block.
		step := 1
		for step < nIDs-lo && ids[lo+step] < target {
			lo += step
			step <<= 1
		}
		hi := nIDs
		if step < nIDs-lo {
			hi = lo + step
		}
		lo++
		for lo < hi {
			m := lo + (hi-lo)/2
			if ids[m] < target {
				lo = m + 1
			} else {
				hi = m
			}
		}
		if lo < nIDs {
			c.wrow = lo
			c.doc = ids[lo]
			return
		}
	}
	// Target fell past the end of c.blk; since s.first[c.blk+1] > target,
	// the next block's first doc is guaranteed >= target with zero unpacking.
	c.blk++
	c.wrow = 0
	if c.blk >= nBlk {
		c.doc = wandExhausted
		c.ub = 0
		c.blkEnd = wandExhausted
		return
	}
	c.doc = DocID(s.first[c.blk])
	c.ub = ix.wandSealedBound(c)
	c.blkEnd = wandSealedBlkEnd(s, c.blk)
}

// wandFreq reads a cursor's frequency at its current document: the
// offset delta on open lists, 1 immediately on cntW==0 sealed blocks,
// or the decoded count on variable-TF sealed blocks.
func (ix *Index) wandFreq(sc *queryScratch, c *wandCursor) float64 {
	p := c.p
	if p.sealed == nil {
		return float64(p.off[c.idx+1] - p.off[c.idx])
	}
	s := p.sealed
	if s.blk[c.blk].cntW == 0 {
		return 1
	}
	_, cnt, _ := ix.sealedBlock(sc, s, c.blk)
	return float64(cnt[c.wrow])
}
