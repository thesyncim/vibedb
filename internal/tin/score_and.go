package tin

import "github.com/thesyncim/vibedb/internal/filterset"

// Selective-AND top-K scoring.
//
// Score's old AND pipeline scores every kid's whole list, merges, then
// filters to the intersection: a `rare AND common` query scores tens of
// thousands of documents to keep a dozen. This path intersects first and
// scores only matched documents. The intersect tracks every keep doc's
// list position per kid — driver positions ride the filter, siblings
// resolve one position per driver doc — so scoring seeks frequencies
// directly and never re-probes: one membership probe per (kid, doc),
// period. Per-(term, doc) BM25 runs through the active kernel with
// pair-slot-matched rounding: positions below the odd tail run paired
// (SIMD lanes are independent, so any pairing rounds exactly like the
// whole-list call), and a matched odd tail runs scalar exactly like the
// kernel tail. Kids accumulate in query-kid order whatever order the
// intersect visited them, with the AND boost scaling after: exactly the
// canonical fold scoreIntoWithScratch defines, so this path and the
// streaming pipeline agree bit for bit, and whether a gate declined
// changes no score.

// andGatePre bounds the restricted path's work change: it compares the
// smallest kid against the total without matching, so a clearly
// unselective conjunction never pays a second match. The post-gate runs
// after the intersect, when the keep set is known, and compares keep work
// against streaming work directly: the intersect already tracked every
// keep doc's per-list position, so scoring the keep is direct reads plus
// kernel rows with no further probes, while streaming would score every
// list whole plus merge, filter, and select. The keep path proceeds
// whenever its document work does not exceed the total streaming work.
const andGatePre = 2

// scoreAndTopK appends an all-term AND's best topK hits in rank order,
// reporting false when the query falls outside the fast path (non-term
// kids, no top-K bound, or an unselective intersection the streaming
// pipeline serves better).
func (ix *Index) scoreAndTopK(sc *queryScratch, q Query, topK int, out []Scored) ([]Scored, bool) {
	return ix.scoreAndTopKFiltered(sc, q, topK, nil, nil, out)
}

func (ix *Index) scoreAndTopKFiltered(sc *queryScratch, q Query, topK int, fs *filterset.FilterSet, res OrdinalResolver, out []Scored) ([]Scored, bool) {
	kids := q.Kids
	if topK <= 0 || len(kids) == 0 || !allTerms(kids) {
		return out, false
	}
	if fs != nil && fs.Popcount() == 0 {
		return out, true
	}
	return ix.scoreAndTopKCoreFiltered(sc, kids, q.boostOf(), topK, fs, res, out, ix.nDocs,
		float64(ix.tokens)/float64(max(ix.nDocs, 1)), nil)
}

// scoreAndTopKCore is scoreAndTopK with caller-supplied corpus statistics:
// nDocs and avg anchor the shared view every shard ranks under, while df
// resolves each kid's global document frequency. List handling — the
// missing-kid empty, shortest-first reorder, selectivity gates — stays
// local: it gates the shard's own work. A shard missing a kid, or holding
// no documents, contributes nothing and still reports true, so the merge
// stays exact.
func (ix *Index) scoreAndTopKCore(sc *queryScratch, kids []Query, boost float64, topK int, out []Scored,
	nDocs int, avg float64, df func(term uint64) int) ([]Scored, bool) {
	return ix.scoreAndTopKCoreFiltered(sc, kids, boost, topK, nil, nil, out, nDocs, avg, df)
}

func (ix *Index) scoreAndTopKCoreFiltered(sc *queryScratch, kids []Query, boost float64, topK int, fs *filterset.FilterSet, res OrdinalResolver, out []Scored,
	nDocs int, avg float64, df func(term uint64) int) ([]Scored, bool) {
	if fs != nil && fs.Popcount() == 0 {
		return out, true
	}
	// Pre-gate on bare document frequencies, before paying a match.
	lists := sc.termLists[:0]
	total := 0
	for _, k := range kids {
		p := ix.postingsOf(k.Term)
		if p == nil {
			// A missing kid empties the intersection, mirroring
			// matchTermsInto; nothing scores, nothing appends.
			sc.termLists = lists
			return out, true
		}
		lists = append(lists, p)
		total += p.docCount()
	}
	sc.termLists = lists
	// Shortest-first by the shared df view drives the intersect; sums
	// never depend on it (they fold in query-kid order below).
	short := 0
	shortDF := lists[0].docCount()
	if df != nil {
		shortDF = df(kids[0].Term)
	}
	for i := 1; i < len(lists); i++ {
		d := lists[i].docCount()
		if df != nil {
			d = df(kids[i].Term)
		}
		if d < shortDF {
			short = i
			shortDF = d
		}
	}
	lists[0], lists[short] = lists[short], lists[0]
	if fs == nil && lists[0].docCount()*len(lists) > total/andGatePre {
		return out, false
	}
	keep, poss := ix.andIntersectFiltered(sc, lists, fs, res)
	if fs == nil && int64(len(keep))*int64(len(lists)) > int64(total) {
		return out, false
	}
	if len(keep) == 0 || nDocs == 0 {
		return out, true
	}
	// Bulk-extend the staging lanes once per query so the fill loops
	// below store by index with no per-row bounds checks; sums are
	// re-zeroed because the scratch persists across calls.
	dl := extendN(sc.andDL[:0], len(keep))
	for i, d := range keep {
		dl[i] = float64(sc.docLength(ix, d))
	}
	sums := extendN(sc.andSums[:0], len(keep))
	clear(sums)
	// Accumulate in query-kid order, not intersection order: list 0 is
	// kid short and list short is kid 0, so the sums are the canonical
	// left fold whatever the gates or list lengths picked.
	for ki, k := range kids {
		li := swappedLane(ki, short)
		dfVal := lists[li].docCount()
		if df != nil {
			dfVal = df(k.Term)
		}
		ix.andKidScores(sc, lists[li], idf(nDocs, dfVal), avg, k.boostOf(), poss[li], dl, sums)
	}
	h := sc.topHeap[:0]
	for i, d := range keep {
		// heapPush re-checks this first; skipping the call for
		// rejected rows keeps the hot loop call-free, mirroring the
		// single-term path.
		c := Scored{Doc: d, Score: sums[i] * boost}
		if len(h) < topK || worseScored(h[0], c) {
			h = heapPush(h, topK, c)
		}
	}
	sc.topHeap = h[:0]
	sc.andDL, sc.andSums = dl[:0], sums[:0]
	sortScored(h)
	return append(out, h...), true
}

// scoreAndFull appends the full all-term AND ranking in rank order: the
// top-K core's intersect, query-kid-order accumulation, and kernel lanes,
// but with no gates and no heap — every keep document scores, so the full
// path never declines. df is the shared view's document frequency (global
// for one index, pinned for segments); merged per-shard full rankings
// carry exactly the sums the single index would. Lanes ride the same
// query-owned staging as the top-K core.
func (ix *Index) scoreAndFull(sc *queryScratch, kids []Query, boost float64, out []Scored,
	nDocs int, avg float64, df func(term uint64) int) ([]Scored, bool) {
	lists := sc.termLists[:0]
	for _, k := range kids {
		p := ix.postingsOf(k.Term)
		if p == nil {
			sc.termLists = lists
			return out, true
		}
		lists = append(lists, p)
	}
	sc.termLists = lists
	// Shortest-first by the shared df view, exactly like the top-K core.
	short := 0
	for i := range lists {
		if df(kids[i].Term) < df(kids[short].Term) {
			short = i
		}
	}
	lists[0], lists[short] = lists[short], lists[0]
	keep, poss := ix.andIntersect(sc, lists)
	if len(keep) == 0 || nDocs == 0 {
		return out, true
	}
	dl := extendN(sc.andDL[:0], len(keep))
	for i, d := range keep {
		dl[i] = float64(sc.docLength(ix, d))
	}
	sums := extendN(sc.andSums[:0], len(keep))
	clear(sums)
	// Accumulate in query-kid order, not intersection order: list 0 is
	// kid short and list short is kid 0, so the sums are the canonical
	// left fold whatever the gates or list lengths picked.
	for ki, k := range kids {
		li := swappedLane(ki, short)
		ix.andKidScores(sc, lists[li], idf(nDocs, df(k.Term)), avg, k.boostOf(), poss[li], dl, sums)
	}
	base := len(out)
	for i, d := range keep {
		out = append(out, Scored{Doc: d, Score: sums[i] * boost})
	}
	sc.andDL, sc.andSums = dl[:0], sums[:0]
	sortScored(out[base:])
	return out, true
}

// swappedLane maps query kid ki to its lane after the shortest-first swap
// of lanes 0 and short.
func swappedLane(ki, short int) int {
	switch ki {
	case 0:
		return short
	case short:
		return 0
	}
	return ki
}

// andIntersect intersects shortest-first lists, tracking every keep
// doc's position per list. It returns the keep set with one position
// lane per list; lanes share andPos in stride of the driver length.
// The keep SET matches matchTermsInto exactly (same driver, same gates,
// same order); only the tracked positions are new.
func (ix *Index) andIntersect(sc *queryScratch, lists []*postings) ([]DocID, [][]int) {
	return ix.andIntersectFiltered(sc, lists, nil, nil)
}

func (ix *Index) andIntersectFiltered(sc *queryScratch, lists []*postings, fs *filterset.FilterSet, res OrdinalResolver) ([]DocID, [][]int) {
	driver := ix.appendList(sc.andKeep[:0], lists[0])
	sc.andKeep = driver
	stride := len(driver)
	// One bulk extension for all lanes: every slot is overwritten
	// before any read in the loops below, so no per-slot append
	// bounds checks and no zeroing.
	pos := extendN(sc.andPos[:0], len(lists)*stride)
	sc.andPos = pos
	lane := func(k int) []int { return pos[k*stride : (k+1)*stride] }
	if fs == nil {
		for i := range driver {
			lane(0)[i] = i
		}
	} else {
		w := 0
		if res == nil {
			for i, d := range driver {
				if fs.HasUint64(uint64(d)) {
					driver[w] = d
					lane(0)[w] = i
					w++
				}
			}
		} else {
			for i, d := range driver {
				if filterAllowsDoc(fs, res, d) {
					driver[w] = d
					lane(0)[w] = i
					w++
				}
			}
		}
		driver = driver[:w]
		if w == 0 {
			sc.andKeep = driver
			poss := sc.andPoss[:0]
			for k := range lists {
				poss = append(poss, lane(k)[:0])
			}
			sc.andPoss = poss
			return driver, poss
		}
	}
	for o := 1; o < len(lists); o++ {
		l := lists[o]
		if l.docCount() < gallopRatioGate*len(driver) {
			// The sibling side is read-only in the merge, so an
			// open list walks in place: only sealed lists pay the
			// andOther decode.
			other := l.ids
			if l.sealed != nil {
				other = ix.appendList(sc.andOther[:0], l)
				sc.andOther = other
			}
			w, i, j := 0, 0, 0
			nd, no := len(driver), len(other)
			for i < nd && j < no {
				di := driver[i]
				oj := other[j]
				if di < oj {
					i++
				} else if di > oj {
					j++
				} else {
					driver[w] = di
					if w != i {
						for k := 0; k < o; k++ {
							lane(k)[w] = lane(k)[i]
						}
					}
					lane(o)[w] = j
					w++
					i++
					j++
				}
			}
			driver = driver[:w]
			continue
		}
		// Monotonic exponential gallop: driver is strictly ascending, so
		// neither open nor sealed probes restart from index 0 / block 0.
		w := 0
		if l.sealed == nil {
			ids := l.ids
			nIDs := len(ids)
			j := 0
			for i, d := range driver {
				if j >= nIDs {
					break
				}
				if ids[j] > d {
					continue
				}
				if ids[j] == d {
					driver[w] = d
					if w != i {
						for k := 0; k < o; k++ {
							lane(k)[w] = lane(k)[i]
						}
					}
					lane(o)[w] = j
					w++
					j++
					continue
				}
				step := 1
				lo := j
				for step < nIDs-lo && ids[lo+step] < d {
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
					if ids[m] < d {
						lo = m + 1
					} else {
						hi = m
					}
				}
				j = lo
				if j < nIDs && ids[j] == d {
					driver[w] = d
					if w != i {
						for k := 0; k < o; k++ {
							lane(k)[w] = lane(k)[i]
						}
					}
					lane(o)[w] = j
					w++
					j++
				}
			}
		} else {
			s := l.sealed
			nBlk := len(s.blk)
			curBlk := 0
			for i, d := range driver {
				if curBlk >= nBlk {
					break
				}
				if DocID(s.first[curBlk]) > d {
					continue
				}
				if curBlk+1 < nBlk && DocID(s.first[curBlk+1]) <= d {
					if curBlk+2 >= nBlk || DocID(s.first[curBlk+2]) > d {
						curBlk++
					} else {
						lo := curBlk + 1
						step := 1
						for step < nBlk-lo && DocID(s.first[lo+step]) <= d {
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
							if DocID(s.first[m]) <= d {
								lo = m + 1
							} else {
								hi = m
							}
						}
						curBlk = lo - 1
					}
				}
				row, ok := ix.sealedBlockFindRow(sc, s, curBlk, d)
				if !ok {
					continue
				}
				driver[w] = d
				if w != i {
					for k := 0; k < o; k++ {
						lane(k)[w] = lane(k)[i]
					}
				}
				lane(o)[w] = row
				w++
			}
		}
		driver = driver[:w]
		if len(driver) == 0 {
			break
		}
	}
	sc.andKeep = driver
	poss := sc.andPoss[:0]
	for k := range lists {
		poss = append(poss, lane(k)[:len(driver)])
	}
	sc.andPoss = poss
	return driver, poss
}

// sealedBlockFindRow locates doc inside sealed block b, matching
// sealedFindRow's cache-on-second-miss policy without re-searching s.first.
func (ix *Index) sealedBlockFindRow(sc *queryScratch, s *sealedPostings, b int, doc DocID) (int, bool) {
	if s.blk[b].idW == 0 {
		first := DocID(s.first[b])
		if doc < first || uint64(doc-first) >= uint64(s.blk[b].rows) {
			return 0, false
		}
		return b*sealedBlockRows + int(doc-first), true
	}
	for i := range sc.blk {
		if sc.blk[i].src == s && sc.blk[i].num == b {
			return binaryBlockRow(b, sc.blk[i].ids[:sc.blk[i].rows], doc)
		}
	}
	if sc.missSrc == s && sc.missBlk == b {
		sc.missSrc = nil
		ids, _, _ := ix.sealedBlock(sc, s, b)
		return binaryBlockRow(b, ids, doc)
	}
	sc.missSrc, sc.missBlk = s, b
	return linearBlockRow(s, b, doc)
}

// listPos resolves one document's position in either layout: binary
// search over the open array, block index plus cached search sealed.
func (ix *Index) listPos(sc *queryScratch, p *postings, doc DocID) (int, bool) {
	if p.sealed == nil {
		lo, hi := 0, len(p.ids)
		for lo < hi {
			m := lo + (hi-lo)/2
			if p.ids[m] < doc {
				lo = m + 1
			} else {
				hi = m
			}
		}
		if lo < len(p.ids) && p.ids[lo] == doc {
			return lo, true
		}
		return 0, false
	}
	return ix.sealedFindRow(sc, p.sealed, doc)
}

// andKidScores accumulates one term kid's boost-scaled BM25 over keep
// into sums, reading frequencies by position. Positions below the list's
// odd tail stage for the kernel; a matched tail runs scalar, exactly
// like the kernel's own tail.
// extendN grows s by n elements reusing capacity, allocating only on
// growth; the caller overwrites every new element before reading, so
// fill loops store by index with no per-row append bounds checks.
func extendN[S ~[]E, E any](s S, n int) S {
	if n > cap(s)-len(s) {
		ns := make(S, len(s), len(s)+n)
		copy(ns, s)
		s = ns
	}
	return s[:len(s)+n]
}

func (ix *Index) andKidScores(qsc *queryScratch, p *postings, idfV, avg, kidBoost float64, poss []int, dl, sums []float64) {
	// Staging stores by index into one bulk extension: no per-row
	// append bounds checks. The fill splits by layout so the hot
	// loops stay call-free (andFreqAt does not inline); both stage
	// the identical values in keep order.
	ptf := extendN(qsc.andPTF[:0], len(poss))
	pdl := extendN(qsc.andPDL[:0], len(poss))
	if p.sealed == nil {
		for i, pos := range poss {
			ptf[i] = float64(p.off[pos+1] - p.off[pos])
			pdl[i] = dl[i]
		}
	} else {
		s := p.sealed
		for i, pos := range poss {
			bl := &s.blk[pos/sealedBlockRows]
			if bl.cntW == 0 {
				ptf[i] = 1
			} else {
				wrow := uint32(pos % sealedBlockRows)
				r := packReaderSeek(s.cnts, bl.cntOff, wrow*uint32(bl.cntW))
				ptf[i] = float64(r.next(bl.cntW) + 1)
			}
			pdl[i] = dl[i]
		}
	}
	// Every keep document rides the kernel lanes (odd counts pad
	// inside bm25Scores): lane assignment never depends on list
	// length, so sharded and single indexes score each document
	// identically. Routing tails through the scalar spelling instead
	// measured 1-ulp flips that broke rank identity.
	if len(ptf) > 0 {
		sc := bm25Scores(idfV, avg, kidBoost, ptf, pdl, qsc.scoreOut[:0])
		for j := range sc {
			sums[j] += sc[j]
		}
		qsc.scoreOut = sc[:0]
	}
	qsc.andPTF, qsc.andPDL = ptf[:0], pdl[:0]
}
