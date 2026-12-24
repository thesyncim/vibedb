package pgfts

import (
	"math"
	"math/bits"
	"slices"
)

// DefaultBP128DeltaMaxDocs bounds buffered delta documents before callers merge
// BP128DeltaOverlay back into the immutable BP128Index.
const DefaultBP128DeltaMaxDocs = 1024

type bp128DeltaPosting struct {
	docID uint32
	tf    uint32
}

type bp128DeltaCursor struct {
	termID    int
	idf       float64
	postings  []bp128DeltaPosting
	pos       int
	curDoc    uint32
	curTF     uint32
	positive  bool
	exhausted bool
}

// BP128DeltaOverlay layers compact incremental inserts, updates, and deletes
// directly over an immutable BP128Index without rescanning the table or
// allocating a duplicate tin.Index.
//
// Invariant: base docIDs occupy [0, baseDocs) and delta docIDs are assigned
// monotonically from [baseDocs, nextDocID). Every per-term delta posting list
// remains strictly sorted ascending by docID.
//
// Not internally synchronized; callers guard access with their index lock.
type BP128DeltaOverlay struct {
	baseDocs       uint32
	nextDocID      uint32
	deadBase       []uint64
	deadBaseCount  int
	deadBaseLen    uint64
	deadDelta      []uint64
	deadDeltaCount int
	deltaDocLens   []uint32
	deltaTotalLen  uint64
	termNames      []string
	termIDByName   map[string]int
	termPostings   [][]bp128DeltaPosting
	termLiveDF     []uint32
	docTerms       [][]int // per delta slot term IDs for exact DF decrement on Kill
}

// NewBP128DeltaOverlay creates an empty delta overlay stacked on baseDocs.
func NewBP128DeltaOverlay(baseDocs int) *BP128DeltaOverlay {
	if baseDocs < 0 {
		baseDocs = 0
	}
	return &BP128DeltaOverlay{
		baseDocs:  uint32(baseDocs),
		nextDocID: uint32(baseDocs),
	}
}

// Reset clears the overlay and anchors it at a new baseDocs count, retaining
// allocated backing storage when practical.
func (d *BP128DeltaOverlay) Reset(baseDocs int) {
	if d == nil {
		return
	}
	if baseDocs < 0 {
		baseDocs = 0
	}
	d.baseDocs = uint32(baseDocs)
	d.nextDocID = uint32(baseDocs)
	clear(d.deadBase)
	d.deadBase = d.deadBase[:0]
	d.deadBaseCount = 0
	d.deadBaseLen = 0
	clear(d.deadDelta)
	d.deadDelta = d.deadDelta[:0]
	d.deadDeltaCount = 0
	d.deltaDocLens = d.deltaDocLens[:0]
	d.deltaTotalLen = 0
	clear(d.termNames)
	d.termNames = d.termNames[:0]
	clear(d.termIDByName)
	for i := range d.termPostings {
		d.termPostings[i] = d.termPostings[i][:0]
	}
	d.termPostings = d.termPostings[:0]
	d.termLiveDF = d.termLiveDF[:0]
	for i := range d.docTerms {
		d.docTerms[i] = d.docTerms[i][:0]
	}
	d.docTerms = d.docTerms[:0]
}

// BaseDocs returns the number of documents in the anchored base BP128Index.
func (d *BP128DeltaOverlay) BaseDocs() int {
	if d == nil {
		return 0
	}
	return int(d.baseDocs)
}

// NextDocID returns the docID that the next AddTSVector call will assign.
func (d *BP128DeltaOverlay) NextDocID() uint32 {
	if d == nil {
		return 0
	}
	return d.nextDocID
}

// DeltaDocs returns the total number of delta slots appended (live + dead).
func (d *BP128DeltaOverlay) DeltaDocs() int {
	if d == nil {
		return 0
	}
	return len(d.deltaDocLens)
}

// LiveDeltaDocs returns the number of non-deleted delta documents.
func (d *BP128DeltaOverlay) LiveDeltaDocs() int {
	if d == nil {
		return 0
	}
	return len(d.deltaDocLens) - d.deadDeltaCount
}

// DeadBaseCount returns the number of tombstoned base documents.
func (d *BP128DeltaOverlay) DeadBaseCount() int {
	if d == nil {
		return 0
	}
	return d.deadBaseCount
}

// HasDead reports whether any base or delta document has been tombstoned.
func (d *BP128DeltaOverlay) HasDead() bool {
	return d != nil && (d.deadBaseCount > 0 || d.deadDeltaCount > 0)
}

// IsEmpty reports whether the overlay has zero tombstones and zero delta docs.
func (d *BP128DeltaOverlay) IsEmpty() bool {
	return d == nil || (d.deadBaseCount == 0 && len(d.deltaDocLens) == 0)
}

// ShouldMerge reports whether buffered delta docs reached maxDocs.
func (d *BP128DeltaOverlay) ShouldMerge(maxDocs int) bool {
	if d == nil {
		return false
	}
	if maxDocs <= 0 {
		maxDocs = DefaultBP128DeltaMaxDocs
	}
	return len(d.deltaDocLens) >= maxDocs
}

func bp128DocIsDead(docID uint32, isDead func(uint32) bool, deadBits []uint64) bool {
	if len(deadBits) > 0 {
		w := int(docID >> 6)
		if w < len(deadBits) && (deadBits[w]&(uint64(1)<<(docID&63))) != 0 {
			return true
		}
	}
	return isDead != nil && isDead(docID)
}

func bp128BitsetTest(bits []uint64, docID uint32) bool {
	w := int(docID >> 6)
	if w >= len(bits) {
		return false
	}
	return (bits[w] & (uint64(1) << (docID & 63))) != 0
}

func bp128BitsetSet(bits []uint64, docID uint32) ([]uint64, bool) {
	w := int(docID >> 6)
	if w >= len(bits) {
		grow := make([]uint64, w+1)
		copy(grow, bits)
		bits = grow
	}
	mask := uint64(1) << (docID & 63)
	if (bits[w] & mask) != 0 {
		return bits, false
	}
	bits[w] |= mask
	return bits, true
}

// IsBaseDead reports whether base docID has been tombstoned.
func (d *BP128DeltaOverlay) IsBaseDead(docID uint32) bool {
	if d == nil || d.deadBaseCount == 0 || docID >= d.baseDocs {
		return false
	}
	return bp128BitsetTest(d.deadBase, docID)
}

// IsDeltaDead reports whether delta docID (>= baseDocs) has been tombstoned.
func (d *BP128DeltaOverlay) IsDeltaDead(docID uint32) bool {
	if d == nil || d.deadDeltaCount == 0 || docID < d.baseDocs || docID >= d.nextDocID {
		return false
	}
	return bp128BitsetTest(d.deadDelta, docID-d.baseDocs)
}

// IsDead reports whether docID (base or delta) has been tombstoned.
func (d *BP128DeltaOverlay) IsDead(docID uint32) bool {
	if d == nil {
		return false
	}
	if docID < d.baseDocs {
		return d.IsBaseDead(docID)
	}
	return d.IsDeltaDead(docID)
}

// Kill tombstones docID. baseDocLen is only consulted when docID < baseDocs
// (typically base.DocLen(docID)). Returns true if docID transitioned from live
// to dead.
func (d *BP128DeltaOverlay) Kill(docID uint32, baseDocLen uint32) bool {
	if d == nil || docID >= d.nextDocID {
		return false
	}
	if docID < d.baseDocs {
		var newlyDead bool
		d.deadBase, newlyDead = bp128BitsetSet(d.deadBase, docID)
		if !newlyDead {
			return false
		}
		d.deadBaseCount++
		d.deadBaseLen += uint64(baseDocLen)
		return true
	}
	slot := docID - d.baseDocs
	var newlyDead bool
	d.deadDelta, newlyDead = bp128BitsetSet(d.deadDelta, slot)
	if !newlyDead {
		return false
	}
	d.deadDeltaCount++
	d.deltaTotalLen -= uint64(d.deltaDocLens[slot])
	for _, tid := range d.docTerms[slot] {
		if d.termLiveDF[tid] > 0 {
			d.termLiveDF[tid]--
		}
	}
	return true
}

func (d *BP128DeltaOverlay) internTerm(lex []byte) int {
	if d.termIDByName == nil {
		d.termIDByName = make(map[string]int, 32)
	}
	if tid, ok := d.termIDByName[string(lex)]; ok {
		return tid
	}
	s := string(lex)
	tid := len(d.termNames)
	d.termNames = append(d.termNames, s)
	d.termIDByName[s] = tid
	if tid < cap(d.termPostings) {
		d.termPostings = d.termPostings[:tid+1]
		d.termPostings[tid] = d.termPostings[tid][:0]
	} else {
		d.termPostings = append(d.termPostings, nil)
	}
	d.termLiveDF = append(d.termLiveDF, 0)
	return tid
}

// AddTSVector appends v to the delta overlay and returns its assigned docID.
func (d *BP128DeltaOverlay) AddTSVector(v *TSVector) uint32 {
	docID := d.nextDocID
	d.nextDocID++
	slot := int(docID - d.baseDocs)
	var docLen uint32
	var termList []int
	if slot < cap(d.docTerms) {
		d.docTerms = d.docTerms[:slot+1]
		termList = d.docTerms[slot][:0]
	} else {
		d.docTerms = append(d.docTerms, nil)
	}
	if v != nil {
		for i := range v.Entries {
			e := v.Entries[i]
			tf := e.PosLen
			if tf == 0 {
				tf = 1
			}
			docLen += tf
			lex := v.Arena[e.ArenaOff : e.ArenaOff+e.ArenaLen]
			tid := d.internTerm(lex)
			d.termPostings[tid] = append(d.termPostings[tid], bp128DeltaPosting{docID: docID, tf: tf})
			d.termLiveDF[tid]++
			termList = append(termList, tid)
		}
	}
	d.docTerms[slot] = termList
	d.deltaDocLens = append(d.deltaDocLens, docLen)
	d.deltaTotalLen += uint64(docLen)
	return docID
}

func (d *BP128DeltaOverlay) lookupTerm(lex []byte) int {
	if d == nil || len(d.termIDByName) == 0 {
		return -1
	}
	if tid, ok := d.termIDByName[string(lex)]; ok {
		return tid
	}
	return -1
}

func (d *BP128DeltaOverlay) advanceCursor(c *bp128DeltaCursor, target uint32) {
	if c.exhausted || c.curDoc >= target {
		return
	}
	p := c.pos + 1
	pl := c.postings
	for p < len(pl) && pl[p].docID < target {
		p++
	}
	if p >= len(pl) {
		c.exhausted = true
		c.pos = len(pl)
		return
	}
	c.pos = p
	c.curDoc = pl[p].docID
	c.curTF = pl[p].tf
}

func (d *BP128DeltaOverlay) loadCursor(c *bp128DeltaCursor, tid int, positive bool, idf float64) {
	pl := d.termPostings[tid]
	c.termID = tid
	c.idf = idf
	c.postings = pl
	c.pos = 0
	c.positive = positive
	if len(pl) == 0 {
		c.exhausted = true
		return
	}
	c.exhausted = false
	c.curDoc = pl[0].docID
	c.curTF = pl[0].tf
}

func evalBP128DeltaNode(q *TSQuery, nodeIdx int32, nodeTerm []int, cursors []bp128DeltaCursor, docID uint32) bool {
	n := q.Nodes[nodeIdx]
	switch n.Op {
	case OpLexeme:
		ci := nodeTerm[nodeIdx]
		if ci < 0 {
			return false
		}
		c := &cursors[ci]
		return !c.exhausted && c.curDoc == docID
	case OpNot:
		return !evalBP128DeltaNode(q, n.Left, nodeTerm, cursors, docID)
	case OpAnd:
		return evalBP128DeltaNode(q, n.Left, nodeTerm, cursors, docID) &&
			evalBP128DeltaNode(q, n.Right, nodeTerm, cursors, docID)
	case OpOr:
		return evalBP128DeltaNode(q, n.Left, nodeTerm, cursors, docID) ||
			evalBP128DeltaNode(q, n.Right, nodeTerm, cursors, docID)
	default:
		return false
	}
}

func (d *BP128DeltaOverlay) bindQueryCursors(q *TSQuery, sc *BP128Scratch) ([]bp128DeltaCursor, []int) {
	nNodes := len(q.Nodes)
	if cap(sc.deltaNodeTerm) < nNodes {
		sc.deltaNodeTerm = make([]int, nNodes)
	} else {
		sc.deltaNodeTerm = sc.deltaNodeTerm[:nNodes]
	}
	for i := range sc.deltaNodeTerm {
		sc.deltaNodeTerm[i] = -1
	}
	if cap(sc.deltaCursors) < nNodes {
		sc.deltaCursors = make([]bp128DeltaCursor, nNodes)
	} else {
		sc.deltaCursors = sc.deltaCursors[:0]
	}
	active := 0
	var bind func(nodeIdx int32, negated bool)
	bind = func(nodeIdx int32, negated bool) {
		n := q.Nodes[nodeIdx]
		switch n.Op {
		case OpLexeme:
			lex := q.Arena[n.LexOff : n.LexOff+n.LexLen]
			tid := d.lookupTerm(lex)
			if tid < 0 || d.termLiveDF[tid] == 0 {
				sc.deltaNodeTerm[nodeIdx] = -1
				return
			}
			for ci := range active {
				if sc.deltaCursors[ci].termID == tid {
					if !negated {
						sc.deltaCursors[ci].positive = true
					}
					sc.deltaNodeTerm[nodeIdx] = ci
					return
				}
			}
			if active == len(sc.deltaCursors) {
				sc.deltaCursors = sc.deltaCursors[:active+1]
			}
			d.loadCursor(&sc.deltaCursors[active], tid, !negated, 0)
			sc.deltaNodeTerm[nodeIdx] = active
			active++
		case OpNot:
			bind(n.Left, !negated)
		case OpAnd, OpOr:
			bind(n.Left, negated)
			bind(n.Right, negated)
		}
	}
	bind(q.Root, false)
	return sc.deltaCursors[:active], sc.deltaNodeTerm
}

func (d *BP128DeltaOverlay) countExactInto(q *TSQuery, sc *BP128Scratch) int64 {
	if d == nil || d.LiveDeltaDocs() == 0 {
		return 0
	}
	cursors, nodeTerm := d.bindQueryCursors(q, sc)
	if !bp128HasMatchableDoc(q, q.Root, nodeTerm) {
		return 0
	}
	var count int64
	for {
		minDoc := uint32(math.MaxUint32)
		livePos := 0
		for i := range cursors {
			c := &cursors[i]
			if c.exhausted || !c.positive {
				continue
			}
			livePos++
			if c.curDoc < minDoc {
				minDoc = c.curDoc
			}
		}
		if livePos == 0 {
			break
		}
		for i := range cursors {
			c := &cursors[i]
			if !c.positive && !c.exhausted && c.curDoc < minDoc {
				d.advanceCursor(c, minDoc)
			}
		}
		if evalBP128DeltaNode(q, q.Root, nodeTerm, cursors, minDoc) {
			if !d.IsDeltaDead(minDoc) {
				count++
			}
		}
		for i := range cursors {
			c := &cursors[i]
			if c.positive && !c.exhausted && c.curDoc == minDoc {
				d.advanceCursor(c, minDoc+1)
			}
		}
	}
	return count
}

// CountExactWithDeltaInto returns the exact live count of documents matching q
// across the immutable base BP128Index and incremental BP128DeltaOverlay.
// Warm calls execute with 0 B/op, 0 allocs/op.
func CountExactWithDeltaInto(base *BP128Index, delta *BP128DeltaOverlay, q *TSQuery, sc *BP128Scratch) (int64, bool, error) {
	if delta == nil || delta.IsEmpty() {
		return base.CountExactInto(q, sc, nil)
	}
	if base == nil {
		return 0, false, nil
	}
	if q == nil || q.Empty() {
		return 0, true, nil
	}
	if !SupportsExactBP128Query(q) {
		return 0, false, nil
	}
	if !bp128RequiresPositiveMatch(q, q.Root, false) {
		return 0, false, nil
	}
	if sc == nil {
		var local BP128Scratch
		sc = &local
	}
	var total int64
	if base.numDocs > 0 {
		var deadBits []uint64
		if delta.deadBaseCount > 0 {
			deadBits = delta.deadBase
		}
		bc, handled, err := base.countExactInternal(q, sc, nil, deadBits)
		if err != nil || !handled {
			return 0, handled, err
		}
		total += bc
	}
	if delta.LiveDeltaDocs() > 0 {
		total += delta.countExactInto(q, sc)
	}
	return total, true, nil
}

func (idx *BP128Index) countDeadInTerm(ti int, deadBits []uint64, sc *BP128Scratch) int {
	if len(deadBits) == 0 || ti < 0 || ti >= len(idx.termDF) {
		return 0
	}
	bs := int(idx.termBlockOffs[ti])
	be := int(idx.termBlockOffs[ti+1])
	if bs >= be {
		return 0
	}
	var c bp128Cursor
	c.termIdx = ti
	c.blockStart = bs
	c.blockEnd = be
	idx.loadBlockDocs(&c, bs)
	dead := 0
	for {
		for i := range c.docCount {
			if bp128BitsetTest(deadBits, c.docs[i]) {
				dead++
			}
		}
		next := c.blockIdx + 1
		if next >= be {
			break
		}
		idx.loadBlockDocs(&c, next)
	}
	_ = sc
	return dead
}

// SearchBM25ExactWithDeltaInto evaluates an exact boolean TSQuery across base
// and delta, computing exact live BM25 IDF and avgDocLen (excluding tombstoned
// docs) and returning the merged top-k hits. Warm calls execute with 0 B/op,
// 0 allocs/op.
func SearchBM25ExactWithDeltaInto(base *BP128Index, delta *BP128DeltaOverlay, q *TSQuery, k int, dst []BM25Hit, sc *BP128Scratch) ([]BM25Hit, bool, error) {
	if delta == nil || delta.IsEmpty() {
		return base.SearchBM25ExactInto(q, k, dst, sc)
	}
	if base == nil {
		return dst[:0], false, nil
	}
	if q == nil || q.Empty() || k <= 0 {
		return dst[:0], true, nil
	}
	if !SupportsExactBP128Query(q) {
		return dst[:0], false, nil
	}
	if !bp128RequiresPositiveMatch(q, q.Root, false) {
		return dst[:0], false, nil
	}
	liveN := base.numDocs - delta.deadBaseCount + delta.LiveDeltaDocs()
	if liveN <= 0 {
		return dst[:0], true, nil
	}
	var liveTotalLen uint64
	if base.totalDocLen >= delta.deadBaseLen {
		liveTotalLen = base.totalDocLen - delta.deadBaseLen
	}
	liveTotalLen += delta.deltaTotalLen
	liveAvgLen := float64(liveTotalLen) / float64(liveN)

	if sc == nil {
		var local BP128Scratch
		sc = &local
	}
	if cap(dst) < k {
		dst = make([]BM25Hit, 0, k)
	} else {
		dst = dst[:0]
	}

	nNodes := len(q.Nodes)
	if cap(sc.nodeTerm) < nNodes {
		sc.nodeTerm = make([]int, nNodes)
	} else {
		sc.nodeTerm = sc.nodeTerm[:nNodes]
	}
	for i := range sc.nodeTerm {
		sc.nodeTerm[i] = -1
	}
	if cap(sc.cursors) < nNodes {
		sc.cursors = make([]bp128Cursor, nNodes)
	} else {
		sc.cursors = sc.cursors[:0]
	}

	if cap(sc.deltaNodeTerm) < nNodes {
		sc.deltaNodeTerm = make([]int, nNodes)
	} else {
		sc.deltaNodeTerm = sc.deltaNodeTerm[:nNodes]
	}
	for i := range sc.deltaNodeTerm {
		sc.deltaNodeTerm[i] = -1
	}
	if cap(sc.deltaCursors) < nNodes {
		sc.deltaCursors = make([]bp128DeltaCursor, nNodes)
	} else {
		sc.deltaCursors = sc.deltaCursors[:0]
	}

	baseActive := 0
	deltaActive := 0
	var deadBits []uint64
	if delta.deadBaseCount > 0 {
		deadBits = delta.deadBase
	}
	var bind func(nodeIdx int32, negated bool)
	bind = func(nodeIdx int32, negated bool) {
		n := q.Nodes[nodeIdx]
		switch n.Op {
		case OpLexeme:
			lex := q.Arena[n.LexOff : n.LexOff+n.LexLen]
			ti := -1
			if base.numDocs > 0 {
				ti = base.findTerm(lex)
			}
			dtid := -1
			if delta.LiveDeltaDocs() > 0 {
				dtid = delta.lookupTerm(lex)
				if dtid >= 0 && delta.termLiveDF[dtid] == 0 {
					dtid = -1
				}
			}
			var df int
			if ti >= 0 {
				baseDF := int(base.termDF[ti])
				if len(deadBits) > 0 {
					baseDF -= base.countDeadInTerm(ti, deadBits, sc)
				}
				if baseDF > 0 {
					df += baseDF
				} else {
					ti = -1
				}
			}
			if dtid >= 0 {
				df += int(delta.termLiveDF[dtid])
			}
			idf := 0.0
			if df > 0 {
				idf = bm25IDF(liveN, df)
				if idf < 0 {
					idf = 0
				}
			}
			if ti >= 0 {
				found := false
				for ci := range baseActive {
					if sc.cursors[ci].termIdx == ti {
						if !negated {
							sc.cursors[ci].positive = true
						}
						sc.nodeTerm[nodeIdx] = ci
						found = true
						break
					}
				}
				if !found {
					bs := int(base.termBlockOffs[ti])
					be := int(base.termBlockOffs[ti+1])
					if bs < be {
						if baseActive == len(sc.cursors) {
							sc.cursors = sc.cursors[:baseActive+1]
						}
						c := &sc.cursors[baseActive]
						c.termIdx = ti
						c.idf = idf
						c.blockStart = bs
						c.blockEnd = be
						c.termMax = base.termUpperBound(bs, be, c.idf, liveAvgLen)
						c.positive = !negated
						c.exhausted = false
						base.loadBlock(c, bs)
						if liveAvgLen != base.avgDocLen {
							blk := base.blockMeta[bs]
							c.blockMax = bm25Score(c.idf, uint32(blk.maxTF), uint32(blk.minDocLen), liveAvgLen)
						}
						sc.nodeTerm[nodeIdx] = baseActive
						baseActive++
					}
				}
			}
			if dtid >= 0 {
				found := false
				for ci := range deltaActive {
					if sc.deltaCursors[ci].termID == dtid {
						if !negated {
							sc.deltaCursors[ci].positive = true
						}
						sc.deltaNodeTerm[nodeIdx] = ci
						found = true
						break
					}
				}
				if !found {
					if deltaActive == len(sc.deltaCursors) {
						sc.deltaCursors = sc.deltaCursors[:deltaActive+1]
					}
					delta.loadCursor(&sc.deltaCursors[deltaActive], dtid, !negated, idf)
					sc.deltaNodeTerm[nodeIdx] = deltaActive
					deltaActive++
				}
			}
		case OpNot:
			bind(n.Left, !negated)
		case OpAnd, OpOr:
			bind(n.Left, negated)
			bind(n.Right, negated)
		}
	}
	bind(q.Root, false)

	threshold := 0.0
	baseCursors := sc.cursors[:baseActive]
	if base.numDocs > 0 && bp128HasMatchableDoc(q, q.Root, sc.nodeTerm) {
		for {
			minDoc := uint32(math.MaxUint32)
			totalMax := 0.0
			livePos := 0
			for i := range baseCursors {
				c := &baseCursors[i]
				if c.exhausted || !c.positive {
					continue
				}
				livePos++
				if c.curDoc < minDoc {
					minDoc = c.curDoc
				}
				totalMax += c.termMax
			}
			if livePos == 0 || (len(dst) == k && float32(totalMax+totalMax*1e-12) < float32(threshold)) {
				break
			}
			if !bp128BitsetTest(deadBits, minDoc) {
				for i := range baseCursors {
					c := &baseCursors[i]
					if !c.positive && !c.exhausted && c.curDoc < minDoc {
						base.advanceCursorWithAvg(c, minDoc, liveAvgLen)
					}
				}
				if evalBP128Node(q, q.Root, sc.nodeTerm, baseCursors, minDoc) {
					docScore := 0.0
					dl := base.docLens[minDoc]
					for i := range baseCursors {
						c := &baseCursors[i]
						if c.positive && !c.exhausted && c.curDoc == minDoc {
							docScore += bm25Score(c.idf, c.curTF, dl, liveAvgLen)
						}
					}
					if len(dst) < k || docScore > threshold {
						dst, threshold = insertBM25Hit(dst, k, minDoc, float32(docScore))
					}
				}
			}
			for i := range baseCursors {
				c := &baseCursors[i]
				if c.positive && !c.exhausted && c.curDoc == minDoc {
					base.advanceCursorWithAvg(c, minDoc+1, liveAvgLen)
				}
			}
		}
	}

	deltaCursors := sc.deltaCursors[:deltaActive]
	if delta.LiveDeltaDocs() > 0 && bp128HasMatchableDoc(q, q.Root, sc.deltaNodeTerm) {
		for {
			minDoc := uint32(math.MaxUint32)
			livePos := 0
			for i := range deltaCursors {
				c := &deltaCursors[i]
				if c.exhausted || !c.positive {
					continue
				}
				livePos++
				if c.curDoc < minDoc {
					minDoc = c.curDoc
				}
			}
			if livePos == 0 {
				break
			}
			if !delta.IsDeltaDead(minDoc) {
				for i := range deltaCursors {
					c := &deltaCursors[i]
					if !c.positive && !c.exhausted && c.curDoc < minDoc {
						delta.advanceCursor(c, minDoc)
					}
				}
				if evalBP128DeltaNode(q, q.Root, sc.deltaNodeTerm, deltaCursors, minDoc) {
					docScore := 0.0
					dl := delta.deltaDocLens[minDoc-delta.baseDocs]
					for i := range deltaCursors {
						c := &deltaCursors[i]
						if c.positive && !c.exhausted && c.curDoc == minDoc {
							docScore += bm25Score(c.idf, c.curTF, dl, liveAvgLen)
						}
					}
					if len(dst) < k || docScore > threshold {
						dst, threshold = insertBM25Hit(dst, k, minDoc, float32(docScore))
					}
				}
			}
			for i := range deltaCursors {
				c := &deltaCursors[i]
				if c.positive && !c.exhausted && c.curDoc == minDoc {
					delta.advanceCursor(c, minDoc+1)
				}
			}
		}
	}
	return dst, true, nil
}

// MergeBP128Delta folds delta into base and returns a fresh, immutable, 100%
// pointer-free BP128Index preserving stable docIDs across [0, base+delta) so
// callers never need to revive tin.Index or rescan the table. Dead docs have
// zero postings emitted and docLen set to 0.
func MergeBP128Delta(base *BP128Index, delta *BP128DeltaOverlay) *BP128Index {
	if delta == nil || delta.IsEmpty() {
		return base
	}
	cfg := ConfigSimple
	baseDocs := 0
	if base != nil {
		cfg = base.cfg
		baseDocs = base.numDocs
	}
	totalDocs := int(delta.nextDocID)
	docLens := make([]uint32, totalDocs)
	var totalDocLen uint64
	if base != nil {
		copy(docLens, base.docLens)
		if delta.deadBaseCount > 0 {
			for i := range baseDocs {
				if delta.IsBaseDead(uint32(i)) {
					docLens[i] = 0
				}
			}
		}
	}
	for slot, dl := range delta.deltaDocLens {
		if delta.IsDeltaDead(uint32(baseDocs + slot)) {
			docLens[baseDocs+slot] = 0
		} else {
			docLens[baseDocs+slot] = dl
		}
	}
	for _, dl := range docLens {
		totalDocLen += uint64(dl)
	}
	liveDocs := baseDocs - delta.deadBaseCount + delta.LiveDeltaDocs()
	avgDocLen := 0.0
	if liveDocs > 0 {
		avgDocLen = float64(totalDocLen) / float64(liveDocs)
	}

	deltaOrder := make([]int, len(delta.termNames))
	for i := range deltaOrder {
		deltaOrder[i] = i
	}
	slices.SortFunc(deltaOrder, func(a, b int) int {
		if delta.termNames[a] < delta.termNames[b] {
			return -1
		}
		if delta.termNames[a] > delta.termNames[b] {
			return 1
		}
		return 0
	})

	baseTerms := 0
	if base != nil {
		baseTerms = len(base.termDF)
	}
	capTerms := baseTerms + len(deltaOrder)
	termOffs := make([]uint32, 0, capTerms+1)
	termBlockOffs := make([]uint32, 0, capTerms+1)
	termDF := make([]uint32, 0, capTerms)
	var termData []byte
	var blockMeta []bp128Block
	var postings []byte

	var dDeltas [bp128BlockDocs]uint32
	var tfDeltas [bp128BlockDocs]uint32
	var merged []bp128Posting
	var cur bp128Cursor

	emitTerm := func(term string, plist []bp128Posting) {
		if len(plist) == 0 {
			return
		}
		termOffs = append(termOffs, uint32(len(termData)))
		termData = append(termData, term...)
		termBlockOffs = append(termBlockOffs, uint32(len(blockMeta)))
		termDF = append(termDF, uint32(len(plist)))

		var prevDoc uint32
		hasPrev := false
		for off := 0; off < len(plist); off += bp128BlockDocs {
			end := min(off+bp128BlockDocs, len(plist))
			cnt := end - off
			var maxDD, maxTFD, maxTF uint32
			minDL := uint32(math.MaxUint32)
			for i := range cnt {
				p := plist[off+i]
				var dd uint32
				if hasPrev {
					dd = p.docID - prevDoc - 1
				} else {
					dd = p.docID
					hasPrev = true
				}
				prevDoc = p.docID
				dDeltas[i] = dd
				if dd > maxDD {
					maxDD = dd
				}
				tfd := uint32(0)
				if p.tf > 1 {
					tfd = p.tf - 1
				}
				tfDeltas[i] = tfd
				if tfd > maxTFD {
					maxTFD = tfd
				}
				if p.tf > maxTF {
					maxTF = p.tf
				}
				if dl := docLens[p.docID]; dl < minDL {
					minDL = dl
				}
			}
			if minDL > math.MaxUint16 {
				minDL = math.MaxUint16
			}
			if maxTF > math.MaxUint16 {
				maxTF = math.MaxUint16
			}
			docBits := uint8(bits.Len32(maxDD))
			tfBits := uint8(bits.Len32(maxTFD))
			dataOff := uint32(len(postings))
			postings = bp128PackBlock(postings, dDeltas[:cnt], docBits)
			postings = bp128PackBlock(postings, tfDeltas[:cnt], tfBits)
			blockMeta = append(blockMeta, bp128Block{
				lastDocID: prevDoc,
				dataOff:   dataOff,
				maxTF:     uint16(maxTF),
				minDocLen: uint16(minDL),
				count:     uint8(cnt),
				docBits:   docBits,
				tfBits:    tfBits,
			})
		}
	}

	appendBaseTerm := func(ti int, dst []bp128Posting) []bp128Posting {
		bs := int(base.termBlockOffs[ti])
		be := int(base.termBlockOffs[ti+1])
		if bs >= be {
			return dst
		}
		cur.termIdx = ti
		cur.blockStart = bs
		cur.blockEnd = be
		cur.idf = 0
		base.loadBlock(&cur, bs)
		for {
			for i := range cur.docCount {
				id := cur.docs[i]
				if delta.deadBaseCount == 0 || !delta.IsBaseDead(id) {
					dst = append(dst, bp128Posting{docID: id, tf: cur.tfs[i]})
				}
			}
			next := cur.blockIdx + 1
			if next >= be {
				break
			}
			base.loadBlock(&cur, next)
		}
		return dst
	}

	appendDeltaTerm := func(tid int, dst []bp128Posting) []bp128Posting {
		for _, p := range delta.termPostings[tid] {
			if delta.deadDeltaCount == 0 || !delta.IsDeltaDead(p.docID) {
				dst = append(dst, bp128Posting{docID: p.docID, tf: p.tf})
			}
		}
		return dst
	}

	bi, di := 0, 0
	for bi < baseTerms || di < len(deltaOrder) {
		if di >= len(deltaOrder) {
			bt := string(base.termBytes(bi))
			merged = appendBaseTerm(bi, merged[:0])
			emitTerm(bt, merged)
			bi++
			continue
		}
		if bi >= baseTerms {
			tid := deltaOrder[di]
			if delta.termLiveDF[tid] > 0 {
				merged = appendDeltaTerm(tid, merged[:0])
				emitTerm(delta.termNames[tid], merged)
			}
			di++
			continue
		}
		btBytes := base.termBytes(bi)
		dtid := deltaOrder[di]
		dt := delta.termNames[dtid]
		bt := string(btBytes)
		switch {
		case bt < dt:
			merged = appendBaseTerm(bi, merged[:0])
			emitTerm(bt, merged)
			bi++
		case bt > dt:
			if delta.termLiveDF[dtid] > 0 {
				merged = appendDeltaTerm(dtid, merged[:0])
				emitTerm(dt, merged)
			}
			di++
		default:
			merged = appendBaseTerm(bi, merged[:0])
			if delta.termLiveDF[dtid] > 0 {
				merged = appendDeltaTerm(dtid, merged)
			}
			emitTerm(dt, merged)
			bi++
			di++
		}
	}
	termOffs = append(termOffs, uint32(len(termData)))
	termBlockOffs = append(termBlockOffs, uint32(len(blockMeta)))

	return &BP128Index{
		cfg:           cfg,
		numDocs:       totalDocs,
		totalDocLen:   totalDocLen,
		avgDocLen:     avgDocLen,
		docLens:       docLens,
		termOffs:      termOffs,
		termData:      termData,
		termBlockOffs: termBlockOffs,
		termDF:        termDF,
		blockMeta:     blockMeta,
		postings:      postings,
	}
}
