package pgfts

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

// DefaultBP128DeltaMaxDocs bounds buffered delta documents before callers merge
// BP128DeltaOverlay back into the immutable BP128Index.
const DefaultBP128DeltaMaxDocs = 1024

const (
	bp128DictGroupWidth = 8
	bp128DictInitGroups = 4 // 32 slots
	bp128CtrlEmpty      = 0x80
	bp128LoBits         = uint64(0x0101010101010101)
	bp128HiBits         = uint64(0x8080808080808080)
	bp128Mask7F         = uint64(0x7F7F7F7F7F7F7F7F)

	bp128HashSeed0 uint64 = 0xa0761d6478bd642f
	bp128HashSeed1 uint64 = 0xe7037ed1a0b428db
	bp128HashSeed2 uint64 = 0x8ebc6af09c88c6e3
)

func bp128Wymix(a, b uint64) uint64 {
	hi, lo := bits.Mul64(a, b)
	return hi ^ lo
}

func bp128HashBytes(b []byte) uint64 {
	n := len(b)
	seed := bp128HashSeed0 ^ bp128Wymix(bp128HashSeed1, uint64(n))
	var a, c uint64
	switch {
	case n == 0:
		return bp128Wymix(seed, bp128HashSeed2)
	case n <= 3:
		a = (uint64(b[0]) << 16) | (uint64(b[n>>1]) << 8) | uint64(b[n-1])
	case n <= 8:
		a = uint64(binary.LittleEndian.Uint32(b))
		c = uint64(binary.LittleEndian.Uint32(b[n-4:]))
	case n <= 16:
		a = binary.LittleEndian.Uint64(b)
		c = binary.LittleEndian.Uint64(b[n-8:])
	default:
		s := seed
		for i := 0; i+16 < n; i += 16 {
			s = bp128Wymix(
				binary.LittleEndian.Uint64(b[i:])^bp128HashSeed2,
				binary.LittleEndian.Uint64(b[i+8:])^s,
			)
		}
		seed = s
		a = binary.LittleEndian.Uint64(b[n-16:])
		c = binary.LittleEndian.Uint64(b[n-8:])
	}
	return bp128Wymix(bp128HashSeed1^uint64(n), bp128Wymix(a^bp128HashSeed2, c^seed))
}

func bp128MatchH2(g uint64, tag uint8) uint64 {
	x := g ^ (uint64(tag) * bp128LoBits)
	return ^(((x & bp128Mask7F) + bp128Mask7F) | x | bp128Mask7F)
}

func bp128FillEmpty(ctrl []byte) {
	for i := range ctrl {
		ctrl[i] = bp128CtrlEmpty
	}
}

// bp128TermDict is an append-only, pointer-free []byte -> termID interner.
// Term bytes are stored once in bytemap.OrderedSlab and indexed by an 8-way
// carry-free SWAR table (5 bytes per slot, zero Go pointers).
type bp128TermDict struct {
	names      bytemap.OrderedSlab
	ctrl       []byte
	slots      []int32
	groupMask  uint64
	growthLeft int
}

func (d *bp128TermDict) Len() int { return d.names.Len() }

func (d *bp128TermDict) Get(tid int) []byte { return d.names.Get(tid) }

func (d *bp128TermDict) init(numGroups int) {
	capacity := numGroups * bp128DictGroupWidth
	d.ctrl = make([]byte, capacity)
	bp128FillEmpty(d.ctrl)
	d.slots = make([]int32, capacity)
	d.groupMask = uint64(numGroups - 1)
	d.growthLeft = (capacity * 7) / 8
}

func (d *bp128TermDict) Reset() {
	d.names.Reset()
	if len(d.ctrl) > 0 {
		bp128FillEmpty(d.ctrl)
		d.growthLeft = (len(d.ctrl) * 7) / 8
	}
}

func (d *bp128TermDict) grow() {
	newGroups := (len(d.ctrl) / bp128DictGroupWidth) * 2
	if newGroups < bp128DictInitGroups {
		newGroups = bp128DictInitGroups
	}
	newCap := newGroups * bp128DictGroupWidth
	newCtrl := make([]byte, newCap)
	bp128FillEmpty(newCtrl)
	newSlots := make([]int32, newCap)
	newMask := uint64(newGroups - 1)
	n := d.names.Len()
	for tid := range n {
		h := bp128HashBytes(d.names.Get(tid))
		tag := uint8(h >> 57)
		gIdx := h & newMask
		step := uint64(0)
		for {
			base := int(gIdx) * bp128DictGroupWidth
			g := binary.LittleEndian.Uint64(newCtrl[base:])
			if emp := g & bp128HiBits; emp != 0 {
				slot := base + (bits.TrailingZeros64(emp) >> 3)
				newCtrl[slot] = tag
				newSlots[slot] = int32(tid)
				break
			}
			step++
			gIdx = (gIdx + step) & newMask
		}
	}
	d.ctrl = newCtrl
	d.slots = newSlots
	d.groupMask = newMask
	d.growthLeft = (newCap*7)/8 - n
}

func (d *bp128TermDict) Lookup(key []byte) int {
	if d == nil || d.names.Len() == 0 {
		return -1
	}
	h := bp128HashBytes(key)
	tag := uint8(h >> 57)
	gIdx := h & d.groupMask
	step := uint64(0)
	for {
		base := int(gIdx) * bp128DictGroupWidth
		g := binary.LittleEndian.Uint64(d.ctrl[base:])
		for m := bp128MatchH2(g, tag); m != 0; m &= m - 1 {
			slot := base + (bits.TrailingZeros64(m) >> 3)
			tid := int(d.slots[slot])
			if bytes.Equal(d.names.Get(tid), key) {
				return tid
			}
		}
		if g&bp128HiBits != 0 {
			return -1
		}
		step++
		gIdx = (gIdx + step) & d.groupMask
	}
}

func (d *bp128TermDict) Intern(key []byte) (int, bool) {
	if len(d.ctrl) == 0 {
		d.init(bp128DictInitGroups)
	}
	h := bp128HashBytes(key)
	tag := uint8(h >> 57)
	gIdx := h & d.groupMask
	step := uint64(0)
	insertSlot := -1
	for {
		base := int(gIdx) * bp128DictGroupWidth
		g := binary.LittleEndian.Uint64(d.ctrl[base:])
		for m := bp128MatchH2(g, tag); m != 0; m &= m - 1 {
			slot := base + (bits.TrailingZeros64(m) >> 3)
			tid := int(d.slots[slot])
			if bytes.Equal(d.names.Get(tid), key) {
				return tid, false
			}
		}
		if emp := g & bp128HiBits; emp != 0 {
			insertSlot = base + (bits.TrailingZeros64(emp) >> 3)
			break
		}
		step++
		gIdx = (gIdx + step) & d.groupMask
	}
	tid := d.names.Len()
	d.names.Append(key)
	if d.growthLeft == 0 {
		d.grow()
		return tid, true
	}
	d.ctrl[insertSlot] = tag
	d.slots[insertSlot] = int32(tid)
	d.growthLeft--
	return tid, true
}

const (
	bp128PostTFBits  = 12
	bp128PostTFMask  = (1 << bp128PostTFBits) - 1 // 0xFFF (1..4095 inline; 0 = overflow)
	bp128PostMaxSlot = (1 << (32 - bp128PostTFBits)) - 1
)

// bp128DeltaPostingNode is an 8-byte pointer-free linked posting node.
// Normal postings (slot < 1M, 1 <= tf <= 4095) pack inline into slotTF with
// low 12 bits non-zero. Overflow postings set low 12 bits to 0 and store the
// exact (docID, tf) at index slotTF >> 12 in the owner's postOverflow slice.
type bp128DeltaPostingNode struct {
	slotTF uint32
	next   int32
}

func encodeBP128PostingNode(baseDocs, docID, tf uint32, overflow []bp128Posting) (bp128DeltaPostingNode, []bp128Posting) {
	slot := docID - baseDocs
	if docID >= baseDocs && slot <= bp128PostMaxSlot && tf >= 1 && tf <= bp128PostTFMask {
		return bp128DeltaPostingNode{slotTF: (slot << bp128PostTFBits) | tf, next: -1}, overflow
	}
	ovIdx := uint32(len(overflow))
	overflow = append(overflow, bp128Posting{docID: docID, tf: tf})
	return bp128DeltaPostingNode{slotTF: ovIdx << bp128PostTFBits, next: -1}, overflow
}

func decodeBP128PostingNode(p bp128DeltaPostingNode, baseDocs uint32, overflow []bp128Posting) (docID, tf uint32) {
	st := p.slotTF
	if tf = st & bp128PostTFMask; tf != 0 {
		return baseDocs + (st >> bp128PostTFBits), tf
	}
	ov := overflow[st>>bp128PostTFBits]
	return ov.docID, ov.tf
}

type bp128DeltaCursor struct {
	termID    int
	idf       float64
	baseDocs  uint32
	postPool  []bp128DeltaPostingNode
	overflow  []bp128Posting
	curNode   int32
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
	termDict       bp128TermDict
	termPostHead   []int32
	termPostTail   []int32
	postPool       []bp128DeltaPostingNode
	postOverflow   []bp128Posting
	termLiveDF     []uint32
	docTermOffs    []uint32 // end offset per delta slot in docTermIDs
	docTermIDs     []uint32 // flat per-doc term IDs for exact DF decrement on Kill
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
	d.termDict.Reset()
	d.termPostHead = d.termPostHead[:0]
	d.termPostTail = d.termPostTail[:0]
	d.postPool = d.postPool[:0]
	d.postOverflow = d.postOverflow[:0]
	d.termLiveDF = d.termLiveDF[:0]
	d.docTermOffs = d.docTermOffs[:0]
	d.docTermIDs = d.docTermIDs[:0]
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
	var start uint32
	if slot > 0 {
		start = d.docTermOffs[slot-1]
	}
	end := d.docTermOffs[slot]
	for _, tid := range d.docTermIDs[start:end] {
		if d.termLiveDF[tid] > 0 {
			d.termLiveDF[tid]--
		}
	}
	return true
}

func (d *BP128DeltaOverlay) internTerm(lex []byte) int {
	tid, added := d.termDict.Intern(lex)
	if !added {
		return tid
	}
	d.termPostHead = append(d.termPostHead, -1)
	d.termPostTail = append(d.termPostTail, -1)
	d.termLiveDF = append(d.termLiveDF, 0)
	return tid
}

// AddTSVector appends v to the delta overlay and returns its assigned docID.
func (d *BP128DeltaOverlay) AddTSVector(v *TSVector) uint32 {
	docID := d.nextDocID
	d.nextDocID++
	var docLen uint32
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
			nodeIdx := int32(len(d.postPool))
			var node bp128DeltaPostingNode
			node, d.postOverflow = encodeBP128PostingNode(d.baseDocs, docID, tf, d.postOverflow)
			d.postPool = append(d.postPool, node)
			if tail := d.termPostTail[tid]; tail >= 0 {
				d.postPool[tail].next = nodeIdx
			} else {
				d.termPostHead[tid] = nodeIdx
			}
			d.termPostTail[tid] = nodeIdx
			d.termLiveDF[tid]++
			d.docTermIDs = append(d.docTermIDs, uint32(tid))
		}
	}
	d.docTermOffs = append(d.docTermOffs, uint32(len(d.docTermIDs)))
	d.deltaDocLens = append(d.deltaDocLens, docLen)
	d.deltaTotalLen += uint64(docLen)
	return docID
}

func (d *BP128DeltaOverlay) lookupTerm(lex []byte) int {
	if d == nil {
		return -1
	}
	return d.termDict.Lookup(lex)
}

func (d *BP128DeltaOverlay) advanceCursor(c *bp128DeltaCursor, target uint32) {
	if c.exhausted || c.curDoc >= target {
		return
	}
	pool := c.postPool
	idx := pool[c.curNode].next
	var docID, tf uint32
	for idx >= 0 {
		docID, tf = decodeBP128PostingNode(pool[idx], c.baseDocs, c.overflow)
		if docID >= target {
			break
		}
		idx = pool[idx].next
	}
	if idx < 0 {
		c.curNode = -1
		c.exhausted = true
		return
	}
	c.curNode = idx
	c.curDoc = docID
	c.curTF = tf
}

func (d *BP128DeltaOverlay) loadCursor(c *bp128DeltaCursor, tid int, positive bool, idf float64) {
	head := d.termPostHead[tid]
	c.termID = tid
	c.idf = idf
	c.baseDocs = d.baseDocs
	c.postPool = d.postPool
	c.overflow = d.postOverflow
	c.positive = positive
	if head < 0 {
		c.curNode = -1
		c.exhausted = true
		return
	}
	c.curNode = head
	c.exhausted = false
	c.curDoc, c.curTF = decodeBP128PostingNode(d.postPool[head], d.baseDocs, d.postOverflow)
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

func (idx *BP128Index) countDeadInTerm(ti int, deadBits []uint64, deadMinDoc, deadMaxDoc uint32, sc *BP128Scratch) int {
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
	dead := 0
	for bi := bs; bi < be; bi++ {
		firstDoc := uint32(0)
		if bi > bs {
			firstDoc = idx.blockMeta[bi-1].lastDocID + 1
		}
		lastDoc := idx.blockMeta[bi].lastDocID
		if !bp128BlockHasAnyDead(deadBits, deadMinDoc, deadMaxDoc, firstDoc, lastDoc) {
			continue
		}
		idx.loadBlockDocs(&c, bi)
		for i := range c.docCount {
			if bp128BitsetTest(deadBits, c.docs[i]) {
				dead++
			}
		}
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
	var deadMinDoc, deadMaxDoc uint32
	if delta.deadBaseCount > 0 {
		deadBits = delta.deadBase
		deadMinDoc, deadMaxDoc, _ = bp128DeadBitRange(deadBits)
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
					baseDF -= base.countDeadInTerm(ti, deadBits, deadMinDoc, deadMaxDoc, sc)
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

	var k1BOverAvg float64
	if liveAvgLen > 0 {
		k1BOverAvg = bp128DefaultK1 * bp128DefaultB / liveAvgLen
	}
	threshold := 0.0
	baseCursors := sc.cursors[:baseActive]
	if base.numDocs > 0 && bp128HasMatchableDoc(q, q.Root, sc.nodeTerm) {
		for {
			minDoc := uint32(math.MaxUint32)
			totalMax := 0.0
			docBlockUpper := 0.0
			livePos := 0
			for i := range baseCursors {
				c := &baseCursors[i]
				if c.exhausted || !c.positive {
					continue
				}
				livePos++
				if c.curDoc < minDoc {
					minDoc = c.curDoc
					docBlockUpper = c.blockMax
				} else if c.curDoc == minDoc {
					docBlockUpper += c.blockMax
				}
				totalMax += c.termMax
			}
			heapFull := len(dst) == k
			thF32 := float32(threshold)
			if livePos == 0 || (heapFull && bmwCannotBeat(totalMax, thF32)) {
				break
			}
			if !bp128BitsetTest(deadBits, minDoc) && (!heapFull || !bmwCannotBeat(docBlockUpper, thF32)) {
				for i := range baseCursors {
					c := &baseCursors[i]
					if !c.positive && !c.exhausted && c.curDoc < minDoc {
						base.advanceCursorWithAvg(c, minDoc, liveAvgLen)
					}
				}
				if evalBP128Node(q, q.Root, sc.nodeTerm, baseCursors, minDoc) {
					dl := base.docLens[minDoc]
					fastOK := !heapFull
					if heapFull {
						fastScore := 0.0
						for i := range baseCursors {
							c := &baseCursors[i]
							if c.positive && !c.exhausted && c.curDoc == minDoc {
								fastScore += bm25ScoreFast(c.idf*(bp128DefaultK1+1.0), c.curTF, dl, k1BOverAvg)
							}
						}
						fastOK = !bmwCannotBeat(fastScore, thF32)
					}
					if fastOK {
						docScore := 0.0
						for i := range baseCursors {
							c := &baseCursors[i]
							if c.positive && !c.exhausted && c.curDoc == minDoc {
								docScore += bm25Score(c.idf, c.curTF, dl, liveAvgLen)
							}
						}
						if !heapFull || docScore > threshold {
							dst, threshold = insertBM25Hit(dst, k, minDoc, float32(docScore))
						}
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
					dl := delta.deltaDocLens[minDoc-delta.baseDocs]
					heapFull := len(dst) == k
					fastOK := !heapFull
					if heapFull {
						fastScore := 0.0
						for i := range deltaCursors {
							c := &deltaCursors[i]
							if c.positive && !c.exhausted && c.curDoc == minDoc {
								fastScore += bm25ScoreFast(c.idf*(bp128DefaultK1+1.0), c.curTF, dl, k1BOverAvg)
							}
						}
						fastOK = !bmwCannotBeat(fastScore, float32(threshold))
					}
					if fastOK {
						docScore := 0.0
						for i := range deltaCursors {
							c := &deltaCursors[i]
							if c.positive && !c.exhausted && c.curDoc == minDoc {
								docScore += bm25Score(c.idf, c.curTF, dl, liveAvgLen)
							}
						}
						if !heapFull || docScore > threshold {
							dst, threshold = insertBM25Hit(dst, k, minDoc, float32(docScore))
						}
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

// BP128MergeScratch holds reusable backing buffers across incremental delta
// merges so repeated merges avoid allocator churn and OS madvise spikes.
type BP128MergeScratch struct {
	deltaOrder      []int
	merged          []bp128Posting
	termOffs        []uint32
	termData        []byte
	termBlockOffs   []uint32
	termDF          []uint32
	blockMeta       []bp128Block
	postings        []byte
	blockMaxQ       []uint8
	termMaxSc       []float64
	touchedBlockMax []float64
}

// CompactPostings reclaims any orphaned bytes inside idx.postings while reusing
// s.postings as scratch capacity.
func (s *BP128MergeScratch) CompactPostings(idx *BP128Index) {
	if s == nil || idx == nil || !idx.HasDeadPostingBytes() {
		return
	}
	s.postings = idx.CompactPostings(s.postings)
}

func bp128DeadBitRange(bitsSlice []uint64) (minDoc, maxDoc uint32, ok bool) {
	first := -1
	last := -1
	for i, w := range bitsSlice {
		if w != 0 {
			if first < 0 {
				first = i
			}
			last = i
		}
	}
	if first < 0 {
		return 0, 0, false
	}
	minDoc = uint32(first*64 + bits.TrailingZeros64(bitsSlice[first]))
	maxDoc = uint32(last*64 + bits.Len64(bitsSlice[last]) - 1)
	return minDoc, maxDoc, true
}

func bp128BitsetAnyInRange(bitsSlice []uint64, lo, hi uint32) bool {
	if lo > hi || len(bitsSlice) == 0 {
		return false
	}
	wLo := int(lo >> 6)
	if wLo >= len(bitsSlice) {
		return false
	}
	wHi := int(hi >> 6)
	if wHi >= len(bitsSlice) {
		wHi = len(bitsSlice) - 1
		hi = uint32(wHi*64 + 63)
	}
	loMask := ^uint64(0) << (lo & 63)
	hiMask := ^uint64(0) >> (63 - (hi & 63))
	if wLo == wHi {
		return (bitsSlice[wLo] & loMask & hiMask) != 0
	}
	if (bitsSlice[wLo] & loMask) != 0 {
		return true
	}
	for w := wLo + 1; w < wHi; w++ {
		if bitsSlice[w] != 0 {
			return true
		}
	}
	return (bitsSlice[wHi] & hiMask) != 0
}

func compareBytesToString(b []byte, s string) int {
	n := len(b)
	if len(s) < n {
		n = len(s)
	}
	for i := range n {
		if b[i] < s[i] {
			return -1
		}
		if b[i] > s[i] {
			return 1
		}
	}
	if len(b) < len(s) {
		return -1
	}
	if len(b) > len(s) {
		return 1
	}
	return 0
}

func nextafterPosInf(x float64) float64 {
	if x <= 0 || math.IsInf(x, 1) || math.IsNaN(x) {
		return math.Nextafter(x, math.Inf(1))
	}
	return math.Float64frombits(math.Float64bits(x) + 1)
}

func bp128BlockByteSize(blk bp128Block) int {
	cnt := int(blk.count)
	return bp128PackedBytes(cnt, blk.docBits) + bp128PackedBytes(cnt, blk.tfBits)
}

func bp128BlockHasAnyDead(deadBase []uint64, minDead, maxDead, firstDoc, lastDoc uint32) bool {
	if lastDoc < minDead || firstDoc > maxDead {
		return false
	}
	return bp128BitsetAnyInRange(deadBase, firstDoc, lastDoc)
}

// MergeBP128Delta folds delta into base and returns a fresh, immutable, 100%
// pointer-free BP128Index preserving stable docIDs across [0, base+delta) so
// callers never need to revive tin.Index or rescan the table. Dead docs have
// zero postings emitted and docLen set to 0. Untouched terms and full base
// blocks are raw-copied without unpacking or repacking.
func MergeBP128Delta(base *BP128Index, delta *BP128DeltaOverlay) *BP128Index {
	merged, _ := mergeBP128Delta(base, delta, nil, nil, false)
	return merged
}

// MergeBP128DeltaReuse folds delta into base while reusing base's append-only
// docLens/postings arenas and sc's double-buffered slice storage, and updates
// prevBMW incrementally without unpacking untouched posting blocks.
//
// Caller MUST hold exclusive ownership of base and prevBMW (no concurrent
// readers may retain references to their internal slices).
func MergeBP128DeltaReuse(base *BP128Index, delta *BP128DeltaOverlay, prevBMW *BP128BMWIndex, sc *BP128MergeScratch) (*BP128Index, *BP128BMWIndex) {
	return mergeBP128Delta(base, delta, prevBMW, sc, true)
}

func mergeBP128Delta(base *BP128Index, delta *BP128DeltaOverlay, prevBMW *BP128BMWIndex, sc *BP128MergeScratch, reuseBase bool) (*BP128Index, *BP128BMWIndex) {
	if delta == nil || delta.IsEmpty() {
		return base, prevBMW
	}
	if sc == nil {
		var local BP128MergeScratch
		sc = &local
	}
	cfg := ConfigSimple
	baseDocs := 0
	var baseTotalDocLen uint64
	var baseDeadPostingBytes int
	baseAvgDocLen := 0.0
	baseTerms := 0
	if base != nil {
		cfg = base.cfg
		baseDocs = base.numDocs
		baseTotalDocLen = base.totalDocLen
		baseDeadPostingBytes = base.deadPostingBytes
		baseAvgDocLen = base.avgDocLen
		baseTerms = len(base.termDF)
	}
	totalDocs := int(delta.nextDocID)

	// Build docLens and compute exact totalDocLen in O(|delta|) time.
	var docLens []uint32
	if reuseBase && base != nil {
		docLens = append(base.docLens, delta.deltaDocLens...)
	} else {
		docLens = make([]uint32, totalDocs)
		if base != nil {
			copy(docLens, base.docLens)
		}
		copy(docLens[baseDocs:], delta.deltaDocLens)
	}
	if delta.deadBaseCount > 0 {
		for wIdx, w := range delta.deadBase {
			for w != 0 {
				tz := bits.TrailingZeros64(w)
				docID := wIdx*64 + tz
				if docID < baseDocs {
					docLens[docID] = 0
				}
				w &= w - 1
			}
		}
	}
	if delta.deadDeltaCount > 0 {
		for wIdx, w := range delta.deadDelta {
			for w != 0 {
				tz := bits.TrailingZeros64(w)
				slot := wIdx*64 + tz
				if slot < len(delta.deltaDocLens) {
					docLens[baseDocs+slot] = 0
				}
				w &= w - 1
			}
		}
	}
	var totalDocLen uint64
	if baseTotalDocLen >= delta.deadBaseLen {
		totalDocLen = baseTotalDocLen - delta.deadBaseLen
	}
	totalDocLen += delta.deltaTotalLen
	liveDocs := baseDocs - delta.deadBaseCount + delta.LiveDeltaDocs()
	avgDocLen := 0.0
	if liveDocs > 0 {
		avgDocLen = float64(totalDocLen) / float64(liveDocs)
	}

	// Sort only the terms touched by delta.
	deltaOrder := sc.deltaOrder[:0]
	nDelta := delta.termDict.Len()
	if cap(deltaOrder) < nDelta {
		deltaOrder = make([]int, nDelta)
	} else {
		deltaOrder = deltaOrder[:nDelta]
	}
	for i := range deltaOrder {
		deltaOrder[i] = i
	}
	slices.SortFunc(deltaOrder, func(a, b int) int {
		return bytes.Compare(delta.termDict.Get(a), delta.termDict.Get(b))
	})
	sc.deltaOrder = deltaOrder

	// Prepare output slices, reusing sc buffers in exclusive-ownership mode.
	capTerms := baseTerms + len(deltaOrder)
	var (
		termOffs      []uint32
		termData      []byte
		termBlockOffs []uint32
		termDF        []uint32
		blockMeta     []bp128Block
		postings      []byte
	)
	baseTermDataLen := 0
	baseBlocksLen := 0
	if base != nil {
		baseTermDataLen = len(base.termData)
		baseBlocksLen = len(base.blockMeta)
	}
	estBlocks := baseBlocksLen + len(deltaOrder)
	growCap := func(curCap, need int) int {
		if need <= curCap {
			return curCap
		}
		next := curCap * 2
		if next < need {
			next = need
		}
		return next
	}
	if reuseBase {
		termOffs = sc.termOffs[:0]
		if cap(termOffs) < capTerms+1 {
			termOffs = make([]uint32, 0, growCap(cap(termOffs), capTerms+1))
		}
		termData = sc.termData[:0]
		estTermData := baseTermDataLen + len(deltaOrder)*8
		if cap(termData) < estTermData {
			termData = make([]byte, 0, growCap(cap(termData), estTermData))
		}
		termBlockOffs = sc.termBlockOffs[:0]
		if cap(termBlockOffs) < capTerms+1 {
			termBlockOffs = make([]uint32, 0, growCap(cap(termBlockOffs), capTerms+1))
		}
		termDF = sc.termDF[:0]
		if cap(termDF) < capTerms {
			termDF = make([]uint32, 0, growCap(cap(termDF), capTerms))
		}
		blockMeta = sc.blockMeta[:0]
		if cap(blockMeta) < estBlocks {
			blockMeta = make([]bp128Block, 0, growCap(cap(blockMeta), estBlocks))
		}
		if base != nil {
			postings = base.postings
		} else {
			postings = sc.postings[:0]
			sc.postings = nil
		}
	} else {
		termOffs = make([]uint32, 0, capTerms+1)
		termData = make([]byte, 0, baseTermDataLen)
		termBlockOffs = make([]uint32, 0, capTerms+1)
		termDF = make([]uint32, 0, capTerms)
		blockMeta = make([]bp128Block, 0, estBlocks)
	}

	// Incremental BMW state: when caller wants a BMW index and prevBMW matches
	// base with live docs, scale untouched terms in O(1) without unpacking.
	wantBMW := reuseBase && liveDocs > 0 && capTerms > 0
	canIncrBMW := wantBMW && prevBMW != nil && prevBMW.idx == base &&
		baseDocs > 0 && baseAvgDocLen > 0 && len(prevBMW.termMaxSc) == baseTerms &&
		len(prevBMW.blockMaxQ) == baseBlocksLen
	var (
		blockMaxQ  []uint8
		termMaxSc  []float64
		touchedMax []float64
		avgRatio   = 1.0
		avgDrift   = 1.0
	)
	const idfLUTMaxDF = 128
	var idfRatioLUT [idfLUTMaxDF + 1]float64
	if canIncrBMW {
		avgDrift = prevBMW.avgDrift
		if avgDrift < 1.0 {
			avgDrift = 1.0
		}
		if avgDocLen > baseAvgDocLen {
			avgRatio = avgDocLen / baseAvgDocLen
		} else if avgDocLen > 0 && avgDocLen < baseAvgDocLen {
			avgDrift *= baseAvgDocLen / avgDocLen
		}
		if avgDrift > 1.25 {
			canIncrBMW = false
		}
	}
	if canIncrBMW {
		for df := 1; df <= idfLUTMaxDF && df <= baseDocs; df++ {
			oIDF := bm25IDF(baseDocs, df)
			if oIDF > 0 {
				nIDF := bm25IDF(totalDocs, df)
				if nIDF > 0 {
					idfRatioLUT[df] = nIDF / oIDF
				}
			}
		}
		blockMaxQ = sc.blockMaxQ[:0]
		if cap(blockMaxQ) < estBlocks {
			blockMaxQ = make([]uint8, 0, growCap(cap(blockMaxQ), estBlocks))
		}
		termMaxSc = sc.termMaxSc[:0]
		if cap(termMaxSc) < capTerms {
			termMaxSc = make([]float64, 0, growCap(cap(termMaxSc), capTerms))
		}
		touchedMax = sc.touchedBlockMax
	}

	var deadMinDoc, deadMaxDoc uint32
	hasDeadBase := false
	if delta.deadBaseCount > 0 {
		deadMinDoc, deadMaxDoc, hasDeadBase = bp128DeadBitRange(delta.deadBase)
	}
	deadPostingBytes := 0
	if reuseBase {
		deadPostingBytes = baseDeadPostingBytes
	}

	var dDeltas [bp128BlockDocs]uint32
	var tfDeltas [bp128BlockDocs]uint32
	merged := sc.merged[:0]
	var cur bp128Cursor

	quantizeTermBMW := func(termStartBlk, termEndBlk int, maxs []float64) {
		var termTrueMax float64
		for _, bm := range maxs {
			if bm > termTrueMax {
				termTrueMax = bm
			}
		}
		if termTrueMax <= 0 {
			termMaxSc = append(termMaxSc, 0)
			for range termEndBlk - termStartBlk {
				blockMaxQ = append(blockMaxQ, 0)
			}
			return
		}
		termMax := math.Nextafter(termTrueMax, math.Inf(1))
		termMaxSc = append(termMaxSc, termMax)
		invScale := 255.0 / termMax
		for _, bm := range maxs {
			if bm <= 0 {
				blockMaxQ = append(blockMaxQ, 0)
				continue
			}
			q := int(math.Ceil(bm * invScale))
			if q < 1 {
				q = 1
			} else if q > 255 {
				q = 255
			}
			for q < 255 && termMax*(float64(q)/255.0) < bm {
				q++
			}
			blockMaxQ = append(blockMaxQ, uint8(q))
		}
	}

	packPostings := func(plist []bp128Posting, hasPrev bool, prevDoc uint32, computeBM25 bool, idf float64, dstMax []float64) (uint32, []float64) {
		for off := 0; off < len(plist); off += bp128BlockDocs {
			end := min(off+bp128BlockDocs, len(plist))
			cnt := end - off
			var maxDD, maxTFD, maxTF uint32
			minDL := uint32(math.MaxUint32)
			var bmax float64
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
				dl := docLens[p.docID]
				if dl < minDL {
					minDL = dl
				}
				if computeBM25 {
					if scv := bm25Score(idf, p.tf, dl, avgDocLen); scv > bmax {
						bmax = scv
					}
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
			if computeBM25 {
				dstMax = append(dstMax, bmax)
			}
		}
		return prevDoc, dstMax
	}

	packDeltaPostings := func(head int32, hasPrev bool, prevDoc uint32, computeBM25 bool, idf float64, dstMax []float64) (uint32, []float64) {
		pool := delta.postPool
		overflow := delta.postOverflow
		dBase := delta.baseDocs
		for idx := head; idx >= 0; {
			cnt := 0
			var maxDD, maxTFD, maxTF uint32
			minDL := uint32(math.MaxUint32)
			var bmax float64
			for idx >= 0 && cnt < bp128BlockDocs {
				p := pool[idx]
				idx = p.next
				pDocID, pTF := decodeBP128PostingNode(p, dBase, overflow)
				var dd uint32
				if hasPrev {
					dd = pDocID - prevDoc - 1
				} else {
					dd = pDocID
					hasPrev = true
				}
				prevDoc = pDocID
				dDeltas[cnt] = dd
				if dd > maxDD {
					maxDD = dd
				}
				tfd := uint32(0)
				if pTF > 1 {
					tfd = pTF - 1
				}
				tfDeltas[cnt] = tfd
				if tfd > maxTFD {
					maxTFD = tfd
				}
				if pTF > maxTF {
					maxTF = pTF
				}
				dl := docLens[pDocID]
				if dl < minDL {
					minDL = dl
				}
				if computeBM25 {
					if scv := bm25Score(idf, pTF, dl, avgDocLen); scv > bmax {
						bmax = scv
					}
				}
				cnt++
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
			if computeBM25 {
				dstMax = append(dstMax, bmax)
			}
		}
		return prevDoc, dstMax
	}

	copyRawBlock := func(oldBlkIdx int) {
		blk := base.blockMeta[oldBlkIdx]
		if !reuseBase {
			nBytes := bp128BlockByteSize(blk)
			oldOff := int(blk.dataOff)
			blk.dataOff = uint32(len(postings))
			postings = append(postings, base.postings[oldOff:oldOff+nBytes]...)
		}
		blockMeta = append(blockMeta, blk)
	}

	appendBaseBlockRange := func(ti, startBlk, endBlk int, dst []bp128Posting) []bp128Posting {
		if startBlk >= endBlk {
			return dst
		}
		cur.termIdx = ti
		cur.blockStart = int(base.termBlockOffs[ti])
		cur.blockEnd = int(base.termBlockOffs[ti+1])
		cur.idf = 0
		base.loadBlock(&cur, startBlk)
		for {
			for i := range cur.docCount {
				id := cur.docs[i]
				if !hasDeadBase || !delta.IsBaseDead(id) {
					dst = append(dst, bp128Posting{docID: id, tf: cur.tfs[i]})
				}
			}
			next := cur.blockIdx + 1
			if next >= endBlk {
				break
			}
			base.loadBlock(&cur, next)
		}
		return dst
	}

	appendDeltaTerm := func(tid int, dst []bp128Posting) []bp128Posting {
		pool := delta.postPool
		overflow := delta.postOverflow
		dBase := delta.baseDocs
		for idx := delta.termPostHead[tid]; idx >= 0; idx = pool[idx].next {
			pDocID, pTF := decodeBP128PostingNode(pool[idx], dBase, overflow)
			if delta.deadDeltaCount == 0 || !delta.IsDeltaDead(pDocID) {
				dst = append(dst, bp128Posting{docID: pDocID, tf: pTF})
			}
		}
		return dst
	}

	copyUntouchedBaseTerm := func(ti int) {
		bs := int(base.termBlockOffs[ti])
		be := int(base.termBlockOffs[ti+1])
		termStartOff := uint32(len(termData))
		termStartBlk := uint32(len(blockMeta))
		termOffs = append(termOffs, termStartOff)
		termData = append(termData, base.termBytes(ti)...)
		termBlockOffs = append(termBlockOffs, termStartBlk)
		df := base.termDF[ti]
		termDF = append(termDF, df)
		if reuseBase {
			blockMeta = append(blockMeta, base.blockMeta[bs:be]...)
		} else {
			for bi := bs; bi < be; bi++ {
				copyRawBlock(bi)
			}
		}
		if canIncrBMW {
			blockMaxQ = append(blockMaxQ, prevBMW.blockMaxQ[bs:be]...)
			oldTM := prevBMW.termMaxSc[ti]
			if oldTM <= 0 {
				termMaxSc = append(termMaxSc, 0)
			} else if totalDocs == baseDocs && avgRatio == 1.0 {
				termMaxSc = append(termMaxSc, oldTM)
			} else {
				var idfRatio float64
				if int(df) <= idfLUTMaxDF && int(df) <= baseDocs {
					idfRatio = idfRatioLUT[df]
				} else {
					oIDF := bm25IDF(baseDocs, int(df))
					if oIDF > 0 {
						idfRatio = bm25IDF(totalDocs, int(df)) / oIDF
					}
				}
				scale := idfRatio * avgRatio
				termMaxSc = append(termMaxSc, math.Nextafter(oldTM*scale*(1.0+1e-12), math.Inf(1)))
			}
		}
	}

	// Fast batch copy for a contiguous run of untouched base terms [startTI, endTI).
	copyUntouchedBaseRun := func(startTI, endTI int) {
		if startTI >= endTI {
			return
		}
		if !hasDeadBase {
			nTerms := endTI - startTI
			tdBase := uint32(len(termData))
			bmBase := uint32(len(blockMeta))
			oldTDStart := base.termOffs[startTI]
			oldTDEnd := base.termOffs[endTI]
			termData = append(termData, base.termData[oldTDStart:oldTDEnd]...)
			tdDelta := tdBase - oldTDStart
			baseOffs := base.termOffs[startTI:endTI]
			toBase := len(termOffs)
			termOffs = slices.Grow(termOffs, nTerms)[:toBase+nTerms]
			dstTO := termOffs[toBase:]
			for i, o := range baseOffs {
				dstTO[i] = o + tdDelta
			}
			oldBMStart := base.termBlockOffs[startTI]
			oldBMEnd := base.termBlockOffs[endTI]
			bmDelta := bmBase - oldBMStart
			baseBMOffs := base.termBlockOffs[startTI:endTI]
			tboBase := len(termBlockOffs)
			termBlockOffs = slices.Grow(termBlockOffs, nTerms)[:tboBase+nTerms]
			dstTBO := termBlockOffs[tboBase:]
			for i, o := range baseBMOffs {
				dstTBO[i] = o + bmDelta
			}
			srcDF := base.termDF[startTI:endTI]
			termDF = append(termDF, srcDF...)
			if reuseBase {
				blockMeta = append(blockMeta, base.blockMeta[oldBMStart:oldBMEnd]...)
			} else {
				for bi := int(oldBMStart); bi < int(oldBMEnd); bi++ {
					copyRawBlock(bi)
				}
			}
			if canIncrBMW {
				blockMaxQ = append(blockMaxQ, prevBMW.blockMaxQ[oldBMStart:oldBMEnd]...)
				srcTM := prevBMW.termMaxSc[startTI:endTI]
				if totalDocs == baseDocs && avgRatio == 1.0 {
					termMaxSc = append(termMaxSc, srcTM...)
				} else {
					tmBase := len(termMaxSc)
					termMaxSc = slices.Grow(termMaxSc, nTerms)[:tmBase+nTerms]
					dstTM := termMaxSc[tmBase:]
					scaleFactor := avgRatio * (1.0 + 1e-12)
					df1Scale := 0.0
					if baseDocs >= 1 {
						df1Scale = idfRatioLUT[1] * scaleFactor
					}
					for i, oldTM := range srcTM {
						if oldTM <= 0 {
							dstTM[i] = 0
							continue
						}
						df := srcDF[i]
						var s float64
						if df == 1 {
							s = df1Scale
						} else if int(df) <= idfLUTMaxDF && int(df) <= baseDocs {
							s = idfRatioLUT[df] * scaleFactor
						} else {
							oIDF := bm25IDF(baseDocs, int(df))
							if oIDF > 0 {
								s = (bm25IDF(totalDocs, int(df)) / oIDF) * scaleFactor
							}
						}
						dstTM[i] = nextafterPosInf(oldTM * s)
					}
				}
			}
			return
		}
		// hasDeadBase == true: skip unpacking any term whose blocks don't touch deadBase.
		for ti := startTI; ti < endTI; ti++ {
			bs := int(base.termBlockOffs[ti])
			be := int(base.termBlockOffs[ti+1])
			if bs >= be {
				continue
			}
			// Find the first block that may overlap deadBase.
			copyEnd := bs
			for copyEnd < be {
				firstDoc := uint32(0)
				if copyEnd > bs {
					firstDoc = base.blockMeta[copyEnd-1].lastDocID + 1
				}
				if bp128BlockHasAnyDead(delta.deadBase, deadMinDoc, deadMaxDoc, firstDoc, base.blockMeta[copyEnd].lastDocID) {
					break
				}
				copyEnd++
			}
			if copyEnd == be {
				copyUntouchedBaseTerm(ti)
				continue
			}
			// Some block overlaps deadBase: unpack [copyEnd, be) and filter live postings.
			merged = appendBaseBlockRange(ti, copyEnd, be, merged[:0])
			var prefixCount uint32
			for bi := bs; bi < copyEnd; bi++ {
				prefixCount += uint32(base.blockMeta[bi].count)
			}
			newDF := prefixCount + uint32(len(merged))
			if newDF == 0 {
				if reuseBase {
					for bi := copyEnd; bi < be; bi++ {
						deadPostingBytes += bp128BlockByteSize(base.blockMeta[bi])
					}
				}
				continue
			}
			if reuseBase {
				for bi := copyEnd; bi < be; bi++ {
					deadPostingBytes += bp128BlockByteSize(base.blockMeta[bi])
				}
			}
			termOffs = append(termOffs, uint32(len(termData)))
			termData = append(termData, base.termBytes(ti)...)
			termStartBlk := len(blockMeta)
			termBlockOffs = append(termBlockOffs, uint32(termStartBlk))
			termDF = append(termDF, newDF)
			var oldIDF, newIDF, idfRatio float64
			if canIncrBMW {
				oldIDF = bm25IDF(baseDocs, int(base.termDF[ti]))
				newIDF = bm25IDF(totalDocs, int(newDF))
				if oldIDF > 0 && newIDF > 0 {
					idfRatio = newIDF / oldIDF
				}
				touchedMax = touchedMax[:0]
			}
			var prevDoc uint32
			hasPrev := copyEnd > bs
			for bi := bs; bi < copyEnd; bi++ {
				copyRawBlock(bi)
				prevDoc = base.blockMeta[bi].lastDocID
				if canIncrBMW {
					blk := base.blockMeta[bi]
					bm := prevBMW.BlockMaxScore(ti, bi) * idfRatio * avgRatio
					bm = math.Nextafter(bm*(1.0+1e-12), math.Inf(1))
					if blk.maxTF < math.MaxUint16 {
						if mb := math.Nextafter(bm25Score(newIDF, uint32(blk.maxTF), uint32(blk.minDocLen), avgDocLen), math.Inf(1)); mb < bm {
							bm = mb
						}
					}
					touchedMax = append(touchedMax, bm)
				}
			}
			_, touchedMax = packPostings(merged, hasPrev, prevDoc, canIncrBMW, newIDF, touchedMax)
			if canIncrBMW {
				quantizeTermBMW(termStartBlk, len(blockMeta), touchedMax)
			}
		}
	}

	emitDeltaOnlyTerm := func(dtid int) {
		liveDF := delta.termLiveDF[dtid]
		if liveDF == 0 {
			return
		}
		termOffs = append(termOffs, uint32(len(termData)))
		termData = append(termData, delta.termDict.Get(dtid)...)
		termStartBlk := len(blockMeta)
		termBlockOffs = append(termBlockOffs, uint32(termStartBlk))
		termDF = append(termDF, liveDF)
		var newIDF float64
		if canIncrBMW {
			newIDF = bm25IDF(totalDocs, int(liveDF))
			touchedMax = touchedMax[:0]
		}
		if delta.deadDeltaCount == 0 {
			_, touchedMax = packDeltaPostings(delta.termPostHead[dtid], false, 0, canIncrBMW, newIDF, touchedMax)
		} else {
			merged = appendDeltaTerm(dtid, merged[:0])
			_, touchedMax = packPostings(merged, false, 0, canIncrBMW, newIDF, touchedMax)
		}
		if canIncrBMW {
			quantizeTermBMW(termStartBlk, len(blockMeta), touchedMax)
		}
	}

	emitMergedTerm := func(ti, dtid int) {
		if delta.termLiveDF[dtid] == 0 {
			copyUntouchedBaseRun(ti, ti+1)
			return
		}
		bs := int(base.termBlockOffs[ti])
		be := int(base.termBlockOffs[ti+1])
		// Raw-copy leading full blocks that contain zero dead base docs.
		copyEnd := bs
		for copyEnd < be && base.blockMeta[copyEnd].count == bp128BlockDocs {
			if hasDeadBase {
				firstDoc := uint32(0)
				if copyEnd > bs {
					firstDoc = base.blockMeta[copyEnd-1].lastDocID + 1
				}
				if bp128BlockHasAnyDead(delta.deadBase, deadMinDoc, deadMaxDoc, firstDoc, base.blockMeta[copyEnd].lastDocID) {
					break
				}
			}
			copyEnd++
		}
		var prefixCount uint32
		for bi := bs; bi < copyEnd; bi++ {
			prefixCount += uint32(base.blockMeta[bi].count)
		}
		var newDF uint32
		var useDirectDelta bool
		if copyEnd == be {
			// All base blocks are full and live: zero base unpacking!
			newDF = prefixCount + delta.termLiveDF[dtid]
			useDirectDelta = delta.deadDeltaCount == 0
		} else {
			merged = appendBaseBlockRange(ti, copyEnd, be, merged[:0])
			merged = appendDeltaTerm(dtid, merged)
			newDF = prefixCount + uint32(len(merged))
			if reuseBase {
				for bi := copyEnd; bi < be; bi++ {
					deadPostingBytes += bp128BlockByteSize(base.blockMeta[bi])
				}
			}
		}
		if newDF == 0 {
			return
		}
		termOffs = append(termOffs, uint32(len(termData)))
		termData = append(termData, delta.termDict.Get(dtid)...)
		termStartBlk := len(blockMeta)
		termBlockOffs = append(termBlockOffs, uint32(termStartBlk))
		termDF = append(termDF, newDF)
		var oldIDF, newIDF, idfRatio float64
		if canIncrBMW {
			oldIDF = bm25IDF(baseDocs, int(base.termDF[ti]))
			newIDF = bm25IDF(totalDocs, int(newDF))
			if oldIDF > 0 && newIDF > 0 {
				idfRatio = newIDF / oldIDF
			}
			touchedMax = touchedMax[:0]
		}
		var prevDoc uint32
		hasPrev := copyEnd > bs
		for bi := bs; bi < copyEnd; bi++ {
			copyRawBlock(bi)
			prevDoc = base.blockMeta[bi].lastDocID
			if canIncrBMW {
				blk := base.blockMeta[bi]
				bm := prevBMW.BlockMaxScore(ti, bi) * idfRatio * avgRatio
				bm = math.Nextafter(bm*(1.0+1e-12), math.Inf(1))
				if blk.maxTF < math.MaxUint16 {
					if mb := math.Nextafter(bm25Score(newIDF, uint32(blk.maxTF), uint32(blk.minDocLen), avgDocLen), math.Inf(1)); mb < bm {
						bm = mb
					}
				}
				touchedMax = append(touchedMax, bm)
			}
		}
		if useDirectDelta {
			_, touchedMax = packDeltaPostings(delta.termPostHead[dtid], hasPrev, prevDoc, canIncrBMW, newIDF, touchedMax)
		} else {
			_, touchedMax = packPostings(merged, hasPrev, prevDoc, canIncrBMW, newIDF, touchedMax)
		}
		if canIncrBMW {
			quantizeTermBMW(termStartBlk, len(blockMeta), touchedMax)
		}
	}

	bi, di := 0, 0
	for bi < baseTerms || di < len(deltaOrder) {
		if di >= len(deltaOrder) {
			copyUntouchedBaseRun(bi, baseTerms)
			break
		}
		if bi >= baseTerms {
			emitDeltaOnlyTerm(deltaOrder[di])
			di++
			continue
		}
		dtid := deltaOrder[di]
		dt := delta.termDict.Get(dtid)
		if !hasDeadBase {
			// Gallop + binary search to skip contiguous untouched base terms in O(log skip).
			runStart := bi
			if bi < baseTerms && bytes.Compare(base.termBytes(bi), dt) < 0 {
				lo := bi
				step := 1
				hi := bi + step
				for hi < baseTerms && bytes.Compare(base.termBytes(hi), dt) < 0 {
					lo = hi
					step <<= 1
					hi = lo + step
				}
				if hi > baseTerms {
					hi = baseTerms
				}
				l, r := lo+1, hi
				for l < r {
					mid := int(uint(l+r) >> 1)
					if bytes.Compare(base.termBytes(mid), dt) < 0 {
						l = mid + 1
					} else {
						r = mid
					}
				}
				bi = l
			}
			if bi > runStart {
				copyUntouchedBaseRun(runStart, bi)
			}
			if bi >= baseTerms {
				continue
			}
		}
		cmp := bytes.Compare(base.termBytes(bi), dt)
		switch {
		case cmp < 0:
			copyUntouchedBaseRun(bi, bi+1)
			bi++
		case cmp > 0:
			emitDeltaOnlyTerm(dtid)
			di++
		default:
			emitMergedTerm(bi, dtid)
			bi++
			di++
		}
	}
	termOffs = append(termOffs, uint32(len(termData)))
	termBlockOffs = append(termBlockOffs, uint32(len(blockMeta)))

	sc.merged = merged[:0]
	if reuseBase && base != nil {
		// Recycle base's old metadata slices for the next merge (double-buffer).
		sc.termOffs = base.termOffs[:0]
		sc.termData = base.termData[:0]
		sc.termBlockOffs = base.termBlockOffs[:0]
		sc.termDF = base.termDF[:0]
		sc.blockMeta = base.blockMeta[:0]
	}

	out := &BP128Index{
		cfg:              cfg,
		numDocs:          totalDocs,
		totalDocLen:      totalDocLen,
		avgDocLen:        avgDocLen,
		docLens:          docLens,
		termOffs:         termOffs,
		termData:         termData,
		termBlockOffs:    termBlockOffs,
		termDF:           termDF,
		blockMeta:        blockMeta,
		postings:         postings,
		deadPostingBytes: deadPostingBytes,
	}
	if reuseBase && out.deadPostingBytes > 64*1024 && out.deadPostingBytes*2 > len(out.postings) {
		sc.postings = out.CompactPostings(sc.postings)
	}

	var outBMW *BP128BMWIndex
	if wantBMW && len(termDF) > 0 && len(blockMeta) > 0 {
		if canIncrBMW {
			sc.touchedBlockMax = touchedMax[:0]
			sc.blockMaxQ = prevBMW.blockMaxQ[:0]
			sc.termMaxSc = prevBMW.termMaxSc[:0]
			outBMW = &BP128BMWIndex{
				idx:       out,
				blockMaxQ: blockMaxQ,
				termMaxSc: termMaxSc,
				avgDrift:  avgDrift,
			}
		} else {
			outBMW = BuildBP128BMW(out)
		}
	}
	return out, outBMW
}
