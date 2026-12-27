package pgfts

// DefaultBP128DeltaMaxDocs bounds buffered delta documents before callers merge
// BP128DeltaOverlay back into the immutable BP128Index.
const DefaultBP128DeltaMaxDocs = 1024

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

// liveLength subtracts replaced base rows once. Kill already accounted
// for deleted delta rows in deltaTotalLen.
func (d *BP128DeltaOverlay) liveLength(baseTotal uint64) uint64 {
	if baseTotal < d.deadBaseLen {
		return d.deltaTotalLen
	}
	return baseTotal - d.deadBaseLen + d.deltaTotalLen
}
