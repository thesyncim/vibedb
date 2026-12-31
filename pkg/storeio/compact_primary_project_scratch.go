package storeio

// MaskProjectScratch owns all reusable buffers and per-shape template caches
// for ExtractMaskColumnsInto. Use on one goroutine and do not copy after
// first use. Page views expire on return, including on fallback or error.
// Projected values expire on the next extraction or Scrub. Larger results
// and shapes grow the scratch to fit and reuse that capacity across leaves.
type MaskProjectScratch struct {
	// KeepRaw delivers scalars that have no kind of their own, which are
	// numbers with a fraction or an exponent and strings with escapes, as
	// CompactPointRaw instead of declining the leaf.
	KeepRaw bool

	inline    maskProjectInline
	cache     []maskShapeTemplate
	cacheNext int
	// Per-leaf decoded shape mappings and stream headers.
	shapeTplIdx  [maxMaskSelectedRows]int8
	shapeStreams [][]compactStreamView
	shapeVCCRefs [][vccMaxRefHoles]compactStreamView
	// Reusable sequential-decode state across columns (zeroed lazily by bitmask).
	seqState [maxMaskCachedShapes]compactStreamSequentialState
	// Selected row metadata (strictly lexical order within leaf).
	rowCount   int
	colCount   int
	slots      []uint8
	ranks      []int
	shapes     []int
	ordinals   []int
	keyOffsets []uint32
	keyEnds    []uint32
	keyBuf     []byte
	valueBuf   []byte
	// Column-major decoded values: cols[col*rowCount + row].
	cols []CompactPointValue
	// Scratch used while resolving projKeys against a cached shape template.
	tmpKey [CommonPrimaryLeafMaxKeyBytes]byte
	// Merged cells can borrow the waiting row's bytes until the next reset.
	borrowedRows bool
	// What the waiting rows hold as JSON only.
	waitingText []byte
	// Reusable dictionary-entry decode cache for compactStreamDictionary columns.
	// Only tracks entries where dictSeen&(1<<id) != 0 for the current column/shape.
	dictVals [64]CompactPointValue
	// Optional single-level JSON object subfield extraction specs.
	subfields []MaskSubfieldSpec
	specs     [maxMaskSubfields]MaskSubfieldSpec
	// Optional VRT1 binary row decoder for typed SQL tables stored as opaque rows.
	Typed TypedRowProjector
}

// SetSubfields copies extraction specs for subsequent calls. Pass nil to clear.
func (sc *MaskProjectScratch) SetSubfields(specs []MaskSubfieldSpec) {
	clear(sc.specs[:])
	if len(specs) == 0 || len(specs) > maxMaskSubfields {
		sc.subfields = nil
		return
	}
	sc.subfields = sc.specs[:len(specs)]
	copy(sc.subfields, specs)
}

// RowCount reports the number of selected rows extracted by the last call to
// ExtractMaskColumnsInto.
func (sc *MaskProjectScratch) RowCount() int { return sc.rowCount }

// ColCount reports the number of projected columns extracted by the last call.
func (sc *MaskProjectScratch) ColCount() int { return sc.colCount }

// Slot returns the posting slot ID of extracted row ri.
func (sc *MaskProjectScratch) Slot(ri int) uint8 { return sc.slots[ri] }

// Key returns the primary key bytes of extracted row ri, borrowed until the
// next call reusing sc.
func (sc *MaskProjectScratch) Key(ri int) []byte {
	return sc.keyBuf[sc.keyOffsets[ri]:sc.keyEnds[ri]:sc.keyEnds[ri]]
}

// Col returns the decoded value for column ci, row ri. String/Raw slices borrow
// from sc until the next call reusing sc.
func (sc *MaskProjectScratch) Col(ci, ri int) CompactPointValue {
	return sc.cols[ci*sc.rowCount+ri]
}

// Value is Col without a copy.
func (sc *MaskProjectScratch) Value(ci, ri int) *CompactPointValue {
	return &sc.cols[ci*sc.rowCount+ri]
}

// Scrub zeroes retained value and key buffers while preserving capacity.
func (sc *MaskProjectScratch) Scrub() {
	clear(sc.keyBuf[:cap(sc.keyBuf)])
	clear(sc.valueBuf[:cap(sc.valueBuf)])
	clear(sc.waitingText[:cap(sc.waitingText)])
	clear(sc.cols[:cap(sc.cols)])
	if cap(sc.keyBuf) > len(sc.inline.keyBuf) {
		clear(sc.inline.keyBuf[:])
	}
	if cap(sc.valueBuf) > len(sc.inline.valueBuf) {
		clear(sc.inline.valueBuf[:])
	}
	if cap(sc.cols) > len(sc.inline.cells) {
		clear(sc.inline.cells[:])
	}
	for i := range sc.cache {
		tpl := &sc.cache[i]
		clear(tpl.ProjKeys[:])
		clear(tpl.SubSpecs[:])
		tpl.ProjValid, tpl.SubValid = false, false
	}
	sc.borrowedRows = false
	clear(sc.dictVals[:])
	sc.rowCount = 0
	sc.colCount = 0
}

func (sc *MaskProjectScratch) resetLeaf(colCount int) {
	if sc.cache == nil {
		sc.initInline()
	}
	if sc.borrowedRows {
		clear(sc.cols)
		sc.borrowedRows = false
	}
	sc.waitingText = sc.waitingText[:0]
	sc.rowCount = 0
	sc.colCount = colCount
	sc.slots = sc.slots[:0]
	sc.ranks = sc.ranks[:0]
	sc.shapes = sc.shapes[:0]
	sc.ordinals = sc.ordinals[:0]
	sc.keyOffsets = sc.keyOffsets[:0]
	sc.keyEnds = sc.keyEnds[:0]
	sc.keyBuf = sc.keyBuf[:0]
	sc.valueBuf = sc.valueBuf[:0]
	sc.cols = sc.cols[:0]
}

// Keep the common case inside the caller-owned scratch. One mask selects up
// to 256 rows. The inline cells hold a full column, or several sparse ones.
// Narrow shape caches leave room for these buffers without reserving the
// largest template ring in every query.
type maskProjectInline struct {
	templates [inlineMaskShapes]maskShapeTemplate
	views     [inlineMaskShapes][]compactStreamView
	shapes    [inlineMaskShapes]struct {
		static  [256]byte
		ends    [(8 + 1) * 4]byte
		keys    [128]byte
		members [8]maskProjectMember
		streams [8]compactStreamView
	}
	slots                     [maxMaskSelectedRows]uint8
	ranks, shapeIDs, ordinals [maxMaskSelectedRows]int
	keyOffsets, keyEnds       [maxMaskSelectedRows]uint32
	keyBuf, valueBuf          [4096]byte
	cells                     [maxMaskSelectedRows]CompactPointValue
}

func (sc *MaskProjectScratch) initInline() {
	b := &sc.inline
	sc.cache = b.templates[:]
	sc.shapeStreams = b.views[:]
	for i := range b.shapes {
		tpl, buf := &sc.cache[i], &b.shapes[i]
		tpl.Static, tpl.Ends = buf.static[:0], buf.ends[:0]
		tpl.KeyArena, tpl.Members = buf.keys[:0], buf.members[:0]
		sc.shapeStreams[i] = buf.streams[:0]
	}
	sc.slots, sc.ranks = b.slots[:0], b.ranks[:0]
	sc.shapes, sc.ordinals = b.shapeIDs[:0], b.ordinals[:0]
	sc.keyOffsets, sc.keyEnds = b.keyOffsets[:0], b.keyEnds[:0]
	sc.keyBuf, sc.valueBuf = b.keyBuf[:0], b.valueBuf[:0]
	sc.cols = b.cells[:0]
}

// Each stream can hold page and dictionary slices. Drop them while the page
// lease still belongs to the caller, even after a partially successful open.
func (sc *MaskProjectScratch) releaseMaskStreams() {
	for i, streams := range sc.shapeStreams {
		clear(streams)
		sc.shapeStreams[i] = streams[:0]
	}
	clear(sc.shapeVCCRefs)
	sc.shapeVCCRefs = sc.shapeVCCRefs[:0]
}
