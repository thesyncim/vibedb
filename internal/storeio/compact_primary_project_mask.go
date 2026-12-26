package storeio

import (
	"bytes"
	"encoding/binary"
	"math/bits"

	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	maxMaskProjectMembers = 128
	maxMaskCachedShapes   = 16
	maxMaskSelectedRows   = CommonPrimaryLeafWideSlots
	maxMaskSubfields      = 4

	maskSubNone       uint8 = 0
	maskSubMissing    uint8 = 1
	maskSubConst      uint8 = 2
	maskSubDirectHole uint8 = 3
)

// MaskSubfieldSpec requests extracting one top-level JSON object member from a
// projected column without materializing the rest of the object. When the
// cached shape template holds that member as a static literal (or omits it),
// extraction resolves it in O(1) with zero hole decoding; when the member is a
// direct hole, only that hole is decoded. For any non-object, escaped or
// duplicate key, or nested dynamic value, extraction falls back cleanly to the
// full column as CompactPointRaw.
type MaskSubfieldSpec struct {
	ColIdx int
	SubKey string
}

type maskProjectMember struct {
	keyStart  uint32
	keyEnd    uint32
	valStart  uint32
	valEnd    uint32
	holeStart uint16
	holeEnd   uint16
	isDirect  bool
}

type maskShapeTemplate struct {
	static      []byte
	ends        []byte
	holes       int
	memberCount int
	keyArena    []byte
	members     []maskProjectMember

	// Cached top-level field-to-hole mapping for repeated point queries.
	whereKey    string
	whereMember int
	projValid   bool
	projCount   int
	projKeys    [maxCompactPointCols]string
	projMembers [maxCompactPointCols]int
	maxHole     int
	needed      [maxCompactPointCols]uint8
	subValid    bool
	subCount    int
	subSpecs    [maxMaskSubfields]MaskSubfieldSpec
	subKind     [maxCompactPointCols]uint8
	subConst    [maxCompactPointCols]CompactPointValue
	subHole     [maxCompactPointCols]uint16
	valid       bool
}

type maskShapeState struct {
	tplIdx    int
	maxHole   int
	hasVCC1   bool
	streams   []compactStreamView
	vccRefs   [vccMaxRefHoles]compactStreamView
	streamOk  bool
	lastRank  int
	lastCount int
}

// MaskProjectScratch owns all reusable buffers and per-shape template caches
// for ExtractMaskColumnsInto. Safe for repeated zero-alloc calls across leaves
// and queries on a single goroutine; never retains page-cache slices after
// ExtractMaskColumnsInto returns except copied template bytes.
type MaskProjectScratch struct {
	// KeepRaw delivers scalars that have no kind of their own, which are
	// numbers with a fraction or an exponent and strings with escapes, as
	// CompactPointRaw instead of declining the leaf.
	KeepRaw bool

	cache     [maxMaskCachedShapes]maskShapeTemplate
	cacheNext int
	// Per-leaf decoded shape mappings and stream headers.
	shapeTplIdx  []int
	shapeStreams [][]compactStreamView
	shapeVCCRefs [][vccMaxRefHoles]compactStreamView
	shapeMaxHole []int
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
	// Temporary per-leaf shape ordinal counters for sparse multi-shape leaves.
	shapeCursor [64]int
	// The number of the leaf's rows before each waiting row.
	waitingAt []int
	// Reusable dictionary-entry decode cache for compactStreamDictionary columns.
	// Only tracks entries where dictSeen&(1<<id) != 0 for the current column/shape.
	dictVals [64]CompactPointValue
	// Optional single-level JSON object subfield extraction specs.
	subfields []MaskSubfieldSpec
}

// SetSubfields configures optional top-level JSON object member extraction for
// subsequent calls reusing sc. Pass nil to clear.
func (sc *MaskProjectScratch) SetSubfields(specs []MaskSubfieldSpec) {
	if len(specs) == 0 || len(specs) > maxMaskSubfields {
		sc.subfields = nil
		return
	}
	sc.subfields = specs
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
	return sc.keyBuf[sc.keyOffsets[ri]:sc.keyEnds[ri]]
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
	clear(sc.cols[:cap(sc.cols)])
	clear(sc.dictVals[:])
	sc.rowCount = 0
	sc.colCount = 0
}

func (sc *MaskProjectScratch) resetLeaf(colCount int) {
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

// ExtractMaskColumnsInto decodes ONLY projKeys for the selected rows of a
// compact primary leaf (single-shape or multi-shape, non-union, non-overflow)
// without rendering untouched columns to JSON or re-parsing JSON documents.
//
// Returns (numRows, true, nil) when every selected row in [lower, upper) was
// decoded directly into sc (readable via Slot/Key/Col). When any selected row
// cannot be projected (overflow, union shape, escaped string/key, duplicate
// top-level key, or malformed template), returns (0, false, nil) so the caller
// can cleanly fall back to VisitSelectedPostingRows for just this leaf.
func (v *CompactPrimaryStripeView) ExtractMaskColumnsInto(
	selected [4]uint64,
	projKeys []string,
	lower, upper []byte,
	lowerExclusive bool,
	sc *MaskProjectScratch,
) (numRows int, allProjected bool, err error) {
	return v.ExtractMaskColumnsSkipKeys(selected, projKeys, lower, upper, lowerExclusive, false, sc)
}

// ExtractMaskColumnsSkipKeys is ExtractMaskColumnsInto, except that sc.Key has
// no value when skipKeys is set.
func (v *CompactPrimaryStripeView) ExtractMaskColumnsSkipKeys(
	selected [4]uint64,
	projKeys []string,
	lower, upper []byte,
	lowerExclusive bool,
	skipKeys bool,
	sc *MaskProjectScratch,
) (numRows int, allProjected bool, err error) {
	if v == nil || sc == nil || len(projKeys) == 0 || len(projKeys) > maxCompactPointCols {
		return 0, false, nil
	}
	totalRows := v.Len()
	if totalRows > maxMaskSelectedRows {
		return 0, false, primaryExactCorrupt("compact indexed leaf")
	}
	sc.resetLeaf(len(projKeys))
	if totalRows == 0 {
		return 0, true, nil
	}

	// Step 1: Collect selected (rank, slot) pairs in exact lexical order,
	// applying [lower, upper) bounds before touching any value stream.
	hasBounds := len(lower) != 0 || len(upper) != 0
	needKeys := hasBounds || !skipKeys
	first, last := 0, totalRows
	if hasBounds {
		loOK := len(lower) == 0
		hiOK := len(upper) == 0
		if !loOK {
			if minKey, ok := v.AppendKey(sc.tmpKey[:0], 0); ok {
				if len(upper) != 0 && bytes.Compare(minKey, upper) >= 0 {
					return 0, true, nil
				}
				if c := bytes.Compare(minKey, lower); c > 0 || (c == 0 && !lowerExclusive) {
					loOK = true
				}
			}
		}
		if !hiOK {
			if maxKey, ok := v.AppendKey(sc.tmpKey[:0], totalRows-1); ok {
				if len(lower) != 0 {
					if c := bytes.Compare(maxKey, lower); c < 0 || (c == 0 && lowerExclusive) {
						return 0, true, nil
					}
				}
				if bytes.Compare(maxKey, upper) < 0 {
					hiOK = true
				}
			}
		} else if !loOK {
			if maxKey, ok := v.AppendKey(sc.tmpKey[:0], totalRows-1); ok {
				if c := bytes.Compare(maxKey, lower); c < 0 || (c == 0 && lowerExclusive) {
					return 0, true, nil
				}
			}
		}
		if loOK && hiOK {
			hasBounds, needKeys = false, !skipKeys
		} else {
			rows := 0
			for _, word := range selected {
				rows += bits.OnesCount64(word)
			}
			// Finding where the bounds fall takes fewer keys than comparing each.
			if rows > 2*bits.Len(uint(totalRows)) {
				if !loOK {
					first = v.boundRank(lower, lowerExclusive, sc)
				}
				if !hiOK {
					last = v.boundRank(upper, false, sc)
				}
				if first < 0 || last < 0 {
					return 0, false, nil
				}
				hasBounds, needKeys = false, !skipKeys
			}
		}
	}
	if len(v.slots) == 0 {
		// Dense stripe: rank == posting slot ID.
		if !needKeys && len(v.overflow) == 0 {
			for wordIdx, word := range selected {
				for ; word != 0; word &= word - 1 {
					rank := wordIdx*64 + bits.TrailingZeros64(word)
					if rank < first {
						continue
					}
					if rank >= last {
						break
					}
					sc.slots = append(sc.slots, uint8(rank))
					sc.ranks = append(sc.ranks, rank)
				}
			}
		} else {
			for wordIdx, word := range selected {
				for ; word != 0; word &= word - 1 {
					rank := wordIdx*64 + bits.TrailingZeros64(word)
					if rank < first {
						continue
					}
					if rank >= last {
						break
					}
					if !sc.collectCandidate(v, rank, uint8(rank), lower, upper, lowerExclusive, hasBounds, needKeys) {
						sc.rowCount = 0
						return 0, false, nil
					}
				}
			}
		}
	} else {
		slot := -1
		for i, word := range selected {
			if word == 0 {
				continue
			}
			if slot >= 0 || word&(word-1) != 0 {
				slot = -2
				break
			}
			slot = i*64 + bits.TrailingZeros64(word)
		}
		if slot == -1 {
			return 0, true, nil
		}
		if slot >= 0 {
			rank, ok := v.RankAtSlot(uint8(slot))
			if !ok {
				return 0, true, nil
			}
			if !sc.collectCandidate(v, rank, uint8(slot), lower, upper, lowerExclusive, hasBounds, needKeys) {
				sc.rowCount = 0
				return 0, false, nil
			}
		} else {
			for rank, id := range v.slots {
				if rank < first || rank >= last || selected[id>>6]&(uint64(1)<<(id&63)) == 0 {
					continue
				}
				if !sc.collectCandidate(v, rank, id, lower, upper, lowerExclusive, hasBounds, needKeys) {
					sc.rowCount = 0
					return 0, false, nil
				}
			}
		}
	}

	return v.decodeMaskColumns(projKeys, sc)
}

// boundRank is the first row whose key is not below key, or not at or below it
// when after is set. It is -1 when a key cannot be decoded.
func (v *CompactPrimaryStripeView) boundRank(key []byte, after bool, sc *MaskProjectScratch) int {
	if v.key.kind == compactStreamFront {
		if rank, found := v.frontLowerBoundFast(key, nil); rank >= 0 {
			if after && found {
				return rank + 1
			}
			return rank
		}
	}
	low, high := 0, v.Len()
	for low < high {
		middle := int(uint(low+high) >> 1)
		at, ok := v.AppendKey(sc.tmpKey[:0], middle)
		if !ok {
			return -1
		}
		if order := bytes.Compare(at, key); order < 0 || after && order == 0 {
			low = middle + 1
		} else {
			high = middle
		}
	}
	return low
}

// ExtractRowColumns decodes projKeys for the rows at ranks, which are in
// ascending order and may repeat, into sc as ExtractMaskColumnsInto does, and
// declines the same rows. Slot and Key of the result have no value.
func (v *CompactPrimaryStripeView) ExtractRowColumns(
	ranks []int, projKeys []string, sc *MaskProjectScratch,
) (numRows int, allProjected bool, err error) {
	if v == nil || sc == nil || len(projKeys) == 0 || len(projKeys) > maxCompactPointCols {
		return 0, false, nil
	}
	sc.resetLeaf(len(projKeys))
	for _, rank := range ranks {
		if v.IsOverflow(rank) {
			return 0, false, nil
		}
	}
	sc.ranks = append(sc.ranks, ranks...)
	return v.decodeMaskColumns(projKeys, sc)
}

// decodeMaskColumns fills sc's columns for the rows in sc.ranks.
func (v *CompactPrimaryStripeView) decodeMaskColumns(
	projKeys []string, sc *MaskProjectScratch,
) (numRows int, allProjected bool, err error) {
	nRows := len(sc.ranks)
	if nRows == 0 {
		return 0, true, nil
	}

	// Step 2: Determine (shape, ordinal) for each selected row. Single-shape
	// leaves without rows stored out of line skip shape-code walking entirely
	// (ordinal == rank).
	if v.shapeCount == 1 && len(v.overflow) == 0 {
		if v.hasUnion && v.isUnionShape(0) {
			sc.rowCount = 0
			return 0, false, nil
		}
		for _, rank := range sc.ranks {
			sc.shapes = append(sc.shapes, 0)
			sc.ordinals = append(sc.ordinals, rank)
		}
	} else {
		if v.shapeCount <= 0 {
			sc.rowCount = 0
			return 0, false, nil
		}
		counted := v.countShapeOrdinals(sc)
		for i, rank := range sc.ranks {
			if counted {
				if shape := sc.shapes[i]; shape >= v.shapeCount || v.hasUnion && v.isUnionShape(shape) {
					sc.rowCount = 0
					return 0, false, nil
				}
				continue
			}
			shape := v.rowShape(rank)
			if shape < 0 || shape >= v.shapeCount || (v.hasUnion && v.isUnionShape(shape)) {
				sc.rowCount = 0
				return 0, false, nil
			}
			ord := v.shapeOrdinal(rank, shape)
			if ord < 0 {
				sc.rowCount = 0
				return 0, false, nil
			}
			sc.shapes = append(sc.shapes, shape)
			sc.ordinals = append(sc.ordinals, ord)
		}
	}

	// Step 3: Resolve template member layouts and open ONLY stream headers up
	// to maxHole once per distinct shape touched by the selected rows.
	numShapes := v.shapeCount
	if cap(sc.shapeTplIdx) < numShapes {
		sc.shapeTplIdx = make([]int, numShapes)
		sc.shapeMaxHole = make([]int, numShapes)
		sc.shapeStreams = make([][]compactStreamView, numShapes)
		sc.shapeVCCRefs = make([][vccMaxRefHoles]compactStreamView, numShapes)
	} else {
		sc.shapeTplIdx = sc.shapeTplIdx[:numShapes]
		sc.shapeMaxHole = sc.shapeMaxHole[:numShapes]
		sc.shapeStreams = sc.shapeStreams[:numShapes]
		sc.shapeVCCRefs = sc.shapeVCCRefs[:numShapes]
	}
	for s := range numShapes {
		sc.shapeTplIdx[s] = -1
	}
	hasVCC1 := len(v.payload) >= 12 && v.payload[11]&compactPrimaryHasVCC1 != 0

	for _, s := range sc.shapes {
		if sc.shapeTplIdx[s] >= 0 {
			continue
		}
		entry, ok := v.shapeEntry(s)
		if !ok {
			sc.rowCount = 0
			return 0, false, nil
		}
		tplIdx := sc.resolveShapeTemplate(&entry, projKeys)
		if tplIdx < 0 {
			sc.rowCount = 0
			return 0, false, nil
		}
		tpl := &sc.cache[tplIdx]
		maxHole := tpl.maxHole
		if maxHole >= 0 {
			needCount := maxHole + 1
			if cap(sc.shapeStreams[s]) < needCount {
				sc.shapeStreams[s] = make([]compactStreamView, needCount)
			} else {
				sc.shapeStreams[s] = sc.shapeStreams[s][:needCount]
			}
			streamRaw := entry.streamRaw
			streams := sc.shapeStreams[s]
			var rawRefs [vccMaxRefHoles][]byte
			var vccParsed uint32
			for h := 0; h <= maxHole; h++ {
				needed := h < len(tpl.needed) && tpl.needed[h] != 0
				if !needed {
					encLen, okLen := compactStreamEncodedLen(streamRaw)
					if !okLen {
						sc.rowCount = 0
						return 0, false, nil
					}
					if hasVCC1 && h < vccMaxRefHoles {
						rawRefs[h] = streamRaw[:encLen]
					}
					streamRaw = streamRaw[encLen:]
					continue
				}
				stream, admitted := admittedCompactStreamWithDict(streamRaw, v.dict)
				if !admitted {
					sc.rowCount = 0
					return 0, false, nil
				}
				streams[h] = stream
				if hasVCC1 {
					if h < vccMaxRefHoles {
						sc.shapeVCCRefs[s][h] = stream
						vccParsed |= uint32(1) << uint(h)
					}
					if (stream.kind == compactStreamCrossDelta || stream.kind == compactStreamCrossFD) && len(stream.data) >= 2 {
						refHole := int(binary.LittleEndian.Uint16(stream.data[0:]))
						if refHole < h && refHole < vccMaxRefHoles && vccParsed&(uint32(1)<<uint(refHole)) == 0 {
							refStream, refOK := admittedCompactStreamWithDict(rawRefs[refHole], v.dict)
							if !refOK {
								sc.rowCount = 0
								return 0, false, nil
							}
							sc.shapeVCCRefs[s][refHole] = refStream
							vccParsed |= uint32(1) << uint(refHole)
						}
					}
				}
				streamRaw = streamRaw[stream.encoded:]
			}
		}
		sc.shapeMaxHole[s] = maxHole
		sc.shapeTplIdx[s] = tplIdx
	}

	// Step 4: Decode requested columns directly into column-major sc.cols.
	// Only touched column streams are read; unused streams (body, body_tsv,
	// attachments, annotation_counts, etc.) are never decoded.
	totalCells := len(projKeys) * nRows
	if cap(sc.cols) < totalCells {
		sc.cols = make([]CompactPointValue, totalCells)
	} else {
		sc.cols = sc.cols[:totalCells]
	}
	sc.rowCount = nRows

	singleShape := v.shapeCount == 1 && len(v.overflow) == 0
	allSameShape := singleShape
	commonShape := 0
	if !allSameShape && nRows > 0 {
		s0 := sc.shapes[0]
		allSameShape = true
		for _, s := range sc.shapes[1:nRows] {
			if s != s0 {
				allSameShape = false
				break
			}
		}
		if allSameShape {
			commonShape = s0
		}
	}
	for ci := range projKeys {
		colBase := ci * nRows
		if allSameShape {
			tpl := &sc.cache[sc.shapeTplIdx[commonShape]]
			mi := tpl.projMembers[ci]
			if mi < 0 {
				for ri := range nRows {
					sc.cols[colBase+ri] = CompactPointValue{Kind: CompactPointMissing}
				}
				continue
			}
			m := &tpl.members[mi]
			if subK := tpl.subKind[ci]; subK != maskSubNone {
				if subK == maskSubMissing {
					for ri := range nRows {
						sc.cols[colBase+ri] = CompactPointValue{Kind: CompactPointMissing}
					}
					continue
				}
				if subK == maskSubConst {
					val := tpl.subConst[ci]
					if val.Kind == CompactPointString || val.Kind == CompactPointRaw {
						start := len(sc.valueBuf)
						sc.valueBuf = append(sc.valueBuf, val.Raw...)
						copied := sc.valueBuf[start:]
						val.Raw = copied
						if val.Kind == CompactPointString {
							val.Text = copied[1 : len(copied)-1]
						}
					}
					for ri := range nRows {
						sc.cols[colBase+ri] = val
					}
					continue
				}
				if subK == maskSubDirectHole {
					h := int(tpl.subHole[ci])
					st := &sc.shapeStreams[commonShape][h]
					if ok := sc.decodeSingleShapeDirectColumn(commonShape, st, h, hasVCC1, colBase, nRows); !ok {
						sc.rowCount = 0
						return 0, false, nil
					}
					continue
				}
			}
			if m.isDirect {
				h := int(m.holeStart)
				st := &sc.shapeStreams[commonShape][h]
				if ok := sc.decodeSingleShapeDirectColumn(commonShape, st, h, hasVCC1, colBase, nRows); !ok {
					sc.rowCount = 0
					return 0, false, nil
				}
				continue
			}
		}
		var seqPrimedMask uint16
		var dpPrimedMask uint16
		var uvPrimedMask uint16
		var dpBlock [maxMaskCachedShapes]int
		var dpSteps [maxMaskCachedShapes]int
		var dpVal [maxMaskCachedShapes]int64
		var dpBitPos [maxMaskCachedShapes]int
		var dictSeen uint64
		prevShape := -1
		var (
			tpl      *maskShapeTemplate
			mi       int
			m        *maskProjectMember
			h        int
			ti       int
			st       *compactStreamView
			packedAt int
			uvAt     int
			plainStr bool
			isCross  bool
		)
		for ri := range nRows {
			s := sc.shapes[ri]
			if s != prevShape {
				prevShape = s
				dictSeen = 0
				ti = sc.shapeTplIdx[s]
				tpl = &sc.cache[ti]
				mi = tpl.projMembers[ci]
				if mi >= 0 {
					m = &tpl.members[mi]
					if m.isDirect {
						h = int(m.holeStart)
						st = &sc.shapeStreams[s][h]
						packedAt = st.packedDeltaOffset()
						uvAt = st.uvarintDeltaOffset()
						isCross = hasVCC1 && (st.kind == compactStreamCrossDelta || st.kind == compactStreamCrossFD)
						plainStr = false
						if st.kind == compactStreamPrefixInt && st.dictCount == 2 {
							p, pOK := st.dictionaryEntry(0)
							sf, sOK := st.dictionaryEntry(1)
							plainStr = pOK && sOK && isPlainJSONStringParts(p, nil, sf)
						} else if st.kind == compactStreamAlphabet && st.dictCount == 3 && len(st.dictDir) >= 4 {
							alphaEnd := int(binary.LittleEndian.Uint16(st.dictDir))
							prefEnd := int(binary.LittleEndian.Uint16(st.dictDir[2:]))
							if alphaEnd > 0 && prefEnd >= alphaEnd && prefEnd <= len(st.dictData) {
								plainStr = isPlainJSONStringParts(st.dictData[alphaEnd:prefEnd], st.dictData[:alphaEnd], st.dictData[prefEnd:])
							}
						}
					}
				}
			}
			if mi < 0 {
				sc.cols[colBase+ri] = CompactPointValue{Kind: CompactPointMissing}
				continue
			}
			rank := sc.ranks[ri]
			ord := sc.ordinals[ri]
			if subK := tpl.subKind[ci]; subK != maskSubNone {
				if subK == maskSubMissing {
					sc.cols[colBase+ri] = CompactPointValue{Kind: CompactPointMissing}
					continue
				}
				if subK == maskSubConst {
					val := tpl.subConst[ci]
					if val.Kind == CompactPointString || val.Kind == CompactPointRaw {
						start := len(sc.valueBuf)
						sc.valueBuf = append(sc.valueBuf, val.Raw...)
						copied := sc.valueBuf[start:]
						val.Raw = copied
						if val.Kind == CompactPointString {
							val.Text = copied[1 : len(copied)-1]
						}
					}
					sc.cols[colBase+ri] = val
					continue
				}
				if subK == maskSubDirectHole {
					sh := int(tpl.subHole[ci])
					sst := &sc.shapeStreams[s][sh]
					coord := sst.shapeCoordinate(rank, ord)
					var val CompactPointValue
					var ok bool
					if hasVCC1 && (sst.kind == compactStreamCrossDelta || sst.kind == compactStreamCrossFD) {
						val, ok = decodeMaskDirectHoleVCC1(*sst, sh, rank, ord, &sc.shapeVCCRefs[s], &sc.valueBuf, sc.KeepRaw)
					} else if sst.kind == compactStreamDictionary {
						id := int(compactReadBits(sst.data, coord*int(sst.width), int(sst.width)))
						if id >= 0 && id < 64 && dictSeen&(uint64(1)<<uint(id)) != 0 {
							val = sc.dictVals[id]
							ok = true
						} else {
							var raw []byte
							raw, ok = sst.dictionaryEntry(id)
							if ok {
								val, ok = parseCompactPointScalar(raw, sc.KeepRaw)
								if ok && (val.Kind == CompactPointString || val.Kind == CompactPointRaw) {
									start := len(sc.valueBuf)
									sc.valueBuf = append(sc.valueBuf, raw...)
									copied := sc.valueBuf[start:]
									val.Raw = copied
									if val.Kind == CompactPointString {
										val.Text = copied[1 : len(copied)-1]
									}
								} else if ok {
									val.Raw = nil
								}
								if ok && id >= 0 && id < 64 {
									sc.dictVals[id] = val
									dictSeen |= uint64(1) << uint(id)
								}
							}
						}
					} else {
						val, ok = decodeMaskDirectHole(*sst, coord, &sc.valueBuf, sc.KeepRaw)
					}
					if !ok {
						sc.rowCount = 0
						return 0, false, nil
					}
					sc.cols[colBase+ri] = val
					continue
				}
			}
			if m.isDirect {
				coord := st.shapeCoordinate(rank, ord)
				var val CompactPointValue
				var ok bool
				if isCross {
					val, ok = decodeMaskDirectHoleVCC1(*st, h, rank, ord, &sc.shapeVCCRefs[s], &sc.valueBuf, sc.KeepRaw)
				} else if packedAt >= 0 && ti < maxMaskCachedShapes {
					bit := uint16(1) << uint(ti)
					var iv int64
					iv, dpBlock[ti], dpSteps[ti], dpVal[ti], dpBitPos[ti], ok = packedDeltaIntegerSeq(
						st, packedAt, coord, dpPrimedMask&bit != 0, dpBlock[ti], dpSteps[ti], dpVal[ti], dpBitPos[ti],
					)
					if ok {
						dpPrimedMask |= bit
						if st.kind == compactStreamDeltaPack {
							val = CompactPointValue{Kind: CompactPointInt64, IntVal: iv}
						} else {
							start := len(sc.valueBuf)
							if sc.valueBuf, ok = st.appendPrefixInteger(sc.valueBuf, iv); ok {
								if plainStr {
									raw := sc.valueBuf[start:]
									val = CompactPointValue{Kind: CompactPointString, Text: raw[1 : len(raw)-1], Raw: raw}
								} else {
									val, ok = parseCompactPointScalar(sc.valueBuf[start:], sc.KeepRaw)
								}
							}
						}
					} else {
						dpPrimedMask &^= bit
					}
				} else if uvAt >= 0 && ti < maxMaskCachedShapes {
					bit := uint16(1) << uint(ti)
					var iv int64
					iv, dpBlock[ti], dpSteps[ti], dpVal[ti], dpBitPos[ti], ok = uvarintDeltaIntegerSeq(
						st, uvAt, coord, uvPrimedMask&bit != 0, dpBlock[ti], dpSteps[ti], dpVal[ti], dpBitPos[ti],
					)
					if ok {
						uvPrimedMask |= bit
						if st.kind == compactStreamDelta {
							val = CompactPointValue{Kind: CompactPointInt64, IntVal: iv}
						} else {
							start := len(sc.valueBuf)
							if sc.valueBuf, ok = st.appendPrefixInteger(sc.valueBuf, iv); ok {
								if plainStr {
									raw := sc.valueBuf[start:]
									val = CompactPointValue{Kind: CompactPointString, Text: raw[1 : len(raw)-1], Raw: raw}
								} else {
									val, ok = parseCompactPointScalar(sc.valueBuf[start:], sc.KeepRaw)
								}
							}
						}
					} else {
						uvPrimedMask &^= bit
					}
				} else if st.kind == compactStreamAlphabet && ti < maxMaskCachedShapes {
					bit := uint16(1) << uint(ti)
					if seqPrimedMask&bit == 0 || !sc.seqState[ti].skipAlphabet(st, coord) {
						sc.seqState[ti].seek(st, coord)
						seqPrimedMask |= bit
					}
					start := len(sc.valueBuf)
					var out []byte
					out, ok = sc.seqState[ti].appendValue(sc.valueBuf, st, coord)
					if ok {
						sc.valueBuf = out
						if plainStr {
							raw := out[start:]
							val = CompactPointValue{Kind: CompactPointString, Text: raw[1 : len(raw)-1], Raw: raw}
						} else {
							val, ok = parseCompactPointScalar(out[start:], sc.KeepRaw)
						}
					}
				} else if st.kind == compactStreamDictionary {
					id := int(compactReadBits(st.data, coord*int(st.width), int(st.width)))
					if id >= 0 && id < 64 && dictSeen&(uint64(1)<<uint(id)) != 0 {
						val = sc.dictVals[id]
						ok = true
					} else {
						var raw []byte
						raw, ok = st.dictionaryEntry(id)
						if ok {
							val, ok = parseCompactPointScalar(raw, sc.KeepRaw)
							if ok && (val.Kind == CompactPointString || val.Kind == CompactPointRaw) {
								start := len(sc.valueBuf)
								sc.valueBuf = append(sc.valueBuf, raw...)
								copied := sc.valueBuf[start:]
								val.Raw = copied
								if val.Kind == CompactPointString {
									val.Text = copied[1 : len(copied)-1]
								}
							} else if ok {
								val.Raw = nil
							}
							if ok && id >= 0 && id < 64 {
								sc.dictVals[id] = val
								dictSeen |= uint64(1) << uint(id)
							}
						}
					}
				} else if st.kind == compactStreamFOR {
					if len(st.data) >= 8 {
						base := int64(binary.LittleEndian.Uint64(st.data))
						iv := base + int64(compactReadBits(st.data[8:], coord*int(st.width), int(st.width)))
						val = CompactPointValue{Kind: CompactPointInt64, IntVal: iv}
						ok = true
					}
				} else {
					val, ok = decodeMaskDirectHole(*st, coord, &sc.valueBuf, sc.KeepRaw)
				}
				if !ok {
					sc.rowCount = 0
					return 0, false, nil
				}
				sc.cols[colBase+ri] = val
				continue
			}
			streams := sc.shapeStreams[s]
			// Nested object/array or static literal member: render only this
			// member's subtree straight into sc.valueBuf as raw JSON bytes.
			start := len(sc.valueBuf)
			prev := m.valStart
			ok := true
			for h := int(m.holeStart); h < int(m.holeEnd); h++ {
				end := binary.LittleEndian.Uint32(tpl.ends[h*4:])
				sc.valueBuf = append(sc.valueBuf, tpl.static[prev:end]...)
				prev = end
				st := streams[h]
				coord := st.shapeCoordinate(rank, ord)
				if hasVCC1 && (st.kind == compactStreamCrossDelta || st.kind == compactStreamCrossFD) {
					sc.valueBuf, ok = appendMaskHoleVCC1(sc.valueBuf, st, h, rank, ord, &sc.shapeVCCRefs[s])
				} else {
					sc.valueBuf, ok = st.appendValue(sc.valueBuf, coord)
				}
				if !ok {
					sc.rowCount = 0
					return 0, false, nil
				}
			}
			sc.valueBuf = append(sc.valueBuf, tpl.static[prev:m.valEnd]...)
			raw := sc.valueBuf[start:]
			if len(raw) == 0 {
				sc.rowCount = 0
				return 0, false, nil
			}
			if raw[0] == '"' || raw[0] == 't' || raw[0] == 'f' || raw[0] == 'n' ||
				raw[0] == '-' || (raw[0] >= '0' && raw[0] <= '9') {
				if parsed, pok := parseCompactPointRaw(raw); pok {
					sc.cols[colBase+ri] = parsed
					continue
				}
			}
			sc.cols[colBase+ri] = CompactPointValue{Kind: CompactPointRaw, Raw: raw}
		}
	}

	return nRows, true, nil
}

// countShapeOrdinals fills sc.shapes and sc.ordinals in one pass over the shape
// codes. It declines when so few rows are wanted that looking up each is
// cheaper.
func (v *CompactPrimaryStripeView) countShapeOrdinals(sc *MaskProjectScratch) bool {
	first, last := sc.ranks[0], sc.ranks[len(sc.ranks)-1]
	block := first / compactStreamRestart
	at := block * compactStreamRestart
	if (last-at)/16 > len(sc.ranks) || v.shapeWidth > 5 {
		return false
	}
	var next [32]int
	for shape := range v.shapeCount {
		next[shape] = int(binary.LittleEndian.Uint16(v.rankTable[(block*v.shapeCount+shape)*2:]))
	}
	width := uint(v.shapeWidth)
	bit := at * v.shapeWidth
	var word uint64
	var loaded uint
	for i, rank := range sc.ranks {
		if i != 0 && rank == sc.ranks[i-1] {
			sc.shapes = append(sc.shapes, sc.shapes[i-1])
			sc.ordinals = append(sc.ordinals, sc.ordinals[i-1])
			continue
		}
		for ; ; at++ {
			if loaded < width {
				var tail [8]byte
				from := v.shapeCodes[bit>>3:]
				if len(from) < 8 {
					copy(tail[:], from)
					from = tail[:]
				}
				word = binary.LittleEndian.Uint64(from) >> uint(bit&7)
				loaded = 64 - uint(bit&7)
			}
			shape := word & 31 & (1<<width - 1)
			word >>= width
			loaded -= width
			bit += v.shapeWidth
			next[shape]++
			if at == rank {
				sc.shapes = append(sc.shapes, int(shape))
				sc.ordinals = append(sc.ordinals, next[shape]-1)
				at++
				break
			}
		}
	}
	return true
}

func (sc *MaskProjectScratch) collectCandidate(
	v *CompactPrimaryStripeView,
	rank int,
	slot uint8,
	lower, upper []byte,
	lowerExclusive, hasBounds, needKeys bool,
) bool {
	if !needKeys {
		if v.IsOverflow(rank) {
			return false
		}
		sc.slots = append(sc.slots, slot)
		sc.ranks = append(sc.ranks, rank)
		return true
	}
	key, ok := v.AppendKey(sc.tmpKey[:0], rank)
	if !ok {
		return false
	}
	if hasBounds {
		if len(lower) != 0 {
			c := bytes.Compare(key, lower)
			if c < 0 || (c == 0 && lowerExclusive) {
				return true
			}
		}
		if len(upper) != 0 && bytes.Compare(key, upper) >= 0 {
			return true
		}
	}
	if v.IsOverflow(rank) {
		return false
	}
	start := uint32(len(sc.keyBuf))
	sc.keyBuf = append(sc.keyBuf, key...)
	end := uint32(len(sc.keyBuf))
	sc.keyOffsets = append(sc.keyOffsets, start)
	sc.keyEnds = append(sc.keyEnds, end)
	sc.slots = append(sc.slots, slot)
	sc.ranks = append(sc.ranks, rank)
	return true
}

func (sc *MaskProjectScratch) resolveShapeTemplate(entry *compactPrimaryShapeView, projKeys []string) int {
	tpl := &entry.template
	idx := -1
	for i := range sc.cache {
		c := &sc.cache[i]
		if c.valid && c.holes == tpl.holes &&
			bytes.Equal(c.static, tpl.static) &&
			bytes.Equal(c.ends, tpl.ends) {
			idx = i
			break
		}
	}
	if idx < 0 {
		idx = sc.cacheNext
		sc.cacheNext = (sc.cacheNext + 1) % maxMaskCachedShapes
		if !parseMaskTemplate(&sc.cache[idx], tpl) {
			sc.cache[idx].valid = false
			return -1
		}
	}
	c := &sc.cache[idx]
	subMatch := c.subValid && c.subCount == len(sc.subfields)
	if subMatch {
		for i, sf := range sc.subfields {
			if c.subSpecs[i] != sf {
				subMatch = false
				break
			}
		}
	}
	if subMatch && c.projValid && c.projCount == len(projKeys) {
		match := true
		for i, k := range projKeys {
			if c.projKeys[i] != k {
				match = false
				break
			}
		}
		if match {
			return idx
		}
	}
	maxHole := -1
	clear(c.needed[:min(c.holes, len(c.needed))])
	clear(c.subKind[:min(len(projKeys), len(c.subKind))])
	for i, pk := range projKeys {
		mi := -1
		subKey := ""
		for _, sf := range sc.subfields {
			if sf.ColIdx == i {
				subKey = sf.SubKey
				break
			}
		}
		for m := 0; m < c.memberCount; m++ {
			k := byteview.String(c.keyArena[c.members[m].keyStart:c.members[m].keyEnd])
			if k == pk {
				mi = m
				mem := &c.members[m]
				if subKey != "" && !mem.isDirect {
					sk, cv, sh := resolveTemplateSubfield(c.static, c.ends, mem, subKey)
					if sk != maskSubNone {
						c.subKind[i] = sk
						c.subConst[i] = cv
						c.subHole[i] = sh
						if sk == maskSubDirectHole {
							hi := int(sh)
							if hi < len(c.needed) {
								c.needed[hi] = 1
							}
							if hi > maxHole {
								maxHole = hi
							}
						}
						break
					}
				}
				for h := int(mem.holeStart); h < int(mem.holeEnd); h++ {
					if h < len(c.needed) {
						c.needed[h] = 1
					}
				}
				if int(mem.holeEnd)-1 > maxHole {
					maxHole = int(mem.holeEnd) - 1
				}
				break
			}
		}
		c.projMembers[i] = mi
		c.projKeys[i] = pk
	}
	c.projCount = len(projKeys)
	c.subCount = len(sc.subfields)
	copy(c.subSpecs[:], sc.subfields)
	c.subValid = true
	c.maxHole = maxHole
	c.projValid = true
	return idx
}

// resolveTemplateSubfield looks up top-level member subKey inside a nested
// JSON object template span static[m.valStart:m.valEnd) over holes
// [m.holeStart, m.holeEnd). Returns maskSubNone on any non-object, escape,
// duplicate key, or dynamic/nested value so callers fall back to raw JSON.
func resolveTemplateSubfield(static, ends []byte, m *maskProjectMember, subKey string) (uint8, CompactPointValue, uint16) {
	pos := skipMaskWS(static, int(m.valStart))
	end := int(m.valEnd)
	if pos >= end || static[pos] != '{' {
		return maskSubNone, CompactPointValue{}, 0
	}
	pos++
	h := int(m.holeStart)
	hEnd := int(m.holeEnd)
	found := false
	foundKind := maskSubNone
	var foundConst CompactPointValue
	var foundHole uint16
	for {
		pos = skipMaskWS(static, pos)
		if pos >= end {
			return maskSubNone, CompactPointValue{}, 0
		}
		if static[pos] == '}' {
			if h != hEnd {
				return maskSubNone, CompactPointValue{}, 0
			}
			after := skipMaskWS(static, pos+1)
			if after != end {
				return maskSubNone, CompactPointValue{}, 0
			}
			if !found {
				return maskSubMissing, CompactPointValue{}, 0
			}
			return foundKind, foundConst, foundHole
		}
		if h < hEnd && int(binary.LittleEndian.Uint32(ends[h*4:])) <= pos {
			return maskSubNone, CompactPointValue{}, 0
		}
		if static[pos] != '"' {
			return maskSubNone, CompactPointValue{}, 0
		}
		kStart := pos + 1
		pos++
		for pos < end {
			if h < hEnd && int(binary.LittleEndian.Uint32(ends[h*4:])) <= pos {
				return maskSubNone, CompactPointValue{}, 0
			}
			ch := static[pos]
			if ch == '\\' || ch < 0x20 {
				return maskSubNone, CompactPointValue{}, 0
			}
			if ch == '"' {
				break
			}
			pos++
		}
		if pos >= end || static[pos] != '"' {
			return maskSubNone, CompactPointValue{}, 0
		}
		keyMatch := byteview.String(static[kStart:pos]) == subKey
		pos++
		pos = skipMaskWS(static, pos)
		if pos >= end || static[pos] != ':' {
			return maskSubNone, CompactPointValue{}, 0
		}
		pos++
		vStart := pos
		vHoleStart := h
		if h < hEnd && int(binary.LittleEndian.Uint32(ends[h*4:])) == pos {
			afterWS := skipMaskWS(static, pos)
			if afterWS >= end || (static[afterWS] != ',' && static[afterWS] != '}') {
				return maskSubNone, CompactPointValue{}, 0
			}
			h++
			pos = afterWS
			if keyMatch {
				if found {
					return maskSubNone, CompactPointValue{}, 0
				}
				found = true
				foundKind = maskSubDirectHole
				foundHole = uint16(vHoleStart)
			}
		} else {
			depth := 0
			for pos < end {
				for h < hEnd && int(binary.LittleEndian.Uint32(ends[h*4:])) == pos {
					if depth == 0 {
						return maskSubNone, CompactPointValue{}, 0
					}
					h++
				}
				if h < hEnd && int(binary.LittleEndian.Uint32(ends[h*4:])) < pos {
					return maskSubNone, CompactPointValue{}, 0
				}
				ch := static[pos]
				switch ch {
				case '"':
					pos++
					for pos < end {
						if h < hEnd && int(binary.LittleEndian.Uint32(ends[h*4:])) <= pos {
							return maskSubNone, CompactPointValue{}, 0
						}
						sc := static[pos]
						if sc == '\\' {
							pos += 2
							continue
						}
						if sc == '"' {
							pos++
							break
						}
						pos++
					}
					continue
				case '{', '[':
					depth++
					pos++
					continue
				case '}', ']':
					if depth == 0 {
						goto subValDone
					}
					depth--
					pos++
					continue
				case ',':
					if depth == 0 {
						goto subValDone
					}
					pos++
					continue
				default:
					pos++
				}
			}
		subValDone:
			if depth != 0 || pos >= end {
				return maskSubNone, CompactPointValue{}, 0
			}
			if keyMatch {
				if found || h != vHoleStart {
					return maskSubNone, CompactPointValue{}, 0
				}
				valRaw := static[skipMaskWS(static, vStart):pos]
				for len(valRaw) > 0 && isMaskWS(valRaw[len(valRaw)-1]) {
					valRaw = valRaw[:len(valRaw)-1]
				}
				parsed, ok := parseCompactPointRaw(valRaw)
				if !ok {
					return maskSubNone, CompactPointValue{}, 0
				}
				found = true
				foundKind = maskSubConst
				foundConst = parsed
			}
		}
		if static[pos] == ',' {
			pos++
			continue
		}
		if static[pos] == '}' {
			if h != hEnd {
				return maskSubNone, CompactPointValue{}, 0
			}
			after := skipMaskWS(static, pos+1)
			if after != end {
				return maskSubNone, CompactPointValue{}, 0
			}
			if !found {
				return maskSubMissing, CompactPointValue{}, 0
			}
			return foundKind, foundConst, foundHole
		}
		return maskSubNone, CompactPointValue{}, 0
	}
}

func compactStreamEncodedLen(src []byte) (int, bool) {
	if len(src) < compactStreamHeader {
		return 0, false
	}
	dictCount := int(binary.LittleEndian.Uint16(src[2:]))
	dictBytes := int(binary.LittleEndian.Uint16(src[8:]))
	dataBytes := int(binary.LittleEndian.Uint16(src[10:]))
	total64 := uint64(compactStreamHeader) + uint64(2*dictCount) +
		uint64(dictBytes) + uint64(dataBytes)
	if total64 > uint64(len(src)) {
		return 0, false
	}
	return int(total64), true
}

// parseMaskTemplate parses the top-level JSON object members of a compact
// template purely from static + hole-end offsets without allocating a
// vibejson.Index. Rejects escaped keys, duplicate keys, holes inside strings
// or keys, or non-object roots.
func parseMaskTemplate(dst *maskShapeTemplate, tpl *compactPrimaryTemplateView) bool {
	dst.valid = false
	dst.projValid = false
	if tpl.holes < 0 || len(tpl.static) == 0 || len(tpl.ends) < (tpl.holes+1)*4 {
		return false
	}
	static := tpl.static
	ends := tpl.ends
	holes := tpl.holes

	pos := skipMaskWS(static, 0)
	if pos >= len(static) || static[pos] != '{' {
		return false
	}
	pos++
	h := 0
	dst.keyArena = dst.keyArena[:0]
	dst.members = dst.members[:0]

	for {
		pos = skipMaskWS(static, pos)
		if pos >= len(static) {
			return false
		}
		if static[pos] == '}' {
			if h != holes {
				return false
			}
			break
		}
		if len(dst.members) >= maxMaskProjectMembers {
			return false
		}
		// Reject holes positioned before or inside the member key.
		if h < holes && int(binary.LittleEndian.Uint32(ends[h*4:])) <= pos {
			return false
		}
		if static[pos] != '"' {
			return false
		}
		keyStart := pos + 1
		pos++
		for pos < len(static) {
			if h < holes && int(binary.LittleEndian.Uint32(ends[h*4:])) <= pos {
				return false
			}
			ch := static[pos]
			if ch == '\\' || ch < 0x20 {
				return false
			}
			if ch == '"' {
				break
			}
			pos++
		}
		if pos >= len(static) || static[pos] != '"' {
			return false
		}
		keyEnd := pos
		pos++
		pos = skipMaskWS(static, pos)
		if pos >= len(static) || static[pos] != ':' {
			return false
		}
		pos++
		// Advance hole pointer check: hole may sit immediately after ':'.
		valStart := uint32(pos)
		holeStart := h

		// Direct single-hole value: ends[h] == pos (immediately after ':').
		isDirect := false
		var valEnd uint32
		if h < holes && int(binary.LittleEndian.Uint32(ends[h*4:])) == pos {
			afterWS := skipMaskWS(static, pos)
			if afterWS < len(static) && (static[afterWS] == ',' || static[afterWS] == '}') {
				isDirect = true
				valEnd = uint32(pos)
				h++
				pos = afterWS
			} else {
				return false
			}
		} else {
			// Static literal or nested object/array value.
			depth := 0
			for pos < len(static) {
				// Holes inside nested values must be at value positions.
				for h < holes && int(binary.LittleEndian.Uint32(ends[h*4:])) == pos {
					if depth == 0 {
						return false
					}
					h++
				}
				if h < holes && int(binary.LittleEndian.Uint32(ends[h*4:])) < pos {
					return false
				}
				ch := static[pos]
				switch ch {
				case '"':
					pos++
					for pos < len(static) {
						if h < holes && int(binary.LittleEndian.Uint32(ends[h*4:])) <= pos {
							return false
						}
						sc := static[pos]
						if sc == '\\' {
							pos += 2
							continue
						}
						if sc == '"' {
							pos++
							break
						}
						pos++
					}
					continue
				case '{', '[':
					depth++
					pos++
					continue
				case '}', ']':
					if depth == 0 {
						goto memberDone
					}
					depth--
					pos++
					continue
				case ',':
					if depth == 0 {
						goto memberDone
					}
					pos++
					continue
				default:
					pos++
				}
			}
		memberDone:
			if depth != 0 || pos >= len(static) || (static[pos] != ',' && static[pos] != '}') {
				return false
			}
			endTrim := pos
			for endTrim > int(valStart) && isMaskWS(static[endTrim-1]) {
				endTrim--
			}
			if endTrim == int(valStart) && h == holeStart {
				return false
			}
			valEnd = uint32(endTrim)
		}

		// Reject duplicate top-level keys to keep member mapping exact.
		kBytes := static[keyStart:keyEnd]
		for prev := range dst.members {
			if bytes.Equal(dst.keyArena[dst.members[prev].keyStart:dst.members[prev].keyEnd], kBytes) {
				return false
			}
		}
		ks := uint32(len(dst.keyArena))
		dst.keyArena = append(dst.keyArena, kBytes...)
		ke := uint32(len(dst.keyArena))
		dst.members = append(dst.members, maskProjectMember{
			keyStart:  ks,
			keyEnd:    ke,
			valStart:  valStart,
			valEnd:    valEnd,
			holeStart: uint16(holeStart),
			holeEnd:   uint16(h),
			isDirect:  isDirect,
		})

		if static[pos] == ',' {
			pos++
			continue
		}
		if static[pos] == '}' {
			if h != holes {
				return false
			}
			break
		}
		return false
	}

	dst.static = append(dst.static[:0], static...)
	dst.ends = append(dst.ends[:0], ends...)
	dst.holes = holes
	dst.memberCount = len(dst.members)
	dst.valid = true
	return true
}

func skipMaskWS(b []byte, i int) int {
	for i < len(b) && isMaskWS(b[i]) {
		i++
	}
	return i
}

func isMaskWS(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r'
}

// packedDeltaOffset is where the block offsets of a stream of packed deltas
// start in its data, or -1 for other streams.
func (v *compactStreamView) packedDeltaOffset() int {
	if v.kind == compactStreamDeltaPack {
		return 0
	}
	if v.kind == compactStreamPrefixInt && len(v.data) >= 2 && v.data[0]&6 == 4 {
		return 2
	}
	return -1
}

// uvarintDeltaOffset is where the block offsets of a stream of uvarint deltas
// start in its data, or -1 for other streams.
func (v *compactStreamView) uvarintDeltaOffset() int {
	if v.kind == compactStreamDelta {
		return 0
	}
	if v.kind == compactStreamPrefixInt && len(v.data) >= 2 && v.data[0]&6 == 0 {
		return 2
	}
	return -1
}

func uvarintDeltaIntegerSeq(
	v *compactStreamView,
	prefix int,
	row int,
	primed bool,
	prevBlock, prevSteps int,
	prevVal int64,
	prevCursor int,
) (int64, int, int, int64, int, bool) {
	if row < 0 || row >= v.count {
		return 0, 0, 0, 0, 0, false
	}
	block := row / compactStreamRestart
	off := prefix + block*4
	if off+4 > len(v.data) {
		return 0, 0, 0, 0, 0, false
	}
	steps := row - block*compactStreamRestart
	var value int64
	var startStep, cursor int
	if primed && block == prevBlock && steps >= prevSteps {
		value = prevVal
		startStep = prevSteps
		cursor = prevCursor
	} else {
		cursor = int(binary.LittleEndian.Uint32(v.data[off:]))
		if cursor < 0 || len(v.data)-cursor < 8 {
			return 0, 0, 0, 0, 0, false
		}
		value = int64(binary.LittleEndian.Uint64(v.data[cursor:]))
		cursor += 8
		startStep = 0
	}
	for i := startStep; i < steps; i++ {
		u, n, ok := readCompactUvarint(v.data[cursor:])
		if !ok {
			return 0, 0, 0, 0, 0, false
		}
		cursor += n
		value += int64(u>>1) ^ -int64(u&1)
	}
	return value, block, steps, value, cursor, true
}

func isPlainJSONStringParts(prefix, alphabet, suffix []byte) bool {
	if len(prefix) == 0 || prefix[0] != '"' || len(suffix) == 0 || suffix[len(suffix)-1] != '"' {
		return false
	}
	for _, b := range prefix[1:] {
		if b == '\\' || b < 0x20 || b == '"' {
			return false
		}
	}
	for _, b := range alphabet {
		if b == '\\' || b < 0x20 || b == '"' {
			return false
		}
	}
	for _, b := range suffix[:len(suffix)-1] {
		if b == '\\' || b < 0x20 || b == '"' {
			return false
		}
	}
	return true
}

func (sc *MaskProjectScratch) decodeSingleShapeDirectColumn(
	shape int, st *compactStreamView, hole int, hasVCC1 bool, colBase, nRows int,
) bool {
	cols := sc.cols[colBase : colBase+nRows]
	ranks := sc.ranks[:nRows]
	ords := sc.ordinals[:nRows]
	if hasVCC1 && (st.kind == compactStreamCrossDelta || st.kind == compactStreamCrossFD) {
		refs := &sc.shapeVCCRefs[shape]
		for ri, rank := range ranks {
			val, ok := decodeMaskDirectHoleVCC1(*st, hole, rank, ords[ri], refs, &sc.valueBuf, sc.KeepRaw)
			if !ok {
				return false
			}
			cols[ri] = val
		}
		return true
	}
	switch st.kind {
	case compactStreamDeltaPack:
		primed := false
		var dpBlock, dpSteps, dpBitPos int
		var dpVal int64
		for ri, rank := range ranks {
			coord := st.shapeCoordinate(rank, ords[ri])
			var iv int64
			var ok bool
			iv, dpBlock, dpSteps, dpVal, dpBitPos, ok = packedDeltaIntegerSeq(
				st, 0, coord, primed, dpBlock, dpSteps, dpVal, dpBitPos,
			)
			if !ok {
				return false
			}
			primed = true
			cols[ri] = CompactPointValue{Kind: CompactPointInt64, IntVal: iv}
		}
		return true
	case compactStreamDelta:
		primed := false
		var uvBlock, uvSteps, uvCursor int
		var uvVal int64
		for ri, rank := range ranks {
			coord := st.shapeCoordinate(rank, ords[ri])
			var iv int64
			var ok bool
			iv, uvBlock, uvSteps, uvVal, uvCursor, ok = uvarintDeltaIntegerSeq(
				st, 0, coord, primed, uvBlock, uvSteps, uvVal, uvCursor,
			)
			if !ok {
				return false
			}
			primed = true
			cols[ri] = CompactPointValue{Kind: CompactPointInt64, IntVal: iv}
		}
		return true
	case compactStreamFOR:
		if len(st.data) < 8 {
			return false
		}
		base := int64(binary.LittleEndian.Uint64(st.data))
		width := int(st.width)
		bitsData := st.data[8:]
		if width == 0 {
			for ri := range ranks {
				cols[ri] = CompactPointValue{Kind: CompactPointInt64, IntVal: base}
			}
			return true
		}
		if width <= 56 {
			mask := (uint64(1) << uint(width)) - 1
			for ri, rank := range ranks {
				coord := st.shapeCoordinate(rank, ords[ri])
				bitPos := coord * width
				byteAt := bitPos >> 3
				var off uint64
				if byteAt+8 <= len(bitsData) {
					off = (binary.LittleEndian.Uint64(bitsData[byteAt:]) >> uint(bitPos&7)) & mask
				} else {
					off = compactReadBits(bitsData, bitPos, width)
				}
				cols[ri] = CompactPointValue{Kind: CompactPointInt64, IntVal: base + int64(off)}
			}
			return true
		}
		for ri, rank := range ranks {
			coord := st.shapeCoordinate(rank, ords[ri])
			iv := base + int64(compactReadBits(bitsData, coord*width, width))
			cols[ri] = CompactPointValue{Kind: CompactPointInt64, IntVal: iv}
		}
		return true
	case compactStreamDictionary:
		width := int(st.width)
		mask := uint64(0)
		if width > 0 {
			mask = (uint64(1) << uint(width)) - 1
		}
		dictData := st.data
		var seen uint64
		for ri, rank := range ranks {
			coord := st.shapeCoordinate(rank, ords[ri])
			var id int
			if width != 0 {
				bitPos := coord * width
				byteAt := bitPos >> 3
				if width <= 16 && byteAt+8 <= len(dictData) {
					id = int((binary.LittleEndian.Uint64(dictData[byteAt:]) >> uint(bitPos&7)) & mask)
				} else {
					id = int(compactReadBits(dictData, bitPos, width))
				}
			}
			if id >= 0 && id < 64 && seen&(uint64(1)<<uint(id)) != 0 {
				cols[ri] = sc.dictVals[id]
				continue
			}
			raw, ok := st.dictionaryEntry(id)
			if !ok {
				return false
			}
			val, ok := parseCompactPointScalar(raw, sc.KeepRaw)
			if !ok {
				return false
			}
			if val.Kind == CompactPointString || val.Kind == CompactPointRaw {
				start := len(sc.valueBuf)
				sc.valueBuf = append(sc.valueBuf, raw...)
				copied := sc.valueBuf[start:]
				val.Raw = copied
				if val.Kind == CompactPointString {
					val.Text = copied[1 : len(copied)-1]
				}
			} else {
				val.Raw = nil
			}
			if id >= 0 && id < 64 {
				sc.dictVals[id] = val
				seen |= uint64(1) << uint(id)
			}
			cols[ri] = val
		}
		return true
	case compactStreamPrefixInt:
		if first, step, ok := st.barePrefixIntegerArithmetic(); ok {
			for ri, rank := range ranks {
				coord := st.shapeCoordinate(rank, ords[ri])
				cols[ri] = CompactPointValue{Kind: CompactPointInt64, IntVal: first + int64(coord)*step}
			}
			return true
		}
		if len(st.data) >= 2 && st.dictCount == 2 {
			prefix, pOK := st.dictionaryEntry(0)
			suffix, sOK := st.dictionaryEntry(1)
			plainStr := pOK && sOK && isPlainJSONStringParts(prefix, nil, suffix)
			mode := st.data[0] & 6
			if mode == 4 || mode == 0 {
				primed := false
				var blk, stp, pos int
				var iv int64
				for ri, rank := range ranks {
					coord := st.shapeCoordinate(rank, ords[ri])
					var ok bool
					if mode == 4 {
						iv, blk, stp, iv, pos, ok = packedDeltaIntegerSeq(st, 2, coord, primed, blk, stp, iv, pos)
					} else {
						iv, blk, stp, iv, pos, ok = uvarintDeltaIntegerSeq(st, 2, coord, primed, blk, stp, iv, pos)
					}
					if !ok {
						return false
					}
					primed = true
					start := len(sc.valueBuf)
					sc.valueBuf, ok = st.appendPrefixInteger(sc.valueBuf, iv)
					if !ok {
						return false
					}
					if plainStr {
						raw := sc.valueBuf[start:]
						cols[ri] = CompactPointValue{Kind: CompactPointString, Text: raw[1 : len(raw)-1], Raw: raw}
					} else {
						val, vok := parseCompactPointScalar(sc.valueBuf[start:], sc.KeepRaw)
						if !vok {
							return false
						}
						cols[ri] = val
					}
				}
				return true
			}
		}
	case compactStreamAlphabet:
		ti := sc.shapeTplIdx[shape]
		if ti < maxMaskCachedShapes {
			plainStr := false
			if st.dictCount == 3 && len(st.dictDir) >= 4 {
				alphaEnd := int(binary.LittleEndian.Uint16(st.dictDir))
				prefEnd := int(binary.LittleEndian.Uint16(st.dictDir[2:]))
				if alphaEnd > 0 && prefEnd >= alphaEnd && prefEnd <= len(st.dictData) {
					plainStr = isPlainJSONStringParts(st.dictData[alphaEnd:prefEnd], st.dictData[:alphaEnd], st.dictData[prefEnd:])
				}
			}
			seq := &sc.seqState[ti]
			primed := false
			for ri, rank := range ranks {
				coord := st.shapeCoordinate(rank, ords[ri])
				if !primed || !seq.skipAlphabet(st, coord) {
					seq.seek(st, coord)
					primed = true
				}
				start := len(sc.valueBuf)
				out, ok := seq.appendValue(sc.valueBuf, st, coord)
				if !ok {
					return false
				}
				sc.valueBuf = out
				if plainStr {
					raw := out[start:]
					cols[ri] = CompactPointValue{Kind: CompactPointString, Text: raw[1 : len(raw)-1], Raw: raw}
				} else {
					val, vok := parseCompactPointScalar(out[start:], sc.KeepRaw)
					if !vok {
						return false
					}
					cols[ri] = val
				}
			}
			return true
		}
	}
	for ri, rank := range ranks {
		coord := st.shapeCoordinate(rank, ords[ri])
		val, ok := decodeMaskDirectHole(*st, coord, &sc.valueBuf, sc.KeepRaw)
		if !ok {
			return false
		}
		cols[ri] = val
	}
	return true
}

func packedDeltaIntegerSeq(
	v *compactStreamView,
	prefix int, // where the block offsets start in v.data
	row int,
	primed bool,
	prevBlock, prevSteps int,
	prevVal int64,
	prevBitPos int,
) (int64, int, int, int64, int, bool) {
	if row < 0 || row >= v.count {
		return 0, 0, 0, 0, 0, false
	}
	block := row / compactStreamRestart
	cursor := int(binary.LittleEndian.Uint32(v.data[prefix+block*4:]))
	steps := row - block*compactStreamRestart
	var value int64
	var startStep, bitPos int
	if primed && block == prevBlock && steps >= prevSteps {
		value = prevVal
		startStep = prevSteps
		bitPos = prevBitPos
	} else {
		value = int64(binary.LittleEndian.Uint64(v.data[cursor:]))
		startStep = 0
		bitPos = 0
	}
	if startStep == steps {
		return value, block, steps, value, bitPos, true
	}
	width := int(v.data[cursor+8])
	if width == 0 {
		return value, block, steps, value, bitPos, true
	}
	if width > 32 {
		val, ok := v.packedDeltaIntegerAt(row, prefix)
		return val, -1, 0, 0, 0, ok
	}
	packed := v.data[cursor+9:]
	mask := (uint64(1) << uint(width)) - 1
	uWidth := uint(width)
	var word uint64
	bitsLeft := 0
	for i := startStep; i < steps; i++ {
		if bitsLeft < width {
			byteOff := bitPos >> 3
			if byteOff+8 <= len(packed) {
				word = binary.LittleEndian.Uint64(packed[byteOff:]) >> uint(bitPos&7)
				bitsLeft = 64 - (bitPos & 7)
			} else {
				u := compactReadBits(packed, bitPos, width)
				value += int64(u>>1) ^ -int64(u&1)
				bitPos += width
				bitsLeft = 0
				continue
			}
		}
		u := word & mask
		value += int64(u>>1) ^ -int64(u&1)
		word >>= uWidth
		bitsLeft -= width
		bitPos += width
	}
	return value, block, steps, value, bitPos, true
}

func decodeMaskDirectHole(stream compactStreamView, coord int, valueBuf *[]byte, keepRaw bool) (CompactPointValue, bool) {
	switch stream.kind {
	case compactStreamFOR:
		if len(stream.data) < 8 {
			return CompactPointValue{}, false
		}
		base := int64(binary.LittleEndian.Uint64(stream.data))
		iv := base + int64(compactReadBits(stream.data[8:], coord*int(stream.width), int(stream.width)))
		return CompactPointValue{Kind: CompactPointInt64, IntVal: iv}, true
	case compactStreamDelta:
		if iv, ok := stream.restartInteger(coord, 0); ok {
			return CompactPointValue{Kind: CompactPointInt64, IntVal: iv}, true
		}
		return CompactPointValue{}, false
	case compactStreamDeltaPack:
		if iv, ok := packedDeltaIntegerFast(stream, coord); ok {
			return CompactPointValue{Kind: CompactPointInt64, IntVal: iv}, true
		}
		return CompactPointValue{}, false
	case compactStreamRankAffine:
		if stream.rankAffineIsNumber() {
			if iv, ok := stream.rankAffineInteger(coord); ok {
				return CompactPointValue{Kind: CompactPointInt64, IntVal: iv}, true
			}
			return CompactPointValue{}, false
		}
	case compactStreamPrefixInt:
		if first, step, ok := stream.barePrefixIntegerArithmetic(); ok {
			return CompactPointValue{Kind: CompactPointInt64, IntVal: first + int64(coord)*step}, true
		}
	}
	start := len(*valueBuf)
	out, ok := stream.appendValue(*valueBuf, coord)
	if !ok {
		return CompactPointValue{}, false
	}
	*valueBuf = out
	return parseCompactPointScalar(out[start:], keepRaw)
}

func decodeMaskDirectHoleVCC1(
	stream compactStreamView,
	hole, rank, ord int,
	vccRefs *[vccMaxRefHoles]compactStreamView,
	valueBuf *[]byte,
	keepRaw bool,
) (CompactPointValue, bool) {
	coord := stream.shapeCoordinate(rank, ord)
	if stream.kind == compactStreamCrossDelta && len(stream.data) >= vccCrossDeltaHdrBytes && stream.data[3]&vccStreamFlagDate == 0 {
		refHole := int(binary.LittleEndian.Uint16(stream.data[0:]))
		if refHole < hole && refHole < vccMaxRefHoles {
			refCoord := vccRefs[refHole].shapeCoordinate(rank, ord)
			if refVal, ok := vccRefs[refHole].vccIntAt(refCoord); ok {
				if iv, _, ok := stream.decodeCrossDeltaAt(coord, refVal); ok {
					return CompactPointValue{Kind: CompactPointInt64, IntVal: iv}, true
				}
			}
		}
		return CompactPointValue{}, false
	}
	start := len(*valueBuf)
	out, ok := appendMaskHoleVCC1(*valueBuf, stream, hole, rank, ord, vccRefs)
	if !ok {
		return CompactPointValue{}, false
	}
	*valueBuf = out
	return parseCompactPointScalar(out[start:], keepRaw)
}

func appendMaskHoleVCC1(
	dst []byte,
	stream compactStreamView,
	hole, rank, ord int,
	vccRefs *[vccMaxRefHoles]compactStreamView,
) ([]byte, bool) {
	coord := stream.shapeCoordinate(rank, ord)
	switch stream.kind {
	case compactStreamCrossDelta:
		if len(stream.data) < vccCrossDeltaHdrBytes {
			return dst, false
		}
		refHole := int(binary.LittleEndian.Uint16(stream.data[0:]))
		if refHole >= hole || refHole >= vccMaxRefHoles {
			return dst, false
		}
		refCoord := vccRefs[refHole].shapeCoordinate(rank, ord)
		refVal, ok := vccRefs[refHole].vccIntAt(refCoord)
		if !ok {
			return dst, false
		}
		return stream.appendCrossDeltaAt(dst, coord, refVal)
	case compactStreamCrossFD:
		if len(stream.data) < vccCrossFDHdrBytes {
			return dst, false
		}
		refHole := int(binary.LittleEndian.Uint16(stream.data[0:]))
		if refHole >= hole || refHole >= vccMaxRefHoles {
			return dst, false
		}
		refCoord := vccRefs[refHole].shapeCoordinate(rank, ord)
		refID, ok := vccRefs[refHole].vccDictIDAt(refCoord)
		if !ok {
			return dst, false
		}
		return stream.appendCrossFDAt(dst, coord, refID)
	default:
		return stream.appendValue(dst, coord)
	}
}
