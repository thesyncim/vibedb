package storeio

import (
	"bytes"
	"encoding/binary"
	"math/bits"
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
	// The number of the leaf's rows before each waiting row.
	waitingAt []int
	// What the waiting rows hold as JSON only.
	waitingText []byte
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
						plainStr = isPlainJSONStreamParts(st)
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
						val, ok = sc.decodeDictCached(sst, id, &dictSeen)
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
					val, ok = sc.decodeDictCached(st, id, &dictSeen)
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
