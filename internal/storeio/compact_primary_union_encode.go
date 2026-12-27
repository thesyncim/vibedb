package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"math/bits"
	"slices"
	"strconv"
)

type unionMember struct {
	keyStart, keyEnd uint32
	valStart, valEnd uint32
}

type unionKeyEntry struct {
	quoted   []byte
	unquoted []byte
}

type unionKeySpan struct {
	qStart, qEnd uint32
	uStart, uEnd uint32
}

type compactPrimaryUnionScratch struct {
	payload      []byte
	eligible     []bool
	shapeRemap   []int32
	shapeCounts  []int
	counts       []uint16
	shapeEnds    []uint16
	shapeOrder   []uint16
	shapeCodes   []byte
	members      []unionMember
	rowMemStart  []uint32
	rowMemEnd    []uint32
	keyHeap      []byte
	keySpans     []unionKeySpan
	keyBuckets   []int32
	keys         []unionKeyEntry
	unquotedHeap []byte
	order        []int
	oldToNew     []uint16
	unionRows    []int
	denseMap     []int
	rowCols      []uint16 // column id for each member in union rows
	colPop       []int
	varIndex     []int // col -> variable bit index (-1 if always present)
	always       []byte
	rawMasks     []byte
	dictMasks    []byte
	dictBuckets  []int32
	dictCodes    []byte
	dictCodeList []uint16
	denseValues  [][]byte
	colOffsets   []int
	cursor       []int
	kvCountsRaw  [][]byte
	kvKeysRaw    [][]byte
	kvValsRaw    [][]byte
	kvCountArena []byte
	kvCountEnds  []uint32
	keyBlock     []byte
}

func resetUnionBuckets(buf []int32, entries int) []int32 {
	size := 16
	target := entries*2 + 16
	for size < target {
		size <<= 1
	}
	buf = slices.Grow(buf[:0], size)[:size]
	for i := range buf {
		buf[i] = -1
	}
	return buf
}

func (u *compactPrimaryUnionScratch) lookupKey(unquoted []byte) int {
	mask := uint64(len(u.keyBuckets) - 1)
	idx := inplaceKeyHash(unquoted) & mask
	for {
		slot := u.keyBuckets[idx]
		if slot < 0 {
			return -1
		}
		ks := u.keySpans[slot]
		if bytes.Equal(u.unquotedHeap[ks.uStart:ks.uEnd], unquoted) {
			return int(slot)
		}
		idx = (idx + 1) & mask
	}
}

func (u *compactPrimaryUnionScratch) insertKey(quoted, unquoted []byte) int {
	if len(u.keySpans)*2+1 >= len(u.keyBuckets) {
		newSize := len(u.keyBuckets) * 2
		if newSize < 64 {
			newSize = 64
		}
		u.keyBuckets = resetUnionBuckets(u.keyBuckets, newSize/2)
		mask := uint64(len(u.keyBuckets) - 1)
		for i, ks := range u.keySpans {
			idx := inplaceKeyHash(u.unquotedHeap[ks.uStart:ks.uEnd]) & mask
			for u.keyBuckets[idx] >= 0 {
				idx = (idx + 1) & mask
			}
			u.keyBuckets[idx] = int32(i)
		}
	}
	mask := uint64(len(u.keyBuckets) - 1)
	idx := inplaceKeyHash(unquoted) & mask
	for {
		slot := u.keyBuckets[idx]
		if slot < 0 {
			qStart := uint32(len(u.keyHeap))
			u.keyHeap = append(u.keyHeap, quoted...)
			uStart := uint32(len(u.unquotedHeap))
			u.unquotedHeap = append(u.unquotedHeap, unquoted...)
			id := len(u.keySpans)
			u.keySpans = append(u.keySpans, unionKeySpan{
				qStart: qStart, qEnd: uint32(len(u.keyHeap)),
				uStart: uStart, uEnd: uint32(len(u.unquotedHeap)),
			})
			u.keyBuckets[idx] = int32(id)
			return id
		}
		ks := u.keySpans[slot]
		if bytes.Equal(u.unquotedHeap[ks.uStart:ks.uEnd], unquoted) {
			return int(slot)
		}
		idx = (idx + 1) & mask
	}
}

func (u *compactPrimaryUnionScratch) findOrInsertDictMask(m []byte, varMaskBytes int) uint16 {
	mask := uint64(len(u.dictBuckets) - 1)
	idx := inplaceKeyHash(m) & mask
	for {
		slot := u.dictBuckets[idx]
		if slot < 0 {
			code := len(u.dictMasks) / varMaskBytes
			u.dictMasks = append(u.dictMasks, m...)
			u.dictBuckets[idx] = int32(code)
			return uint16(code)
		}
		off := int(slot) * varMaskBytes
		if bytes.Equal(u.dictMasks[off:off+varMaskBytes], m) {
			return uint16(slot)
		}
		idx = (idx + 1) & mask
	}
}

// tryBuildUnionStripePayload attempts to merge overlapping top-level JSON
// object shapes into one sparse union shape with dense-only columns and a
// compact presence bitmask. Returns ok=true only when the resulting payload is
// strictly smaller than standardPayload.
func tryBuildUnionStripePayload(
	rowCount, shapeCount, stdShapeCount int,
	hasOverflow bool,
	builder *UnifiedPrimaryLeafBuilder,
	standardPayload []byte,
	dict *TableDict,
) ([]byte, bool, error) {
	scratch := &builder.compact
	prevDict := scratch.stream.tableDict
	scratch.stream.tableDict = dict
	defer func() { scratch.stream.tableDict = prevDict }()
	u := &scratch.union
	u.eligible = slices.Grow(u.eligible[:0], shapeCount)[:shapeCount]
	clear(u.eligible)

	eligibleRows := 0
	eligibleShapes := 0
	singletonShapes := 0
	u.shapeCounts = slices.Grow(u.shapeCounts[:0], shapeCount)[:shapeCount]
	clear(u.shapeCounts)
	shapeCounts := u.shapeCounts
	for row := range rowCount {
		if builder.rows[row].length == math.MaxInt32 {
			// Merge rows store value spans rather than whole canonical documents.
			return standardPayload, false, nil
		}
		if s := int(builder.rows[row].shape); s >= 0 && s < shapeCount {
			shapeCounts[s]++
		}
	}
	for s := range shapeCount {
		plan := &builder.shapes[s]
		// Check first row of shape to see if it's a top-level canonical JSON object.
		firstRow := plan.firstRow
		if firstRow < 0 || firstRow >= rowCount {
			continue
		}
		if _, ov := builder.overflowAt(firstRow); ov {
			continue
		}
		canonical := builder.canonicalOf(firstRow)
		if len(canonical) >= 2 && canonical[0] == '{' && canonical[len(canonical)-1] == '}' {
			u.eligible[s] = true
			eligibleShapes++
			if shapeCounts[s] == 1 {
				singletonShapes++
			}
		}
	}
	// Keep standard VCS1 for dense multi-shape leaves (zero allocs, rank-affine,
	// scalar patches, and direct projection); engage union templates when a leaf
	// has genuine shape sparsity (>= 4 singleton object shapes).
	if eligibleShapes < 2 || singletonShapes < 4 {
		return standardPayload, false, nil
	}

	// Scan all eligible rows' top-level members once.
	u.members = u.members[:0]
	u.rowMemStart = slices.Grow(u.rowMemStart[:0], rowCount)[:rowCount]
	u.rowMemEnd = slices.Grow(u.rowMemEnd[:0], rowCount)[:rowCount]
	u.unquotedHeap = u.unquotedHeap[:0]
	u.keyHeap = u.keyHeap[:0]
	u.keys = u.keys[:0]

	var keyBuf [256]byte
	for row := range rowCount {
		shape := int(builder.rows[row].shape)
		if shape < 0 || !u.eligible[shape] {
			continue
		}
		canonical := builder.canonicalOf(row)
		mStart := len(u.members)
		var ok bool
		u.members, ok = scanCanonicalObjectMembers(canonical, u.members)
		if !ok {
			u.eligible[shape] = false
			eligibleShapes--
			if eligibleShapes < 2 {
				return standardPayload, false, nil
			}
			continue
		}
		u.rowMemStart[row] = uint32(mStart)
		u.rowMemEnd[row] = uint32(len(u.members))
		eligibleRows++
	}
	if eligibleRows < 2 || eligibleShapes < 2 {
		return standardPayload, false, nil
	}
	// Recount eligibleRows in case a later row disqualified its shape.
	eligibleRows = 0
	for row := range rowCount {
		shape := int(builder.rows[row].shape)
		if shape >= 0 && u.eligible[shape] {
			eligibleRows++
		}
	}
	if eligibleRows < 2 {
		return standardPayload, false, nil
	}

	// Collect unique union keys in canonical unquoted UTF-8 order using
	// scratch-backed indices and an open-addressed hash table (zero allocs).
	u.keySpans = u.keySpans[:0]
	u.keyBuckets = resetUnionBuckets(u.keyBuckets, 32)
	for row := range rowCount {
		shape := int(builder.rows[row].shape)
		if shape < 0 || !u.eligible[shape] {
			continue
		}
		canonical := builder.canonicalOf(row)
		mStart, mEnd := u.rowMemStart[row], u.rowMemEnd[row]
		for m := mStart; m < mEnd; m++ {
			quoted := canonical[u.members[m].keyStart:u.members[m].keyEnd]
			unquoted, valid := unquoteUnionKey(quoted, keyBuf[:0])
			if !valid {
				return standardPayload, false, nil
			}
			u.insertKey(quoted, unquoted)
		}
	}
	cols := len(u.keySpans)
	if cols > compactUnionMaxCols {
		return standardPayload, false, nil
	}
	// Sort union keys by unquoted UTF-8 byte order.
	u.order = slices.Grow(u.order[:0], cols)[:cols]
	order := u.order
	for i := range cols {
		order[i] = i
	}
	keySpans := u.keySpans
	slices.SortFunc(order, func(a, b int) int {
		return bytes.Compare(
			u.unquotedHeap[keySpans[a].uStart:keySpans[a].uEnd],
			u.unquotedHeap[keySpans[b].uStart:keySpans[b].uEnd],
		)
	})
	u.oldToNew = slices.Grow(u.oldToNew[:0], cols)[:cols]
	oldToNew := u.oldToNew
	u.keys = slices.Grow(u.keys[:0], cols)[:cols]
	for newCol, oldCol := range order {
		oldToNew[oldCol] = uint16(newCol)
		ks := keySpans[oldCol]
		u.keys[newCol] = unionKeyEntry{
			quoted:   u.keyHeap[ks.qStart:ks.qEnd],
			unquoted: u.unquotedHeap[ks.uStart:ks.uEnd],
		}
	}

	// Build output shape remap: all eligible object shapes collapse into one
	// union shape at index unionOutShape.
	u.shapeRemap = slices.Grow(u.shapeRemap[:0], shapeCount)[:shapeCount]
	unionOutShape := -1
	outShapeCount := 0
	for s := range shapeCount {
		if u.eligible[s] {
			if unionOutShape < 0 {
				unionOutShape = outShapeCount
				outShapeCount++
			}
			u.shapeRemap[s] = int32(unionOutShape)
		} else {
			u.shapeRemap[s] = int32(outShapeCount)
			outShapeCount++
		}
	}

	// Assign union row ordinals and map every member to its sorted column index.
	u.rowCols = slices.Grow(u.rowCols[:0], len(u.members))[:len(u.members)]
	u.colPop = slices.Grow(u.colPop[:0], cols)[:cols]
	clear(u.colPop)
	u.unionRows = slices.Grow(u.unionRows[:0], eligibleRows)[:0]
	for row := range rowCount {
		shape := int(builder.rows[row].shape)
		if shape < 0 || !u.eligible[shape] {
			continue
		}
		u.unionRows = append(u.unionRows, row)
		canonical := builder.canonicalOf(row)
		mStart, mEnd := u.rowMemStart[row], u.rowMemEnd[row]
		prevCol := -1
		for m := mStart; m < mEnd; m++ {
			quoted := canonical[u.members[m].keyStart:u.members[m].keyEnd]
			unquoted, _ := unquoteUnionKey(quoted, keyBuf[:0])
			col := int(oldToNew[u.lookupKey(unquoted)])
			if col <= prevCol {
				// Input row was not sorted in unquoted UTF-8 order; decline.
				return standardPayload, false, nil
			}
			prevCol = col
			u.rowCols[m] = uint16(col)
			u.colPop[col]++
		}
	}
	unionRows := u.unionRows
	nUnion := len(unionRows)

	// Separate singleton columns (pop == 1) into a sparse KV bag when there
	// are enough of them to avoid per-key headers, presence bits, and 12-byte
	// stream headers (e.g. dynamic data_keys corpora).
	singletonCols := 0
	for col := range cols {
		if u.colPop[col] == 1 {
			singletonCols++
		}
	}
	hasKV := singletonCols >= unionKVThreshold
	denseCols := cols
	u.denseMap = slices.Grow(u.denseMap[:0], cols)[:cols]
	denseMap := u.denseMap
	if hasKV {
		denseCols = 0
		for col := range cols {
			if u.colPop[col] == 1 {
				denseMap[col] = -1
			} else {
				denseMap[col] = denseCols
				denseCols++
			}
		}
	} else {
		for col := range cols {
			denseMap[col] = col
		}
	}

	// Build always-present bitmap and variable-bit index map for dense columns.
	allMaskBytes := (denseCols + 7) / 8
	u.always = slices.Grow(u.always[:0], allMaskBytes)[:allMaskBytes]
	clear(u.always)
	u.varIndex = slices.Grow(u.varIndex[:0], denseCols)[:denseCols]
	varCols := 0
	for col := range cols {
		dc := denseMap[col]
		if dc < 0 {
			continue
		}
		if u.colPop[col] == nUnion {
			u.always[dc>>3] |= byte(1) << uint(dc&7)
			u.varIndex[dc] = -1
		} else {
			u.varIndex[dc] = varCols
			varCols++
		}
	}
	varMaskBytes := (varCols + 7) / 8

	// Build raw presence bitmasks and check if dictionary mode is smaller.
	maskMode := uint8(unionMaskAllPresent)
	var maskPayload []byte
	var dictCount int
	if varCols > 0 {
		rawBytes := nUnion * varMaskBytes
		u.rawMasks = slices.Grow(u.rawMasks[:0], rawBytes)[:rawBytes]
		clear(u.rawMasks)
		for ord, row := range unionRows {
			base := ord * varMaskBytes
			mStart, mEnd := u.rowMemStart[row], u.rowMemEnd[row]
			for m := mStart; m < mEnd; m++ {
				dc := denseMap[u.rowCols[m]]
				if dc < 0 {
					continue
				}
				if vIdx := u.varIndex[dc]; vIdx >= 0 {
					u.rawMasks[base+(vIdx>>3)] |= byte(1) << uint(vIdx&7)
				}
			}
		}
		maskMode = unionMaskRaw
		maskPayload = u.rawMasks
		// Try dictionary encoding for the row presence masks.
		if varMaskBytes > 0 {
			u.dictBuckets = resetUnionBuckets(u.dictBuckets, nUnion)
			u.dictMasks = u.dictMasks[:0]
			u.dictCodeList = slices.Grow(u.dictCodeList[:0], nUnion)[:nUnion]
			for ord := range nUnion {
				m := u.rawMasks[ord*varMaskBytes : (ord+1)*varMaskBytes]
				u.dictCodeList[ord] = u.findOrInsertDictMask(m, varMaskBytes)
			}
			dictCount = len(u.dictMasks) / varMaskBytes
			if dictCount >= 2 && dictCount < nUnion {
				dictWidth := bits.Len(uint(dictCount - 1))
				codeBytes := (nUnion*dictWidth + 7) / 8
				totalDict := 2 + len(u.dictMasks) + codeBytes
				if totalDict < rawBytes {
					maskMode = unionMaskDict
					u.dictCodes = slices.Grow(u.dictCodes[:0], totalDict)[:totalDict]
					clear(u.dictCodes)
					binary.LittleEndian.PutUint16(u.dictCodes, uint16(dictCount))
					copy(u.dictCodes[2:], u.dictMasks)
					codeDst := u.dictCodes[2+len(u.dictMasks):]
					for ord, code := range u.dictCodeList {
						compactPutBits(codeDst, ord*dictWidth, dictWidth, uint64(code))
					}
					maskPayload = u.dictCodes
				}
			}
		}
	}

	// Build key block for dense columns: uvarint(len(quoted)) + quoted.
	u.keyBlock = u.keyBlock[:0]
	for col := range cols {
		if denseMap[col] < 0 {
			continue
		}
		u.keyBlock = binary.AppendUvarint(u.keyBlock, uint64(len(u.keys[col].quoted)))
		u.keyBlock = append(u.keyBlock, u.keys[col].quoted...)
	}

	// Compute shapeCodes and rankTable for the remapped output shapes.
	shapeWidth := 0
	if hasOverflow {
		shapeWidth = bits.Len(uint(outShapeCount))
	} else if outShapeCount != 0 {
		shapeWidth = bits.Len(uint(outShapeCount - 1))
	}
	shapeCodeBytes := (rowCount*shapeWidth + 7) / 8
	restarts := (rowCount + compactStreamRestart - 1) / compactStreamRestart
	rankBytes := restarts * outShapeCount * 2

	u.counts = slices.Grow(u.counts[:0], outShapeCount)[:outShapeCount]
	clear(u.counts)
	u.shapeCodes = slices.Grow(u.shapeCodes[:0], shapeCodeBytes)[:shapeCodeBytes]
	clear(u.shapeCodes)
	for row := range rowCount {
		s := int(builder.rows[row].shape)
		if s < 0 {
			compactPutBits(u.shapeCodes, row*shapeWidth, shapeWidth, uint64(outShapeCount))
			continue
		}
		out := int(u.shapeRemap[s])
		compactPutBits(u.shapeCodes, row*shapeWidth, shapeWidth, uint64(out))
		u.counts[out]++
	}
	u.shapeEnds = slices.Grow(u.shapeEnds[:0], outShapeCount)[:outShapeCount]
	rowsWithShape := uint16(0)
	for s := range outShapeCount {
		rowsWithShape += u.counts[s]
		u.shapeEnds[s] = rowsWithShape
	}
	u.shapeOrder = slices.Grow(u.shapeOrder[:0], int(rowsWithShape))[:rowsWithShape]
	for s := range outShapeCount {
		if s == 0 {
			u.counts[s] = 0
		} else {
			u.counts[s] = u.shapeEnds[s-1]
		}
	}
	for row := range rowCount {
		s := int(builder.rows[row].shape)
		if s >= 0 {
			out := int(u.shapeRemap[s])
			u.shapeOrder[u.counts[out]] = uint16(row)
			u.counts[out]++
		}
	}

	// Build candidate union payload reusing standard key/slot/overflow/summary/stamp sections.
	stdHeaderSize := compactPrimaryHeaderBytes + 4*stdShapeCount
	stdKeyBytes := int(binary.LittleEndian.Uint32(standardPayload[12:]))
	stdSlotBytes := int(binary.LittleEndian.Uint32(standardPayload[28:]))
	stdShapeCodeBytes := int(binary.LittleEndian.Uint32(standardPayload[16:]))
	stdRankBytes := int(binary.LittleEndian.Uint32(standardPayload[20:]))
	stdShapeBytes := int(binary.LittleEndian.Uint32(standardPayload[24:]))
	stdSummaryCount := int(binary.LittleEndian.Uint16(standardPayload[32:]))
	stdSummaryBytes := int(binary.LittleEndian.Uint32(standardPayload[36:]))
	stdFlags := standardPayload[11]
	stdOverflowStart := stdHeaderSize + stdKeyBytes + stdSlotBytes
	stdOverflowBytes := 0
	if hasOverflow {
		bmBytes := (rowCount + 7) / 8
		bm := standardPayload[stdOverflowStart : stdOverflowStart+bmBytes]
		ovCount := 0
		for _, b := range bm {
			ovCount += bits.OnesCount8(b)
		}
		stdOverflowBytes = bmBytes + ovCount*PageRefSize
	}
	stdKeys := standardPayload[stdHeaderSize : stdHeaderSize+stdKeyBytes]
	stdSlots := standardPayload[stdHeaderSize+stdKeyBytes : stdOverflowStart]
	stdOverflow := standardPayload[stdOverflowStart : stdOverflowStart+stdOverflowBytes]
	stdSummaryStart := stdOverflowStart + stdOverflowBytes + stdShapeCodeBytes + stdRankBytes + stdShapeBytes
	stdTail := standardPayload[stdSummaryStart:] // summary + stamps

	headerBytes := compactPrimaryHeaderBytes + 4*outShapeCount
	u.payload = slices.Grow(u.payload[:0], headerBytes+len(standardPayload))[:headerBytes]
	clear(u.payload)
	payload := u.payload
	copy(payload, compactPrimaryMagic)
	binary.LittleEndian.PutUint32(payload[4:], uint32(rowCount))
	binary.LittleEndian.PutUint16(payload[8:], uint16(outShapeCount))
	payload[10] = byte(shapeWidth)
	payload[11] = (stdFlags &^ (compactPrimaryHasStructural | compactPrimaryHasTableDict)) | compactPrimaryHasUnion
	binary.LittleEndian.PutUint32(payload[12:], uint32(stdKeyBytes))
	binary.LittleEndian.PutUint32(payload[16:], uint32(shapeCodeBytes))
	binary.LittleEndian.PutUint32(payload[20:], uint32(rankBytes))
	binary.LittleEndian.PutUint32(payload[28:], uint32(stdSlotBytes))
	binary.LittleEndian.PutUint16(payload[32:], uint16(stdSummaryCount))
	binary.LittleEndian.PutUint32(payload[36:], uint32(stdSummaryBytes))

	payload = append(payload, stdKeys...)
	payload = append(payload, stdSlots...)
	payload = append(payload, stdOverflow...)
	payload = append(payload, u.shapeCodes...)

	clear(u.counts)
	for block := range restarts {
		for s := range outShapeCount {
			var enc [2]byte
			binary.LittleEndian.PutUint16(enc[:], u.counts[s])
			payload = append(payload, enc[:]...)
		}
		first := block * compactStreamRestart
		last := min(first+compactStreamRestart, rowCount)
		for row := first; row < last; row++ {
			s := int(compactReadBits(u.shapeCodes, row*shapeWidth, shapeWidth))
			if s < outShapeCount {
				u.counts[s]++
			}
		}
	}

	// Build dense-only value arrays for each union column in a single pass.
	// Store flat slices per column by counting then filling.
	shapeDataStart := len(payload)
	hasStructural := false
	hasTableDict := false
	var err error
	for out := range outShapeCount {
		if out == unionOutShape {
			entryStart := len(payload)
			var zeroHdr [compactPrimaryShapeHeader]byte
			payload = append(payload, zeroHdr[:]...)
			binary.LittleEndian.PutUint32(payload[entryStart:], uint32(nUnion))
			binary.LittleEndian.PutUint16(payload[entryStart+4:], uint16(denseCols))
			payload[entryStart+6] = compactShapeUnion
			modeByte := maskMode
			if hasKV {
				modeByte |= unionFlagHasKV
			}
			payload[entryStart+7] = modeByte

			tmplStart := len(payload)
			var kLenBuf [4]byte
			binary.LittleEndian.PutUint32(kLenBuf[:], uint32(len(u.keyBlock)))
			payload = append(payload, kLenBuf[:]...)
			payload = append(payload, u.keyBlock...)
			payload = append(payload, u.always...)
			if dict != nil {
				if tplID, ok := dict.LookupTemplate(payload[tmplStart:]); ok {
					payload = payload[:tmplStart]
					payload[entryStart+6] = compactShapeUnionDictTpl
					payload = binary.LittleEndian.AppendUint16(payload, tplID)
					hasTableDict = true
				}
			}
			payload = append(payload, maskPayload...)
			binary.LittleEndian.PutUint32(payload[entryStart+8:], uint32(len(payload)-tmplStart))

			streamsStart := len(payload)
			// Pre-index member offsets per dense column for O(totalMembers) encoding.
			u.colOffsets = slices.Grow(u.colOffsets[:0], denseCols+1)[:denseCols+1]
			colOffsets := u.colOffsets
			colOffsets[0] = 0
			for col := range cols {
				if dc := denseMap[col]; dc >= 0 {
					colOffsets[dc+1] = colOffsets[dc] + u.colPop[col]
				}
			}
			totalVals := colOffsets[denseCols]
			u.denseValues = slices.Grow(u.denseValues[:0], totalVals)[:totalVals]
			u.cursor = slices.Grow(u.cursor[:0], denseCols)[:denseCols]
			cursor := u.cursor
			copy(cursor, colOffsets[:denseCols])
			if hasKV {
				u.kvCountsRaw = slices.Grow(u.kvCountsRaw[:0], nUnion)[:nUnion]
				u.kvKeysRaw = slices.Grow(u.kvKeysRaw[:0], singletonCols)[:0]
				u.kvValsRaw = slices.Grow(u.kvValsRaw[:0], singletonCols)[:0]
				u.kvCountArena = slices.Grow(u.kvCountArena[:0], nUnion*2)[:0]
				u.kvCountEnds = slices.Grow(u.kvCountEnds[:0], nUnion)[:0]
			}
			for _, row := range unionRows {
				canonical := builder.canonicalOf(row)
				mStart, mEnd := u.rowMemStart[row], u.rowMemEnd[row]
				rowKVCnt := 0
				for m := mStart; m < mEnd; m++ {
					col := u.rowCols[m]
					val := canonical[u.members[m].valStart:u.members[m].valEnd]
					if dc := denseMap[col]; dc >= 0 {
						u.denseValues[cursor[dc]] = val
						cursor[dc]++
					} else {
						u.kvKeysRaw = append(u.kvKeysRaw, canonical[u.members[m].keyStart:u.members[m].keyEnd])
						u.kvValsRaw = append(u.kvValsRaw, val)
						rowKVCnt++
					}
				}
				if hasKV {
					u.kvCountArena = strconv.AppendInt(u.kvCountArena, int64(rowKVCnt), 10)
					u.kvCountEnds = append(u.kvCountEnds, uint32(len(u.kvCountArena)))
				}
			}
			if hasKV {
				prevEnd := uint32(0)
				for ord, end := range u.kvCountEnds {
					u.kvCountsRaw[ord] = u.kvCountArena[prevEnd:end]
					prevEnd = end
				}
			}
			for dc := range denseCols {
				vals := u.denseValues[colOffsets[dc]:colOffsets[dc+1]]
				stream := scratch.stream.encode(vals)
				hasStructural = hasStructural || stream.kind == compactStreamStructural
				hasTableDict = hasTableDict || stream.kind == compactStreamDictFSST
				payload, err = stream.appendBinary(payload)
				if err == ErrCommonPrimaryLeafFull {
					return standardPayload, false, nil
				}
				if err != nil {
					return standardPayload, false, err
				}
				if len(payload)+len(stdTail) >= len(standardPayload) {
					u.payload = payload
					return standardPayload, false, nil
				}
			}
			if hasKV {
				var kvTotalBuf [4]byte
				binary.LittleEndian.PutUint32(kvTotalBuf[:], uint32(len(u.kvKeysRaw)))
				payload = append(payload, kvTotalBuf[:]...)
				for _, kvVals := range [3][][]byte{u.kvCountsRaw, u.kvKeysRaw, u.kvValsRaw} {
					stream := scratch.stream.encode(kvVals)
					hasStructural = hasStructural || stream.kind == compactStreamStructural
					hasTableDict = hasTableDict || stream.kind == compactStreamDictFSST
					payload, err = stream.appendBinary(payload)
					if err == ErrCommonPrimaryLeafFull {
						return standardPayload, false, nil
					}
					if err != nil {
						return standardPayload, false, err
					}
				}
			}
			binary.LittleEndian.PutUint32(payload[entryStart+12:], uint32(len(payload)-streamsStart))
			binary.LittleEndian.PutUint32(payload[compactPrimaryHeaderBytes+out*4:], uint32(len(payload)-shapeDataStart))
			continue
		}
		// Copy existing non-object shape directly from shapeRemap source.
		srcShape := -1
		for s := range shapeCount {
			if !u.eligible[s] && int(u.shapeRemap[s]) == out {
				srcShape = s
				break
			}
		}
		if srcShape < 0 {
			return standardPayload, false, fmt.Errorf("%w: union remap source", ErrInvalidWrite)
		}
		shapeStart := uint16(0)
		if out != 0 {
			shapeStart = u.shapeEnds[out-1]
		}
		shapeRows := u.shapeOrder[shapeStart:u.shapeEnds[out]]
		entryStart := len(payload)
		var zeroHdr [compactPrimaryShapeHeader]byte
		payload = append(payload, zeroHdr[:]...)
		plan := &builder.shapes[srcShape]
		binary.LittleEndian.PutUint32(payload[entryStart:], uint32(len(shapeRows)))
		binary.LittleEndian.PutUint16(payload[entryStart+4:], uint16(plan.holes))
		templateStart := len(payload)
		payload = appendCompactPrimaryTemplate(payload, builder, plan)
		if dict != nil {
			if tplID, ok := dict.LookupTemplate(payload[templateStart:]); ok {
				payload = payload[:templateStart]
				payload[entryStart+6] = compactShapeDictTpl
				payload = binary.LittleEndian.AppendUint16(payload, tplID)
				hasTableDict = true
			}
		}
		binary.LittleEndian.PutUint32(payload[entryStart+8:], uint32(len(payload)-templateStart))
		streamsStart := len(payload)
		scratch.streamValues = slices.Grow(scratch.streamValues[:0], len(shapeRows))[:len(shapeRows)]
		for hole := range plan.holes {
			values := scratch.streamValues
			for ordinal, encodedRow := range shapeRows {
				rowIndex := int(encodedRow)
				r := &builder.rows[rowIndex]
				span := builder.spans[int(r.spanStart)+hole]
				canonical := builder.canonicalOf(rowIndex)
				values[ordinal] = canonical[span.Start:span.End]
			}
			stream := scratch.stream.encodeShape(values, shapeRows, rowCount)
			hasStructural = hasStructural || stream.kind == compactStreamStructural
			hasTableDict = hasTableDict || stream.kind == compactStreamDictFSST
			payload, err = stream.appendBinary(payload)
			if err == ErrCommonPrimaryLeafFull {
				return standardPayload, false, nil
			}
			if err != nil {
				return standardPayload, false, err
			}
		}
		binary.LittleEndian.PutUint32(payload[entryStart+12:], uint32(len(payload)-streamsStart))
		binary.LittleEndian.PutUint32(payload[compactPrimaryHeaderBytes+out*4:], uint32(len(payload)-shapeDataStart))
	}
	if hasStructural {
		payload[11] |= compactPrimaryHasStructural
	}
	if hasTableDict {
		payload[11] |= compactPrimaryHasTableDict
	}
	binary.LittleEndian.PutUint32(payload[24:], uint32(len(payload)-shapeDataStart))
	payload = append(payload, stdTail...)
	u.payload = payload
	if len(payload) >= len(standardPayload) {
		return standardPayload, false, nil
	}
	return payload, true, nil
}
