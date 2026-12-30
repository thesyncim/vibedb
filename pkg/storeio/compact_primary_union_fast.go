package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"slices"

	"github.com/thesyncim/vibecodec/compactprimary"
	"github.com/thesyncim/vibecodec/compactstream"
)

func (u *compactPrimaryUnionScratch) clearBulkHints() {
	u.bulkKeyBlock = u.bulkKeyBlock[:0]
	for i := range u.bulkFSSTHints {
		u.bulkFSSTHints[i] = u.bulkFSSTHints[i][:0]
	}
	clear(u.bulkSkipFSST[:])
	clear(u.bulkSkipDict[:])
}

func (u *compactPrimaryUnionScratch) copyBulkHintsFrom(src *compactPrimaryUnionScratch) {
	u.bulkKeyBlock = append(u.bulkKeyBlock[:0], src.bulkKeyBlock...)
	u.bulkSkipFSST = src.bulkSkipFSST
	u.bulkSkipDict = src.bulkSkipDict
	if len(src.bulkFSSTHints) > len(u.bulkFSSTHints) {
		u.bulkFSSTHints = slices.Grow(u.bulkFSSTHints, len(src.bulkFSSTHints)-len(u.bulkFSSTHints))[:len(src.bulkFSSTHints)]
	}
	for i := range u.bulkFSSTHints {
		if i < len(src.bulkFSSTHints) && len(src.bulkFSSTHints[i]) > 0 {
			u.bulkFSSTHints[i] = append(u.bulkFSSTHints[i][:0], src.bulkFSSTHints[i]...)
		} else {
			u.bulkFSSTHints[i] = u.bulkFSSTHints[i][:0]
		}
	}
}

func (u *compactPrimaryUnionScratch) mergeBulkHintsFrom(src *compactPrimaryUnionScratch) {
	if len(src.bulkKeyBlock) == 0 {
		return
	}
	if len(u.bulkKeyBlock) == 0 {
		u.copyBulkHintsFrom(src)
		return
	}
	if !bytes.Equal(u.bulkKeyBlock, src.bulkKeyBlock) {
		return
	}
	for w := range 4 {
		u.bulkSkipFSST[w] |= src.bulkSkipFSST[w]
		u.bulkSkipDict[w] |= src.bulkSkipDict[w]
	}
	for i, h := range src.bulkFSSTHints {
		if len(h) > 0 && (i >= len(u.bulkFSSTHints) || len(u.bulkFSSTHints[i]) == 0) {
			setFSSTHint(&u.bulkFSSTHints, i, h)
			if i < 256 {
				u.bulkSkipFSST[i>>6] &^= uint64(1) << uint(i&63)
			}
		}
	}
}

// skipCanonicalJSONValueFast advances past one canonical (whitespace-free)
// JSON value within src[:end], using vibejson's SIMD string scanner for string
// literals (both top-level and nested inside objects/arrays). Returns -1 on
// malformed input.
func skipCanonicalJSONValueFast(src []byte, pos, end int) int {
	if pos >= end {
		return -1
	}
	sub := src[:end]
	switch sub[pos] {
	case '"':
		return skipCanonicalJSONStringFast(sub, pos, end)
	case '{', '[':
		depth := 1
		pos++
		for pos < end {
			c := sub[pos]
			switch c {
			case '"':
				next := skipCanonicalJSONStringFast(sub, pos, end)
				if next < 0 {
					return -1
				}
				pos = next
				continue
			case '{', '[':
				depth++
			case '}', ']':
				depth--
				if depth == 0 {
					return pos + 1
				}
			}
			pos++
		}
		return -1
	default:
		start := pos
		for pos < end {
			c := sub[pos]
			if c == ',' || c == '}' || c == ']' {
				break
			}
			pos++
		}
		if pos == start {
			return -1
		}
		return pos
	}
}

var jsonFastStringStop = func() [256]byte {
	var t [256]byte
	for i := range 0x20 {
		t[i] = 1
	}
	t['"'] = 1
	t['\\'] = 1
	return t
}()

func skipCanonicalJSONStringFast(sub []byte, pos, end int) int {
	p := pos + 1
	for p < end {
		for p+4 <= end &&
			(jsonFastStringStop[sub[p]]|jsonFastStringStop[sub[p+1]]|
				jsonFastStringStop[sub[p+2]]|jsonFastStringStop[sub[p+3]]) == 0 {
			p += 4
		}
		for p < end && jsonFastStringStop[sub[p]] == 0 {
			p++
		}
		if p >= end {
			return -1
		}
		c := sub[p]
		if c == '"' {
			return p + 1
		}
		if c == '\\' {
			p += 2
			if p > end {
				return -1
			}
			continue
		}
		// Raw control byte (< 0x20) inside JSON string.
		return -1
	}
	return -1
}

// canDirectUnionFit reports whether records can skip full vibejson tape
// building and go straight through the fixed-key VCS1 ShapeUnion encoder.
func (b *UnifiedPrimaryLeafBuilder) canDirectUnionFit(records []CommonPrimaryLeafRecord) bool {
	bc := &b.compact
	if !bc.bulkFSSTEnabled || !bc.bulkUnionPreferred || bc.bulkUnionRecheck == 0 {
		return false
	}
	if b.merge.from != nil || b.planner == nil || !b.planner.BulkCanonical ||
		b.planner.OpaqueValues || bc.enableVCC1 || len(b.compactSummaryPointers) != 0 {
		return false
	}
	n := len(records)
	if n < 2 || n > CompactPrimaryStripeMaxRows {
		return false
	}
	for row := range n {
		r := &records[row]
		if len(r.Key) == 0 || len(r.Key) > CommonPrimaryLeafMaxKeyBytes ||
			r.Value.IsOverflow() ||
			(row != 0 && bytes.Compare(records[row-1].Key, r.Key) >= 0) {
			return false
		}
		doc := r.Value.Inline
		if len(doc) < 2 || doc[0] != '{' || doc[len(doc)-1] != '}' {
			return false
		}
	}
	return true
}

// scanFixedKeyObjects scans records assuming every row is a canonical JSON
// object sharing the exact same strictly-sorted top-level key sequence as
// records[0]. Returns ok=false on any schema variation or malformed framing so
// the caller falls back cleanly to prepareCompactPrimaryStripe.
func (u *compactPrimaryUnionScratch) scanFixedKeyObjects(records []CommonPrimaryLeafRecord) (numCols int, ok bool) {
	nRows := len(records)
	doc0 := records[0].Value.Inline
	if len(doc0) <= 2 {
		return 0, false
	}
	u.fastKeyBlock = u.fastKeyBlock[:0]
	u.fastKeyArena = u.fastKeyArena[:0]
	u.fastQuotedKeys = u.fastQuotedKeys[:0]

	var keyBuf [256]byte
	var prevUnq []byte
	var prevBuf [256]byte
	var lenBuf [10]byte

	// Collect row 0 key spans and value spans in one pass.
	type span struct{ s, e int }
	var val0Buf [64]span
	val0 := val0Buf[:0]
	pos, end := 1, len(doc0)-1
	for {
		if pos >= end || doc0[pos] != '"' {
			return 0, false
		}
		kStart := pos
		kEnd := skipCanonicalJSONStringFast(doc0[:end], pos, end)
		if kEnd < 0 || kEnd >= end || doc0[kEnd] != ':' {
			return 0, false
		}
		quoted := doc0[kStart:kEnd]
		unq, valid := compactprimary.UnquoteUnionKey(quoted, keyBuf[:0])
		if !valid {
			return 0, false
		}
		if len(val0) > 0 && bytes.Compare(prevUnq, unq) >= 0 {
			return 0, false
		}
		if len(unq) <= len(prevBuf) {
			prevUnq = prevBuf[:copy(prevBuf[:], unq)]
		} else {
			prevUnq = bytes.Clone(unq)
		}
		vStart := kEnd + 1
		vEnd := skipCanonicalJSONValueFast(doc0, vStart, end)
		if vEnd < 0 {
			return 0, false
		}
		u.fastKeyArena = append(u.fastKeyArena, quoted...)
		nLen := compactstream.PutCompactUvarint(lenBuf[:], uint64(len(quoted)))
		u.fastKeyBlock = append(u.fastKeyBlock, lenBuf[:nLen]...)
		u.fastKeyBlock = append(u.fastKeyBlock, quoted...)
		val0 = append(val0, span{s: vStart, e: vEnd})
		if len(val0) > compactUnionMaxCols {
			return 0, false
		}
		if vEnd == end {
			break
		}
		if doc0[vEnd] != ',' {
			return 0, false
		}
		pos = vEnd + 1
	}

	K := len(val0)
	if K == 0 {
		return 0, false
	}
	// Materialize fastQuotedKeys pointing into u.fastKeyArena (never aliases records[0]).
	u.fastQuotedKeys = slices.Grow(u.fastQuotedKeys[:0], K)[:K]
	// Re-walk u.fastKeyBlock to slice exact key lengths out of u.fastKeyArena.
	kbPos, kaPos := 0, 0
	for c := range K {
		kl, nLen, okU := readCompactUvarint(u.fastKeyBlock[kbPos:])
		if !okU {
			return 0, false
		}
		kbPos += nLen + int(kl)
		u.fastQuotedKeys[c] = u.fastKeyArena[kaPos : kaPos+int(kl)]
		kaPos += int(kl)
	}

	// Layout: column c occupies fastColVals[c*nRows : (c+1)*nRows].
	totalCells := K * nRows
	u.fastColVals = slices.Grow(u.fastColVals[:0], totalCells)[:totalCells]
	for c := range K {
		u.fastColVals[c*nRows] = doc0[val0[c].s:val0[c].e]
	}

	quotedKeys := u.fastQuotedKeys
	colVals := u.fastColVals
	for r := 1; r < nRows; r++ {
		doc := records[r].Value.Inline
		pos, end = 1, len(doc)-1
		for c := range K {
			qk := quotedKeys[c]
			nextColon := pos + len(qk)
			if nextColon >= end || doc[nextColon] != ':' || !bytes.Equal(doc[pos:nextColon], qk) {
				return 0, false
			}
			vStart := nextColon + 1
			vEnd := skipCanonicalJSONValueFast(doc, vStart, end)
			if vEnd < 0 {
				return 0, false
			}
			colVals[c*nRows+r] = doc[vStart:vEnd]
			if c+1 < K {
				if vEnd >= end || doc[vEnd] != ',' {
					return 0, false
				}
				pos = vEnd + 1
			} else if vEnd != end {
				return 0, false
			}
		}
	}
	return K, true
}

// buildDirectUnionStripePayload encodes records[:count] directly into a
// standard VCS1 ShapeUnion leaf payload (maskMode = UnionMaskAllPresent, no KV
// bag), reusing cross-leaf FSST symbol tables and skip masks.
func buildDirectUnionStripePayload(
	records []CommonPrimaryLeafRecord,
	count, totalRows, numCols int,
	builder *UnifiedPrimaryLeafBuilder,
	dict *TableDict,
) ([]byte, error) {
	if count < 1 || count > totalRows || count > CompactPrimaryStripeMaxRows {
		return nil, fmt.Errorf("%w: direct union count %d", ErrInvalidWrite, count)
	}
	scratch := &builder.compact
	u := &scratch.union
	prevDict := scratch.stream.tableDict
	scratch.stream.tableDict = dict
	defer func() {
		scratch.stream.tableDict = prevDict
		scratch.stream.fsstHintBody = nil
		scratch.stream.skipFSST = false
		scratch.stream.skipHighCardDict = false
	}()

	// Sync bulk union column hints with the exact serialized key block.
	if !bytes.Equal(u.bulkKeyBlock, u.fastKeyBlock) {
		u.bulkKeyBlock = append(u.bulkKeyBlock[:0], u.fastKeyBlock...)
		for i := range u.bulkFSSTHints {
			u.bulkFSSTHints[i] = u.bulkFSSTHints[i][:0]
		}
		clear(u.bulkSkipFSST[:])
		clear(u.bulkSkipDict[:])
	}

	const outShapeCount = 1
	const shapeWidth = 0
	const shapeCodeBytes = 0
	restarts := (count + compactStreamRestart - 1) / compactStreamRestart
	rankBytes := restarts * outShapeCount * 2

	scratch.streamValues = slices.Grow(scratch.streamValues[:0], count)[:count]
	keys := scratch.streamValues
	for row := range count {
		keys[row] = records[row].Key
	}

	headerBytes := compactPrimaryHeaderBytes + 4*outShapeCount
	u.payload = slices.Grow(u.payload[:0], headerBytes)[:headerBytes]
	clear(u.payload)
	payload := u.payload
	copy(payload, compactPrimaryMagic)
	binary.LittleEndian.PutUint32(payload[4:], uint32(count))
	binary.LittleEndian.PutUint16(payload[8:], outShapeCount)
	payload[10] = shapeWidth
	flags := byte(compactPrimaryHasUnion)

	keyStart := len(payload)
	keyEncoding := scratch.stream.encodeKeys(keys)
	var err error
	if payload, err = keyEncoding.appendBinary(payload); err != nil {
		u.payload = payload
		return nil, err
	}
	binary.LittleEndian.PutUint32(payload[12:], uint32(len(payload)-keyStart))

	slotStart := len(payload)
	if count <= CommonPrimaryLeafWideSlots {
		writeSlots := false
		for row := range count {
			if records[row].Slot != 0 {
				for r := range count {
					if records[r].Slot != uint8(r) {
						writeSlots = true
						break
					}
				}
				break
			}
		}
		if writeSlots {
			var used [4]uint64
			for row := range count {
				slot := records[row].Slot
				bit := uint64(1) << uint(slot&63)
				if used[slot>>6]&bit != 0 {
					u.payload = payload
					return nil, fmt.Errorf("%w: compact stripe duplicate slot", ErrInvalidWrite)
				}
				used[slot>>6] |= bit
				payload = append(payload, slot)
			}
		}
	}
	binary.LittleEndian.PutUint32(payload[16:], shapeCodeBytes)
	binary.LittleEndian.PutUint32(payload[20:], uint32(rankBytes))
	binary.LittleEndian.PutUint32(payload[28:], uint32(len(payload)-slotStart))
	var singleCount [1]uint16
	singleCount[0] = uint16(count)
	payload = appendShapeRankTable(payload, singleCount[:], nil, count, outShapeCount, shapeWidth, restarts)

	shapeDataStart := len(payload)
	entryStart := len(payload)
	payload = appendZeroBytes(payload, compactPrimaryShapeHeader)
	binary.LittleEndian.PutUint32(payload[entryStart:], uint32(count))
	binary.LittleEndian.PutUint16(payload[entryStart+4:], uint16(numCols))
	payload[entryStart+6] = compactShapeUnion
	payload[entryStart+7] = unionMaskAllPresent

	allMaskBytes := (numCols + 7) / 8
	u.fastAlways = slices.Grow(u.fastAlways[:0], allMaskBytes)[:allMaskBytes]
	clear(u.fastAlways)
	for c := range numCols {
		u.fastAlways[c>>3] |= byte(1) << uint(c&7)
	}

	hasStructural := false
	hasTableDict := false
	tmplStart := len(payload)
	payload = binary.LittleEndian.AppendUint32(payload, uint32(len(u.fastKeyBlock)))
	payload = append(payload, u.fastKeyBlock...)
	payload = append(payload, u.fastAlways...)
	payload = maybeCompactDictTemplate(payload, entryStart, tmplStart, compactShapeUnionDictTpl, dict, &hasTableDict)
	binary.LittleEndian.PutUint32(payload[entryStart+8:], uint32(len(payload)-tmplStart))

	const maxPayload = CommonPrimaryLeafMaxExtentBytes - PageHeaderSize - PageTrailerSize
	var colKind [compactUnionMaxCols]byte
	var colFSST [compactUnionMaxCols][]byte
	streamsStart := len(payload)
	for c := range numCols {
		vals := u.fastColVals[c*totalRows : c*totalRows+count]
		scratch.stream.fsstHintBody = nil
		scratch.stream.skipFSST = false
		scratch.stream.skipHighCardDict = false
		if c < len(u.bulkFSSTHints) && len(u.bulkFSSTHints[c]) > 0 {
			scratch.stream.fsstHintBody = u.bulkFSSTHints[c]
		} else if c < 256 && u.bulkSkipFSST[c>>6]&(uint64(1)<<uint(c&63)) != 0 {
			scratch.stream.skipFSST = true
		}
		if c < 256 && u.bulkSkipDict[c>>6]&(uint64(1)<<uint(c&63)) != 0 {
			scratch.stream.skipHighCardDict = true
		}
		stream := scratch.stream.encode(vals)
		scratch.stream.fsstHintBody = nil
		scratch.stream.skipFSST = false
		scratch.stream.skipHighCardDict = false
		if c < compactUnionMaxCols {
			colKind[c] = stream.kind
			if stream.kind == compactStreamStructural && len(stream.data) >= structuralHdrLen && StructuralKind(stream.data[3]) == StructuralFSST {
				if hdr, ok := fsstSerializedHeader(stream.data); ok {
					colFSST[c] = hdr
				}
			}
		}
		hasStructural = hasStructural || stream.kind == compactStreamStructural
		hasTableDict = hasTableDict || stream.kind == compactStreamDictFSST
		payload, err = stream.appendBinary(payload)
		if err != nil {
			u.payload = payload
			return nil, err
		}
		if len(payload) > maxPayload {
			u.payload = payload
			return nil, ErrCommonPrimaryLeafFull
		}
	}
	binary.LittleEndian.PutUint32(payload[entryStart+12:], uint32(len(payload)-streamsStart))
	binary.LittleEndian.PutUint32(payload[compactPrimaryHeaderBytes:], uint32(len(payload)-shapeDataStart))
	binary.LittleEndian.PutUint32(payload[24:], uint32(len(payload)-shapeDataStart))
	// summaryCount = 0, summaryBytes = 0 (already zeroed).
	if stampedPrimaryRecords(records[:count]) {
		stampScratch := &scratch.stamp
		stampScratch.stamps = slices.Grow(stampScratch.stamps[:0], count)
		for row := range count {
			stamp := records[row].Stamp()
			if stamp.IsZero() {
				u.payload = payload
				return nil, fmt.Errorf("%w: compact stripe mixes stamped and unstamped rows", ErrInvalidWrite)
			}
			stampScratch.stamps = append(stampScratch.stamps, stamp)
		}
		payload, stampScratch.entries, err = appendCompactPrimaryStampSection(payload, stampScratch.stamps, stampScratch.entries)
		if err != nil {
			u.payload = payload
			return nil, err
		}
		flags |= compactPrimaryHasStamps
	}
	if hasStructural {
		flags |= compactPrimaryHasStructural
	}
	if hasTableDict {
		flags |= compactPrimaryHasTableDict
	}
	payload[11] = flags
	u.payload = payload
	if len(payload) > maxPayload {
		return nil, ErrCommonPrimaryLeafFull
	}
	if count >= 32 {
		limit := min(numCols, 256, compactUnionMaxCols)
		for c := range limit {
			k := colKind[c]
			if k == compactStreamStructural && len(colFSST[c]) > 0 {
				setFSSTHint(&u.bulkFSSTHints, c, colFSST[c])
				u.bulkSkipFSST[c>>6] &^= uint64(1) << uint(c&63)
			} else if k != compactStreamStructural {
				u.bulkSkipFSST[c>>6] |= uint64(1) << uint(c&63)
			}
			if k == compactStreamFront || k == compactStreamAlphabet || k == compactStreamStructural {
				u.bulkSkipDict[c>>6] |= uint64(1) << uint(c&63)
			}
		}
	}
	return payload, nil
}
