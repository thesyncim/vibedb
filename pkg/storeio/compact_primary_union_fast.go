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
	u.bulkSkipFSST, u.bulkSkipDict = src.bulkSkipFSST, src.bulkSkipDict
	if len(src.bulkFSSTHints) > len(u.bulkFSSTHints) {
		u.bulkFSSTHints = slices.Grow(u.bulkFSSTHints, len(src.bulkFSSTHints)-len(u.bulkFSSTHints))[:len(src.bulkFSSTHints)]
	}
	for i := range u.bulkFSSTHints {
		u.bulkFSSTHints[i] = u.bulkFSSTHints[i][:0]
		if i < len(src.bulkFSSTHints) && len(src.bulkFSSTHints[i]) > 0 {
			u.bulkFSSTHints[i] = append(u.bulkFSSTHints[i], src.bulkFSSTHints[i]...)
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

func skipCanonicalJSONValueFast(src []byte, pos, end int) int {
	if pos >= end {
		return -1
	}
	sub := src[:end]
	switch sub[pos] {
	case '"':
		return skipCanonicalJSONStringFast(sub, pos, end)
	case '{', '[':
		for depth, p := 1, pos+1; p < end; p++ {
			switch sub[p] {
			case '"':
				if p = skipCanonicalJSONStringFast(sub, p, end) - 1; p < 0 {
					return -1
				}
			case '{', '[':
				depth++
			case '}', ']':
				if depth--; depth == 0 {
					return p + 1
				}
			}
		}
		return -1
	default:
		start := pos
		for pos < end && sub[pos] != ',' && sub[pos] != '}' && sub[pos] != ']' {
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
	t['"'], t['\\'] = 1, 1
	return t
}()

func skipCanonicalJSONStringFast(sub []byte, pos, end int) int {
	for p := pos + 1; p < end; {
		for p+4 <= end && (jsonFastStringStop[sub[p]]|jsonFastStringStop[sub[p+1]]|jsonFastStringStop[sub[p+2]]|jsonFastStringStop[sub[p+3]]) == 0 {
			p += 4
		}
		for p < end && jsonFastStringStop[sub[p]] == 0 {
			p++
		}
		if p >= end {
			return -1
		}
		if sub[p] == '"' {
			return p + 1
		}
		if sub[p] != '\\' || p+2 > end {
			return -1
		}
		p += 2
	}
	return -1
}

func (b *UnifiedPrimaryLeafBuilder) canDirectUnionFit(records []CommonPrimaryLeafRecord) bool {
	bc := &b.compact
	if !bc.bulkFSSTEnabled || !bc.bulkUnionPreferred || bc.bulkUnionRecheck == 0 ||
		b.merge.from != nil || b.planner == nil || !b.planner.BulkCanonical ||
		b.planner.OpaqueValues || bc.enableVCC1 || len(b.compactSummaryPointers) != 0 ||
		len(records) < 2 || len(records) > CompactPrimaryStripeMaxRows {
		return false
	}
	for row := range records {
		r := &records[row]
		doc := r.Value.Inline
		if len(r.Key) == 0 || len(r.Key) > CommonPrimaryLeafMaxKeyBytes || r.Value.IsOverflow() ||
			(row != 0 && bytes.Compare(records[row-1].Key, r.Key) >= 0) ||
			len(doc) < 2 || doc[0] != '{' || doc[len(doc)-1] != '}' {
			return false
		}
	}
	return true
}

func (u *compactPrimaryUnionScratch) scanFixedKeyObjects(records []CommonPrimaryLeafRecord) (int, bool) {
	nRows, doc0 := len(records), records[0].Value.Inline
	if len(doc0) <= 2 {
		return 0, false
	}
	u.fastKeyBlock, u.fastKeyArena, u.fastQuotedKeys = u.fastKeyBlock[:0], u.fastKeyArena[:0], u.fastQuotedKeys[:0]
	var keyBuf, prevBuf [256]byte
	var prevUnq []byte
	var lenBuf [10]byte
	type span struct{ s, e, ks, ke int }
	var val0Buf [64]span
	val0 := val0Buf[:0]
	for pos, end := 1, len(doc0)-1; ; {
		if pos >= end || doc0[pos] != '"' {
			return 0, false
		}
		kEnd := skipCanonicalJSONStringFast(doc0[:end], pos, end)
		if kEnd < 0 || kEnd >= end || doc0[kEnd] != ':' {
			return 0, false
		}
		quoted := doc0[pos:kEnd]
		unq, valid := compactprimary.UnquoteUnionKey(quoted, keyBuf[:0])
		if !valid || (len(val0) > 0 && bytes.Compare(prevUnq, unq) >= 0) {
			return 0, false
		}
		if len(unq) <= len(prevBuf) {
			prevUnq = prevBuf[:copy(prevBuf[:], unq)]
		} else {
			prevUnq = bytes.Clone(unq)
		}
		vEnd := skipCanonicalJSONValueFast(doc0, kEnd+1, end)
		if vEnd < 0 || len(val0) >= compactUnionMaxCols {
			return 0, false
		}
		ks := len(u.fastKeyArena)
		u.fastKeyArena = append(u.fastKeyArena, quoted...)
		nLen := compactstream.PutCompactUvarint(lenBuf[:], uint64(len(quoted)))
		u.fastKeyBlock = append(u.fastKeyBlock, lenBuf[:nLen]...)
		u.fastKeyBlock = append(u.fastKeyBlock, quoted...)
		val0 = append(val0, span{kEnd + 1, vEnd, ks, len(u.fastKeyArena)})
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
	u.fastQuotedKeys = slices.Grow(u.fastQuotedKeys[:0], K)[:K]
	u.fastColVals = slices.Grow(u.fastColVals[:0], K*nRows)[:K*nRows]
	for c := range K {
		u.fastQuotedKeys[c] = u.fastKeyArena[val0[c].ks:val0[c].ke]
		u.fastColVals[c*nRows] = doc0[val0[c].s:val0[c].e]
	}
	quotedKeys, colVals := u.fastQuotedKeys, u.fastColVals
	for r := 1; r < nRows; r++ {
		doc := records[r].Value.Inline
		pos, end := 1, len(doc)-1
		for c := range K {
			qk := quotedKeys[c]
			colon := pos + len(qk)
			if colon >= end || doc[colon] != ':' || !bytes.Equal(doc[pos:colon], qk) {
				return 0, false
			}
			vEnd := skipCanonicalJSONValueFast(doc, colon+1, end)
			if vEnd < 0 {
				return 0, false
			}
			colVals[c*nRows+r] = doc[colon+1 : vEnd]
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
	u, st := &scratch.union, &scratch.stream
	prevDict := st.tableDict
	st.tableDict = dict
	resetHints := func() { st.fsstHintBody, st.skipFSST, st.skipHighCardDict = nil, false, false }
	defer func() { st.tableDict = prevDict; resetHints() }()

	if !bytes.Equal(u.bulkKeyBlock, u.fastKeyBlock) {
		u.clearBulkHints()
		u.bulkKeyBlock = append(u.bulkKeyBlock, u.fastKeyBlock...)
	}
	const outShapeCount, shapeWidth = 1, 0
	restarts := (count + compactStreamRestart - 1) / compactStreamRestart
	scratch.streamValues = slices.Grow(scratch.streamValues[:0], count)[:count]
	for row := range count {
		scratch.streamValues[row] = records[row].Key
	}
	payload := initCompactPrimaryHeader(u.payload, count, outShapeCount, shapeWidth)
	flags := byte(compactPrimaryHasUnion)
	keyStart := len(payload)
	var err error
	if payload, err = st.encodeKeys(scratch.streamValues).appendBinary(payload); err != nil {
		u.payload = payload
		return nil, err
	}
	slotStart := len(payload)
	var slotsOK bool
	if payload, slotsOK = appendCompactPrimarySlots(payload, count, func(r int) uint8 { return records[r].Slot }); !slotsOK {
		u.payload = payload
		return nil, fmt.Errorf("%w: compact stripe duplicate slot", ErrInvalidWrite)
	}
	binary.LittleEndian.PutUint32(payload[12:], uint32(slotStart-keyStart))
	binary.LittleEndian.PutUint32(payload[20:], uint32(restarts*2))
	binary.LittleEndian.PutUint32(payload[28:], uint32(len(payload)-slotStart))
	singleCount := [1]uint16{uint16(count)}
	payload = appendShapeRankTable(payload, singleCount[:], nil, count, outShapeCount, shapeWidth, restarts)

	shapeDataStart := len(payload)
	payload = appendZeroBytes(payload, compactPrimaryShapeHeader)
	binary.LittleEndian.PutUint32(payload[shapeDataStart:], uint32(count))
	binary.LittleEndian.PutUint16(payload[shapeDataStart+4:], uint16(numCols))
	payload[shapeDataStart+6], payload[shapeDataStart+7] = compactShapeUnion, unionMaskAllPresent

	allMaskBytes := (numCols + 7) / 8
	u.fastAlways = slices.Grow(u.fastAlways[:0], allMaskBytes)[:allMaskBytes]
	fullBytes := numCols >> 3
	for i := range fullBytes {
		u.fastAlways[i] = 0xff
	}
	if rem := numCols & 7; rem != 0 {
		u.fastAlways[fullBytes] = byte((1 << uint(rem)) - 1)
	}
	hasStructural, hasTableDict := false, false
	tmplStart := len(payload)
	payload = binary.LittleEndian.AppendUint32(payload, uint32(len(u.fastKeyBlock)))
	payload = append(append(payload, u.fastKeyBlock...), u.fastAlways...)
	payload = maybeCompactDictTemplate(payload, shapeDataStart, tmplStart, compactShapeUnionDictTpl, dict, &hasTableDict)
	binary.LittleEndian.PutUint32(payload[shapeDataStart+8:], uint32(len(payload)-tmplStart))

	const maxPayload = CommonPrimaryLeafMaxExtentBytes - PageHeaderSize - PageTrailerSize
	var colKind [compactUnionMaxCols]byte
	var colFSST [compactUnionMaxCols][]byte
	streamsStart := len(payload)
	for c := range numCols {
		resetHints()
		if c < len(u.bulkFSSTHints) && len(u.bulkFSSTHints[c]) > 0 {
			st.fsstHintBody = u.bulkFSSTHints[c]
		} else if c < 256 && u.bulkSkipFSST[c>>6]&(uint64(1)<<uint(c&63)) != 0 {
			st.skipFSST = true
		}
		if c < 256 && u.bulkSkipDict[c>>6]&(uint64(1)<<uint(c&63)) != 0 {
			st.skipHighCardDict = true
		}
		stream := st.encode(u.fastColVals[c*totalRows : c*totalRows+count])
		resetHints()
		if c < compactUnionMaxCols {
			colKind[c] = stream.kind
			if stream.kind == compactStreamStructural && len(stream.data) >= structuralHdrLen && StructuralKind(stream.data[3]) == StructuralFSST {
				if hdr, ok := fsstSerializedHeader(stream.data); ok {
					colFSST[c] = hdr
				}
			}
		}
		var streamOK bool
		if payload, streamOK, err = appendEncodedUnionStream(payload, stream, &hasStructural, &hasTableDict); err != nil {
			u.payload = payload
			return nil, err
		} else if !streamOK || len(payload) > maxPayload {
			u.payload = payload
			return nil, ErrCommonPrimaryLeafFull
		}
	}
	shapeBytes := uint32(len(payload) - shapeDataStart)
	binary.LittleEndian.PutUint32(payload[shapeDataStart+12:], uint32(len(payload)-streamsStart))
	binary.LittleEndian.PutUint32(payload[compactPrimaryHeaderBytes:], shapeBytes)
	binary.LittleEndian.PutUint32(payload[24:], shapeBytes)
	if stampedPrimaryRecords(records[:count]) {
		ss := &scratch.stamp
		ss.stamps = slices.Grow(ss.stamps[:0], count)
		for row := range count {
			stamp := records[row].Stamp()
			if stamp.IsZero() {
				u.payload = payload
				return nil, fmt.Errorf("%w: compact stripe mixes stamped and unstamped rows", ErrInvalidWrite)
			}
			ss.stamps = append(ss.stamps, stamp)
		}
		if payload, ss.entries, err = appendCompactPrimaryStampSection(payload, ss.stamps, ss.entries); err != nil {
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
		for c := range min(numCols, 256, compactUnionMaxCols) {
			bit := uint64(1) << uint(c&63)
			if k := colKind[c]; k == compactStreamStructural && len(colFSST[c]) > 0 {
				setFSSTHint(&u.bulkFSSTHints, c, colFSST[c])
				u.bulkSkipFSST[c>>6] &^= bit
			} else if k != compactStreamStructural {
				u.bulkSkipFSST[c>>6] |= bit
			}
			if k := colKind[c]; k == compactStreamFront || k == compactStreamAlphabet || k == compactStreamStructural {
				u.bulkSkipDict[c>>6] |= bit
			}
		}
	}
	return payload, nil
}
