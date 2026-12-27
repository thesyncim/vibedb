package replication

import (
	"encoding/binary"
	"errors"
	"math"
	"slices"
)

// EncodeVCR1MutationsInto encodes an eligible multi-row mutation batch directly
// as a VCR1 columnar delta-encoded frame (magic "VCR1", CRC32C-checked).
// Returns ok=false for single-row, empty, aux-carrying, or unsupported-kind
// batches so callers can fall back to EncodeInto (RMB1). Zero allocs warm.
func (e *CompactBatchEncoder) EncodeVCR1MutationsInto(dst []byte, muts []Mutation) ([]byte, bool, error) {
	n := len(muts)
	if n > compactRowLimit(e.MaxRows) || uint64(n) > math.MaxUint32 {
		return dst, false, ErrCompactBatchCorrupt
	}
	for i := range muts {
		if !validCompactMutation(&muts[i]) {
			return dst, false, ErrCompactBatchCorrupt
		}
		if hasCompactAux(&muts[i]) {
			return dst, false, nil
		}
	}
	vcrFrame, ok := e.tryEncodeVCR1(muts)
	if !ok {
		return dst, false, nil
	}
	return append(dst, vcrFrame...), true, nil
}

func mutationKindToVCROp(kind MutationKind) (VCROp, bool) {
	switch kind {
	case MutationPut:
		return VCROpInsert, true
	case MutationPutAbsent:
		return VCROpUpdate, true
	case MutationDelete:
		return VCROpDelete, true
	default:
		return 0, false
	}
}

func vcrOpToMutationKind(op VCROp) (MutationKind, bool) {
	switch op {
	case VCROpInsert:
		return MutationPut, true
	case VCROpUpdate:
		return MutationPutAbsent, true
	case VCROpDelete:
		return MutationDelete, true
	default:
		return 0, false
	}
}

func (e *CompactBatchEncoder) tryEncodeVCR1(muts []Mutation) ([]byte, bool) {
	n := len(muts)
	if n < 2 || uint64(n) > uint64(vcrMaxRows) {
		return nil, false
	}
	for i := range muts {
		if _, ok := mutationKindToVCROp(muts[i].Kind); !ok {
			return nil, false
		}
	}

	// Detect shared prefix + fixed/decimal uint suffix across all keys.
	var keyPrefix []byte
	var keyPad uint8
	keyPrefixOK := len(muts[0].Key) > 0
	if keyPrefixOK {
		k0 := muts[0].Key
		split := len(k0)
		for split > 0 && k0[split-1] >= '0' && k0[split-1] <= '9' {
			split--
		}
		if split == len(k0) || split == 0 {
			keyPrefixOK = false
		} else {
			keyPrefix = k0[:split]
			keyPad = uint8(len(k0) - split)
			e.keyNums = resizeScratch(e.keyNums, n)
			if v, ok := parseKeySuffixUint(k0[split:], keyPad); !ok {
				keyPrefixOK = false
			} else {
				e.keyNums[0] = v
			}
		}
	}
	if keyPrefixOK {
		pLen := len(keyPrefix)
		for i := 1; i < n; i++ {
			ki := muts[i].Key
			if len(ki) <= pLen || !equalBytesInline(ki[:pLen], keyPrefix) {
				keyPrefixOK = false
				break
			}
			v, ok := parseKeySuffixUint(ki[pLen:], keyPad)
			if !ok {
				keyPrefixOK = false
				break
			}
			e.keyNums[i] = v
		}
	}

	// Try transposing homogeneous flat JSON object values into typed VCR1 columns.
	jsonOK := false
	numFields := 0
	firstValIdx := -1
	e.vcrRowHasVal = slices.Grow(e.vcrRowHasVal[:0], n)[:n]
	for i := range muts {
		hasV := len(muts[i].Value) > 0
		e.vcrRowHasVal[i] = hasV
		if hasV && firstValIdx < 0 {
			firstValIdx = i
		}
	}
	if firstValIdx >= 0 {
		e.vcrSegBuf = e.vcrSegBuf[:0]
		e.vcrSegSpans = e.vcrSegSpans[:0]
		e.vcrFieldSpans = e.vcrFieldSpans[:0]
		var ok bool
		e.vcrSegBuf, e.vcrSegSpans, e.vcrFieldSpans, ok = extractVCRJSONFirstRow(
			muts[firstValIdx].Value, e.vcrSegBuf, e.vcrSegSpans, e.vcrFieldSpans,
		)
		if ok {
			numFields = len(e.vcrFieldSpans)
			e.vcrRowSpans = slices.Grow(e.vcrRowSpans[:0], n*numFields)[:n*numFields]
			e.vcrFieldIsInt = slices.Grow(e.vcrFieldIsInt[:0], numFields)[:numFields]
			for f := range numFields {
				sp := e.vcrFieldSpans[f]
				tok := muts[firstValIdx].Value[sp.off : sp.off+sp.len]
				e.vcrRowSpans[firstValIdx*numFields+f] = sp
				_, isInt := parseCanonicalIntStrict(tok)
				e.vcrFieldIsInt[f] = isInt
			}
			jsonOK = true
			for i := firstValIdx + 1; i < n; i++ {
				if !e.vcrRowHasVal[i] {
					continue
				}
				rowSpans := e.vcrRowSpans[i*numFields : (i+1)*numFields]
				if !matchVCRJSONRow(muts[i].Value, e.vcrSegBuf, e.vcrSegSpans, rowSpans) {
					jsonOK = false
					break
				}
				for f := range numFields {
					if !e.vcrFieldIsInt[f] {
						continue
					}
					sp := rowSpans[f]
					tok := muts[i].Value[sp.off : sp.off+sp.len]
					if _, isInt := parseCanonicalIntStrict(tok); !isInt {
						e.vcrFieldIsInt[f] = false
					}
				}
			}
		}
	}

	// Pack static JSON literal segments once if using JSON columnar mode.
	var tag uint64 = vcrBatchMagicTag
	if keyPrefixOK {
		tag |= vcrBatchKeyModeBit | uint64(keyPad)
	}
	if jsonOK {
		tag |= vcrBatchValModeBit
		segCount := len(e.vcrSegSpans)
		if len(e.vcrSegBuf) > rmbMaxStaticLen || segCount > vcrMaxJSONFields+1 {
			jsonOK = false
			tag &^= vcrBatchValModeBit
		} else {
			e.vcrPackedSegs = e.vcrPackedSegs[:0]
			e.vcrPackedSegs = binary.LittleEndian.AppendUint16(e.vcrPackedSegs, uint16(segCount))
			for _, sp := range e.vcrSegSpans {
				if sp.len > math.MaxUint16 {
					jsonOK = false
					tag &^= vcrBatchValModeBit
					break
				}
				e.vcrPackedSegs = binary.LittleEndian.AppendUint16(e.vcrPackedSegs, uint16(sp.len))
				e.vcrPackedSegs = append(e.vcrPackedSegs, e.vcrSegBuf[sp.off:sp.off+sp.len]...)
			}
		}
	}

	// Populate reusable VCRBatchView.
	if jsonOK {
		e.vcrSchema = slices.Grow(e.vcrSchema[:0], 2+numFields)[:2+numFields]
		e.vcrSchema[0] = VCRColumnSchema{Kind: VCRColString} // key or key prefix
		e.vcrSchema[1] = VCRColumnSchema{Kind: VCRColString} // packed JSON skeleton
		for f := range numFields {
			if e.vcrFieldIsInt[f] {
				e.vcrSchema[2+f] = VCRColumnSchema{Kind: VCRColInt64}
			} else {
				e.vcrSchema[2+f] = VCRColumnSchema{Kind: VCRColString}
			}
		}
	} else {
		e.vcrSchema = slices.Grow(e.vcrSchema[:0], 2)[:2]
		e.vcrSchema[0] = VCRColumnSchema{Kind: VCRColString} // key or key prefix
		e.vcrSchema[1] = VCRColumnSchema{Kind: VCRColString} // raw value bytes
	}

	batch := &e.vcrBatch
	batch.Reset(n, e.vcrSchema)
	for i := range n {
		op, _ := mutationKindToVCROp(muts[i].Kind)
		batch.Ops[i] = op
		batch.LSNs[i] = tag
		if keyPrefixOK {
			batch.PKs[i] = uint64(e.keyNums[i])
			batch.Columns[0].Strs[i] = keyPrefix
		} else {
			batch.PKs[i] = uint64(i)
			batch.Columns[0].Strs[i] = muts[i].Key
		}
		if jsonOK {
			batch.Columns[1].Strs[i] = e.vcrPackedSegs
			if !e.vcrRowHasVal[i] {
				for f := range numFields {
					cv := &batch.Columns[2+f]
					cv.HasNulls = true
					cv.SetNull(i, true)
				}
				continue
			}
			val := muts[i].Value
			rowSpans := e.vcrRowSpans[i*numFields : (i+1)*numFields]
			for f := range numFields {
				sp := rowSpans[f]
				tok := val[sp.off : sp.off+sp.len]
				if e.vcrFieldIsInt[f] {
					iv, _ := parseCanonicalIntStrict(tok)
					batch.Columns[2+f].Ints[i] = iv
				} else {
					batch.Columns[2+f].Strs[i] = tok
				}
			}
		} else {
			batch.Columns[1].Strs[i] = muts[i].Value
		}
	}

	var err error
	e.vcrBuf, err = EncodeVCR1Into(e.vcrBuf[:0], batch, &e.vcrScratch)
	if err != nil {
		return nil, false
	}
	return e.vcrBuf, true
}

func extractVCRJSONFirstRow(
	val []byte,
	segBuf []byte,
	segSpans []rmbBytesSpan,
	fieldSpans []rmbBytesSpan,
) ([]byte, []rmbBytesSpan, []rmbBytesSpan, bool) {
	if len(val) < 4 || val[0] != '{' || val[len(val)-1] != '}' {
		return segBuf, segSpans, fieldSpans, false
	}
	pos := 1
	segStart := 0
	for {
		if pos >= len(val) || val[pos] != '"' {
			return segBuf, segSpans, fieldSpans, false
		}
		keyEnd := scanJSONStringEnd(val, pos)
		if keyEnd < 0 || keyEnd >= len(val) || val[keyEnd] != ':' {
			return segBuf, segSpans, fieldSpans, false
		}
		valStart := keyEnd + 1
		valEnd := scanJSONValue(val, valStart)
		if valEnd < 0 || valEnd >= len(val) {
			return segBuf, segSpans, fieldSpans, false
		}
		if len(fieldSpans) >= vcrMaxJSONFields {
			return segBuf, segSpans, fieldSpans, false
		}
		segOff := uint32(len(segBuf))
		segBuf = append(segBuf, val[segStart:valStart]...)
		segSpans = append(segSpans, rmbBytesSpan{off: segOff, len: uint32(valStart - segStart)})
		fieldSpans = append(fieldSpans, rmbBytesSpan{off: uint32(valStart), len: uint32(valEnd - valStart)})

		segStart = valEnd
		pos = valEnd
		if val[pos] == ',' {
			pos++
			continue
		}
		if val[pos] == '}' && pos == len(val)-1 {
			segOff = uint32(len(segBuf))
			segBuf = append(segBuf, '}')
			segSpans = append(segSpans, rmbBytesSpan{off: segOff, len: 1})
			return segBuf, segSpans, fieldSpans, len(fieldSpans) > 0
		}
		return segBuf, segSpans, fieldSpans, false
	}
}

func matchVCRJSONRow(val []byte, segBuf []byte, segSpans []rmbBytesSpan, outFields []rmbBytesSpan) bool {
	if len(segSpans) < 2 {
		return false
	}
	numFields := len(segSpans) - 1
	pos := 0
	for f := range numFields {
		sp := segSpans[f]
		seg := segBuf[sp.off : sp.off+sp.len]
		if pos+len(seg) > len(val) || !equalBytesInline(val[pos:pos+len(seg)], seg) {
			return false
		}
		pos += len(seg)
		valEnd := scanJSONValue(val, pos)
		if valEnd < 0 || valEnd > len(val) {
			return false
		}
		outFields[f] = rmbBytesSpan{off: uint32(pos), len: uint32(valEnd - pos)}
		pos = valEnd
	}
	last := segSpans[numFields]
	tail := segBuf[last.off : last.off+last.len]
	return pos+len(tail) == len(val) && equalBytesInline(val[pos:], tail)
}

func (c *CompactBatchCursor) openVCR1(src []byte, maxRows int) ([]byte, error) {
	c.isVCR1 = false
	c.rows = 0
	c.rowIdx = 0
	if len(src) < vcrHeaderLen+vcrTrailerLen {
		return nil, errors.Join(ErrCompactBatchCorrupt, ErrVCR1Corrupt)
	}
	totalLen := binary.LittleEndian.Uint32(src[36:40])
	if uint64(totalLen) < uint64(vcrHeaderLen+vcrTrailerLen) || uint64(totalLen) > uint64(len(src)) {
		return nil, errors.Join(ErrCompactBatchCorrupt, ErrVCR1Corrupt)
	}
	frame := src[:totalLen]
	if err := DecodeVCR1ViewInto(&c.vcrBatch, frame, &c.vcrScratch); err != nil {
		return nil, errors.Join(ErrCompactBatchCorrupt, err)
	}
	n := int(c.vcrBatch.Rows)
	if n > maxRows || c.vcrBatch.Cols < 2 || n == 0 {
		c.vcrBatch.Rows = 0
		return nil, ErrCompactBatchCorrupt
	}
	tag := c.vcrBatch.LSNs[0]
	if tag&vcrBatchTagMask != vcrBatchMagicTag || tag&vcrBatchReservedM != 0 {
		c.vcrBatch.Rows = 0
		return nil, ErrCompactBatchCorrupt
	}
	for r := 1; r < n; r++ {
		if c.vcrBatch.LSNs[r] != tag {
			c.vcrBatch.Rows = 0
			return nil, ErrCompactBatchCorrupt
		}
	}
	keyPrefix := tag&vcrBatchKeyModeBit != 0
	valJSON := tag&vcrBatchValModeBit != 0
	keyPad := uint8(tag & vcrBatchPadMask)
	if !keyPrefix && keyPad != 0 {
		c.vcrBatch.Rows = 0
		return nil, ErrCompactBatchCorrupt
	}
	if keyPrefix && keyPad > 20 {
		c.vcrBatch.Rows = 0
		return nil, ErrCompactBatchCorrupt
	}
	if c.vcrBatch.Columns[0].Kind != VCRColString || c.vcrBatch.Columns[1].Kind != VCRColString {
		c.vcrBatch.Rows = 0
		return nil, ErrCompactBatchCorrupt
	}
	if keyPrefix {
		for r := range n {
			if c.vcrBatch.PKs[r] > math.MaxInt64 {
				c.vcrBatch.Rows = 0
				return nil, ErrCompactBatchCorrupt
			}
		}
	}
	if valJSON {
		if c.vcrBatch.Cols < 3 || c.vcrBatch.Columns[1].IsNull(0) {
			c.vcrBatch.Rows = 0
			return nil, ErrCompactBatchCorrupt
		}
		segData := c.vcrBatch.Columns[1].Strs[0]
		if len(segData) < 2 || len(segData) > rmbMaxStaticLen {
			c.vcrBatch.Rows = 0
			return nil, ErrCompactBatchCorrupt
		}
		segCount := int(binary.LittleEndian.Uint16(segData[0:2]))
		wantSegs := int(c.vcrBatch.Cols) - 1
		if segCount != wantSegs || segCount < 2 {
			c.vcrBatch.Rows = 0
			return nil, ErrCompactBatchCorrupt
		}
		c.vcrSegs = slices.Grow(c.vcrSegs[:0], segCount)[:segCount]
		pos := 2
		for s := range segCount {
			if pos+2 > len(segData) {
				c.vcrBatch.Rows = 0
				return nil, ErrCompactBatchCorrupt
			}
			ln := int(binary.LittleEndian.Uint16(segData[pos : pos+2]))
			pos += 2
			if pos+ln > len(segData) {
				c.vcrBatch.Rows = 0
				return nil, ErrCompactBatchCorrupt
			}
			c.vcrSegs[s] = rmbBytesSpan{off: uint32(pos), len: uint32(ln)}
			pos += ln
		}
		if pos != len(segData) {
			c.vcrBatch.Rows = 0
			return nil, ErrCompactBatchCorrupt
		}
		c.vcrSegData = segData
	} else if c.vcrBatch.Cols != 2 {
		c.vcrBatch.Rows = 0
		return nil, ErrCompactBatchCorrupt
	}
	c.isVCR1 = true
	c.vcrKeyMode = keyPrefix
	c.vcrKeyPad = keyPad
	c.vcrValJSON = valJSON
	c.rows = n
	c.rowIdx = 0
	return src[totalLen:], nil
}
