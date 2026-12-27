package storeio

import "bytes"

// loadUnion projects top-level scalar columns directly from a single-shape
// sparse union stripe without reconstructing JSON rows or decoding unused
// columns. Absent fields are represented by a zero bit in ColumnBlock.Present,
// distinct from a stored JSON null (bit 1 with value "null").
func (w *ColumnBlockWorkspace) loadUnion(
	leaf *CompactPrimaryStripeView, resolvers []UnifiedHoleResolver, start, end int,
) bool {
	u, ok := leaf.unionShapeEntry(0)
	if !ok || end > u.rows {
		return false
	}
	fields, rows := len(resolvers), end-start
	w.blocks = columnGrow(w.blocks, fields)
	if cap(w.columns) < fields {
		next := make([]columnBlockScratch, fields)
		copy(next, w.columns[:cap(w.columns)])
		w.columns = next
	}
	w.columns = w.columns[:fields]
	words := (rows + 63) / 64

	for i := range fields {
		if len(resolvers[i].segments) != 1 {
			return false
		}
		target := resolvers[i].segment(0)
		// Locate target column in sorted union keys and its stream offset.
		foundCol := -1
		foundVarIdx := -1
		foundAlways := false
		var foundStream compactStreamView
		keyCursor := 0
		streamRaw := u.streamRaw
		varIdx := 0
		for col := range u.cols {
			quoted, nextKey, valid := u.nextKey(keyCursor)
			if !valid {
				return false
			}
			keyCursor = nextKey
			unquoted, valid := unquoteUnionKey(quoted, w.keys[:0])
			if !valid {
				return false
			}
			always := u.colAlways(col)
			stream, admitted := admittedCompactStreamWithDict(streamRaw, leaf.dict)
			if !admitted {
				return false
			}
			streamRaw = streamRaw[stream.encoded:]
			if bytes.Equal(unquoted, target) {
				foundCol = col
				foundAlways = always
				foundVarIdx = varIdx
				foundStream = stream
				break
			}
			if !always {
				varIdx++
			}
		}
		if foundCol < 0 {
			if !u.hasKV {
				w.blocks[i] = ColumnBlock{Kind: ColumnBlockMissing}
				continue
			}
			// Search the sparse KV bag trailer directly (no JSON reconstruction).
			kv, valid := openUnionKVWithDict(streamRaw, u.rows, leaf.dict)
			if !valid {
				return false
			}
			dst := &w.columns[i]
			nulls := columnGrow(dst.nulls, words)
			clear(nulls)
			dst.data = dst.data[:0]
			dst.spans = columnGrow(dst.spans, rows)[:0]
			denseCount := 0
			var cBuf [32]byte
			var kBuf [256]byte
			pos := 0
			for r := range start {
				cb, valid := kv.counts.appendValue(cBuf[:0], r)
				if !valid {
					return false
				}
				c, ok := parseASCIIUint(cb)
				if !ok || c < 0 {
					return false
				}
				pos += c
			}
			for r := range rows {
				cb, valid := kv.counts.appendValue(cBuf[:0], start+r)
				if !valid {
					return false
				}
				c, ok := parseASCIIUint(cb)
				if !ok || c < 0 {
					return false
				}
				found := false
				for j := range c {
					kq, valid := kv.keys.appendValue(kBuf[:0], pos+j)
					if !valid {
						return false
					}
					ku, valid := unquoteUnionKey(kq, w.keys[:0])
					if !valid {
						return false
					}
					if bytes.Equal(ku, target) {
						vStart := len(dst.data)
						dst.data, valid = kv.vals.appendValue(dst.data, pos+j)
						if !valid {
							return false
						}
						dst.spans = append(dst.spans, ColumnSpan{Start: uint32(vStart), End: uint32(len(dst.data))})
						denseCount++
						found = true
						break
					}
				}
				if !found {
					nulls[r>>6] |= uint64(1) << uint(r&63)
				}
				pos += c
			}
			dst.nulls = nulls
			if denseCount == 0 {
				w.blocks[i] = ColumnBlock{Kind: ColumnBlockMissing}
				continue
			}
			if denseCount == rows {
				nulls = nil
			}
			w.blocks[i] = ColumnBlock{
				Kind:  ColumnBlockJSON,
				Nulls: nulls,
				Count: denseCount,
				Data:  dst.data,
				Spans: dst.spans,
			}
			continue
		}
		dst := &w.columns[i]
		var nulls []uint64
		denseCount := rows
		firstDense := start
		if !foundAlways {
			nulls = columnGrow(dst.nulls, words)
			clear(nulls)
			firstDense = u.denseOrdinal(start, foundVarIdx)
			byteOff := foundVarIdx >> 3
			bit := byte(1) << uint(foundVarIdx&7)
			denseCount = 0
			for r := range rows {
				if u.rowMask(start + r)[byteOff]&bit != 0 {
					denseCount++
				} else {
					nulls[r>>6] |= uint64(1) << uint(r&63)
				}
			}
			dst.nulls = nulls
			if denseCount == 0 {
				w.blocks[i] = ColumnBlock{Kind: ColumnBlockMissing}
				continue
			}
			if denseCount == rows {
				nulls = nil
			}
		}
		// Decode the denseCount values directly from the column stream.
		dst.data = dst.data[:0]
		dst.spans = columnGrow(dst.spans, denseCount)[:0]
		var state compactStreamSequentialState
		for d := range denseCount {
			vStart := len(dst.data)
			var ok bool
			dst.data, ok = state.appendValue(dst.data, &foundStream, firstDense+d)
			if !ok {
				return false
			}
			dst.spans = append(dst.spans, ColumnSpan{Start: uint32(vStart), End: uint32(len(dst.data))})
		}
		w.blocks[i] = ColumnBlock{
			Kind:  ColumnBlockJSON,
			Nulls: nulls,
			Count: denseCount,
			Data:  dst.data,
			Spans: dst.spans,
		}
	}
	return true
}

// prepareUnionProjectionShape resolves requested RFC 6901 paths against a
// union shape's dense columns without reconstructing JSON rows.
// stream.hole encodes: UnifiedHoleAbsent (missing across all union rows),
// UnifiedHoleContainer (unsupported / KV-bag fallback), 0 (always-present
// dense column), or varIdx+1 (variable dense column with presence bit varIdx).
func (v *CompactPrimaryStripeView) prepareUnionProjectionShape(
	shape int,
	resolvers []UnifiedHoleResolver,
	meta *UnifiedProjectionShapeWorkspace,
	streams []UnifiedProjectionStreamWorkspace,
	keyScratch []byte,
) bool {
	u, ok := v.unionShapeEntry(shape)
	if !ok || u.rows < 0 || len(resolvers) == 0 || len(streams) < len(resolvers) {
		meta.unsupported = true
		return false
	}
	meta.rows = u.rows
	meta.start = 0
	meta.unsupported = false
	meta.union = true
	meta.raw = false
	for field := range resolvers {
		if len(resolvers[field].segments) == 0 {
			meta.unsupported = true
			return false
		}
		streams[field].hole = UnifiedHoleAbsent
		streams[field].view = compactStreamView{}
		streams[field].state = compactProjectionSequentialState{next: -1}
	}
	keyCursor := 0
	streamRaw := u.streamRaw
	varIdx := 0
	for col := range u.cols {
		quoted, nextKey, valid := u.nextKey(keyCursor)
		if !valid {
			meta.unsupported = true
			return false
		}
		keyCursor = nextKey
		always := u.colAlways(col)
		stream, admitted := admittedCompactStreamWithDict(streamRaw, v.dict)
		if !admitted {
			meta.unsupported = true
			return false
		}
		streamRaw = streamRaw[stream.encoded:]
		unquoted, valid := unquoteUnionKey(quoted, keyScratch[:0])
		if !valid {
			meta.unsupported = true
			return false
		}
		for field := range resolvers {
			if bytes.Equal(unquoted, resolvers[field].segment(0)) {
				if always {
					streams[field].hole = 0
				} else {
					streams[field].hole = varIdx + 1
				}
				streams[field].view = stream
			}
		}
		if !always {
			varIdx++
		}
	}
	if u.hasKV {
		for field := range resolvers {
			if streams[field].hole == UnifiedHoleAbsent {
				streams[field].hole = UnifiedHoleContainer
			}
		}
	}
	return true
}

func (v *CompactPrimaryStripeView) compactProjectionUnionFieldAt(
	shape, rowOrdinal int,
	resolver *UnifiedHoleResolver,
	stream *UnifiedProjectionStreamWorkspace,
	valueScratch []byte,
	field *UnifiedProjectionField,
) ([]byte, bool) {
	if stream.hole == UnifiedHoleAbsent {
		*field = UnifiedProjectionField{Kind: UnifiedProjectionFieldMissing}
		return valueScratch, true
	}
	if stream.hole == UnifiedHoleContainer || stream.hole < 0 {
		return valueScratch, false
	}
	u, ok := v.unionShapeEntry(shape)
	if !ok || rowOrdinal < 0 || rowOrdinal >= u.rows {
		return valueScratch, false
	}
	denseOrd := rowOrdinal
	if stream.hole > 0 {
		varIdx := stream.hole - 1
		if varIdx >= u.varCols {
			return valueScratch, false
		}
		if !u.bitAt(u.rowMask(rowOrdinal), varIdx) {
			*field = UnifiedProjectionField{Kind: UnifiedProjectionFieldMissing}
			return valueScratch, true
		}
		denseOrd = u.denseOrdinal(rowOrdinal, varIdx)
	}
	start := len(valueScratch)
	if len(resolver.segments) == 1 {
		var fieldOK bool
		valueScratch, fieldOK = compactProjectionFieldAt(
			&stream.view, denseOrd, valueScratch, field, &stream.state,
		)
		if !fieldOK {
			return valueScratch[:start], false
		}
		if (field.Kind == UnifiedProjectionFieldJSON || field.Kind == UnifiedProjectionFieldBorrowedJSON) &&
			len(field.JSON) > 0 && (field.JSON[0] == '{' || field.JSON[0] == '[') {
			return valueScratch[:start], false
		}
		return valueScratch, true
	}
	return projectCanonicalObjectField(&stream.view, denseOrd, resolver, 1, valueScratch, field)
}

func compactProjectionRawFieldAt(
	rowOrdinal int,
	resolver *UnifiedHoleResolver,
	stream *UnifiedProjectionStreamWorkspace,
	valueScratch []byte,
	field *UnifiedProjectionField,
) ([]byte, bool) {
	if stream.hole == UnifiedHoleContainer || stream.hole < 0 {
		return valueScratch, false
	}
	return projectCanonicalObjectField(&stream.view, rowOrdinal, resolver, 0, valueScratch, field)
}

// A union column has already consumed the first path segment. A raw
// document starts at the root. Both use the same bounded rendering buffer.
func projectCanonicalObjectField(
	stream *compactStreamView,
	rowOrdinal int,
	resolver *UnifiedHoleResolver,
	firstSeg int,
	valueScratch []byte,
	field *UnifiedProjectionField,
) ([]byte, bool) {
	var rawBuf [1024]byte
	required, peak, bounded := compactProjectionValueLen(*stream, rowOrdinal)
	if !bounded || peak > len(rawBuf) {
		return valueScratch, false
	}
	cur, rendered := stream.appendValue(rawBuf[:0], rowOrdinal)
	if !rendered || len(cur) != required {
		return valueScratch, false
	}
	start := len(valueScratch)
	for segIdx := firstSeg; segIdx < len(resolver.segments); segIdx++ {
		if len(cur) < 2 || cur[0] != '{' || cur[len(cur)-1] != '}' {
			*field = UnifiedProjectionField{Kind: UnifiedProjectionFieldMissing}
			return valueScratch, true
		}
		var found, valid bool
		cur, found, valid = findCanonicalObjectMember(cur, resolver.segment(segIdx))
		if !valid {
			return valueScratch, false
		}
		if !found {
			*field = UnifiedProjectionField{Kind: UnifiedProjectionFieldMissing}
			return valueScratch, true
		}
	}
	if len(cur) > 0 && (cur[0] == '{' || cur[0] == '[') {
		return valueScratch, false
	}
	if len(cur) > cap(valueScratch)-start {
		return valueScratch, false
	}
	valueScratch = append(valueScratch, cur...)
	*field = UnifiedProjectionField{
		JSON: valueScratch[start:],
		Kind: UnifiedProjectionFieldJSON,
	}
	return valueScratch, true
}
