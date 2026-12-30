package storeio

import (
	"encoding/binary"

	"github.com/thesyncim/vibecodec/columnbatch"
)

// columnBlockClass is the most specific kind that carries every row of v.
func (v *compactStreamView) columnBlockClass() ColumnBlockKind {
	switch v.kind {
	case compactStreamFOR:
		if v.width < 64 && len(v.data) >= 8 {
			return ColumnBlockInts
		}
	case compactStreamDelta, compactStreamDeltaPack:
		return ColumnBlockInts
	case compactStreamPrefixInt, compactStreamRankAffine:
		prefix, ok := v.dictionaryEntry(0)
		suffix, suffixOK := v.dictionaryEntry(1)
		if !ok || !suffixOK || len(v.data) < 2 {
			return ColumnBlockJSON
		}
		if len(prefix)+len(suffix) == 0 {
			// Stored documents are valid JSON, so a bare number has no padding.
			return ColumnBlockInts
		}
		if v.data[0]&1 != 0 && len(prefix) != 0 && len(suffix) != 0 && prefix[0] == '"' {
			return ColumnBlockDigits
		}
	case compactStreamDictionary, compactStreamCrossFD:
		if v.dictCount == 0 {
			return ColumnBlockJSON
		}
		for id := range int(v.dictCount) {
			entry, ok := v.dictionaryEntry(id)
			if !ok {
				return ColumnBlockJSON
			}
			if _, ok = CanonicalIntValue(entry); !ok {
				return ColumnBlockDict
			}
		}
		return ColumnBlockInts
	case compactStreamCrossDelta:
		if len(v.data) >= vccCrossDeltaHdrBytes && v.data[3]&vccStreamFlagDate == 0 {
			return ColumnBlockInts
		}
	}
	return ColumnBlockJSON
}

// classify is columnBlockClass for rows [first, first+count) of v. Fewer rows
// than a dictionary has entries are judged by the entries they use.
func (w *ColumnBlockWorkspace) classify(v *compactStreamView, first, count int) ColumnBlockKind {
	if v.kind != compactStreamDictionary || count >= int(v.dictCount) {
		return v.columnBlockClass()
	}
	w.dictInts = columnGrow(w.dictInts, count)
	if !w.dictionaryCodes(w.dictInts, v, first) {
		return ColumnBlockJSON
	}
	for _, code := range w.dictInts {
		entry, ok := v.dictionaryEntry(int(code))
		if !ok {
			return ColumnBlockJSON
		}
		if _, ok = CanonicalIntValue(entry); !ok {
			return ColumnBlockDict
		}
	}
	return ColumnBlockInts
}

func (a *compactStreamView) sameDigitAffixes(b *compactStreamView) bool {
	ap, _ := a.dictionaryEntry(0)
	bp, _ := b.dictionaryEntry(0)
	as, _ := a.dictionaryEntry(1)
	bs, _ := b.dictionaryEntry(1)
	return string(ap) == string(bp) && string(as) == string(bs) && a.data[1] == b.data[1]
}

func (w *ColumnBlockWorkspace) loadColumn(col, start, rows int) bool {
	fields, shapes := len(w.blocks), len(w.counts)
	b := &w.blocks[col]
	*b = ColumnBlock{}
	var lead *compactStreamView
	carriers, carrier := 0, 0
	for s := range shapes {
		source := &w.sources[s*fields+col]
		if source.kind == columnPathAbsent {
			continue
		}
		carrier = s
		kind := ColumnBlockJSON
		var view *compactStreamView
		if source.kind == columnPathScalar {
			view = &w.views[source.view]
			kind = w.classify(view, w.counts[s].first, w.counts[s].count)
		}
		if carriers == 0 {
			b.Kind, lead = kind, view
		} else if kind != b.Kind || kind == ColumnBlockDigits && !lead.sameDigitAffixes(view) {
			b.Kind = ColumnBlockJSON
		}
		b.Count += w.counts[s].count
		carriers++
	}
	if carriers == 0 {
		return true
	}
	scratch := &w.columns[col]
	if b.Count != rows {
		scratch.nulls = columnGrow(scratch.nulls, (rows+63)/64)
		clear(scratch.nulls)
		for r, s := range w.rowShape {
			if w.sources[int(s)*fields+col].kind == columnPathAbsent {
				scratch.nulls[r>>6] |= 1 << (r & 63)
			}
		}
		b.Nulls = scratch.nulls
	}
	if w.SplitShapes && carriers == 1 && b.Count >= splitMinRows && w.splits(&w.sources[carrier*fields+col]) {
		return w.loadShape(b, &w.sources[carrier*fields+col], carrier, start)
	}
	if b.Kind == ColumnBlockDigits {
		b.setAffixes(lead)
	}
	if w.NullInts && b.Kind == ColumnBlockJSON && carriers == 1 && lead != nil {
		if digits, ok := lead.alphabetDigits(); ok {
			scratch.ints, scratch.isNull = columnGrow(scratch.ints, b.Count), columnGrow(scratch.isNull, b.Count)
			if anyNull, ok := lead.alphabetInts(&digits, w.counts[carrier].first, scratch.ints, scratch.isNull); ok {
				if b.Kind, b.Ints = ColumnBlockInts, scratch.ints; anyNull {
					b.Kind, b.IsNull = ColumnBlockNullInts, scratch.isNull
				}
				return true
			}
		}
	}

	// Each shape's values decode into one run. A column one shape carries is
	// then already in row order; any other is merged by the rows' shapes.
	size, at := b.Count, 0
	if carriers > 1 {
		size, at = 2*b.Count, b.Count
	}
	if b.Kind == ColumnBlockJSON {
		scratch.spans = columnGrow(scratch.spans, size)
	} else {
		scratch.ints = columnGrow(scratch.ints, size)
	}
	scratch.entries, scratch.data = scratch.entries[:0], scratch.data[:0]
	scratch.parts = columnGrow(scratch.parts, shapes)
	for s := range shapes {
		source := &w.sources[s*fields+col]
		n := w.counts[s].count
		if source.kind == columnPathAbsent {
			scratch.parts[s] = -1
			continue
		}
		scratch.parts[s] = at
		ok := false
		switch {
		case source.kind == columnPathContainer:
			ok = w.loadContainer(scratch, source, s, start, scratch.spans[at:at+n])
		case b.Kind == ColumnBlockJSON:
			ok = w.loadSpans(scratch, &w.views[source.view], w.views[source.view-source.hole:], source.hole, s, start, scratch.spans[at:at+n])
		default:
			ok = w.loadInts(scratch, b.Kind, &w.views[source.view], w.views[source.view-source.hole:], source.hole, s, start, scratch.ints[at:at+n])
		}
		if !ok {
			return false
		}
		at += n
	}
	if carriers > 1 {
		if b.Kind == ColumnBlockJSON {
			mergeShapeRuns(scratch.spans, w.rowShape, scratch.parts)
		} else {
			mergeShapeRuns(scratch.ints, w.rowShape, scratch.parts)
		}
	}
	b.lend(scratch)
	return true
}

func (b *ColumnBlock) setAffixes(v *compactStreamView) {
	b.Prefix, _ = v.dictionaryEntry(0)
	b.Suffix, _ = v.dictionaryEntry(1)
	b.Width = int(v.data[1])
}

// lend points b at the values loaded into scratch for its kind.
func (b *ColumnBlock) lend(scratch *columnBlockScratch) {
	switch b.Kind {
	case ColumnBlockJSON:
		b.Spans, b.Data = scratch.spans[:b.Count], scratch.data
	case ColumnBlockDict:
		b.Codes, b.Entries = scratch.ints[:b.Count], scratch.entries
	default:
		b.Ints = scratch.ints[:b.Count]
	}
}

// splitMinRows is the values from which columns save more than they cost: a
// reader has to put the texts together again, and each key and column header
// is paid for once.
const splitMinRows = 128

// splits reports whether the values of a source are containers that repeat
// more text than their columns store. Columns of long or random strings would
// save a reader little and cost it more.
func (w *ColumnBlockWorkspace) splits(source *columnSource) bool {
	if source.kind != columnPathContainer {
		return false
	}
	stored := 0
	for h := range source.holes {
		v := &w.views[source.view+h]
		stored += int(v.encoded) / max(int(v.count), 1)
	}
	return source.to-source.from > stored
}

// loadShape fills b with the containers of the only shape that has the column.
func (w *ColumnBlockWorkspace) loadShape(b *ColumnBlock, source *columnSource, shape, start int) bool {
	b.Kind = ColumnBlockShape
	b.Shape.Static = source.static[source.from:source.to]
	holes, columns := len(w.holes), len(w.holeCols)
	last := 0
	shapeBase := source.view - source.hole
	for h := range source.holes {
		at := int(readUint32(source.ends[(source.hole+h)*4:])) - source.from
		if at < last || at > len(b.Shape.Static) {
			return false
		}
		last = at
		w.holes = append(w.holes, uint32(at))
		if !w.loadHole(&w.views[source.view+h], w.views[shapeBase:], source.hole+h, shape, start) {
			return false
		}
	}
	b.Shape.Holes, b.Shape.Columns = w.holes[holes:], w.holeCols[columns:]
	return true
}

// loadHole appends one stream's values for shape's rows to w.holeCols.
func (w *ColumnBlockWorkspace) loadHole(view *compactStreamView, shapeViews []compactStreamView, hole, shape, start int) bool {
	if w.holesUsed == len(w.holeData) {
		w.holeData = append(w.holeData, columnBlockScratch{})
	}
	scratch := &w.holeData[w.holesUsed]
	w.holesUsed++
	scratch.entries, scratch.data = scratch.entries[:0], scratch.data[:0]
	n := w.counts[shape].count
	b := ColumnBlock{Kind: view.columnBlockClass(), Count: n}
	ok := false
	if b.Kind == ColumnBlockJSON {
		scratch.spans = columnGrow(scratch.spans, n)
		ok = w.loadSpans(scratch, view, shapeViews, hole, shape, start, scratch.spans)
	} else {
		if b.Kind == ColumnBlockDigits {
			b.setAffixes(view)
		}
		scratch.ints = columnGrow(scratch.ints, n)
		ok = w.loadInts(scratch, b.Kind, view, shapeViews, hole, shape, start, scratch.ints)
	}
	b.lend(scratch)
	w.holeCols = append(w.holeCols, b)
	return ok
}

// mergeShapeRuns moves each shape's run, starting at next[shape], to the
// front of vals in row order. A shape without the column has next < 0.
func mergeShapeRuns[T any](vals []T, rowShape []uint16, next []int) {
	k := 0
	for _, s := range rowShape {
		at := next[s]
		if at < 0 {
			continue
		}
		next[s] = at + 1
		vals[k] = vals[at]
		k++
	}
}

func (v *compactStreamView) resolveCrossDeltaRef(shapeViews []compactStreamView, hole int) (*compactStreamView, bool) {
	if len(v.data) < vccCrossDeltaHdrBytes {
		return nil, false
	}
	refHole := int(binary.LittleEndian.Uint16(v.data[0:]))
	if refHole >= hole || refHole >= len(shapeViews) || !v.validateCrossDeltaRef(hole, &shapeViews[refHole]) {
		return nil, false
	}
	return &shapeViews[refHole], true
}

func (v *compactStreamView) resolveCrossFDRef(shapeViews []compactStreamView, hole int) (*compactStreamView, bool) {
	if len(v.data) < vccCrossFDHdrBytes {
		return nil, false
	}
	refHole := int(binary.LittleEndian.Uint16(v.data[0:]))
	if refHole >= hole || refHole >= len(shapeViews) || !v.validateCrossFDRef(hole, &shapeViews[refHole]) {
		return nil, false
	}
	return &shapeViews[refHole], true
}

func (v *compactStreamView) dictSpanAt(base uint32, code int64) (ColumnSpan, bool) {
	begin := uint32(0)
	if code != 0 {
		begin = uint32(binary.LittleEndian.Uint16(v.dictDir[(code-1)*2:]))
	}
	end := uint32(binary.LittleEndian.Uint16(v.dictDir[code*2:]))
	if end < begin || int(end) > len(v.dictData) {
		return ColumnSpan{}, false
	}
	return ColumnSpan{base + begin, base + end}, true
}

// loadInts decodes one shape's integers, digit values, or dictionary codes.
func (w *ColumnBlockWorkspace) loadInts(
	scratch *columnBlockScratch, kind ColumnBlockKind, v *compactStreamView, shapeViews []compactStreamView, hole, shape, start int, out []int64,
) bool {
	first := w.counts[shape].first
	switch v.kind {
	case compactStreamCrossDelta:
		ref, ok := v.resolveCrossDeltaRef(shapeViews, hole)
		if !ok {
			return false
		}
		for i := range out {
			refVal, ok := ref.vccIntAt(first + i)
			if !ok {
				return false
			}
			val, _, ok := v.decodeCrossDeltaAt(first+i, refVal)
			if !ok {
				return false
			}
			out[i] = val
		}
		return true
	case compactStreamCrossFD:
		ref, ok := v.resolveCrossFDRef(shapeViews, hole)
		if !ok || !w.dictionaryCodes(out, ref, first) {
			return false
		}
		for i, refID := range out {
			bID, ok := v.crossFDIDAt(first+i, uint32(refID))
			if !ok {
				return false
			}
			out[i] = int64(bID)
		}
		return w.finishDictionaryLoad(scratch, kind, v, out)
	case compactStreamDictionary:
		if !w.dictionaryCodes(out, v, first) {
			return false
		}
		return w.finishDictionaryLoad(scratch, kind, v, out)
	case compactStreamFOR:
		base := int64(binary.LittleEndian.Uint64(v.data))
		if base > 0 && uint64(1)<<v.width-1 > uint64(1<<63-1)-uint64(base) {
			return false
		}
		return w.unpack(out, v.data[8:], first, base, int(v.width))
	case compactStreamDelta:
		return varintDeltaInts(out, v.data, int(v.count), first, 0)
	case compactStreamDeltaPack:
		return packedDeltaInts(out, v.data, int(v.count), first, 0)
	case compactStreamRankAffine:
		if len(v.data) != 18 {
			return false
		}
		base := int64(binary.LittleEndian.Uint64(v.data[2:]))
		step := int64(binary.LittleEndian.Uint64(v.data[10:]))
		if len(w.counts) == 1 {
			for i := range out {
				out[i] = base + step*int64(start+i)
			}
			return start+len(out) <= int(v.count)
		}
		for i, r := range w.shapeRun[w.counts[shape].at:][:len(out)] {
			out[i] = base + step*int64(start+int(r))
		}
		return start+len(w.rowShape) <= int(v.count)
	case compactStreamPrefixInt:
		switch {
		case v.data[0]&2 != 0:
			if len(v.data) != 18 {
				return false
			}
			base := int64(binary.LittleEndian.Uint64(v.data[2:]))
			step := int64(binary.LittleEndian.Uint64(v.data[10:]))
			for i := range out {
				out[i] = base + step*int64(first+i)
			}
			return true
		case v.data[0]&4 != 0:
			return packedDeltaInts(out, v.data, int(v.count), first, 2)
		default:
			return varintDeltaInts(out, v.data, int(v.count), first, 2)
		}
	}
	return false
}

func (w *ColumnBlockWorkspace) finishDictionaryLoad(scratch *columnBlockScratch, kind ColumnBlockKind, v *compactStreamView, out []int64) bool {
	if kind == ColumnBlockInts && len(out) < int(v.dictCount) {
		for i, code := range out {
			entry, _ := v.dictionaryEntry(int(code))
			out[i], _ = CanonicalIntValue(entry)
		}
		return true
	}
	if kind == ColumnBlockInts {
		w.dictInts = columnGrow(w.dictInts, int(v.dictCount))
		for id := range w.dictInts {
			entry, _ := v.dictionaryEntry(id)
			w.dictInts[id], _ = CanonicalIntValue(entry)
		}
		for i, code := range out {
			out[i] = w.dictInts[code]
		}
		return true
	}
	if shift := int64(len(scratch.entries)); shift != 0 {
		for i := range out {
			out[i] += shift
		}
	}
	for id := range int(v.dictCount) {
		entry, _ := v.dictionaryEntry(id)
		scratch.entries = append(scratch.entries, entry)
	}
	return true
}

func (w *ColumnBlockWorkspace) dictionaryCodes(out []int64, v *compactStreamView, first int) bool {
	if !w.unpack(out, v.data, first, 0, int(v.width)) {
		return false
	}
	top := uint64(0)
	for _, code := range out {
		top = max(top, uint64(code))
	}
	return top < uint64(v.dictCount)
}

// unpack reads len(out) offsets of width bits starting at ordinal first.
func (w *ColumnBlockWorkspace) unpack(out []int64, packed []byte, first int, base int64, width int) bool {
	skip := first & 7
	at := first / 8 * width
	n := columnbatch.PackedByteLen(skip+len(out), width)
	if width > 64 || at+n > len(packed) {
		return false
	}
	if skip == 0 {
		columnbatch.UnpackFORInt64(out, packed[at:at+n], base, width)
		return true
	}
	w.unpacked = columnGrow(w.unpacked, skip+len(out))
	columnbatch.UnpackFORInt64(w.unpacked, packed[at:at+n], base, width)
	copy(out, w.unpacked[skip:])
	return true
}

// columnRestart opens the restart block at block of a delta-coded stream.
func columnRestart(data []byte, count, block, prefix int) (value int64, cursor int, ok bool) {
	at := prefix + block*4
	if at+4 > len(data) || block*compactStreamRestart >= count {
		return 0, 0, false
	}
	offset := binary.LittleEndian.Uint32(data[at:])
	if uint64(offset)+8 > uint64(len(data)) {
		return 0, 0, false
	}
	return int64(binary.LittleEndian.Uint64(data[offset:])), int(offset) + 8, true
}

// allBytes reports whether b, at least 8 bytes long, repeats word's byte.
func allBytes(b []byte, word uint64) bool {
	i := 0
	for ; i+8 <= len(b); i += 8 {
		if binary.LittleEndian.Uint64(b[i:]) != word {
			return false
		}
	}
	return binary.LittleEndian.Uint64(b[len(b)-8:]) == word
}

func varintDeltaInts(out []int64, data []byte, count, first, prefix int) bool {
	for done := 0; done < len(out); {
		row := first + done
		value, cursor, ok := columnRestart(data, count, row/compactStreamRestart, prefix)
		if !ok {
			return false
		}
		skip := row % compactStreamRestart
		stop := min(compactStreamRestart, skip+len(out)-done)
		if skip == 0 && stop == compactStreamRestart && cursor+stop <= len(data) {
			deltas := data[cursor : cursor+stop-1]
			if step := uint64(deltas[0]) * 0x0101010101010101; step>>63 == 0 && allBytes(deltas, step) {
				delta := int64(step>>1&0x7f) ^ -int64(step&1)
				for i := range out[done : done+stop] {
					out[done+i] = value + int64(i)*delta
				}
				done += stop
				continue
			}
		}
		for i := range stop {
			if i != 0 {
				u, n, ok := readCompactUvarint(data[cursor:])
				if !ok {
					return false
				}
				cursor += n
				value += int64(u>>1) ^ -int64(u&1)
			}
			if i >= skip {
				out[done] = value
				done++
			}
		}
	}
	return true
}

func packedDeltaInts(out []int64, data []byte, count, first, prefix int) bool {
	var steps [compactStreamRestart]int64
	for done := 0; done < len(out); {
		row := first + done
		value, cursor, ok := columnRestart(data, count, row/compactStreamRestart, prefix)
		if !ok || cursor >= len(data) {
			return false
		}
		width := int(data[cursor])
		cursor++
		skip := row % compactStreamRestart
		stop := min(compactStreamRestart, skip+len(out)-done)
		n := columnbatch.PackedByteLen(stop-1, width)
		if width > 64 || n > len(data)-cursor {
			return false
		}
		// steps[0] stays zero, so the first value is the restart's own.
		columnbatch.UnpackFORInt64(steps[1:stop], data[cursor:cursor+n], 0, width)
		for i, step := range steps[:stop] {
			value += int64(uint64(step)>>1) ^ -(step & 1)
			if i >= skip {
				out[done] = value
				done++
			}
		}
	}
	return true
}

// loadSpans renders one shape's exact spellings into scratch.data.
func (w *ColumnBlockWorkspace) loadSpans(
	scratch *columnBlockScratch, v *compactStreamView, shapeViews []compactStreamView, hole, shape, start int, spans []ColumnSpan,
) bool {
	first := w.counts[shape].first
	data := scratch.data
	switch v.kind {
	case compactStreamCrossDelta:
		ref, ok := v.resolveCrossDeltaRef(shapeViews, hole)
		if !ok {
			return false
		}
		for i := range spans {
			refVal, ok := ref.vccIntAt(first + i)
			if !ok {
				return false
			}
			begin := len(data)
			if data, ok = v.appendCrossDeltaAt(data, first+i, refVal); !ok {
				return false
			}
			spans[i] = ColumnSpan{uint32(begin), uint32(len(data))}
		}
	case compactStreamCrossFD:
		ref, ok := v.resolveCrossFDRef(shapeViews, hole)
		if !ok {
			return false
		}
		w.codes = columnGrow(w.codes, len(spans))
		if !w.dictionaryCodes(w.codes, ref, first) {
			return false
		}
		base := uint32(len(data))
		scratch.data = append(data, v.dictData...)
		for i, refID := range w.codes {
			code, ok := v.crossFDIDAt(first+i, uint32(refID))
			if !ok {
				return false
			}
			if spans[i], ok = v.dictSpanAt(base, int64(code)); !ok {
				return false
			}
		}
		return true
	case compactStreamDictionary:
		w.codes = columnGrow(w.codes, len(spans))
		if !w.dictionaryCodes(w.codes, v, first) {
			return false
		}
		base := uint32(len(data))
		scratch.data = append(data, v.dictData...)
		for i, code := range w.codes {
			var ok bool
			if spans[i], ok = v.dictSpanAt(base, code); !ok {
				return false
			}
		}
		return true
	case compactStreamFront:
		return scratch.frontSpans(v, first, spans)
	case compactStreamStructural:
		return w.structuralSpans(scratch, v, first, spans)
	case compactStreamDictFSST:
		return scratch.tableDictSpans(v, first, spans)
	case compactStreamRankAffine:
		for i := range spans {
			r := i
			if len(w.counts) != 1 {
				r = int(w.shapeRun[w.counts[shape].at+i])
			}
			begin := len(data)
			var ok bool
			if data, ok = v.appendValue(data, start+r); !ok {
				return false
			}
			spans[i] = ColumnSpan{uint32(begin), uint32(len(data))}
		}
	default:
		var state compactStreamSequentialState
		if first != 0 {
			state.inner.SetNext(-1)
			state.seek(v, first)
		}
		for i := range spans {
			begin := len(data)
			var ok bool
			if data, ok = state.appendValue(data, v, first+i); !ok {
				return false
			}
			spans[i] = ColumnSpan{uint32(begin), uint32(len(data))}
		}
	}
	scratch.data = data
	return true
}

// loadContainer renders one shape's objects or arrays: the template's bytes
// with each row's scalars between them.
func (w *ColumnBlockWorkspace) loadContainer(
	scratch *columnBlockScratch, source *columnSource, shape, start int, spans []ColumnSpan,
) bool {
	rows := len(spans)
	pieces := &w.pieces
	pieces.data = pieces.data[:0]
	pieces.spans = columnGrow(pieces.spans, rows*source.holes)
	w.bounds = columnGrow(w.bounds, source.holes)
	from := source.from
	shapeBase := source.view - source.hole
	for i := range w.bounds {
		to := int(readUint32(source.ends[(source.hole+i)*4:]))
		if to < from || to > source.to {
			return false
		}
		rendered := pieces.spans[i*rows : (i+1)*rows]
		if !w.loadSpans(pieces, &w.views[source.view+i], w.views[shapeBase:], source.hole+i, shape, start, rendered) {
			return false
		}
		w.bounds[i] = columnPiece{spans: rendered, from: from, to: to}
		from = to
	}
	data, static := scratch.data, source.static
	for r := range spans {
		begin := len(data)
		for i := range w.bounds {
			piece := &w.bounds[i]
			data = append(data, static[piece.from:piece.to]...)
			span := piece.spans[r]
			data = append(data, pieces.data[span.Start:span.End]...)
		}
		data = append(data, static[from:source.to]...)
		spans[r] = ColumnSpan{uint32(begin), uint32(len(data))}
	}
	scratch.data = data
	return true
}

// frontSpans expands a front-coded stream, each value from its predecessor.
func (scratch *columnBlockScratch) frontSpans(v *compactStreamView, first int, spans []ColumnSpan) bool {
	data := scratch.data
	cursor, previous := 0, 0
	k := 0
	for row := first &^ (compactStreamRestart - 1); k < len(spans); row++ {
		begin := len(data)
		prefix, suffix := uint64(0), uint64(0)
		if row%compactStreamRestart == 0 {
			at := row / compactStreamRestart * 4
			if at+4 > len(v.data) {
				return false
			}
			offset := binary.LittleEndian.Uint32(v.data[at:])
			if uint64(offset) > uint64(len(v.data)) {
				return false
			}
			cursor = int(offset)
			length, n, ok := readCompactUvarint(v.data[cursor:])
			if !ok {
				return false
			}
			cursor += n
			suffix = length
		} else {
			if cursor >= len(v.data) {
				return false
			}
			packed := v.data[cursor]
			cursor++
			prefix, suffix = uint64(packed>>4), uint64(packed&15)
			if packed == 0xff {
				var n int
				var ok bool
				if prefix, n, ok = readCompactUvarint(v.data[cursor:]); !ok {
					return false
				}
				cursor += n
				if suffix, n, ok = readCompactUvarint(v.data[cursor:]); !ok {
					return false
				}
				cursor += n
			}
		}
		if prefix > uint64(begin-previous) || suffix > uint64(len(v.data)-cursor) {
			return false
		}
		data = append(data, data[previous:previous+int(prefix)]...)
		data = append(data, v.data[cursor:cursor+int(suffix)]...)
		cursor += int(suffix)
		previous = begin
		if row >= first {
			spans[k] = ColumnSpan{uint32(begin), uint32(len(data))}
			k++
		}
	}
	scratch.data = data
	return true
}
