package storeio

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/bits"
)

// ColumnWantOp identifies a pushable literal or part-level filter on a single
// projected column.
type ColumnWantOp uint8

const (
	// ColumnWantEq matches rows whose decoded string equals Value.
	ColumnWantEq ColumnWantOp = iota + 1
	// ColumnWantIn matches rows whose decoded string equals any element in Values.
	ColumnWantIn
	// ColumnWantPrefix matches rows whose decoded string starts with Value.
	ColumnWantPrefix
	// ColumnWantLike matches SQL LIKE Pattern ('%', '_'; case-sensitive).
	ColumnWantLike
	// ColumnWantLT matches rows lexicographically less than Value.
	ColumnWantLT
	// ColumnWantLE matches rows lexicographically less than or equal to Value.
	ColumnWantLE
	// ColumnWantGT matches rows lexicographically greater than Value.
	ColumnWantGT
	// ColumnWantGE matches rows lexicographically greater than or equal to Value.
	ColumnWantGE
	// ColumnWantAnd matches rows matching every child in Children.
	ColumnWantAnd
	// ColumnWantOr matches rows matching any child in Children.
	ColumnWantOr
)

// ColumnWant describes a sound literal or part-level predicate on projected column Col.
// Value, Values, and Pattern are decoded UTF-8 strings (without surrounding JSON quotes).
type ColumnWant struct {
	Col      int
	Op       ColumnWantOp
	Value    []byte
	Values   [][]byte
	Pattern  string
	Children []ColumnWant
}

// wantBackoffPages is how many leaves skip encoded matching after a leaf
// eliminates zero rows.
const wantBackoffPages = 15

// SetWants configures sound encoded-page literal predicates evaluated before
// decoding projected columns. Passing nil clears any active wants.
func (w *ColumnBlockWorkspace) SetWants(wants []ColumnWant) {
	w.wants = wants
	w.wantBackoff = 0
	w.clearMatchState()
}

// LastExact reports whether the current VisitColumnBlocks callback received
// only rows guaranteed to satisfy every configured ColumnWant.
func (w *ColumnBlockWorkspace) LastExact() bool { return w.lastExact }

// LastKeep returns the surviving-row bitset for the current VisitColumnBlocks
// callback when encoded matching eliminated rows but delivered a dense block.
// Returns nil when every delivered row survives.
func (w *ColumnBlockWorkspace) LastKeep() []uint64 { return w.lastKeep }

// LastOffsets returns the leaf-relative row offsets of the current
// VisitColumnBlocks callback when sparse picked rows were delivered.
// Returns nil when a contiguous range starting at row 0 was delivered.
func (w *ColumnBlockWorkspace) LastOffsets() []int { return w.lastOffsets }

func (w *ColumnBlockWorkspace) clearMatchState() {
	w.lastExact = false
	w.lastKeep = nil
	w.lastOffsets = nil
}

// simpleUnescapedLiteral reports whether s can be compared directly as raw
// JSON string bytes (no quotes, backslashes, or control characters).
func simpleUnescapedLiteral(s []byte) bool {
	for _, b := range s {
		if b < 0x20 || b == '"' || b == '\\' {
			return false
		}
	}
	return true
}

func wantsMatchSimple(want *ColumnWant) bool {
	switch want.Op {
	case ColumnWantIn:
		if len(want.Values) == 0 || len(want.Values) > 32 {
			return false
		}
		for _, v := range want.Values {
			if !simpleUnescapedLiteral(v) {
				return false
			}
		}
		return true
	case ColumnWantLike:
		return simpleUnescapedLiteral([]byte(want.Pattern))
	case ColumnWantAnd, ColumnWantOr:
		if len(want.Children) == 0 {
			return false
		}
		for i := range want.Children {
			if !wantsMatchSimple(&want.Children[i]) {
				return false
			}
		}
		return true
	default:
		return simpleUnescapedLiteral(want.Value)
	}
}

// matchJSONRaw checks a single raw JSON value against want. Returns
// (match, exact). Escaped JSON strings conservatively return (true, false).
func matchJSONRaw(raw []byte, want *ColumnWant) (match, exact bool) {
	if len(raw) < 2 || raw[0] != '"' || raw[len(raw)-1] != '"' {
		return false, true
	}
	if bytes.IndexByte(raw, '\\') >= 0 {
		return true, false
	}
	body := raw[1 : len(raw)-1]
	switch want.Op {
	case ColumnWantEq:
		return bytes.Equal(body, want.Value), true
	case ColumnWantPrefix:
		return bytes.HasPrefix(body, want.Value), true
	case ColumnWantIn:
		for _, v := range want.Values {
			if bytes.Equal(body, v) {
				return true, true
			}
		}
		return false, true
	}
	return true, false
}

// matchLeafWants evaluates w.wants directly on encoded streams of rows
// [start, end) of leaf before any projected column is decoded.
// Returns (kept, exact, handled). When handled is false, callers decode normally.
func (w *ColumnBlockWorkspace) matchLeafWants(
	leaf *CompactPrimaryStripeView, resolvers []UnifiedHoleResolver, start, end int,
) (kept int, exact, handled bool) {
	if w.wantBackoff > 0 {
		w.wantBackoff--
		return 0, false, false
	}
	rows := end - start
	fields := len(resolvers)
	if leaf.shapeCount == 1 {
		w.counts = append(w.counts[:0], columnShapeRange{first: leaf.shapeOrdinal(start, 0), count: rows})
	} else if !w.groupShapes(leaf, start, rows) {
		return 0, false, false
	}
	w.sources = columnGrow(w.sources, len(w.counts)*fields)
	w.views = w.views[:0]
	for s := range w.counts {
		if !w.openShape(leaf, &w.counts[s], resolvers, w.sources[s*fields:(s+1)*fields]) {
			return 0, false, false
		}
	}

	words := (rows + 63) >> 6
	w.wantKeep = columnGrow(w.wantKeep, words)
	setAllBits(w.wantKeep, rows)

	allExact := true
	anyChecked := false
	sawTemplateExact := false
	w.wantShape = columnGrow(w.wantShape, words)

	for wi := range w.wants {
		want := &w.wants[wi]
		if want.Col < 0 || want.Col >= fields {
			allExact = false
			continue
		}
		if want.Op == ColumnWantIn && len(want.Values) == 0 {
			clear(w.wantKeep)
			return 0, true, true
		}
		if !wantsMatchSimple(want) {
			allExact = false
			continue
		}
		clear(w.wantShape)
		var wantExact, wantHandled, tplExact bool
		if len(w.counts) == 1 {
			var allAbsent bool
			wantExact, wantHandled, tplExact, allAbsent = w.matchLeafWantSingleShape(want, rows)
			if allAbsent {
				clear(w.wantKeep)
				return 0, true, true
			}
		} else {
			wantExact, tplExact = w.matchLeafWantMultiShape(want, fields, rows)
			wantHandled = true
		}
		if !wantHandled {
			allExact = false
			continue
		}
		sawTemplateExact = sawTemplateExact || tplExact
		anyChecked = true
		allExact = allExact && wantExact
		for i := range words {
			w.wantKeep[i] &= w.wantShape[i]
		}
	}
	if !anyChecked {
		return 0, false, false
	}
	for _, word := range w.wantKeep[:words] {
		kept += bits.OnesCount64(word)
	}
	if kept == rows && !sawTemplateExact {
		w.wantBackoff = wantBackoffPages
	}
	return kept, allExact, true
}

func (w *ColumnBlockWorkspace) matchLeafWantSingleShape(want *ColumnWant, rows int) (exact, handled, tplExact, allAbsent bool) {
	source := &w.sources[want.Col]
	if source.kind == columnPathAbsent {
		return true, true, false, true
	}
	if source.kind != columnPathScalar {
		return false, false, false, false
	}
	view := &w.views[source.view]
	ex, ok := w.matchStream(view, w.counts[0].first, rows, want, w.wantShape)
	if !ok {
		return false, false, false, false
	}
	return ex, true, ex && view.isTemplateStream(), false
}

func (w *ColumnBlockWorkspace) matchLeafWantMultiShape(want *ColumnWant, fields, rows int) (wantExact, sawTemplateExact bool) {
	wantExact = true
	shapeBuf := columnGrow(w.wantTmpBits, (rows+63)>>6)
	w.wantTmpBits = shapeBuf
	for s := range w.counts {
		source := &w.sources[s*fields+want.Col]
		run := &w.counts[s]
		if source.kind == columnPathAbsent {
			continue // absent never matches =, IN, LIKE, <, <=, >, >=
		}
		if source.kind != columnPathScalar {
			wantExact = false
			w.markShapeRun(run)
			continue
		}
		sWords := (run.count + 63) >> 6
		clear(shapeBuf[:sWords])
		view := &w.views[source.view]
		ex, ok := w.matchStream(view, run.first, run.count, want, shapeBuf[:sWords])
		if !ok {
			wantExact = false
			w.markShapeRun(run)
			continue
		}
		if ex && view.isTemplateStream() {
			sawTemplateExact = true
		}
		wantExact = wantExact && ex
		for r := range run.count {
			if shapeBuf[r>>6]&(1<<(uint(r)&63)) != 0 {
				row := int(w.shapeRun[run.at+r])
				w.wantShape[row>>6] |= 1 << (uint(row) & 63)
			}
		}
	}
	return wantExact, sawTemplateExact
}

func (w *ColumnBlockWorkspace) markShapeRun(run *columnShapeRange) {
	for r := range run.count {
		row := int(w.shapeRun[run.at+r])
		w.wantShape[row>>6] |= 1 << (uint(row) & 63)
	}
}

// pickMatched decodes only the surviving rows from a single-shape scalar leaf.
func (w *ColumnBlockWorkspace) pickMatched(
	leaf *CompactPrimaryStripeView, resolvers []UnifiedHoleResolver, first int, exact bool,
) bool {
	if leaf.shapeCount != 1 {
		return false
	}
	w.wantRows = w.wantRows[:0]
	for wi, word := range w.wantKeep {
		base := wi << 6
		for word != 0 {
			tz := bits.TrailingZeros64(word)
			w.wantRows = append(w.wantRows, base+tz)
			word &= word - 1
		}
	}
	if !w.pick(leaf, resolvers, first, w.wantRows) {
		return false
	}
	w.lastExact = exact
	w.lastKeep = nil
	w.lastOffsets = w.wantRows
	return true
}

// loadMatched loads all rows [start, end) after matchLeafWants already opened
// shapes/views, exposing surviving-row bitset and exactness to the visitor.
func (w *ColumnBlockWorkspace) loadMatched(
	leaf *CompactPrimaryStripeView, resolvers []UnifiedHoleResolver, start, end int, kept int, exact bool,
) bool {
	if !w.load(leaf, resolvers, start, end) {
		return false
	}
	w.lastExact = exact
	if kept < end-start {
		w.lastKeep = w.wantKeep
	} else {
		w.lastKeep = nil
	}
	w.lastOffsets = nil
	return true
}

func (v *compactStreamView) isTemplateStream() bool {
	return v.kind == compactStreamStructural && hasStructuralHeader(v.data) && StructuralKind(v.data[3]) == StructuralTemplate
}

// matchStream evaluates want directly on rows [first, first+count) of v,
// setting bit i in dst (already cleared) for every matching or conservative row.
func (w *ColumnBlockWorkspace) matchStream(
	v *compactStreamView, first, count int, want *ColumnWant, dst []uint64,
) (exact, ok bool) {
	if v.isTemplateStream() {
		return w.matchTemplateStream(v.data, first, count, want, dst)
	}
	// For non-template encodings, extract a sound conservative prefix from LIKE.
	var pfxWant ColumnWant
	if want.Op == ColumnWantLike {
		cut := len(want.Pattern)
		for i := range len(want.Pattern) {
			if c := want.Pattern[i]; c == '%' || c == '_' || c == '\\' {
				cut = i
				break
			}
		}
		if cut == 0 {
			return false, false
		}
		pfxWant = ColumnWant{Col: want.Col, Op: ColumnWantPrefix, Value: []byte(want.Pattern[:cut])}
		want = &pfxWant
		var ex, ok bool
		switch v.kind {
		case compactStreamDictionary:
			ex, ok = w.matchDictStream(v, first, count, want, dst)
		case compactStreamAlphabet:
			ex, ok = w.matchAlphabetStream(v, first, count, want, dst)
		case compactStreamFront:
			ex, ok = w.matchFrontStream(v, first, count, want, dst)
		case compactStreamStructural:
			ex, ok = w.matchStructuralStream(v, first, count, want, dst)
		case compactStreamDictFSST:
			ex, ok = w.matchTableDictFSSTStream(v, first, count, want, dst)
		default:
			return false, false
		}
		_ = ex
		return false, ok // always conservative since remainder of LIKE wasn't checked
	}
	if want.Op != ColumnWantEq && want.Op != ColumnWantIn && want.Op != ColumnWantPrefix {
		return false, false
	}
	switch v.kind {
	case compactStreamDictionary:
		return w.matchDictStream(v, first, count, want, dst)
	case compactStreamAlphabet:
		return w.matchAlphabetStream(v, first, count, want, dst)
	case compactStreamFront:
		return w.matchFrontStream(v, first, count, want, dst)
	case compactStreamStructural:
		return w.matchStructuralStream(v, first, count, want, dst)
	case compactStreamDictFSST:
		return w.matchTableDictFSSTStream(v, first, count, want, dst)
	case compactStreamPrefixInt:
		return w.matchPrefixIntStream(v, first, count, want, dst)
	case compactStreamRankAffine:
		return w.matchRankAffineStream(v, first, count, want, dst)
	default:
		return false, false
	}
}

func (w *ColumnBlockWorkspace) matchDictStream(
	v *compactStreamView, first, count int, want *ColumnWant, dst []uint64,
) (exact, ok bool) {
	dc := int(v.dictCount)
	if dc == 0 {
		return true, true
	}
	w.wantDict = columnGrow(w.wantDict, dc)
	exact = true
	anyHit := false
	for id := range dc {
		entry, eok := v.dictionaryEntry(id)
		if !eok {
			return false, false
		}
		m, ex := matchJSONRaw(entry, want)
		w.wantDict[id] = m
		exact = exact && ex
		anyHit = anyHit || m
	}
	if !anyHit {
		return true, true
	}
	w.dictInts = columnGrow(w.dictInts, count)
	if !w.dictionaryCodes(w.dictInts, v, first) {
		return false, false
	}
	for i, code := range w.dictInts {
		if w.wantDict[code] {
			dst[i>>6] |= 1 << (uint(i) & 63)
		}
	}
	return exact, true
}

func (w *ColumnBlockWorkspace) matchAlphabetStream(
	v *compactStreamView, first, count int, want *ColumnWant, dst []uint64,
) (exact, ok bool) {
	alphabet, prefix, suffix, ok := v.alphabetParts()
	if !ok || len(prefix) == 0 || prefix[0] != '"' || len(suffix) == 0 || suffix[len(suffix)-1] != '"' {
		return false, false
	}
	if bytes.IndexByte(alphabet, '\\') >= 0 || bytes.IndexByte(prefix, '\\') >= 0 || bytes.IndexByte(suffix, '\\') >= 0 {
		return false, false
	}
	var codeOf [256]uint8
	for i := range codeOf {
		codeOf[i] = 0xff
	}
	for code, b := range alphabet {
		codeOf[b] = uint8(code)
	}
	pfx := prefix[1:]
	sfx := suffix[:len(suffix)-1]
	width := int(v.width)
	if width <= 0 || width > 8 {
		return false, false
	}

	switch want.Op {
	case ColumnWantEq:
		mid, possible := alphabetTranslateEq(want.Value, pfx, sfx, &codeOf, w.wantTmp[:0])
		w.wantTmp = mid
		if !possible {
			return true, true
		}
		w.scanAlphabetEq(v, first, count, width, mid, dst)
		return true, true

	case ColumnWantPrefix:
		if len(want.Value) <= len(pfx) {
			if bytes.HasPrefix(pfx, want.Value) {
				setAllBits(dst, count)
			}
			return true, true
		}
		if !bytes.HasPrefix(want.Value, pfx) {
			return true, true
		}
		mid, possible := alphabetTranslateSlice(want.Value[len(pfx):], &codeOf, w.wantTmp[:0])
		w.wantTmp = mid
		if !possible {
			return true, true
		}
		w.scanAlphabetPrefix(v, first, count, width, mid, dst)
		return true, true

	case ColumnWantIn:
		w.wantTmp = w.wantTmp[:0]
		var starts [33]int
		nTargets := 0
		for _, val := range want.Values {
			off := len(w.wantTmp)
			next, possible := alphabetTranslateEq(val, pfx, sfx, &codeOf, w.wantTmp)
			if !possible {
				continue
			}
			w.wantTmp = next
			starts[nTargets] = off
			nTargets++
			starts[nTargets] = len(w.wantTmp)
		}
		if nTargets == 0 {
			return true, true
		}
		w.scanAlphabetIn(v, first, count, width, w.wantTmp, starts[:nTargets+1], dst)
		return true, true
	}
	return false, false
}

func alphabetTranslateEq(val, pfx, sfx []byte, codeOf *[256]uint8, dst []byte) ([]byte, bool) {
	if len(val) < len(pfx)+len(sfx) || !bytes.HasPrefix(val, pfx) || !bytes.HasSuffix(val, sfx) {
		return dst, false
	}
	return alphabetTranslateSlice(val[len(pfx):len(val)-len(sfx)], codeOf, dst)
}

func alphabetTranslateSlice(mid []byte, codeOf *[256]uint8, dst []byte) ([]byte, bool) {
	start := len(dst)
	for _, b := range mid {
		c := codeOf[b]
		if c == 0xff {
			return dst[:start], false
		}
		dst = append(dst, c)
	}
	return dst, true
}

func setAllBits(dst []uint64, n int) {
	words := (n + 63) >> 6
	for i := range words {
		dst[i] = math.MaxUint64
	}
	if rem := n & 63; rem != 0 {
		dst[words-1] = (uint64(1) << uint(rem)) - 1
	}
}

func alphabetEqualCodes(data []byte, bit, width int, want []byte) bool {
	for _, wc := range want {
		if uint8(compactReadBits(data, bit, width)) != wc {
			return false
		}
		bit += width
	}
	return true
}

func (w *ColumnBlockWorkspace) scanAlphabetEq(v *compactStreamView, first, count, width int, want []byte, dst []uint64) {
	for at := 0; at < count; {
		block, skip := (first+at)/compactStreamRestart, (first+at)%compactStreamRestart
		base, lengths, bit, rows, lw := v.alphabetBlock(block)
		stop := min(rows, skip+count-at)
		for r := range stop {
			rlen := int(base + compactReadBits(lengths, r*lw, lw))
			if r >= skip {
				if rlen == len(want) && alphabetEqualCodes(v.data, bit, width, want) {
					idx := at + r - skip
					dst[idx>>6] |= 1 << (uint(idx) & 63)
				}
			}
			bit += rlen * width
		}
		at += stop - skip
	}
}

func (w *ColumnBlockWorkspace) scanAlphabetPrefix(v *compactStreamView, first, count, width int, want []byte, dst []uint64) {
	for at := 0; at < count; {
		block, skip := (first+at)/compactStreamRestart, (first+at)%compactStreamRestart
		base, lengths, bit, rows, lw := v.alphabetBlock(block)
		stop := min(rows, skip+count-at)
		for r := range stop {
			rlen := int(base + compactReadBits(lengths, r*lw, lw))
			if r >= skip {
				if rlen >= len(want) && alphabetEqualCodes(v.data, bit, width, want) {
					idx := at + r - skip
					dst[idx>>6] |= 1 << (uint(idx) & 63)
				}
			}
			bit += rlen * width
		}
		at += stop - skip
	}
}

func (w *ColumnBlockWorkspace) scanAlphabetIn(v *compactStreamView, first, count, width int, buf []byte, starts []int, dst []uint64) {
	nTargets := len(starts) - 1
	for at := 0; at < count; {
		block, skip := (first+at)/compactStreamRestart, (first+at)%compactStreamRestart
		base, lengths, bit, rows, lw := v.alphabetBlock(block)
		stop := min(rows, skip+count-at)
		for r := range stop {
			rlen := int(base + compactReadBits(lengths, r*lw, lw))
			if r >= skip {
				for ti := range nTargets {
					t := buf[starts[ti]:starts[ti+1]]
					if rlen == len(t) && alphabetEqualCodes(v.data, bit, width, t) {
						idx := at + r - skip
						dst[idx>>6] |= 1 << (uint(idx) & 63)
						break
					}
				}
			}
			bit += rlen * width
		}
		at += stop - skip
	}
}

func (w *ColumnBlockWorkspace) matchFrontStream(
	v *compactStreamView, first, count int, want *ColumnWant, dst []uint64,
) (exact, ok bool) {
	rowBuf := w.wantTmp[:0]
	cursor := 0
	exact = true
	k := 0
	for row := first &^ (compactStreamRestart - 1); k < count; row++ {
		var prefix, suffix uint64
		if row%compactStreamRestart == 0 {
			at := row / compactStreamRestart * 4
			if at+4 > len(v.data) {
				return false, false
			}
			offset := binary.LittleEndian.Uint32(v.data[at:])
			if uint64(offset) > uint64(len(v.data)) {
				return false, false
			}
			cursor = int(offset)
			length, n, vok := readCompactUvarint(v.data[cursor:])
			if !vok {
				return false, false
			}
			cursor += n
			suffix = length
		} else {
			if cursor >= len(v.data) {
				return false, false
			}
			packed := v.data[cursor]
			cursor++
			prefix, suffix = uint64(packed>>4), uint64(packed&15)
			if packed == 0xff {
				var n int
				var vok bool
				if prefix, n, vok = readCompactUvarint(v.data[cursor:]); !vok {
					return false, false
				}
				cursor += n
				if suffix, n, vok = readCompactUvarint(v.data[cursor:]); !vok {
					return false, false
				}
				cursor += n
			}
		}
		if prefix > uint64(len(rowBuf)) || suffix > uint64(len(v.data)-cursor) {
			return false, false
		}
		rowBuf = append(rowBuf[:prefix], v.data[cursor:cursor+int(suffix)]...)
		cursor += int(suffix)
		if row >= first {
			m, ex := matchJSONRaw(rowBuf, want)
			exact = exact && ex
			if m {
				dst[k>>6] |= 1 << (uint(k) & 63)
			}
			k++
		}
	}
	w.wantTmp = rowBuf
	return exact, true
}
