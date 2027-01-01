package storeio

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/bits"
	"strconv"

	"github.com/thesyncim/vibecodec/structural"
	"github.com/thesyncim/vibecodec/templatepage"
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
	for i := range words {
		w.wantKeep[i] = math.MaxUint64
	}
	if rem := rows & 63; rem != 0 {
		w.wantKeep[words-1] = (uint64(1) << uint(rem)) - 1
	}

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
		wantExact := true
		wantHandled := false
		if len(w.counts) == 1 {
			source := &w.sources[want.Col]
			if source.kind == columnPathAbsent {
				clear(w.wantKeep)
				return 0, true, true
			}
			if source.kind != columnPathScalar {
				allExact = false
				continue
			}
			view := &w.views[source.view]
			var ex, ok bool
			ex, ok = w.matchStream(view, w.counts[0].first, rows, want, w.wantShape)
			if !ok {
				allExact = false
				continue
			}
			if ex && view.isTemplateStream() {
				sawTemplateExact = true
			}
			wantHandled = true
			wantExact = ex
		} else {
			wantHandled = true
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
					for r := range run.count {
						row := int(w.shapeRun[run.at+r])
						w.wantShape[row>>6] |= 1 << (uint(row) & 63)
					}
					continue
				}
				sWords := (run.count + 63) >> 6
				clear(shapeBuf[:sWords])
				view := &w.views[source.view]
				ex, ok := w.matchStream(view, run.first, run.count, want, shapeBuf[:sWords])
				if !ok {
					wantExact = false
					for r := range run.count {
						row := int(w.shapeRun[run.at+r])
						w.wantShape[row>>6] |= 1 << (uint(row) & 63)
					}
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
		}
		if !wantHandled {
			allExact = false
			continue
		}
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

func (w *ColumnBlockWorkspace) matchStructuralStream(
	v *compactStreamView, first, count int, want *ColumnWant, dst []uint64,
) (exact, ok bool) {
	src := v.data
	if !hasStructuralHeader(src) {
		return false, false
	}
	switch StructuralKind(src[3]) {
	case StructuralUUID:
		return w.matchUUIDStream(src, first, count, want, dst)
	case StructuralFSST:
		rows := binary.LittleEndian.Uint32(src[4:8])
		if rows > structuralMaxRows || first < 0 || first > int(rows)-count {
			return false, false
		}
		decoder, offsets, data, handled, err := lookupOrCacheFSSTDecoderInto(src[structuralHdrLen:], int(rows), &w.symbols)
		if err != nil || !handled {
			return false, false
		}
		return w.matchFSSTCodes(&decoder.syms, &decoder.lens, offsets, data, first, count, want, dst)
	case StructuralTemplate:
		return w.matchTemplateStream(src, first, count, want, dst)
	default:
		return false, false
	}
}

func templateMayHaveEscape(p *templatepage.Page, tpl *templatepage.Template) bool {
	if bytes.IndexByte(p.Bytes(), '\\') < 0 {
		return false
	}
	defer clear(tpl.Literals[:cap(tpl.Literals)])
	for t := range p.TemplateCount() {
		if !p.TemplateInto(t, tpl) {
			return true
		}
		for _, lit := range tpl.Literals {
			if bytes.IndexByte(lit, '\\') >= 0 {
				return true
			}
		}
		for i := range tpl.NumParts {
			pd := &tpl.Parts[i]
			switch pd.Kind {
			case templatepage.PartUint, templatepage.PartInt, templatepage.PartHex:
				continue
			case templatepage.PartDict, templatepage.PartRaw:
				if bytes.IndexByte(p.Bytes()[pd.StreamOff:pd.StreamOff+pd.StreamLen], '\\') >= 0 {
					return true
				}
			default:
				return true
			}
		}
	}
	return false
}

func toTemplatePredicate(want *ColumnWant, pfxBuf *[]byte, predBuf *[]templatepage.Predicate) (templatepage.Predicate, bool) {
	switch want.Op {
	case ColumnWantEq:
		return templatepage.Eq(want.Value), true
	case ColumnWantIn:
		return templatepage.In(want.Values...), true
	case ColumnWantPrefix:
		buf := *pfxBuf
		buf = append(buf[:0], want.Value...)
		buf = append(buf, '%')
		*pfxBuf = buf
		return templatepage.Like(string(buf)), true
	case ColumnWantLike:
		return templatepage.Like(want.Pattern), true
	case ColumnWantLT:
		return templatepage.LT(want.Value), true
	case ColumnWantLE:
		return templatepage.LE(want.Value), true
	case ColumnWantGT:
		return templatepage.GT(want.Value), true
	case ColumnWantGE:
		return templatepage.GE(want.Value), true
	case ColumnWantAnd, ColumnWantOr:
		start := len(*predBuf)
		for i := range want.Children {
			kp, ok := toTemplatePredicate(&want.Children[i], pfxBuf, predBuf)
			if !ok {
				return templatepage.Predicate{}, false
			}
			*predBuf = append(*predBuf, kp)
		}
		kids := (*predBuf)[start:len(*predBuf):len(*predBuf)]
		if want.Op == ColumnWantOr {
			return templatepage.Or(kids...), true
		}
		return templatepage.And(kids...), true
	default:
		return templatepage.Predicate{}, false
	}
}

func (w *ColumnBlockWorkspace) matchTemplateStream(
	src []byte, first, count int, want *ColumnWant, dst []uint64,
) (exact, ok bool) {
	rows := binary.LittleEndian.Uint32(src[4:8])
	if rows > structuralMaxRows || first < 0 || first > int(rows)-count {
		return false, false
	}
	if w.tplPage == nil {
		w.tplPage = new(templatepage.Page)
	}
	if err := templatepage.OpenInto(w.tplPage, src[structuralHdrLen:]); err != nil || w.tplPage.RowCount() != int(rows) {
		return false, false
	}
	if templateMayHaveEscape(w.tplPage, &w.tplScratch) {
		return false, false
	}
	if want.Op == ColumnWantPrefix && bytes.IndexAny(want.Value, "%_\\") >= 0 {
		return false, false
	}
	w.tplPreds = w.tplPreds[:0]
	pred, pok := toTemplatePredicate(want, &w.wantTmp, &w.tplPreds)
	if !pok {
		return false, false
	}
	if w.tplFilter == nil {
		w.tplFilter = new(templatepage.FilterScratch)
	}
	if first == 0 && count == int(rows) {
		ex, err := w.tplPage.EvalPredicate(pred, dst, w.tplFilter)
		if err != nil {
			return false, false
		}
		return ex, true
	}
	words := templatepage.BitsetWords(int(rows))
	w.wantTplBits = columnGrow(w.wantTplBits, words)
	ex, err := w.tplPage.EvalPredicate(pred, w.wantTplBits, w.tplFilter)
	if err != nil {
		return false, false
	}
	for i := range count {
		r := first + i
		if w.wantTplBits[r>>6]&(1<<(uint(r)&63)) != 0 {
			dst[i>>6] |= 1 << (uint(i) & 63)
		}
	}
	return ex, true
}

func (w *ColumnBlockWorkspace) matchTableDictFSSTStream(
	v *compactStreamView, first, count int, want *ColumnWant, dst []uint64,
) (exact, ok bool) {
	var column TableDictFSSTColumn
	if v.dict == nil || !v.dict.openFSSTColumnAdmitted(v.data, &column) ||
		first < 0 || first > column.rows-count {
		return false, false
	}
	return w.matchFSSTCodes(&column.dec.syms, &column.dec.lens, column.idx, column.data, first, count, want, dst)
}

func (w *ColumnBlockWorkspace) matchUUIDStream(
	src []byte, first, count int, want *ColumnWant, dst []uint64,
) (exact, ok bool) {
	var col StructuralColumn
	if col.open(src, false) != nil || first < 0 || first+count > col.rows {
		return false, false
	}
	caseMode := col.inner.UUIDCaseMode()
	caseBits := col.inner.UUIDCaseBits()
	data := col.uuidData
	caseOK := func(row int, upper bool) bool {
		switch caseMode {
		case 0:
			return !upper
		case 1:
			return upper
		default:
			return ((caseBits[row>>3]>>(uint(row)&7))&1 != 0) == upper
		}
	}
	switch want.Op {
	case ColumnWantEq:
		var raw [16]byte
		upper, parsed := structural.ParseUUIDStrict(raw[:], want.Value)
		if !parsed || (caseMode == 0 && upper) || (caseMode == 1 && !upper) {
			return true, true
		}
		for i := range count {
			r := first + i
			if caseOK(r, upper) && bytes.Equal(data[r*16:r*16+16], raw[:]) {
				dst[i>>6] |= 1 << (uint(i) & 63)
			}
		}
		return true, true

	case ColumnWantIn:
		var raws [32][16]byte
		var uppers [32]bool
		nTargets := 0
		for _, val := range want.Values {
			if nTargets >= len(raws) {
				return false, false
			}
			upper, parsed := structural.ParseUUIDStrict(raws[nTargets][:], val)
			if !parsed || (caseMode == 0 && upper) || (caseMode == 1 && !upper) {
				continue
			}
			uppers[nTargets] = upper
			nTargets++
		}
		if nTargets == 0 {
			return true, true
		}
		for i := range count {
			r := first + i
			row := data[r*16 : r*16+16]
			for ti := range nTargets {
				if caseOK(r, uppers[ti]) && bytes.Equal(row, raws[ti][:]) {
					dst[i>>6] |= 1 << (uint(i) & 63)
					break
				}
			}
		}
		return true, true

	case ColumnWantPrefix:
		pfx := want.Value
		if len(pfx) > 36 {
			return true, true
		}
		var nibs [32]uint8
		nNib := 0
		sawLower, sawUpper := false, false
		for pos, ch := range pfx {
			if pos == 8 || pos == 13 || pos == 18 || pos == 23 {
				if ch != '-' {
					return true, true
				}
				continue
			}
			switch {
			case ch >= '0' && ch <= '9':
				nibs[nNib] = ch - '0'
			case ch >= 'a' && ch <= 'f':
				nibs[nNib] = ch - 'a' + 10
				sawLower = true
			case ch >= 'A' && ch <= 'F':
				nibs[nNib] = ch - 'A' + 10
				sawUpper = true
			default:
				return true, true
			}
			nNib++
		}
		if sawLower && sawUpper {
			return true, true
		}
		if (caseMode == 0 && sawUpper) || (caseMode == 1 && sawLower) {
			return true, true
		}
		for i := range count {
			r := first + i
			if sawLower && !caseOK(r, false) || sawUpper && !caseOK(r, true) {
				continue
			}
			row := data[r*16 : r*16+16]
			match := true
			for ni := range nNib {
				b := row[ni>>1]
				var nib uint8
				if ni&1 == 0 {
					nib = b >> 4
				} else {
					nib = b & 0x0f
				}
				if nib != nibs[ni] {
					match = false
					break
				}
			}
			if match {
				dst[i>>6] |= 1 << (uint(i) & 63)
			}
		}
		return true, true
	}
	return false, false
}

// fsstSymHasBackslash reports whether any of the lowest ln bytes of sym is '\\'.
func fsstSymHasBackslash(sym uint64, ln uint8) bool {
	if ln == 0 {
		return false
	}
	mask := uint64(0xffffffffffffffff)
	if ln < 8 {
		mask = (uint64(1) << (uint(ln) * 8)) - 1
	}
	x := (sym ^ 0x5c5c5c5c5c5c5c5c) & mask
	return (x-0x0101010101010101)&^x&0x8080808080808080&mask != 0
}

// matchFSSTCodes evaluates =, IN, or LIKE prefix directly over compressed FSST
// codes by matching each symbol's bytes against the target(s) without writing
// decoded output. Rows containing '\\' are kept conservatively.
func (w *ColumnBlockWorkspace) matchFSSTCodes(
	symbols *[256]uint64, lengths *[256]uint8,
	offsets rawOffsetIndex, data []byte, first, count int,
	want *ColumnWant, dst []uint64,
) (exact, ok bool) {
	if count == 0 {
		return true, true
	}
	at, _, err := offsets.rowSpan(first, len(data))
	if err != nil {
		return false, false
	}
	if want.Op == ColumnWantIn {
		return w.matchFSSTCodesIn(symbols, lengths, offsets, data, at, first, count, want.Values, dst)
	}
	q := append(w.wantTmp[:0], want.Value...)
	w.wantTmp = q
	isPrefix := want.Op == ColumnWantPrefix
	exact = true
	for i := range count {
		var size int
		switch row := first + i; offsets.lenWidth {
		case 1:
			size = int(offsets.lens[row])
		case 2:
			size = int(binary.LittleEndian.Uint16(offsets.lens[2*row:]))
		default:
			size = int(binary.LittleEndian.Uint32(offsets.lens[4*row:]))
		}
		if size > len(data)-at {
			return false, false
		}
		codes := data[at : at+size]
		at += size
		pos, matched, rowExact := 0, true, true
		for j := 0; j < len(codes); j++ {
			c := codes[j]
			if c == fsstEscapeCode {
				j++
				if j >= len(codes) {
					return false, false
				}
				b := codes[j]
				if b == '\\' {
					rowExact = false
					break
				}
				if pos >= len(q) || q[pos] != b {
					matched = false
					break
				}
				pos++
				if isPrefix && pos == len(q) {
					break
				}
				continue
			}
			sym := symbols[c]
			lnU8 := lengths[c]
			if fsstSymHasBackslash(sym, lnU8) {
				rowExact = false
				break
			}
			ln := int(lnU8)
			if !isPrefix && pos+ln > len(q) {
				matched = false
				break
			}
			take := min(ln, len(q)-pos)
			for k := range take {
				if byte(sym>>(uint(k)*8)) != q[pos+k] {
					matched = false
					break
				}
			}
			if !matched {
				break
			}
			pos += take
			if isPrefix && pos == len(q) {
				break
			}
		}
		if !rowExact {
			exact = false
			dst[i>>6] |= 1 << (uint(i) & 63)
			continue
		}
		if matched && pos == len(q) {
			dst[i>>6] |= 1 << (uint(i) & 63)
		}
	}
	return exact, true
}

func (w *ColumnBlockWorkspace) matchFSSTCodesIn(
	symbols *[256]uint64, lengths *[256]uint8,
	offsets rawOffsetIndex, data []byte, at, first, count int,
	values [][]byte, dst []uint64,
) (exact, ok bool) {
	nTargets := len(values)
	if nTargets > 32 {
		return false, false
	}
	q := w.wantTmp[:0]
	var starts [33]int
	for ti, val := range values {
		starts[ti] = len(q)
		q = append(q, val...)
	}
	starts[nTargets] = len(q)
	w.wantTmp = q
	allMask := (uint32(1) << uint(nTargets)) - 1
	exact = true
	for i := range count {
		var size int
		switch row := first + i; offsets.lenWidth {
		case 1:
			size = int(offsets.lens[row])
		case 2:
			size = int(binary.LittleEndian.Uint16(offsets.lens[2*row:]))
		default:
			size = int(binary.LittleEndian.Uint32(offsets.lens[4*row:]))
		}
		if size > len(data)-at {
			return false, false
		}
		codes := data[at : at+size]
		at += size
		alive := allMask
		pos := 0
		rowExact := true
		for j := 0; j < len(codes) && alive != 0; j++ {
			c := codes[j]
			if c == fsstEscapeCode {
				j++
				if j >= len(codes) {
					return false, false
				}
				b := codes[j]
				if b == '\\' {
					rowExact = false
					break
				}
				for m := alive; m != 0; m &= m - 1 {
					ti := bits.TrailingZeros32(m)
					t := q[starts[ti]:starts[ti+1]]
					if pos >= len(t) || t[pos] != b {
						alive &^= 1 << uint(ti)
					}
				}
				pos++
				continue
			}
			sym := symbols[c]
			lnU8 := lengths[c]
			if fsstSymHasBackslash(sym, lnU8) {
				rowExact = false
				break
			}
			ln := int(lnU8)
			for m := alive; m != 0; m &= m - 1 {
				ti := bits.TrailingZeros32(m)
				t := q[starts[ti]:starts[ti+1]]
				if pos+ln > len(t) {
					alive &^= 1 << uint(ti)
					continue
				}
				for k := range ln {
					if byte(sym>>(uint(k)*8)) != t[pos+k] {
						alive &^= 1 << uint(ti)
						break
					}
				}
			}
			pos += ln
		}
		if !rowExact {
			exact = false
			dst[i>>6] |= 1 << (uint(i) & 63)
			continue
		}
		for m := alive; m != 0; m &= m - 1 {
			ti := bits.TrailingZeros32(m)
			if pos == starts[ti+1]-starts[ti] {
				dst[i>>6] |= 1 << (uint(i) & 63)
				break
			}
		}
	}
	return exact, true
}

func prefixIntAffixes(v *compactStreamView) (pfx, sfx []byte, width int, ok bool) {
	prefix, pOK := v.dictionaryEntry(0)
	suffix, sOK := v.dictionaryEntry(1)
	if !pOK || !sOK || len(v.data) < 2 || v.data[0]&1 == 0 {
		return nil, nil, 0, false
	}
	if len(prefix) == 0 || prefix[0] != '"' || len(suffix) == 0 || suffix[len(suffix)-1] != '"' ||
		bytes.IndexByte(prefix, '\\') >= 0 || bytes.IndexByte(suffix, '\\') >= 0 {
		return nil, nil, 0, false
	}
	return prefix[1:], suffix[:len(suffix)-1], int(v.data[1]), true
}

func parsePrefixIntTarget(pfx, sfx []byte, width int, target []byte) (int64, bool) {
	if len(target) < len(pfx)+len(sfx)+1 || !bytes.HasPrefix(target, pfx) || !bytes.HasSuffix(target, sfx) {
		return 0, false
	}
	mid := target[len(pfx) : len(target)-len(sfx)]
	val, err := strconv.ParseUint(string(mid), 10, 63)
	if err != nil {
		return 0, false
	}
	var chk [64]byte
	if len(pfx)+len(sfx)+max(width, 20)+2 > len(chk) {
		return 0, false
	}
	out := append(chk[:0], pfx...)
	var dig [20]byte
	text := strconv.AppendUint(dig[:0], val, 10)
	for range width - len(text) {
		out = append(out, '0')
	}
	out = append(append(out, text...), sfx...)
	if !bytes.Equal(out, target) {
		return 0, false
	}
	return int64(val), true
}

func (w *ColumnBlockWorkspace) matchPrefixIntStream(
	v *compactStreamView, first, count int, want *ColumnWant, dst []uint64,
) (exact, ok bool) {
	if want.Op == ColumnWantPrefix {
		return false, false
	}
	pfx, sfx, width, aok := prefixIntAffixes(v)
	if !aok {
		return false, false
	}
	var targets [32]int64
	nTargets := 0
	if want.Op == ColumnWantEq {
		if val, tok := parsePrefixIntTarget(pfx, sfx, width, want.Value); tok {
			targets[0] = val
			nTargets = 1
		}
	} else {
		for _, raw := range want.Values {
			if nTargets >= len(targets) {
				return false, false
			}
			if val, tok := parsePrefixIntTarget(pfx, sfx, width, raw); tok {
				targets[nTargets] = val
				nTargets++
			}
		}
	}
	if nTargets == 0 {
		return true, true
	}
	w.dictInts = columnGrow(w.dictInts, count)
	switch {
	case v.data[0]&2 != 0:
		if len(v.data) != 18 {
			return false, false
		}
		base := int64(binary.LittleEndian.Uint64(v.data[2:]))
		step := int64(binary.LittleEndian.Uint64(v.data[10:]))
		for i := range count {
			val := base + step*int64(first+i)
			for ti := range nTargets {
				if val == targets[ti] {
					dst[i>>6] |= 1 << (uint(i) & 63)
					break
				}
			}
		}
		return true, true
	case v.data[0]&4 != 0:
		if !packedDeltaInts(w.dictInts, v.data, int(v.count), first, 2) {
			return false, false
		}
	default:
		if !varintDeltaInts(w.dictInts, v.data, int(v.count), first, 2) {
			return false, false
		}
	}
	for i, val := range w.dictInts {
		for ti := range nTargets {
			if val == targets[ti] {
				dst[i>>6] |= 1 << (uint(i) & 63)
				break
			}
		}
	}
	return true, true
}

func (w *ColumnBlockWorkspace) matchRankAffineStream(
	v *compactStreamView, first, count int, want *ColumnWant, dst []uint64,
) (exact, ok bool) {
	// RankAffine values depend on leaf row rank (not shape ordinal); fall back
	// conservatively on multi-shape leaves.
	if len(w.counts) != 1 || want.Op == ColumnWantPrefix {
		return false, false
	}
	pfx, sfx, width, aok := prefixIntAffixes(v)
	if !aok || len(v.data) != 18 {
		return false, false
	}
	base := int64(binary.LittleEndian.Uint64(v.data[2:]))
	step := int64(binary.LittleEndian.Uint64(v.data[10:]))
	checkOne := func(target []byte) {
		val, tok := parsePrefixIntTarget(pfx, sfx, width, target)
		if !tok {
			return
		}
		if step == 0 {
			if val == base {
				setAllBits(dst, count)
			}
			return
		}
		diff := val - base
		if diff%step != 0 {
			return
		}
		row := diff / step
		if row >= int64(first) && row < int64(first+count) {
			i := int(row - int64(first))
			dst[i>>6] |= 1 << (uint(i) & 63)
		}
	}
	if want.Op == ColumnWantEq {
		checkOne(want.Value)
	} else {
		for _, val := range want.Values {
			checkOne(val)
		}
	}
	return true, true
}
