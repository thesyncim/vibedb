package storeio

import (
	"bytes"
	"encoding/binary"
	"math/bits"
	"strconv"

	"github.com/thesyncim/vibecodec/structural"
	"github.com/thesyncim/vibecodec/templatepage"
)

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

func uuidCaseAllowed(caseMode uint8, caseBits []byte, row int, upper bool) bool {
	switch caseMode {
	case 0:
		return !upper
	case 1:
		return upper
	default:
		return ((caseBits[row>>3]>>(uint(row)&7))&1 != 0) == upper
	}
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
	switch want.Op {
	case ColumnWantEq:
		return matchUUIDEq(data, caseMode, caseBits, first, count, want.Value, dst)
	case ColumnWantIn:
		return matchUUIDIn(data, caseMode, caseBits, first, count, want.Values, dst)
	case ColumnWantPrefix:
		return matchUUIDPrefix(data, caseMode, caseBits, first, count, want.Value, dst)
	}
	return false, false
}

func matchUUIDEq(data []byte, caseMode uint8, caseBits []byte, first, count int, val []byte, dst []uint64) (exact, ok bool) {
	var raw [16]byte
	upper, parsed := structural.ParseUUIDStrict(raw[:], val)
	if !parsed || (caseMode == 0 && upper) || (caseMode == 1 && !upper) {
		return true, true
	}
	for i := range count {
		r := first + i
		if uuidCaseAllowed(caseMode, caseBits, r, upper) && bytes.Equal(data[r*16:r*16+16], raw[:]) {
			dst[i>>6] |= 1 << (uint(i) & 63)
		}
	}
	return true, true
}

func matchUUIDIn(data []byte, caseMode uint8, caseBits []byte, first, count int, vals [][]byte, dst []uint64) (exact, ok bool) {
	var raws [32][16]byte
	var uppers [32]bool
	nTargets := 0
	for _, val := range vals {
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
			if uuidCaseAllowed(caseMode, caseBits, r, uppers[ti]) && bytes.Equal(row, raws[ti][:]) {
				dst[i>>6] |= 1 << (uint(i) & 63)
				break
			}
		}
	}
	return true, true
}

func matchUUIDPrefix(data []byte, caseMode uint8, caseBits []byte, first, count int, pfx []byte, dst []uint64) (exact, ok bool) {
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
		if sawLower && !uuidCaseAllowed(caseMode, caseBits, r, false) || sawUpper && !uuidCaseAllowed(caseMode, caseBits, r, true) {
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
