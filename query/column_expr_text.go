package query

import (
	"encoding/binary"
	"unicode"
	"unicode/utf8"
)

// evalLines is evalVerdicts for LIKE on strings that are stored in one piece. It
// looks for the pattern's longest part in all of them at once.
func (e *colExpr) evalLines(rows int, x *colVec) *colVec {
	n := e.begin(rows, x)
	e.verd = colGrow(e.verd, len(x.lines.spans))
	miss, hit := colBit(e.negated), colBit(!e.negated)
	for i := range e.verd {
		e.verd[i] = miss
	}
	data, spans, anchor := x.lines.data, x.lines.spans, e.like.anchor
	l := &e.like
	exact := l.pattern == "" && len(l.parts) == 1 && len(anchor) > 0
	prefix := l.pattern == "" && len(l.parts) == 2 && len(l.parts[1]) == 0 && len(anchor) > 0
	for row, at := 0, int(spans[0].Start); ; row++ {
		next := textIndex(data[at:], anchor)
		if next < 0 {
			break
		}
		for at += next; int(spans[row].End) <= at; row++ {
		}
		switch {
		case l.contains:
			e.verd[row] = hit
		case prefix:
			if at == int(spans[row].Start)+1 {
				e.verd[row] = hit
			}
		case exact:
			if at == int(spans[row].Start)+1 && at+len(anchor) == int(spans[row].End)-1 {
				e.verd[row] = hit
			}
		default:
			if likeMatchFast(l, x.lines.text(row)) {
				e.verd[row] = hit
			}
		}
		if at = int(spans[row].End); row == len(spans)-1 {
			break
		}
	}
	for r, code := range x.ints[:n] {
		e.ints[r] = e.verd[code]
	}
	return e.finish(x, n)
}

// likeMatchFast matches a compiled LIKE pattern using 4-byte prefix/suffix
// fast rejection before scanning middle segments.
func likeMatchFast(l *colLike, s []byte) bool {
	if l.pattern != "" {
		return likeMatchBytes(l.pattern, s, false)
	}
	last := len(l.parts) - 1
	if last == 0 {
		return bytesEqual4(s, l.parts[0])
	}
	p0, pLast := l.parts[0], l.parts[last]
	if last == 1 {
		if len(pLast) == 0 {
			return bytesHasPrefix4(s, p0)
		}
		if len(p0) == 0 {
			return bytesHasSuffix4(s, pLast)
		}
		return len(s) >= len(p0)+len(pLast) && bytesHasPrefix4(s, p0) && bytesHasSuffix4(s[len(p0):], pLast)
	}
	if !bytesHasPrefix4(s, p0) {
		return false
	}
	s = s[len(p0):]
	if !bytesHasSuffix4(s, pLast) {
		return false
	}
	s = s[:len(s)-len(pLast)]
	for _, part := range l.parts[1:last] {
		at := textIndex(s, part)
		if at < 0 {
			return false
		}
		s = s[at+len(part):]
	}
	return true
}

func (e *colExpr) foldOne(dictIdx int, s []byte, upper bool, grew *bool) colString {
	var orAll, mask uint64
	i := 0
	if upper {
		for ; i+8 <= len(s); i += 8 {
			w := binary.LittleEndian.Uint64(s[i:])
			orAll |= w
			mask |= (w + 0x1f1f1f1f1f1f1f1f) ^ (w + 0x0505050505050505)
		}
	} else {
		for ; i+8 <= len(s); i += 8 {
			w := binary.LittleEndian.Uint64(s[i:])
			orAll |= w
			mask |= (w + 0x3f3f3f3f3f3f3f3f) ^ (w + 0x2525252525252525)
		}
	}
	if orAll&0x8080808080808080 != 0 {
		return e.foldUnicode(dictIdx, s, upper, grew)
	}
	needsFold := mask&0x8080808080808080 != 0
	for ; i < len(s); i++ {
		c := s[i]
		if c >= utf8.RuneSelf {
			return e.foldUnicode(dictIdx, s, upper, grew)
		}
		if upper {
			if c >= 'a' && c <= 'z' {
				needsFold = true
			}
		} else if c >= 'A' && c <= 'Z' {
			needsFold = true
		}
	}
	if !needsFold {
		return colString{text: s}
	}
	start := len(e.foldBuf)
	end := start + len(s)
	if end > cap(e.foldBuf) {
		newCap := max(cap(e.foldBuf)*2, end+64)
		grown := make([]byte, start, newCap)
		copy(grown, e.foldBuf)
		e.foldBuf = grown
		*grew = true
	}
	e.foldBuf = e.foldBuf[:end]
	dst := e.foldBuf[start:end:end]
	j := 0
	if upper {
		for ; j+8 <= len(s); j += 8 {
			w := binary.LittleEndian.Uint64(s[j:])
			m := ((w + 0x1f1f1f1f1f1f1f1f) ^ (w + 0x0505050505050505)) & 0x8080808080808080
			binary.LittleEndian.PutUint64(dst[j:], w&^(m>>2))
		}
		for ; j < len(s); j++ {
			c := s[j]
			if c >= 'a' && c <= 'z' {
				c -= 'a' - 'A'
			}
			dst[j] = c
		}
	} else {
		for ; j+8 <= len(s); j += 8 {
			w := binary.LittleEndian.Uint64(s[j:])
			m := ((w + 0x3f3f3f3f3f3f3f3f) ^ (w + 0x2525252525252525)) & 0x8080808080808080
			binary.LittleEndian.PutUint64(dst[j:], w|(m>>2))
		}
		for ; j < len(s); j++ {
			c := s[j]
			if c >= 'A' && c <= 'Z' {
				c += 'a' - 'A'
			}
			dst[j] = c
		}
	}
	return e.foldedString(dictIdx, start)
}

// Unicode case mappings can change encoded length. Record offsets just as
// for ASCII so a later buffer growth can rebase all dictionary views.
func (e *colExpr) foldUnicode(dictIdx int, s []byte, upper bool, grew *bool) colString {
	start, oldCap := len(e.foldBuf), cap(e.foldBuf)
	for len(s) > 0 {
		r, n := utf8.DecodeRune(s)
		s = s[n:]
		if upper {
			r = unicode.ToUpper(r)
		} else {
			r = unicode.ToLower(r)
		}
		e.foldBuf = utf8.AppendRune(e.foldBuf, r)
	}
	if cap(e.foldBuf) != oldCap {
		*grew = true
	}
	return e.foldedString(dictIdx, start)
}

func (e *colExpr) foldedString(dictIdx, start int) colString {
	end := len(e.foldBuf)
	e.foldRefs = append(e.foldRefs, colFoldRef{
		dictIdx: int32(dictIdx),
		start:   int32(start),
		end:     int32(end),
	})
	return colString{text: e.foldBuf[start:end:end]}
}

func (e *colExpr) evalFold(rows int, x *colVec) *colVec {
	n := e.begin(rows, x)
	upper := e.op == colOpUpper
	e.foldBuf = e.foldBuf[:0]
	e.foldRefs = e.foldRefs[:0]
	grew := false
	if len(x.dict) > n {
		e.dict = colGrow(e.dict, n)
		for r, code := range x.ints[:n] {
			e.ints[r], e.dict[r] = int64(r), colString{}
			if x.nulls == nil || !x.nulls[r] {
				e.dict[r] = e.foldOne(r, x.dict[code].text, upper, &grew)
			}
		}
	} else {
		e.dict = colGrow(e.dict, len(x.dict))
		for i := range x.dict {
			e.dict[i] = e.foldOne(i, x.dict[i].text, upper, &grew)
		}
		copy(e.ints, x.ints[:n])
	}
	if grew {
		buf := e.foldBuf
		for _, ref := range e.foldRefs {
			e.dict[ref.dictIdx].text = buf[ref.start:ref.end:ref.end]
		}
	}
	out := e.finish(x, n)
	out.dict = e.dict
	return out
}
