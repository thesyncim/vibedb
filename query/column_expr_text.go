package query

import (
	"github.com/thesyncim/vibeexpr/sqltext"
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
	start, oldCap := len(e.foldBuf), cap(e.foldBuf)
	buf, changed := sqltext.AppendCaseBytes(e.foldBuf, s, !upper)
	if !changed {
		return colString{text: s}
	}
	e.foldBuf = buf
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
