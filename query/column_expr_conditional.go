package query

import (
	"bytes"
	"math"
	"strings"

	"github.com/thesyncim/vibejson/x/byteview"
)

// evalLogic folds AND and OR over three-valued operands.
func (e *colExpr) evalLogic(b *colBatch) (*colVec, error) {
	e.ints = colGrow(e.ints, b.n)
	e.nulls = colGrow(e.nulls, b.n)
	decided := colBit(e.op == colOpOr) // the value that settles the result
	unknown := false
	for i, kid := range e.kids {
		x, err := kid.eval(b)
		if err != nil {
			return nil, err
		}
		m := x.mask()
		if i == 0 {
			for r := range e.ints {
				e.ints[r] = x.ints[r&m]
			}
			clear(e.nulls)
			if x.nulls != nil {
				unknown = true
				for r := range e.nulls {
					e.nulls[r] = x.nulls[r&m]
				}
			}
			continue
		}
		if !unknown && x.nulls == nil {
			if e.op == colOpAnd {
				for r := range e.ints {
					e.ints[r] &= x.ints[r&m]
				}
			} else {
				for r := range e.ints {
					e.ints[r] |= x.ints[r&m]
				}
			}
			continue
		}
		unknown = true
		for r := range e.ints {
			null := x.null(r)
			if !e.nulls[r] && e.ints[r] == decided || !null && x.ints[r&m] == decided {
				e.ints[r], e.nulls[r] = decided, false
			} else {
				e.ints[r], e.nulls[r] = decided^1, e.nulls[r] || null
			}
		}
	}
	e.out = colVec{ints: e.ints}
	if unknown {
		e.out.nulls = e.nulls
	}
	return &e.out, nil
}

func (e *colExpr) evalIn(b *colBatch) (*colVec, error) {
	x, err := e.kids[0].eval(b)
	if err != nil {
		return nil, err
	}
	hasNull := false
	for i := range e.list {
		hasNull = hasNull || e.list[i].konstN
	}
	var out *colVec
	if e.kids[0].typ.kind == colText {
		out = e.evalVerdicts(b.n, x, func(s []byte) int64 {
			for i := range e.list {
				if c := &e.list[i]; !c.konstN && bytes.Equal(c.out.dict[0].text, s) {
					return 1
				}
			}
			return 0
		})
	} else {
		n := e.begin(b.n, x)
		if low, set, ok := e.listSet(); ok {
			for r, v := range x.ints[:n] {
				off := uint64(v) - uint64(low)
				e.ints[r] = int64(set >> (off & 63) & uint64(colBit(off < 64)))
			}
		} else {
			clear(e.ints)
			for i := range e.list {
				if e.list[i].konstN {
					continue
				}
				c := e.list[i].out.ints[0]
				for r, v := range x.ints[:n] {
					e.ints[r] |= colBit(v == c)
				}
			}
		}
		out = e.finish(x, n)
	}
	if hasNull { // no match is then unknown
		e.nulls = colGrow(e.nulls, len(e.ints))
		for r := range e.nulls {
			e.nulls[r] = e.ints[r] == 0 || out.nulls != nil && out.nulls[r]
		}
		out.nulls = e.nulls
	}
	if e.negated {
		for r := range e.ints {
			e.ints[r] ^= 1
		}
	}
	return out, nil
}

// listSet returns e's list as bits above its least value, if they fit a word.
func (e *colExpr) listSet() (low int64, set uint64, ok bool) {
	low = math.MaxInt64
	for i := range e.list {
		if c := &e.list[i]; !c.konstN {
			low = min(low, c.out.ints[0])
		}
	}
	for i := range e.list {
		if c := &e.list[i]; !c.konstN {
			off := uint64(c.out.ints[0]) - uint64(low)
			if off >= 64 {
				return 0, 0, false
			}
			set |= 1 << off
		}
	}
	return low, set, true
}

// take copies row r of x into row r of e's result. Strings go to e.dict.
func (e *colExpr) take(r int, x *colVec) {
	i := r & x.mask()
	if x.nulls != nil && x.nulls[i] {
		e.nulls[r] = true
		return
	}
	e.nulls[r] = false
	if e.typ.dictionary() {
		e.dict[r] = x.dict[x.ints[i]]
		return
	}
	e.ints[r] = x.ints[i]
	if e.typ.kind == colAvg {
		e.aux[r] = x.aux[i]
	}
}

// beginRows prepares a result that take fills row by row.
func (e *colExpr) beginRows(n int) {
	e.ints, e.nulls = colGrow(e.ints, n), colGrow(e.nulls, n)
	e.out = colVec{ints: e.ints, nulls: e.nulls}
	switch {
	case e.typ.dictionary():
		e.dict = colGrow(e.dict, n)
		for r := range e.ints {
			e.ints[r] = int64(r)
		}
		e.out.dict = e.dict
	case e.typ.kind == colAvg:
		e.aux = colGrow(e.aux, n)
		for r := range e.aux {
			e.aux[r] = 1
		}
		e.out.aux = e.aux
	}
}

func (e *colExpr) evalCase(b *colBatch) (*colVec, error) {
	arms := len(e.kids) / 2
	e.beginRows(b.n)
	e.verd = colGrow(e.verd, b.n) // 1 while no arm has taken the row
	for r := range e.verd {
		e.verd[r] = 1
	}
	for i := 0; i <= arms; i++ {
		var cond *colVec
		if i < arms {
			var err error
			if cond, err = e.kids[2*i].eval(b); err != nil {
				return nil, err
			}
		}
		x, err := e.kids[min(2*i+1, 2*arms)].eval(b)
		if err != nil {
			return nil, err
		}
		for r, open := range e.verd {
			if open == 0 || cond != nil && (cond.ints[r&cond.mask()] == 0 || cond.null(r)) {
				continue
			}
			e.verd[r] = 0
			e.take(r, x)
		}
	}
	return &e.out, nil
}

func (e *colExpr) evalCoalesce(b *colBatch) (*colVec, error) {
	e.beginRows(b.n)
	for r := range e.nulls {
		e.nulls[r] = true
	}
	for _, kid := range e.kids {
		x, err := kid.eval(b)
		if err != nil {
			return nil, err
		}
		for r, null := range e.nulls {
			if null {
				e.take(r, x)
			}
		}
	}
	return &e.out, nil
}

func (e *colExpr) evalNullIf(rows int, x, y *colVec) (*colVec, error) {
	e.beginRows(rows)
	text := e.typ.kind == colText
	for r := range e.nulls {
		e.take(r, x)
		if e.nulls[r] || y.null(r) {
			continue
		}
		j := r & y.mask()
		if text {
			e.nulls[r] = bytes.Equal(e.dict[r].text, y.dict[y.ints[j]].text)
		} else {
			e.nulls[r] = e.ints[r] == y.ints[j]
		}
	}
	return &e.out, nil
}

// selectTrue appends the rows where v is true.
func (v *colVec) selectTrue(n int, sel []int32) []int32 {
	if v.constant {
		if v.ints[0] != 0 && !v.null(0) {
			for r := range n {
				sel = append(sel, int32(r))
			}
		}
		return sel
	}
	sel = colGrow(sel, n)
	k := 0
	if v.nulls == nil {
		for r, t := range v.ints[:n] {
			sel[k] = int32(r)
			k += int(t)
		}
		return sel[:k]
	}
	nulls := v.nulls[:n]
	for r, t := range v.ints[:n] {
		sel[k] = int32(r)
		if !nulls[r] {
			k += int(t)
		}
	}
	return sel[:k]
}

// colLike is a LIKE pattern: literal parts split at its percent signs, or the
// whole pattern when it holds an underscore or an escape.
type colLike struct {
	parts    [][]byte
	pattern  string
	anchor   []byte // the longest part, nil when lines have to be matched one by one
	contains bool   // the anchor is all there is to find
}

func (l *colLike) compile(pattern string) {
	l.parts, l.pattern, l.anchor, l.contains = l.parts[:0], "", nil, false
	if strings.ContainsAny(pattern, `_\`) {
		l.pattern = pattern
		return
	}
	for part := range strings.SplitSeq(pattern, "%") {
		l.parts = append(l.parts, byteview.Bytes(part))
		if len(part) > len(l.anchor) {
			l.anchor = l.parts[len(l.parts)-1]
		}
	}
	if bytes.IndexByte(l.anchor, '"') >= 0 { // It could match between two strings.
		l.anchor = nil
	}
	l.contains = len(l.parts) == 3 && len(l.parts[0])+len(l.parts[2]) == 0
}

func (l *colLike) match(s []byte) bool {
	if l.pattern != "" {
		return likeMatchBytes(l.pattern, s, false)
	}
	last := len(l.parts) - 1
	if last == 0 {
		return bytes.Equal(s, l.parts[0])
	}
	if !bytes.HasPrefix(s, l.parts[0]) {
		return false
	}
	s = s[len(l.parts[0]):]
	for _, part := range l.parts[1:last] {
		at := bytes.Index(s, part)
		if at < 0 {
			return false
		}
		s = s[at+len(part):]
	}
	return bytes.HasSuffix(s, l.parts[last])
}

// uses calls f for every slot e reads.
func (e *colExpr) uses(f func(slot int)) {
	if e.op == colOpSlot {
		f(e.slot)
	}
	for _, kid := range e.kids {
		kid.uses(f)
	}
}

// lists calls f for the slots whose dictionary e reads, and not only the
// strings one at a time.
func (e *colExpr) lists(f func(slot int)) {
	if e.op == colOpSlot {
		f(e.slot)
	}
	for i, kid := range e.kids {
		if kid.op == colOpSlot {
			switch e.op {
			case colOpLike, colOpLength, colOpOctets, colOpIsNull:
				continue
			case colOpCompare:
				if i == 0 && e.kids[1].op == colOpConst {
					continue
				}
			}
		}
		kid.lists(f)
	}
}

var colPercentSep = [1]byte{'%'}

func nextColLikePart(parts [][]byte, i int, p []byte, sep bool) (int, []byte, bool) {
	for len(p) == 0 {
		if sep {
			sep, p = false, parts[i]
			continue
		}
		if i++; i >= len(parts) {
			return i, nil, false
		}
		sep, p = true, colPercentSep[:]
	}
	return i, p, sep
}

func colLikePartsEqual(a, b [][]byte) bool {
	if len(a) == len(b) {
		same := true
		for i := range a {
			if !bytes.Equal(a[i], b[i]) {
				same = false
				break
			}
		}
		if same {
			return true
		}
	}
	var ai, bi int
	var pa, pb []byte
	var aSep, bSep bool
	if len(a) > 0 {
		pa = a[0]
	}
	if len(b) > 0 {
		pb = b[0]
	}
	for {
		ai, pa, aSep = nextColLikePart(a, ai, pa, aSep)
		bi, pb, bSep = nextColLikePart(b, bi, pb, bSep)
		if len(pa) == 0 || len(pb) == 0 {
			return len(pa) == len(pb)
		}
		n := min(len(pa), len(pb))
		if !bytes.Equal(pa[:n], pb[:n]) {
			return false
		}
		pa, pb = pa[n:], pb[n:]
	}
}

func (e *colExpr) equal(o *colExpr) bool {
	if e.op != o.op || e.typ != o.typ || e.cmp != o.cmp || e.negated != o.negated ||
		e.slot != o.slot || e.param != o.param || e.scalar != o.scalar || e.konstN != o.konstN ||
		len(e.kids) != len(o.kids) || len(e.list) != len(o.list) {
		return false
	}
	if e.op == colOpConst && e.param == 0 && e.scalar == nil && !e.konstN {
		if e.typ.kind == colText {
			if !bytes.Equal(e.out.dict[0].text, o.out.dict[0].text) {
				return false
			}
		} else if e.out.ints[0] != o.out.ints[0] {
			return false
		}
	}
	if e.op == colOpLike && (e.like.pattern != o.like.pattern || !colLikePartsEqual(e.like.parts, o.like.parts)) {
		return false
	}
	for i := range e.kids {
		if !e.kids[i].equal(o.kids[i]) {
			return false
		}
	}
	for i := range e.list {
		if !e.list[i].equal(&o.list[i]) {
			return false
		}
	}
	return true
}
