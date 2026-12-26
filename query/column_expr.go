package query

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"math/bits"
	"strings"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/storeio"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson/x/byteview"
)

// errColumnPlan makes a column plan hand its statement to the row executor,
// which runs it from scratch. A plan returns it for a value it does not model
// and for every runtime error, so the row executor is the one that reports it.
var errColumnPlan = errors.New("query: statement left to the row executor")

// colKind is the representation of a value in a column plan.
type colKind uint8

const (
	colNull  colKind = iota // the untyped NULL
	colInt                  // an SQL integer of colType.width bytes
	colNum                  // an integral NUMERIC: the sum of a BIGINT
	colAvg                  // the average ints/aux
	colBool                 // 0 or 1
	colText                 // a code into dict
	colSpell                // a code into dict; only the JSON spelling is known
	colRow                  // the place of a stored row, for its document; see colPlaces
)

type colType struct {
	kind  colKind
	width uint8
}

func (t colType) integral() bool { return t.kind == colInt || t.kind == colNum }

func (t colType) dictionary() bool { return t.kind == colText || t.kind == colSpell }

// colString is one string or document. raw is its JSON spelling, nil when a
// function computed it; text is the decoded string, nil for a colSpell value.
type colString struct{ raw, text []byte }

// colVec is one column of a batch. A constant holds one value for every row.
type colVec struct {
	ints     []int64
	nulls    []bool // nil when no row is NULL
	aux      []int64
	dict     []colString
	constant bool
	interned bool // dict is the run's interner, so equal codes are equal strings
	lines    *colLines
}

// colLines is a dictionary stored in one piece: entry i is the string between
// the quotes that span i of data begins and ends with, free of escapes. Each
// span begins where the one before it ends. A vector may have the lines alone,
// when nothing reads its dict.
type colLines struct {
	data  []byte
	spans []storeio.ColumnSpan
}

func (l *colLines) text(i int) []byte {
	span := l.spans[i]
	return l.data[span.Start+1 : span.End-1]
}

// ascii reports whether all strings consist of ASCII.
func (l *colLines) ascii() bool {
	text := l.data[l.spans[0].Start:l.spans[len(l.spans)-1].End]
	var high uint64
	for ; len(text) >= 32; text = text[32:] {
		high |= binary.LittleEndian.Uint64(text) | binary.LittleEndian.Uint64(text[8:]) |
			binary.LittleEndian.Uint64(text[16:]) | binary.LittleEndian.Uint64(text[24:])
	}
	for _, c := range text {
		high |= uint64(c)
	}
	return high&0x8080808080808080 == 0
}

func (v *colVec) mask() int {
	if v.constant {
		return 0
	}
	return -1
}

func (v *colVec) null(r int) bool { return v.nulls != nil && v.nulls[r&v.mask()] }

// colBatch is a run of rows; cols is indexed by slot, and only the slots the
// plan still needs are set.
type colBatch struct {
	n    int
	cols []colVec
}

type colOp uint8

const (
	colOpSlot colOp = iota
	colOpConst
	colOpAdd
	colOpSubtract
	colOpMultiply
	colOpDivide
	colOpModulo
	colOpNegate
	colOpAbs
	colOpCompare
	colOpAnd
	colOpOr
	colOpNot
	colOpIsNull
	colOpIn
	colOpLike
	colOpCase // kids are condition, value, ... and the ELSE value
	colOpCoalesce
	colOpNullIf
	colOpLength
	colOpOctets
	colOpUpper
	colOpLower
	colOpResize // an integer checked against the width of typ
	colOpRound  // an average rounded to the integer typ
)

// colExpr is a compiled expression and the buffers its last result lives in.
type colExpr struct {
	op      colOp
	cmp     sqlast.CmpOp
	negated bool // of IS NOT NULL, NOT IN and NOT LIKE
	typ     colType
	slot    int
	param   int       // 1 + the placeholder a constant is bound from
	scalar  *colBlock // the subquery a constant is read from
	kids    []*colExpr
	list    []colExpr // IN's constants
	like    colLike

	out      colVec
	ints     []int64
	aux      []int64
	nulls    []bool
	verd     []int64 // a verdict per dictionary entry
	dict     []colString
	foldBuf  []byte
	foldRefs []colFoldRef
	konstN   bool // the constant is NULL
}

type colFoldRef struct {
	dictIdx int32
	start   int32
	end     int32
}

func colGrow[T any](s []T, n int) []T {
	if cap(s) < n {
		return make([]T, n, n+n/4)
	}
	return s[:n]
}

func colBit(b bool) int64 {
	var v int64
	if b {
		v = 1
	}
	return v
}

// eval computes e over b. The result is valid until e's next evaluation or
// until b changes.
func (e *colExpr) eval(b *colBatch) (*colVec, error) {
	switch e.op {
	case colOpSlot:
		return &b.cols[e.slot], nil
	case colOpConst:
		return &e.out, nil
	case colOpAnd, colOpOr:
		return e.evalLogic(b)
	case colOpCase:
		return e.evalCase(b)
	case colOpCoalesce:
		return e.evalCoalesce(b)
	case colOpIn:
		return e.evalIn(b)
	}
	x, err := e.kids[0].eval(b)
	if err != nil {
		return nil, err
	}
	switch e.op {
	case colOpAdd, colOpSubtract, colOpMultiply, colOpDivide, colOpModulo:
		y, err := e.kids[1].eval(b)
		if err != nil {
			return nil, err
		}
		return e.evalArithmetic(b.n, x, y)
	case colOpCompare:
		y, err := e.kids[1].eval(b)
		if err != nil {
			return nil, err
		}
		return e.evalCompare(b.n, x, y)
	case colOpNullIf:
		y, err := e.kids[1].eval(b)
		if err != nil {
			return nil, err
		}
		return e.evalNullIf(b.n, x, y)
	case colOpNegate, colOpAbs, colOpResize:
		return e.evalUnary(b.n, x)
	case colOpNot:
		n := e.begin(b.n, x)
		for i, v := range x.ints[:n] {
			e.ints[i] = v ^ 1
		}
		return e.finish(x, n), nil
	case colOpIsNull:
		n := e.begin(b.n, x)
		if x.nulls == nil {
			for i := range e.ints {
				e.ints[i] = colBit(e.negated)
			}
		} else {
			for i, null := range x.nulls[:n] {
				e.ints[i] = colBit(null != e.negated)
			}
		}
		e.out = colVec{ints: e.ints, constant: x.constant}
		return &e.out, nil
	case colOpLike:
		if x.lines != nil && len(x.lines.spans) <= b.n && e.like.anchor != nil {
			return e.evalLines(b.n, x), nil
		}
		return e.evalVerdicts(b.n, x, func(s []byte) int64 { return colBit(e.like.match(s) != e.negated) }), nil
	case colOpLength:
		if x.lines != nil && len(x.lines.spans) <= b.n && x.lines.ascii() {
			return e.evalVerdicts(b.n, x, func(s []byte) int64 { return int64(len(s)) }), nil
		}
		return e.evalVerdicts(b.n, x, func(s []byte) int64 { return int64(utf8.RuneCount(s)) }), nil
	case colOpOctets:
		return e.evalVerdicts(b.n, x, func(s []byte) int64 { return int64(len(s)) }), nil
	case colOpUpper, colOpLower:
		return e.evalFold(b.n, x), nil
	case colOpRound:
		return e.evalRound(b.n, x)
	}
	return nil, errColumnPlan
}

func (e *colExpr) begin(n int, x *colVec) int {
	if x.constant {
		n = 1
	}
	e.ints = colGrow(e.ints, n)
	return n
}

// finish returns the ints begun for x with x's NULLs.
func (e *colExpr) finish(x *colVec, n int) *colVec {
	e.out = colVec{ints: e.ints, constant: x.constant}
	if x.nulls != nil {
		e.out.nulls = x.nulls[:n]
	}
	return &e.out
}

// strict returns the number of rows a function of x and y has, and its NULLs.
func (e *colExpr) strict(n int, x, y *colVec) (int, []bool) {
	if x.constant && y.constant {
		n = 1
	}
	e.ints = colGrow(e.ints, n)
	switch {
	case x.nulls == nil && y.nulls == nil:
		return n, nil
	case x.nulls == nil && !y.constant:
		return n, y.nulls[:n]
	case y.nulls == nil && !x.constant:
		return n, x.nulls[:n]
	}
	e.nulls = colGrow(e.nulls, n)
	for r := range e.nulls {
		e.nulls[r] = x.null(r) || y.null(r)
	}
	return n, e.nulls
}

// fits reports whether every live value is an SQL integer of width bytes.
func colFits(ints []int64, nulls []bool, width uint8) bool {
	if width == 8 {
		return true
	}
	shift := 64 - 8*uint(width)
	bad := int64(0)
	for _, v := range ints {
		bad |= v<<shift>>shift ^ v
	}
	if bad == 0 {
		return true
	}
	if nulls == nil {
		return false
	}
	for r, v := range ints {
		if !nulls[r] && v<<shift>>shift != v {
			return false
		}
	}
	return true
}

func (e *colExpr) evalArithmetic(rows int, x, y *colVec) (*colVec, error) {
	n, nulls := e.strict(rows, x, y)
	a, b, am, bm, out := x.ints, y.ints, x.mask(), y.mask(), e.ints
	// Operands of at most 4 bytes cannot overflow the 8-byte intermediate.
	wide := e.kids[0].typ.width == 8 || e.kids[1].typ.width == 8
	switch e.op {
	case colOpAdd:
		for r := range out {
			out[r] = a[r&am] + b[r&bm]
		}
		if wide {
			for r := range out {
				u, v := a[r&am], b[r&bm]
				if (u^out[r])&(v^out[r]) < 0 && (nulls == nil || !nulls[r]) {
					return nil, errColumnPlan
				}
			}
		}
	case colOpSubtract:
		for r := range out {
			out[r] = a[r&am] - b[r&bm]
		}
		if wide {
			for r := range out {
				u, v := a[r&am], b[r&bm]
				if (u^v)&(u^out[r]) < 0 && (nulls == nil || !nulls[r]) {
					return nil, errColumnPlan
				}
			}
		}
	case colOpMultiply:
		for r := range out {
			out[r] = a[r&am] * b[r&bm]
		}
		if wide {
			for r := range out {
				if _, ok := colMul(a[r&am], b[r&bm]); !ok && (nulls == nil || !nulls[r]) {
					return nil, errColumnPlan
				}
			}
		}
	default:
		for r := range out {
			u, v := a[r&am], b[r&bm]
			if nulls != nil && nulls[r] {
				out[r] = 0
				continue
			}
			if v == 0 || v == -1 && u == math.MinInt64 {
				return nil, errColumnPlan
			}
			if e.op == colOpDivide {
				out[r] = u / v
			} else {
				out[r] = u % v
			}
		}
	}
	if !colFits(out, nulls, e.typ.width) {
		return nil, errColumnPlan
	}
	e.out = colVec{ints: out[:n], nulls: nulls, constant: x.constant && y.constant}
	return &e.out, nil
}

func colMul(a, b int64) (int64, bool) {
	hi, lo := bits.Mul64(uint64(a), uint64(b))
	hi -= uint64(a>>63) & uint64(b)
	hi -= uint64(b>>63) & uint64(a)
	return int64(lo), int64(hi) == int64(lo)>>63
}

func (e *colExpr) evalUnary(rows int, x *colVec) (*colVec, error) {
	n := e.begin(rows, x)
	for r, v := range x.ints[:n] {
		if e.op == colOpNegate || e.op == colOpAbs && v < 0 {
			if v == math.MinInt64 && !x.null(r) {
				return nil, errColumnPlan
			}
			v = -v
		}
		e.ints[r] = v
	}
	out := e.finish(x, n)
	if !colFits(out.ints, out.nulls, e.typ.width) {
		return nil, errColumnPlan
	}
	return out, nil
}

// evalRound rounds an average to an integer, half away from zero as
// PostgreSQL's cast from numeric does.
func (e *colExpr) evalRound(rows int, x *colVec) (*colVec, error) {
	n := e.begin(rows, x)
	for r, sum := range x.ints[:n] {
		e.ints[r] = 0
		if x.null(r) {
			continue
		}
		count := x.aux[r]
		q, m := sum/count, sum%count
		if m >= count-m {
			q++
		} else if -m >= count+m {
			q--
		}
		e.ints[r] = q
	}
	out := e.finish(x, n)
	if !colFits(out.ints, out.nulls, e.typ.width) {
		return nil, errColumnPlan
	}
	return out, nil
}

func colCompareInts(out, a, b []int64, am, bm int, op sqlast.CmpOp) {
	if bm == 0 {
		c := b[0]
		a = a[:len(out)]
		switch op {
		case sqlast.OpEq:
			for r, v := range a {
				out[r] = colBit(v == c)
			}
		case sqlast.OpNe:
			for r, v := range a {
				out[r] = colBit(v != c)
			}
		case sqlast.OpLt:
			for r, v := range a {
				out[r] = colBit(v < c)
			}
		case sqlast.OpLe:
			for r, v := range a {
				out[r] = colBit(v <= c)
			}
		case sqlast.OpGt:
			for r, v := range a {
				out[r] = colBit(v > c)
			}
		case sqlast.OpGe:
			for r, v := range a {
				out[r] = colBit(v >= c)
			}
		}
		return
	}
	switch op {
	case sqlast.OpEq:
		for r := range out {
			out[r] = colBit(a[r&am] == b[r&bm])
		}
	case sqlast.OpNe:
		for r := range out {
			out[r] = colBit(a[r&am] != b[r&bm])
		}
	case sqlast.OpLt:
		for r := range out {
			out[r] = colBit(a[r&am] < b[r&bm])
		}
	case sqlast.OpLe:
		for r := range out {
			out[r] = colBit(a[r&am] <= b[r&bm])
		}
	case sqlast.OpGt:
		for r := range out {
			out[r] = colBit(a[r&am] > b[r&bm])
		}
	case sqlast.OpGe:
		for r := range out {
			out[r] = colBit(a[r&am] >= b[r&bm])
		}
	}
}

func colOrdered(c int, op sqlast.CmpOp) bool {
	switch op {
	case sqlast.OpEq:
		return c == 0
	case sqlast.OpNe:
		return c != 0
	case sqlast.OpLt:
		return c < 0
	case sqlast.OpLe:
		return c <= 0
	case sqlast.OpGt:
		return c > 0
	}
	return c >= 0
}

// colCompareAvg orders the averages a/ac and b/bc.
func colCompareAvg(a, ac, b, bc int64) int {
	ahi, alo := colWide(a, bc)
	bhi, blo := colWide(b, ac)
	switch {
	case ahi < bhi || ahi == bhi && alo < blo:
		return -1
	case ahi == bhi && alo == blo:
		return 0
	}
	return 1
}

func colWide(a, b int64) (int64, uint64) {
	hi, lo := bits.Mul64(uint64(a), uint64(b))
	hi -= uint64(a>>63) & uint64(b)
	hi -= uint64(b>>63) & uint64(a)
	return int64(hi), lo
}

func (v *colVec) count(r int) int64 {
	if v.aux == nil {
		return 1
	}
	return v.aux[r&v.mask()]
}

func (e *colExpr) evalCompare(rows int, x, y *colVec) (*colVec, error) {
	n, nulls := e.strict(rows, x, y)
	am, bm := x.mask(), y.mask()
	switch xt, yt := e.kids[0].typ, e.kids[1].typ; {
	case xt.kind == colText:
		if x.interned && y.interned && (e.cmp == sqlast.OpEq || e.cmp == sqlast.OpNe) {
			colCompareInts(e.ints, x.ints, y.ints, am, bm, e.cmp)
			break
		}
		if y.constant && !x.constant && (y.nulls == nil || !y.nulls[0]) {
			c := y.dict[y.ints[0]].text
			switch e.cmp {
			case sqlast.OpEq:
				return e.evalVerdicts(rows, x, func(s []byte) int64 { return colBit(bytes.Equal(s, c)) }), nil
			case sqlast.OpNe:
				return e.evalVerdicts(rows, x, func(s []byte) int64 { return colBit(!bytes.Equal(s, c)) }), nil
			}
			return e.evalVerdicts(rows, x, func(s []byte) int64 { return colBit(colOrdered(bytes.Compare(s, c), e.cmp)) }), nil
		}
		for r := range e.ints {
			e.ints[r] = 0
			if nulls == nil || !nulls[r] {
				e.ints[r] = colBit(colOrdered(bytes.Compare(x.dict[x.ints[r&am]].text, y.dict[y.ints[r&bm]].text), e.cmp))
			}
		}
	case xt.kind == colAvg || yt.kind == colAvg:
		for r := range e.ints {
			e.ints[r] = colBit(colOrdered(colCompareAvg(x.ints[r&am], x.count(r), y.ints[r&bm], y.count(r)), e.cmp))
		}
	default:
		colCompareInts(e.ints, x.ints, y.ints, am, bm, e.cmp)
	}
	e.out = colVec{ints: e.ints[:n], nulls: nulls, constant: x.constant && y.constant}
	return &e.out, nil
}

// evalVerdicts applies f to each distinct string of x that the batch can hold.
func (e *colExpr) evalVerdicts(rows int, x *colVec, f func([]byte) int64) *colVec {
	n, entries := e.begin(rows, x), len(x.dict)
	if x.lines != nil {
		entries = len(x.lines.spans)
	}
	if entries > n {
		for r, code := range x.ints[:n] {
			e.ints[r] = 0
			if x.nulls != nil && x.nulls[r] {
				continue
			}
			if x.lines != nil {
				e.ints[r] = f(x.lines.text(int(code)))
			} else {
				e.ints[r] = f(x.dict[code].text)
			}
		}
		return e.finish(x, n)
	}
	e.verd = colGrow(e.verd, max(entries, 1))
	e.verd[0] = 0 // what the codes of an all-NULL column name
	if x.lines != nil {
		for i := range e.verd {
			e.verd[i] = f(x.lines.text(i))
		}
	} else {
		for i := range x.dict {
			e.verd[i] = f(x.dict[i].text)
		}
	}
	verd := e.verd
	for r, code := range x.ints[:n] {
		e.ints[r] = verd[code]
	}
	return e.finish(x, n)
}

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
	for row, at := 0, int(spans[0].Start); ; row++ {
		next := textIndex(data[at:], anchor)
		if next < 0 {
			break
		}
		for at += next; int(spans[row].End) <= at; row++ {
		}
		if e.like.contains || e.like.match(x.lines.text(row)) {
			e.verd[row] = hit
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
		text := byteview.String(s)
		var folded string
		if upper {
			folded = strings.ToUpper(text)
		} else {
			folded = strings.ToLower(text)
		}
		return colString{text: byteview.Bytes(folded)}
	}
	needsFold := mask&0x8080808080808080 != 0
	for ; i < len(s); i++ {
		c := s[i]
		if c >= utf8.RuneSelf {
			text := byteview.String(s)
			var folded string
			if upper {
				folded = strings.ToUpper(text)
			} else {
				folded = strings.ToLower(text)
			}
			return colString{text: byteview.Bytes(folded)}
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
	e.foldRefs = append(e.foldRefs, colFoldRef{
		dictIdx: int32(dictIdx),
		start:   int32(start),
		end:     int32(end),
	})
	return colString{text: dst}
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
		for len(pa) == 0 {
			if aSep {
				aSep = false
				pa = a[ai]
				continue
			}
			ai++
			if ai >= len(a) {
				break
			}
			aSep = true
			pa = colPercentSep[:]
		}
		for len(pb) == 0 {
			if bSep {
				bSep = false
				pb = b[bi]
				continue
			}
			bi++
			if bi >= len(b) {
				break
			}
			bSep = true
			pb = colPercentSep[:]
		}
		if len(pa) == 0 || len(pb) == 0 {
			return len(pa) == len(pb)
		}
		n := min(len(pa), len(pb))
		if !bytes.Equal(pa[:n], pb[:n]) {
			return false
		}
		pa = pa[n:]
		pb = pb[n:]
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
