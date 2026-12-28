package query

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"math/bits"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/storeio"
	sqlast "github.com/thesyncim/vibedb/sql"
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
