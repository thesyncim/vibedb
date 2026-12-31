package query

import (
	"bytes"
	"cmp"
	"math"
	"slices"
	"strconv"

	"github.com/thesyncim/vibedb-ext/filterterm"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibejson/x/byteview"
)

func (ext *statementExtAgg) accumulateNumber(st *extAggState, cell Cell) error {
	if cell.Type() != TypeNumber {
		return nil
	}
	value := scalar{kind: kindNumber}
	if cell.raw != nil {
		value.num, value.raw = cell.raw, cell.raw
		if iv, ok := parseExactInt64JSON(cell.raw); ok {
			value.isInt, value.ival = true, iv
		}
	} else if iv, ok := cell.Int64(); ok {
		value.isInt, value.ival = true, iv
	} else {
		var spelled [32]byte
		value.num = cell.AppendJSON(spelled[:0])
		value.raw = value.num
	}
	return st.num.accumulateNumber(aggSum, value, &ext.numBudget)
}

// finalizeCell produces one group's aggregate value. SUM and AVG are
// numeric, printed with PostgreSQL's scale like every other aggregate path.
func (ext *statementExtAgg) finalizeCell(sp *extAggColumnSpec, st *extAggState) (Cell, error) {
	if (sp.agg == sqlast.AggSum || sp.agg == sqlast.AggAvg) && sp.argType.IsFloat() {
		if st.num.flags&aggFlagFloat8 == 0 || st.num.numN == 0 {
			return NullCell(), nil
		}
		sum := math.Float64frombits(uint64(st.num.smallCoeff))
		if sp.agg == sqlast.AggAvg {
			sum /= float64(st.num.numN)
		}
		return Cell{kind: TypeNumber, word: math.Float64bits(sum)}, nil
	}
	if sp.agg == sqlast.AggSum || sp.agg == sqlast.AggAvg {
		var cell Cell
		var err error
		ext.valArena, cell, err = ext.numeric.aggregateCell(&st.num, sp.agg == sqlast.AggAvg, ext.valArena, &ext.numLease, &ext.numBudget)
		return cell, err
	}
	return ext.finalizeState(sp, st), nil
}

func (ext *statementExtAgg) finalizeState(sp *extAggColumnSpec, st *extAggState) Cell {
	switch sp.agg {
	case sqlast.AggCount:
		return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(st.count)}
	case sqlast.AggMin:
		if !st.hasMin {
			return NullCell()
		}
		return st.minCell
	case sqlast.AggMax:
		if !st.hasMax {
			return NullCell()
		}
		return st.maxCell
	case sqlast.AggStringAgg:
		return ext.finalizeStringAgg(sp, st)
	case sqlast.AggArrayAgg, sqlast.AggJsonAgg:
		return ext.finalizeArrayOrJSONAgg(sp, st)
	case sqlast.AggBoolAnd, sqlast.AggBoolOr:
		if !st.hasBool {
			return NullCell()
		}
		return extAggBoolCell(st.boolVal)
	default:
		return NullCell()
	}
}

func (ext *statementExtAgg) forEachOrderedNode(
	sp *extAggColumnSpec,
	head uint32,
	next func(uint32) uint32,
	order func(uint32) uint32,
	visit func(idx uint32),
) {
	if len(sp.orderCols) == 0 {
		for idx := head; idx != 0; idx = next(idx) {
			visit(idx)
		}
		return
	}
	ordered := ext.sortScratch[:0]
	for idx := head; idx != 0; idx = next(idx) {
		ordered = append(ordered, idx)
	}
	slices.SortStableFunc(ordered, func(a, b uint32) int {
		return ext.compareOrderKeys(sp, order(a), order(b))
	})
	ext.sortScratch = ordered
	for _, idx := range ordered {
		visit(idx)
	}
}

func (ext *statementExtAgg) finalizeStringAgg(sp *extAggColumnSpec, st *extAggState) Cell {
	if st.strHead == 0 {
		return NullCell()
	}
	sepBytes := byteview.Bytes(sp.separator)
	next := func(i uint32) uint32 { return ext.strNodes[i-1].next }
	order := func(i uint32) uint32 { return ext.strNodes[i-1].order }
	appendPass := func(jsonEscape bool) bool {
		escaped, first := false, true
		ext.forEachOrderedNode(sp, st.strHead, next, order, func(idx uint32) {
			nd := ext.strNodes[idx-1]
			seg := ext.strArena[nd.off : nd.off+nd.length]
			if !first && len(sepBytes) > 0 {
				if jsonEscape {
					var sepEsc bool
					ext.valArena, sepEsc = appendJSONStringContent(ext.valArena, sepBytes)
					escaped = escaped || sepEsc
				} else {
					ext.valArena = append(ext.valArena, sepBytes...)
				}
			}
			first = false
			if jsonEscape {
				var segEsc bool
				ext.valArena, segEsc = appendJSONStringContent(ext.valArena, seg)
				escaped = escaped || segEsc
			} else {
				ext.valArena = append(ext.valArena, seg...)
			}
		})
		return escaped
	}
	rawStart := len(ext.valArena)
	ext.valArena = append(ext.valArena, '"')
	escaped := appendPass(true)
	ext.valArena = append(ext.valArena, '"')
	raw := ext.valArena[rawStart:len(ext.valArena):len(ext.valArena)]
	if !escaped {
		return Cell{kind: TypeString, raw: raw, text: byteview.String(raw[1 : len(raw)-1])}
	}
	textStart := len(ext.valArena)
	appendPass(false)
	return Cell{kind: TypeString, raw: raw, text: byteview.String(ext.valArena[textStart:len(ext.valArena):len(ext.valArena)])}
}

func (ext *statementExtAgg) finalizeArrayOrJSONAgg(sp *extAggColumnSpec, st *extAggState) Cell {
	if st.elemHead == 0 {
		return NullCell()
	}
	next := func(i uint32) uint32 { return ext.elemNodes[i-1].next }
	order := func(i uint32) uint32 { return ext.elemNodes[i-1].order }
	if sp.subscript > 0 {
		target, cur, out := sp.subscript-1, 0, NullCell()
		ext.forEachOrderedNode(sp, st.elemHead, next, order, func(idx uint32) {
			if cur == target {
				out = ext.elemNodes[idx-1].cell
			}
			cur++
		})
		return out
	}
	start, first := len(ext.valArena), true
	ext.valArena = append(ext.valArena, '[')
	ext.forEachOrderedNode(sp, st.elemHead, next, order, func(idx uint32) {
		if !first {
			ext.valArena = append(ext.valArena, ',')
		}
		first = false
		ext.valArena = ext.elemNodes[idx-1].cell.AppendJSON(ext.valArena)
	})
	ext.valArena = append(ext.valArena, ']')
	return Cell{kind: TypeJSON, raw: ext.valArena[start:len(ext.valArena):len(ext.valArena)]}
}

func appendJSONStringContent(dst []byte, s []byte) ([]byte, bool) {
	const hex = "0123456789abcdef"
	escaped := false
	start := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 0x20 && c != '"' && c != '\\' {
			continue
		}
		escaped = true
		if i > start {
			dst = append(dst, s[start:i]...)
		}
		switch c {
		case '"':
			dst = append(dst, '\\', '"')
		case '\\':
			dst = append(dst, '\\', '\\')
		case '\n':
			dst = append(dst, '\\', 'n')
		case '\r':
			dst = append(dst, '\\', 'r')
		case '\t':
			dst = append(dst, '\\', 't')
		default:
			dst = append(dst, '\\', 'u', '0', '0', hex[c>>4], hex[c&0xf])
		}
		start = i + 1
	}
	if start < len(s) {
		dst = append(dst, s[start:]...)
	}
	return dst, escaped
}

func (ext *statementExtAgg) evalHaving(e *sqlast.Expr, row []Cell, args []any) tri {
	if e == nil {
		return triTrue
	}
	switch e.Kind {
	case sqlast.ExprAnd:
		out := triTrue
		for _, kid := range e.Kids {
			out = andTri(out, ext.evalHaving(kid, row, args))
			if out == triFalse {
				return triFalse
			}
		}
		return out
	case sqlast.ExprOr:
		out := triFalse
		for _, kid := range e.Kids {
			out = orTri(out, ext.evalHaving(kid, row, args))
			if out == triTrue {
				return triTrue
			}
		}
		return out
	case sqlast.ExprNot:
		if len(e.Kids) == 1 {
			return notTri(ext.evalHaving(e.Kids[0], row, args))
		}
		return triFalse
	}
	colIdx := -1
	var sem semanticOrder
	for i := range ext.havingCols {
		if ext.havingCols[i].expr == e {
			colIdx = ext.havingCols[i].col
			sem = ext.havingCols[i].sem
			break
		}
	}
	if colIdx < 0 || colIdx >= len(row) {
		return triFalse
	}
	left := row[colIdx]
	switch e.Kind {
	case sqlast.ExprIsNull:
		out := boolTri(left.IsNull())
		if e.Negated {
			return notTri(out)
		}
		return out
	case sqlast.ExprCompare:
		if left.IsNull() {
			return triUnknown
		}
		right, rok := operandToExtAggCell(e.Value, args)
		if !rok || right.IsNull() {
			return triUnknown
		}
		c := compareExtAggCellsSemantic(sem, left, right)
		return boolTri(acceptSign(c, Op(e.Op)))
	case sqlast.ExprBetween:
		if len(e.List) < 2 {
			return triFalse
		}
		lo, lok := operandToExtAggCell(e.List[0], args)
		hi, hok := operandToExtAggCell(e.List[1], args)
		loTri := triUnknown
		if !left.IsNull() && lok && !lo.IsNull() {
			loTri = boolTri(compareExtAggCellsSemantic(sem, left, lo) >= 0)
		}
		hiTri := triUnknown
		if !left.IsNull() && hok && !hi.IsNull() {
			hiTri = boolTri(compareExtAggCellsSemantic(sem, left, hi) <= 0)
		}
		out := andTri(loTri, hiTri)
		if e.Negated {
			return notTri(out)
		}
		return out
	case sqlast.ExprIn:
		if left.IsNull() {
			return triUnknown
		}
		out := triFalse
		unknown := false
		for _, op := range e.List {
			v, vok := operandToExtAggCell(op, args)
			if !vok || v.IsNull() {
				unknown = true
				continue
			}
			if compareExtAggCellsSemantic(sem, left, v) == 0 {
				out = triTrue
				break
			}
		}
		if out == triFalse && unknown {
			out = triUnknown
		}
		if e.Negated {
			return notTri(out)
		}
		return out
	}
	return triFalse
}

func operandToExtAggCell(op sqlast.Operand, args []any) (Cell, bool) {
	switch op.Kind {
	case sqlast.OperandNull:
		return NullCell(), true
	case sqlast.OperandNumber:
		if v, err := strconv.ParseInt(op.Text, 10, 64); err == nil {
			return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(v)}, true
		}
		return Cell{kind: TypeNumber, flag: cellNumberRaw, raw: byteview.Bytes(op.Text)}, true
	case sqlast.OperandBool:
		return extAggBoolCell(op.Bool), true
	case sqlast.OperandString:
		return Cell{kind: TypeString, text: op.Text}, true
	case sqlast.OperandParam:
		if op.Ordinal < 0 || op.Ordinal >= len(args) {
			return Cell{}, false
		}
		return paramToExtAggCell(args[op.Ordinal])
	}
	return Cell{}, false
}

func extAggBoolCell(b bool) Cell {
	if b {
		return Cell{kind: TypeBool, flag: cellTrue, raw: trueBytes}
	}
	return Cell{kind: TypeBool, raw: falseBytes}
}

func extAggIntCell(v int64) Cell {
	return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(v)}
}

func extAggUintCell(v uint64) Cell {
	if v <= math.MaxInt64 {
		return extAggIntCell(int64(v))
	}
	return Cell{kind: TypeNumber, flag: cellNumberRaw, raw: strconv.AppendUint(nil, v, 10)}
}

func extAggFloatCell(f float64) (Cell, bool) {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return Cell{}, false
	}
	return Cell{kind: TypeNumber, word: math.Float64bits(f)}, true
}

func extAggNumberCell(s string) (Cell, bool) {
	if iv, err := strconv.ParseInt(s, 10, 64); err == nil {
		return extAggIntCell(iv), true
	}
	if !validJSONNumber(s) {
		return Cell{}, false
	}
	return Cell{kind: TypeNumber, flag: cellNumberRaw, raw: byteview.Bytes(s)}, true
}

func extPtrCell[T any](p *T, conv func(T) (Cell, bool)) (Cell, bool) {
	if p == nil {
		return NullCell(), true
	}
	return conv(*p)
}

func paramToExtAggCell(v any) (Cell, bool) {
	if v == nil {
		return NullCell(), true
	}
	switch x := v.(type) {
	case bool:
		return extAggBoolCell(x), true
	case *bool:
		return extPtrCell(x, func(b bool) (Cell, bool) { return extAggBoolCell(b), true })
	case int:
		return extAggIntCell(int64(x)), true
	case int64:
		return extAggIntCell(x), true
	case *int64:
		return extPtrCell(x, func(n int64) (Cell, bool) { return extAggIntCell(n), true })
	case int32:
		return extAggIntCell(int64(x)), true
	case int16:
		return extAggIntCell(int64(x)), true
	case int8:
		return extAggIntCell(int64(x)), true
	case uint64:
		return extAggUintCell(x), true
	case uint:
		return extAggUintCell(uint64(x)), true
	case uint32:
		return extAggIntCell(int64(x)), true
	case uint16:
		return extAggIntCell(int64(x)), true
	case uint8:
		return extAggIntCell(int64(x)), true
	case float64:
		return extAggFloatCell(x)
	case *float64:
		return extPtrCell(x, extAggFloatCell)
	case float32:
		return extAggFloatCell(float64(x))
	case string:
		return Cell{kind: TypeString, text: x}, true
	case *string:
		return extPtrCell(x, func(s string) (Cell, bool) { return Cell{kind: TypeString, text: s}, true })
	case Number:
		return extAggNumberCell(string(x))
	case *Number:
		return extPtrCell(x, func(n Number) (Cell, bool) { return extAggNumberCell(string(n)) })
	case *[]byte:
		return extPtrCell(x, func(b []byte) (Cell, bool) {
			c, err := ParseJSONCell(b)
			return c, err == nil
		})
	case []byte:
		c, err := ParseJSONCell(x)
		return c, err == nil
	}
	return Cell{}, false
}

func compareExtAggCellsSemantic(sem semanticOrder, a, b Cell) int {
	if sem == semanticDefault {
		return compareExtAggCells(a, b)
	}
	var scratchA, scratchB [64]byte
	ba, bb := scratchA[:0], scratchB[:0]
	return compareSemantic(sem, scalarFromResultCell(a, &ba), scalarFromResultCell(b, &bb))
}

func compareExtAggCells(a, b Cell) int {
	if a.kind == TypeNumber && b.kind == TypeNumber {
		if a.flag&cellInteger != 0 && b.flag&cellInteger != 0 {
			return cmp.Compare(int64(a.word), int64(b.word))
		}
		var scratchA, scratchB [64]byte
		ba := a.raw
		if ba == nil {
			ba = a.AppendJSON(scratchA[:0])
		}
		bb := b.raw
		if bb == nil {
			bb = b.AppendJSON(scratchB[:0])
		}
		return filterterm.CompareValidatedJSONNumbers(ba, bb)
	}
	if a.kind == TypeString && b.kind == TypeString {
		return cmp.Compare(a.text, b.text)
	}
	if a.kind == TypeBool && b.kind == TypeBool {
		ba := a.flag&cellTrue != 0
		bb := b.flag&cellTrue != 0
		if ba == bb {
			return 0
		}
		if !ba {
			return -1
		}
		return 1
	}
	var scratchA, scratchB [64]byte
	ba := a.AppendJSON(scratchA[:0])
	bb := b.AppendJSON(scratchB[:0])
	return bytes.Compare(ba, bb)
}

// extExtremeReplaces reports whether cell replaces the current MIN or MAX
// cur: when it is strictly better under the argument's ordering, or equal
// but spelled differently, since PostgreSQL keeps the later of two equal
// inputs (see foldExtreme).
func extExtremeReplaces(kind sqlast.AggKind, o ExtremeOrder, cell, cur Cell) bool {
	var c int
	if o.Textual() && cell.kind == TypeString && cur.kind == TypeString {
		c = CompareExtremeText(o, cell.text, cur.text)
	} else {
		c = compareExtAggCells(cell, cur)
	}
	if kind == sqlast.AggMin {
		c = -c
	}
	if c != 0 {
		return c > 0
	}
	if cell.kind == TypeString && cur.kind == TypeString {
		return cell.text != cur.text
	}
	if cell.raw != nil && cur.raw != nil {
		return !bytes.Equal(cell.raw, cur.raw)
	}
	if cell.raw == nil && cur.raw == nil && cell.flag&cellInteger != 0 && cur.flag&cellInteger != 0 {
		return false
	}
	var scratchA, scratchB [64]byte
	return !bytes.Equal(cell.AppendJSON(scratchA[:0]), cur.AppendJSON(scratchB[:0]))
}

// compareOrderKeys compares two collected values by the ORDER BY keys that
// start at a and b.
func (ext *statementExtAgg) compareOrderKeys(sp *extAggColumnSpec, a, b uint32) int {
	for i, order := range sp.orderCols {
		if c := compareExtAggOrderCellsSemantic(order.sem, ext.orderKeys[int(a)+i], ext.orderKeys[int(b)+i], order.desc, order.nullsFirst); c != 0 {
			return c
		}
	}
	return 0
}

func compareExtAggOrderCells(a, b Cell, desc, nullsFirst bool) int {
	return compareExtAggOrderCellsSemantic(semanticDefault, a, b, desc, nullsFirst)
}

func compareExtAggOrderCellsSemantic(sem semanticOrder, a, b Cell, desc, nullsFirst bool) int {
	aNull, bNull := a.IsNull(), b.IsNull()
	if aNull || bNull {
		if aNull == bNull {
			return 0
		}
		if aNull == nullsFirst {
			return -1
		}
		return 1
	}
	c := compareExtAggCellsSemantic(sem, a, b)
	if desc {
		return -c
	}
	return c
}
