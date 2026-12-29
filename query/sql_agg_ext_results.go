package query

import (
	"bytes"
	"cmp"
	"math"
	"slices"
	"strconv"

	"github.com/thesyncim/vibedb/internal/filterterm"
	sqlast "github.com/thesyncim/vibedb/sql"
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
		return st.num.accumulateNumber(aggSum, value, &ext.numBudget)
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

func (ext *statementExtAgg) orderedStrNodes(sp *extAggColumnSpec, head uint32) []uint32 {
	ordered := ext.sortScratch[:0]
	for idx := head; idx != 0; idx = ext.strNodes[idx-1].next {
		ordered = append(ordered, idx)
	}
	slices.SortStableFunc(ordered, func(a, b uint32) int {
		return ext.compareOrderKeys(sp, ext.strNodes[a-1].order, ext.strNodes[b-1].order)
	})
	ext.sortScratch = ordered
	return ordered
}

func (ext *statementExtAgg) orderedElemNodes(sp *extAggColumnSpec, head uint32) []uint32 {
	ordered := ext.sortScratch[:0]
	for idx := head; idx != 0; idx = ext.elemNodes[idx-1].next {
		ordered = append(ordered, idx)
	}
	slices.SortStableFunc(ordered, func(a, b uint32) int {
		return ext.compareOrderKeys(sp, ext.elemNodes[a-1].order, ext.elemNodes[b-1].order)
	})
	ext.sortScratch = ordered
	return ordered
}

func (ext *statementExtAgg) finalizeStringAgg(sp *extAggColumnSpec, st *extAggState) Cell {
	if st.strHead == 0 {
		return NullCell()
	}
	var ordered []uint32
	if len(sp.orderCols) > 0 {
		ordered = ext.orderedStrNodes(sp, st.strHead)
	}
	sepBytes := byteview.Bytes(sp.separator)
	rawStart := len(ext.valArena)
	ext.valArena = append(ext.valArena, '"')
	escaped := ext.appendStringAggPass(st.strHead, ordered, sepBytes, true)
	ext.valArena = append(ext.valArena, '"')
	raw := ext.valArena[rawStart:len(ext.valArena):len(ext.valArena)]
	if !escaped {
		return Cell{kind: TypeString, raw: raw, text: byteview.String(raw[1 : len(raw)-1])}
	}
	textStart := len(ext.valArena)
	ext.appendStringAggPass(st.strHead, ordered, sepBytes, false)
	return Cell{kind: TypeString, raw: raw, text: byteview.String(ext.valArena[textStart:len(ext.valArena):len(ext.valArena)])}
}

func (ext *statementExtAgg) appendStringAggPass(head uint32, ordered []uint32, sepBytes []byte, jsonEscape bool) bool {
	escaped := false
	first := true
	pos := 0
	for {
		var idx uint32
		if ordered != nil {
			if pos >= len(ordered) {
				return escaped
			}
			idx = ordered[pos]
			pos++
		} else {
			if head == 0 {
				return escaped
			}
			idx = head
			head = ext.strNodes[idx-1].next
		}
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
		nd := ext.strNodes[idx-1]
		seg := ext.strArena[nd.off : nd.off+nd.length]
		if jsonEscape {
			var segEsc bool
			ext.valArena, segEsc = appendJSONStringContent(ext.valArena, seg)
			escaped = escaped || segEsc
		} else {
			ext.valArena = append(ext.valArena, seg...)
		}
	}
}

func (ext *statementExtAgg) finalizeArrayOrJSONAgg(sp *extAggColumnSpec, st *extAggState) Cell {
	if st.elemHead == 0 {
		return NullCell()
	}
	var ordered []uint32
	if len(sp.orderCols) > 0 {
		ordered = ext.orderedElemNodes(sp, st.elemHead)
	}
	if sp.subscript > 0 {
		target := sp.subscript - 1
		if ordered != nil {
			if target >= len(ordered) {
				return NullCell()
			}
			return ext.elemNodes[ordered[target]-1].cell
		}
		cur := 0
		for idx := st.elemHead; idx != 0; idx = ext.elemNodes[idx-1].next {
			if cur == target {
				return ext.elemNodes[idx-1].cell
			}
			cur++
		}
		return NullCell()
	}
	start := len(ext.valArena)
	ext.valArena = append(ext.valArena, '[')
	first := true
	head, pos := st.elemHead, 0
	for {
		var idx uint32
		if ordered != nil {
			if pos >= len(ordered) {
				break
			}
			idx = ordered[pos]
			pos++
		} else {
			if head == 0 {
				break
			}
			idx = head
			head = ext.elemNodes[idx-1].next
		}
		if !first {
			ext.valArena = append(ext.valArena, ',')
		}
		first = false
		ext.valArena = ext.elemNodes[idx-1].cell.AppendJSON(ext.valArena)
	}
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

func (ext *statementExtAgg) evalHaving(e *sqlast.Expr, row []Cell, args []any) bool {
	if e == nil {
		return true
	}
	switch e.Kind {
	case sqlast.ExprAnd:
		for _, kid := range e.Kids {
			if !ext.evalHaving(kid, row, args) {
				return false
			}
		}
		return true
	case sqlast.ExprOr:
		for _, kid := range e.Kids {
			if ext.evalHaving(kid, row, args) {
				return true
			}
		}
		return false
	case sqlast.ExprNot:
		if len(e.Kids) == 1 {
			return !ext.evalHaving(e.Kids[0], row, args)
		}
		return false
	}
	colIdx := -1
	for i := range ext.havingCols {
		if ext.havingCols[i].expr == e {
			colIdx = ext.havingCols[i].col
			break
		}
	}
	if colIdx < 0 || colIdx >= len(row) {
		return false
	}
	left := row[colIdx]
	switch e.Kind {
	case sqlast.ExprIsNull:
		if e.Negated {
			return !left.IsNull()
		}
		return left.IsNull()
	case sqlast.ExprCompare:
		if left.IsNull() {
			return false
		}
		right, rok := operandToExtAggCell(e.Value, args)
		if !rok || right.IsNull() {
			return false
		}
		c := compareExtAggCells(left, right)
		switch e.Op {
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
		case sqlast.OpGe:
			return c >= 0
		}
	case sqlast.ExprBetween:
		if left.IsNull() || len(e.List) < 2 {
			return false
		}
		lo, lok := operandToExtAggCell(e.List[0], args)
		hi, hok := operandToExtAggCell(e.List[1], args)
		if !lok || !hok || lo.IsNull() || hi.IsNull() {
			return false
		}
		in := compareExtAggCells(left, lo) >= 0 && compareExtAggCells(left, hi) <= 0
		if e.Negated {
			return !in
		}
		return in
	case sqlast.ExprIn:
		if left.IsNull() {
			return false
		}
		matched := false
		for _, op := range e.List {
			v, vok := operandToExtAggCell(op, args)
			if vok && !v.IsNull() && compareExtAggCells(left, v) == 0 {
				matched = true
				break
			}
		}
		if e.Negated {
			return !matched
		}
		return matched
	}
	return false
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

func paramToExtAggCell(v any) (Cell, bool) {
	if v == nil {
		return NullCell(), true
	}
	switch x := v.(type) {
	case bool:
		return extAggBoolCell(x), true
	case *bool:
		if x == nil {
			return NullCell(), true
		}
		return extAggBoolCell(*x), true
	case int:
		return extAggIntCell(int64(x)), true
	case int64:
		return extAggIntCell(x), true
	case *int64:
		if x == nil {
			return NullCell(), true
		}
		return extAggIntCell(*x), true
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
		if x == nil {
			return NullCell(), true
		}
		return extAggFloatCell(*x)
	case float32:
		return extAggFloatCell(float64(x))
	case string:
		return Cell{kind: TypeString, text: x}, true
	case *string:
		if x == nil {
			return NullCell(), true
		}
		return Cell{kind: TypeString, text: *x}, true
	case Number:
		return extAggNumberCell(string(x))
	case *Number:
		if x == nil {
			return NullCell(), true
		}
		return extAggNumberCell(string(*x))
	case []byte:
		c, err := ParseJSONCell(x)
		return c, err == nil
	}
	return Cell{}, false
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
		if c := compareExtAggOrderCells(ext.orderKeys[int(a)+i], ext.orderKeys[int(b)+i], order.desc, order.nullsFirst); c != 0 {
			return c
		}
	}
	return 0
}

func compareExtAggOrderCells(a, b Cell, desc, nullsFirst bool) int {
	aNull, bNull := a.IsNull(), b.IsNull()
	if aNull || bNull {
		if aNull && bNull {
			return 0
		}
		if aNull {
			if nullsFirst {
				return -1
			}
			return 1
		}
		if nullsFirst {
			return 1
		}
		return -1
	}
	c := compareExtAggCells(a, b)
	if desc {
		return -c
	}
	return c
}
