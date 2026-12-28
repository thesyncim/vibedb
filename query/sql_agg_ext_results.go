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
		if st.strHead == 0 {
			return NullCell()
		}
		var ordered []uint32
		if len(sp.orderCols) > 0 {
			ordered = ext.sortScratch[:0]
			for idx := st.strHead; idx != 0; idx = ext.strNodes[idx-1].next {
				ordered = append(ordered, idx)
			}
			slices.SortStableFunc(ordered, func(a, b uint32) int {
				return ext.compareOrderKeys(sp, ext.strNodes[a-1].order, ext.strNodes[b-1].order)
			})
			ext.sortScratch = ordered
		}
		rawStart := len(ext.valArena)
		ext.valArena = append(ext.valArena, '"')
		escaped := false
		sepBytes := byteview.Bytes(sp.separator)
		first := true
		appendOneStr := func(idx uint32) {
			if !first && len(sepBytes) > 0 {
				var sepEsc bool
				ext.valArena, sepEsc = appendJSONStringContent(ext.valArena, sepBytes)
				escaped = escaped || sepEsc
			}
			first = false
			nd := ext.strNodes[idx-1]
			var segEsc bool
			ext.valArena, segEsc = appendJSONStringContent(ext.valArena, ext.strArena[nd.off:nd.off+nd.length])
			escaped = escaped || segEsc
		}
		if len(sp.orderCols) > 0 {
			for _, idx := range ordered {
				appendOneStr(idx)
			}
		} else {
			for idx := st.strHead; idx != 0; idx = ext.strNodes[idx-1].next {
				appendOneStr(idx)
			}
		}
		ext.valArena = append(ext.valArena, '"')
		raw := ext.valArena[rawStart:len(ext.valArena):len(ext.valArena)]
		var text string
		if !escaped {
			text = byteview.String(raw[1 : len(raw)-1])
		} else {
			textStart := len(ext.valArena)
			first = true
			appendRawStr := func(idx uint32) {
				if !first && len(sepBytes) > 0 {
					ext.valArena = append(ext.valArena, sepBytes...)
				}
				first = false
				nd := ext.strNodes[idx-1]
				ext.valArena = append(ext.valArena, ext.strArena[nd.off:nd.off+nd.length]...)
			}
			if len(sp.orderCols) > 0 {
				for _, idx := range ordered {
					appendRawStr(idx)
				}
			} else {
				for idx := st.strHead; idx != 0; idx = ext.strNodes[idx-1].next {
					appendRawStr(idx)
				}
			}
			text = byteview.String(ext.valArena[textStart:len(ext.valArena):len(ext.valArena)])
		}
		return Cell{kind: TypeString, raw: raw, text: text}
	case sqlast.AggArrayAgg, sqlast.AggJsonAgg:
		if st.elemHead == 0 {
			return NullCell()
		}
		var ordered []uint32
		if len(sp.orderCols) > 0 {
			ordered = ext.sortScratch[:0]
			for idx := st.elemHead; idx != 0; idx = ext.elemNodes[idx-1].next {
				ordered = append(ordered, idx)
			}
			slices.SortStableFunc(ordered, func(a, b uint32) int {
				return ext.compareOrderKeys(sp, ext.elemNodes[a-1].order, ext.elemNodes[b-1].order)
			})
			ext.sortScratch = ordered
		}
		if sp.subscript > 0 {
			target := sp.subscript - 1
			if len(sp.orderCols) > 0 {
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
		if len(sp.orderCols) > 0 {
			for _, idx := range ordered {
				if !first {
					ext.valArena = append(ext.valArena, ',')
				}
				first = false
				ext.valArena = ext.elemNodes[idx-1].cell.AppendJSON(ext.valArena)
			}
		} else {
			for idx := st.elemHead; idx != 0; idx = ext.elemNodes[idx-1].next {
				if !first {
					ext.valArena = append(ext.valArena, ',')
				}
				first = false
				ext.valArena = ext.elemNodes[idx-1].cell.AppendJSON(ext.valArena)
			}
		}
		ext.valArena = append(ext.valArena, ']')
		return Cell{kind: TypeJSON, raw: ext.valArena[start:len(ext.valArena):len(ext.valArena)]}
	case sqlast.AggBoolAnd, sqlast.AggBoolOr:
		if !st.hasBool {
			return NullCell()
		}
		if st.boolVal {
			return Cell{kind: TypeBool, flag: cellTrue, raw: trueBytes}
		}
		return Cell{kind: TypeBool, raw: falseBytes}
	default:
		return NullCell()
	}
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
		if op.Bool {
			return Cell{kind: TypeBool, flag: cellTrue, raw: trueBytes}, true
		}
		return Cell{kind: TypeBool, raw: falseBytes}, true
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

func paramToExtAggCell(v any) (Cell, bool) {
	if v == nil {
		return NullCell(), true
	}
	switch x := v.(type) {
	case bool:
		if x {
			return Cell{kind: TypeBool, flag: cellTrue, raw: trueBytes}, true
		}
		return Cell{kind: TypeBool, raw: falseBytes}, true
	case *bool:
		if x == nil {
			return NullCell(), true
		}
		if *x {
			return Cell{kind: TypeBool, flag: cellTrue, raw: trueBytes}, true
		}
		return Cell{kind: TypeBool, raw: falseBytes}, true
	case int:
		return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(int64(x))}, true
	case int64:
		return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(x)}, true
	case *int64:
		if x == nil {
			return NullCell(), true
		}
		return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(*x)}, true
	case int32:
		return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(int64(x))}, true
	case int16:
		return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(int64(x))}, true
	case int8:
		return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(int64(x))}, true
	case uint64:
		if x <= math.MaxInt64 {
			return Cell{kind: TypeNumber, flag: cellInteger, word: x}, true
		}
		return Cell{kind: TypeNumber, flag: cellNumberRaw, raw: strconv.AppendUint(nil, x, 10)}, true
	case uint:
		if uint64(x) <= math.MaxInt64 {
			return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(x)}, true
		}
		return Cell{kind: TypeNumber, flag: cellNumberRaw, raw: strconv.AppendUint(nil, uint64(x), 10)}, true
	case uint32:
		return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(x)}, true
	case uint16:
		return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(x)}, true
	case uint8:
		return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(x)}, true
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return Cell{}, false
		}
		return Cell{kind: TypeNumber, word: math.Float64bits(x)}, true
	case *float64:
		if x == nil {
			return NullCell(), true
		}
		if math.IsNaN(*x) || math.IsInf(*x, 0) {
			return Cell{}, false
		}
		return Cell{kind: TypeNumber, word: math.Float64bits(*x)}, true
	case float32:
		f := float64(x)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return Cell{}, false
		}
		return Cell{kind: TypeNumber, word: math.Float64bits(f)}, true
	case string:
		return Cell{kind: TypeString, text: x}, true
	case *string:
		if x == nil {
			return NullCell(), true
		}
		return Cell{kind: TypeString, text: *x}, true
	case Number:
		if iv, err := strconv.ParseInt(string(x), 10, 64); err == nil {
			return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(iv)}, true
		}
		if !validJSONNumber(string(x)) {
			return Cell{}, false
		}
		return Cell{kind: TypeNumber, flag: cellNumberRaw, raw: byteview.Bytes(string(x))}, true
	case *Number:
		if x == nil {
			return NullCell(), true
		}
		if iv, err := strconv.ParseInt(string(*x), 10, 64); err == nil {
			return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(iv)}, true
		}
		if !validJSONNumber(string(*x)) {
			return Cell{}, false
		}
		return Cell{kind: TypeNumber, flag: cellNumberRaw, raw: byteview.Bytes(string(*x))}, true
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
