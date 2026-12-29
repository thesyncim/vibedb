package query

import (
	"fmt"
	"math"
	"strconv"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibeexpr/pginput"
	"github.com/thesyncim/vibejson/x/byteview"
)

func (r *statementScalar) evalNodes(
	result *Result,
	row, start, end int,
	arena *[]byte,
	budget *aggregateBudget,
	intermediate *intermediateBudget,
	intermediateCharge *int64,
	cancel *CancelFlag,
) error {
	r.values = resize(r.values, len(r.nodes))
	for i := start; i < end; i++ {
		// One source row may carry the parser's full bounded scalar program
		// (many output expressions, each with nested arithmetic). Row-level
		// checkpoints alone would make cancellation wait for that whole program.
		// The nil flag remains one predictable branch and the armed atomic load is
		// amortized across cancellationCheckMask+1 nodes.
		if err := cancel.checkpoint(i - start); err != nil {
			return err
		}
		write := i
		node := &r.nodes[i]
		var value statementScalarValue
		switch node.kind {
		case statementScalarDependency:
			cell := result.Columns[node.dependency].Cells[row]
			value = statementScalarValue{
				cell:   cell,
				direct: true,
				exact:  node.jsonStep && cell.kind == TypeNull && cell.flag&cellMissing == 0,
			}
			value.value = scalarFromResultCell(cell, arena)
		case statementScalarScore:
			var err error
			value, err = r.evalScore(result, row, node, arena)
			if err != nil {
				return err
			}
		case statementScalarFunc:
			var err error
			value, err = r.evalFunc(node, arena, intermediate, intermediateCharge, cancel)
			if err != nil {
				return err
			}
		case statementScalarLiteral:
			value.value = node.bound
		case statementScalarNull:
			value.value = scalar{kind: kindNull}
		case statementScalarUnary:
			var err error
			value, err = r.evalUnaryNode(node, arena, budget)
			if err != nil {
				return err
			}
		case statementScalarBinary:
			var err error
			value, err = r.evalBinaryNode(node, arena, budget, intermediate, intermediateCharge)
			if err != nil {
				return err
			}
		case statementScalarCast:
			left := r.values[node.left]
			if node.cast != sqlast.ScalarCastNumeric || !node.sqlType.IsInteger() {
				left.materializeInt(arena)
			}
			var err error
			value, err = r.evalCast(node, left, arena, budget, intermediate, intermediateCharge)
			if err != nil {
				return err
			}
		case statementScalarBooleanNode:
			value = r.values[node.left]
			if value.value.kind != kindNull && value.value.kind != kindBool {
				return &ScalarTypeError{Pos: node.pos, Operation: "Boolean predicate", Left: valueTypeOfScalar(value.value), Right: TypeBool}
			}
		case statementScalarConditionalNode, statementScalarCaseNode, statementScalarPredicateNode:
			ctx := scalarEvalCtx{
				result: result, row: row, arena: arena, budget: budget,
				intermediate: intermediate, charge: intermediateCharge, cancel: cancel,
			}
			var err error
			switch node.kind {
			case statementScalarConditionalNode:
				value, err = r.evalConditional(&ctx, node)
			case statementScalarCaseNode:
				value, err = r.evalCase(&ctx, node)
			default:
				var truth tri
				truth, err = r.evalCasePredicate(&ctx, node.left)
				if err == nil {
					switch truth {
					case triTrue:
						value = statementScalarValue{value: scalar{kind: kindBool, bval: true}}
					case triFalse:
						value = statementScalarValue{value: scalar{kind: kindBool, bval: false}}
					default:
						value = statementScalarValue{value: scalar{kind: kindNull}}
					}
				}
			}
			if err != nil {
				return err
			}
			if node.skip <= int32(i) || int(node.skip) > end {
				return fmt.Errorf("query: malformed scalar program skip range")
			}
			i = int(node.skip) - 1
		case statementScalarSubqueryNode:
			var err error
			value, err = r.evalScalarSubqueryNode(node, result, row, arena)
			if err != nil {
				return err
			}
		}
		r.values[write] = value
	}
	return nil
}

func (r *statementScalar) evalUnaryNode(node *statementScalarNode, arena *[]byte, budget *aggregateBudget) (statementScalarValue, error) {
	left := r.values[node.left]
	if left.value.kind == kindNull {
		return statementScalarValue{value: scalar{kind: kindNull}}, nil
	}
	if left.value.kind == kindString && r.nodes[node.left].isInterval {
		if out, ok, err := evalIntervalUnary(arena, left.value.sval, node.op == sqlast.ScalarNegative); ok {
			return statementScalarValue{value: out}, err
		}
	}
	if left.value.kind != kindNumber {
		return statementScalarValue{}, &ScalarTypeError{Pos: node.pos, Operation: scalarOperationName(node.op), Left: valueTypeOfScalar(left.value), Right: TypeAny}
	}
	if node.sqlType.IsInteger() {
		v, err := node.evalIntegerNegate(left.value)
		return statementScalarValue{value: scalar{kind: kindNumber, isInt: true, ival: v}}, err
	}
	if node.op == sqlast.ScalarBitNot {
		a, ok := scalarInt64(left.value)
		if !ok {
			return statementScalarValue{}, &ScalarIntegerRangeError{Pos: node.pos, Type: sqlast.SQLTypeInt8}
		}
		return statementScalarValue{value: scalar{kind: kindNumber, isInt: true, ival: ^a}}, nil
	}
	if node.op == sqlast.ScalarPositive {
		return left, nil
	}
	if left.value.isInt && left.value.ival != math.MinInt64 {
		return statementScalarValue{value: scalar{kind: kindNumber, isInt: true, ival: -left.value.ival}}, nil
	}
	var leftBuf [24]byte
	start := len(*arena)
	var err error
	*arena, _, err = r.decimal.binary(sqlScalarSubtract, zeroNumberBytes, scalarIntNum(left.value, &leftBuf), node.pos, *arena, budget)
	if err != nil {
		return statementScalarValue{}, err
	}
	return statementScalarValue{value: classifyComputedNumber((*arena)[start:])}, nil
}

func (r *statementScalar) evalBinaryNode(
	node *statementScalarNode, arena *[]byte, budget *aggregateBudget,
	intermediate *intermediateBudget, intermediateCharge *int64,
) (statementScalarValue, error) {
	left, right := r.values[node.left], r.values[node.right]
	if left.value.kind == kindNull || right.value.kind == kindNull {
		return statementScalarValue{value: scalar{kind: kindNull}}, nil
	}
	switch node.op {
	case sqlast.ScalarSubscript:
		return evalScalarSubscript(left, right, arena)
	case sqlast.ScalarTSMatch:
		return r.evalTSMatch(left, right)
	case sqlast.ScalarOverlaps:
		return evalScalarOverlaps(left, right)
	case sqlast.ScalarConcat:
		if r.isTSVectorScalarNode(node.left) || r.isTSVectorScalarNode(node.right) {
			return r.evalTSVectorConcat(left, right, arena)
		}
		if left.value.kind == kindContainer || right.value.kind == kindContainer ||
			r.nodes[node.left].isJSON || r.nodes[node.right].isJSON {
			return evalJSONBConcat(left, right, arena, intermediate, intermediateCharge)
		}
		if left.value.kind != kindString || right.value.kind != kindString {
			return statementScalarValue{}, &ScalarTypeError{Pos: node.pos, Operation: "concatenation", Left: valueTypeOfScalar(left.value), Right: valueTypeOfScalar(right.value)}
		}
		need := saturatedBytes(int64(len(left.value.sval)), int64(len(right.value.sval)))
		if err := intermediate.reserveScalarArena(intermediateCharge, arena, need, "scalar concatenation workspace"); err != nil {
			return statementScalarValue{}, err
		}
		growScalarArena(arena, int(need))
		start := len(*arena)
		*arena = append(*arena, left.value.sval...)
		*arena = append(*arena, right.value.sval...)
		return arenaStringValue(arena, start), nil
	}
	if node.op.VectorDistance() {
		return r.evalVectorBinaryOp(node.op, left, right, arena)
	}
	if node.op == sqlast.ScalarSubtract && left.value.kind == kindContainer {
		return evalJSONBDelete(node.pos, left, right, arena, intermediate, intermediateCharge)
	}
	if (node.op == sqlast.ScalarAdd || node.op == sqlast.ScalarSubtract) &&
		left.value.kind == kindString && right.value.kind == kindString {
		if r.nodes[node.left].isInterval && r.nodes[node.right].isInterval {
			if out, ok, err := evalIntervalBinary(arena, left.value.sval, right.value.sval, node.op == sqlast.ScalarSubtract); ok {
				return statementScalarValue{value: out}, err
			}
		}
		if out, ok := evalTimestampIntervalArith(arena, left.value.sval, right.value.sval, node.op == sqlast.ScalarSubtract); ok {
			return statementScalarValue{value: out}, nil
		}
	}
	if node.op == sqlast.ScalarMultiply {
		num, iv := left.value, right.value
		ivNode := r.nodes[node.right].isInterval
		if left.value.kind == kindString && right.value.kind == kindNumber {
			num, iv, ivNode = right.value, left.value, r.nodes[node.left].isInterval
		}
		if ivNode && num.kind == kindNumber && iv.kind == kindString {
			if factor, ok := scalarNumberToFloat64(num); ok {
				if out, scaled := evalIntervalScale(arena, iv.sval, factor, false); scaled {
					return statementScalarValue{value: out}, nil
				}
			}
		}
	}
	if node.op == sqlast.ScalarDivide && left.value.kind == kindString && right.value.kind == kindNumber && r.nodes[node.left].isInterval {
		if factor, ok := scalarNumberToFloat64(right.value); ok {
			if _, _, _, _, isInterval := parsePGInterval(left.value.sval); isInterval {
				if factor == 0 {
					return statementScalarValue{}, &ScalarDivisionByZeroError{Pos: node.pos}
				}
				if out, scaled := evalIntervalScale(arena, left.value.sval, factor, true); scaled {
					return statementScalarValue{value: out}, nil
				}
			}
		}
	}
	if node.op == sqlast.ScalarModulo && left.value.kind == kindString && right.value.kind == kindString {
		return r.evalTrgmSimilarityOp(left, right)
	}
	if left.value.kind != kindNumber || right.value.kind != kindNumber {
		return statementScalarValue{}, &ScalarTypeError{Pos: node.pos, Operation: scalarOperationName(node.op), Left: valueTypeOfScalar(left.value), Right: valueTypeOfScalar(right.value)}
	}
	if node.sqlType.IsInteger() {
		v, err := node.evalIntegerBinary(left.value, right.value)
		return statementScalarValue{value: scalar{kind: kindNumber, isInt: true, ival: v}}, err
	}
	if node.sqlType.IsFloat() || isNonFiniteFloat(left.value) || isNonFiniteFloat(right.value) {
		return evalFloatBinary(node, left.value, right.value, arena)
	}
	if left.value.isInt && right.value.isInt {
		if fast, ok := evalInt64Binary(node.op, left.value.ival, right.value.ival); ok {
			return statementScalarValue{value: scalar{kind: kindNumber, isInt: true, ival: fast}}, nil
		}
	}
	op, ok := decimalOperation(node.op)
	if !ok {
		return statementScalarValue{}, fmt.Errorf("query: invalid scalar operation %d", node.op)
	}
	if op == sqlScalarDivide && node.sqlType.IsInteger() {
		op = sqlScalarIntegerDivide
	}
	var leftBuf, rightBuf [24]byte
	start := len(*arena)
	var err error
	*arena, _, err = r.decimal.binary(op, scalarIntNum(left.value, &leftBuf), scalarIntNum(right.value, &rightBuf), node.pos, *arena, budget)
	if err != nil {
		return statementScalarValue{}, err
	}
	return statementScalarValue{value: classifyComputedNumber((*arena)[start:])}, nil
}

func scalarFloat64(v scalar) (float64, bool) {
	if v.kind != kindNumber {
		return 0, false
	}
	if v.isInt {
		return float64(v.ival), true
	}
	f, err := strconv.ParseFloat(byteview.String(v.num), 64)
	if err != nil {
		return 0, false
	}
	return f, true
}

func isNonFiniteFloat(v scalar) bool {
	if v.kind != kindNumber || v.isInt || len(v.num) == 0 {
		return false
	}
	c := v.num[0]
	return c == 'N' || c == 'n' || c == 'I' || c == 'i' || (c == '-' && len(v.num) > 1 && (v.num[1] == 'I' || v.num[1] == 'i'))
}

func evalFloatBinary(node *statementScalarNode, left, right scalar, arena *[]byte) (statementScalarValue, error) {
	a, okA := scalarFloat64(left)
	b, okB := scalarFloat64(right)
	if !okA || !okB {
		return statementScalarValue{}, &ScalarTypeError{Pos: node.pos, Operation: scalarOperationName(node.op), Left: valueTypeOfScalar(left), Right: valueTypeOfScalar(right)}
	}
	var res float64
	switch node.op {
	case sqlast.ScalarAdd:
		res = a + b
	case sqlast.ScalarSubtract:
		res = a - b
	case sqlast.ScalarMultiply:
		res = a * b
	case sqlast.ScalarDivide:
		if b == 0 && !math.IsNaN(a) {
			return statementScalarValue{}, &ScalarDivisionByZeroError{Pos: node.pos}
		}
		res = a / b
	default:
		return statementScalarValue{}, fmt.Errorf("query: invalid float operation %d", node.op)
	}
	if node.sqlType == sqlast.SQLTypeFloat4 {
		r32 := float32(res)
		if math.IsInf(float64(r32), 0) && !math.IsInf(a, 0) && !math.IsInf(b, 0) {
			return statementScalarValue{}, ErrFloat8Overflow
		}
		start := len(*arena)
		*arena = pginput.AppendFloat4(*arena, r32)
		raw := (*arena)[start:len(*arena):len(*arena)]
		return statementScalarValue{value: scalar{kind: kindNumber, num: raw, raw: raw}}, nil
	}
	if math.IsInf(res, 0) && !math.IsInf(a, 0) && !math.IsInf(b, 0) {
		return statementScalarValue{}, ErrFloat8Overflow
	}
	start := len(*arena)
	*arena = pginput.AppendFloat8(*arena, res)
	raw := (*arena)[start:len(*arena):len(*arena)]
	return statementScalarValue{value: scalar{kind: kindNumber, num: raw, raw: raw}}, nil
}

func (r *statementScalar) validateResult(result *Result) error {
	if result == nil {
		return &ScalarResultShapeError{Dependency: 0, Rows: 0, Cells: -1}
	}
	for dependency := 0; dependency < r.resultDependencyColumns(); dependency++ {
		if dependency >= len(result.Columns) {
			return &ScalarResultShapeError{
				Dependency: dependency, Rows: result.RowCount, Cells: -1,
			}
		}
		if cells := len(result.Columns[dependency].Cells); cells != result.RowCount {
			return &ScalarResultShapeError{
				Dependency: dependency, Rows: result.RowCount, Cells: cells,
			}
		}
	}
	return nil
}

func (r *statementScalar) resultDependencyColumns() int {
	if r.groupedCardinality {
		return 0
	}
	return len(r.deps)
}

const maxRetainedScalarEvalArenaBytes = 64 << 10

func (r *statementScalar) resetEvalArena() {
	if cap(r.evalArena) > maxRetainedScalarEvalArenaBytes {
		r.evalArena = nil
		return
	}
	r.evalArena = r.evalArena[:0]
}

// clearValues severs every borrowed source/result view retained by the lazy
// scalar program while preserving the warmed slices themselves. CASE leaves
// unselected nodes untouched, so clearing only the nodes evaluated by the last
// row would let an earlier branch pin a Segment, snapshot page, or arena.
func (r *statementScalar) clearValues() {
	clear(r.values)
	clear(r.outputValues)
	r.resetEvalArena()
	if r.ordered != nil {
		clear(r.ordered.values)
		clear(r.ordered.cells)
	}
	if r.extState != nil {
		clear(r.extState.args[:])
		clear(r.extState.argsSlice)
		clear(r.extState.staged)
	}
}

var zeroNumberBytes = []byte("0")

func evalInt64Binary(op sqlast.ScalarOp, a, b int64) (int64, bool) {
	switch op {
	case sqlast.ScalarAdd:
		return checkedAddInt64(a, b)
	case sqlast.ScalarSubtract:
		return checkedSubInt64(a, b)
	case sqlast.ScalarMultiply:
		return checkedMulInt64(a, b)
	case sqlast.ScalarShiftLeft:
		return evalIntShiftLeft(a, b, sqlast.SQLTypeInt8), true
	case sqlast.ScalarShiftRight:
		return evalIntShiftRight(a, b, sqlast.SQLTypeInt8), true
	case sqlast.ScalarBitAnd:
		return a & b, true
	case sqlast.ScalarBitOr:
		return a | b, true
	case sqlast.ScalarBitXor:
		return a ^ b, true
	default:
		return 0, false
	}
}

func scalarIntNum(v scalar, buf *[24]byte) []byte {
	if len(v.num) == 0 && v.isInt {
		return strconv.AppendInt(buf[:0], v.ival, 10)
	}
	return v.num
}

func (v *statementScalarValue) materializeInt(arena *[]byte) {
	if v.value.kind == kindNumber && v.value.isInt && len(v.value.num) == 0 {
		start := len(*arena)
		*arena = strconv.AppendInt(*arena, v.value.ival, 10)
		raw := (*arena)[start:len(*arena):len(*arena)]
		v.value.num = raw
		v.value.raw = raw
	}
}

func decimalOperation(op sqlast.ScalarOp) (sqlScalarArithmeticOp, bool) {
	switch op {
	case sqlast.ScalarAdd:
		return sqlScalarAdd, true
	case sqlast.ScalarSubtract:
		return sqlScalarSubtract, true
	case sqlast.ScalarMultiply:
		return sqlScalarMultiply, true
	case sqlast.ScalarDivide:
		return sqlScalarDivide, true
	case sqlast.ScalarModulo:
		return sqlScalarModulo, true
	default:
		return 0, false
	}
}

func scalarOperationName(op sqlast.ScalarOp) string {
	switch op {
	case sqlast.ScalarAdd:
		return "addition"
	case sqlast.ScalarSubtract:
		return "subtraction"
	case sqlast.ScalarMultiply:
		return "multiplication"
	case sqlast.ScalarDivide:
		return "division"
	case sqlast.ScalarModulo:
		return "modulo"
	case sqlast.ScalarShiftLeft:
		return "bitwise shift left"
	case sqlast.ScalarShiftRight:
		return "bitwise shift right"
	case sqlast.ScalarBitAnd:
		return "bitwise and"
	case sqlast.ScalarBitOr:
		return "bitwise or"
	case sqlast.ScalarBitXor:
		return "bitwise xor"
	case sqlast.ScalarBitNot:
		return "bitwise not"
	case sqlast.ScalarConcat:
		return "concatenation"
	case sqlast.ScalarSubscript:
		return "array subscript"
	case sqlast.ScalarTSMatch:
		return "text search match"
	case sqlast.ScalarOverlaps:
		return "overlaps"
	case sqlast.ScalarPositive:
		return "unary plus"
	default:
		return "unary minus"
	}
}

func scalarFromResultCell(cell Cell, scratch *[]byte) scalar {
	switch cell.kind {
	case TypeNull:
		return scalar{kind: kindNull}
	case TypeBool:
		return scalar{kind: kindBool, bval: cell.flag&cellTrue != 0, raw: cell.raw}
	case TypeNumber:
		value := scalar{kind: kindNumber, num: cell.raw, raw: cell.raw}
		if cell.flag&cellInteger != 0 {
			value.isInt, value.ival = true, int64(cell.word)
		}
		if value.num == nil && !value.isInt {
			start := len(*scratch)
			*scratch = cell.AppendJSON(*scratch)
			value.num = (*scratch)[start:len(*scratch):len(*scratch)]
			value.raw = value.num
		}
		return value
	case TypeString:
		return scalar{kind: kindString, sval: cell.text, raw: cell.raw}
	default:
		return scalar{kind: kindContainer, raw: cell.raw}
	}
}

func classifyComputedNumber(raw []byte) scalar {
	value := scalar{kind: kindNumber, num: raw, raw: raw}
	if len(raw) != 0 && raw[0] != '+' {
		if integer, ok := parseASCIIInt64(raw); ok {
			value.isInt, value.ival = true, integer
		}
	}
	return value
}

func valueTypeOfScalar(value scalar) ValueType {
	switch value.kind {
	case kindNull:
		return TypeNull
	case kindBool:
		return TypeBool
	case kindNumber:
		return TypeNumber
	case kindString:
		return TypeString
	default:
		return TypeJSON
	}
}

func scalarValueTypeName(value ValueType) string {
	switch value {
	case TypeNull:
		return "NULL"
	case TypeBool:
		return "boolean"
	case TypeNumber:
		return "number"
	case TypeString:
		return "string"
	case TypeJSON:
		return "JSON container"
	default:
		return "dynamic value"
	}
}

func (r *statementScalar) evalArrayQuantNode(node *statementScalarPredicate, left scalar) tri {
	rhsNode := &r.nodes[node.right]
	if rhsNode.arrayParam {
		return evalArrayQuantScalars(left, rhsNode.boundArray, rhsNode.boundArrayHasNull, rhsNode.boundArrayIsNull, Op(node.op), node.insensitive)
	}
	rightVal := r.values[node.right]
	if rightVal.value.kind == kindNull {
		return triUnknown
	}
	raw := rightVal.value.raw
	if rightVal.value.kind == kindString {
		raw = byteview.Bytes(rightVal.value.sval)
	}
	if len(raw) == 0 && rightVal.direct {
		raw = rightVal.cell.raw
	}
	if len(raw) == 0 {
		return triFalse
	}
	tapes := scalarJSONTapePool.Get()
	defer scalarJSONTapePool.Put(tapes)
	idx, err := buildPooledJSONIndex(&tapes.haystack, raw)
	if err != nil {
		return triFalse
	}
	return evalArrayQuantTri(idx.Root(), left, Op(node.op), node.insensitive)
}

func (r *statementScalar) evalPredicate(index int32) tri {
	node := &r.predicates[index]
	var out tri
	switch node.kind {
	case sqlast.ExprAnd, sqlast.ExprOr:
		shortCircuit := triFalse
		out = triTrue
		if node.kind == sqlast.ExprOr {
			shortCircuit, out = triTrue, triFalse
		}
		for _, kid := range node.kids {
			value := r.evalPredicate(kid)
			if value == shortCircuit {
				out = shortCircuit
				break
			}
			if value == triUnknown {
				out = triUnknown
			}
		}
	case sqlast.ExprNot:
		out = notTri(r.evalPredicate(node.kids[0]))
	case sqlast.ExprScalarIsNull:
		out = boolTri(r.values[node.left].isNull())
	case sqlast.ExprScalarTruth:
		value := r.values[node.left].value
		if value.kind == kindNull {
			out = triUnknown
		} else {
			out = boolTri(value.kind == kindBool && value.bval)
		}
	case sqlast.ExprArrayQuant:
		out = r.evalArrayQuantNode(node, r.values[node.left].value)
	case sqlast.ExprLike:
		left := r.values[node.left].value
		right := r.values[node.right].value
		if left.kind == kindNull || right.kind == kindNull {
			out = triUnknown
		} else if right.kind != kindString || validateLikePattern(right.sval) != nil {
			out = triFalse
		} else {
			out = boolTri(left.kind == kindString && likeMatch(right.sval, left.sval, node.insensitive))
		}
	default:
		left, right := r.values[node.left].value, r.values[node.right].value
		if left.kind == kindNull || right.kind == kindNull {
			out = triUnknown
		} else if node.sem != semanticDefault {
			out = boolTri(acceptSign(compareSemantic(node.sem, left, right), Op(node.op)))
		} else if left.kind == kindNumber && right.kind == kindNumber && left.isInt && right.isInt {
			var sign int
			if left.ival < right.ival {
				sign = -1
			} else if left.ival > right.ival {
				sign = 1
			}
			out = boolTri(acceptSign(sign, Op(node.op)))
		} else {
			out = boolTri(acceptSign(compareScalarSQL(left, right), Op(node.op)))
		}
	}
	if node.negated {
		return notTri(out)
	}
	return out
}

func (r *statementScalar) keep() bool {
	for _, root := range r.predRoots {
		if root < 0 {
			break
		}
		if r.evalPredicate(root) != triTrue {
			return false
		}
	}
	return true
}

func (r *statementScalar) keepHaving() bool {
	having := false
	for _, root := range r.predRoots {
		if root < 0 {
			having = true
			continue
		}
		if having && r.evalPredicate(root) != triTrue {
			return false
		}
	}
	return true
}

func (r *statementScalar) resultCell(value statementScalarValue, arena *byteSlabArena) Cell {
	if value.direct {
		return value.cell
	}
	if value.exact {
		cell := value.cell
		if len(cell.text) != 0 {
			cell.text = arena.appendString(cell.text)
		}
		if len(cell.raw) != 0 && cell.kind != TypeNull && cell.kind != TypeBool {
			cell.raw = arena.appendBytes(cell.raw)
		}
		return cell
	}
	switch value.value.kind {
	case kindNull:
		return nullCell()
	case kindBool:
		if value.value.bval {
			return Cell{kind: TypeBool, flag: cellTrue, raw: trueBytes}
		}
		return Cell{kind: TypeBool, raw: falseBytes}
	case kindNumber:
		var raw []byte
		if value.value.isInt {
			var buf [24]byte
			raw = arena.appendBytes(strconv.AppendInt(buf[:0], value.value.ival, 10))
		} else if len(value.value.num) != 0 {
			raw = arena.appendBytes(value.value.num)
		}
		cell := Cell{kind: TypeNumber, flag: cellNumberRaw, raw: raw}
		if value.value.isInt {
			// An exact int64 result is an integer cell, like an aggregate
			// SUM: clients receive 12 and can scan it as int64.
			cell.flag |= cellInteger
			cell.word = uint64(value.value.ival)
		}
		return cell
	case kindString:
		text := arena.appendString(value.value.sval)
		raw := arena.appendJSONString(value.value.sval)
		return Cell{
			kind: TypeString,
			text: text,
			raw:  raw,
		}
	default:
		return Cell{kind: TypeJSON, raw: value.value.raw}
	}
}
