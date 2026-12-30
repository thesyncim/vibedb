package driver

import (
	"math"
	"math/bits"
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	exprjit "github.com/thesyncim/vibeexpr"
)

var exprCompareOpTable = [...]exprjit.Op{
	sqlast.OpEq: exprjit.OpEq, sqlast.OpNe: exprjit.OpNe,
	sqlast.OpLt: exprjit.OpLt, sqlast.OpLe: exprjit.OpLe,
	sqlast.OpGt: exprjit.OpGt, sqlast.OpGe: exprjit.OpGe,
}

func exprCompareOp(op sqlast.CmpOp) (exprjit.Op, bool) {
	if op < sqlast.OpEq || op > sqlast.OpGe {
		return 0, false
	}
	return exprCompareOpTable[op], true
}

func (d *memoryColumns) intColBounds(slot int, first int64, count int) (lo, hi int64, ok bool) {
	if !d.isIntCol(slot) {
		return 0, 0, false
	}
	if count == 0 {
		return 0, 0, true
	}
	f := &d.fields[slot]
	if slot == d.primary {
		if d.gap != 0 || first > math.MaxInt64-int64(count-1) {
			return 0, 0, false
		}
		return first, first + int64(count-1), true
	}
	if len(f.pages) == 0 {
		return 0, 0, false
	}
	var maxW uint8
	for i := range f.pages {
		maxW = max(maxW, f.pages[i].width)
	}
	lo, hi = math.MinInt64, math.MaxInt64
	if maxW > 0 && maxW <= 32 {
		half := int64(1) << (maxW - 1)
		lo, hi = -half, half-1
	}
	lo, hi = max(lo, f.lo), min(hi, f.hi)
	return lo, hi, lo <= hi
}

func (d *memoryColumns) firstCodeCol() int {
	for s := range d.fields {
		if d.isCodeCol(s) {
			return s
		}
	}
	return -1
}

type memoryExprBuilder struct {
	d          *memoryColumns
	e          *MemoryFastExecutor
	args       []any
	first      int64
	count      int
	nodes      []exprjit.Node
	colMap     [exprjit.MaxCols]int
	colNodeIdx [exprjit.MaxCols]int32
	numCols    int
	nParams    int
	nBitsets   int
}

func (b *memoryExprBuilder) push(n exprjit.Node) (int32, bool) {
	if len(b.nodes) >= exprjit.MaxOps {
		return -1, false
	}
	b.nodes = append(b.nodes, n)
	return int32(len(b.nodes) - 1), true
}

func (b *memoryExprBuilder) negateIf(idx int32, ok, negated bool) (int32, bool) {
	if !ok || !negated {
		return idx, ok
	}
	return b.push(exprjit.Unary(exprjit.OpNot, idx))
}

func (b *memoryExprBuilder) paramOrConst(v int64) (int32, bool) {
	if b.nParams < exprjit.MaxParams {
		s := b.nParams
		b.e.wireParams[s], b.nParams = v, s+1
		return b.push(exprjit.ParamI64(s))
	}
	return b.push(exprjit.ConstI64(v))
}

func (b *memoryExprBuilder) cmpConst(op exprjit.Op, lhs int32, v int64) (int32, bool) {
	rhs, ok := b.paramOrConst(v)
	if !ok {
		return -1, false
	}
	return b.push(exprjit.Binary(op, lhs, rhs))
}

func (b *memoryExprBuilder) chainOp(op exprjit.Op, acc, next int32) (int32, bool) {
	if acc < 0 {
		return next, true
	}
	return b.push(exprjit.Binary(op, acc, next))
}

func (b *memoryExprBuilder) colNode(slot int, allowDict bool) (int32, bool) {
	if (allowDict && !b.d.isCodeCol(slot)) || (!allowDict && !b.d.isIntCol(slot)) {
		return -1, false
	}
	for i := range b.numCols {
		if b.colMap[i] == slot {
			return b.colNodeIdx[i], true
		}
	}
	if b.numCols >= exprjit.MaxCols {
		return -1, false
	}
	b.colMap[b.numCols], b.e.wireCols[b.numCols] = slot, slot
	idx, ok := b.push(exprjit.ColRef(uint8(b.numCols)))
	if ok {
		b.colNodeIdx[b.numCols], b.numCols = idx, b.numCols+1
	}
	return idx, ok
}

func (b *memoryExprBuilder) emitDictMask(slot int, match func(string) bool) (int32, bool) {
	dict := b.d.fields[slot].text
	var mask [4]uint64
	for code := range len(dict.values) {
		if txt, _ := dict.values[code].Text(); match(txt) {
			mask[code>>6] |= 1 << uint(code&63)
		}
	}
	lhs, ok := b.colNode(slot, true)
	if !ok {
		return -1, false
	}
	return b.emitCodeSet(lhs, mask, len(dict.values))
}

func (b *memoryExprBuilder) boolConst(v bool) (int32, bool) {
	z, ok := b.push(exprjit.ConstI64(0))
	if !ok {
		return -1, false
	}
	if v {
		return b.push(exprjit.Binary(exprjit.OpEq, z, z))
	}
	return b.push(exprjit.Binary(exprjit.OpNe, z, z))
}

func (b *memoryExprBuilder) emitCodeSet(cNode int32, mask [4]uint64, totalCodes int) (int32, bool) {
	cnt := bits.OnesCount64(mask[0]) + bits.OnesCount64(mask[1]) + bits.OnesCount64(mask[2]) + bits.OnesCount64(mask[3])
	if cnt == 0 || cnt == totalCodes {
		return b.boolConst(cnt != 0)
	}
	if cnt == 1 {
		for w := range 4 {
			if mask[w] != 0 {
				return b.cmpConst(exprjit.OpEq, cNode, int64(w*64+bits.TrailingZeros64(mask[w])))
			}
		}
	}
	if (mask[1] | mask[2] | mask[3]) == 0 {
		return b.push(exprjit.InBitset64(cNode, 0, mask[0]))
	}
	if b.nBitsets >= exprjit.MaxBitsets {
		return -1, false
	}
	s := b.nBitsets
	b.e.wireBitsets[s], b.e.wireBitsetBits[s] = mask, uint64(totalCodes)
	b.nBitsets++
	return b.push(exprjit.BitsetSlot(uint8(s), cNode))
}

func (b *memoryExprBuilder) lowerScalarInt(se *sqlast.ScalarExpr) (int32, int64, int64, bool) {
	if se == nil {
		return -1, 0, 0, false
	}
	switch se.Kind {
	case sqlast.ScalarPath:
		slot := b.d.colSlot(se.Path)
		lo, hi, ok := b.d.intColBounds(slot, b.first, b.count)
		if !ok {
			return -1, 0, 0, false
		}
		idx, ok := b.colNode(slot, false)
		return idx, lo, hi, ok
	case sqlast.ScalarLiteral:
		v, ok := columnInt(&se.Value, b.args)
		if !ok {
			return -1, 0, 0, false
		}
		idx, ok := b.paramOrConst(v)
		return idx, v, v, ok
	case sqlast.ScalarUnary:
		a, lo, hi, ok := b.lowerScalarInt(se.Left)
		if !ok {
			return -1, 0, 0, false
		}
		if se.Op == sqlast.ScalarPositive {
			return a, lo, hi, true
		}
		if se.Op != sqlast.ScalarNegative || lo == math.MinInt64 {
			return -1, 0, 0, false
		}
		idx, ok := b.push(exprjit.Unary(exprjit.OpNeg, a))
		return idx, -hi, -lo, ok
	case sqlast.ScalarBinary:
		a, aLo, aHi, ok1 := b.lowerScalarInt(se.Left)
		c, bLo, bHi, ok2 := b.lowerScalarInt(se.Right)
		if !ok1 || !ok2 {
			return -1, 0, 0, false
		}
		op, lo, hi, ok := scalarBinaryOpBounds(se.Op, aLo, aHi, bLo, bHi)
		if !ok {
			return -1, 0, 0, false
		}
		idx, ok := b.push(exprjit.Binary(op, a, c))
		return idx, lo, hi, ok
	default:
		return -1, 0, 0, false
	}
}

func scalarBinaryOpBounds(sop sqlast.ScalarOp, aLo, aHi, bLo, bHi int64) (exprjit.Op, int64, int64, bool) {
	switch sop {
	case sqlast.ScalarAdd:
		lo, ok := addI64Exact(aLo, bLo)
		hi, ok2 := addI64Exact(aHi, bHi)
		return exprjit.OpAdd, lo, hi, ok && ok2
	case sqlast.ScalarSubtract:
		lo, ok := subI64Exact(aLo, bHi)
		hi, ok2 := subI64Exact(aHi, bLo)
		return exprjit.OpSub, lo, hi, ok && ok2
	case sqlast.ScalarMultiply:
		lo, hi, ok := mulIntervalExact(aLo, aHi, bLo, bHi)
		return exprjit.OpMul, lo, hi, ok
	case sqlast.ScalarBitAnd:
		return exprjit.OpBitAnd, math.MinInt64, math.MaxInt64, true
	case sqlast.ScalarBitOr:
		return exprjit.OpBitOr, math.MinInt64, math.MaxInt64, true
	case sqlast.ScalarBitXor:
		return exprjit.OpBitXor, math.MinInt64, math.MaxInt64, true
	default:
		return 0, 0, 0, false
	}
}

func (b *memoryExprBuilder) lowerCompare(ex *sqlast.Expr) (int32, bool) {
	op, opOK := exprCompareOp(ex.Op)
	if !opOK {
		return -1, false
	}
	lhsSlot := b.d.colSlot(ex.Path)
	if ex.RightPath != nil {
		lhs, ok1 := b.colNode(lhsSlot, false)
		rhs, ok2 := b.colNode(b.d.colSlot(ex.RightPath), false)
		if !ok1 || !ok2 {
			return -1, false
		}
		idx, ok := b.push(exprjit.Binary(op, lhs, rhs))
		return b.negateIf(idx, ok, ex.Negated)
	}
	if !b.d.isCodeCol(lhsSlot) {
		return -1, false
	}
	if dict := b.d.fields[lhsSlot].text; dict != nil {
		s, ok := columnText(&ex.Value, b.args)
		if !ok {
			return -1, false
		}
		var idx int32
		if op == exprjit.OpEq || op == exprjit.OpNe {
			lhs, ok := b.colNode(lhsSlot, true)
			if !ok {
				return -1, false
			}
			if code, found := dict.codes.GetString(s); found {
				idx, ok = b.cmpConst(op, lhs, int64(code))
			} else {
				idx, ok = b.boolConst(op == exprjit.OpNe)
			}
			return b.negateIf(idx, ok, ex.Negated)
		}
		idx, ok = b.emitDictMask(lhsSlot, func(txt string) bool {
			c := strings.Compare(txt, s)
			return (op == exprjit.OpLt && c < 0) || (op == exprjit.OpLe && c <= 0) ||
				(op == exprjit.OpGt && c > 0) || (op == exprjit.OpGe && c >= 0)
		})
		return b.negateIf(idx, ok, ex.Negated)
	}
	lhs, ok := b.colNode(lhsSlot, false)
	rhsVal, okV := columnInt(&ex.Value, b.args)
	if !ok || !okV {
		return -1, false
	}
	idx, ok := b.cmpConst(op, lhs, rhsVal)
	return b.negateIf(idx, ok, ex.Negated)
}

func (b *memoryExprBuilder) lowerIn(ex *sqlast.Expr) (int32, bool) {
	slot := b.d.colSlot(ex.Path)
	if !b.d.isCodeCol(slot) {
		return -1, false
	}
	if len(ex.List) == 0 {
		idx, ok := b.boolConst(false)
		return b.negateIf(idx, ok, ex.Negated)
	}
	if dict := b.d.fields[slot].text; dict != nil {
		var mask [4]uint64
		for i := range ex.List {
			s, ok := columnText(&ex.List[i], b.args)
			if !ok {
				return -1, false
			}
			if code, found := dict.codes.GetString(s); found {
				mask[code>>6] |= 1 << uint(code&63)
			}
		}
		lhs, ok := b.colNode(slot, true)
		if !ok {
			return -1, false
		}
		idx, ok := b.emitCodeSet(lhs, mask, len(dict.values))
		return b.negateIf(idx, ok, ex.Negated)
	}
	var valsBuf [8]int64
	vals := valsBuf[:0]
	var minV, maxV int64
	for i := range ex.List {
		v, ok := columnInt(&ex.List[i], b.args)
		if !ok {
			return -1, false
		}
		if i == 0 {
			minV, maxV = v, v
		} else {
			minV, maxV = min(minV, v), max(maxV, v)
		}
		vals = append(vals, v)
	}
	lhs, ok := b.colNode(slot, false)
	if !ok {
		return -1, false
	}
	if uint64(maxV)-uint64(minV) < 64 {
		var mask uint64
		for _, v := range vals {
			mask |= 1 << (uint64(v) - uint64(minV))
		}
		idx, ok := b.push(exprjit.InBitset64(lhs, minV, mask))
		return b.negateIf(idx, ok, ex.Negated)
	}
	if len(vals) > 8 {
		return -1, false
	}
	acc := int32(-1)
	for _, v := range vals {
		eq, ok := b.cmpConst(exprjit.OpEq, lhs, v)
		if !ok {
			return -1, false
		}
		if acc, ok = b.chainOp(exprjit.OpOr, acc, eq); !ok {
			return -1, false
		}
	}
	return b.negateIf(acc, true, ex.Negated)
}

func (b *memoryExprBuilder) lowerPred(ex *sqlast.Expr) (int32, bool) {
	if ex == nil || ex.Subquery != nil {
		return -1, false
	}
	switch ex.Kind {
	case sqlast.ExprCompare:
		return b.lowerCompare(ex)
	case sqlast.ExprScalarCompare:
		op, opOK := exprCompareOp(ex.Op)
		lhs, _, _, ok1 := b.lowerScalarInt(ex.ScalarLeft)
		rhs, _, _, ok2 := b.lowerScalarInt(ex.ScalarRight)
		if !opOK || !ok1 || !ok2 {
			return -1, false
		}
		idx, ok := b.push(exprjit.Binary(op, lhs, rhs))
		return b.negateIf(idx, ok, ex.Negated)
	case sqlast.ExprIn:
		return b.lowerIn(ex)
	case sqlast.ExprLike:
		slot := b.d.colSlot(ex.Path)
		if !b.d.isCodeCol(slot) || b.d.fields[slot].text == nil {
			return -1, false
		}
		pat, ok := columnText(&ex.Value, b.args)
		if !ok {
			return -1, false
		}
		idx, ok := b.emitDictMask(slot, func(txt string) bool { return query.MatchLike(pat, txt, ex.Insensitive) })
		return b.negateIf(idx, ok, ex.Negated)
	case sqlast.ExprBetween:
		if len(ex.List) != 2 || ex.RightPath != nil {
			return -1, false
		}
		lhs, ok := b.colNode(b.d.colSlot(ex.Path), false)
		loVal, ok1 := columnInt(&ex.List[0], b.args)
		hiVal, ok2 := columnInt(&ex.List[1], b.args)
		if !ok || !ok1 || !ok2 {
			return -1, false
		}
		lo, ok1 := b.paramOrConst(loVal)
		hi, ok2 := b.paramOrConst(hiVal)
		if !ok1 || !ok2 {
			return -1, false
		}
		idx, ok := b.push(exprjit.Ternary(exprjit.OpBetween, lhs, lo, hi))
		return b.negateIf(idx, ok, ex.Negated)
	case sqlast.ExprAnd, sqlast.ExprOr:
		if len(ex.Kids) == 0 {
			return -1, false
		}
		comb := exprjit.OpAnd
		if ex.Kind == sqlast.ExprOr {
			comb = exprjit.OpOr
		}
		acc := int32(-1)
		for i := range ex.Kids {
			sub, ok := b.lowerPred(ex.Kids[i])
			if !ok {
				return -1, false
			}
			if acc, ok = b.chainOp(comb, acc, sub); !ok {
				return -1, false
			}
		}
		return acc, true
	case sqlast.ExprNot:
		if len(ex.Kids) != 1 {
			return -1, false
		}
		sub, ok := b.lowerPred(ex.Kids[0])
		return b.negateIf(sub, ok, true)
	default:
		return -1, false
	}
}

func (d *memoryColumns) newExprBuilder(args []any, first int64, count int, e *MemoryFastExecutor) memoryExprBuilder {
	return memoryExprBuilder{d: d, e: e, args: args, first: first, count: count, nodes: e.optNodes[:0]}
}

func (d *memoryColumns) compileFilterExpr(where *sqlast.Expr, args []any, first int64, count int, e *MemoryFastExecutor) (int, int, int, bool) {
	if where == nil {
		e.optNodes = e.optNodes[:0]
		return -1, 0, 0, true
	}
	b := d.newExprBuilder(args, first, count, e)
	root, ok := b.lowerPred(where)
	if !ok {
		e.optNodes = b.nodes[:0]
		return -1, 0, 0, false
	}
	e.optNodes = b.nodes
	return int(root), b.numCols, b.nBitsets, true
}

func constBoolFilterResult(exec *MemoryFastExecutor, numCols, filtNode int) (val, isConst bool) {
	if numCols != 0 || filtNode < 0 {
		return false, false
	}
	fn := exec.optNodes[filtNode]
	if (fn.Op == exprjit.OpEq || fn.Op == exprjit.OpNe) && fn.A == fn.B {
		return fn.Op == exprjit.OpEq, true
	}
	return false, false
}

func (d *memoryColumns) evalDirectFilterIndices(where *sqlast.Expr, args []any, tbl *tempTable, exec *MemoryFastExecutor) ([]uint32, bool) {
	if exec == nil {
		return nil, false
	}
	filtNode, numCols, nBitsets, ok := d.compileFilterExpr(where, args, tbl.rows.first, tbl.rows.count, exec)
	if !ok {
		return nil, false
	}
	if matchAll, isConst := constBoolFilterResult(exec, numCols, filtNode); isConst {
		if !matchAll {
			return exec.idxOut[:0], true
		}
		exec.idxOut = growSlice(exec.idxOut, tbl.rows.count)
		for i := range tbl.rows.count {
			exec.idxOut[i] = uint32(i)
		}
		return exec.idxOut[:tbl.rows.count], true
	}
	if numCols == 0 && filtNode >= 0 {
		if numCols, ok = d.ensureAggDummyCol(exec, 0); !ok {
			return nil, false
		}
	}
	exec.wireProg = exprjit.Program{Nodes: exec.optNodes, NumCols: numCols, FilterNode: filtNode, ValueNode: -1, Sink: exprjit.SinkFilterIndices}
	var nulls [exprjit.MaxCols][]uint64
	idxs, cnt, err := exec.evalFilterIndicesWithArgs(tbl, exec.wireCols[:numCols], nulls, &exec.wireProg, &exec.wireParams, &exec.wireBitsets, &exec.wireBitsetBits, nBitsets)
	if err != nil {
		return nil, false
	}
	return idxs[:cnt], true
}

func (d *memoryColumns) resolveDirectProjSlots(cols []sqlast.ResultColumn, buf []int) ([]int, bool, bool) {
	slots := buf[:0]
	if len(cols) > len(buf) {
		slots = make([]int, 0, len(cols))
	}
	hasComputed := false
	for i := range cols {
		if cols[i].Scalar != nil {
			if !isPureMemoryScalarProj(cols[i].Scalar) {
				return nil, false, false
			}
			hasComputed = true
			slots = append(slots, -1)
			continue
		}
		s := d.colSlot(cols[i].Path)
		if s < 0 {
			return nil, false, false
		}
		slots = append(slots, s)
	}
	return slots, hasComputed, true
}

func (d *memoryColumns) evalMemoryDirectProjections(
	tbl *tempTable, cols []sqlast.ResultColumn, slots []int, colOIDs []int32, args []any, exec *MemoryFastExecutor,
) bool {
	width := len(slots)
	if exec == nil || width == 0 || width > memoryWireBinaryMaxCols || tbl.rows.count <= 0 {
		return false
	}
	nRows := tbl.rows.count
	maxInputs := exprjit.MaxCols - width
	var decoded [exprjit.MaxCols]int
	for i := range maxInputs {
		decoded[i] = -1
	}
	in := durableWhereInputPool.Get()
	defer durableWhereInputPool.Put(in)
	in.RowCount = nRows
	var res exprjit.EvalResult
	for i, s := range slots {
		if s >= 0 {
			continue
		}
		oid := colOIDs[i]
		if oid != pgDirectOIDInt8 && oid != pgDirectOIDInt4 && oid != pgDirectOIDInt2 && oid != pgDirectOIDFloat8 && oid != pgDirectOIDJSON {
			return false
		}
		b := d.newExprBuilder(args, tbl.rows.first, nRows, exec)
		vIdx, _, _, ok := b.lowerScalarInt(cols[i].Scalar)
		if !ok || b.numCols > maxInputs {
			return false
		}
		if b.numCols == 0 {
			if b.numCols, ok = d.ensureAggDummyCol(exec, 0); !ok {
				return false
			}
			b.colMap[0] = exec.wireCols[0]
		}
		exec.optNodes = b.nodes
		exec.wireProg = exprjit.Program{
			Nodes: exec.optNodes, NumCols: b.numCols,
			FilterNode: -1, ValueNode: int(vIdx), GroupCol: -1,
			Sink: exprjit.SinkProjectI64, FloatMode: exprjit.FloatStrict,
		}
		in.ParamsI64 = exec.wireParams
		for c := range b.numCols {
			phys := b.colMap[c]
			if decoded[c] != phys {
				buf, okD := tbl.rows.decodeInt64ColumnInto(phys, exec.cols[width+c])
				if !okD {
					return false
				}
				exec.cols[width+c] = buf
				decoded[c] = phys
			}
			in.Cols[c] = exec.cols[width+c][:nRows]
		}
		exec.cols[i] = growSlice(exec.cols[i], nRows)
		in.OutI64 = exec.cols[i]
		in.OutNulls = nil
		res = exprjit.EvalResult{}
		if err := exec.ensureJIT().Eval(&exec.wireProg, in, &res); err != nil {
			return false
		}
	}
	return true
}
