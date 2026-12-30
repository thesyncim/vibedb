package driver

import (
	"math"
	"math/bits"
	"strconv"
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibemem/memlife"
)

type memoryF64Scratch struct {
	outF64     [memoryWireBinaryMaxCols][]float64
	f64Params  [exprjit.MaxParams]float64
	strViews   []exprjit.StringView16
	strArena   exprjit.StringArena
	strTgts    [exprjit.MaxStrViewCols][]byte
	colF64Mask uint32
}

var memoryF64ScratchPool = memlife.NewPool(
	func() *memoryF64Scratch { return &memoryF64Scratch{} },
	func(ms *memoryF64Scratch) bool {
		ms.colF64Mask = 0
		ms.strArena.Reset()
		return true
	},
)

type memoryStrTgtBind struct {
	argIdx       int // -1 for literal
	slot         uint8
	isLikePrefix bool
	lit          string
}

type memoryExprVal struct {
	node    int32
	isFloat bool
	isConst bool
	constI  int64
	constF  float64
	loI     int64
	hiI     int64
}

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
	d            *memoryColumns
	e            *MemoryFastExecutor
	args         []any
	first        int64
	count        int
	nodes        []exprjit.Node
	colMap       [exprjit.MaxCols]int
	colNodeIdx   [exprjit.MaxCols]int32
	numCols      int
	nParams      int
	nFloatParams int
	f64Params    [exprjit.MaxParams]float64
	nBitsets     int
	usesFloat    bool
	maxI64Prec   bool
	usesStrKeys  bool
	strTgts      [exprjit.MaxStrViewCols]memoryStrTgtBind
	nStrTgts     int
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

func (b *memoryExprBuilder) paramOrConstF64(f float64) (int32, bool) {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return -1, false
	}
	b.usesFloat = true
	if b.nFloatParams < exprjit.MaxParams {
		s := b.nFloatParams
		b.f64Params[s], b.nFloatParams = f, s+1
		return b.push(exprjit.ParamF64(s))
	}
	return b.push(exprjit.F64Const(f))
}

func (b *memoryExprBuilder) bindStrTgt(lit string, argIdx int, isLikePrefix bool) (uint8, bool) {
	for i := range b.nStrTgts {
		tb := &b.strTgts[i]
		if tb.argIdx == argIdx && tb.isLikePrefix == isLikePrefix && (argIdx >= 0 || tb.lit == lit) {
			return tb.slot, true
		}
	}
	if b.nStrTgts >= exprjit.MaxStrViewCols {
		return 0, false
	}
	sl := uint8(b.nStrTgts)
	b.strTgts[sl] = memoryStrTgtBind{argIdx: argIdx, slot: sl, isLikePrefix: isLikePrefix, lit: lit}
	b.nStrTgts++
	return sl, true
}

func (b *memoryExprBuilder) populateStrKeys(ms *memoryF64Scratch, in *exprjit.EvalInput) bool {
	if !b.usesStrKeys {
		return true
	}
	if b.d.keys == nil {
		return false
	}
	ms.strViews = growSlice(ms.strViews, b.count)
	ms.strArena.Reset()
	var keyBuf [maxPageKeyBytes]byte
	for r := range b.count {
		ms.strViews[r] = ms.strArena.Append(b.d.keys.appendKey(keyBuf[:0], r))
	}
	in.StrViewCols[0] = ms.strViews[:b.count]
	in.StrViewArenas[0] = ms.strArena.Bytes()
	in.StrViewNulls[0] = nil
	for i := range b.nStrTgts {
		tb := &b.strTgts[i]
		if tb.argIdx < 0 {
			in.StrViewTargets[tb.slot] = byteview.Bytes(tb.lit)
			continue
		}
		if tb.argIdx >= len(b.args) {
			return false
		}
		val, ok := coerceDurableStringArg(b.args[tb.argIdx], ms.strTgts[tb.slot])
		ms.strTgts[tb.slot] = val
		if !ok {
			return false
		}
		if tb.isLikePrefix {
			pfx, isExact, okP := parsePurePrefixLikeBytes(val)
			if !okP || isExact {
				return false
			}
			val = pfx
		}
		in.StrViewTargets[tb.slot] = val
	}
	return true
}

func (b *memoryExprBuilder) lowerTextKeyPred(ex *sqlast.Expr, isLike bool) (int32, bool) {
	if ex.RightPath != nil {
		return -1, false
	}
	var sop exprjit.StrView16Op
	if isLike {
		if ex.Insensitive {
			return -1, false
		}
		sop = exprjit.StrOpPrefix
	} else {
		var okOp bool
		if sop, okOp = exprStrCompareOp(ex.Op); !okOp {
			return -1, false
		}
	}
	var tgtSlot uint8
	var ok bool
	if ex.Value.Kind == sqlast.OperandString {
		if isLike {
			pfx, isExact, okP := parsePurePrefixLikeBytes(byteview.Bytes(ex.Value.Text))
			if !okP {
				return -1, false
			}
			if isExact {
				sop = exprjit.StrOpEq
			}
			tgtSlot, ok = b.bindStrTgt(ex.Value.Text[:len(pfx)], -1, false)
		} else {
			tgtSlot, ok = b.bindStrTgt(ex.Value.Text, -1, false)
		}
	} else if ex.Value.Kind == sqlast.OperandParam && ex.Value.Ordinal >= 0 && ex.Value.Ordinal < len(b.args) {
		tgtSlot, ok = b.bindStrTgt("", ex.Value.Ordinal, isLike)
	}
	if !ok {
		return -1, false
	}
	b.usesStrKeys = true
	idx, ok := b.push(exprjit.StrView16Cmp(0, sop, int(tgtSlot)))
	return b.negateIf(idx, ok, ex.Negated)
}

func parseInt64TextNoAlloc(s string) (int64, bool) {
	if len(s) == 0 || s == "-0" {
		return 0, false
	}
	neg := false
	i := 0
	if s[0] == '-' {
		neg = true
		i = 1
	} else if s[0] == '+' {
		i = 1
	}
	if i >= len(s) {
		return 0, false
	}
	maxMag := uint64(math.MaxInt64)
	if neg {
		maxMag = uint64(1) << 63
	}
	var acc uint64
	for ; i < len(s); i++ {
		c := s[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		d := uint64(c - '0')
		if acc > (maxMag-d)/10 {
			return 0, false
		}
		acc = acc*10 + d
	}
	if neg {
		if acc == uint64(1)<<63 {
			return math.MinInt64, true
		}
		return -int64(acc), true
	}
	return int64(acc), true
}

func (b *memoryExprBuilder) memoryIntOperand(op *sqlast.Operand) (int64, bool) {
	if op.Kind == sqlast.OperandNumber {
		return parseInt64TextNoAlloc(op.Text)
	}
	return columnInt(op, b.args)
}

func (b *memoryExprBuilder) memoryScalarIsFloatHint(se *sqlast.ScalarExpr) bool {
	if se == nil {
		return false
	}
	switch se.Kind {
	case sqlast.ScalarLiteral:
		if se.Value.Kind == sqlast.OperandNumber {
			_, ok := parseInt64TextNoAlloc(se.Value.Text)
			return !ok
		}
	case sqlast.ScalarUnary:
		return b.memoryScalarIsFloatHint(se.Left)
	case sqlast.ScalarBinary:
		return b.memoryScalarIsFloatHint(se.Left) || b.memoryScalarIsFloatHint(se.Right)
	}
	return false
}

func (b *memoryExprBuilder) operandFloat(op *sqlast.Operand) (float64, bool) {
	if op.Kind == sqlast.OperandNumber {
		return coerceMemoryFloatText(op.Text)
	}
	if op.Kind == sqlast.OperandParam && op.Ordinal >= 0 && op.Ordinal < len(b.args) {
		f, ok := coerceDurableFloatArg(b.args[op.Ordinal])
		return f, ok && !math.IsInf(f, 0)
	}
	return 0, false
}

func (b *memoryExprBuilder) promoteMemoryFloat(ev memoryExprVal) (memoryExprVal, bool) {
	if ev.isFloat {
		return ev, true
	}
	if ev.isConst {
		f := float64(ev.constI)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return memoryExprVal{}, false
		}
		ni, ok := b.push(exprjit.F64Const(f))
		return memoryExprVal{node: ni, isFloat: true, isConst: true, constF: f}, ok
	}
	if ev.loI < -(1<<53) || ev.hiI > (1<<53) {
		return memoryExprVal{}, false
	}
	b.usesFloat, b.maxI64Prec = true, true
	ni, ok := b.push(exprjit.Unary(exprjit.OpI64ToF64, ev.node))
	return memoryExprVal{node: ni, isFloat: true}, ok
}

func (b *memoryExprBuilder) lowerScalarVal(se *sqlast.ScalarExpr, hintFloat bool) (memoryExprVal, bool) {
	if se == nil || se.TypedConstant {
		return memoryExprVal{}, false
	}
	switch se.Kind {
	case sqlast.ScalarPath:
		slot := b.d.colSlot(se.Path)
		lo, hi, ok := b.d.intColBounds(slot, b.first, b.count)
		if !ok {
			return memoryExprVal{}, false
		}
		ni, ok := b.colNode(slot, false)
		return memoryExprVal{node: ni, loI: lo, hiI: hi}, ok
	case sqlast.ScalarLiteral:
		if !hintFloat {
			if v, ok := b.memoryIntOperand(&se.Value); ok {
				ni, okN := b.paramOrConst(v)
				return memoryExprVal{node: ni, isConst: true, constI: v, loI: v, hiI: v}, okN
			}
		}
		if f, ok := b.operandFloat(&se.Value); ok {
			ni, okN := b.paramOrConstF64(f)
			return memoryExprVal{node: ni, isFloat: true, isConst: true, constF: f}, okN
		}
		return memoryExprVal{}, false
	case sqlast.ScalarUnary:
		sub, ok := b.lowerScalarVal(se.Left, hintFloat)
		if !ok {
			return memoryExprVal{}, false
		}
		if se.Op == sqlast.ScalarPositive {
			return sub, true
		}
		if se.Op != sqlast.ScalarNegative {
			return memoryExprVal{}, false
		}
		if sub.isFloat {
			if sub.isConst {
				f := -sub.constF
				ni, okN := b.push(exprjit.F64Const(f))
				return memoryExprVal{node: ni, isFloat: true, isConst: true, constF: f}, okN
			}
			ni, okN := b.push(exprjit.Unary(exprjit.OpF64Neg, sub.node))
			return memoryExprVal{node: ni, isFloat: true}, okN
		}
		if sub.loI == math.MinInt64 {
			return memoryExprVal{}, false
		}
		ni, okN := b.push(exprjit.Unary(exprjit.OpNeg, sub.node))
		return memoryExprVal{node: ni, isConst: sub.isConst, constI: -sub.constI, loI: -sub.hiI, hiI: -sub.loI}, okN
	case sqlast.ScalarBinary:
		wantFloat := hintFloat || b.memoryScalarIsFloatHint(se.Left) || b.memoryScalarIsFloatHint(se.Right)
		lhs, ok1 := b.lowerScalarVal(se.Left, wantFloat)
		rhs, ok2 := b.lowerScalarVal(se.Right, wantFloat)
		if !ok1 || !ok2 {
			return memoryExprVal{}, false
		}
		if lhs.isFloat || rhs.isFloat {
			var ok bool
			if lhs, ok = b.promoteMemoryFloat(lhs); !ok {
				return memoryExprVal{}, false
			}
			if rhs, ok = b.promoteMemoryFloat(rhs); !ok {
				return memoryExprVal{}, false
			}
			if se.Op == sqlast.ScalarDivide && (!rhs.isConst || rhs.constF == 0 || math.IsNaN(rhs.constF) || math.IsInf(rhs.constF, 0)) {
				return memoryExprVal{}, false
			}
			op, okOp := scalarFloatOp(se.Op)
			if !okOp {
				return memoryExprVal{}, false
			}
			ni, okN := b.push(exprjit.Binary(op, lhs.node, rhs.node))
			return memoryExprVal{node: ni, isFloat: true}, okN
		}
		if se.Op == sqlast.ScalarDivide {
			if !rhs.isConst || rhs.constI == 0 || (rhs.constI == -1 && lhs.loI == math.MinInt64) {
				return memoryExprVal{}, false
			}
			q0, q1 := lhs.loI/rhs.constI, lhs.hiI/rhs.constI
			ni, okN := b.push(exprjit.Node{Op: exprjit.OpDivConst, A: lhs.node, B: -1, C: -1, Imm: rhs.constI})
			return memoryExprVal{node: ni, loI: min(q0, q1), hiI: max(q0, q1)}, okN
		}
		op, lo, hi, ok := scalarBinaryOpBounds(se.Op, lhs.loI, lhs.hiI, rhs.loI, rhs.hiI)
		if !ok {
			return memoryExprVal{}, false
		}
		ni, okN := b.push(exprjit.Binary(op, lhs.node, rhs.node))
		return memoryExprVal{node: ni, loI: lo, hiI: hi}, okN
	default:
		return memoryExprVal{}, false
	}
}

func coerceMemoryFloatText(s string) (float64, bool) {
	f, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, false
	}
	return f, true
}

func (b *memoryExprBuilder) lowerScalarInt(se *sqlast.ScalarExpr) (int32, int64, int64, bool) {
	ev, ok := b.lowerScalarVal(se, false)
	if !ok || ev.isFloat {
		return -1, 0, 0, false
	}
	return ev.node, ev.loI, ev.hiI, true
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
	if lhsSlot == b.d.primary && b.d.keys != nil {
		return b.lowerTextKeyPred(ex, false)
	}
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
	if rhsVal, okV := b.memoryIntOperand(&ex.Value); okV {
		lhs, ok := b.colNode(lhsSlot, false)
		if !ok {
			return -1, false
		}
		idx, ok := b.cmpConst(op, lhs, rhsVal)
		return b.negateIf(idx, ok, ex.Negated)
	}
	lo, hi, okB := b.d.intColBounds(lhsSlot, b.first, b.count)
	rhsF, okF := b.operandFloat(&ex.Value)
	if !okB || !okF {
		return -1, false
	}
	lhsNode, ok := b.colNode(lhsSlot, false)
	if !ok {
		return -1, false
	}
	lhsF, ok := b.promoteMemoryFloat(memoryExprVal{node: lhsNode, loI: lo, hiI: hi})
	if !ok {
		return -1, false
	}
	rhsNode, ok := b.paramOrConstF64(rhsF)
	if !ok {
		return -1, false
	}
	fop := exprjit.OpF64Eq + (op - exprjit.OpEq)
	idx, ok := b.push(exprjit.Binary(fop, lhsF.node, rhsNode))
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
		if !opOK {
			return -1, false
		}
		wantFloat := b.memoryScalarIsFloatHint(ex.ScalarLeft) || b.memoryScalarIsFloatHint(ex.ScalarRight)
		lhs, ok1 := b.lowerScalarVal(ex.ScalarLeft, wantFloat)
		rhs, ok2 := b.lowerScalarVal(ex.ScalarRight, wantFloat)
		if !ok1 || !ok2 {
			return -1, false
		}
		if lhs.isFloat || rhs.isFloat {
			var ok bool
			if lhs, ok = b.promoteMemoryFloat(lhs); !ok {
				return -1, false
			}
			if rhs, ok = b.promoteMemoryFloat(rhs); !ok {
				return -1, false
			}
			op = exprjit.OpF64Eq + (op - exprjit.OpEq)
		}
		idx, ok := b.push(exprjit.Binary(op, lhs.node, rhs.node))
		return b.negateIf(idx, ok, ex.Negated)
	case sqlast.ExprIsNull:
		if b.d.colSlot(ex.Path) < 0 {
			return -1, false
		}
		// memoryColumns stores strictly non-null columns and primary keys.
		return b.boolConst(ex.Negated)
	case sqlast.ExprIn:
		return b.lowerIn(ex)
	case sqlast.ExprLike:
		slot := b.d.colSlot(ex.Path)
		if slot == b.d.primary && b.d.keys != nil {
			return b.lowerTextKeyPred(ex, true)
		}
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
	if where == nil {
		exec.optNodes = exec.optNodes[:0]
		exec.idxOut = growSlice(exec.idxOut, tbl.rows.count)
		for i := range tbl.rows.count {
			exec.idxOut[i] = uint32(i)
		}
		return exec.idxOut[:tbl.rows.count], true
	}
	b := d.newExprBuilder(args, tbl.rows.first, tbl.rows.count, exec)
	root, ok := b.lowerPred(where)
	if !ok {
		exec.optNodes = b.nodes[:0]
		return nil, false
	}
	exec.optNodes = b.nodes
	filtNode, numCols, nBitsets := int(root), b.numCols, b.nBitsets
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
		b.colMap[0] = exec.wireCols[0]
	}
	exec.wireProg = exprjit.Program{Nodes: exec.optNodes, NumCols: numCols, FilterNode: filtNode, ValueNode: -1, Sink: exprjit.SinkFilterIndices, FloatMode: exprjit.FloatStrict}
	if !b.usesFloat && !b.usesStrKeys {
		var nulls [exprjit.MaxCols][]uint64
		idxs, cnt, err := exec.evalFilterIndicesWithArgs(tbl, exec.wireCols[:numCols], nulls, &exec.wireProg, &exec.wireParams, &exec.wireBitsets, &exec.wireBitsetBits, nBitsets)
		if err != nil {
			return nil, false
		}
		return idxs[:cnt], true
	}
	in := durableWhereInputPool.Get()
	defer durableWhereInputPool.Put(in)
	in.RowCount = tbl.rows.count
	in.ParamsI64 = exec.wireParams
	in.ParamsF64 = b.f64Params
	for s := range nBitsets {
		in.Bitsets[s], in.BitsetSlotsBits[s] = exec.wireBitsets[s][:], exec.wireBitsetBits[s]
	}
	for c := range numCols {
		buf, okD := tbl.rows.decodeInt64ColumnInto(b.colMap[c], exec.cols[c])
		if !okD {
			return nil, false
		}
		exec.cols[c], in.Cols[c] = buf, buf
	}
	if b.usesStrKeys {
		ms := memoryF64ScratchPool.Get()
		defer memoryF64ScratchPool.Put(ms)
		if !b.populateStrKeys(ms, in) {
			return nil, false
		}
	}
	exec.idxOut = growSlice(exec.idxOut, tbl.rows.count)
	in.OutIndices = exec.idxOut[:tbl.rows.count]
	var res exprjit.EvalResult
	if err := exec.ensureJIT().Eval(&exec.wireProg, in, &res); err != nil {
		return nil, false
	}
	return exec.idxOut[:res.Count], true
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
) (*memoryF64Scratch, bool) {
	width := len(slots)
	if exec == nil || width == 0 || width > memoryWireBinaryMaxCols || tbl.rows.count <= 0 {
		return nil, false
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
	var ms *memoryF64Scratch
	var res exprjit.EvalResult
	for i, s := range slots {
		if s >= 0 {
			continue
		}
		b := d.newExprBuilder(args, tbl.rows.first, nRows, exec)
		ev, ok := b.lowerScalarVal(cols[i].Scalar, false)
		if !ok || b.numCols > maxInputs {
			if ms != nil {
				memoryF64ScratchPool.Put(ms)
			}
			return nil, false
		}
		oid := colOIDs[i]
		if ev.isFloat {
			if oid != pgDirectOIDFloat8 {
				if ms != nil {
					memoryF64ScratchPool.Put(ms)
				}
				return nil, false
			}
		} else if oid != pgDirectOIDInt8 && oid != pgDirectOIDInt4 && oid != pgDirectOIDInt2 && oid != pgDirectOIDFloat8 && oid != pgDirectOIDJSON {
			if ms != nil {
				memoryF64ScratchPool.Put(ms)
			}
			return nil, false
		}
		if b.numCols == 0 {
			if b.numCols, ok = d.ensureAggDummyCol(exec, 0); !ok {
				if ms != nil {
					memoryF64ScratchPool.Put(ms)
				}
				return nil, false
			}
			b.colMap[0] = exec.wireCols[0]
		}
		sink := exprjit.SinkProjectI64
		if ev.isFloat {
			sink = exprjit.SinkProjectF64
		}
		exec.optNodes = b.nodes
		exec.wireProg = exprjit.Program{
			Nodes: exec.optNodes, NumCols: b.numCols,
			FilterNode: -1, ValueNode: int(ev.node), GroupCol: -1,
			Sink: sink, FloatMode: exprjit.FloatStrict,
		}
		in.ParamsI64 = exec.wireParams
		in.ParamsF64 = b.f64Params
		for c := range b.numCols {
			phys := b.colMap[c]
			if decoded[c] != phys {
				buf, okD := tbl.rows.decodeInt64ColumnInto(phys, exec.cols[width+c])
				if !okD {
					if ms != nil {
						memoryF64ScratchPool.Put(ms)
					}
					return nil, false
				}
				exec.cols[width+c] = buf
				decoded[c] = phys
			}
			in.Cols[c] = exec.cols[width+c][:nRows]
		}
		if ev.isFloat {
			if ms == nil {
				ms = memoryF64ScratchPool.Get()
			}
			ms.outF64[i] = growSlice(ms.outF64[i], nRows)
			ms.colF64Mask |= uint32(1) << uint(i)
			in.OutI64 = nil
			in.OutF64 = ms.outF64[i]
		} else {
			exec.cols[i] = growSlice(exec.cols[i], nRows)
			in.OutF64 = nil
			in.OutI64 = exec.cols[i]
		}
		in.OutNulls = nil
		res = exprjit.EvalResult{}
		if err := exec.ensureJIT().Eval(&exec.wireProg, in, &res); err != nil {
			if ms != nil {
				memoryF64ScratchPool.Put(ms)
			}
			return nil, false
		}
	}
	return ms, true
}
