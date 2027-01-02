package driver

import (
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/thesyncim/vibecodec/columnbatch"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	exprjit "github.com/thesyncim/vibeexpr"
)

type durableBoundKind uint8

const (
	dBoundColI64 durableBoundKind = iota
	dBoundColF64
	dBoundConstI64
	dBoundConstF64
	dBoundParamI64
	dBoundParamF64
	dBoundI64ToF64
	dBoundNegI64
	dBoundNegF64
	dBoundBinI64
	dBoundBinF64
	dBoundNullI64
	dBoundNullF64
	dBoundSelectI64
	dBoundSelectF64
	dBoundCoalesceI64
	dBoundCoalesceF64
	dBoundNullIfI64
	dBoundMinMaxI64
	dBoundMinMaxF64
	dBoundAbsI64
	dBoundAbsF64
	dBoundSqrtF64
	dBoundModI64
	dBoundBitwiseI64
	dBoundShiftI64
	dBoundJSONBMeta
)

type durableBoundNode struct {
	kind      durableBoundKind
	op        sqlast.ScalarOp
	colPos    int // physical col index during build, remapped to cc.cols index after sort
	pSlot     uint8
	widthBits uint8 // 16, 32, or 64 for dBoundShiftI64
	a, b      int
	constI    int64
	constF    float64
	jsonb     *jsonbBindMeta
}

type durableBoundInterval struct {
	loI, hiI int64
	loF, hiF float64
	isNull   bool
}

type durableExprVal struct {
	node    int32
	bound   int
	isFloat bool
	isConst bool
	constI  int64
	constF  float64
}

type durableProjPlan struct {
	outColIdx    int
	isFloat      bool
	hasNullSynth bool
	maxPrec      bool
	prog         durableExprProg
	cols         []int // exprCol -> index in cc.cols
	floatCols    []int // indices in cc.cols needing NaN/Inf check
	params       []durableParamBind
	bounds       []durableBoundNode
	checkRoot    int
	out          directColumnarCol
}

type durableMultiAggCol struct {
	agg             sqlast.AggKind
	isStar          bool
	isFilteredCount bool
	isFloat         bool
	isDecimal       bool
	colPos          int // physical col index during build, remapped to cc.cols index after sort
}

type durableDecimalBind struct {
	slot    uint8
	colPos  int // physical col index during build, remapped to cc.cols index after sort
	argIdx  int // -1 for literal
	litText string
}

const (
	dStrExact uint8 = iota
	dStrPrefix
	dStrContains
)

type durableStrTargetBind struct {
	argIdx      int // -1 for literal
	slot        uint8
	likeKind    uint8
	isLikeParam bool
	insensitive bool
	lowerOnly   bool
	ciColMask   uint8
	lit         []byte
}

type durableColKind uint8

const (
	dColDefault durableColKind = iota
	dColTemporal
	dColTemporalTrunc
	dColUUIDHi
	dColUUIDLo
	dColJSONB
)

type durableTemporalBind struct {
	argIdx int
	slot   uint8
	kind   typedColumnKind
}

type durableUUIDBind struct {
	argIdx int
	slotHi uint8
	slotLo uint8
}

type durableNowBind struct {
	slot          uint8
	isDate        bool
	preTruncUnit  int64
	postTruncUnit int64
	months        int
	days          int
	dur           time.Duration
}

type durableProbeSet struct {
	slot        uint8
	argIdx      int // >= 0 for = ANY($1) / != ALL($1) slice param, -1 for literal set
	colPos      int // physical col index for decimal, remapped to cc.cols index after sort
	isDecimal   bool
	isTemporal  bool
	tempKind    typedColumnKind
	decBuilt    bool
	scaleCached int
	decTexts    []string
	keys        []int64
	occ         []uint64
	tmpKeys     []int64
}

type durableBitsetBind struct {
	slot    uint8
	colPos  int // physical col index during build, remapped to cc.cols index after sort
	litSet  map[string]struct{}
	built   bool
	gen     uint64
	numDict int
	bits    []uint64
}

type durableMultiAggPlan struct {
	prog          durableExprProg
	cols          []int // exprCol -> index in cc.cols
	colKinds      []durableColKind
	floatCols     []int // indices in cc.cols needing NaN/Inf check
	maxPrec       bool
	params        []durableParamBind
	decs          []durableDecimalBind
	temporalBinds []durableTemporalBind
	uuidBinds     []durableUUIDBind
	nowBinds      []durableNowBind
	maxTruncUnit  int64
	strCols       []int // strViewCol -> index in cc.cols
	strTgts       []durableStrTargetBind
	probeSets     []durableProbeSet
	bitsets       []durableBitsetBind
	arrays        []durableArrayBind
	strProbes     []durableStrProbeSet
	bounds        []durableBoundNode
	aggBounds     []int // bound index per agg (-1 for COUNT(*))
	aggSpecs      []durableMultiAggCol
	usesFilter    bool
}

type durableWhereBuilder struct {
	s             *stmt
	cSchema       *query.ColumnarSchema
	colKinds      []typedColumnKind
	scanCols      []int
	nodes         []exprjit.Node
	exprPhys      []int
	exprKinds     []durableColKind
	floatPhys     []int
	params        []durableParamBind
	decs          []durableDecimalBind
	temporalBinds []durableTemporalBind
	uuidBinds     []durableUUIDBind
	nowBinds      []durableNowBind
	maxTruncUnit  int64
	strPhys       []int
	strTgts       []durableStrTargetBind
	probeSets     []durableProbeSet
	bitsets       []durableBitsetBind
	arrays        []durableArrayBind
	bounds        []durableBoundNode
	nParam        uint8
	usesFloat     bool
	hasArith      bool
	hasNullSynth  bool
	allowInSets   bool
	ext           *durableScanWhereExt
	hasNullI64    bool
	nullI64Val    durableExprVal
	hasNullF64    bool
	nullF64Val    durableExprVal
	maxI64Prec    bool // require |col| <= 2^53 if promoting i64 col for mixed compare
}

func (b *durableWhereBuilder) colTypedKind(phys int) typedColumnKind {
	if phys >= 0 && phys < len(b.colKinds) {
		return b.colKinds[phys]
	}
	return typedNone
}

func (b *durableWhereBuilder) typedColPhys(path *sqlast.PathExpr) (int, typedColumnKind, bool) {
	name, ok := directColumn(path)
	if !ok {
		return -1, typedNone, false
	}
	phys := b.cSchema.IndexOf(name)
	if phys < 0 || phys >= len(b.cSchema.Types) || b.cSchema.Types[phys] != columnbatch.TypeBytes {
		return -1, typedNone, false
	}
	k := b.colTypedKind(phys)
	if !isTemporalTypedKind(k) && k != typedUUID {
		return -1, typedNone, false
	}
	return phys, k, true
}

func (b *durableWhereBuilder) bindTypedCol(phys int, kind durableColKind) (uint8, bool) {
	for i, p := range b.exprPhys {
		k := dColDefault
		if i < len(b.exprKinds) {
			k = b.exprKinds[i]
		}
		if p == phys && k == kind {
			return uint8(i), true
		}
	}
	if len(b.exprPhys) >= exprjit.MaxCols {
		return 0, false
	}
	idx := len(b.exprPhys)
	if kind != dColDefault && len(b.exprKinds) < idx {
		for len(b.exprKinds) < idx {
			b.exprKinds = append(b.exprKinds, dColDefault)
		}
	}
	b.exprPhys = append(b.exprPhys, phys)
	if kind != dColDefault || len(b.exprKinds) > 0 {
		b.exprKinds = append(b.exprKinds, kind)
	}
	if !slices.Contains(b.scanCols, phys) {
		b.scanCols = append(b.scanCols, phys)
	}
	return uint8(idx), true
}

func (b *durableWhereBuilder) lowerInt64VsDecimalLit(lhs int32, op exprjit.Op, raw string, negated bool) (int32, bool) {
	v, isExactInt, ok := parseDecimalLitFloorCeil(raw)
	if !ok {
		return -1, false
	}
	if isExactInt {
		rhs, okR := b.push(exprjit.ConstI64(v))
		if !okR {
			return -1, false
		}
		idx, okE := b.push(exprjit.Binary(op, lhs, rhs))
		return b.negateIf(idx, okE, negated)
	}
	var target int64
	var iOp exprjit.Op
	switch op {
	case exprjit.OpLt, exprjit.OpLe:
		target, iOp = v, exprjit.OpLe
	case exprjit.OpGt, exprjit.OpGe:
		if v == math.MaxInt64 {
			return -1, false
		}
		target, iOp = v+1, exprjit.OpGe
	default:
		return -1, false
	}
	rhs, okR := b.push(exprjit.ConstI64(target))
	if !okR {
		return -1, false
	}
	idx, okE := b.push(exprjit.Binary(iOp, lhs, rhs))
	return b.negateIf(idx, okE, negated)
}

func parseDecimalLitFloorCeil(raw string) (floorVal int64, isExactInt bool, ok bool) {
	s := raw
	if len(s) == 0 {
		return 0, false, false
	}
	neg := false
	if s[0] == '-' {
		neg = true
		s = s[1:]
	} else if s[0] == '+' {
		s = s[1:]
	}
	if len(s) == 0 {
		return 0, false, false
	}
	dot := strings.IndexByte(s, '.')
	intPart := s
	fracPart := ""
	if dot >= 0 {
		intPart = s[:dot]
		fracPart = s[dot+1:]
	}
	if len(intPart) == 0 && len(fracPart) == 0 {
		return 0, false, false
	}
	for i := range len(intPart) {
		if intPart[i] < '0' || intPart[i] > '9' {
			return 0, false, false
		}
	}
	hasNonZeroFrac := false
	for i := range len(fracPart) {
		c := fracPart[i]
		if c < '0' || c > '9' {
			return 0, false, false
		}
		if c != '0' {
			hasNonZeroFrac = true
		}
	}
	var mag int64
	if len(intPart) > 0 {
		u, err := strconv.ParseUint(intPart, 10, 64)
		if err != nil {
			return 0, false, false
		}
		if neg {
			if hasNonZeroFrac {
				if u >= 1<<63 {
					return 0, false, false
				}
				return -int64(u) - 1, false, true
			}
			if u > 1<<63 {
				return 0, false, false
			}
			return -int64(u), true, true
		}
		if u > math.MaxInt64 {
			return 0, false, false
		}
		mag = int64(u)
	} else if neg && hasNonZeroFrac {
		return -1, false, true
	}
	if !hasNonZeroFrac {
		return mag, true, true
	}
	return mag, false, true
}

func (b *durableWhereBuilder) push(n exprjit.Node) (int32, bool) {
	if len(b.nodes) >= exprjit.MaxOps {
		return -1, false
	}
	b.nodes = append(b.nodes, n)
	return int32(len(b.nodes) - 1), true
}

func (b *durableWhereBuilder) pushBound(bn durableBoundNode) (int, bool) {
	if len(b.bounds) >= exprjit.MaxOps {
		return -1, false
	}
	b.bounds = append(b.bounds, bn)
	return len(b.bounds) - 1, true
}

func (b *durableWhereBuilder) recordFloatPhys(phys int) {
	b.usesFloat = true
	if !slices.Contains(b.floatPhys, phys) {
		b.floatPhys = append(b.floatPhys, phys)
	}
}

func (b *durableWhereBuilder) colNodeWithBound(path *sqlast.PathExpr) (int32, int, columnbatch.ColType, bool) {
	return b.colNodeWithBoundKind(path, false)
}

func (b *durableWhereBuilder) groupColNode(path *sqlast.PathExpr) (int32, int, columnbatch.ColType, bool) {
	return b.colNodeWithBoundKind(path, true)
}

func (b *durableWhereBuilder) colNodeWithBoundKind(path *sqlast.PathExpr, allowBytes bool) (int32, int, columnbatch.ColType, bool) {
	name, ok := directColumn(path)
	if !ok {
		return -1, -1, 0, false
	}
	phys := b.cSchema.IndexOf(name)
	if phys < 0 || phys >= len(b.cSchema.Types) {
		return -1, -1, 0, false
	}
	typ := b.cSchema.Types[phys]
	switch typ {
	case columnbatch.TypeInt64, columnbatch.TypeFloat64, columnbatch.TypeBool, columnbatch.TypeDecimal:
	case columnbatch.TypeBytes:
		if !allowBytes {
			return -1, -1, 0, false
		}
	default:
		return -1, -1, 0, false
	}
	if typ == columnbatch.TypeFloat64 {
		b.recordFloatPhys(phys)
	}
	idx, ok := b.bindTypedCol(phys, dColDefault)
	if !ok {
		return -1, -1, 0, false
	}
	node := exprjit.ColRef(idx)
	bk := dBoundColI64
	if typ == columnbatch.TypeFloat64 {
		node = exprjit.F64ColRef(idx)
		bk = dBoundColF64
	}
	ni, ok := b.push(node)
	if !ok {
		return -1, -1, 0, false
	}
	bi, ok := b.pushBound(durableBoundNode{kind: bk, colPos: phys})
	return ni, bi, typ, ok
}

func (b *durableWhereBuilder) colNodeWithPhys(path *sqlast.PathExpr) (int32, int, int, columnbatch.ColType, bool) {
	ni, bi, typ, ok := b.colNodeWithBoundKind(path, false)
	if !ok {
		return -1, -1, -1, 0, false
	}
	phys := b.bounds[bi].colPos
	return ni, bi, phys, typ, true
}

func (b *durableWhereBuilder) bindDecimalOperand(op *sqlast.Operand, colPhys int) (int32, bool) {
	if b.nParam >= exprjit.MaxParams {
		return -1, false
	}
	var db durableDecimalBind
	db.colPos = colPhys
	switch op.Kind {
	case sqlast.OperandNumber:
		db.argIdx = -1
		db.litText = op.Text
	case sqlast.OperandParam:
		argIdx, ok := resolveDirectParamIdx(b.s, op.Ordinal)
		if !ok {
			return -1, false
		}
		db.argIdx = argIdx
	default:
		return -1, false
	}
	sl := b.nParam
	b.nParam++
	db.slot = sl
	b.decs = append(b.decs, db)
	return b.push(exprjit.ParamI64(int(sl)))
}

func (b *durableWhereBuilder) colNode(path *sqlast.PathExpr) (int32, columnbatch.ColType, bool) {
	ni, _, typ, ok := b.colNodeWithBound(path)
	return ni, typ, ok
}

func (b *durableWhereBuilder) bindParam(argIdx int, isFloat bool) (uint8, bool) {
	for _, pb := range b.params {
		if pb.argIdx == argIdx {
			if pb.isFloat != isFloat {
				return 0, false
			}
			return pb.slot, true
		}
	}
	if b.nParam >= exprjit.MaxParams {
		return 0, false
	}
	sl := b.nParam
	b.nParam++
	b.params = append(b.params, durableParamBind{argIdx: argIdx, slot: sl, isFloat: isFloat})
	return sl, true
}

func (b *durableWhereBuilder) operandNode(op *sqlast.Operand, isFloat bool) (int32, bool) {
	ev, ok := b.operandVal(op, isFloat)
	return ev.node, ok
}

func (b *durableWhereBuilder) operandVal(op *sqlast.Operand, isFloat bool) (durableExprVal, bool) {
	if op.Kind == sqlast.OperandNumber {
		if isFloat {
			f, err := strconv.ParseFloat(op.Text, 64)
			if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
				return durableExprVal{}, false
			}
			ni, ok := b.push(exprjit.F64Const(f))
			if !ok {
				return durableExprVal{}, false
			}
			bi, ok := b.pushBound(durableBoundNode{kind: dBoundConstF64, constF: f})
			return durableExprVal{node: ni, bound: bi, isFloat: true, isConst: true, constF: f}, ok
		}
		v, err := strconv.ParseInt(op.Text, 10, 64)
		if err != nil {
			return durableExprVal{}, false
		}
		ni, ok := b.push(exprjit.ConstI64(v))
		if !ok {
			return durableExprVal{}, false
		}
		bi, ok := b.pushBound(durableBoundNode{kind: dBoundConstI64, constI: v})
		return durableExprVal{node: ni, bound: bi, isConst: true, constI: v}, ok
	}
	if op.Kind != sqlast.OperandParam {
		return durableExprVal{}, false
	}
	argIdx, ok := resolveDirectParamIdx(b.s, op.Ordinal)
	if !ok {
		return durableExprVal{}, false
	}
	sl, ok := b.bindParam(argIdx, isFloat)
	if !ok {
		return durableExprVal{}, false
	}
	if isFloat {
		ni, ok := b.push(exprjit.ParamF64(int(sl)))
		if !ok {
			return durableExprVal{}, false
		}
		bi, ok := b.pushBound(durableBoundNode{kind: dBoundParamF64, pSlot: sl})
		return durableExprVal{node: ni, bound: bi, isFloat: true}, ok
	}
	ni, ok := b.push(exprjit.ParamI64(int(sl)))
	if !ok {
		return durableExprVal{}, false
	}
	bi, ok := b.pushBound(durableBoundNode{kind: dBoundParamI64, pSlot: sl})
	return durableExprVal{node: ni, bound: bi}, ok
}

func (b *durableWhereBuilder) promoteToFloat(ev durableExprVal) (durableExprVal, bool) {
	if ev.isFloat {
		return ev, true
	}
	if ev.isConst {
		if absU64(ev.constI) > 1<<53 {
			return durableExprVal{}, false
		}
		f := float64(ev.constI)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return durableExprVal{}, false
		}
		ni, ok := b.push(exprjit.F64Const(f))
		if !ok {
			return durableExprVal{}, false
		}
		bi, ok := b.pushBound(durableBoundNode{kind: dBoundConstF64, constF: f})
		return durableExprVal{node: ni, bound: bi, isFloat: true, isConst: true, constF: f}, ok
	}
	b.maxI64Prec = true
	ni, ok := b.push(exprjit.Unary(exprjit.OpI64ToF64, ev.node))
	if !ok {
		return durableExprVal{}, false
	}
	bi, ok := b.pushBound(durableBoundNode{kind: dBoundI64ToF64, a: ev.bound})
	return durableExprVal{node: ni, bound: bi, isFloat: true}, ok
}

func (b *durableWhereBuilder) nullVal(isFloat bool) (durableExprVal, bool) {
	if !b.hasNullI64 {
		c0, ok := b.push(exprjit.ConstI64(0))
		if !ok {
			return durableExprVal{}, false
		}
		ni, ok := b.push(exprjit.Binary(exprjit.OpNullIf, c0, c0))
		if !ok {
			return durableExprVal{}, false
		}
		bi, ok := b.pushBound(durableBoundNode{kind: dBoundNullI64})
		if !ok {
			return durableExprVal{}, false
		}
		b.hasNullSynth = true
		b.hasNullI64 = true
		b.nullI64Val = durableExprVal{node: ni, bound: bi}
	}
	if !isFloat {
		return b.nullI64Val, true
	}
	if !b.hasNullF64 {
		ni, ok := b.push(exprjit.Unary(exprjit.OpI64ToF64, b.nullI64Val.node))
		if !ok {
			return durableExprVal{}, false
		}
		bi, ok := b.pushBound(durableBoundNode{kind: dBoundNullF64})
		if !ok {
			return durableExprVal{}, false
		}
		b.hasNullF64 = true
		b.nullF64Val = durableExprVal{node: ni, bound: bi, isFloat: true}
	}
	return b.nullF64Val, true
}

func remapProbeSets(ps []durableProbeSet, scanCols []int) []durableProbeSet {
	for i := range ps {
		if ps[i].isDecimal {
			ps[i].colPos = slices.Index(scanCols, ps[i].colPos)
		}
	}
	return ps
}

func remapBitsets(bs []durableBitsetBind, scanCols []int) []durableBitsetBind {
	for i := range bs {
		bs[i].colPos = slices.Index(scanCols, bs[i].colPos)
	}
	return bs
}

func remapIndices(src []int, scanCols []int) []int {
	if len(src) == 0 {
		return nil
	}
	out := make([]int, len(src))
	for i, phys := range src {
		out[i] = slices.Index(scanCols, phys)
	}
	return out
}

func remapBounds(bounds []durableBoundNode, scanCols []int) []durableBoundNode {
	for i := range bounds {
		if bounds[i].kind == dBoundColI64 || bounds[i].kind == dBoundColF64 {
			bounds[i].colPos = slices.Index(scanCols, bounds[i].colPos)
		}
	}
	return bounds
}

func remapDecBinds(decs []durableDecimalBind, scanCols []int) []durableDecimalBind {
	for i := range decs {
		decs[i].colPos = slices.Index(scanCols, decs[i].colPos)
	}
	return decs
}

func scaleDecimalLiteralToInt64Exact(num string, scale int) (int64, bool) {
	if scale < 0 || len(num) == 0 {
		return 0, false
	}
	neg := false
	i := 0
	switch num[0] {
	case '-':
		neg = true
		i = 1
	case '+':
		i = 1
	}
	if i >= len(num) {
		return 0, false
	}
	maxMag := uint64(math.MaxInt64)
	if neg {
		maxMag = uint64(1) << 63
	}
	var acc uint64
	seenDot := false
	fracUsed := 0
	seenDigit := false
	for ; i < len(num); i++ {
		c := num[i]
		if c == '.' {
			if seenDot {
				return 0, false
			}
			seenDot = true
			continue
		}
		if c < '0' || c > '9' {
			return 0, false
		}
		seenDigit = true
		d := uint64(c - '0')
		if seenDot {
			if fracUsed >= scale {
				if d != 0 {
					return 0, false
				}
				continue
			}
			fracUsed++
		}
		if acc > (maxMag-d)/10 {
			return 0, false
		}
		acc = acc*10 + d
	}
	if !seenDigit {
		return 0, false
	}
	for fracUsed < scale {
		if acc > maxMag/10 {
			return 0, false
		}
		acc *= 10
		fracUsed++
	}
	if neg {
		if acc == uint64(1)<<63 {
			return math.MinInt64, true
		}
		return -int64(acc), true
	}
	return int64(acc), true
}

func coerceDurableDecimalArg(raw any, scale int) (int64, bool) {
	switch x := raw.(type) {
	case string:
		return scaleDecimalLiteralToInt64Exact(x, scale)
	case []byte:
		return scaleDecimalLiteralToInt64Exact(string(x), scale)
	case *string:
		if x != nil {
			return scaleDecimalLiteralToInt64Exact(*x, scale)
		}
	case *[]byte:
		if x != nil {
			return scaleDecimalLiteralToInt64Exact(string(*x), scale)
		}
	default:
		v, ok := coerceDurableIntArg(raw)
		if !ok || scale < 0 {
			return 0, false
		}
		for range scale {
			if v > math.MaxInt64/10 || v < math.MinInt64/10 {
				return 0, false
			}
			v *= 10
		}
		return v, true
	}
	return 0, false
}

func bindDurableDecimals(decs []durableDecimalBind, cc *directColumnarCache, args []any, in *exprjit.EvalInput) bool {
	for _, db := range decs {
		scale := int(cc.cols[db.colPos].scale)
		var v int64
		var ok bool
		if db.argIdx < 0 {
			v, ok = scaleDecimalLiteralToInt64Exact(db.litText, scale)
		} else if db.argIdx < len(args) {
			v, ok = coerceDurableDecimalArg(args[db.argIdx], scale)
		}
		if !ok {
			return false
		}
		in.ParamsI64[db.slot] = v
	}
	return true
}

func isExactNumericParam(raw any) bool {
	switch x := raw.(type) {
	case int:
		return absU64(int64(x)) <= uint64(1)<<53
	case int8, int16, int32, uint8, uint16, uint32:
		return true
	case int64:
		return absU64(x) <= uint64(1)<<53
	case uint64:
		return x <= uint64(1)<<53
	case uint:
		return uint64(x) <= uint64(1)<<53
	case float32:
		return !math.IsNaN(float64(x)) && !math.IsInf(float64(x), 0)
	case float64:
		return !math.IsNaN(x) && !math.IsInf(x, 0)
	case string:
		_, _, _, ok := parsePGExactFloat64(strings.TrimSpace(x))
		return ok
	case []byte:
		_, _, _, ok := parsePGExactFloat64(strings.TrimSpace(string(x)))
		return ok
	default:
		return false
	}
}

func isUncastDecimalLit(se *sqlast.ScalarExpr) bool {
	for se != nil && se.Kind == sqlast.ScalarUnary && (se.Op == sqlast.ScalarPositive || se.Op == sqlast.ScalarNegative) {
		se = se.Left
	}
	if se == nil || se.Kind != sqlast.ScalarLiteral || se.Value.Kind != sqlast.OperandNumber {
		return false
	}
	if se.Value.Type == sqlast.SQLTypeFloat8 {
		return false
	}
	return strings.ContainsAny(se.Value.Text, ".eE")
}
