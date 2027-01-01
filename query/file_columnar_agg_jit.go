package query

import (
	"bytes"
	"math"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibemem/memlife"
)

func getVCSDInstantJIT() *TieredExprExecutor {
	return SharedExprJIT()
}

var (
	exprjitI64CmpOps = [6]exprjit.Op{Eq: exprjit.OpEq, Ne: exprjit.OpNe, Lt: exprjit.OpLt, Le: exprjit.OpLe, Gt: exprjit.OpGt, Ge: exprjit.OpGe}
	exprjitF64CmpOps = [6]exprjit.Op{Eq: exprjit.OpF64Eq, Ne: exprjit.OpF64Ne, Lt: exprjit.OpF64Lt, Le: exprjit.OpF64Le, Gt: exprjit.OpF64Gt, Ge: exprjit.OpF64Ge}
)

func exprjitCmpOp(op Op, isF64 bool) (exprjit.Op, bool) {
	if int(op) >= len(exprjitI64CmpOps) {
		return exprjit.OpInvalid, false
	}
	jOp := exprjitI64CmpOps[op]
	if isF64 {
		jOp = exprjitF64CmpOps[op]
	}
	return jOp, jOp != exprjit.OpInvalid
}

var strView16CmpOps = [6]exprjit.StrView16Op{Eq: exprjit.StrOpEq, Ne: exprjit.StrOpNe, Lt: exprjit.StrOpLt, Le: exprjit.StrOpLe, Gt: exprjit.StrOpGt, Ge: exprjit.StrOpGe}

func isStrViewCaseInsensitive(op exprjit.StrView16Op) bool {
	return op == exprjit.StrOpIEq || op == exprjit.StrOpIPrefix || op == exprjit.StrOpIContains
}

// parseSimpleStrViewLike classifies a SQL LIKE/ILIKE pattern into an exact,
// prefix, or substring StringView16 opcode. Patterns containing '_', '\',
// leading-only '%suf', or interior '%' return ok=false.
func parseSimpleStrViewLike(pattern string, insensitive bool) (exprjit.StrView16Op, string, bool) {
	if len(pattern) == 0 {
		return exprjit.StrOpEq, "", true
	}
	leadPct := pattern[0] == '%'
	trailPct := pattern[len(pattern)-1] == '%'
	if leadPct && len(pattern) == 1 {
		return exprjit.StrOpPrefix, "", true
	}
	if leadPct && !trailPct {
		return exprjit.StrOpNone, "", false
	}
	start, end := 0, len(pattern)
	if leadPct {
		start = 1
	}
	if trailPct {
		end = len(pattern) - 1
	}
	inner := pattern[start:end]
	for i := 0; i < len(inner); i++ {
		switch inner[i] {
		case '%', '_', '\\':
			return exprjit.StrOpNone, "", false
		}
	}
	if len(inner) == 0 {
		// Pattern "%%" matches every non-null string regardless of case.
		return exprjit.StrOpPrefix, "", true
	}
	switch {
	case leadPct && trailPct:
		if insensitive {
			return exprjit.StrOpIContains, inner, true
		}
		return exprjit.StrOpContains, inner, true
	case trailPct:
		if insensitive {
			return exprjit.StrOpIPrefix, inner, true
		}
		return exprjit.StrOpPrefix, inner, true
	default:
		if insensitive {
			return exprjit.StrOpIEq, inner, true
		}
		return exprjit.StrOpEq, inner, true
	}
}

func strView16OpOf(w *compiledPredicate) (exprjit.StrView16Op, []byte, bool) {
	if w == nil || w.sem != semanticDefault {
		return exprjit.StrOpNone, nil, false
	}
	if len(w.kids) == 0 {
		if w.kind == predCmp && w.lit.kind == kindString && int(w.op) < len(strView16CmpOps) {
			if w.insensitive {
				if w.op == Eq {
					return exprjit.StrOpIEq, byteview.Bytes(w.lit.sval), true
				}
				return exprjit.StrOpNone, nil, false
			}
			if op := strView16CmpOps[w.op]; op != exprjit.StrOpNone {
				return op, byteview.Bytes(w.lit.sval), true
			}
		} else if w.kind == predLike {
			if op, tgt, ok := parseSimpleStrViewLike(w.pattern, w.insensitive); ok {
				return op, byteview.Bytes(tgt), true
			}
		} else if w.kind == predIsNull {
			return exprjit.StrOpIsNull, nil, true
		}
	} else if w.kind == predNot && len(w.kids) == 1 && w.kids[0].kind == predIsNull && w.kids[0].sem == semanticDefault {
		return exprjit.StrOpIsNotNull, nil, true
	}
	return exprjit.StrOpNone, nil, false
}

var (
	vcsdStrView16Mu    sync.Mutex
	vcsdStrView16Cache [exprjit.StrOpIContains + 1][2]atomic.Pointer[exprjit.CompiledStrView16]
)

func getVCSDStrView16(op exprjit.StrView16Op, filterIndices bool) *exprjit.CompiledStrView16 {
	if op <= exprjit.StrOpNone || int(op) >= len(vcsdStrView16Cache) {
		return nil
	}
	si, sink := 0, exprjit.SinkCount
	if filterIndices {
		si, sink = 1, exprjit.SinkFilterIndices
	}
	if cp := vcsdStrView16Cache[op][si].Load(); cp != nil {
		return cp
	}
	vcsdStrView16Mu.Lock()
	defer vcsdStrView16Mu.Unlock()
	if cp := vcsdStrView16Cache[op][si].Load(); cp != nil {
		return cp
	}
	cp, err := exprjit.CompileStrView16(exprjit.StrView16Query{Op: op, Sink: sink})
	if err != nil {
		return nil
	}
	vcsdStrView16Cache[op][si].Store(cp)
	return cp
}

func (p *plan) matchColumnarAggSinks() (hasVal, hasMinMax, hasSumOrAvg, hasCountStar bool, valNumPath int, ok bool) {
	valNumPath = -1
	if p == nil || len(p.columns) == 0 {
		return false, false, false, false, -1, false
	}
	for _, pc := range p.columns {
		switch pc.agg {
		case aggCount:
			if pc.value >= 0 {
				return false, false, false, false, -1, false
			}
			hasCountStar = true
		case aggSum, aggAvg, aggMin, aggMax:
			if pc.num < 0 || pc.num >= len(p.numPaths) {
				return false, false, false, false, -1, false
			}
			if !hasVal {
				hasVal, valNumPath = true, pc.num
			} else if valNumPath != pc.num {
				return false, false, false, false, -1, false
			}
			if pc.agg == aggMin || pc.agg == aggMax {
				hasMinMax = true
			}
			if pc.agg == aggSum || pc.agg == aggAvg {
				hasSumOrAvg = true
			}
		default:
			return false, false, false, false, -1, false
		}
	}
	return hasVal, hasMinMax, hasSumOrAvg, hasCountStar, valNumPath, true
}

func (p *plan) matchVCSDAggSinks() (hasVal, hasMinMax, hasCountStar bool, valNumPath int, ok bool) {
	if p == nil || p.where == nil {
		return false, false, false, -1, false
	}
	hasVal, hasMinMax, _, hasCountStar, valNumPath, ok = p.matchColumnarAggSinks()
	return hasVal, hasMinMax, hasCountStar, valNumPath, ok
}

func columnarAggJITSink(valType columnbatch.ColType, hasMinMax bool) exprjit.SinkKind {
	switch {
	case valType == columnbatch.TypeFloat64 && hasMinMax:
		return exprjit.SinkMinMaxSumCountF64
	case valType == columnbatch.TypeFloat64:
		return exprjit.SinkSumF64
	case hasMinMax:
		return exprjit.SinkMinMaxSumCount
	default:
		return exprjit.SinkSumI64
	}
}

func collectVCSDWhereSlots(w *compiledPredicate, valToBatch []int, slots []int, n *int) bool {
	if w == nil || w.sem != semanticDefault {
		return false
	}
	add := func(vp int) bool {
		if vp < 0 || vp >= len(valToBatch) {
			return false
		}
		s := valToBatch[vp]
		if s < 0 {
			return false
		}
		if slices.Index(slots[:*n], s) < 0 {
			if *n >= len(slots) {
				return false
			}
			slots[*n] = s
			*n++
		}
		return true
	}
	switch w.kind {
	case predCmp, predIn, predIsNull:
		return add(w.col)
	case predLike:
		if _, _, ok := parseSimpleStrViewLike(w.pattern, w.insensitive); ok {
			return add(w.col)
		}
		return false
	case predCmpPath:
		return add(w.col) && add(w.slot)
	case predNot:
		return len(w.kids) == 1 && collectVCSDWhereSlots(w.kids[0], valToBatch, slots, n)
	case predAnd, predOr:
		if len(w.kids) == 0 {
			return false
		}
		for _, k := range w.kids {
			if !collectVCSDWhereSlots(k, valToBatch, slots, n) {
				return false
			}
		}
		return true
	}
	return false
}

type compressedColMeta struct {
	forBase [4]int64
	forBW   [4]uint8
	isALP   [4]bool
	alpFac  [4]uint8
}

var vcsdColNodeIdxInit = [exprjit.MaxCols]int32{
	-1, -1, -1, -1, -1, -1, -1, -1,
	-1, -1, -1, -1, -1, -1, -1, -1,
	-1, -1, -1, -1, -1, -1, -1, -1,
	-1, -1, -1, -1, -1, -1, -1, -1,
}

const (
	vcsdBytesUnbound uint8 = iota
	vcsdBytesTS
	vcsdBytesUUID
	vcsdBytesDict
)

var vcsdInt8Neg1Init = [exprjit.MaxCols]int8{
	-1, -1, -1, -1, -1, -1, -1, -1,
	-1, -1, -1, -1, -1, -1, -1, -1,
	-1, -1, -1, -1, -1, -1, -1, -1,
	-1, -1, -1, -1, -1, -1, -1, -1,
}

type vcsdExprBuilder struct {
	valToBatch    []int
	slots         []int
	types         []columnbatch.ColType
	scales        []int8
	strColSlot    []int8
	strAllASCII   uint8
	bytesMode     []uint8
	sidecars      []ColumnarSidecarKind
	uuidLoIdx     []int8
	cachedCols    []*vcsdCachedCol
	probeKeys     *[exprjit.MaxProbeTables][]int64
	probeOcc      *[exprjit.MaxProbeTables][]uint64
	bitsets       *[exprjit.MaxBitsets][]uint64
	strProbes     *[exprjit.MaxStrProbeTables]vcsdStrProbeCache
	nodes         []exprjit.Node
	colNodeIdx    [exprjit.MaxCols]int32
	uuidLoNodeIdx [exprjit.MaxCols]int32
	rawColNodeIdx [4]int32
	in            *exprjit.EvalInput
	comp          *compressedColMeta
	nI64P         int
	nF64P         int
	nStrTgt       int
	nProbe        int
	nStrProbe     int
	nBitset       int
	nCols         int
	nColsUsed     int
	usesStrView   bool
	usesStrProbe  bool
}

func (b *vcsdExprBuilder) setStrViewSlots(slots []int8) {
	b.strColSlot = slots
}

func (b *vcsdExprBuilder) setScales(scales []int8) {
	b.scales = scales
}

func (b *vcsdExprBuilder) attachVCSDScratch(s *vcsdJITScratch, cols []*vcsdCachedCol) {
	n := len(cols)
	b.strColSlot = s.strColSlot[:n]
	b.scales = s.scales[:n]
	b.strAllASCII = s.strAllASCII
	b.bytesMode = s.bytesMode[:n]
	b.sidecars = s.sidecar[:n]
	b.uuidLoIdx = s.uuidLoIdx[:n]
	b.cachedCols = cols
	b.probeKeys = &s.probeKeys
	b.probeOcc = &s.probeOcc
	b.bitsets = &s.bitsets
	b.strProbes = &s.strProbes
	if s.nColsUsed > b.nColsUsed {
		b.nColsUsed = s.nColsUsed
	}
}

func (b *vcsdExprBuilder) effectiveNumCols() int {
	if b.nColsUsed > b.nCols {
		return b.nColsUsed
	}
	return b.nCols
}

func (b *vcsdExprBuilder) colScale(idx int) (int8, bool) {
	if b.scales == nil || idx < 0 || idx >= len(b.scales) {
		return 0, false
	}
	return b.scales[idx], true
}

func isVCSDInt64Like(t columnbatch.ColType) bool {
	return t == columnbatch.TypeInt64 || t == columnbatch.TypeDecimal || t == columnbatch.TypeBool
}

// decimalLitToScaledI64 converts a SQL numeric literal into an unscaled int64
// comparison against a TypeDecimal column of the given fixed scale.
// Fractional digits beyond scale use exact floor/ceil rewriting for <, <=, >, >=
// (including negative values) and return ok=false for inexact =, !=, scientific
// notation, negative/huge scale, or int64 overflow.
func decimalLitToScaledI64(lit scalar, scale int8, op Op) (int64, exprjit.Op, bool) {
	if scale < 0 || scale > 18 || lit.kind != kindNumber {
		return 0, exprjit.OpInvalid, false
	}
	jOp, okOp := exprjitCmpOp(op, false)
	if !okOp {
		return 0, exprjit.OpInvalid, false
	}
	if lit.isInt {
		v := lit.ival
		for range int(scale) {
			if v > math.MaxInt64/10 || v < math.MinInt64/10 {
				return 0, exprjit.OpInvalid, false
			}
			v *= 10
		}
		return v, jOp, true
	}
	num := lit.num
	if len(num) == 0 {
		return 0, exprjit.OpInvalid, false
	}
	neg, i := false, 0
	switch num[0] {
	case '-':
		neg, i = true, 1
	case '+':
		i = 1
	}
	if i >= len(num) {
		return 0, exprjit.OpInvalid, false
	}
	maxMag := uint64(math.MaxInt64)
	if neg {
		maxMag = uint64(1) << 63
	}
	var acc uint64
	seenDot, seenDigit, hasExtraNonZero := false, false, false
	fracUsed := 0
	for ; i < len(num); i++ {
		c := num[i]
		if c == '.' {
			if seenDot {
				return 0, exprjit.OpInvalid, false
			}
			seenDot = true
			continue
		}
		if c < '0' || c > '9' {
			return 0, exprjit.OpInvalid, false
		}
		seenDigit = true
		d := uint64(c - '0')
		if seenDot {
			if fracUsed >= int(scale) {
				if d != 0 {
					hasExtraNonZero = true
				}
				continue
			}
			fracUsed++
		}
		if acc > (maxMag-d)/10 {
			return 0, exprjit.OpInvalid, false
		}
		acc = acc*10 + d
	}
	if !seenDigit {
		return 0, exprjit.OpInvalid, false
	}
	for fracUsed < int(scale) {
		if acc > maxMag/10 {
			return 0, exprjit.OpInvalid, false
		}
		acc *= 10
		fracUsed++
	}
	if !hasExtraNonZero {
		if neg {
			if acc == uint64(1)<<63 {
				return math.MinInt64, jOp, true
			}
			return -int64(acc), jOp, true
		}
		return int64(acc), jOp, true
	}
	switch op {
	case Lt, Le:
		if !neg {
			return int64(acc), exprjit.OpLe, true
		}
		if acc > math.MaxInt64 {
			return 0, exprjit.OpInvalid, false
		}
		if acc == math.MaxInt64 {
			return math.MinInt64, exprjit.OpLe, true
		}
		return -int64(acc + 1), exprjit.OpLe, true
	case Gt, Ge:
		if !neg {
			if acc >= math.MaxInt64 {
				return 0, exprjit.OpInvalid, false
			}
			return int64(acc + 1), exprjit.OpGe, true
		}
		if acc == uint64(1)<<63 {
			return math.MinInt64, exprjit.OpGe, true
		}
		return -int64(acc), exprjit.OpGe, true
	default:
		return 0, exprjit.OpInvalid, false
	}
}

func (b *vcsdExprBuilder) push(n exprjit.Node) (int32, bool) {
	limit := exprjit.MaxOps
	if b.usesStrProbe {
		// Composable OpStrViewHashProbe reserves spill slots MaxOps-9..MaxOps-1.
		limit = exprjit.MaxOps - 9
	} else if b.usesStrView {
		// Composable OpStrView16Cmp reserves spill slots MaxOps-3..MaxOps-1.
		limit = exprjit.MaxOps - 3
	}
	if len(b.nodes) >= limit {
		return -1, false
	}
	b.nodes = append(b.nodes, n)
	return int32(len(b.nodes) - 1), true
}

func (b *vcsdExprBuilder) isNullOp(vp int, negated bool) (int32, bool) {
	if b.strColSlot != nil && vp >= 0 && vp < len(b.valToBatch) {
		if idx := slices.Index(b.slots[:b.nCols], b.valToBatch[vp]); idx >= 0 && idx < len(b.strColSlot) && b.types[idx] == columnbatch.TypeBytes {
			if b.bytesMode != nil && (b.bytesMode[idx] == vcsdBytesTS || b.bytesMode[idx] == vcsdBytesUUID) {
				cn := b.colNodeIdx[idx]
				if cn < 0 {
					var okC bool
					cn, okC = b.push(exprjit.ColRef(uint8(idx)))
					if !okC {
						return -1, false
					}
					b.colNodeIdx[idx] = cn
				}
				op := exprjit.OpIsNull
				if negated {
					op = exprjit.OpIsNotNull
				}
				return b.push(exprjit.Unary(op, cn))
			}
			strSlot := b.strColSlot[idx]
			if strSlot < 0 || int(strSlot) >= exprjit.MaxStrViewCols {
				return -1, false
			}
			// Reserve tail spill slots MaxOps-3..MaxOps-1 when using StrView16 nodes.
			if len(b.nodes) >= exprjit.MaxOps-3 {
				return -1, false
			}
			op := exprjit.StrOpIsNull
			if negated {
				op = exprjit.StrOpIsNotNull
			}
			// StrOpIsNull / StrOpIsNotNull do not consume a target slot and always return non-NULL 0/1.
			b.usesStrView = true
			return b.push(exprjit.StrView16Cmp(uint8(strSlot), op, 0))
		}
	}
	cn, t, ok := b.colRef(vp)
	if !ok {
		return -1, false
	}
	op := exprjit.OpIsNull
	if negated {
		op = exprjit.OpIsNotNull
	}
	if t == columnbatch.TypeFloat64 {
		if negated {
			op = exprjit.OpF64IsNotNull
		} else {
			op = exprjit.OpF64IsNull
		}
	}
	return b.push(exprjit.Unary(op, cn))
}

func (b *vcsdExprBuilder) emitColRef(idx int, t columnbatch.ColType) (int32, bool) {
	if b.comp == nil {
		node := exprjit.ColRef(uint8(idx))
		if t == columnbatch.TypeFloat64 {
			node = exprjit.F64ColRef(uint8(idx))
		}
		return b.push(node)
	}
	if idx < 0 || idx >= len(b.comp.isALP) {
		return -1, false
	}
	if b.comp.isALP[idx] {
		b.in.CompressedBase[idx] = b.comp.forBase[idx]
		return b.push(exprjit.ColRefALP(uint8(idx), uint64(b.comp.forBW[idx]), 0))
	}
	if b.rawColNodeIdx[idx] < 0 {
		b.in.CompressedBase[idx] = b.comp.forBase[idx]
		return b.push(forOrBitPacked(uint8(idx), uint64(b.comp.forBW[idx]), b.comp.forBase[idx]))
	}
	// A folded literal comparison already emitted a zero-base raw ColRefFOR node
	// for this column; keep CompressedBase[idx] == 0 so it is not double-added.
	ni := b.rawColNodeIdx[idx]
	var ok bool
	if b.comp.forBase[idx] != 0 {
		pn, okP := b.paramVal(false, b.comp.forBase[idx], 0)
		if !okP {
			return -1, false
		}
		ni, ok = b.push(exprjit.Binary(exprjit.OpAdd, ni, pn))
		return ni, ok
	}
	return ni, true
}

func (b *vcsdExprBuilder) colRef(vp int) (int32, columnbatch.ColType, bool) {
	if vp < 0 || vp >= len(b.valToBatch) {
		return -1, 0, false
	}
	idx := slices.Index(b.slots[:b.nCols], b.valToBatch[vp])
	if idx < 0 {
		return -1, 0, false
	}
	t := b.types[idx]
	if !isVCSDInt64Like(t) && t != columnbatch.TypeFloat64 {
		return -1, 0, false
	}
	if b.colNodeIdx[idx] >= 0 {
		return b.colNodeIdx[idx], t, true
	}
	ni, ok := b.emitColRef(idx, t)
	if !ok {
		return -1, 0, false
	}
	b.colNodeIdx[idx] = ni
	return ni, t, true
}

func (b *vcsdExprBuilder) paramVal(isF64 bool, i64 int64, f64 float64) (int32, bool) {
	slot := max(b.nI64P, b.nF64P)
	if slot >= exprjit.MaxParams {
		return -1, false
	}
	if isF64 {
		if math.IsNaN(f64) || math.IsInf(f64, 0) {
			return -1, false
		}
		b.in.ParamsF64[slot] = f64
		b.nF64P = slot + 1
		return b.push(exprjit.ParamF64(slot))
	}
	b.in.ParamsI64[slot] = i64
	b.nI64P = slot + 1
	return b.push(exprjit.ParamI64(slot))
}

func (b *vcsdExprBuilder) paramLit(isF64 bool, lit scalar) (int32, bool) {
	if lit.kind != kindNumber {
		return -1, false
	}
	if isF64 {
		f, ok := lit.float64OfNumber()
		if !ok {
			return -1, false
		}
		return b.paramVal(true, 0, f)
	}
	if !lit.isInt {
		return -1, false
	}
	return b.paramVal(false, lit.ival, 0)
}

func (b *vcsdExprBuilder) lowerCmpLit(vp int, op Op, lit scalar) (int32, bool) {
	// Fold FOR base into the literal when comparing against a pure FOR int64 column,
	// eliminating the per-row vector ADD inside the WHERE loop.
	if b.comp != nil && vp >= 0 && vp < len(b.valToBatch) && lit.kind == kindNumber && lit.isInt {
		if idx := slices.Index(b.slots[:b.nCols], b.valToBatch[vp]); idx >= 0 && idx < len(b.comp.isALP) &&
			b.colNodeIdx[idx] < 0 &&
			b.types[idx] == columnbatch.TypeInt64 && !b.comp.isALP[idx] && b.comp.forBase[idx] != 0 {
			if adj, okSub := checkedSubInt64(lit.ival, b.comp.forBase[idx]); okSub {
				if jOp, okOp := exprjitCmpOp(op, false); okOp {
					rn := b.rawColNodeIdx[idx]
					if rn < 0 {
						var okR bool
						rn, okR = b.push(exprjit.ColRefBitPacked(uint8(idx), uint64(b.comp.forBW[idx])))
						if !okR {
							return -1, false
						}
						b.rawColNodeIdx[idx] = rn
					}
					pn, okP := b.paramVal(false, adj, 0)
					if !okP {
						return -1, false
					}
					return b.push(exprjit.Binary(jOp, rn, pn))
				}
			}
		}
	}
	cn, t, ok := b.colRef(vp)
	if !ok {
		return -1, false
	}
	if t == columnbatch.TypeBool {
		if lit.kind != kindBool || (op != Eq && op != Ne) {
			return -1, false
		}
		var bv int64
		if lit.bval {
			bv = 1
		}
		jOp := exprjit.OpEq
		if op == Ne {
			jOp = exprjit.OpNe
		}
		pn, okP := b.paramVal(false, bv, 0)
		if !okP {
			return -1, false
		}
		return b.push(exprjit.Binary(jOp, cn, pn))
	}
	if t == columnbatch.TypeDecimal {
		idx := slices.Index(b.slots[:b.nCols], b.valToBatch[vp])
		scale, okS := b.colScale(idx)
		if !okS {
			return -1, false
		}
		scaled, jOp, okD := decimalLitToScaledI64(lit, scale, op)
		if !okD {
			return -1, false
		}
		pn, okP := b.paramVal(false, scaled, 0)
		if !okP {
			return -1, false
		}
		return b.push(exprjit.Binary(jOp, cn, pn))
	}
	isF64 := t == columnbatch.TypeFloat64
	jOp, okOp := exprjitCmpOp(op, isF64)
	if !okOp {
		return -1, false
	}
	pn, ok := b.paramLit(isF64, lit)
	if !ok {
		return -1, false
	}
	return b.push(exprjit.Binary(jOp, cn, pn))
}

func (b *vcsdExprBuilder) lowerStrViewCmp(vp int, op exprjit.StrView16Op, target []byte) (int32, bool) {
	if b.strColSlot == nil || vp < 0 || vp >= len(b.valToBatch) {
		return -1, false
	}
	idx := slices.Index(b.slots[:b.nCols], b.valToBatch[vp])
	if idx < 0 || idx >= len(b.strColSlot) || b.types[idx] != columnbatch.TypeBytes {
		return -1, false
	}
	strSlot := b.strColSlot[idx]
	if strSlot < 0 || int(strSlot) >= exprjit.MaxStrViewCols || b.nStrTgt >= exprjit.MaxStrViewCols {
		return -1, false
	}
	// Case-insensitive StringView16 ops fold ASCII bytes only; require both
	// column and target to be pure ASCII to preserve Unicode ILIKE parity.
	if isStrViewCaseInsensitive(op) && len(target) > 0 &&
		(b.strAllASCII&(uint8(1)<<uint(strSlot)) == 0 || !vcsdBytesAllASCII(target)) {
		return -1, false
	}
	// Reserve tail spill slots MaxOps-3..MaxOps-1 before emitting OpStrView16Cmp.
	if len(b.nodes) >= exprjit.MaxOps-3 {
		return -1, false
	}
	tgtSlot := b.nStrTgt
	b.nStrTgt++
	b.in.StrViewTargets[tgtSlot] = target
	b.usesStrView = true
	return b.push(exprjit.StrView16Cmp(uint8(strSlot), op, tgtSlot))
}

func (b *vcsdExprBuilder) bindTSCol(idx int, litIsDate bool) (int32, bool) {
	if b.cachedCols == nil || b.bytesMode == nil || b.sidecars == nil || idx < 0 || idx >= len(b.cachedCols) || idx >= len(b.sidecars) || b.types[idx] != columnbatch.TypeBytes {
		return -1, false
	}
	want := ColumnarSidecarTimestamp
	if litIsDate {
		want = ColumnarSidecarDate
	}
	if b.sidecars[idx] != want {
		return -1, false
	}
	if b.bytesMode[idx] != vcsdBytesUnbound && b.bytesMode[idx] != vcsdBytesTS {
		return -1, false
	}
	c := b.cachedCols[idx]
	vals, isDate, ok := c.ensureTSMicros()
	if !ok || isDate != litIsDate {
		return -1, false
	}
	if b.bytesMode[idx] == vcsdBytesUnbound {
		b.in.Cols[idx] = vals
		if c.hasNulls {
			b.in.ColNulls[idx] = c.nulls
		} else {
			b.in.ColNoNullMask |= uint32(1) << uint(idx)
		}
		b.bytesMode[idx] = vcsdBytesTS
	}
	cn := b.colNodeIdx[idx]
	if cn < 0 {
		var okC bool
		cn, okC = b.push(exprjit.ColRef(uint8(idx)))
		if !okC {
			return -1, false
		}
		b.colNodeIdx[idx] = cn
	}
	return cn, true
}

func (b *vcsdExprBuilder) bindUUIDCol(idx int) (hiNode, loNode int32, ok bool) {
	if b.cachedCols == nil || b.bytesMode == nil || b.sidecars == nil || b.uuidLoIdx == nil ||
		idx < 0 || idx >= len(b.cachedCols) || idx >= len(b.sidecars) || b.sidecars[idx] != ColumnarSidecarUUID ||
		b.types[idx] != columnbatch.TypeBytes {
		return -1, -1, false
	}
	if b.bytesMode[idx] != vcsdBytesUnbound && b.bytesMode[idx] != vcsdBytesUUID {
		return -1, -1, false
	}
	c := b.cachedCols[idx]
	hi, lo, ok := c.ensureUUID()
	if !ok {
		return -1, -1, false
	}
	if b.bytesMode[idx] == vcsdBytesUnbound {
		loIdx := b.effectiveNumCols()
		if loIdx >= exprjit.MaxCols {
			return -1, -1, false
		}
		b.in.Cols[idx] = hi
		b.in.Cols[loIdx] = lo
		if c.hasNulls {
			b.in.ColNulls[idx] = c.nulls
			b.in.ColNulls[loIdx] = c.nulls
		} else {
			b.in.ColNoNullMask |= (uint32(1) << uint(idx)) | (uint32(1) << uint(loIdx))
		}
		b.uuidLoIdx[idx] = int8(loIdx)
		b.nColsUsed = loIdx + 1
		b.bytesMode[idx] = vcsdBytesUUID
	}
	hiNode = b.colNodeIdx[idx]
	if hiNode < 0 {
		var okH bool
		hiNode, okH = b.push(exprjit.ColRef(uint8(idx)))
		if !okH {
			return -1, -1, false
		}
		b.colNodeIdx[idx] = hiNode
	}
	loIdx := b.uuidLoIdx[idx]
	if loIdx < 0 {
		return -1, -1, false
	}
	loNode = b.uuidLoNodeIdx[idx]
	if loNode < 0 {
		var okL bool
		loNode, okL = b.push(exprjit.ColRef(uint8(loIdx)))
		if !okL {
			return -1, -1, false
		}
		b.uuidLoNodeIdx[idx] = loNode
	}
	return hiNode, loNode, true
}

func (b *vcsdExprBuilder) lowerTSCmp(vp int, op Op, lit scalar) (int32, bool) {
	if b.cachedCols == nil || lit.kind != kindString || vp < 0 || vp >= len(b.valToBatch) {
		return -1, false
	}
	tsVal, isDate, ok := parseVCSDTemporalBytes(byteview.Bytes(lit.sval))
	if !ok {
		return -1, false
	}
	jOp, okOp := exprjitCmpOp(op, false)
	if !okOp {
		return -1, false
	}
	idx := slices.Index(b.slots[:b.nCols], b.valToBatch[vp])
	if idx < 0 {
		return -1, false
	}
	cn, okC := b.bindTSCol(idx, isDate)
	if !okC {
		return -1, false
	}
	pn, okP := b.paramVal(false, tsVal, 0)
	if !okP {
		return -1, false
	}
	return b.push(exprjit.Binary(jOp, cn, pn))
}

func (b *vcsdExprBuilder) lowerUUIDCmp(hiNode, loNode int32, op Op, bHi, bLo int64) (int32, bool) {
	pHi, ok := b.paramVal(false, bHi, 0)
	if !ok {
		return -1, false
	}
	pLo, ok := b.paramVal(false, bLo, 0)
	if !ok {
		return -1, false
	}
	switch op {
	case Eq:
		eqHi, ok1 := b.push(exprjit.Binary(exprjit.OpEq, hiNode, pHi))
		eqLo, ok2 := b.push(exprjit.Binary(exprjit.OpEq, loNode, pLo))
		if !ok1 || !ok2 {
			return -1, false
		}
		return b.push(exprjit.Binary(exprjit.OpAnd, eqHi, eqLo))
	case Ne:
		neHi, ok1 := b.push(exprjit.Binary(exprjit.OpNe, hiNode, pHi))
		neLo, ok2 := b.push(exprjit.Binary(exprjit.OpNe, loNode, pLo))
		if !ok1 || !ok2 {
			return -1, false
		}
		return b.push(exprjit.Binary(exprjit.OpOr, neHi, neLo))
	case Lt, Le, Gt, Ge:
		hiOp, loOp := exprjit.OpLt, exprjit.OpLt
		switch op {
		case Le:
			loOp = exprjit.OpLe
		case Gt:
			hiOp, loOp = exprjit.OpGt, exprjit.OpGt
		case Ge:
			hiOp, loOp = exprjit.OpGt, exprjit.OpGe
		}
		cmpHi, ok1 := b.push(exprjit.Binary(hiOp, hiNode, pHi))
		eqHi, ok2 := b.push(exprjit.Binary(exprjit.OpEq, hiNode, pHi))
		cmpLo, ok3 := b.push(exprjit.Binary(loOp, loNode, pLo))
		if !ok1 || !ok2 || !ok3 {
			return -1, false
		}
		tie, ok4 := b.push(exprjit.Binary(exprjit.OpAnd, eqHi, cmpLo))
		if !ok4 {
			return -1, false
		}
		return b.push(exprjit.Binary(exprjit.OpOr, cmpHi, tie))
	default:
		return -1, false
	}
}

func (b *vcsdExprBuilder) lowerUUIDCmpLit(vp int, op Op, lit scalar) (int32, bool) {
	if b.cachedCols == nil || lit.kind != kindString || vp < 0 || vp >= len(b.valToBatch) {
		return -1, false
	}
	bHi, bLo, ok := parseVCSDCanonicalUUID(byteview.Bytes(lit.sval))
	if !ok {
		return -1, false
	}
	idx := slices.Index(b.slots[:b.nCols], b.valToBatch[vp])
	if idx < 0 {
		return -1, false
	}
	hiNode, loNode, okC := b.bindUUIDCol(idx)
	if !okC {
		return -1, false
	}
	return b.lowerUUIDCmp(hiNode, loNode, op, bHi, bLo)
}

func (b *vcsdExprBuilder) tryLowerTSBetween(k0, k1 *compiledPredicate) (int32, bool) {
	if b.cachedCols == nil || k0.lit.kind != kindString || k1.lit.kind != kindString || k0.col < 0 || k0.col >= len(b.valToBatch) {
		return -1, false
	}
	loVal, loDate, ok1 := parseVCSDTemporalBytes(byteview.Bytes(k0.lit.sval))
	hiVal, hiDate, ok2 := parseVCSDTemporalBytes(byteview.Bytes(k1.lit.sval))
	if !ok1 || !ok2 || loDate != hiDate {
		return -1, false
	}
	idx := slices.Index(b.slots[:b.nCols], b.valToBatch[k0.col])
	if idx < 0 {
		return -1, false
	}
	cn, okC := b.bindTSCol(idx, loDate)
	if !okC {
		return -1, false
	}
	ln, okL := b.paramVal(false, loVal, 0)
	hn, okH := b.paramVal(false, hiVal, 0)
	if !okL || !okH {
		return -1, false
	}
	return b.push(exprjit.Ternary(exprjit.OpBetween, cn, ln, hn))
}

func (b *vcsdExprBuilder) lowerInTS(w *compiledPredicate, idx int) (int32, bool) {
	if b.cachedCols == nil || b.bytesMode == nil || idx < 0 || idx >= len(b.cachedCols) {
		return -1, false
	}
	var minV, maxV int64
	var isDate bool
	nonNullCount := 0
	hasNullLit := false
	for _, l := range w.lits {
		if l.kind == kindNull {
			hasNullLit = true
			continue
		}
		if l.kind != kindString {
			return -1, false
		}
		v, rowDate, ok := parseVCSDTemporalBytes(byteview.Bytes(l.sval))
		if !ok || (nonNullCount > 0 && rowDate != isDate) {
			return -1, false
		}
		if nonNullCount == 0 {
			isDate, minV, maxV = rowDate, v, v
		} else {
			minV, maxV = min(minV, v), max(maxV, v)
		}
		nonNullCount++
	}
	if nonNullCount == 0 {
		return -1, false
	}
	cn, okC := b.bindTSCol(idx, isDate)
	if !okC {
		return -1, false
	}
	if uint64(maxV)-uint64(minV) < 64 {
		var mask uint64
		for _, l := range w.lits {
			if l.kind == kindNull {
				continue
			}
			v, _, _ := parseVCSDTemporalBytes(byteview.Bytes(l.sval))
			mask |= 1 << (uint64(v) - uint64(minV))
		}
		node, ok := b.push(exprjit.InBitset64(cn, minV, mask))
		if !ok {
			return -1, false
		}
		return b.finishInWithNullLit(node, hasNullLit)
	}
	if nonNullCount <= 8 && !hasNullLit {
		acc := int32(-1)
		for _, l := range w.lits {
			v, _, _ := parseVCSDTemporalBytes(byteview.Bytes(l.sval))
			pn, okP := b.paramVal(false, v, 0)
			if !okP {
				return -1, false
			}
			eq, okE := b.push(exprjit.Binary(exprjit.OpEq, cn, pn))
			if !okE {
				return -1, false
			}
			if acc < 0 {
				acc = eq
			} else if acc, okE = b.push(exprjit.Binary(exprjit.OpOr, acc, eq)); !okE {
				return -1, false
			}
		}
		return acc, true
	}
	probeKeys, probeOcc, slot, ok := b.allocProbeBufs(nonNullCount)
	if !ok {
		return -1, false
	}
	mask := uint64(len(probeKeys) - 1)
	for _, l := range w.lits {
		if l.kind == kindNull {
			continue
		}
		v, _, _ := parseVCSDTemporalBytes(byteview.Bytes(l.sval))
		insertVCSDProbeKey(probeKeys, probeOcc, mask, v)
	}
	b.nProbe++
	b.in.ProbeSlotKeys[slot] = probeKeys
	b.in.ProbeSlotOccupied[slot] = probeOcc
	node, ok := b.push(exprjit.HashProbeSlotExists(uint8(slot), cn))
	if !ok {
		return -1, false
	}
	return b.finishInWithNullLit(node, hasNullLit)
}

const (
	vcsdMaxInHashLits = 16384
	vcsdMaxInHashCap  = vcsdMaxInHashLits * 2 // 32768 slots
)

func insertVCSDProbeKey(probeKeys []int64, probeOcc []uint64, mask uint64, k int64) {
	slot := exprjit.HashMix64(uint64(k)) & mask
	for {
		w := slot >> 6
		bit := uint64(1) << (slot & 63)
		if probeOcc[w]&bit == 0 {
			probeOcc[w] |= bit
			probeKeys[slot] = k
			return
		}
		if probeKeys[slot] == k {
			return
		}
		slot = (slot + 1) & mask
	}
}

func (b *vcsdExprBuilder) allocProbeBufs(nKeys int) (probeKeys []int64, probeOcc []uint64, slot int, ok bool) {
	if b.probeKeys == nil || b.probeOcc == nil || b.nProbe >= exprjit.MaxProbeTables || nKeys <= 0 || nKeys > vcsdMaxInHashLits {
		return nil, nil, -1, false
	}
	want := nKeys * 2
	capPow2 := 1
	for capPow2 < want {
		capPow2 <<= 1
	}
	if capPow2 > vcsdMaxInHashCap {
		return nil, nil, -1, false
	}
	occWords := (capPow2 + 63) >> 6
	slot = b.nProbe
	if cap(b.probeKeys[slot]) < capPow2 {
		b.probeKeys[slot] = make([]int64, capPow2)
	}
	if cap(b.probeOcc[slot]) < occWords {
		b.probeOcc[slot] = make([]uint64, occWords)
	}
	probeKeys = b.probeKeys[slot][:capPow2]
	probeOcc = b.probeOcc[slot][:occWords]
	clear(probeOcc)
	return probeKeys, probeOcc, slot, true
}

func (b *vcsdExprBuilder) finishInWithNullLit(probeNode int32, hasNullLit bool) (int32, bool) {
	if !hasNullLit {
		return probeNode, true
	}
	// SQL 3VL: x IN (non-null..., NULL) is TRUE on match, NULL otherwise.
	// Build a typed-NULL bool via OpEq(OpNullIf(1, 1), 1) so OpOr propagates
	// TRUE OR NULL = TRUE and FALSE/NULL OR NULL = NULL.
	c1, ok := b.push(exprjit.ConstI64(1))
	if !ok {
		return -1, false
	}
	nullI64, ok := b.push(exprjit.Binary(exprjit.OpNullIf, c1, c1))
	if !ok {
		return -1, false
	}
	nullBool, ok := b.push(exprjit.Binary(exprjit.OpEq, nullI64, c1))
	if !ok {
		return -1, false
	}
	return b.push(exprjit.Binary(exprjit.OpOr, probeNode, nullBool))
}

func (b *vcsdExprBuilder) lowerInI64OrDecimal(w *compiledPredicate, cn int32, t columnbatch.ColType) (int32, bool) {
	isDec := t == columnbatch.TypeDecimal
	var scale int8
	if isDec {
		var okS bool
		if scale, okS = b.colScale(slices.Index(b.slots[:b.nCols], b.valToBatch[w.col])); !okS {
			return -1, false
		}
	}
	var minV, maxV int64
	nonNullCount := 0
	hasNullLit := false
	for _, l := range w.lits {
		if l.kind == kindNull {
			hasNullLit = true
			continue
		}
		var v int64
		if isDec {
			var opE exprjit.Op
			var okD bool
			if v, opE, okD = decimalLitToScaledI64(l, scale, Eq); !okD || opE != exprjit.OpEq {
				return -1, false
			}
		} else {
			if l.kind != kindNumber || !l.isInt {
				return -1, false
			}
			v = l.ival
		}
		if nonNullCount == 0 || v < minV {
			minV = v
		}
		if nonNullCount == 0 || v > maxV {
			maxV = v
		}
		nonNullCount++
	}
	if nonNullCount == 0 {
		return -1, false
	}
	if uint64(maxV)-uint64(minV) < 64 {
		var mask uint64
		for _, l := range w.lits {
			if l.kind == kindNull {
				continue
			}
			v := l.ival
			if isDec {
				v, _, _ = decimalLitToScaledI64(l, scale, Eq)
			}
			mask |= 1 << (uint64(v) - uint64(minV))
		}
		node, ok := b.push(exprjit.InBitset64(cn, minV, mask))
		if !ok {
			return -1, false
		}
		return b.finishInWithNullLit(node, hasNullLit)
	}
	if nonNullCount <= 8 && !hasNullLit {
		acc := int32(-1)
		for _, l := range w.lits {
			eq, ok := b.lowerCmpLit(w.col, Eq, l)
			if !ok {
				return -1, false
			}
			if acc < 0 {
				acc = eq
			} else if acc, ok = b.push(exprjit.Binary(exprjit.OpOr, acc, eq)); !ok {
				return -1, false
			}
		}
		return acc, true
	}
	probeKeys, probeOcc, slot, ok := b.allocProbeBufs(nonNullCount)
	if !ok {
		return -1, false
	}
	mask := uint64(len(probeKeys) - 1)
	for _, l := range w.lits {
		if l.kind == kindNull {
			continue
		}
		v := l.ival
		if isDec {
			v, _, _ = decimalLitToScaledI64(l, scale, Eq)
		}
		insertVCSDProbeKey(probeKeys, probeOcc, mask, v)
	}
	b.nProbe++
	b.in.ProbeSlotKeys[slot] = probeKeys
	b.in.ProbeSlotOccupied[slot] = probeOcc
	node, ok := b.push(exprjit.HashProbeSlotExists(uint8(slot), cn))
	if !ok {
		return -1, false
	}
	return b.finishInWithNullLit(node, hasNullLit)
}

func (b *vcsdExprBuilder) lowerInStrHashProbe(w *compiledPredicate, idx int) (int32, bool) {
	if b.strProbes == nil || b.nStrProbe >= exprjit.MaxStrProbeTables || b.strColSlot == nil || idx >= len(b.strColSlot) {
		return -1, false
	}
	strSlot := b.strColSlot[idx]
	if strSlot < 0 || int(strSlot) >= exprjit.MaxStrViewCols {
		return -1, false
	}
	// Reserve tail spill slots MaxOps-3..MaxOps-1 when using StrView nodes.
	if len(b.nodes) >= exprjit.MaxOps-4 {
		return -1, false
	}
	hasNullLit := false
	nonNullCount := 0
	for _, l := range w.lits {
		if l.kind == kindNull {
			hasNullLit = true
			continue
		}
		if l.kind != kindString {
			return -1, false
		}
		nonNullCount++
	}
	if nonNullCount == 0 || nonNullCount > vcsdMaxStrProbeLits {
		return -1, false
	}
	slot := b.nStrProbe
	pc := &b.strProbes[slot]
	if !pc.matches(w.lits, nonNullCount) {
		pc.rebuild(w.lits, nonNullCount)
	}
	b.nStrProbe++
	b.in.StrProbeTables[slot] = pc.tbl
	b.usesStrView = true
	node, ok := b.push(exprjit.StrViewHashProbe(uint8(strSlot), slot))
	if !ok {
		return -1, false
	}
	return b.finishInWithNullLit(node, hasNullLit)
}

func (b *vcsdExprBuilder) lowerInBytes(w *compiledPredicate, idx int) (int32, bool) {
	if node, ok := b.lowerInTS(w, idx); ok {
		return node, true
	}
	if b.bytesMode != nil && b.bytesMode[idx] != vcsdBytesUnbound && b.bytesMode[idx] != vcsdBytesDict {
		return -1, false
	}
	dictOnly := b.bytesMode != nil && b.bytesMode[idx] == vcsdBytesDict
	if !dictOnly && len(w.lits) > 8 && b.cachedCols != nil && idx < len(b.cachedCols) && b.cachedCols[idx].hasNulls {
		return b.lowerInStrHashProbe(w, idx)
	}
	if b.cachedCols == nil || b.bitsets == nil || b.nBitset >= exprjit.MaxBitsets || idx >= len(b.cachedCols) {
		if dictOnly {
			return -1, false
		}
		return b.lowerInStrHashProbe(w, idx)
	}
	hasNullLit := false
	strStart := -1
	for i, l := range w.lits {
		if l.kind == kindNull {
			if strStart >= 0 {
				if dictOnly {
					return -1, false
				}
				return b.lowerInStrHashProbe(w, idx)
			}
			hasNullLit = true
			continue
		}
		if l.kind != kindString {
			return -1, false
		}
		if strStart < 0 {
			strStart = i
		}
	}
	if strStart < 0 {
		return -1, false
	}
	strLits := w.lits[strStart:]
	c := b.cachedCols[idx]
	codes, views, ok := c.ensureGroupDict()
	if !ok {
		if dictOnly {
			return -1, false
		}
		return b.lowerInStrHashProbe(w, idx)
	}
	words := (len(views) + 63) >> 6
	slot := b.nBitset
	if cap(b.bitsets[slot]) < words {
		b.bitsets[slot] = make([]uint64, words)
	}
	bs := b.bitsets[slot][:words]
	clear(bs)
	var inlineBuf [exprjit.StringView16MaxInline]byte
	for code, sv := range views {
		raw := vcsdStrViewBytes(sv, c.strArena, &inlineBuf)
		lo, hi := 0, len(strLits)
		found := false
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			d := bytes.Compare(byteview.Bytes(strLits[mid].sval), raw)
			if d < 0 {
				lo = mid + 1
			} else if d > 0 {
				hi = mid
			} else {
				found = true
				break
			}
		}
		if found {
			bs[code>>6] |= uint64(1) << uint(code&63)
		}
	}
	b.in.Cols[idx] = codes
	b.in.ColNoNullMask |= uint32(1) << uint(idx)
	if b.bytesMode != nil {
		b.bytesMode[idx] = vcsdBytesDict
	}
	codeNode := b.colNodeIdx[idx]
	if codeNode < 0 {
		var okC bool
		codeNode, okC = b.push(exprjit.ColRef(uint8(idx)))
		if !okC {
			return -1, false
		}
		b.colNodeIdx[idx] = codeNode
	}
	b.nBitset++
	b.in.Bitsets[slot] = bs
	b.in.BitsetSlotsBits[slot] = uint64(len(views))
	node, ok := b.push(exprjit.BitsetSlot(uint8(slot), codeNode))
	if !ok {
		return -1, false
	}
	return b.finishInWithNullLit(node, hasNullLit)
}

func (b *vcsdExprBuilder) lowerInPredicate(w *compiledPredicate) (int32, bool) {
	if len(w.lits) == 0 || w.col < 0 || w.col >= len(b.valToBatch) {
		return -1, false
	}
	idx := slices.Index(b.slots[:b.nCols], b.valToBatch[w.col])
	if idx < 0 {
		return -1, false
	}
	t := b.types[idx]
	if t == columnbatch.TypeBytes {
		return b.lowerInBytes(w, idx)
	}
	cn, _, ok := b.colRef(w.col)
	if !ok {
		return -1, false
	}
	if t == columnbatch.TypeInt64 || t == columnbatch.TypeDecimal {
		return b.lowerInI64OrDecimal(w, cn, t)
	}
	if len(w.lits) > 8 {
		return -1, false
	}
	acc := int32(-1)
	for _, l := range w.lits {
		eq, ok := b.lowerCmpLit(w.col, Eq, l)
		if !ok {
			return -1, false
		}
		if acc < 0 {
			acc = eq
		} else if acc, ok = b.push(exprjit.Binary(exprjit.OpOr, acc, eq)); !ok {
			return -1, false
		}
	}
	return acc, true
}

func extractNullPredicate(w *compiledPredicate) (col int, negated bool, ok bool) {
	if w == nil || w.sem != semanticDefault {
		return -1, false, false
	}
	if w.kind == predIsNull && len(w.kids) == 0 {
		return w.col, false, true
	}
	if w.kind == predNot && len(w.kids) == 1 && w.kids[0].kind == predIsNull && w.kids[0].sem == semanticDefault {
		return w.kids[0].col, true, true
	}
	return -1, false, false
}

func flattenOrKids(w *compiledPredicate, out []*compiledPredicate) ([]*compiledPredicate, bool) {
	if w.kind != predOr || w.sem != semanticDefault || len(w.kids) == 0 {
		if len(out) >= 3 {
			return nil, false
		}
		return append(out, w), true
	}
	for _, k := range w.kids {
		var ok bool
		if out, ok = flattenOrKids(k, out); !ok {
			return nil, false
		}
	}
	return out, true
}

// tryLowerDistinctOr recognizes SQL-expanded IS [NOT] DISTINCT FROM trees
// over two compatible integer/decimal/bool columns and lowers them to a single
// OpIsDistinctFrom node (optionally negated by OpNot).
func (b *vcsdExprBuilder) tryLowerDistinctOr(w *compiledPredicate) (int32, bool) {
	var buf [3]*compiledPredicate
	leaves, ok := flattenOrKids(w, buf[:0])
	if !ok || (len(leaves) != 2 && len(leaves) != 3) {
		return -1, false
	}
	cmpIdx := -1
	for i, lf := range leaves {
		if lf.kind == predCmpPath && lf.sem == semanticDefault && (lf.op == Ne || lf.op == Eq) {
			if cmpIdx >= 0 {
				return -1, false
			}
			cmpIdx = i
		}
	}
	if cmpIdx < 0 {
		return -1, false
	}
	cp := leaves[cmpIdx]
	colA, colB := cp.col, cp.slot
	if colA == colB {
		return -1, false
	}
	if cp.op == Eq && len(leaves) == 2 {
		other := leaves[1-cmpIdx]
		if other.kind != predAnd || other.sem != semanticDefault || len(other.kids) != 2 {
			return -1, false
		}
		c0, neg0, ok0 := extractNullPredicate(other.kids[0])
		c1, neg1, ok1 := extractNullPredicate(other.kids[1])
		if !ok0 || !ok1 || neg0 || neg1 || !((c0 == colA && c1 == colB) || (c0 == colB && c1 == colA)) {
			return -1, false
		}
	} else if cp.op == Ne && len(leaves) == 3 {
		var seenAB, seenBA bool
		for i, lf := range leaves {
			if i == cmpIdx {
				continue
			}
			if lf.kind != predAnd || lf.sem != semanticDefault || len(lf.kids) != 2 {
				return -1, false
			}
			c0, neg0, ok0 := extractNullPredicate(lf.kids[0])
			c1, neg1, ok1 := extractNullPredicate(lf.kids[1])
			if !ok0 || !ok1 || neg0 == neg1 {
				return -1, false
			}
			nullCol, notNullCol := c0, c1
			if neg0 {
				nullCol, notNullCol = c1, c0
			}
			if nullCol == colA && notNullCol == colB {
				seenAB = true
			} else if nullCol == colB && notNullCol == colA {
				seenBA = true
			} else {
				return -1, false
			}
		}
		if !seenAB || !seenBA {
			return -1, false
		}
	} else {
		return -1, false
	}
	ln, lt, ok1 := b.colRef(colA)
	rn, rt, ok2 := b.colRef(colB)
	if !ok1 || !ok2 || lt != rt || !isVCSDInt64Like(lt) {
		return -1, false
	}
	if lt == columnbatch.TypeDecimal {
		ls, okS1 := b.colScale(slices.Index(b.slots[:b.nCols], b.valToBatch[colA]))
		rs, okS2 := b.colScale(slices.Index(b.slots[:b.nCols], b.valToBatch[colB]))
		if !okS1 || !okS2 || ls != rs {
			return -1, false
		}
	}
	dist, ok := b.push(exprjit.Binary(exprjit.OpIsDistinctFrom, ln, rn))
	if !ok {
		return -1, false
	}
	if cp.op == Eq {
		return b.push(exprjit.Unary(exprjit.OpNot, dist))
	}
	return dist, true
}

func (b *vcsdExprBuilder) lower(w *compiledPredicate) (int32, bool) {
	if w == nil || w.sem != semanticDefault {
		return -1, false
	}
	switch w.kind {
	case predCmp:
		if len(w.kids) != 0 {
			return -1, false
		}
		if w.lit.kind == kindString {
			if !w.insensitive {
				if node, ok := b.lowerTSCmp(w.col, w.op, w.lit); ok {
					return node, true
				}
				if node, ok := b.lowerUUIDCmpLit(w.col, w.op, w.lit); ok {
					return node, true
				}
			}
			if op, tgt, ok := strView16OpOf(w); ok {
				return b.lowerStrViewCmp(w.col, op, tgt)
			}
			return -1, false
		}
		return b.lowerCmpLit(w.col, w.op, w.lit)
	case predLike:
		if op, tgt, ok := strView16OpOf(w); ok {
			return b.lowerStrViewCmp(w.col, op, tgt)
		}
		return -1, false
	case predCmpPath:
		ln, lt, ok1 := b.colRef(w.col)
		rn, rt, ok2 := b.colRef(w.slot)
		if !ok1 || !ok2 || lt != rt {
			return -1, false
		}
		if lt == columnbatch.TypeDecimal {
			ls, okS1 := b.colScale(slices.Index(b.slots[:b.nCols], b.valToBatch[w.col]))
			rs, okS2 := b.colScale(slices.Index(b.slots[:b.nCols], b.valToBatch[w.slot]))
			if !okS1 || !okS2 || ls != rs {
				return -1, false
			}
		}
		jOp, ok := exprjitCmpOp(w.op, lt == columnbatch.TypeFloat64)
		if !ok {
			return -1, false
		}
		return b.push(exprjit.Binary(jOp, ln, rn))
	case predIsNull:
		return b.isNullOp(w.col, false)
	case predIn:
		return b.lowerInPredicate(w)
	case predNot:
		if len(w.kids) != 1 {
			return -1, false
		}
		if w.kids[0].kind == predIsNull {
			return b.isNullOp(w.kids[0].col, true)
		}
		sub, ok := b.lower(w.kids[0])
		if !ok {
			return -1, false
		}
		return b.push(exprjit.Unary(exprjit.OpNot, sub))
	case predAnd, predOr:
		if len(w.kids) == 0 {
			return -1, false
		}
		if w.kind == predOr {
			if node, ok := b.tryLowerDistinctOr(w); ok {
				return node, true
			}
		}
		// Fuse col >= lo AND col <= hi into OpBetween / OpF64Between.
		if w.kind == predAnd && len(w.kids) == 2 {
			k0, k1 := w.kids[0], w.kids[1]
			if k0.kind == predCmp && k1.kind == predCmp && k0.col == k1.col {
				if k1.op == Ge && k0.op == Le {
					k0, k1 = k1, k0
				}
				if k0.op == Ge && k1.op == Le {
					if !k0.insensitive && !k1.insensitive && k0.lit.kind == kindString && k1.lit.kind == kindString {
						if node, ok := b.tryLowerTSBetween(k0, k1); ok {
							return node, true
						}
					}
					cn, t, ok := b.colRef(k0.col)
					if ok && t == columnbatch.TypeDecimal {
						scale, okS := b.colScale(slices.Index(b.slots[:b.nCols], b.valToBatch[k0.col]))
						lo, loOp, ok1 := decimalLitToScaledI64(k0.lit, scale, Ge)
						hi, hiOp, ok2 := decimalLitToScaledI64(k1.lit, scale, Le)
						if okS && ok1 && ok2 && loOp == exprjit.OpGe && hiOp == exprjit.OpLe {
							ln, okL := b.paramVal(false, lo, 0)
							hn, okH := b.paramVal(false, hi, 0)
							if okL && okH {
								return b.push(exprjit.Ternary(exprjit.OpBetween, cn, ln, hn))
							}
						}
					} else if ok && (t == columnbatch.TypeInt64 || t == columnbatch.TypeFloat64) {
						isF64 := t == columnbatch.TypeFloat64
						ln, ok1 := b.paramLit(isF64, k0.lit)
						hn, ok2 := b.paramLit(isF64, k1.lit)
						if ok1 && ok2 {
							op := exprjit.OpBetween
							if isF64 {
								op = exprjit.OpF64Between
							}
							return b.push(exprjit.Ternary(op, cn, ln, hn))
						}
					}
				}
			}
		}
		comb := exprjit.OpAnd
		if w.kind == predOr {
			comb = exprjit.OpOr
		}
		acc := int32(-1)
		for _, kid := range w.kids {
			sub, ok := b.lower(kid)
			if !ok {
				return -1, false
			}
			if acc < 0 {
				acc = sub
			} else if acc, ok = b.push(exprjit.Binary(comb, acc, sub)); !ok {
				return -1, false
			}
		}
		return acc, true
	}
	return -1, false
}

func (b *vcsdExprBuilder) emitColRefCached(idx int, t columnbatch.ColType) (int32, bool) {
	if idx < 0 || idx >= b.nCols || (!isVCSDInt64Like(t) && t != columnbatch.TypeFloat64) {
		return -1, false
	}
	if b.colNodeIdx[idx] >= 0 {
		return b.colNodeIdx[idx], true
	}
	ni, ok := b.emitColRef(idx, t)
	if !ok {
		return -1, false
	}
	b.colNodeIdx[idx] = ni
	return ni, true
}

func newVCSDExprBuilder(valToBatch []int, slots []int, types []columnbatch.ColType, nCols int, nodesBuf []exprjit.Node, in *exprjit.EvalInput) vcsdExprBuilder {
	return vcsdExprBuilder{
		valToBatch: valToBatch, slots: slots, types: types, nCols: nCols, nColsUsed: nCols,
		nodes: nodesBuf[:0], colNodeIdx: vcsdColNodeIdxInit, uuidLoNodeIdx: vcsdColNodeIdxInit, rawColNodeIdx: [4]int32{-1, -1, -1, -1}, in: in,
	}
}

func (p *plan) mergeVCSDAggResult(aggs []columnarAggState, hasVal bool, valType columnbatch.ColType, res *exprjit.EvalResult) {
	cnt := int64(res.Count)
	for ci, pc := range p.columns {
		st := &aggs[ci]
		st.count += cnt
		if hasVal && pc.agg != aggCount {
			st.colType = valType
			if valType == columnbatch.TypeFloat64 {
				st.sumF64 += res.SumF64
				if res.HasMin {
					mergeExtremeF64(&st.hasExtreme, &st.minF64, &st.maxF64, res.MinF64, res.MaxF64)
				}
			} else {
				st.sumI64 += res.Sum
				if res.HasMin {
					mergeExtremeI64(&st.hasExtreme, &st.minI64, &st.maxI64, res.Min, res.Max)
				}
			}
		}
	}
}

const vcsdMaxStrProbeLits = 16384

type vcsdStrProbeCache struct {
	tbl     exprjit.StrProbeTable
	arena   []byte
	offs    []uint32
	litsBuf [][]byte
}

func (c *vcsdStrProbeCache) matches(lits []scalar, nonNullCount int) bool {
	if len(c.offs)-1 != nonNullCount {
		return false
	}
	j := 0
	for _, l := range lits {
		if l.kind == kindNull {
			continue
		}
		lo, hi := c.offs[j], c.offs[j+1]
		if !bytes.Equal(byteview.Bytes(l.sval), c.arena[lo:hi]) {
			return false
		}
		j++
	}
	return true
}

func (c *vcsdStrProbeCache) rebuild(lits []scalar, nonNullCount int) {
	total := 0
	for _, l := range lits {
		if l.kind != kindNull {
			total += len(l.sval)
		}
	}
	if cap(c.arena) < total {
		c.arena = make([]byte, 0, total)
	}
	arena := c.arena[:0]
	if cap(c.offs) < nonNullCount+1 {
		c.offs = make([]uint32, 0, nonNullCount+1)
	}
	offs := c.offs[:0]
	offs = append(offs, 0)
	for _, l := range lits {
		if l.kind != kindNull {
			arena = append(arena, byteview.Bytes(l.sval)...)
			offs = append(offs, uint32(len(arena)))
		}
	}
	c.arena = arena
	c.offs = offs
	if cap(c.litsBuf) < nonNullCount {
		c.litsBuf = make([][]byte, nonNullCount)
	}
	buf := c.litsBuf[:nonNullCount]
	for i := range nonNullCount {
		buf[i] = arena[offs[i]:offs[i+1]]
	}
	exprjit.BuildStrProbeTableInto(&c.tbl, buf)
}

type vcsdJITScratch struct {
	slots       [exprjit.MaxCols]int
	types       [exprjit.MaxCols]columnbatch.ColType
	scales      [exprjit.MaxCols]int8
	strColSlot  [exprjit.MaxCols]int8
	strAllASCII uint8
	bytesMode   [exprjit.MaxCols]uint8
	sidecar     [exprjit.MaxCols]ColumnarSidecarKind
	uuidLoIdx   [exprjit.MaxCols]int8
	nColsUsed   int
	cols        [exprjit.MaxCols]*vcsdCachedCol
	probeKeys   [exprjit.MaxProbeTables][]int64
	probeOcc    [exprjit.MaxProbeTables][]uint64
	bitsets     [exprjit.MaxBitsets][]uint64
	strProbes   [exprjit.MaxStrProbeTables]vcsdStrProbeCache
	nodesBuf    [exprjit.MaxOps]exprjit.Node
	in          exprjit.EvalInput
	res         exprjit.EvalResult
}

var vcsdJITPool = memlife.NewPool(
	func() *vcsdJITScratch {
		s := &vcsdJITScratch{}
		s.uuidLoIdx = vcsdInt8Neg1Init
		return s
	},
	func(s *vcsdJITScratch) bool {
		clear(s.scales[:])
		clear(s.strColSlot[:])
		clear(s.bytesMode[:])
		clear(s.sidecar[:])
		s.uuidLoIdx = vcsdInt8Neg1Init
		s.nColsUsed = 0
		clear(s.cols[:])
		s.strAllASCII = 0
		s.in = exprjit.EvalInput{}
		s.res = exprjit.EvalResult{}
		return true
	},
)

func (p *plan) evalVCSDFilterAgg(
	valToBatch []int, s *vcsdJITScratch, cols []*vcsdCachedCol,
	nCols, valIdx int, hasVal, hasMinMax bool,
) (exprjit.EvalResult, bool) {
	b := newVCSDExprBuilder(valToBatch, s.slots[:nCols], s.types[:nCols], nCols, s.nodesBuf[:], &s.in)
	if cols != nil {
		b.attachVCSDScratch(s, cols)
	} else {
		b.setStrViewSlots(s.strColSlot[:nCols])
		b.setScales(s.scales[:nCols])
		b.probeKeys = &s.probeKeys
		b.probeOcc = &s.probeOcc
	}
	filtNode, ok := b.lower(p.where)
	if !ok {
		return exprjit.EvalResult{}, false
	}
	valueNode, sink := -1, exprjit.SinkCount
	var valType columnbatch.ColType
	if hasVal {
		valType = s.types[valIdx]
		vn := b.colNodeIdx[valIdx]
		if vn < 0 {
			var okV bool
			if vn, okV = b.emitColRef(valIdx, valType); !okV {
				return exprjit.EvalResult{}, false
			}
		}
		valueNode = int(vn)
		sink = columnarAggJITSink(valType, hasMinMax)
	}
	prog := exprjit.Program{Nodes: b.nodes, NumCols: b.effectiveNumCols(), FilterNode: int(filtNode), ValueNode: valueNode, GroupCol: -1, Sink: sink, FloatMode: exprjit.FloatStrict}
	s.res = exprjit.EvalResult{}
	if err := getVCSDInstantJIT().Eval(&prog, &s.in, &s.res); err != nil {
		return exprjit.EvalResult{}, false
	}
	if hasVal && valType == columnbatch.TypeFloat64 && math.IsInf(s.res.SumF64, 0) {
		return exprjit.EvalResult{}, false
	}
	return s.res, true
}

func bindVCSDCachedCols(s *vcsdJITScratch, cols []*vcsdCachedCol) bool {
	nStr := 0
	s.strAllASCII = 0
	for i, c := range cols {
		s.strColSlot[i] = -1
		s.scales[i] = 0
		switch c.colType {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal, columnbatch.TypeBool:
			s.types[i] = c.colType
			s.scales[i] = c.scale
			s.in.Cols[i] = c.vals
			if c.hasNulls {
				s.in.ColNulls[i] = c.nulls
			} else {
				s.in.ColNoNullMask |= uint32(1) << uint(i)
			}
		case columnbatch.TypeFloat64:
			if c.hasNaN {
				return false
			}
			s.types[i] = c.colType
			s.in.F64Cols[i] = c.f64
			if c.hasNulls {
				s.in.ColNulls[i] = c.nulls
			} else {
				s.in.ColNoNullMask |= uint32(1) << uint(i)
			}
		case columnbatch.TypeBytes:
			if nStr >= exprjit.MaxStrViewCols {
				return false
			}
			s.types[i] = c.colType
			s.strColSlot[i] = int8(nStr)
			s.in.StrViewCols[nStr] = c.strViews
			s.in.StrViewArenas[nStr] = c.strArena
			if c.hasNulls {
				s.in.StrViewNulls[nStr] = c.nulls
			}
			if c.allASCII {
				s.strAllASCII |= uint8(1) << uint(nStr)
			}
			nStr++
		default:
			return false
		}
	}
	return true
}

func vcsdColRowCount(c *vcsdCachedCol, t columnbatch.ColType) int {
	switch t {
	case columnbatch.TypeFloat64:
		return len(c.f64)
	case columnbatch.TypeBytes:
		return len(c.strViews)
	default:
		return len(c.vals)
	}
}

func populateVCSDSidecars(s *vcsdJITScratch, sc *fileColumnarScratch, phys []int) {
	for i, p := range phys {
		s.sidecar[i] = sc.sidecarAt(p)
	}
}

func resolveVCSDPhysCols(slots []int, projCols []int, phys []int) bool {
	for i, sl := range slots {
		if sl >= len(projCols) {
			return false
		}
		phys[i] = projCols[sl]
	}
	return true
}

func evalVCSDCachedWhereIndices(p *plan, snapshot *durable.Snapshot, projCols []int, sc *fileColumnarScratch, rowCount int) (int, bool) {
	if matched, ok := tryEvalVCSDCachedStrEqIndices(p, snapshot, projCols, sc, -1); ok {
		return matched, true
	}
	s := vcsdJITPool.Get()
	defer vcsdJITPool.Put(s)
	var fPhys [exprjit.MaxCols]int
	nf := 0
	if !collectVCSDWhereSlots(p.where, sc.valToBatch, s.slots[:], &nf) || !resolveVCSDPhysCols(s.slots[:nf], projCols, fPhys[:nf]) {
		return 0, false
	}
	fCols := s.cols[:nf]
	if _, _, hit := lookupVCSDCachedColsN(snapshot, fPhys[:nf], fCols); !hit {
		return 0, false
	}
	defer releaseVCSDCols(fCols)
	populateVCSDSidecars(s, sc, fPhys[:nf])
	s.in.RowCount = rowCount
	if !bindVCSDCachedCols(s, fCols) {
		return 0, false
	}
	eb := newVCSDExprBuilder(sc.valToBatch, s.slots[:nf], s.types[:nf], nf, s.nodesBuf[:], &s.in)
	eb.attachVCSDScratch(s, fCols)
	fn, ok := eb.lower(p.where)
	if !ok {
		return 0, false
	}
	sc.strSelIdx = growKeepCap(sc.strSelIdx, rowCount)
	s.in.OutIndices = sc.strSelIdx[:rowCount]
	prog := exprjit.Program{Nodes: eb.nodes, NumCols: eb.effectiveNumCols(), FilterNode: int(fn), ValueNode: -1, GroupCol: -1, Sink: exprjit.SinkFilterIndices, FloatMode: exprjit.FloatStrict}
	s.res = exprjit.EvalResult{}
	if err := getVCSDInstantJIT().Eval(&prog, &s.in, &s.res); err != nil {
		return 0, false
	}
	return int(s.res.Count), true
}

func evalVCSDCachedWhereIndicesLimited(
	p *plan, snapshot *durable.Snapshot, projCols []int, sc *fileColumnarScratch, rowCount, limit int,
) (int, bool) {
	if matched, ok := tryEvalVCSDCachedStrEqIndices(p, snapshot, projCols, sc, limit); ok {
		return matched, true
	}
	if limit < 0 || rowCount <= 2048 {
		return evalVCSDCachedWhereIndices(p, snapshot, projCols, sc, rowCount)
	}
	s := vcsdJITPool.Get()
	defer vcsdJITPool.Put(s)
	var fPhys [exprjit.MaxCols]int
	nf := 0
	if !collectVCSDWhereSlots(p.where, sc.valToBatch, s.slots[:], &nf) || !resolveVCSDPhysCols(s.slots[:nf], projCols, fPhys[:nf]) {
		return 0, false
	}
	fCols := s.cols[:nf]
	if _, _, hit := lookupVCSDCachedColsN(snapshot, fPhys[:nf], fCols); !hit {
		return 0, false
	}
	defer releaseVCSDCols(fCols)
	populateVCSDSidecars(s, sc, fPhys[:nf])
	if !bindVCSDCachedCols(s, fCols) {
		return 0, false
	}
	eb := newVCSDExprBuilder(sc.valToBatch, s.slots[:nf], s.types[:nf], nf, s.nodesBuf[:], &s.in)
	eb.attachVCSDScratch(s, fCols)
	fn, ok := eb.lower(p.where)
	if !ok {
		return 0, false
	}
	prog := exprjit.Program{Nodes: eb.nodes, NumCols: eb.effectiveNumCols(), FilterNode: int(fn), ValueNode: -1, GroupCol: -1, Sink: exprjit.SinkFilterIndices, FloatMode: exprjit.FloatStrict}
	jit := getVCSDInstantJIT()
	sc.strSelIdx = growKeepCap(sc.strSelIdx, rowCount)
	out := sc.strSelIdx[:rowCount]
	total := 0
	// Scan in 64-row-aligned chunks so selective queries stay zero-decode fast
	// while non-selective bounded LIMIT queries exit early.
	chunkCap := 2048
	for off := 0; off < rowCount && total < limit; {
		n := min(chunkCap, rowCount-off)
		s.in.RowCount = n
		wOff := off >> 6
		wEnd := (off + n + 63) >> 6
		for i := range nf {
			c := fCols[i]
			switch c.colType {
			case columnbatch.TypeInt64, columnbatch.TypeDecimal, columnbatch.TypeBool:
				s.in.Cols[i] = c.vals[off : off+n]
				if c.hasNulls {
					s.in.ColNulls[i] = c.nulls[wOff:wEnd]
				}
			case columnbatch.TypeFloat64:
				s.in.F64Cols[i] = c.f64[off : off+n]
				if c.hasNulls {
					s.in.ColNulls[i] = c.nulls[wOff:wEnd]
				}
			case columnbatch.TypeBytes:
				ss := s.strColSlot[i]
				s.in.StrViewCols[ss] = c.strViews[off : off+n]
				if c.hasNulls {
					s.in.StrViewNulls[ss] = c.nulls[wOff:wEnd]
				}
				switch s.bytesMode[i] {
				case vcsdBytesTS:
					s.in.Cols[i] = c.tsMicros[off : off+n]
					if c.hasNulls {
						s.in.ColNulls[i] = c.nulls[wOff:wEnd]
					}
				case vcsdBytesUUID:
					s.in.Cols[i] = c.uuidHi[off : off+n]
					loIdx := s.uuidLoIdx[i]
					s.in.Cols[loIdx] = c.uuidLo[off : off+n]
					if c.hasNulls {
						s.in.ColNulls[i] = c.nulls[wOff:wEnd]
						s.in.ColNulls[loIdx] = c.nulls[wOff:wEnd]
					}
				case vcsdBytesDict:
					s.in.Cols[i] = c.dictCodes[off : off+n]
				}
			}
		}
		s.in.OutIndices = out[total : total+n]
		s.res = exprjit.EvalResult{}
		if err := jit.Eval(&prog, &s.in, &s.res); err != nil {
			return 0, false
		}
		take := min(int(s.res.Count), limit-total)
		if off != 0 {
			for k := total; k < total+take; k++ {
				out[k] += uint32(off)
			}
		}
		total += take
		off += n
		if chunkCap < 16384 {
			chunkCap *= 2
		}
	}
	return total, true
}

func gatherVCSDStrAgg(vCol *vcsdCachedCol, idxs []uint32) (exprjit.EvalResult, bool) {
	var cnt uint64
	if vCol.colType == columnbatch.TypeInt64 || vCol.colType == columnbatch.TypeDecimal {
		var sum, mn, mx int64
		for _, r := range idxs {
			ri := int(r)
			if vCol.hasNulls && (vCol.nulls[ri>>6]&(1<<uint(ri&63))) != 0 {
				continue
			}
			v := vCol.vals[ri]
			sum += v
			if cnt == 0 {
				mn, mx = v, v
			} else {
				mn, mx = min(mn, v), max(mx, v)
			}
			cnt++
		}
		return exprjit.EvalResult{Count: cnt, Sum: sum, Min: mn, Max: mx, HasMin: cnt > 0}, true
	}
	var sum, mn, mx float64
	for _, r := range idxs {
		ri := int(r)
		if vCol.hasNulls && (vCol.nulls[ri>>6]&(1<<uint(ri&63))) != 0 {
			continue
		}
		v := vCol.f64[ri]
		sum += v
		if math.IsInf(sum, 0) {
			return exprjit.EvalResult{}, false
		}
		if cnt == 0 {
			mn, mx = v, v
		} else {
			mn, mx = float64MinPG(mn, v), float64MaxPG(mx, v)
		}
		cnt++
	}
	return exprjit.EvalResult{Count: cnt, SumF64: sum, MinF64: mn, MaxF64: mx, HasMin: cnt > 0}, true
}

func (p *plan) tryRunFileColumnarStrView16Agg(
	e *Exec, snapshot *durable.Snapshot, projCols []int, sc *fileColumnarScratch, stats ExecStats,
	hasVal, hasMinMax, hasCountStar bool, valNumPath int,
) (bool, error) {
	op, target, ok := strView16OpOf(p.where)
	if !ok {
		return false, nil
	}
	wCol := p.where.col
	if p.where.kind == predNot && len(p.where.kids) == 1 {
		wCol = p.where.kids[0].col
	}
	if wCol < 0 || wCol >= len(sc.valToBatch) {
		return false, nil
	}
	fSlot := sc.valToBatch[wCol]
	if fSlot < 0 || fSlot >= len(projCols) {
		return false, nil
	}
	fPhys, vPhys := projCols[fSlot], -1
	if p.where.kind == predCmp && p.where.lit.kind == kindString && !p.where.insensitive {
		if sc.sidecarAt(fPhys) == ColumnarSidecarDate || sc.sidecarAt(fPhys) == ColumnarSidecarTimestamp {
			if _, _, okTS := parseVCSDTemporalBytes(target); okTS {
				return false, nil
			}
		}
		if sc.sidecarAt(fPhys) == ColumnarSidecarUUID {
			if _, _, okUUID := parseVCSDCanonicalUUID(target); okUUID {
				return false, nil
			}
		}
	}
	if hasVal {
		if vSlot := sc.numToBatch[valNumPath]; vSlot < 0 || vSlot >= len(projCols) {
			return false, nil
		} else {
			vPhys = projCols[vSlot]
		}
	}
	fCol, vCol, batches, peakRows, hit := lookupVCSDStrCols(snapshot, fPhys, vPhys)
	if !hit {
		return false, nil
	}
	defer fCol.release()
	if vCol != fCol {
		defer vCol.release()
	}
	if fCol.colType != columnbatch.TypeBytes ||
		(isStrViewCaseInsensitive(op) && len(target) > 0 && (!fCol.allASCII || !vcsdBytesAllASCII(target))) ||
		(hasVal && ((vCol.colType != columnbatch.TypeInt64 && vCol.colType != columnbatch.TypeDecimal && vCol.colType != columnbatch.TypeFloat64) ||
			((vCol.colType == columnbatch.TypeInt64 || vCol.colType == columnbatch.TypeDecimal) && !vCol.safeSum) ||
			(vCol.colType == columnbatch.TypeFloat64 && (vCol.hasInf || vCol.hasNaN)) ||
			(hasCountStar && vCol.hasNulls))) {
		return false, nil
	}
	n := len(fCol.strViews)
	var res exprjit.EvalResult
	usedWorkers := vcsdStrWorkerCount(n, stats.Workers)
	if op == exprjit.StrOpEq && len(fCol.strPrints) == n {
		if hasVal {
			sc.strSelIdx = growKeepCap(sc.strSelIdx, n)
			cnt := evalVCSDStrEqIndicesPar(sc, fCol, target, sc.strSelIdx[:n], -1, stats.Workers)
			if res, ok = gatherVCSDStrAgg(vCol, sc.strSelIdx[:cnt]); !ok {
				return false, nil
			}
		} else {
			res.Count = evalVCSDStrEqCountPar(sc, fCol, target, stats.Workers)
		}
	} else if !hasVal {
		if cnt, handled := tryEvalVCSDStrFastCountPar(sc, op, fCol, target, stats.Workers); handled {
			res.Count = cnt
		} else {
			cp := getVCSDStrView16(op, false)
			if cp == nil {
				return false, nil
			}
			cnt, err := evalVCSDStrView16CountPar(sc, cp, fCol, target, stats.Workers)
			if err != nil {
				return false, nil
			}
			res.Count = cnt
		}
	} else {
		cp := getVCSDStrView16(op, true)
		if cp == nil {
			return false, nil
		}
		sc.strSelIdx = growKeepCap(sc.strSelIdx, n)
		cnt, err := evalVCSDStrView16IndicesPar(sc, cp, fCol, target, sc.strSelIdx[:n], -1, stats.Workers)
		if err != nil {
			return false, nil
		}
		if res, ok = gatherVCSDStrAgg(vCol, sc.strSelIdx[:cnt]); !ok {
			return false, nil
		}
	}
	sc.aggs = p.resetColumnarAggs(sc.aggs)
	p.mergeVCSDAggResult(sc.aggs, hasVal, vCol.colType, &res)
	if hasVal && vCol.colType == columnbatch.TypeDecimal {
		for ci, pc := range p.columns {
			if pc.agg != aggCount {
				sc.aggs[ci].scale = vCol.scale
			}
		}
	}
	if err := p.emitColumnarAggs(e, sc.aggs); err != nil {
		return true, err
	}
	e.finishFileColumnarStats(stats, usedWorkers, len(projCols), uint64(n), batches, peakRows)
	return true, nil
}

func internVCSDValSlot(s *vcsdJITScratch, nCols *int, vSlot int) (int, bool) {
	if idx := slices.Index(s.slots[:*nCols], vSlot); idx >= 0 {
		return idx, true
	}
	if *nCols >= len(s.slots) {
		return -1, false
	}
	idx := *nCols
	s.slots[idx] = vSlot
	*nCols++
	return idx, true
}

func (p *plan) tryRunFileColumnarFilterAggJIT(
	e *Exec, snapshot *durable.Snapshot, projCols []int, sc *fileColumnarScratch, stats ExecStats,
) (bool, error) {
	hasVal, hasMinMax, hasCountStar, valNumPath, ok := p.matchVCSDAggSinks()
	if !ok {
		return false, nil
	}
	if handled, err := p.tryRunFileColumnarStrView16Agg(e, snapshot, projCols, sc, stats, hasVal, hasMinMax, hasCountStar, valNumPath); handled || err != nil {
		return handled, err
	}
	s := vcsdJITPool.Get()
	defer vcsdJITPool.Put(s)
	var physBuf [exprjit.MaxCols]int
	nCols, valIdx := 0, -1
	if !collectVCSDWhereSlots(p.where, sc.valToBatch, s.slots[:], &nCols) {
		return false, nil
	}
	if hasVal {
		vSlot := sc.numToBatch[valNumPath]
		if vSlot < 0 || vSlot >= len(projCols) {
			return false, nil
		}
		if valIdx, ok = internVCSDValSlot(s, &nCols, vSlot); !ok {
			return false, nil
		}
	}
	if !resolveVCSDPhysCols(s.slots[:nCols], projCols, physBuf[:nCols]) {
		return false, nil
	}
	cols := s.cols[:nCols]
	batches, peakRows, hit := lookupVCSDCachedColsN(snapshot, physBuf[:nCols], cols)
	if !hit {
		return false, nil
	}
	defer releaseVCSDCols(cols)
	populateVCSDSidecars(s, sc, physBuf[:nCols])
	if !bindVCSDCachedCols(s, cols) {
		return false, nil
	}
	var valType columnbatch.ColType
	if hasVal {
		valType = s.types[valIdx]
		if valType == columnbatch.TypeBool ||
			((valType == columnbatch.TypeInt64 || valType == columnbatch.TypeDecimal) && !cols[valIdx].safeSum) ||
			(valType == columnbatch.TypeFloat64 && cols[valIdx].hasInf) ||
			(hasCountStar && cols[valIdx].hasNulls) {
			return false, nil
		}
	}
	s.in.RowCount = vcsdColRowCount(cols[0], s.types[0])
	res, ok := p.evalVCSDFilterAgg(sc.valToBatch, s, cols, nCols, valIdx, hasVal, hasMinMax)
	if !ok {
		return false, nil
	}
	sc.aggs = p.resetColumnarAggs(sc.aggs)
	p.mergeVCSDAggResult(sc.aggs, hasVal, valType, &res)
	if hasVal && valType == columnbatch.TypeDecimal {
		for ci, pc := range p.columns {
			if pc.agg != aggCount {
				sc.aggs[ci].scale = cols[valIdx].scale
			}
		}
	}
	if err := p.emitColumnarAggs(e, sc.aggs); err != nil {
		return true, err
	}
	e.finishFileColumnarStats(stats, 1, len(projCols), uint64(s.in.RowCount), batches, peakRows)
	return true, nil
}

func aggSpecOp(kind aggKind, t columnbatch.ColType) (exprjit.AggOp, bool) {
	switch kind {
	case aggCount:
		return exprjit.AggCount, true
	case aggSum, aggAvg:
		if t == columnbatch.TypeFloat64 {
			return exprjit.AggSumF64, true
		}
		return exprjit.AggSumI64, true
	case aggMin:
		if t == columnbatch.TypeFloat64 {
			return exprjit.AggMinF64, true
		}
		return exprjit.AggMinI64, true
	case aggMax:
		if t == columnbatch.TypeFloat64 {
			return exprjit.AggMaxF64, true
		}
		return exprjit.AggMaxI64, true
	default:
		return exprjit.AggNone, false
	}
}

func collectVCSDMultiAggCols(
	p *plan, sc *fileColumnarScratch, projCols []int,
	s *vcsdJITScratch, nCols *int, aggColIdx []int,
) bool {
	for ci, pc := range p.columns {
		aggColIdx[ci] = -1
		switch pc.agg {
		case aggCount:
			if pc.value < 0 {
				continue
			}
			if pc.value >= len(sc.valToBatch) {
				return false
			}
			vSlot := sc.valToBatch[pc.value]
			if vSlot < 0 || vSlot >= len(projCols) {
				return false
			}
			idx, ok := internVCSDValSlot(s, nCols, vSlot)
			if !ok {
				return false
			}
			aggColIdx[ci] = idx
		case aggSum, aggAvg, aggMin, aggMax:
			if pc.num < 0 || pc.num >= len(sc.numToBatch) {
				return false
			}
			vSlot := sc.numToBatch[pc.num]
			if vSlot < 0 || vSlot >= len(projCols) {
				return false
			}
			idx, ok := internVCSDValSlot(s, nCols, vSlot)
			if !ok {
				return false
			}
			aggColIdx[ci] = idx
		default:
			return false
		}
	}
	return true
}

func validateVCSDMultiAggCols(p *plan, aggColIdx []int, types []columnbatch.ColType, cols []*vcsdCachedCol) bool {
	for ci, pc := range p.columns {
		idx := aggColIdx[ci]
		if idx < 0 {
			continue
		}
		c := cols[idx]
		t := types[idx]
		switch pc.agg {
		case aggSum, aggAvg:
			if t != columnbatch.TypeInt64 && t != columnbatch.TypeDecimal && t != columnbatch.TypeFloat64 {
				return false
			}
			if (t == columnbatch.TypeInt64 || t == columnbatch.TypeDecimal) && !c.safeSum {
				return false
			}
			if t == columnbatch.TypeFloat64 && (c.hasNaN || c.hasInf) {
				return false
			}
		case aggMin, aggMax:
			if t != columnbatch.TypeInt64 && t != columnbatch.TypeDecimal && t != columnbatch.TypeFloat64 {
				return false
			}
			if t == columnbatch.TypeFloat64 && (c.hasNaN || c.hasInf) {
				return false
			}
		}
	}
	return true
}

func buildVCSDMultiAggSpecs(
	p *plan, b *vcsdExprBuilder, aggColIdx []int, types []columnbatch.ColType, dst []exprjit.AggSpec,
) bool {
	for ci, pc := range p.columns {
		idx := aggColIdx[ci]
		if pc.agg == aggCount && idx < 0 {
			dst[ci] = exprjit.AggSpec{Op: exprjit.AggCount, ValueNode: -1}
			continue
		}
		if idx < 0 {
			return false
		}
		t := types[idx]
		op, ok := aggSpecOp(pc.agg, t)
		if !ok {
			return false
		}
		vn, ok := b.emitColRefCached(idx, t)
		if !ok {
			return false
		}
		dst[ci] = exprjit.AggSpec{Op: op, ValueNode: vn}
	}
	return true
}

func (p *plan) tryRunFileColumnarMultiAggJIT(
	e *Exec, snapshot *durable.Snapshot, projCols []int, sc *fileColumnarScratch, stats ExecStats,
) (bool, error) {
	if p == nil || len(p.columns) == 0 || len(p.columns) > exprjit.MaxAggs {
		return false, nil
	}
	s := vcsdJITPool.Get()
	defer vcsdJITPool.Put(s)

	var physBuf [exprjit.MaxCols]int
	var aggColIdx [exprjit.MaxAggs]int
	var aggSpecs [exprjit.MaxAggs]exprjit.AggSpec

	nCols := 0
	if p.where != nil && !collectVCSDWhereSlots(p.where, sc.valToBatch, s.slots[:], &nCols) {
		return false, nil
	}
	if !collectVCSDMultiAggCols(p, sc, projCols, s, &nCols, aggColIdx[:len(p.columns)]) || nCols == 0 {
		return false, nil
	}
	if !resolveVCSDPhysCols(s.slots[:nCols], projCols, physBuf[:nCols]) {
		return false, nil
	}
	cols := s.cols[:nCols]
	batches, peakRows, hit := lookupVCSDCachedColsN(snapshot, physBuf[:nCols], cols)
	if !hit {
		return false, nil
	}
	defer releaseVCSDCols(cols)
	populateVCSDSidecars(s, sc, physBuf[:nCols])
	if !bindVCSDCachedCols(s, cols) || !validateVCSDMultiAggCols(p, aggColIdx[:len(p.columns)], s.types[:nCols], cols) {
		return false, nil
	}
	s.in.RowCount = vcsdColRowCount(cols[0], s.types[0])
	if s.in.RowCount == 0 {
		return false, nil
	}

	b := newVCSDExprBuilder(sc.valToBatch, s.slots[:nCols], s.types[:nCols], nCols, s.nodesBuf[:], &s.in)
	b.attachVCSDScratch(s, cols)
	filtNode := -1
	if p.where != nil {
		fn, ok := b.lower(p.where)
		if !ok {
			return false, nil
		}
		filtNode = int(fn)
	}
	if !buildVCSDMultiAggSpecs(p, &b, aggColIdx[:len(p.columns)], s.types[:nCols], aggSpecs[:len(p.columns)]) {
		return false, nil
	}

	prog := exprjit.Program{
		Nodes:      b.nodes,
		NumCols:    b.effectiveNumCols(),
		FilterNode: filtNode,
		ValueNode:  -1,
		GroupCol:   -1,
		Sink:       exprjit.SinkMultiAgg,
		FloatMode:  exprjit.FloatStrict,
		Aggs:       aggSpecs[:len(p.columns)],
	}
	s.res = exprjit.EvalResult{}
	if err := getVCSDInstantJIT().Eval(&prog, &s.in, &s.res); err != nil {
		return false, nil
	}

	sc.aggs = p.resetColumnarAggs(sc.aggs)
	for ci, pc := range p.columns {
		ar := &s.res.AggResults[ci]
		st := &sc.aggs[ci]
		if pc.agg == aggCount {
			st.count = int64(ar.Count)
			continue
		}
		t := s.types[aggColIdx[ci]]
		if aggSpecs[ci].Op == exprjit.AggSumF64 && math.IsInf(ar.SumF64, 0) {
			return false, nil
		}
		st.colType = t
		st.scale = cols[aggColIdx[ci]].scale
		st.count = int64(ar.Count)
		switch pc.agg {
		case aggSum, aggAvg:
			if t == columnbatch.TypeFloat64 {
				st.sumF64 = ar.SumF64
			} else {
				st.sumI64 = ar.SumI64
			}
		case aggMin:
			if ar.HasVal {
				st.hasExtreme = true
				if t == columnbatch.TypeFloat64 {
					st.minF64 = ar.MinF64
				} else {
					st.minI64 = ar.MinI64
				}
			}
		case aggMax:
			if ar.HasVal {
				st.hasExtreme = true
				if t == columnbatch.TypeFloat64 {
					st.maxF64 = ar.MaxF64
				} else {
					st.maxI64 = ar.MaxI64
				}
			}
		}
	}
	if err := p.emitColumnarAggs(e, sc.aggs); err != nil {
		return true, err
	}
	e.finishFileColumnarStats(stats, 1, len(projCols), uint64(s.in.RowCount), batches, peakRows)
	return true, nil
}

// tryAccumulateColumnarBatchJIT runs streaming per-batch InstantJIT directly
// over an L1/L2-resident columnbatch.Batch with no row cap (scales across
// ScanColumnarParallel workers). Returns false to fall back to accumulateBatch.
func tryAccumulateColumnarBatchJIT(
	p *plan, sc *fileColumnarScratch, b *columnbatch.Batch, aggs []columnarAggState,
) bool {
	if b.Rows == 0 {
		return false
	}
	hasVal, hasMinMax, hasCountStar, valNumPath, ok := p.matchVCSDAggSinks()
	if !ok {
		return false
	}
	s := vcsdJITPool.Get()
	defer vcsdJITPool.Put(s)
	nCols, valIdx := 0, -1
	if !collectVCSDWhereSlots(p.where, sc.valToBatch, s.slots[:], &nCols) {
		return false
	}
	if hasVal {
		vSlot := sc.numToBatch[valNumPath]
		if vSlot < 0 || vSlot >= len(b.Cols) {
			return false
		}
		if valIdx, ok = internVCSDValSlot(s, &nCols, vSlot); !ok {
			return false
		}
	}
	nullWords := (b.Rows + 63) >> 6
	s.in.RowCount = b.Rows
	for i := range nCols {
		sl := s.slots[i]
		if sl >= len(b.Cols) {
			return false
		}
		col := &b.Cols[sl]
		if col.Type != columnbatch.TypeInt64 && col.Type != columnbatch.TypeFloat64 {
			return false
		}
		s.types[i] = col.Type
		if col.Type == columnbatch.TypeFloat64 {
			src := col.F64[:b.Rows]
			for r, v := range src {
				if !col.IsNull(r) && (math.IsNaN(v) || (hasVal && i == valIdx && math.IsInf(v, 0))) {
					return false
				}
			}
			s.in.F64Cols[i] = src
		} else {
			s.in.Cols[i] = col.I64[:b.Rows]
		}
		if col.HasNulls() {
			if len(col.Nulls) < nullWords {
				return false
			}
			s.in.ColNulls[i] = col.Nulls[:nullWords]
		}
	}
	var valType columnbatch.ColType
	if hasVal {
		valType = s.types[valIdx]
		vCol := &b.Cols[s.slots[valIdx]]
		if (hasCountStar && vCol.HasNulls()) || (valType == columnbatch.TypeInt64 && !vcsdInt64SliceSafeSum(vCol.I64[:b.Rows])) {
			return false
		}
	}
	res, ok := p.evalVCSDFilterAgg(sc.valToBatch, s, nil, nCols, valIdx, hasVal, hasMinMax)
	if !ok {
		return false
	}
	if res.Count == 0 {
		return true
	}
	if hasVal {
		for ci, pc := range p.columns {
			if pc.agg == aggSum || pc.agg == aggAvg {
				if valType == columnbatch.TypeFloat64 {
					if _, ok := checkedAddFloat64(aggs[ci].sumF64, res.SumF64); !ok {
						return false
					}
				} else if _, ok := checkedAddInt64(aggs[ci].sumI64, res.Sum); !ok {
					return false
				}
			}
		}
	}
	p.mergeVCSDAggResult(aggs, hasVal, valType, &res)
	return true
}
