package query

import (
	"math"
	"slices"

	"github.com/thesyncim/vibecodec/columnbatch"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	vcsdBytesUnbound uint8 = iota
	vcsdBytesTS
	vcsdBytesUUID
	vcsdBytesDict
)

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

func (b *vcsdExprBuilder) push(n exprjit.Node) (int32, bool) {
	limit := exprjit.MaxOps
	if b.usesStrView {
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

func (b *vcsdExprBuilder) lowerCmpPath(w *compiledPredicate) (int32, bool) {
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
}

// lowerAndBetween fuses col >= lo AND col <= hi into OpBetween / OpF64Between.
func (b *vcsdExprBuilder) lowerAndBetween(k0, k1 *compiledPredicate) (int32, bool) {
	if k0.kind != predCmp || k1.kind != predCmp || k0.col != k1.col {
		return -1, false
	}
	if k1.op == Ge && k0.op == Le {
		k0, k1 = k1, k0
	}
	if k0.op != Ge || k1.op != Le {
		return -1, false
	}
	if !k0.insensitive && !k1.insensitive && k0.lit.kind == kindString && k1.lit.kind == kindString {
		return b.tryLowerTSBetween(k0, k1)
	}
	cn, t, ok := b.colRef(k0.col)
	if !ok {
		return -1, false
	}
	if t == columnbatch.TypeDecimal {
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
		return -1, false
	}
	if t != columnbatch.TypeInt64 && t != columnbatch.TypeFloat64 {
		return -1, false
	}
	isF64 := t == columnbatch.TypeFloat64
	ln, ok1 := b.paramLit(isF64, k0.lit)
	hn, ok2 := b.paramLit(isF64, k1.lit)
	if !ok1 || !ok2 {
		return -1, false
	}
	op := exprjit.OpBetween
	if isF64 {
		op = exprjit.OpF64Between
	}
	return b.push(exprjit.Ternary(op, cn, ln, hn))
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
		return b.lowerCmpPath(w)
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
		} else if len(w.kids) == 2 {
			if node, ok := b.lowerAndBetween(w.kids[0], w.kids[1]); ok {
				return node, true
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
