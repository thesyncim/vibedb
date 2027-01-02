package driver

import (
	"bytes"
	"slices"

	"github.com/thesyncim/vibecodec/columnbatch"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	exprjit "github.com/thesyncim/vibeexpr"
)

func (b *durableWhereBuilder) bytesColPhys(path *sqlast.PathExpr) (int, bool) {
	name, ok := directColumn(path)
	if !ok {
		return -1, false
	}
	phys := b.cSchema.IndexOf(name)
	if phys < 0 || phys >= len(b.cSchema.Types) || b.cSchema.Types[phys] != columnbatch.TypeBytes {
		return -1, false
	}
	if !isPlainBytewiseTextKind(b.colTypedKind(phys)) {
		return -1, false
	}
	return phys, true
}

func (b *durableWhereBuilder) bindStrCol(phys int) (uint8, bool) {
	idx := slices.Index(b.strPhys, phys)
	if idx >= 0 {
		return uint8(idx), true
	}
	if len(b.strPhys) >= exprjit.MaxStrViewCols {
		return 0, false
	}
	idx = len(b.strPhys)
	b.strPhys = append(b.strPhys, phys)
	if !slices.Contains(b.scanCols, phys) {
		b.scanCols = append(b.scanCols, phys)
	}
	return uint8(idx), true
}

func (b *durableWhereBuilder) bindStrLit(lit []byte) (uint8, bool) {
	for _, tb := range b.strTgts {
		if tb.argIdx < 0 && bytes.Equal(tb.lit, lit) {
			return tb.slot, true
		}
	}
	if len(b.strTgts) >= exprjit.MaxStrViewCols {
		return 0, false
	}
	sl := uint8(len(b.strTgts))
	b.strTgts = append(b.strTgts, durableStrTargetBind{argIdx: -1, slot: sl, lit: append([]byte(nil), lit...)})
	return sl, true
}

func (b *durableWhereBuilder) bindStrParam(argIdx int, isLikeParam, insensitive, lowerOnly bool) (uint8, bool) {
	for _, tb := range b.strTgts {
		if tb.argIdx == argIdx && tb.isLikeParam == isLikeParam && tb.insensitive == insensitive && tb.lowerOnly == lowerOnly {
			return tb.slot, true
		}
	}
	if len(b.strTgts) >= exprjit.MaxStrViewCols {
		return 0, false
	}
	sl := uint8(len(b.strTgts))
	b.strTgts = append(b.strTgts, durableStrTargetBind{
		argIdx: argIdx, slot: sl,
		isLikeParam: isLikeParam, insensitive: insensitive, lowerOnly: lowerOnly,
	})
	return sl, true
}

func (b *durableWhereBuilder) bindStrOperand(op *sqlast.Operand, isLike, insensitive, lowerOnly bool) (tgtSlot uint8, likeKind directLikeKind, ok bool) {
	if op.Kind == sqlast.OperandString {
		needle := []byte(op.Text)
		likeKind = dLikeExact
		if isLike {
			var start, end int
			start, end, likeKind = parseLikePatternSpan(needle)
			if likeKind == dLikeInvalid {
				return 0, 0, false
			}
			needle = needle[start:end]
		}
		if insensitive && !isASCIIBytes(needle) {
			return 0, 0, false
		}
		if lowerOnly && hasASCIIUpperBytes(needle) {
			return 0, 0, false
		}
		tgtSlot, ok = b.bindStrLit(needle)
		return tgtSlot, likeKind, ok
	}
	if op.Kind != sqlast.OperandParam {
		return 0, 0, false
	}
	argIdx, ok := resolveDirectParamIdx(b.s, op.Ordinal)
	if !ok {
		return 0, 0, false
	}
	tgtSlot, ok = b.bindStrParam(argIdx, isLike, insensitive, lowerOnly)
	return tgtSlot, dLikePrefix, ok
}

func (b *durableWhereBuilder) lowerStrEq(phys int, op *sqlast.Operand, insensitive, lowerOnly bool) (int32, bool) {
	colSlot, ok := b.bindStrCol(phys)
	if !ok {
		return -1, false
	}
	tgtSlot, _, ok := b.bindStrOperand(op, false, insensitive, lowerOnly)
	if !ok {
		return -1, false
	}
	if insensitive {
		b.strTgts[tgtSlot].ciColMask |= uint8(1) << colSlot
	}
	sop := exprjit.StrOpEq
	if insensitive {
		sop = exprjit.StrOpIEq
	}
	return b.push(exprjit.StrView16Cmp(colSlot, sop, int(tgtSlot)))
}

func (b *durableWhereBuilder) lowerStrCompare(ex *sqlast.Expr, phys int) (int32, bool) {
	if ex.RightPath != nil {
		return -1, false
	}
	sop, okOp := exprStrCompareOp(ex.Op)
	if !okOp {
		return -1, false
	}
	colSlot, ok := b.bindStrCol(phys)
	if !ok {
		return -1, false
	}
	tgtSlot, _, ok := b.bindStrOperand(&ex.Value, false, false, false)
	if !ok {
		return -1, false
	}
	idx, ok := b.push(exprjit.StrView16Cmp(colSlot, sop, int(tgtSlot)))
	return b.negateIf(idx, ok, ex.Negated)
}

func (b *durableWhereBuilder) lowerStrIsNull(phys int, negated bool) (int32, bool) {
	colSlot, ok := b.bindStrCol(phys)
	if !ok {
		return -1, false
	}
	sop := exprjit.StrOpIsNull
	if negated {
		sop = exprjit.StrOpIsNotNull
	}
	return b.push(exprjit.StrView16Cmp(colSlot, sop, 0))
}

func (b *durableWhereBuilder) lowerStrLike(ex *sqlast.Expr) (int32, bool) {
	if ex.RightPath != nil || ex.ScalarRight != nil {
		return -1, false
	}
	if ex.ScalarLeft == nil {
		if phys, key, ok := b.jsonbExtractKey(ex.Path, false); ok {
			return b.lowerJSONBTextLike(ex, phys, key)
		}
	} else if phys, key, ok := b.matchJSONBTextExtractScalar(ex.ScalarLeft); ok {
		return b.lowerJSONBTextLike(ex, phys, key)
	}
	path := ex.Path
	insensitive := ex.Insensitive
	lowerOnly := false
	if path == nil && ex.ScalarLeft != nil {
		lp, okL := unwrapLowerCol(ex.ScalarLeft)
		if !okL {
			return -1, false
		}
		path = lp
		lowerOnly = !insensitive
		insensitive = true
	}
	phys, ok := b.bytesColPhys(path)
	if !ok {
		return -1, false
	}
	colSlot, ok := b.bindStrCol(phys)
	if !ok {
		return -1, false
	}
	tgtSlot, likeKind, ok := b.bindStrOperand(&ex.Value, true, insensitive, lowerOnly)
	if !ok {
		return -1, false
	}
	if insensitive {
		b.strTgts[tgtSlot].ciColMask |= uint8(1) << colSlot
	}
	sop := strOpForLike(likeKind, insensitive)
	idx, ok := b.push(exprjit.StrView16Cmp(colSlot, sop, int(tgtSlot)))
	return b.negateIf(idx, ok, ex.Negated)
}

func (b *durableWhereBuilder) lowerLowerStrCompare(ex *sqlast.Expr) (int32, bool) {
	if ex.Op != sqlast.OpEq && ex.Op != sqlast.OpNe {
		return -1, false
	}
	lp, okL := unwrapLowerCol(ex.ScalarLeft)
	if !okL || ex.ScalarRight == nil || ex.ScalarRight.Kind != sqlast.ScalarLiteral {
		return -1, false
	}
	phys, ok := b.bytesColPhys(lp)
	if !ok {
		return -1, false
	}
	idx, ok := b.lowerStrEq(phys, &ex.ScalarRight.Value, true, true)
	return b.negateIf(idx, ok, (ex.Op == sqlast.OpNe) != ex.Negated)
}

func bindDurableStrViews(
	cc *directColumnarCache,
	strCols []int,
	strTgts []durableStrTargetBind,
	args []any,
	in *exprjit.EvalInput,
	buf *[exprjit.MaxStrViewCols][]byte,
) bool {
	return bindDurableStrViewsWithJSONB(cc, strCols, strTgts, nil, args, in, buf)
}

func bindDurableStrViewsWithJSONB(
	cc *directColumnarCache,
	strCols []int,
	strTgts []durableStrTargetBind,
	bounds []durableBoundNode,
	args []any,
	in *exprjit.EvalInput,
	buf *[exprjit.MaxStrViewCols][]byte,
) bool {
	if len(strCols) == 0 {
		return true
	}
	var asciiFlags [exprjit.MaxStrViewCols]bool
	for i, pos := range strCols {
		col := cc.cols[pos]
		if views, arena, nulls, allASCII, isJSONB, okJ := bindJSONBStrViewCol(cc, pos, bounds, i); isJSONB {
			if !okJ {
				return false
			}
			in.StrViewCols[i] = views
			in.StrViewArenas[i] = arena
			in.StrViewNulls[i] = nulls
			asciiFlags[i] = allASCII
			continue
		}
		if !col.ensureStrViews(cc.rows) {
			return false
		}
		in.StrViewCols[i] = col.strViews[:cc.rows]
		in.StrViewArenas[i] = col.strArena.Bytes()
		if col.hasNulls {
			in.StrViewNulls[i] = col.nulls
		}
		asciiFlags[i] = col.allASCII
	}
	for _, tb := range strTgts {
		if tb.ciColMask != 0 {
			for c := range len(strCols) {
				if tb.ciColMask&(uint8(1)<<uint(c)) != 0 && !asciiFlags[c] {
					return false
				}
			}
		}
		if tb.argIdx < 0 {
			in.StrViewTargets[tb.slot] = tb.lit
			continue
		}
		if tb.argIdx >= len(args) {
			return false
		}
		val, ok := coerceDurableStringArg(args[tb.argIdx], buf[tb.slot])
		buf[tb.slot] = val
		if !ok {
			return false
		}
		if tb.isLikeParam {
			start, end, kind := parseLikePatternSpan(val)
			if kind != dLikePrefix && kind != dLikeAny {
				return false
			}
			val = val[start:end]
		}
		if tb.insensitive && !isASCIIBytes(val) {
			return false
		}
		if tb.lowerOnly && hasASCIIUpperBytes(val) {
			return false
		}
		in.StrViewTargets[tb.slot] = val
	}
	return true
}

func (b *durableWhereBuilder) lowerStrIn(path *sqlast.PathExpr, phys int, list []sqlast.Operand, negated bool) (int32, bool) {
	for i := range list {
		if list[i].Kind != sqlast.OperandString {
			return -1, false
		}
	}
	if len(list) <= exprjit.MaxStrViewCols && len(b.strTgts)+len(list) <= exprjit.MaxStrViewCols {
		colSlot, ok := b.bindStrCol(phys)
		if !ok {
			return -1, false
		}
		acc := int32(-1)
		for i := range list {
			tgtSlot, okT := b.bindStrLit([]byte(list[i].Text))
			if !okT {
				return -1, false
			}
			cmp, okC := b.push(exprjit.StrView16Cmp(colSlot, exprjit.StrOpEq, int(tgtSlot)))
			if !okC {
				return -1, false
			}
			if acc < 0 {
				acc = cmp
			} else if acc, ok = b.push(exprjit.Binary(exprjit.OpOr, acc, cmp)); !ok {
				return -1, false
			}
		}
		return b.negateIf(acc, true, negated)
	}
	if !b.allowInSets {
		return -1, false
	}
	if b.ext == nil {
		if len(b.bitsets)+b.topBitsetSlotsUsed() >= exprjit.MaxBitsets {
			return -1, false
		}
		lhs, _, typ, ok := b.groupColNode(path)
		if !ok || typ != columnbatch.TypeBytes {
			return -1, false
		}
		litSet := make(map[string]struct{}, len(list))
		for i := range list {
			litSet[list[i].Text] = struct{}{}
		}
		slot := uint8(len(b.bitsets))
		b.bitsets = append(b.bitsets, durableBitsetBind{
			slot:   slot,
			colPos: phys,
			litSet: litSet,
		})
		idx, ok := b.push(exprjit.BitsetSlot(slot, lhs))
		return b.negateIf(idx, ok, negated)
	}
	if len(b.ext.strProbes) >= exprjit.MaxStrProbeTables {
		return -1, false
	}
	colSlot, ok := b.bindStrCol(phys)
	if !ok {
		return -1, false
	}
	lits := make([][]byte, len(list))
	for i := range list {
		lits[i] = []byte(list[i].Text)
	}
	slot := uint8(len(b.ext.strProbes))
	b.ext.strProbes = append(b.ext.strProbes, durableStrProbeSet{
		slot:   slot,
		argIdx: -1,
		tbl:    exprjit.BuildStrProbeTable(lits),
	})
	b.ext.usesStrView = true
	idx, ok := b.push(exprjit.StrViewHashProbe(colSlot, int(slot)))
	return b.negateIf(idx, ok, negated)
}
