package driver

import (
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibejson/x/byteview"
)

func isASCIIBytes(s []byte) bool {
	var acc byte
	for _, ch := range s {
		acc |= ch
	}
	return acc < 0x80
}

func isASCIIString(s string) bool {
	var acc byte
	for i := range len(s) {
		acc |= s[i]
	}
	return acc < 0x80
}

func hasASCIIUpperBytes(s []byte) bool {
	for _, ch := range s {
		if ch >= 'A' && ch <= 'Z' {
			return true
		}
	}
	return false
}

type memoryLikeKind uint8

const (
	memLikeInvalid memoryLikeKind = iota
	memLikeAny
	memLikeExact
	memLikePrefix
	memLikeContains
)

// parseLikePatternSpan classifies escape-free, '_'-free LIKE/ILIKE patterns
// into exact, prefix ('pre%'), contains ('%sub%'), or wildcard-all ('%').
// Returns the byte span [start:end] of the literal needle within pat.
// Suffix-only ('%suf') and multi-wildcard ('a%b', '%a%b%') patterns return invalid.
func parseLikePatternSpan(pat string) (start, end int, kind memoryLikeKind) {
	for i := range len(pat) {
		if pat[i] == '\\' || pat[i] == '_' {
			return 0, 0, memLikeInvalid
		}
	}
	leadEnd := 0
	for leadEnd < len(pat) && pat[leadEnd] == '%' {
		leadEnd++
	}
	if leadEnd == len(pat) {
		if len(pat) == 0 {
			return 0, 0, memLikeExact
		}
		return 0, 0, memLikeAny
	}
	trailStart := len(pat)
	for trailStart > leadEnd && pat[trailStart-1] == '%' {
		trailStart--
	}
	for i := leadEnd; i < trailStart; i++ {
		if pat[i] == '%' {
			return 0, 0, memLikeInvalid
		}
	}
	hasLead := leadEnd > 0
	hasTrail := trailStart < len(pat)
	switch {
	case hasLead && hasTrail:
		return leadEnd, trailStart, memLikeContains
	case hasTrail:
		return leadEnd, trailStart, memLikePrefix
	case !hasLead:
		return leadEnd, trailStart, memLikeExact
	default:
		return 0, 0, memLikeInvalid
	}
}

func (b *memoryExprBuilder) bindStrTgt(lit string, argIdx int, likeMode uint8) (uint8, bool) {
	for i := range b.nStrTgts {
		tb := &b.strTgts[i]
		if tb.argIdx == argIdx && tb.likeMode == likeMode && (argIdx >= 0 || tb.lit == lit) {
			return tb.slot, true
		}
	}
	if b.nStrTgts >= exprjit.MaxStrViewCols {
		return 0, false
	}
	sl := uint8(b.nStrTgts)
	b.strTgts[sl] = memoryStrTgtBind{argIdx: argIdx, slot: sl, likeMode: likeMode, lit: lit}
	b.nStrTgts++
	return sl, true
}

func (b *memoryExprBuilder) populateProbeTables(ms *memoryF64Scratch, in *exprjit.EvalInput) bool {
	for i := range b.nProbes {
		pb := &b.probes[i]
		keys := ms.tmpKeys[:0]
		for j := range pb.list {
			if pb.list[j].Kind == sqlast.OperandNull {
				continue
			}
			v, ok := columnInt(&pb.list[j], b.args)
			if !ok {
				return false
			}
			keys = append(keys, v)
		}
		ms.tmpKeys = keys
		ps := &ms.probes[pb.slot]
		if !ps.build(keys) {
			return false
		}
		in.ProbeSlotKeys[pb.slot] = ps.keys
		in.ProbeSlotOccupied[pb.slot] = ps.occ
	}
	return true
}

func (b *memoryExprBuilder) populateStrKeys(ms *memoryF64Scratch, in *exprjit.EvalInput) bool {
	if b.usesStrCol {
		if b.d.keys == nil {
			return false
		}
		ms.strViews = growSlice(ms.strViews, b.count)
		ms.strArena.Reset()
		var keyBuf [maxPageKeyBytes]byte
		for r := range b.count {
			key := b.d.keys.appendKey(keyBuf[:0], r)
			if b.usesStrCI && !isASCIIBytes(key) {
				return false
			}
			ms.strViews[r] = ms.strArena.Append(key)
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
			if b.usesStrCI && !isASCIIBytes(val) {
				return false
			}
			switch tb.likeMode {
			case strTgtLikePrefix, strTgtLowerPrefix:
				pfx, isExact, okP := parsePurePrefixLikeBytes(val)
				if !okP || isExact {
					return false
				}
				if tb.likeMode == strTgtLowerPrefix && hasASCIIUpperBytes(pfx) {
					return false
				}
				val = pfx
			case strTgtLowerExact:
				if hasASCIIUpperBytes(val) {
					return false
				}
			}
			in.StrViewTargets[tb.slot] = val
		}
	}
	if b.nStrProbes > 0 {
		for i := range b.nStrProbes {
			sp := &b.strProbes[i]
			strs := ms.tmpStrs[:0]
			for j := range sp.list {
				if sp.list[j].Kind == sqlast.OperandNull {
					continue
				}
				s, ok := columnText(&sp.list[j], b.args)
				if !ok {
					return false
				}
				strs = append(strs, s)
			}
			ms.tmpStrs = strs
			if len(strs) == 0 {
				return false
			}
			exprjit.BuildStrProbeTableStringsInto(&ms.strProbes[sp.slot], strs)
			in.StrProbeTables[sp.slot] = ms.strProbes[sp.slot]
		}
	}
	if b.nProbes > 0 {
		return b.populateProbeTables(ms, in)
	}
	return true
}

func strViewLikeOp(kind memoryLikeKind, insensitive bool) (exprjit.StrView16Op, bool) {
	switch kind {
	case memLikeExact:
		if insensitive {
			return exprjit.StrOpIEq, true
		}
		return exprjit.StrOpEq, true
	case memLikePrefix:
		if insensitive {
			return exprjit.StrOpIPrefix, true
		}
		return exprjit.StrOpPrefix, true
	case memLikeContains:
		if insensitive {
			return exprjit.StrOpIContains, true
		}
		return exprjit.StrOpContains, true
	default:
		return exprjit.StrOpNone, false
	}
}

func (b *memoryExprBuilder) emitStrKeyCmp(sop exprjit.StrView16Op, lit string, argIdx int, likeMode uint8, ci, negated bool) (int32, bool) {
	tgtSlot, ok := b.bindStrTgt(lit, argIdx, likeMode)
	if !ok {
		return -1, false
	}
	b.usesStrKeys = true
	b.usesStrCol = true
	if ci {
		b.usesStrCI = true
	}
	idx, ok := b.push(exprjit.StrView16Cmp(0, sop, int(tgtSlot)))
	return b.negateIf(idx, ok, negated)
}

func (b *memoryExprBuilder) lowerTextKeyPred(ex *sqlast.Expr, isLike bool) (int32, bool) {
	if ex.RightPath != nil {
		return -1, false
	}
	ci := isLike && ex.Insensitive
	if !isLike {
		sop, okOp := exprStrCompareOp(ex.Op)
		if !okOp {
			return -1, false
		}
		if ex.Value.Kind == sqlast.OperandString {
			return b.emitStrKeyCmp(sop, ex.Value.Text, -1, strTgtExact, false, ex.Negated)
		}
		if ex.Value.Kind == sqlast.OperandParam && ex.Value.Ordinal >= 0 && ex.Value.Ordinal < len(b.args) {
			return b.emitStrKeyCmp(sop, "", ex.Value.Ordinal, strTgtExact, false, ex.Negated)
		}
		return -1, false
	}
	if ex.Value.Kind == sqlast.OperandString {
		if ci && !isASCIIString(ex.Value.Text) {
			return -1, false
		}
		start, end, kind := parseLikePatternSpan(ex.Value.Text)
		if kind == memLikeInvalid {
			return -1, false
		}
		if kind == memLikeAny {
			return b.boolConst(!ex.Negated)
		}
		sop, ok := strViewLikeOp(kind, ci)
		if !ok {
			return -1, false
		}
		return b.emitStrKeyCmp(sop, ex.Value.Text[start:end], -1, strTgtExact, ci, ex.Negated)
	}
	if ex.Value.Kind == sqlast.OperandParam && ex.Value.Ordinal >= 0 && ex.Value.Ordinal < len(b.args) {
		sop := exprjit.StrOpPrefix
		if ci {
			sop = exprjit.StrOpIPrefix
		}
		return b.emitStrKeyCmp(sop, "", ex.Value.Ordinal, strTgtLikePrefix, ci, ex.Negated)
	}
	return -1, false
}

func unwrapLowerCol(se *sqlast.ScalarExpr) (*sqlast.PathExpr, bool) {
	if se == nil || se.Kind != sqlast.ScalarFunc || !strings.EqualFold(se.Value.Text, "lower") || len(se.Whens) != 1 {
		return nil, false
	}
	arg := se.Whens[0].Result
	if arg == nil || arg.Kind != sqlast.ScalarPath || arg.Path == nil {
		return nil, false
	}
	return arg.Path, true
}

func (b *memoryExprBuilder) lowerLowerTextPred(path *sqlast.PathExpr, val *sqlast.Operand, isLike, negated bool) (int32, bool) {
	slot := b.d.colSlot(path)
	if slot < 0 {
		return -1, false
	}
	if slot == b.d.primary && b.d.keys != nil {
		if val.Kind == sqlast.OperandString {
			raw := byteview.Bytes(val.Text)
			if !isASCIIBytes(raw) {
				return -1, false
			}
			if !isLike {
				if hasASCIIUpperBytes(raw) {
					return b.boolConst(negated)
				}
				return b.emitStrKeyCmp(exprjit.StrOpIEq, val.Text, -1, strTgtExact, true, negated)
			}
			start, end, kind := parseLikePatternSpan(val.Text)
			if kind == memLikeInvalid {
				return -1, false
			}
			if kind == memLikeAny {
				return b.boolConst(!negated)
			}
			needle := val.Text[start:end]
			if hasASCIIUpperBytes(byteview.Bytes(needle)) {
				return b.boolConst(negated)
			}
			sop, ok := strViewLikeOp(kind, true)
			if !ok {
				return -1, false
			}
			return b.emitStrKeyCmp(sop, needle, -1, strTgtExact, true, negated)
		}
		if val.Kind == sqlast.OperandParam && val.Ordinal >= 0 && val.Ordinal < len(b.args) {
			if isLike {
				return b.emitStrKeyCmp(exprjit.StrOpIPrefix, "", val.Ordinal, strTgtLowerPrefix, true, negated)
			}
			return b.emitStrKeyCmp(exprjit.StrOpIEq, "", val.Ordinal, strTgtLowerExact, true, negated)
		}
		return -1, false
	}
	if !b.d.isCodeCol(slot) || b.d.fields[slot].text == nil {
		return -1, false
	}
	pat, ok := columnText(val, b.args)
	if !ok || !isASCIIString(pat) {
		return -1, false
	}
	dict := b.d.fields[slot].text
	for code := range len(dict.values) {
		txt, _ := dict.values[code].Text()
		if !isASCIIString(txt) {
			return -1, false
		}
	}
	if hasASCIIUpperBytes(byteview.Bytes(pat)) {
		return b.boolConst(negated)
	}
	if isLike {
		idx, ok := b.emitDictMask(slot, func(txt string) bool { return query.MatchLike(pat, txt, true) })
		return b.negateIf(idx, ok, negated)
	}
	idx, ok := b.emitDictMask(slot, func(txt string) bool { return strings.EqualFold(txt, pat) })
	return b.negateIf(idx, ok, negated)
}

func (b *memoryExprBuilder) lowerLowerComparePred(ex *sqlast.Expr) (int32, bool, bool) {
	if ex.Op != sqlast.OpEq && ex.Op != sqlast.OpNe {
		return -1, false, false
	}
	path, isLeft := unwrapLowerCol(ex.ScalarLeft)
	var val *sqlast.Operand
	if isLeft && ex.ScalarRight != nil && ex.ScalarRight.Kind == sqlast.ScalarLiteral {
		val = &ex.ScalarRight.Value
	} else if rPath, isRight := unwrapLowerCol(ex.ScalarRight); isRight && ex.ScalarLeft != nil && ex.ScalarLeft.Kind == sqlast.ScalarLiteral {
		path = rPath
		val = &ex.ScalarLeft.Value
	} else {
		return -1, false, false
	}
	negated := ex.Negated != (ex.Op == sqlast.OpNe)
	idx, ok := b.lowerLowerTextPred(path, val, false, negated)
	return idx, ok, true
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

func (b *memoryExprBuilder) lowerInStrKey(ex *sqlast.Expr) (int32, bool) {
	hasNull := false
	nNonNull := 0
	for i := range ex.List {
		op := &ex.List[i]
		if op.Kind == sqlast.OperandNull {
			if ex.Negated {
				return -1, false
			}
			hasNull = true
			continue
		}
		if op.Kind != sqlast.OperandString && (op.Kind != sqlast.OperandParam || op.Ordinal < 0 || op.Ordinal >= len(b.args)) {
			return -1, false
		}
		nNonNull++
	}
	if nNonNull == 0 {
		if hasNull {
			return b.nullBool()
		}
		return b.boolConst(ex.Negated)
	}
	if (nNonNull > exprjit.MaxStrViewCols || b.nStrTgts+nNonNull > exprjit.MaxStrViewCols) && b.nStrProbes < exprjit.MaxStrProbeTables {
		slot := uint8(b.nStrProbes)
		b.strProbes[slot] = memoryStrProbeBind{list: ex.List, slot: slot}
		b.nStrProbes++
		b.usesStrKeys = true
		b.usesStrCol = true
		hit, ok := b.push(exprjit.StrViewHashProbe(0, int(slot)))
		if hasNull {
			return b.wrapInWithNull(hit, true, ok)
		}
		return b.negateIf(hit, ok, ex.Negated)
	}
	acc := int32(-1)
	for i := range ex.List {
		if ex.List[i].Kind == sqlast.OperandNull {
			continue
		}
		var idx int32
		var ok bool
		if ex.List[i].Kind == sqlast.OperandString {
			idx, ok = b.emitStrKeyCmp(exprjit.StrOpEq, ex.List[i].Text, -1, strTgtExact, false, false)
		} else {
			idx, ok = b.emitStrKeyCmp(exprjit.StrOpEq, "", ex.List[i].Ordinal, strTgtExact, false, false)
		}
		if !ok {
			return -1, false
		}
		if acc, ok = b.chainOp(exprjit.OpOr, acc, idx); !ok {
			return -1, false
		}
	}
	if hasNull {
		return b.wrapInWithNull(acc, true, true)
	}
	return b.negateIf(acc, true, ex.Negated)
}

func (b *memoryExprBuilder) lowerInDict(ex *sqlast.Expr, slot int) (int32, bool) {
	dict := b.d.fields[slot].text
	var mask [4]uint64
	hasNull := false
	nonNullCount := 0
	for i := range ex.List {
		if ex.List[i].Kind == sqlast.OperandNull {
			if ex.Negated {
				return -1, false
			}
			hasNull = true
			continue
		}
		s, ok := columnText(&ex.List[i], b.args)
		if !ok {
			return -1, false
		}
		nonNullCount++
		if code, found := dict.codes.GetString(s); found {
			mask[code>>6] |= 1 << uint(code&63)
		}
	}
	if nonNullCount == 0 && hasNull {
		return b.nullBool()
	}
	lhs, ok := b.colNode(slot, true)
	if !ok {
		return -1, false
	}
	idx, ok := b.emitCodeSet(lhs, mask, len(dict.values))
	if hasNull {
		return b.wrapInWithNull(idx, true, ok)
	}
	return b.negateIf(idx, ok, ex.Negated)
}

func (b *memoryExprBuilder) lowerInInt(ex *sqlast.Expr, slot int) (int32, bool) {
	var valsBuf [8]int64
	vals := valsBuf[:0]
	var minV, maxV int64
	hasNull := false
	nNonNull := 0
	for i := range ex.List {
		if ex.List[i].Kind == sqlast.OperandNull {
			if ex.Negated {
				return -1, false
			}
			hasNull = true
			continue
		}
		v, ok := columnInt(&ex.List[i], b.args)
		if !ok {
			return -1, false
		}
		if nNonNull == 0 {
			minV, maxV = v, v
		} else {
			minV, maxV = min(minV, v), max(maxV, v)
		}
		nNonNull++
		if len(vals) < len(valsBuf) {
			vals = append(vals, v)
		}
	}
	if nNonNull == 0 {
		if hasNull {
			return b.nullBool()
		}
		return b.boolConst(ex.Negated)
	}
	lhs, ok := b.colNode(slot, false)
	if !ok {
		return -1, false
	}
	if uint64(maxV)-uint64(minV) < 64 {
		var mask uint64
		for i := range ex.List {
			if ex.List[i].Kind == sqlast.OperandNull {
				continue
			}
			v, _ := columnInt(&ex.List[i], b.args)
			mask |= 1 << (uint64(v) - uint64(minV))
		}
		idx, ok := b.push(exprjit.InBitset64(lhs, minV, mask))
		if hasNull {
			return b.wrapInWithNull(idx, true, ok)
		}
		return b.negateIf(idx, ok, ex.Negated)
	}
	if nNonNull <= len(valsBuf) {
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
		if hasNull {
			return b.wrapInWithNull(acc, true, true)
		}
		return b.negateIf(acc, true, ex.Negated)
	}
	if b.nProbes >= exprjit.MaxProbeTables {
		return -1, false
	}
	ps := uint8(b.nProbes)
	b.probes[ps] = memoryProbeBind{list: ex.List, slot: ps}
	b.nProbes++
	b.usesStrKeys = true
	hit, ok := b.push(exprjit.HashProbeSlotExists(ps, lhs))
	if hasNull {
		return b.wrapInWithNull(hit, true, ok)
	}
	return b.negateIf(hit, ok, ex.Negated)
}

func (b *memoryExprBuilder) lowerIn(ex *sqlast.Expr) (int32, bool) {
	slot := b.d.colSlot(ex.Path)
	if len(ex.List) == 0 {
		idx, ok := b.boolConst(false)
		return b.negateIf(idx, ok, ex.Negated)
	}
	if slot == b.d.primary && b.d.keys != nil {
		return b.lowerInStrKey(ex)
	}
	if !b.d.isCodeCol(slot) {
		return -1, false
	}
	if b.d.fields[slot].text != nil {
		return b.lowerInDict(ex, slot)
	}
	return b.lowerInInt(ex, slot)
}

func (b *memoryExprBuilder) lowerScalarComparePred(ex *sqlast.Expr) (int32, bool) {
	if idx, ok, matched := b.lowerLowerComparePred(ex); matched {
		return idx, ok
	}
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
	if lhs.isNull || rhs.isNull {
		return b.nullBool()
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
}

func (b *memoryExprBuilder) lowerScalarIsNullPred(ex *sqlast.Expr) (int32, bool) {
	if ex.ScalarLeft == nil {
		return -1, false
	}
	if ex.ScalarLeft.Kind == sqlast.ScalarPath {
		if b.d.colSlot(ex.ScalarLeft.Path) < 0 {
			return -1, false
		}
		return b.boolConst(ex.Negated)
	}
	ev, ok := b.lowerScalarVal(ex.ScalarLeft, false)
	if !ok {
		return -1, false
	}
	op := exprjit.OpIsNull
	if ex.Negated {
		op = exprjit.OpIsNotNull
	}
	if ev.isFloat {
		op = exprjit.OpF64IsNull
		if ex.Negated {
			op = exprjit.OpF64IsNotNull
		}
	}
	return b.push(exprjit.Unary(op, ev.node))
}

func (b *memoryExprBuilder) lowerLikePred(ex *sqlast.Expr) (int32, bool) {
	if ex.ScalarLeft != nil {
		path, ok := unwrapLowerCol(ex.ScalarLeft)
		if !ok {
			return -1, false
		}
		return b.lowerLowerTextPred(path, &ex.Value, true, ex.Negated)
	}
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
}

func (b *memoryExprBuilder) lowerBetweenPred(ex *sqlast.Expr) (int32, bool) {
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
}

func (b *memoryExprBuilder) lowerPred(ex *sqlast.Expr) (int32, bool) {
	if ex == nil || ex.Subquery != nil {
		return -1, false
	}
	switch ex.Kind {
	case sqlast.ExprCompare:
		return b.lowerCompare(ex)
	case sqlast.ExprConstant:
		if ex.Value.Kind == sqlast.OperandBool {
			return b.boolConst(ex.Value.Bool != ex.Negated)
		}
		if ex.Value.Kind == sqlast.OperandNull {
			return b.nullBool()
		}
		return -1, false
	case sqlast.ExprScalarCompare:
		return b.lowerScalarComparePred(ex)
	case sqlast.ExprScalarIsNull:
		return b.lowerScalarIsNullPred(ex)
	case sqlast.ExprScalarTruth:
		if ex.ScalarLeft == nil || ex.ScalarLeft.Kind != sqlast.ScalarBinary || !ex.ScalarLeft.Op.NullSafeComparison() {
			return -1, false
		}
		ev, ok := b.lowerScalarVal(ex.ScalarLeft, false)
		return b.negateIf(ev.node, ok, ex.Negated)
	case sqlast.ExprIsNull:
		if b.d.colSlot(ex.Path) < 0 {
			return -1, false
		}
		// memoryColumns stores strictly non-null columns and primary keys.
		return b.boolConst(ex.Negated)
	case sqlast.ExprIn:
		return b.lowerIn(ex)
	case sqlast.ExprLike:
		return b.lowerLikePred(ex)
	case sqlast.ExprBetween:
		return b.lowerBetweenPred(ex)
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
