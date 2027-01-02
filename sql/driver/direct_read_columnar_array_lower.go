package driver

import (
	"strconv"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/store/durable"
	exprjit "github.com/thesyncim/vibeexpr"
)

func (b *durableWhereBuilder) arrayColPhys(path *sqlast.PathExpr, ext *durableScanWhereExt) (int, arrayElemKind, bool) {
	if ext == nil || len(ext.arrayKinds) == 0 || path == nil {
		return -1, arrElemNone, false
	}
	name, ok := directColumn(path)
	if !ok {
		return -1, arrElemNone, false
	}
	phys := b.cSchema.IndexOf(name)
	if phys < 0 || phys >= len(ext.arrayKinds) || ext.arrayKinds[phys] == arrElemNone {
		return -1, arrElemNone, false
	}
	return phys, ext.arrayKinds[phys], true
}

func (b *durableWhereBuilder) allocVirtualArraySlot(ext *durableScanWhereExt) (uint8, bool) {
	if len(b.exprPhys) >= exprjit.MaxCols {
		return 0, false
	}
	idx := len(b.exprPhys)
	for len(b.exprKinds) < idx {
		b.exprKinds = append(b.exprKinds, dColDefault)
	}
	b.exprPhys = append(b.exprPhys, -1)
	b.exprKinds = append(b.exprKinds, dColDefault)
	ext.arraySlots = append(ext.arraySlots, idx)
	return uint8(idx), true
}

func (ext *durableScanWhereExt) getOrBuildSidecar(colPhys int, ek arrayElemKind) *arrayColSidecar {
	if ext.table == nil {
		return nil
	}
	var snap durable.Snapshot
	if err := ext.table.SnapshotInto(&snap); err != nil {
		return nil
	}
	gen := snap.Generation()
	rows := int(snap.Len())
	snap.Close()
	if rows > directColumnarMaxCachedRows {
		return nil
	}
	return buildArraySidecar(ext.table, colPhys, ek, gen, rows)
}

func encodeArrayFuncLitToJSON(sc *sqlast.ScalarExpr) (jsonLit string, ok bool) {
	if sc == nil || sc.Kind != sqlast.ScalarFunc || sc.Value.Kind != sqlast.OperandString ||
		sc.Value.Type != sqlast.SQLTypeArray || sc.Value.Text != "jsonb_build_array" {
		return "", false
	}
	if len(sc.Whens) == 0 {
		return "[]", true
	}
	buf := make([]byte, 0, len(sc.Whens)*16+2)
	buf = append(buf, '[')
	for i := range sc.Whens {
		if i > 0 {
			buf = append(buf, ',')
		}
		var okEl bool
		buf, okEl = appendArrayLitElemJSON(buf, sc.Whens[i].Result)
		if !okEl {
			return "", false
		}
	}
	buf = append(buf, ']')
	return string(buf), true
}

func appendArrayLitElemJSON(dst []byte, el *sqlast.ScalarExpr) ([]byte, bool) {
	if el == nil || el.Kind == sqlast.ScalarNull {
		return nil, false
	}
	// Unwrap type-preserving literal casts such as 'core'::text, 'uuid'::uuid, or 1::int.
	if el.Kind == sqlast.ScalarCast && el.Left != nil && el.Left.Kind == sqlast.ScalarLiteral {
		lit := el.Left
		switch el.Cast {
		case sqlast.ScalarCastText, sqlast.ScalarCastJSON:
			if lit.Value.Kind == sqlast.OperandString {
				el = lit
			} else {
				return nil, false
			}
		case sqlast.ScalarCastNumeric:
			if lit.Value.Kind == sqlast.OperandNumber {
				el = lit
			} else {
				return nil, false
			}
		case sqlast.ScalarCastBoolean:
			if lit.Value.Kind == sqlast.OperandBool {
				el = lit
			} else {
				return nil, false
			}
		default:
			return nil, false
		}
	}
	switch el.Kind {
	case sqlast.ScalarLiteral:
		switch el.Value.Kind {
		case sqlast.OperandNull:
			return nil, false
		case sqlast.OperandString:
			return appendDriverJSONString(dst, el.Value.Text), true
		case sqlast.OperandNumber:
			if !isValidArrayJSONNumber(el.Value.Text) {
				return nil, false
			}
			return append(dst, el.Value.Text...), true
		case sqlast.OperandBool:
			if el.Value.Bool {
				return append(dst, "true"...), true
			}
			return append(dst, "false"...), true
		default:
			return nil, false
		}
	case sqlast.ScalarUnary:
		if el.Left == nil || el.Left.Kind != sqlast.ScalarLiteral || el.Left.Value.Kind != sqlast.OperandNumber {
			return nil, false
		}
		num := el.Left.Value.Text
		if !isValidArrayJSONNumber(num) {
			return nil, false
		}
		if el.Op == sqlast.ScalarNegative {
			if len(num) > 0 && num[0] == '-' {
				return append(dst, num[1:]...), true
			}
			dst = append(dst, '-')
			return append(dst, num...), true
		}
		if el.Op == sqlast.ScalarPositive {
			return append(dst, num...), true
		}
		return nil, false
	default:
		return nil, false
	}
}

func isValidArrayJSONNumber(s string) bool {
	if s == "" {
		return false
	}
	i := 0
	if s[i] == '-' {
		i++
		if i >= len(s) {
			return false
		}
	}
	for ; i < len(s); i++ {
		c := s[i]
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}

func matchArrayOperand(sc *sqlast.ScalarExpr) (argIdx int, lit string, isParam, ok bool) {
	for sc != nil && sc.Kind == sqlast.ScalarCast &&
		(sc.Cast == sqlast.ScalarCastJSON || sc.Cast == sqlast.ScalarCastArray) {
		sc = sc.Left
	}
	if sc == nil {
		return -1, "", false, false
	}
	if sc.Kind == sqlast.ScalarLiteral {
		switch sc.Value.Kind {
		case sqlast.OperandParam:
			return sc.Value.Ordinal, "", true, true
		case sqlast.OperandString, sqlast.OperandJSON:
			return -1, sc.Value.Text, false, true
		}
		return -1, "", false, false
	}
	if jLit, okArr := encodeArrayFuncLitToJSON(sc); okArr {
		return -1, jLit, false, true
	}
	return -1, "", false, false
}

func emitArrayPredNodes(b *durableWhereBuilder, ext *durableScanWhereExt, bind *durableArrayBind, sidecar *arrayColSidecar) (int32, bool) {
	exprSlot, ok := b.allocVirtualArraySlot(ext)
	if !ok {
		return -1, false
	}
	bind.exprSlot = exprSlot
	bind.maskMode = sidecar.maskMode
	bind.sidecar = sidecar
	var node int32
	if sidecar.maskMode {
		node, ok = emitArrayMaskNode(b, bind, exprSlot)
	} else {
		node, ok = emitArrayBitmapNode(b, ext, bind, exprSlot)
	}
	if !ok {
		return -1, false
	}
	if (bind.op == arrPredAnyEq || bind.op == arrPredAllNe) && sidecar.hasNullElem != nil {
		node, ok = emitArrayNullElemOrNode(b, ext, bind, node)
		if !ok {
			return -1, false
		}
	}
	if bind.op == arrPredAllNe {
		node, ok = b.push(exprjit.Unary(exprjit.OpNot, node))
		if !ok {
			return -1, false
		}
	}
	ext.arrays = append(ext.arrays, *bind)
	return node, true
}

func emitArrayMaskNode(b *durableWhereBuilder, bind *durableArrayBind, exprSlot uint8) (int32, bool) {
	if b.nParam >= exprjit.MaxParams {
		return -1, false
	}
	pSlot := b.nParam
	b.nParam++
	bind.paramSlot = pSlot
	colN, okC := b.push(exprjit.ColRef(exprSlot))
	pN, okP := b.push(exprjit.ParamI64(int(pSlot)))
	if !okC || !okP {
		return -1, false
	}
	andN, okA := b.push(exprjit.Binary(exprjit.OpBitAnd, colN, pN))
	if !okA {
		return -1, false
	}
	if bind.op == arrPredContains {
		if b.nParam >= exprjit.MaxParams {
			return -1, false
		}
		eSlot := b.nParam
		b.nParam++
		bind.expectSlot = eSlot
		eN, okE := b.push(exprjit.ParamI64(int(eSlot)))
		if !okE {
			return -1, false
		}
		return b.push(exprjit.Binary(exprjit.OpEq, andN, eN))
	}
	c0, ok0 := b.push(exprjit.ConstI64(0))
	if !ok0 {
		return -1, false
	}
	return b.push(exprjit.Binary(exprjit.OpNe, andN, c0))
}

func emitArrayBitmapNode(b *durableWhereBuilder, ext *durableScanWhereExt, bind *durableArrayBind, exprSlot uint8) (int32, bool) {
	bsSlot, okS := b.allocTopBitsetSlot()
	if !okS {
		return -1, false
	}
	ext.nextBitset++
	bind.bitsetSlot = bsSlot
	rowN, okR := b.push(exprjit.ColRef(exprSlot))
	if !okR {
		return -1, false
	}
	return b.push(exprjit.BitsetSlot(bsSlot, rowN))
}

func emitArrayNullElemOrNode(b *durableWhereBuilder, ext *durableScanWhereExt, bind *durableArrayBind, node int32) (int32, bool) {
	nullSlot, okN := b.allocVirtualArraySlot(ext)
	if !okN {
		return -1, false
	}
	bind.hasNullSlot = true
	bind.nullElemSlot = nullSlot
	nCol, okNC := b.push(exprjit.ColRef(nullSlot))
	c1, ok1 := b.push(exprjit.ConstI64(1))
	if !okNC || !ok1 {
		return -1, false
	}
	nullBool, okNB := b.push(exprjit.Binary(exprjit.OpEq, nCol, c1))
	if !okNB {
		return -1, false
	}
	return b.push(exprjit.Binary(exprjit.OpOr, node, nullBool))
}

func lowerArrayOverlaps(b *durableWhereBuilder, ext *durableScanWhereExt, ex *sqlast.Expr) (int32, bool) {
	se := ex.ScalarLeft
	if se == nil || se.Kind != sqlast.ScalarBinary || se.Op != sqlast.ScalarOverlaps ||
		se.Left == nil || se.Right == nil {
		return -1, false
	}
	var colSc, otherSc *sqlast.ScalarExpr
	var phys int
	var ek arrayElemKind
	var ok bool
	if se.Left.Kind == sqlast.ScalarPath {
		if phys, ek, ok = b.arrayColPhys(se.Left.Path, ext); ok {
			colSc, otherSc = se.Left, se.Right
		}
	}
	if colSc == nil && se.Right.Kind == sqlast.ScalarPath {
		if phys, ek, ok = b.arrayColPhys(se.Right.Path, ext); ok {
			colSc, otherSc = se.Right, se.Left
		}
	}
	if colSc == nil {
		return -1, false
	}
	argOrd, lit, isParam, okR := matchArrayOperand(otherSc)
	if !okR {
		return -1, false
	}
	argIdx := -1
	if isParam {
		if argIdx, ok = resolveDirectParamIdx(b.s, argOrd); !ok {
			return -1, false
		}
	}
	sidecar := ext.getOrBuildSidecar(phys, ek)
	if sidecar == nil {
		return -1, false
	}
	bind := durableArrayBind{
		colPhys:  phys,
		elemKind: ek,
		op:       arrPredOverlap,
		argIdx:   argIdx,
		litRaw:   lit,
	}
	node, ok := emitArrayPredNodes(b, ext, &bind, sidecar)
	return b.negateIf(node, ok, ex.Negated)
}

func lowerArrayContains(b *durableWhereBuilder, ext *durableScanWhereExt, ex *sqlast.Expr) (int32, bool) {
	if ex.Path == nil || len(ex.List) > 0 {
		return -1, false
	}
	phys, ek, ok := b.arrayColPhys(ex.Path, ext)
	if !ok {
		return -1, false
	}
	argIdx := -1
	lit := ""
	switch ex.Value.Kind {
	case sqlast.OperandParam:
		if argIdx, ok = resolveDirectParamIdx(b.s, ex.Value.Ordinal); !ok {
			return -1, false
		}
	case sqlast.OperandJSON, sqlast.OperandString:
		lit = ex.Value.Text
	default:
		return -1, false
	}
	sidecar := ext.getOrBuildSidecar(phys, ek)
	if sidecar == nil {
		return -1, false
	}
	bind := durableArrayBind{
		colPhys:  phys,
		elemKind: ek,
		op:       arrPredContains,
		argIdx:   argIdx,
		litRaw:   lit,
	}
	node, ok := emitArrayPredNodes(b, ext, &bind, sidecar)
	return b.negateIf(node, ok, ex.Negated)
}

func lowerArrayQuantAnyAll(b *durableWhereBuilder, ext *durableScanWhereExt, ex *sqlast.Expr) (int32, bool) {
	if ex.Path == nil || ex.ScalarRight != nil || ex.ScalarLeft != nil {
		return -1, false
	}
	phys, ek, ok := b.arrayColPhys(ex.Path, ext)
	if !ok {
		return -1, false
	}
	var op arrayPredOp
	switch {
	case ex.Op == sqlast.OpEq && !ex.Insensitive:
		op = arrPredAnyEq
	case ex.Op == sqlast.OpNe && ex.Insensitive:
		op = arrPredAllNe
	default:
		return -1, false
	}
	bind := durableArrayBind{
		colPhys:  phys,
		elemKind: ek,
		op:       op,
		argIdx:   -1,
	}
	switch ex.Value.Kind {
	case sqlast.OperandParam:
		if bind.argIdx, ok = resolveDirectParamIdx(b.s, ex.Value.Ordinal); !ok {
			return -1, false
		}
	case sqlast.OperandString:
		bind.litRaw = ex.Value.Text
	case sqlast.OperandNumber:
		if ek != arrElemInt && ek != arrElemAuto {
			return -1, false
		}
		v, err := strconv.ParseInt(ex.Value.Text, 10, 64)
		if err != nil {
			return -1, false
		}
		bind.litInt = v
		bind.litIsInt = true
	default:
		return -1, false
	}
	sidecar := ext.getOrBuildSidecar(phys, ek)
	if sidecar == nil {
		return -1, false
	}
	if bind.litIsInt && sidecar.elemKind != arrElemInt && sidecar.elemKind != arrElemEmpty {
		return -1, false
	}
	node, ok := emitArrayPredNodes(b, ext, &bind, sidecar)
	return b.negateIf(node, ok, ex.Negated)
}

func lowerStrInHashProbe(b *durableWhereBuilder, ext *durableScanWhereExt, ex *sqlast.Expr) (int32, bool) {
	if ext == nil || ex.Subquery != nil || ex.RightPath != nil || ex.ScalarLeft != nil || len(ex.List) == 0 {
		return -1, false
	}
	if _, _, isTyped := b.typedColPhys(ex.Path); isTyped {
		return -1, false
	}
	phys, isBytes := b.bytesColPhys(ex.Path)
	if !isBytes {
		return -1, false
	}
	if len(ex.List) <= exprjit.MaxStrViewCols && len(b.strTgts)+len(ex.List) <= exprjit.MaxStrViewCols {
		// Short lists without NULL stay on inline StrView16Cmp OR chain.
		hasNull := false
		for i := range ex.List {
			if ex.List[i].Kind == sqlast.OperandNull {
				hasNull = true
				break
			}
		}
		if !hasNull {
			return -1, false
		}
	}
	hasNullLit := false
	strs := make([]string, 0, len(ex.List))
	for i := range ex.List {
		switch ex.List[i].Kind {
		case sqlast.OperandNull:
			hasNullLit = true
		case sqlast.OperandString:
			strs = append(strs, ex.List[i].Text)
		default:
			return -1, false
		}
	}
	// Bail on NULL inside NOT IN list (SQL 3VL: x NOT IN (..., NULL) is never TRUE).
	if hasNullLit && ex.Negated {
		return -1, false
	}
	if len(strs) == 0 || len(strs) > maxStrProbeLits || len(ext.strProbes) >= exprjit.MaxStrProbeTables {
		return -1, false
	}
	if len(b.nodes) >= exprjit.MaxOps-4 {
		return -1, false
	}
	colSlot, ok := b.bindStrCol(phys)
	if !ok {
		return -1, false
	}
	slot := uint8(len(ext.strProbes))
	var tbl exprjit.StrProbeTable
	exprjit.BuildStrProbeTableStringsInto(&tbl, strs)
	ext.strProbes = append(ext.strProbes, durableStrProbeSet{
		slot:   slot,
		argIdx: -1,
		tbl:    tbl,
	})
	ext.usesStrView = true
	node, ok := b.push(exprjit.StrViewHashProbe(colSlot, int(slot)))
	if !ok {
		return -1, false
	}
	if hasNullLit {
		c1, ok1 := b.push(exprjit.ConstI64(1))
		if !ok1 {
			return -1, false
		}
		nullI64, okN := b.push(exprjit.Binary(exprjit.OpNullIf, c1, c1))
		if !okN {
			return -1, false
		}
		nullBool, okB := b.push(exprjit.Binary(exprjit.OpEq, nullI64, c1))
		if !okB {
			return -1, false
		}
		node, ok = b.push(exprjit.Binary(exprjit.OpOr, node, nullBool))
		if !ok {
			return -1, false
		}
	}
	return b.negateIf(node, true, ex.Negated)
}

func lowerStrArrayQuantParam(b *durableWhereBuilder, ext *durableScanWhereExt, ex *sqlast.Expr) (int32, bool) {
	if ext == nil || len(ext.strProbes) >= exprjit.MaxStrProbeTables {
		return -1, false
	}
	if ex.ScalarLeft != nil || ex.Path == nil || ex.ScalarRight == nil ||
		ex.ScalarRight.Kind != sqlast.ScalarLiteral || ex.ScalarRight.Value.Kind != sqlast.OperandParam {
		return -1, false
	}
	if _, _, isTyped := b.typedColPhys(ex.Path); isTyped {
		return -1, false
	}
	phys, isBytes := b.bytesColPhys(ex.Path)
	if !isBytes {
		return -1, false
	}
	negated := false
	switch {
	case ex.Op == sqlast.OpEq && !ex.Insensitive:
	case ex.Op == sqlast.OpNe && ex.Insensitive:
		negated = true
	default:
		return -1, false
	}
	argIdx, ok := resolveDirectParamIdx(b.s, ex.ScalarRight.Value.Ordinal)
	if !ok {
		return -1, false
	}
	if len(b.nodes) >= exprjit.MaxOps-4 {
		return -1, false
	}
	colSlot, ok := b.bindStrCol(phys)
	if !ok {
		return -1, false
	}
	slot := uint8(len(ext.strProbes))
	ext.strProbes = append(ext.strProbes, durableStrProbeSet{
		slot:   slot,
		argIdx: argIdx,
	})
	ext.usesStrView = true
	node, ok := b.push(exprjit.StrViewHashProbe(colSlot, int(slot)))
	return b.negateIf(node, ok, negated)
}
