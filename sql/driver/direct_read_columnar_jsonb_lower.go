package driver

import (
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibeexpr/jsonb"
)

func (b *durableWhereBuilder) combineBoolNode(comb exprjit.Op, acc, sub int32) (int32, bool) {
	if acc < 0 {
		return sub, true
	}
	return b.push(exprjit.Binary(comb, acc, sub))
}

func (b *durableWhereBuilder) nullIfZeroTagNode(phys int, key string) (int32, bool) {
	tagNode, okT := b.jsonbNode(phys, jsonbModeTag, key)
	if !okT {
		return -1, false
	}
	zero, okZ := b.push(exprjit.ConstI64(0))
	if !okZ {
		return -1, false
	}
	return b.push(exprjit.Binary(exprjit.OpNullIf, tagNode, zero))
}

func (b *durableWhereBuilder) lowerJSONBTextCompare(ex *sqlast.Expr, phys int, key string) (int32, bool) {
	if ex.RightPath != nil {
		return -1, false
	}
	sop, okOp := exprStrCompareOp(ex.Op)
	if !okOp {
		return -1, false
	}
	colSlot, ok := b.bindJSONBStrCol(phys, key, false)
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

func (b *durableWhereBuilder) lowerJSONBTextIn(phys int, key string, list []sqlast.Operand, negated bool) (int32, bool) {
	if len(list) == 0 || len(list) > exprjit.MaxStrViewCols || len(b.strTgts)+len(list) > exprjit.MaxStrViewCols {
		return -1, false
	}
	for i := range list {
		if list[i].Kind == sqlast.OperandNull || list[i].Kind != sqlast.OperandString {
			return -1, false
		}
	}
	colSlot, ok := b.bindJSONBStrCol(phys, key, false)
	if !ok {
		return -1, false
	}
	acc := int32(-1)
	for i := range list {
		tgtSlot, okT := b.bindStrLit([]byte(list[i].Text))
		if !okT {
			return -1, false
		}
		cmpNode, okC := b.push(exprjit.StrView16Cmp(colSlot, exprjit.StrOpEq, int(tgtSlot)))
		if !okC {
			return -1, false
		}
		if acc, ok = b.combineBoolNode(exprjit.OpOr, acc, cmpNode); !ok {
			return -1, false
		}
	}
	return b.negateIf(acc, acc >= 0, negated)
}

func (b *durableWhereBuilder) lowerJSONBTextLike(ex *sqlast.Expr, phys int, key string) (int32, bool) {
	if ex.RightPath != nil || ex.ScalarRight != nil {
		return -1, false
	}
	colSlot, ok := b.bindJSONBStrCol(phys, key, false)
	if !ok {
		return -1, false
	}
	tgtSlot, likeKind, ok := b.bindStrOperand(&ex.Value, true, ex.Insensitive, false)
	if !ok {
		return -1, false
	}
	if ex.Insensitive {
		b.strTgts[tgtSlot].ciColMask |= uint8(1) << colSlot
	}
	sop := strOpForLike(likeKind, ex.Insensitive)
	idx, ok := b.push(exprjit.StrView16Cmp(colSlot, sop, int(tgtSlot)))
	return b.negateIf(idx, ok, ex.Negated)
}

func (b *durableWhereBuilder) lowerJSONBTextIsNull(phys int, key string, negated bool) (int32, bool) {
	colSlot, ok := b.bindJSONBStrCol(phys, key, false)
	if !ok {
		return -1, false
	}
	sop := exprjit.StrOpIsNull
	if negated {
		sop = exprjit.StrOpIsNotNull
	}
	return b.push(exprjit.StrView16Cmp(colSlot, sop, 0))
}

func (b *durableWhereBuilder) lowerJSONBExists(ex *sqlast.Expr) (int32, bool) {
	phys, ok := b.jsonbColPhys(ex.Path)
	if !ok {
		return -1, false
	}
	if len(ex.List) == 0 {
		idx, okE := b.lowerJSONBSingleExists(phys, &ex.Value)
		return b.negateIf(idx, okE, ex.Negated)
	}
	comb := exprjit.OpOr
	if ex.Insensitive {
		comb = exprjit.OpAnd
	}
	acc := int32(-1)
	for i := range ex.List {
		sub, okE := b.lowerJSONBSingleExists(phys, &ex.List[i])
		if !okE {
			return -1, false
		}
		if acc, okE = b.combineBoolNode(comb, acc, sub); !okE {
			return -1, false
		}
	}
	return b.negateIf(acc, acc >= 0, ex.Negated)
}

func (b *durableWhereBuilder) lowerJSONBSingleExists(phys int, op *sqlast.Operand) (int32, bool) {
	if op.Kind == sqlast.OperandString {
		presNode, ok := b.jsonbNode(phys, jsonbModePresent, op.Text)
		if !ok {
			return -1, false
		}
		one, ok := b.push(exprjit.ConstI64(1))
		if !ok {
			return -1, false
		}
		return b.push(exprjit.Binary(exprjit.OpEq, presNode, one))
	}
	if op.Kind == sqlast.OperandParam {
		argIdx, ok := resolveDirectParamIdx(b.s, op.Ordinal)
		if !ok {
			return -1, false
		}
		meta := &jsonbBindMeta{mode: jsonbModeBitmap, isExistsParam: true, argIdx: argIdx}
		return b.emitJSONBBitmapPred(phys, meta)
	}
	return -1, false
}

func (b *durableWhereBuilder) lowerJSONBContains(ex *sqlast.Expr) (int32, bool) {
	phys, ok := b.jsonbColPhys(ex.Path)
	if !ok {
		return -1, false
	}
	if ex.Value.Kind == sqlast.OperandParam {
		argIdx, okP := resolveDirectParamIdx(b.s, ex.Value.Ordinal)
		if !okP {
			return -1, false
		}
		meta := &jsonbBindMeta{mode: jsonbModeBitmap, argIdx: argIdx}
		idx, okE := b.emitJSONBBitmapPred(phys, meta)
		return b.negateIf(idx, okE, ex.Negated)
	}
	if ex.Value.Kind != sqlast.OperandJSON && ex.Value.Kind != sqlast.OperandString {
		return -1, false
	}
	encoded, err := jsonb.Encode(nil, []byte(ex.Value.Text))
	if err != nil {
		return -1, false
	}
	needle := jsonb.Value(encoded)
	// Fast decomposition for flat JSON object containment (strings, bools, nulls, exact numbers).
	if needle.Kind() == jsonb.Object && needle.Len() > 0 && needle.Len() <= 6 {
		if idx, decomposed := b.tryDecomposeJSONBObjectContains(phys, needle); decomposed {
			return b.negateIf(idx, true, ex.Negated)
		}
	}
	// Fallback for empty object, array containment (e.g. '{"k": [scalar]}'),
	// nested objects, or high-precision numbers: exact jsonb.Contains bitmap.
	meta := &jsonbBindMeta{mode: jsonbModeBitmap, needleRaw: encoded, argIdx: -1}
	idx, okE := b.emitJSONBBitmapPred(phys, meta)
	return b.negateIf(idx, okE, ex.Negated)
}

func jsonbNeedleAllFlat(needle jsonb.Value) bool {
	n := needle.Len()
	for i := range n {
		_, v, ok := needle.Pair(i)
		if !ok {
			return false
		}
		switch v.Kind() {
		case jsonb.Null, jsonb.Bool, jsonb.String:
		case jsonb.Number:
			if _, _, _, exact := jsonbNumberExactFloat64(v); !exact {
				return false
			}
		default:
			// Nested object or array (e.g. '{"tags": ["x"]}'): use exact jsonb.Contains bitmap.
			return false
		}
	}
	return true
}

func (b *durableWhereBuilder) emitJSONBFlatNeedleCond(phys int, key string, v jsonb.Value) (int32, bool) {
	tagNode, okT := b.jsonbNode(phys, jsonbModeTag, key)
	if !okT {
		return -1, false
	}
	switch v.Kind() {
	case jsonb.Null:
		cTag, ok := b.push(exprjit.ConstI64(exprjit.JSONBTypeNull))
		if !ok {
			return -1, false
		}
		return b.push(exprjit.Binary(exprjit.OpEq, tagNode, cTag))
	case jsonb.Bool:
		var want int64
		if bv, _ := v.Bool(); bv {
			want = 1
		}
		bNode, ok1 := b.jsonbNode(phys, jsonbModeBool, key)
		cTag, ok2 := b.push(exprjit.ConstI64(exprjit.JSONBTypeBool))
		cWant, ok3 := b.push(exprjit.ConstI64(want))
		if !ok1 || !ok2 || !ok3 {
			return -1, false
		}
		tEq, ok4 := b.push(exprjit.Binary(exprjit.OpEq, tagNode, cTag))
		vEq, ok5 := b.push(exprjit.Binary(exprjit.OpEq, bNode, cWant))
		if !ok4 || !ok5 {
			return -1, false
		}
		return b.push(exprjit.Binary(exprjit.OpAnd, tEq, vEq))
	case jsonb.String:
		s, _ := v.Str()
		colSlot, ok1 := b.bindJSONBStrCol(phys, key, true)
		tgtSlot, ok2 := b.bindStrLit(s)
		cTag, ok3 := b.push(exprjit.ConstI64(exprjit.JSONBTypeString))
		if !ok1 || !ok2 || !ok3 {
			return -1, false
		}
		tEq, ok4 := b.push(exprjit.Binary(exprjit.OpEq, tagNode, cTag))
		sEq, ok5 := b.push(exprjit.StrView16Cmp(colSlot, exprjit.StrOpEq, int(tgtSlot)))
		if !ok4 || !ok5 {
			return -1, false
		}
		return b.push(exprjit.Binary(exprjit.OpAnd, tEq, sEq))
	case jsonb.Number:
		f, _, _, _ := jsonbNumberExactFloat64(v)
		// Compare via float64 so {"k": 1.0} @> '{"k": 1}' and {"k": 1} @> '{"k": 1.0}' both match PG.
		fNode, ok1 := b.jsonbNode(phys, jsonbModeF64, key)
		cTag, ok2 := b.push(exprjit.ConstI64(exprjit.JSONBTypeNumber))
		cWant, ok3 := b.push(exprjit.F64Const(f))
		if !ok1 || !ok2 || !ok3 {
			return -1, false
		}
		tEq, ok4 := b.push(exprjit.Binary(exprjit.OpEq, tagNode, cTag))
		vEq, ok5 := b.push(exprjit.Binary(exprjit.OpF64Eq, fNode, cWant))
		if !ok4 || !ok5 {
			return -1, false
		}
		return b.push(exprjit.Binary(exprjit.OpAnd, tEq, vEq))
	default:
		return -1, false
	}
}

func (b *durableWhereBuilder) tryDecomposeJSONBObjectContains(phys int, needle jsonb.Value) (int32, bool) {
	if !jsonbNeedleAllFlat(needle) {
		return -1, false
	}
	savedNodes := len(b.nodes)
	savedExprPhys := len(b.exprPhys)
	savedExprKinds := len(b.exprKinds)
	savedStrPhys := len(b.strPhys)
	savedStrTgts := len(b.strTgts)
	savedBounds := len(b.bounds)
	savedUsesFloat := b.usesFloat
	rollback := func() (int32, bool) {
		b.nodes = b.nodes[:savedNodes]
		b.exprPhys = b.exprPhys[:savedExprPhys]
		b.exprKinds = b.exprKinds[:savedExprKinds]
		b.strPhys = b.strPhys[:savedStrPhys]
		b.strTgts = b.strTgts[:savedStrTgts]
		b.bounds = b.bounds[:savedBounds]
		b.usesFloat = savedUsesFloat
		return -1, false
	}
	n := needle.Len()
	acc := int32(-1)
	for i := range n {
		kb, v, ok := needle.Pair(i)
		if !ok {
			return rollback()
		}
		cond, ok := b.emitJSONBFlatNeedleCond(phys, string(kb), v)
		if !ok {
			return rollback()
		}
		if acc, ok = b.combineBoolNode(exprjit.OpAnd, acc, cond); !ok {
			return rollback()
		}
	}
	return acc, true
}

func jsonbTypeCodeFromName(name string) (int64, bool) {
	switch name {
	case "null":
		return exprjit.JSONBTypeNull, true
	case "boolean":
		return exprjit.JSONBTypeBool, true
	case "number":
		return exprjit.JSONBTypeNumber, true
	case "string":
		return exprjit.JSONBTypeString, true
	case "array":
		return exprjit.JSONBTypeArray, true
	case "object":
		return exprjit.JSONBTypeObject, true
	default:
		return 0, false
	}
}

func (b *durableWhereBuilder) matchJSONBExtractFunc(se *sqlast.ScalarExpr, fnName string) (phys int, key string, ok bool) {
	if se == nil || se.Kind != sqlast.ScalarFunc || se.Value.Kind != sqlast.OperandString ||
		!strings.EqualFold(se.Value.Text, fnName) || len(se.Whens) != 2 {
		return -1, "", false
	}
	colArg := se.Whens[0].Result
	keyArg := se.Whens[1].Result
	if colArg == nil || colArg.Kind != sqlast.ScalarPath ||
		keyArg == nil || keyArg.Kind != sqlast.ScalarLiteral || keyArg.Value.Kind != sqlast.OperandString {
		return -1, "", false
	}
	if isASCIIIntString(keyArg.Value.Text) {
		return -1, "", false
	}
	phys, ok = b.jsonbColPhys(colArg.Path)
	if !ok {
		return -1, "", false
	}
	return phys, keyArg.Value.Text, true
}

func (b *durableWhereBuilder) matchJSONBTypeOfCall(se *sqlast.ScalarExpr) (phys int, key string, ok bool) {
	if se == nil || se.Kind != sqlast.ScalarFunc || se.Value.Kind != sqlast.OperandString {
		return -1, "", false
	}
	if !strings.EqualFold(se.Value.Text, "jsonb_typeof") || len(se.Whens) != 1 {
		return -1, "", false
	}
	arg := se.Whens[0].Result
	if arg == nil {
		return -1, "", false
	}
	if arg.Kind == sqlast.ScalarPath {
		return b.jsonbExtractKey(arg.Path, true)
	}
	return b.matchJSONBExtractFunc(arg, "jsonb_extract_path")
}

func (b *durableWhereBuilder) lowerJSONBTypeOfCompare(ex *sqlast.Expr) (int32, bool) {
	phys, key, ok := b.matchJSONBTypeOfCall(ex.ScalarLeft)
	if !ok || ex.ScalarRight == nil || ex.ScalarRight.Kind != sqlast.ScalarLiteral || ex.ScalarRight.Value.Kind != sqlast.OperandString {
		return -1, false
	}
	if ex.Op != sqlast.OpEq && ex.Op != sqlast.OpNe {
		return -1, false
	}
	code, okC := jsonbTypeCodeFromName(ex.ScalarRight.Value.Text)
	if !okC {
		// Valid unknown string: SQL NULL for missing, false for present, true for != when present.
		code = -1
	}
	nonMiss, okN := b.nullIfZeroTagNode(phys, key)
	if !okN {
		return -1, false
	}
	want, okW := b.push(exprjit.ConstI64(code))
	if !okW {
		return -1, false
	}
	op := exprjit.OpEq
	if ex.Op == sqlast.OpNe {
		op = exprjit.OpNe
	}
	idx, okE := b.push(exprjit.Binary(op, nonMiss, want))
	return b.negateIf(idx, okE, ex.Negated)
}

func isJSONBNumericCast(se *sqlast.ScalarExpr) bool {
	if se == nil || se.Kind != sqlast.ScalarCast || se.Cast != sqlast.ScalarCastNumeric {
		return false
	}
	switch se.CastHint {
	case sqlast.ScalarCastHintNone, sqlast.ScalarCastHintFloat8:
		return true
	default:
		return false
	}
}

func (b *durableWhereBuilder) matchJSONBTextExtractScalar(se *sqlast.ScalarExpr) (phys int, key string, ok bool) {
	if se == nil {
		return -1, "", false
	}
	if se.Kind == sqlast.ScalarCast && se.Cast == sqlast.ScalarCastText && se.CastHint == sqlast.ScalarCastHintNone {
		se = se.Left
	}
	if se == nil {
		return -1, "", false
	}
	if se.Kind == sqlast.ScalarPath {
		return b.jsonbExtractKey(se.Path, false)
	}
	return b.matchJSONBExtractFunc(se, "jsonb_extract_path_text")
}

func (b *durableWhereBuilder) matchJSONBCastExtract(se *sqlast.ScalarExpr) (phys int, key string, isBool bool, ok bool) {
	if se == nil || se.Kind != sqlast.ScalarCast {
		return -1, "", false, false
	}
	if se.Cast == sqlast.ScalarCastBoolean {
		phys, key, ok = b.matchJSONBTextExtractScalar(se.Left)
		return phys, key, true, ok
	}
	if isJSONBNumericCast(se) {
		phys, key, ok = b.matchJSONBTextExtractScalar(se.Left)
		return phys, key, false, ok
	}
	return -1, "", false, false
}

func (b *durableWhereBuilder) lowerJSONBIsNull(phys int, negated bool) (int32, bool) {
	tagNode, ok := b.jsonbNode(phys, jsonbModeTag, "")
	if !ok {
		return -1, false
	}
	op := exprjit.OpIsNull
	if negated {
		op = exprjit.OpIsNotNull
	}
	return b.push(exprjit.Unary(op, tagNode))
}

func (b *durableWhereBuilder) lowerWithJSONB(ex *sqlast.Expr) (int32, bool) {
	if ex == nil || ex.Subquery != nil || ex.Agg != sqlast.AggNone {
		return -1, false
	}
	switch ex.Kind {
	case sqlast.ExprAnd, sqlast.ExprOr:
		if len(ex.Kids) == 0 {
			return -1, false
		}
		comb := exprjit.OpAnd
		if ex.Kind == sqlast.ExprOr {
			comb = exprjit.OpOr
		}
		acc := int32(-1)
		for _, kid := range ex.Kids {
			sub, ok := b.lowerWithJSONB(kid)
			if !ok {
				return -1, false
			}
			if acc, ok = b.combineBoolNode(comb, acc, sub); !ok {
				return -1, false
			}
		}
		return acc, true
	case sqlast.ExprNot:
		if len(ex.Kids) != 1 {
			return -1, false
		}
		sub, ok := b.lowerWithJSONB(ex.Kids[0])
		return b.negateIf(sub, ok, true)
	case sqlast.ExprScalarTruth:
		if b.ext != nil {
			if node, ok := lowerArrayOverlaps(b, b.ext, ex); ok {
				return node, true
			}
		}
	case sqlast.ExprContains:
		if b.ext != nil {
			if node, ok := lowerArrayContains(b, b.ext, ex); ok {
				return node, true
			}
			if _, _, isArr := b.arrayColPhys(ex.Path, b.ext); isArr {
				return -1, false
			}
		}
		return b.lowerJSONBContains(ex)
	case sqlast.ExprArrayQuant:
		if b.ext != nil {
			if node, ok := lowerArrayQuantAnyAll(b, b.ext, ex); ok {
				return node, true
			}
			if node, ok := lowerStrArrayQuantParam(b, b.ext, ex); ok {
				return node, true
			}
		}
	case sqlast.ExprIn:
		if b.ext != nil {
			if node, ok := lowerStrInHashProbe(b, b.ext, ex); ok {
				return node, true
			}
		}
	case sqlast.ExprJSONExists:
		return b.lowerJSONBExists(ex)
	case sqlast.ExprCompare:
		if ex.ScalarLeft == nil && ex.ScalarRight == nil {
			if phys, key, ok := b.jsonbExtractKey(ex.Path, false); ok {
				return b.lowerJSONBTextCompare(ex, phys, key)
			}
		}
	case sqlast.ExprIsNull:
		if ex.ScalarLeft == nil {
			if phys, key, ok := b.jsonbExtractKey(ex.Path, false); ok {
				return b.lowerJSONBTextIsNull(phys, key, ex.Negated)
			}
			if phys, ok := b.jsonbColPhys(ex.Path); ok {
				return b.lowerJSONBIsNull(phys, ex.Negated)
			}
		}
	}
	return b.lower(ex)
}

func jsonbScalarLiteralOperand(se *sqlast.ScalarExpr) (sqlast.Operand, bool) {
	if se == nil {
		return sqlast.Operand{}, false
	}
	switch se.Kind {
	case sqlast.ScalarLiteral:
		return se.Value, true
	case sqlast.ScalarCast:
		op, ok := jsonbScalarLiteralOperand(se.Left)
		if !ok {
			return sqlast.Operand{}, false
		}
		switch se.Cast {
		case sqlast.ScalarCastText:
			if se.CastHint == sqlast.ScalarCastHintNone && op.Kind == sqlast.OperandString {
				return op, true
			}
		case sqlast.ScalarCastNumeric:
			if (se.CastHint == sqlast.ScalarCastHintNone || se.CastHint == sqlast.ScalarCastHintFloat8) && op.Kind == sqlast.OperandNumber {
				return op, true
			}
		case sqlast.ScalarCastBoolean:
			if se.CastHint == sqlast.ScalarCastHintNone && op.Kind == sqlast.OperandBool {
				return op, true
			}
		}
		return sqlast.Operand{}, false
	case sqlast.ScalarUnary:
		if se.Op == sqlast.ScalarPositive {
			return jsonbScalarLiteralOperand(se.Left)
		}
		if se.Op == sqlast.ScalarNegative {
			op, ok := jsonbScalarLiteralOperand(se.Left)
			if !ok || op.Kind != sqlast.OperandNumber {
				return sqlast.Operand{}, false
			}
			if strings.HasPrefix(op.Text, "-") {
				op.Text = op.Text[1:]
			} else {
				op.Text = "-" + op.Text
			}
			return op, true
		}
	}
	return sqlast.Operand{}, false
}

func flipJSONBCmpOp(op sqlast.CmpOp) (sqlast.CmpOp, bool) {
	switch op {
	case sqlast.OpEq, sqlast.OpNe:
		return op, true
	case sqlast.OpLt:
		return sqlast.OpGt, true
	case sqlast.OpLe:
		return sqlast.OpGe, true
	case sqlast.OpGt:
		return sqlast.OpLt, true
	case sqlast.OpGe:
		return sqlast.OpLe, true
	default:
		return 0, false
	}
}

func (b *durableWhereBuilder) lowerJSONBCaseCompare(ex *sqlast.Expr) (int32, bool) {
	sc := ex.ScalarLeft
	rhsExpr := ex.ScalarRight
	rawOp := ex.Op
	if (sc == nil || sc.Kind != sqlast.ScalarCase) && rhsExpr != nil && rhsExpr.Kind == sqlast.ScalarCase {
		flipped, okF := flipJSONBCmpOp(ex.Op)
		if !okF {
			return -1, false
		}
		sc, rhsExpr, rawOp = rhsExpr, ex.ScalarLeft, flipped
	}
	if sc == nil || sc.Kind != sqlast.ScalarCase || sc.Left != nil || len(sc.Whens) != 1 {
		return -1, false
	}
	if sc.Else != nil && sc.Else.Kind != sqlast.ScalarNull {
		return -1, false
	}
	arm := &sc.Whens[0]
	pred := arm.Predicate
	if pred == nil || (pred.Kind != sqlast.ExprScalarCompare && pred.Kind != sqlast.ExprCompare) ||
		pred.Op != sqlast.OpEq || pred.Negated {
		return -1, false
	}
	pPhys, pKey, okP := b.matchJSONBTypeOfCall(pred.ScalarLeft)
	if !okP || pred.ScalarRight == nil || pred.ScalarRight.Kind != sqlast.ScalarLiteral ||
		pred.ScalarRight.Value.Kind != sqlast.OperandString {
		return -1, false
	}
	typeName := pred.ScalarRight.Value.Text
	rPhys, rKey, rIsBool, okR := b.matchJSONBCastExtract(arm.Result)
	if !okR || pPhys != rPhys || pKey != rKey {
		return -1, false
	}
	op, okOp := exprCompareOp(rawOp)
	if !okOp {
		return -1, false
	}
	rhsOp, okLit := jsonbScalarLiteralOperand(rhsExpr)
	if !okLit {
		return -1, false
	}
	switch {
	case typeName == "number" && !rIsBool:
		return b.lowerJSONBCaseNumCompare(pPhys, pKey, arm.Result.CastHint, op, &rhsOp, ex.Negated)
	case typeName == "boolean" && rIsBool:
		return b.lowerJSONBCaseBoolCompare(pPhys, pKey, rawOp, op, &rhsOp, ex.Negated)
	default:
		return -1, false
	}
}

func (b *durableWhereBuilder) lowerJSONBCaseNumCompare(
	phys int, key string, castHint sqlast.ScalarCastHint, op exprjit.Op, rhsOp *sqlast.Operand, negated bool,
) (int32, bool) {
	isExactParam := false
	if castHint == sqlast.ScalarCastHintNone {
		switch rhsOp.Kind {
		case sqlast.OperandNumber, sqlast.OperandString:
			if _, _, _, exact := parsePGExactFloat64(strings.TrimSpace(rhsOp.Text)); !exact {
				return -1, false
			}
		case sqlast.OperandParam:
			isExactParam = true
		default:
			return -1, false
		}
	}
	fNode, ok1 := b.jsonbNode(phys, jsonbModeF64, key)
	if !ok1 {
		return -1, false
	}
	rhs, ok2 := b.operandNode(rhsOp, true)
	if !ok2 {
		return -1, false
	}
	if isExactParam {
		if argIdx, okP := resolveDirectParamIdx(b.s, rhsOp.Ordinal); okP {
			for pi := range b.params {
				if b.params[pi].argIdx == argIdx {
					b.params[pi].exactNumeric = true
				}
			}
		}
	}
	fOp := exprjit.OpF64Eq + (op - exprjit.OpEq)
	idx, okE := b.push(exprjit.Binary(fOp, fNode, rhs))
	return b.negateIf(idx, okE, negated)
}

func (b *durableWhereBuilder) lowerJSONBCaseBoolCompare(
	phys int, key string, rawOp sqlast.CmpOp, op exprjit.Op, rhsOp *sqlast.Operand, negated bool,
) (int32, bool) {
	if rawOp != sqlast.OpEq && rawOp != sqlast.OpNe {
		return -1, false
	}
	bNode, ok1 := b.jsonbNode(phys, jsonbModeBool, key)
	if !ok1 {
		return -1, false
	}
	var want int64
	switch rhsOp.Kind {
	case sqlast.OperandBool:
		if rhsOp.Bool {
			want = 1
		}
	case sqlast.OperandString:
		switch strings.ToLower(strings.TrimSpace(rhsOp.Text)) {
		case "true", "t", "1", "yes", "on":
			want = 1
		case "false", "f", "0", "no", "off":
		default:
			return -1, false
		}
	default:
		return -1, false
	}
	rhs, ok2 := b.push(exprjit.ConstI64(want))
	if !ok2 {
		return -1, false
	}
	idx, okE := b.push(exprjit.Binary(op, bNode, rhs))
	return b.negateIf(idx, okE, negated)
}

func (b *durableWhereBuilder) lowerJSONBTextScalarCompare(ex *sqlast.Expr) (int32, bool) {
	phys, key, ok := b.matchJSONBTextExtractScalar(ex.ScalarLeft)
	rhsExpr := ex.ScalarRight
	rawOp := ex.Op
	if !ok {
		if phys, key, ok = b.matchJSONBTextExtractScalar(ex.ScalarRight); !ok {
			return -1, false
		}
		var okF bool
		if rawOp, okF = flipJSONBCmpOp(ex.Op); !okF {
			return -1, false
		}
		rhsExpr = ex.ScalarLeft
	}
	rhsOp, okLit := jsonbScalarLiteralOperand(rhsExpr)
	if !okLit || (rhsOp.Kind != sqlast.OperandString && rhsOp.Kind != sqlast.OperandParam) {
		return -1, false
	}
	sop, okOp := exprStrCompareOp(rawOp)
	if !okOp {
		return -1, false
	}
	colSlot, okC := b.bindJSONBStrCol(phys, key, false)
	if !okC {
		return -1, false
	}
	tgtSlot, _, okT := b.bindStrOperand(&rhsOp, false, false, false)
	if !okT {
		return -1, false
	}
	idx, okE := b.push(exprjit.StrView16Cmp(colSlot, sop, int(tgtSlot)))
	return b.negateIf(idx, okE, ex.Negated)
}

func (b *durableWhereBuilder) lowerJSONBScalarCompare(ex *sqlast.Expr) (int32, bool) {
	if idx, ok := b.lowerJSONBTypeOfCompare(ex); ok {
		return idx, true
	}
	if idx, ok := b.lowerJSONBCaseCompare(ex); ok {
		return idx, true
	}
	if idx, ok := b.lowerJSONBTextScalarCompare(ex); ok {
		return idx, true
	}
	return -1, false
}

func (b *durableWhereBuilder) lowerJSONBScalarIsNull(ex *sqlast.Expr) (int32, bool) {
	if phys, key, ok := b.matchJSONBTypeOfCall(ex.ScalarLeft); ok {
		nonMiss, okN := b.nullIfZeroTagNode(phys, key)
		if !okN {
			return -1, false
		}
		op := exprjit.OpIsNull
		if ex.Negated {
			op = exprjit.OpIsNotNull
		}
		return b.push(exprjit.Unary(op, nonMiss))
	}
	if phys, key, ok := b.matchJSONBTextExtractScalar(ex.ScalarLeft); ok {
		return b.lowerJSONBTextIsNull(phys, key, ex.Negated)
	}
	return -1, false
}
