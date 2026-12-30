package query

import (
	"slices"
	"strconv"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson/x/byteview"
)

func (arena *byteSlabArena) appendQuotedSimple(s string) []byte {
	dst := arena.alloc(len(s) + 2)
	dst[0] = '"'
	copy(dst[1:], s)
	dst[len(s)+1] = '"'
	return dst
}

func isSimpleJSONText(b []byte) bool {
	for _, c := range b {
		if c < 0x20 || c == '"' || c == '\\' {
			return false
		}
	}
	return true
}

func topLevelPathKey(p *sqlast.PathExpr) (src int, key string, ok bool) {
	if p == nil || p.MergedUsing != 0 || len(p.Segments) != 1 || p.Segments[0].IsIndex || p.Segments[0].Key == "" {
		return 0, "", false
	}
	return p.Source, p.Segments[0].Key, true
}

func parseTopLevelScalarPath(expr *sqlast.ScalarExpr) (src int, key string, ok bool) {
	if expr == nil || expr.Kind != sqlast.ScalarPath {
		return 0, "", false
	}
	return topLevelPathKey(expr.Path)
}

func parseTopLevelOrderPath(ord sqlast.OrderTerm) (src int, key string, ok bool) {
	if ord.Output != 0 || ord.Scalar != nil {
		return 0, "", false
	}
	return topLevelPathKey(ord.Path)
}

func parseCoalesceInt64(expr *sqlast.ScalarExpr) (src int, key string, def int64, ok bool) {
	if expr == nil || expr.Kind != sqlast.ScalarBinary || expr.Op != sqlast.ScalarCoalesce {
		return 0, "", 0, false
	}
	s, k, pok := parseTopLevelScalarPath(expr.Left)
	if !pok || expr.Right == nil || expr.Right.Kind != sqlast.ScalarLiteral || expr.Right.Value.Kind != sqlast.OperandNumber {
		return 0, "", 0, false
	}
	iv, err := strconv.ParseInt(expr.Right.Value.Text, 10, 64)
	if err != nil {
		return 0, "", 0, false
	}
	return s, k, iv, true
}

func reverseCmpOp(op sqlast.CmpOp) (sqlast.CmpOp, bool) {
	switch op {
	case sqlast.OpGt:
		return sqlast.OpLt, true
	case sqlast.OpGe:
		return sqlast.OpLe, true
	case sqlast.OpLt:
		return sqlast.OpGt, true
	case sqlast.OpLe:
		return sqlast.OpGe, true
	case sqlast.OpEq:
		return sqlast.OpEq, true
	default:
		return 0, false
	}
}

func (j *statementRelationJoin) compileFastLocalExprs(exprs []*sqlast.Expr, args []any, dst *[8]inljFastLocalPred) (int, bool) {
	if len(exprs) > len(dst) {
		return 0, false
	}
	for i, expr := range exprs {
		if expr == nil || expr.Negated || expr.RightPath != nil || expr.Subquery != nil ||
			expr.ScalarLeft != nil || expr.ScalarRight != nil || expr.Agg != sqlast.AggNone {
			return 0, false
		}
		_, key, ok := topLevelPathKey(expr.Path)
		if !ok {
			return 0, false
		}
		switch {
		case expr.Kind == sqlast.ExprIsNull:
			dst[i] = inljFastLocalPred{kind: inljFastLocalIsNull, key: key}
		case expr.Kind == sqlast.ExprCompare && expr.Op == sqlast.OpEq:
			val, known, err := j.joinOperand(expr.Value, args)
			if err != nil || !known {
				return 0, false
			}
			switch {
			case val.kind == kindNumber && val.isInt:
				dst[i] = inljFastLocalPred{kind: inljFastLocalEqInt, key: key, ival: val.ival}
			case val.kind == kindString:
				dst[i] = inljFastLocalPred{kind: inljFastLocalEqStr, key: key, sval: val.sval}
			case val.kind == kindBool:
				dst[i] = inljFastLocalPred{kind: inljFastLocalEqBool, key: key, bval: val.bval}
			default:
				return 0, false
			}
		default:
			return 0, false
		}
	}
	return len(exprs), true
}

func addUniqueKey(keys []string, k string) ([]string, int, bool) {
	if idx := slices.Index(keys, k); idx >= 0 {
		return keys, idx, true
	}
	if len(keys) >= MaxProjectedJoinFields {
		return keys, -1, false
	}
	return append(keys, k), len(keys), true
}

func trimSlash(s string) string {
	if len(s) > 0 && s[0] == '/' {
		return s[1:]
	}
	return s
}

func findFusedKeySpec(specs *[store.MaxIndexColumns]inljLeftPKKeySpec, arity int, key string) (inljLeftPKKeySpec, bool) {
	for c := range arity {
		if trimSlash(specs[c].colKey) == key {
			return specs[c], true
		}
	}
	return inljLeftPKKeySpec{}, false
}

func emitKindForKeySource(src inljLeftPKKeySource) inljLeftPKEmitKind {
	switch src {
	case leftPKKeyFromA:
		return leftPKEmitA
	case leftPKKeyFromB:
		return leftPKEmitB
	default:
		return leftPKEmitConst
	}
}

func (j *statementRelationJoin) addFusedConst(op sqlast.Operand, args []any, fs *inljFusedPKState) (int, bool) {
	val, known, vErr := j.joinOperand(op, args)
	if vErr != nil || !known || val.kind == kindNull || fs.nConst >= len(fs.consts) {
		return -1, false
	}
	idx := fs.nConst
	val, ok := copyDecimalKeyText(val, &fs.cTexts[idx], false)
	if !ok {
		return -1, false
	}
	kv := scalarToJoinKeyValue(val)
	if kv.Kind != TypeBool && kv.Kind != TypeString && (kv.Kind != TypeNumber || !kv.IsInt) {
		return -1, false
	}
	fs.consts[idx] = kv
	fs.nConst++
	return idx, true
}

func (j *statementRelationJoin) findFusedConstForEq(eqs []inljLocalEq, key string, args []any, fs *inljFusedPKState) (int, bool) {
	for _, eq := range eqs {
		if trimSlash(eq.path) == key {
			return j.addFusedConst(eq.operand, args, fs)
		}
	}
	return -1, false
}

func fusedQueryLimit(owner *Statement, args []any, maxLimit int) (int, bool) {
	tree := owner.tree
	if tree.Set != nil || tree.Limit == nil || tree.Offset != nil ||
		tree.Distinct || len(tree.GroupBy) != 0 || tree.Having != nil ||
		selectHasAggregate(tree) || owner.window() != nil ||
		owner.distinctOn != nil || owner.extAgg != nil ||
		len(tree.OrderBy) < 1 || len(tree.OrderBy) > 2 {
		return 0, false
	}
	limitVal, err := rowCount(tree.Limit, args, "LIMIT")
	if err != nil || limitVal <= 0 || limitVal > maxLimit {
		return 0, false
	}
	return limitVal, true
}

func findFusedResidualWhere(conjuncts, aExprs, bExprs []*sqlast.Expr) (residual *sqlast.Expr, ok bool) {
	for _, c := range conjuncts {
		if c == nil || slices.Contains(aExprs, c) || slices.Contains(bExprs, c) {
			continue
		}
		if residual != nil {
			return nil, false
		}
		residual = c
	}
	return residual, true
}

func addFastPredKeys(dst []string, preds []inljFastLocalPred) ([]string, bool) {
	for i := range preds {
		var col int
		var ok bool
		if dst, col, ok = addUniqueKey(dst, preds[i].key); !ok {
			return dst, false
		}
		preds[i].colIdx = col
	}
	return dst, true
}

func mapFastPredCols(preds []inljFastLocalPred, projKeys []string) bool {
	for i := range preds {
		col := slices.Index(projKeys, preds[i].key)
		if col < 0 {
			return false
		}
		preds[i].colIdx = col
	}
	return true
}

func evalFastLocalScalar(fp inljFastLocalPred, kind ValueType, missing, bval bool, ival int64, text []byte) (keep, supported bool) {
	switch fp.kind {
	case inljFastLocalIsNull:
		return missing || kind == TypeNull, true
	case inljFastLocalEqInt:
		return !missing && kind == TypeNumber && ival == fp.ival, true
	case inljFastLocalEqStr:
		return !missing && kind == TypeString && byteview.String(text) == fp.sval, true
	case inljFastLocalEqBool:
		return !missing && kind == TypeBool && bval == fp.bval, true
	default:
		return false, false
	}
}

func evalFastLocalCompactPreds(sc *storeio.MaskProjectScratch, ri int, fast []inljFastLocalPred) (keep, supported bool) {
	for _, fp := range fast {
		v := sc.Col(fp.colIdx, ri)
		kind, missing, ok := compactPointKindToValueType(v.Kind)
		if !ok {
			return false, false
		}
		if keep, supported = evalFastLocalScalar(fp, kind, missing, v.BoolVal, v.IntVal, v.Text); !supported || !keep {
			return false, supported
		}
	}
	return true, true
}

func evalFusedFastLocalPreds(vals []JoinProjectedValue, fast []inljFastLocalPred) (keep, supported bool) {
	for _, fp := range fast {
		v := vals[fp.colIdx]
		if keep, supported = evalFastLocalScalar(fp, v.Kind, v.Missing, v.Bool, v.Int64, v.Text); !supported || !keep {
			return false, supported
		}
	}
	return true, true
}

func (fp *inljFastLocalPred) acceptsKey(key *JoinKeyValue) bool {
	switch fp.kind {
	case inljFastLocalEqInt:
		return key.Kind == TypeNumber && key.IsInt && key.Int64 == fp.ival
	case inljFastLocalEqStr:
		return key.Kind == TypeString && key.String == fp.sval
	case inljFastLocalEqBool:
		return key.Kind == TypeBool && key.Bool == fp.bval
	}
	return false
}

func toJoinKeyValue(kind ValueType, bval bool, ival int64, text []byte) (JoinKeyValue, bool) {
	switch kind {
	case TypeNumber:
		return JoinKeyValue{Kind: TypeNumber, IsInt: true, Int64: ival}, true
	case TypeString:
		return JoinKeyValue{Kind: TypeString, String: byteview.String(text)}, true
	case TypeBool:
		return JoinKeyValue{Kind: TypeBool, Bool: bval}, true
	default:
		return JoinKeyValue{}, false
	}
}

func compactPointToJoinKey(cv storeio.CompactPointValue, text []byte) (JoinKeyValue, bool) {
	kind, missing, ok := compactPointKindToValueType(cv.Kind)
	if !ok || missing {
		return JoinKeyValue{}, false
	}
	var b []byte
	if kind == TypeString {
		_, _, b = unpackCompactString(cv, text)
	}
	return toJoinKeyValue(kind, cv.BoolVal, cv.IntVal, b)
}

func projectedToJoinKey(jv JoinProjectedValue) (JoinKeyValue, bool) {
	if jv.Missing {
		return JoinKeyValue{}, false
	}
	return toJoinKeyValue(jv.Kind, jv.Bool, jv.Int64, jv.Text)
}

func appendHeapVal(kind ValueType, missing, bval bool, ival int64, src []byte, text *[]byte) (inljLeftPKHeapVal, bool) {
	if missing {
		return inljLeftPKHeapVal{missing: true}, true
	}
	switch kind {
	case TypeNull, TypeBool, TypeNumber:
		return inljLeftPKHeapVal{kind: kind, bval: bval, ival: ival}, true
	case TypeString:
		off := len(*text)
		*text = append(*text, src...)
		return inljLeftPKHeapVal{kind: TypeString, textOff: off, textLen: len(src)}, true
	default:
		return inljLeftPKHeapVal{}, false
	}
}

func compactPointToHeapVal(cv *storeio.CompactPointValue, srcText []byte, text *[]byte) (inljLeftPKHeapVal, bool) {
	kind, missing, ok := compactPointKindToValueType(cv.Kind)
	if !ok {
		return inljLeftPKHeapVal{}, false
	}
	var b []byte
	if kind == TypeString {
		_, _, b = unpackCompactString(*cv, srcText)
	}
	return appendHeapVal(kind, missing, cv.BoolVal, cv.IntVal, b, text)
}

func projectedToHeapVal(jv JoinProjectedValue, text *[]byte) (inljLeftPKHeapVal, bool) {
	return appendHeapVal(jv.Kind, jv.Missing, jv.Bool, jv.Int64, jv.Text, text)
}

func heapValToProjected(hv inljLeftPKHeapVal, text []byte) JoinProjectedValue {
	if hv.missing {
		return JoinProjectedValue{Missing: true}
	}
	var b []byte
	if hv.kind == TypeString {
		b = text[hv.textOff : hv.textOff+hv.textLen]
	}
	return JoinProjectedValue{Kind: hv.kind, Bool: hv.bval, Int64: hv.ival, Text: b}
}

func joinKeyToProjected(kv JoinKeyValue) JoinProjectedValue {
	switch kv.Kind {
	case TypeNumber:
		return JoinProjectedValue{Kind: TypeNumber, Int64: kv.Int64}
	case TypeString:
		return JoinProjectedValue{Kind: TypeString, Text: byteview.Bytes(kv.String)}
	case TypeBool:
		return JoinProjectedValue{Kind: TypeBool, Bool: kv.Bool}
	default:
		return JoinProjectedValue{Kind: TypeNull}
	}
}

func routerCellFromScalar(arena *byteSlabArena, kind ValueType, bval bool, ival int64, text string, allowEscape bool) (Cell, bool) {
	switch kind {
	case TypeNumber:
		return routerIntCell(uint64(ival)), true
	case TypeBool:
		if bval {
			return Cell{kind: TypeBool, flag: cellTrue, raw: trueBytes}, true
		}
		return Cell{kind: TypeBool, raw: falseBytes}, true
	case TypeString:
		if isSimpleJSONText([]byte(text)) {
			raw := arena.appendQuotedSimple(text)
			return Cell{kind: TypeString, raw: raw, text: byteview.String(raw[1 : len(raw)-1])}, true
		}
		if !allowEscape {
			return Cell{}, false
		}
		raw := arena.appendJSONString(text)
		return Cell{kind: TypeString, raw: raw, text: byteview.String(arena.appendBytes([]byte(text)))}, true
	default:
		return Cell{kind: TypeNull, raw: nullBytes}, true
	}
}

func routerCellFromKV(arena *byteSlabArena, kv JoinKeyValue) Cell {
	cell, _ := routerCellFromScalar(arena, kv.Kind, kv.Bool, kv.Int64, kv.String, true)
	return cell
}

func routerCellFromCompact(arena *byteSlabArena, av storeio.CompactPointValue, text []byte) Cell {
	kind, _, _ := compactPointKindToValueType(av.Kind)
	var s string
	if kind == TypeString {
		_, _, b := unpackCompactString(av, text)
		s = byteview.String(b)
	}
	cell, _ := routerCellFromScalar(arena, kind, av.BoolVal, av.IntVal, s, false)
	return cell
}

func routerCellFromProjected(arena *byteSlabArena, bv JoinProjectedValue) (Cell, bool) {
	if bv.Missing || bv.Kind == TypeNull {
		return Cell{kind: TypeNull, raw: nullBytes}, true
	}
	if bv.Kind != TypeNumber && bv.Kind != TypeBool && bv.Kind != TypeString {
		return Cell{}, false
	}
	return routerCellFromScalar(arena, bv.Kind, bv.Bool, bv.Int64, byteview.String(bv.Text), false)
}
