package query

import (
	"bytes"
	"math"
	"slices"
	"strconv"

	"github.com/thesyncim/vibecodec/columnbatch"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibejson/x/byteview"
)

func appendBytesLikePred(preds []CompressedPredicate, col int, pattern string, insensitive bool) []CompressedPredicate {
	return append(preds, CompressedPredicate{
		Kind:            PredBytesLike,
		Col:             col,
		Pattern:         pattern,
		PatternBytes:    byteview.Bytes(pattern),
		CaseInsensitive: insensitive,
	})
}

func appendTypedRangePred(preds []CompressedPredicate, col int, ct columnbatch.ColType, isInt bool, iv int64, fv float64, op Op) (out []CompressedPredicate, unhandled, alwaysFalse bool) {
	if ct == columnbatch.TypeFloat64 || !isInt {
		if math.IsNaN(fv) {
			return preds, true, false
		}
		preds, unhandled = appendFloat64CmpPred(preds, col, op, fv)
		return preds, unhandled, false
	}
	return appendInt64CmpPred(preds, col, op, iv)
}

func appendSingleNumEq(preds []CompressedPredicate, col int, ct columnbatch.ColType, isInt bool, iv int64, fv float64) ([]CompressedPredicate, bool) {
	if ct == columnbatch.TypeFloat64 || !isInt {
		if math.IsNaN(fv) {
			return preds, false
		}
		return append(preds, CompressedPredicate{Kind: PredFloat64Range, Col: col, LoF64: fv, HiF64: fv, HasLo: true, HasHi: true}), true
	}
	return append(preds, CompressedPredicate{Kind: PredInt64Range, Col: col, LoI64: iv, HiI64: iv, HasLo: true, HasHi: true}), true
}

func appendNotEqBytesPred(preds []CompressedPredicate, col int, ct columnbatch.ColType, b []byte, arenas *compressedPredArenas) ([]CompressedPredicate, bool) {
	if ct != columnbatch.TypeBytes {
		return preds, false
	}
	return append(preds, CompressedPredicate{Kind: PredBytesNotIn, Col: col, BytesIn: arenas.appendSingleBytes(b)}), true
}

func appendNotEqIntPred(preds []CompressedPredicate, col int, ct columnbatch.ColType, iv int64, arenas *compressedPredArenas) ([]CompressedPredicate, bool) {
	if ct != columnbatch.TypeInt64 && ct != columnbatch.TypeDecimal {
		return preds, false
	}
	return append(preds, CompressedPredicate{Kind: PredInt64NotIn, Col: col, I64In: arenas.appendSingleI64(iv)}), true
}

func appendNotEqBoolPred(preds []CompressedPredicate, col int, ct columnbatch.ColType, bv bool) ([]CompressedPredicate, bool) {
	if ct != columnbatch.TypeBool {
		return preds, false
	}
	return append(preds, CompressedPredicate{Kind: PredBoolEq, Col: col, BoolVal: !bv}), true
}

func appendOrderedHull[T any](lits []scalar, extract func(scalar) (T, bool), less func(a, b T) bool) (lo, hi T, ok bool) {
	for i := range lits {
		v, vok := extract(lits[i])
		if !vok {
			return lo, hi, false
		}
		if i == 0 || less(v, lo) {
			lo = v
		}
		if i == 0 || less(hi, v) {
			hi = v
		}
	}
	return lo, hi, true
}

func appendInHull(preds []CompressedPredicate, col int, ct columnbatch.ColType, lits []scalar) []CompressedPredicate {
	switch lits[0].kind {
	case kindNumber:
		if ct == columnbatch.TypeFloat64 || !lits[0].isInt {
			lo, hi, ok := appendOrderedHull(lits, func(s scalar) (float64, bool) {
				if s.kind != kindNumber {
					return 0, false
				}
				f, fok := s.float64OfNumber()
				return f, fok && !math.IsNaN(f)
			}, func(a, b float64) bool { return a < b })
			if !ok {
				return preds
			}
			return append(preds, CompressedPredicate{Kind: PredFloat64Range, Col: col, LoF64: lo, HiF64: hi, HasLo: true, HasHi: true})
		}
		lo, hi, ok := appendOrderedHull(lits, func(s scalar) (int64, bool) {
			return s.ival, s.kind == kindNumber && s.isInt
		}, func(a, b int64) bool { return a < b })
		if !ok {
			return preds
		}
		return append(preds, CompressedPredicate{Kind: PredInt64Range, Col: col, LoI64: lo, HiI64: hi, HasLo: true, HasHi: true})
	case kindString:
		lo, hi, ok := appendOrderedHull(lits, func(s scalar) ([]byte, bool) {
			if s.kind != kindString {
				return nil, false
			}
			return byteview.Bytes(s.sval), true
		}, func(a, b []byte) bool { return bytes.Compare(a, b) < 0 })
		if !ok {
			return preds
		}
		return append(preds, CompressedPredicate{Kind: PredBytesRange, Col: col, LoBytes: lo, HiBytes: hi, HasLo: true, HasHi: true})
	}
	return preds
}

type compressedPredArenas struct {
	bytesIn [][]byte
	i64In   []int64
}

func (a *compressedPredArenas) appendBytes(lits []scalar) [][]byte {
	start := len(a.bytesIn)
	for i := range lits {
		a.bytesIn = append(a.bytesIn, byteview.Bytes(lits[i].sval))
	}
	return slices.Clip(a.bytesIn[start:])
}

func (a *compressedPredArenas) appendSingleBytes(b []byte) [][]byte {
	start := len(a.bytesIn)
	a.bytesIn = append(a.bytesIn, b)
	return slices.Clip(a.bytesIn[start:])
}

func (a *compressedPredArenas) appendI64(lits []scalar) []int64 {
	start := len(a.i64In)
	for i := range lits {
		a.i64In = append(a.i64In, lits[i].ival)
	}
	return slices.Clip(a.i64In[start:])
}

func (a *compressedPredArenas) appendSingleI64(v int64) []int64 {
	start := len(a.i64In)
	a.i64In = append(a.i64In, v)
	return slices.Clip(a.i64In[start:])
}

func (a *compressedPredArenas) appendScalarInList(preds []CompressedPredicate, col int, ct columnbatch.ColType, lits []scalar, negated bool) ([]CompressedPredicate, bool) {
	switch ct {
	case columnbatch.TypeBytes:
		for i := range lits {
			if lits[i].kind != kindString {
				return preds, false
			}
		}
		kind := PredBytesIn
		if negated {
			kind = PredBytesNotIn
		}
		return append(preds, CompressedPredicate{Kind: kind, Col: col, BytesIn: a.appendBytes(lits)}), true
	case columnbatch.TypeInt64, columnbatch.TypeDecimal:
		for i := range lits {
			if lits[i].kind != kindNumber || !lits[i].isInt {
				return preds, false
			}
		}
		kind := PredInt64In
		if negated {
			kind = PredInt64NotIn
		}
		return append(preds, CompressedPredicate{Kind: kind, Col: col, I64In: a.appendI64(lits)}), true
	default:
		return preds, false
	}
}

func (a *compressedPredArenas) appendASTInList(
	preds []CompressedPredicate,
	col int,
	ct columnbatch.ColType,
	ops []sqlast.Operand,
	negated bool,
	args []any,
) ([]CompressedPredicate, bool) {
	switch ct {
	case columnbatch.TypeBytes:
		start := len(a.bytesIn)
		for _, op := range ops {
			s, ok := resolveASTStr(op, args)
			if !ok {
				clear(a.bytesIn[start:])
				a.bytesIn = a.bytesIn[:start]
				return preds, false
			}
			a.bytesIn = append(a.bytesIn, byteview.Bytes(s))
		}
		kind := PredBytesIn
		if negated {
			kind = PredBytesNotIn
		}
		return append(preds, CompressedPredicate{Kind: kind, Col: col, BytesIn: slices.Clip(a.bytesIn[start:])}), true
	case columnbatch.TypeInt64, columnbatch.TypeDecimal:
		start := len(a.i64In)
		for _, op := range ops {
			isInt, iv, _, ok := resolveASTNum(op, args)
			if !ok || !isInt {
				a.i64In = a.i64In[:start]
				return preds, false
			}
			a.i64In = append(a.i64In, iv)
		}
		kind := PredInt64In
		if negated {
			kind = PredInt64NotIn
		}
		return append(preds, CompressedPredicate{Kind: kind, Col: col, I64In: slices.Clip(a.i64In[start:])}), true
	default:
		return preds, false
	}
}

type planPredExtractor struct {
	preds        []CompressedPredicate
	arenas       compressedPredArenas
	valuePaths   []compiledPath
	colNames     []string
	schema       *ColumnarSchema
	hasUnhandled bool
	alwaysFalse  bool
}

func (x *planPredExtractor) colIdx(pathCol int) (int, columnbatch.ColType, bool) {
	if pathCol < 0 || pathCol >= len(x.valuePaths) || !x.valuePaths[pathCol].topLevel {
		return -1, columnbatch.TypeDynamic, false
	}
	name := x.valuePaths[pathCol].name
	idx := -1
	if x.schema != nil && len(x.schema.Columns) == len(x.colNames) {
		idx = x.schema.IndexOf(name)
	} else {
		for i, cn := range x.colNames {
			if cn == name {
				idx = i
				break
			}
		}
	}
	if idx < 0 {
		return -1, columnbatch.TypeDynamic, false
	}
	return idx, x.schema.TypeAt(idx), true
}

func hasSiblingNotNull(kids []*compiledPredicate, col int) bool {
	for _, k := range kids {
		if k != nil && k.kind == predNot && len(k.kids) == 1 && k.kids[0] != nil &&
			k.kids[0].kind == predIsNull && k.kids[0].col == col {
			return true
		}
	}
	return false
}

func (x *planPredExtractor) walk(n *compiledPredicate, andSiblings []*compiledPredicate) {
	if n == nil || x.alwaysFalse {
		return
	}
	if n.sem != semanticDefault {
		x.hasUnhandled = true
		return
	}
	switch n.kind {
	case predAnd:
		for _, kid := range n.kids {
			x.walk(kid, n.kids)
		}
	case predOr:
		if folded, ok := tryFoldSameColOrPred(n, x.colIdx, &x.arenas); ok {
			x.preds = append(x.preds, folded)
			return
		}
		x.hasUnhandled = true
	case predIsNull:
		ci, _, ok := x.colIdx(n.col)
		if !ok {
			x.hasUnhandled = true
			return
		}
		x.preds = append(x.preds, CompressedPredicate{Kind: PredIsNull, Col: ci})
	case predNot:
		x.walkNot(n, andSiblings)
	case predCmp:
		x.walkCmp(n)
	case predLike:
		ci, _, ok := x.colIdx(n.col)
		if !ok {
			x.hasUnhandled = true
			return
		}
		x.preds = appendBytesLikePred(x.preds, ci, n.pattern, n.insensitive)
	case predIn:
		x.walkIn(n)
	default:
		x.hasUnhandled = true
	}
}

func (x *planPredExtractor) walkNot(n *compiledPredicate, andSiblings []*compiledPredicate) {
	if len(n.kids) != 1 || n.kids[0] == nil || n.kids[0].sem != semanticDefault {
		x.hasUnhandled = true
		return
	}
	kid := n.kids[0]
	if kid.kind == predIsNull {
		ci, _, ok := x.colIdx(kid.col)
		if !ok {
			x.hasUnhandled = true
			return
		}
		x.preds = append(x.preds, CompressedPredicate{Kind: PredIsNotNull, Col: ci})
		return
	}
	if kid.kind == predIn && hasSiblingNotNull(andSiblings, kid.col) &&
		len(kid.lits) >= 1 && len(kid.lits) <= maxCompressedInList {
		ci, ct, ok := x.colIdx(kid.col)
		if !ok {
			x.hasUnhandled = true
			return
		}
		if next, ok := x.arenas.appendScalarInList(x.preds, ci, ct, kid.lits, true); ok {
			x.preds = next
			return
		}
	}
	x.hasUnhandled = true
}

func (x *planPredExtractor) walkCmp(n *compiledPredicate) {
	ci, ct, ok := x.colIdx(n.col)
	if !ok {
		x.hasUnhandled = true
		return
	}
	if n.op == Ne {
		var okNe bool
		switch n.lit.kind {
		case kindString:
			x.preds, okNe = appendNotEqBytesPred(x.preds, ci, ct, byteview.Bytes(n.lit.sval), &x.arenas)
		case kindNumber:
			if n.lit.isInt {
				x.preds, okNe = appendNotEqIntPred(x.preds, ci, ct, n.lit.ival, &x.arenas)
			}
		case kindBool:
			x.preds, okNe = appendNotEqBoolPred(x.preds, ci, ct, n.lit.bval)
		}
		if !okNe {
			x.hasUnhandled = true
		}
		return
	}
	switch n.lit.kind {
	case kindNumber:
		fv, fok := n.lit.float64OfNumber()
		if (ct == columnbatch.TypeFloat64 || !n.lit.isInt) && (!fok || math.IsNaN(fv)) {
			x.hasUnhandled = true
			return
		}
		var uh, af bool
		x.preds, uh, af = appendTypedRangePred(x.preds, ci, ct, n.lit.isInt, n.lit.ival, fv, n.op)
		x.alwaysFalse = x.alwaysFalse || af
		x.hasUnhandled = x.hasUnhandled || uh
	case kindString:
		var uh bool
		x.preds, uh = appendBytesCmpPred(x.preds, ci, n.op, byteview.Bytes(n.lit.sval))
		x.hasUnhandled = x.hasUnhandled || uh
	case kindBool:
		if n.op == Eq && ct == columnbatch.TypeBool {
			x.preds = append(x.preds, CompressedPredicate{Kind: PredBoolEq, Col: ci, BoolVal: n.lit.bval})
			return
		}
		if n.op == Eq {
			x.preds = append(x.preds, CompressedPredicate{Kind: PredBoolEq, Col: ci, BoolVal: n.lit.bval})
		}
		x.hasUnhandled = true
	default:
		x.hasUnhandled = true
	}
}

func (x *planPredExtractor) walkIn(n *compiledPredicate) {
	ci, ct, ok := x.colIdx(n.col)
	if !ok || len(n.lits) == 0 {
		x.hasUnhandled = true
		return
	}
	if len(n.lits) == 1 {
		lit := n.lits[0]
		switch lit.kind {
		case kindNumber:
			fv, fok := lit.float64OfNumber()
			if !fok && (ct == columnbatch.TypeFloat64 || !lit.isInt) {
				break
			}
			if next, ok := appendSingleNumEq(x.preds, ci, ct, lit.isInt, lit.ival, fv); ok {
				x.preds = next
				return
			}
		case kindString:
			x.preds = append(x.preds, CompressedPredicate{Kind: PredBytesEq, Col: ci, BytesVal: byteview.Bytes(lit.sval)})
			return
		}
	}
	if len(n.lits) > 1 && len(n.lits) <= maxCompressedInList {
		if next, ok := x.arenas.appendScalarInList(x.preds, ci, ct, n.lits, false); ok {
			x.preds = next
			return
		}
	}
	// Multi-element IN: push min/max hull for sound block skip pruning & range narrowing; keep exact IN check in residual.
	x.hasUnhandled = true
	x.preds = appendInHull(x.preds, ci, ct, n.lits)
}

// extractCompressedPredicatesInto extracts conjunctive (AND) filter predicates
// from a compiled query plan into CompressedPredicate descriptors for WSK1/VTT1
// block skip pruning and Lane 1 zero-decompression stripe operators.
// hasUnhandled is true whenever any part of where still requires exact row-level
// evaluation via compiledPredicate.evalColumnar after compressed pre-filtering.
// alwaysFalse is true when conjunctive bounds are provably contradictory.
func extractCompressedPredicatesInto(
	dst []CompressedPredicate,
	bytesIn [][]byte,
	i64In []int64,
	where *compiledPredicate,
	valuePaths []compiledPath,
	colNames []string,
	schema *ColumnarSchema,
) (preds []CompressedPredicate, outBytes [][]byte, outI64 []int64, hasUnhandled bool, alwaysFalse bool) {
	x := planPredExtractor{
		preds:      dst[:0],
		arenas:     compressedPredArenas{bytesIn: bytesIn[:0], i64In: i64In[:0]},
		valuePaths: valuePaths,
		colNames:   colNames,
		schema:     schema,
	}
	if where == nil || len(colNames) == 0 {
		return x.preds, x.arenas.bytesIn, x.arenas.i64In, false, false
	}
	x.walk(where, nil)
	return x.preds, x.arenas.bytesIn, x.arenas.i64In, x.hasUnhandled, x.alwaysFalse
}

// compressedNumber reads a number as an integer if it is one.
func compressedNumber(text string) (isInt bool, iv int64, fv float64, ok bool) {
	if v, err := strconv.ParseInt(text, 10, 64); err == nil {
		return true, v, float64(v), true
	}
	f, err := strconv.ParseFloat(text, 64)
	if err != nil || math.IsNaN(f) {
		return false, 0, 0, false
	}
	return false, 0, f, true
}

func resolveASTNum(op sqlast.Operand, args []any) (isInt bool, iv int64, fv float64, ok bool) {
	switch op.Kind {
	case sqlast.OperandNumber:
		return compressedNumber(op.Text)
	case sqlast.OperandParam:
		if op.Ordinal < 0 || op.Ordinal >= len(args) {
			return false, 0, 0, false
		}
		switch v := args[op.Ordinal].(type) {
		case int:
			return true, int64(v), float64(v), true
		case int64:
			return true, v, float64(v), true
		case int32:
			return true, int64(v), float64(v), true
		case float64:
			if math.IsNaN(v) {
				return false, 0, 0, false
			}
			return false, 0, v, true
		case Number:
			return compressedNumber(string(v))
		case *Number:
			if v != nil {
				return compressedNumber(string(*v))
			}
		case *int64:
			if v != nil {
				return true, *v, float64(*v), true
			}
		}
	}
	return false, 0, 0, false
}

func resolveASTStr(op sqlast.Operand, args []any) (string, bool) {
	switch op.Kind {
	case sqlast.OperandString:
		return op.Text, true
	case sqlast.OperandParam:
		if op.Ordinal < 0 || op.Ordinal >= len(args) {
			return "", false
		}
		switch v := args[op.Ordinal].(type) {
		case string:
			return v, true
		case *string:
			if v != nil {
				return *v, true
			}
		}
	}
	return "", false
}

func resolveASTBool(op sqlast.Operand, args []any) (bool, bool) {
	switch op.Kind {
	case sqlast.OperandBool:
		return op.Bool, true
	case sqlast.OperandParam:
		if op.Ordinal < 0 || op.Ordinal >= len(args) {
			return false, false
		}
		switch v := args[op.Ordinal].(type) {
		case bool:
			return v, true
		case *bool:
			if v != nil {
				return *v, true
			}
		}
	}
	return false, false
}

type astPredExtractor struct {
	preds        []CompressedPredicate
	arenas       *compressedPredArenas
	schema       *ColumnarSchema
	args         []any
	hasUnhandled bool
	alwaysFalse  bool
}

func (x *astPredExtractor) colIdx(p *sqlast.PathExpr) (int, columnbatch.ColType, bool) {
	if p == nil || len(p.Segments) != 1 || p.Segments[0].Key == "" {
		return -1, columnbatch.TypeDynamic, false
	}
	ci := x.schema.IndexOf(p.Segments[0].Key)
	if ci < 0 {
		return -1, columnbatch.TypeDynamic, false
	}
	return ci, x.schema.TypeAt(ci), true
}

func (x *astPredExtractor) walk(e *sqlast.Expr) {
	if e == nil || x.alwaysFalse {
		return
	}
	if e.Negated && e.Kind != sqlast.ExprAnd && e.Kind != sqlast.ExprIsNull && e.Kind != sqlast.ExprIn {
		x.hasUnhandled = true
		return
	}
	switch e.Kind {
	case sqlast.ExprAnd:
		if e.Negated {
			x.hasUnhandled = true
			return
		}
		for _, kid := range e.Kids {
			x.walk(kid)
		}
	case sqlast.ExprOr:
		if e.Negated {
			x.hasUnhandled = true
			return
		}
		if folded, ok := tryFoldASTSameColOrPred(e, x.colIdx, x.args, x.arenas); ok {
			x.preds = append(x.preds, folded)
			return
		}
		x.hasUnhandled = true
	case sqlast.ExprIsNull:
		ci, _, ok := x.colIdx(e.Path)
		if !ok {
			x.hasUnhandled = true
			return
		}
		kind := PredIsNull
		if e.Negated {
			kind = PredIsNotNull
		}
		x.preds = append(x.preds, CompressedPredicate{Kind: kind, Col: ci})
	case sqlast.ExprCompare:
		x.walkCmp(e)
	case sqlast.ExprBetween:
		x.walkBetween(e)
	case sqlast.ExprLike:
		ci, ct, ok := x.colIdx(e.Path)
		if !ok || ct != columnbatch.TypeBytes {
			x.hasUnhandled = true
			return
		}
		pat, pok := resolveASTStr(e.Value, x.args)
		if !pok {
			x.hasUnhandled = true
			return
		}
		x.preds = appendBytesLikePred(x.preds, ci, pat, e.Insensitive)
	case sqlast.ExprIn:
		x.walkIn(e)
	default:
		x.hasUnhandled = true
	}
}

func (x *astPredExtractor) walkCmp(e *sqlast.Expr) {
	if e.RightPath != nil || e.ScalarLeft != nil || e.ScalarRight != nil || e.Subquery != nil || e.Agg != sqlast.AggNone {
		x.hasUnhandled = true
		return
	}
	ci, ct, ok := x.colIdx(e.Path)
	if !ok {
		x.hasUnhandled = true
		return
	}
	if e.Op == sqlast.OpNe {
		if isInt, iv, _, nok := resolveASTNum(e.Value, x.args); nok && isInt {
			if next, okNe := appendNotEqIntPred(x.preds, ci, ct, iv, x.arenas); okNe {
				x.preds = next
				return
			}
		} else if s, sok := resolveASTStr(e.Value, x.args); sok {
			if next, okNe := appendNotEqBytesPred(x.preds, ci, ct, byteview.Bytes(s), x.arenas); okNe {
				x.preds = next
				return
			}
		} else if bv, bok := resolveASTBool(e.Value, x.args); bok {
			if next, okNe := appendNotEqBoolPred(x.preds, ci, ct, bv); okNe {
				x.preds = next
				return
			}
		}
		x.hasUnhandled = true
		return
	}
	qOp, opOK := sqlOpToQueryOp(e.Op)
	if !opOK {
		x.hasUnhandled = true
		return
	}
	if isInt, iv, fv, nok := resolveASTNum(e.Value, x.args); nok {
		if (ct == columnbatch.TypeInt64 || ct == columnbatch.TypeDecimal) && !isInt {
			x.hasUnhandled = true
			return
		}
		if ct != columnbatch.TypeInt64 && ct != columnbatch.TypeDecimal && ct != columnbatch.TypeFloat64 {
			x.hasUnhandled = true
			return
		}
		var uh, af bool
		x.preds, uh, af = appendTypedRangePred(x.preds, ci, ct, isInt, iv, fv, qOp)
		x.alwaysFalse = x.alwaysFalse || af
		x.hasUnhandled = x.hasUnhandled || uh
		return
	}
	if s, sok := resolveASTStr(e.Value, x.args); sok && ct == columnbatch.TypeBytes {
		var uh bool
		x.preds, uh = appendBytesCmpPred(x.preds, ci, qOp, byteview.Bytes(s))
		x.hasUnhandled = x.hasUnhandled || uh
		return
	}
	if bv, bok := resolveASTBool(e.Value, x.args); bok && ct == columnbatch.TypeBool && qOp == Eq {
		x.preds = append(x.preds, CompressedPredicate{Kind: PredBoolEq, Col: ci, BoolVal: bv})
		return
	}
	x.hasUnhandled = true
}

func (x *astPredExtractor) walkBetween(e *sqlast.Expr) {
	if len(e.List) != 2 || e.ScalarLeft != nil {
		x.hasUnhandled = true
		return
	}
	ci, ct, ok := x.colIdx(e.Path)
	if !ok {
		x.hasUnhandled = true
		return
	}
	li, liv, lfv, lok := resolveASTNum(e.List[0], x.args)
	hi, hiv, hfv, hok := resolveASTNum(e.List[1], x.args)
	if lok && hok {
		if (ct == columnbatch.TypeInt64 || ct == columnbatch.TypeDecimal) && li && hi {
			if liv > hiv {
				x.alwaysFalse = true
				return
			}
			x.preds = append(x.preds, CompressedPredicate{Kind: PredInt64Range, Col: ci, LoI64: liv, HiI64: hiv, HasLo: true, HasHi: true})
			return
		}
		if ct == columnbatch.TypeFloat64 {
			if lfv > hfv {
				x.alwaysFalse = true
				return
			}
			x.preds = append(x.preds, CompressedPredicate{Kind: PredFloat64Range, Col: ci, LoF64: lfv, HiF64: hfv, HasLo: true, HasHi: true})
			return
		}
	}
	x.hasUnhandled = true
}

func (x *astPredExtractor) walkIn(e *sqlast.Expr) {
	if len(e.List) == 0 || len(e.List) > maxCompressedInList || e.Subquery != nil {
		x.hasUnhandled = true
		return
	}
	ci, ct, ok := x.colIdx(e.Path)
	if !ok {
		x.hasUnhandled = true
		return
	}
	if e.Negated {
		// SQL 3VL: any NULL inside NOT IN list yields no matching rows.
		for _, op := range e.List {
			if op.Kind == sqlast.OperandNull || (op.Kind == sqlast.OperandParam && (op.Ordinal < 0 || op.Ordinal >= len(x.args) || x.args[op.Ordinal] == nil)) {
				x.alwaysFalse = true
				return
			}
		}
	} else if len(e.List) == 1 {
		if isInt, iv, fv, nok := resolveASTNum(e.List[0], x.args); nok {
			if ((ct == columnbatch.TypeInt64 || ct == columnbatch.TypeDecimal) && isInt) || ct == columnbatch.TypeFloat64 {
				x.preds, _ = appendSingleNumEq(x.preds, ci, ct, isInt, iv, fv)
				return
			}
		} else if s, sok := resolveASTStr(e.List[0], x.args); sok && ct == columnbatch.TypeBytes {
			x.preds = append(x.preds, CompressedPredicate{Kind: PredBytesEq, Col: ci, BytesVal: byteview.Bytes(s)})
			return
		}
		x.hasUnhandled = true
		return
	}
	next, ok := x.arenas.appendASTInList(x.preds, ci, ct, e.List, e.Negated, x.args)
	if !ok {
		x.hasUnhandled = true
		return
	}
	x.preds = next
}

// extractASTCompressedPreds extracts conjunctive (AND) filter predicates from a
// SQL AST WHERE clause into CompressedPredicate descriptors.
func (ms *tbMergeScratch) extractASTCompressedPreds(
	where *sqlast.Expr,
	schema *ColumnarSchema,
	args []any,
) (preds []CompressedPredicate, hasUnhandled bool, alwaysFalse bool) {
	preds = ms.preds[:0]
	if where == nil {
		return preds, false, false
	}
	if schema == nil {
		return preds, true, false
	}
	x := astPredExtractor{
		preds:  preds,
		arenas: &ms.predArenas,
		schema: schema,
		args:   args,
	}
	x.walk(where)
	return x.preds, x.hasUnhandled, x.alwaysFalse
}

type sameColOrFoldState struct {
	physCol    int
	ct         columnbatch.ColType
	bytesStart int
	i64Start   int
	count      int
}

func newSameColOrFoldState(arenas *compressedPredArenas) sameColOrFoldState {
	return sameColOrFoldState{
		physCol:    -1,
		bytesStart: len(arenas.bytesIn),
		i64Start:   len(arenas.i64In),
	}
}

func (st *sameColOrFoldState) bindCol(ci int, cType columnbatch.ColType) bool {
	if cType != columnbatch.TypeBytes && cType != columnbatch.TypeInt64 && cType != columnbatch.TypeDecimal {
		return false
	}
	if st.physCol < 0 {
		st.physCol, st.ct = ci, cType
		return true
	}
	return ci == st.physCol
}

func (st *sameColOrFoldState) addBytes(arenas *compressedPredArenas, b []byte) bool {
	if st.ct != columnbatch.TypeBytes || st.count >= maxCompressedInList {
		return false
	}
	arenas.bytesIn = append(arenas.bytesIn, b)
	st.count++
	return true
}

func (st *sameColOrFoldState) addInt(arenas *compressedPredArenas, v int64) bool {
	if (st.ct != columnbatch.TypeInt64 && st.ct != columnbatch.TypeDecimal) || st.count >= maxCompressedInList {
		return false
	}
	arenas.i64In = append(arenas.i64In, v)
	st.count++
	return true
}

func (st *sameColOrFoldState) rollback(arenas *compressedPredArenas) (CompressedPredicate, bool) {
	clear(arenas.bytesIn[st.bytesStart:])
	arenas.bytesIn = arenas.bytesIn[:st.bytesStart]
	arenas.i64In = arenas.i64In[:st.i64Start]
	return CompressedPredicate{}, false
}

func (st *sameColOrFoldState) finish(arenas *compressedPredArenas) (CompressedPredicate, bool) {
	if st.count == 0 {
		return st.rollback(arenas)
	}
	if st.ct == columnbatch.TypeBytes {
		if st.count == 1 {
			b := arenas.bytesIn[st.bytesStart]
			arenas.bytesIn[st.bytesStart] = nil
			arenas.bytesIn = arenas.bytesIn[:st.bytesStart]
			return CompressedPredicate{Kind: PredBytesEq, Col: st.physCol, BytesVal: b}, true
		}
		return CompressedPredicate{Kind: PredBytesIn, Col: st.physCol, BytesIn: slices.Clip(arenas.bytesIn[st.bytesStart:])}, true
	}
	if st.count == 1 {
		v := arenas.i64In[st.i64Start]
		arenas.i64In = arenas.i64In[:st.i64Start]
		return CompressedPredicate{Kind: PredInt64Range, Col: st.physCol, LoI64: v, HiI64: v, HasLo: true, HasHi: true}, true
	}
	return CompressedPredicate{Kind: PredInt64In, Col: st.physCol, I64In: slices.Clip(arenas.i64In[st.i64Start:])}, true
}

// tryFoldSameColOrPred folds a nested OR tree of non-null equality/IN leaves
// on the exact same column into a single compressed IN/Eq predicate using arenas
// for 0 allocs/op warm. Returns (zero, false) for any mixed-column, NULL, range,
// negated, non-default semantic, or > maxCompressedInList tree so SQL 3VL stays exact.
func tryFoldSameColOrPred(
	root *compiledPredicate,
	colIdx func(int) (int, columnbatch.ColType, bool),
	arenas *compressedPredArenas,
) (CompressedPredicate, bool) {
	if root == nil || root.kind != predOr || root.sem != semanticDefault || len(root.kids) == 0 {
		return CompressedPredicate{}, false
	}
	targetCol := -1
	st := newSameColOrFoldState(arenas)
	checkCol := func(col int) bool {
		if targetCol >= 0 {
			return col == targetCol
		}
		ci, cType, ok := colIdx(col)
		if !ok || !st.bindCol(ci, cType) {
			return false
		}
		targetCol = col
		return true
	}
	addLit := func(lit scalar) bool {
		if st.ct == columnbatch.TypeBytes {
			return lit.kind == kindString && st.addBytes(arenas, byteview.Bytes(lit.sval))
		}
		return lit.kind == kindNumber && lit.isInt && st.addInt(arenas, lit.ival)
	}
	var visit func(n *compiledPredicate) bool
	visit = func(n *compiledPredicate) bool {
		if n == nil || n.sem != semanticDefault {
			return false
		}
		switch n.kind {
		case predOr:
			if len(n.kids) == 0 {
				return false
			}
			for _, kid := range n.kids {
				if !visit(kid) {
					return false
				}
			}
			return true
		case predCmp:
			return n.op == Eq && checkCol(n.col) && addLit(n.lit)
		case predIn:
			if len(n.lits) == 0 || !checkCol(n.col) {
				return false
			}
			for i := range n.lits {
				if !addLit(n.lits[i]) {
					return false
				}
			}
			return true
		default:
			return false
		}
	}
	if !visit(root) {
		return st.rollback(arenas)
	}
	return st.finish(arenas)
}

func tryFoldASTSameColOrPred(
	root *sqlast.Expr,
	colIdx func(*sqlast.PathExpr) (int, columnbatch.ColType, bool),
	args []any,
	arenas *compressedPredArenas,
) (CompressedPredicate, bool) {
	if root == nil || root.Kind != sqlast.ExprOr || root.Negated || len(root.Kids) == 0 {
		return CompressedPredicate{}, false
	}
	st := newSameColOrFoldState(arenas)
	checkCol := func(p *sqlast.PathExpr) bool {
		ci, cType, ok := colIdx(p)
		return ok && st.bindCol(ci, cType)
	}
	addOp := func(op sqlast.Operand) bool {
		if st.ct == columnbatch.TypeBytes {
			s, ok := resolveASTStr(op, args)
			return ok && st.addBytes(arenas, byteview.Bytes(s))
		}
		isInt, iv, _, ok := resolveASTNum(op, args)
		return ok && isInt && st.addInt(arenas, iv)
	}
	var visit func(e *sqlast.Expr) bool
	visit = func(e *sqlast.Expr) bool {
		if e == nil || e.Negated {
			return false
		}
		switch e.Kind {
		case sqlast.ExprOr:
			if len(e.Kids) == 0 {
				return false
			}
			for _, kid := range e.Kids {
				if !visit(kid) {
					return false
				}
			}
			return true
		case sqlast.ExprCompare:
			if e.Op != sqlast.OpEq || e.RightPath != nil || e.ScalarLeft != nil || e.ScalarRight != nil || e.Subquery != nil || e.Agg != sqlast.AggNone {
				return false
			}
			return checkCol(e.Path) && addOp(e.Value)
		case sqlast.ExprIn:
			if len(e.List) == 0 || e.Subquery != nil || !checkCol(e.Path) {
				return false
			}
			for _, op := range e.List {
				if !addOp(op) {
					return false
				}
			}
			return true
		default:
			return false
		}
	}
	if !visit(root) {
		return st.rollback(arenas)
	}
	return st.finish(arenas)
}
