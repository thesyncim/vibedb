package driver

import (
	"errors"
	"math"
	"strconv"
	"strings"

	"github.com/thesyncim/vibecodec/columnbatch"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
)

func (t *table) resolveTopLevelColumnIndex(p *sqlast.PathExpr) (int, bool) {
	if t == nil || p == nil || len(p.Segments) != 1 || p.Segments[0].IsIndex {
		return -1, false
	}
	idx := findColumnarColIndex(t.columnarCols, p.Segments[0].Key)
	return idx, idx >= 0
}

func derefParamArg(op sqlast.Operand, args []any) (any, bool) {
	if op.Ordinal < 0 || op.Ordinal >= len(args) || args[op.Ordinal] == nil {
		return nil, false
	}
	switch v := args[op.Ordinal].(type) {
	case *int64:
		if v == nil {
			return nil, false
		}
		return *v, true
	case *int:
		if v == nil {
			return nil, false
		}
		return *v, true
	case *int32:
		if v == nil {
			return nil, false
		}
		return *v, true
	case *uint32:
		if v == nil {
			return nil, false
		}
		return *v, true
	case *float64:
		if v == nil {
			return nil, false
		}
		return *v, true
	case *float32:
		if v == nil {
			return nil, false
		}
		return *v, true
	case *query.Number:
		if v == nil {
			return nil, false
		}
		return *v, true
	case *string:
		if v == nil {
			return nil, false
		}
		return *v, true
	case *bool:
		if v == nil {
			return nil, false
		}
		return *v, true
	case *[]byte:
		if v == nil {
			return nil, false
		}
		return *v, true
	default:
		return args[op.Ordinal], true
	}
}

func parseOperandInt64(op sqlast.Operand, args []any) (int64, bool) {
	switch op.Kind {
	case sqlast.OperandNumber:
		v, err := strconv.ParseInt(strings.TrimSpace(op.Text), 10, 64)
		return v, err == nil
	case sqlast.OperandParam:
		raw, ok := derefParamArg(op, args)
		if !ok {
			return 0, false
		}
		switch v := raw.(type) {
		case int64:
			return v, true
		case int:
			return int64(v), true
		case int32:
			return int64(v), true
		case uint32:
			return int64(v), true
		case query.Number:
			n, err := strconv.ParseInt(strings.TrimSpace(string(v)), 10, 64)
			return n, err == nil
		}
	}
	return 0, false
}

func parseOperandFloat64(op sqlast.Operand, args []any) (float64, bool) {
	switch op.Kind {
	case sqlast.OperandNumber:
		f, err := strconv.ParseFloat(strings.TrimSpace(op.Text), 64)
		return f, err == nil && !math.IsNaN(f)
	case sqlast.OperandParam:
		raw, ok := derefParamArg(op, args)
		if !ok {
			return 0, false
		}
		switch v := raw.(type) {
		case float64:
			return v, !math.IsNaN(v)
		case float32:
			f := float64(v)
			return f, !math.IsNaN(f)
		case int64:
			return float64(v), true
		case int:
			return float64(v), true
		case int32:
			return float64(v), true
		case uint32:
			return float64(v), true
		case query.Number:
			f, err := strconv.ParseFloat(strings.TrimSpace(string(v)), 64)
			return f, err == nil && !math.IsNaN(f)
		}
	}
	return 0, false
}

func parseOperandString(op sqlast.Operand, args []any) (string, bool) {
	switch op.Kind {
	case sqlast.OperandString:
		return op.Text, true
	case sqlast.OperandParam:
		raw, ok := derefParamArg(op, args)
		if !ok {
			return "", false
		}
		switch v := raw.(type) {
		case string:
			return v, true
		case []byte:
			return string(v), true
		}
	}
	return "", false
}

func parseOperandBool(op sqlast.Operand, args []any) (bool, bool) {
	switch op.Kind {
	case sqlast.OperandBool:
		return op.Bool, true
	case sqlast.OperandParam:
		raw, ok := derefParamArg(op, args)
		if !ok {
			return false, false
		}
		switch v := raw.(type) {
		case bool:
			return v, true
		}
	}
	return false, false
}

type columnarJoinScratch struct {
	factSnap     durable.Snapshot
	dimSnap      durable.Snapshot
	factPartPool []*durable.Snapshot
	dimPartPool  []*durable.Snapshot
	factSnaps    []*durable.Snapshot
	dimSnaps     []*durable.Snapshot
	preds        [2][]query.CompressedPredicate
	tmpPreds     [2][]query.CompressedPredicate
	outputs      []query.CompressedJoinOutput
	orders       []query.CompressedJoinOrder
	bytesBuf     []byte
	bytesSlices  [][]byte
	i64Slices    []int64
}

func (c *conn) ensureColJoin() *columnarJoinScratch {
	if c.colJoin == nil {
		c.colJoin = new(columnarJoinScratch)
	}
	return c.colJoin
}

func (sc *columnarJoinScratch) reset() {
	sc.factSnaps = sc.factSnaps[:0]
	sc.dimSnaps = sc.dimSnaps[:0]
	sc.preds[0] = sc.preds[0][:0]
	sc.preds[1] = sc.preds[1][:0]
	sc.tmpPreds[0] = sc.tmpPreds[0][:0]
	sc.tmpPreds[1] = sc.tmpPreds[1][:0]
	sc.outputs = sc.outputs[:0]
	sc.orders = sc.orders[:0]
	sc.bytesBuf = sc.bytesBuf[:0]
	sc.bytesSlices = sc.bytesSlices[:0]
	sc.i64Slices = sc.i64Slices[:0]
}

func (sc *columnarJoinScratch) closeSnapshots() error {
	var err error
	err = errors.Join(err, sc.factSnap.Close(), sc.dimSnap.Close())
	for _, sn := range sc.factPartPool {
		err = errors.Join(err, sn.Close())
	}
	for _, sn := range sc.dimPartPool {
		err = errors.Join(err, sn.Close())
	}
	return err
}

func (sc *columnarJoinScratch) copyString(s string) []byte {
	start := len(sc.bytesBuf)
	sc.bytesBuf = append(sc.bytesBuf, s...)
	return sc.bytesBuf[start:len(sc.bytesBuf)]
}

func (sc *columnarJoinScratch) singleBytes(b []byte) [][]byte {
	start := len(sc.bytesSlices)
	sc.bytesSlices = append(sc.bytesSlices, b)
	return sc.bytesSlices[start:len(sc.bytesSlices)]
}

func (sc *columnarJoinScratch) singleI64(v int64) []int64 {
	start := len(sc.i64Slices)
	sc.i64Slices = append(sc.i64Slices, v)
	return sc.i64Slices[start:len(sc.i64Slices)]
}

func (sc *columnarJoinScratch) appendBytesList(list []sqlast.Operand, args []any) ([][]byte, bool) {
	start := len(sc.bytesSlices)
	for _, op := range list {
		sv, ok := parseOperandString(op, args)
		if !ok {
			return nil, false
		}
		sc.bytesSlices = append(sc.bytesSlices, sc.copyString(sv))
	}
	return sc.bytesSlices[start:], true
}

func (sc *columnarJoinScratch) appendI64List(list []sqlast.Operand, args []any) ([]int64, bool) {
	start := len(sc.i64Slices)
	for _, op := range list {
		v, ok := parseOperandInt64(op, args)
		if !ok {
			return nil, false
		}
		sc.i64Slices = append(sc.i64Slices, v)
	}
	return sc.i64Slices[start:], true
}

func extractJoinCompressedPreds(
	where *sqlast.Expr,
	tbls [2]*table,
	args []any,
	sc *columnarJoinScratch,
	preds *[2][]query.CompressedPredicate,
) bool {
	if where == nil {
		return true
	}
	saved0, saved1 := len(preds[0]), len(preds[1])
	var walk func(e *sqlast.Expr) bool
	walk = func(e *sqlast.Expr) bool {
		if e == nil {
			return true
		}
		if e.Kind == sqlast.ExprAnd {
			for _, kid := range e.Kids {
				if !walk(kid) {
					return false
				}
			}
			return true
		}
		if e.RightPath != nil || e.Subquery != nil || e.Path == nil || e.ScalarLeft != nil || e.ScalarRight != nil {
			return false
		}
		if e.Negated && e.Kind != sqlast.ExprIsNull && e.Kind != sqlast.ExprIn {
			return false
		}
		src := e.Path.Source
		if src != 0 && src != 1 {
			return false
		}
		t := tbls[src]
		ci, cok := t.resolveTopLevelColumnIndex(e.Path)
		if !cok {
			return false
		}
		ct := t.columnarCols[ci].Type
		isIntLike := ct == columnbatch.TypeInt64 || (ct == columnbatch.TypeDecimal && t.columnarCols[ci].Scale == 0)
		switch e.Kind {
		case sqlast.ExprIsNull:
			kind := query.PredIsNull
			if e.Negated {
				kind = query.PredIsNotNull
			}
			preds[src] = append(preds[src], query.CompressedPredicate{Kind: kind, Col: ci})
			return true
		case sqlast.ExprCompare:
			return extractJoinComparePred(e, ct, isIntLike, ci, src, args, sc, preds)
		case sqlast.ExprBetween:
			return extractJoinBetweenPred(e, ct, isIntLike, ci, src, args, sc, preds)
		case sqlast.ExprLike:
			if ct != columnbatch.TypeBytes {
				return false
			}
			pat, pok := parseOperandString(e.Value, args)
			if !pok {
				return false
			}
			preds[src] = append(preds[src], query.CompressedPredicate{
				Kind:            query.PredBytesLike,
				Col:             ci,
				Pattern:         pat,
				PatternBytes:    sc.copyString(pat),
				CaseInsensitive: e.Insensitive,
			})
			return true
		case sqlast.ExprIn:
			return extractJoinInPred(e, ct, isIntLike, ci, src, args, sc, preds)
		default:
			return false
		}
	}
	if !walk(where) {
		preds[0] = preds[0][:saved0]
		preds[1] = preds[1][:saved1]
		return false
	}
	return true
}

func extractJoinComparePred(
	e *sqlast.Expr,
	ct columnbatch.ColType,
	isIntLike bool,
	ci, src int,
	args []any,
	sc *columnarJoinScratch,
	preds *[2][]query.CompressedPredicate,
) bool {
	switch {
	case isIntLike:
		v, ok := parseOperandInt64(e.Value, args)
		if !ok {
			return false
		}
		var pred query.CompressedPredicate
		switch e.Op {
		case sqlast.OpEq:
			pred = query.CompressedPredicate{Kind: query.PredInt64Range, Col: ci, LoI64: v, HiI64: v, HasLo: true, HasHi: true}
		case sqlast.OpNe:
			pred = query.CompressedPredicate{Kind: query.PredInt64NotIn, Col: ci, I64In: sc.singleI64(v)}
		case sqlast.OpGe:
			pred = query.CompressedPredicate{Kind: query.PredInt64Range, Col: ci, LoI64: v, HasLo: true}
		case sqlast.OpGt:
			if v == math.MaxInt64 {
				return false
			}
			pred = query.CompressedPredicate{Kind: query.PredInt64Range, Col: ci, LoI64: v + 1, HasLo: true}
		case sqlast.OpLe:
			pred = query.CompressedPredicate{Kind: query.PredInt64Range, Col: ci, HiI64: v, HasHi: true}
		case sqlast.OpLt:
			if v == math.MinInt64 {
				return false
			}
			pred = query.CompressedPredicate{Kind: query.PredInt64Range, Col: ci, HiI64: v - 1, HasHi: true}
		default:
			return false
		}
		preds[src] = append(preds[src], pred)
		return true
	case ct == columnbatch.TypeFloat64:
		f, ok := parseOperandFloat64(e.Value, args)
		if !ok {
			return false
		}
		var pred query.CompressedPredicate
		switch e.Op {
		case sqlast.OpEq:
			pred = query.CompressedPredicate{Kind: query.PredFloat64Range, Col: ci, LoF64: f, HiF64: f, HasLo: true, HasHi: true}
		case sqlast.OpGe:
			pred = query.CompressedPredicate{Kind: query.PredFloat64Range, Col: ci, LoF64: f, HasLo: true}
		case sqlast.OpLe:
			pred = query.CompressedPredicate{Kind: query.PredFloat64Range, Col: ci, HiF64: f, HasHi: true}
		default:
			return false
		}
		preds[src] = append(preds[src], pred)
		return true
	case ct == columnbatch.TypeBool:
		if e.Op != sqlast.OpEq && e.Op != sqlast.OpNe {
			return false
		}
		bv, ok := parseOperandBool(e.Value, args)
		if !ok {
			return false
		}
		if e.Op == sqlast.OpNe {
			bv = !bv
		}
		preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredBoolEq, Col: ci, BoolVal: bv})
		return true
	case ct == columnbatch.TypeBytes:
		sv, ok := parseOperandString(e.Value, args)
		if !ok {
			return false
		}
		b := sc.copyString(sv)
		var pred query.CompressedPredicate
		switch e.Op {
		case sqlast.OpEq:
			pred = query.CompressedPredicate{Kind: query.PredBytesEq, Col: ci, BytesVal: b}
		case sqlast.OpNe:
			pred = query.CompressedPredicate{Kind: query.PredBytesNotIn, Col: ci, BytesIn: sc.singleBytes(b)}
		case sqlast.OpGe:
			pred = query.CompressedPredicate{Kind: query.PredBytesRange, Col: ci, LoBytes: b, HasLo: true}
		case sqlast.OpLe:
			pred = query.CompressedPredicate{Kind: query.PredBytesRange, Col: ci, HiBytes: b, HasHi: true}
		default:
			return false
		}
		preds[src] = append(preds[src], pred)
		return true
	default:
		return false
	}
}

func extractJoinBetweenPred(
	e *sqlast.Expr,
	ct columnbatch.ColType,
	isIntLike bool,
	ci, src int,
	args []any,
	sc *columnarJoinScratch,
	preds *[2][]query.CompressedPredicate,
) bool {
	if len(e.List) != 2 {
		return false
	}
	switch {
	case isIntLike:
		lo, okLo := parseOperandInt64(e.List[0], args)
		hi, okHi := parseOperandInt64(e.List[1], args)
		if !okLo || !okHi {
			return false
		}
		preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredInt64Range, Col: ci, LoI64: lo, HiI64: hi, HasLo: true, HasHi: true})
		return true
	case ct == columnbatch.TypeFloat64:
		lo, okLo := parseOperandFloat64(e.List[0], args)
		hi, okHi := parseOperandFloat64(e.List[1], args)
		if !okLo || !okHi {
			return false
		}
		preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredFloat64Range, Col: ci, LoF64: lo, HiF64: hi, HasLo: true, HasHi: true})
		return true
	case ct == columnbatch.TypeBytes:
		lo, okLo := parseOperandString(e.List[0], args)
		hi, okHi := parseOperandString(e.List[1], args)
		if !okLo || !okHi {
			return false
		}
		preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredBytesRange, Col: ci, LoBytes: sc.copyString(lo), HiBytes: sc.copyString(hi), HasLo: true, HasHi: true})
		return true
	default:
		return false
	}
}

func extractJoinInPred(
	e *sqlast.Expr,
	ct columnbatch.ColType,
	isIntLike bool,
	ci, src int,
	args []any,
	sc *columnarJoinScratch,
	preds *[2][]query.CompressedPredicate,
) bool {
	if len(e.List) == 0 || len(e.List) > 64 {
		return false
	}
	// Negated IN declines NULL in list to preserve SQL 3VL via fallback executor.
	switch {
	case ct == columnbatch.TypeBytes:
		if !e.Negated && len(e.List) == 1 {
			sv, ok := parseOperandString(e.List[0], args)
			if !ok {
				return false
			}
			preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredBytesEq, Col: ci, BytesVal: sc.copyString(sv)})
			return true
		}
		vals, ok := sc.appendBytesList(e.List, args)
		if !ok {
			return false
		}
		kind := query.PredBytesIn
		if e.Negated {
			kind = query.PredBytesNotIn
		}
		preds[src] = append(preds[src], query.CompressedPredicate{Kind: kind, Col: ci, BytesIn: vals})
		return true
	case isIntLike:
		if !e.Negated && len(e.List) == 1 {
			v, ok := parseOperandInt64(e.List[0], args)
			if !ok {
				return false
			}
			preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredInt64Range, Col: ci, LoI64: v, HiI64: v, HasLo: true, HasHi: true})
			return true
		}
		vals, ok := sc.appendI64List(e.List, args)
		if !ok {
			return false
		}
		kind := query.PredInt64In
		if e.Negated {
			kind = query.PredInt64NotIn
		}
		preds[src] = append(preds[src], query.CompressedPredicate{Kind: kind, Col: ci, I64In: vals})
		return true
	default:
		return false
	}
}

func extractJoinOnFilterPreds(
	onExpr *sqlast.Expr,
	tbls [2]*table,
	factJoinCol, dimJoinCol int,
	args []any,
	sc *columnarJoinScratch,
	preds *[2][]query.CompressedPredicate,
) bool {
	if onExpr == nil {
		return true
	}
	var onTermsBuf [16]*sqlast.Expr
	onTerms := flattenAndExprs(onExpr, onTermsBuf[:0])
	for _, term := range onTerms {
		if term.Kind == sqlast.ExprCompare && term.Op == sqlast.OpEq && !term.Negated && term.RightPath != nil && term.Subquery == nil {
			ls, lc, lok := resolveJoinSideCol(tbls, term.Path)
			rs, rc, rok := resolveJoinSideCol(tbls, term.RightPath)
			if !lok || !rok || ls == rs {
				return false
			}
			fc, dc := lc, rc
			if ls == 1 {
				fc, dc = rc, lc
			}
			if fc != factJoinCol || dc != dimJoinCol {
				return false
			}
			continue
		}
		if !extractJoinCompressedPreds(term, tbls, args, sc, preds) {
			return false
		}
	}
	return true
}
