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

const maxCompressedInList = 64

func (sc *CompressedExecScratch) mergeSelection(matched []uint32, hasSel bool) bool {
	sc.predSel = matched
	if !hasSel {
		sc.sel = append(sc.sel[:0], matched...)
		return true
	}
	sc.nextSel = intersectSortedU32(sc.nextSel, sc.sel, matched)
	sc.sel, sc.nextSel = sc.nextSel, sc.sel
	return true
}

func appendInt64CmpPred(preds []CompressedPredicate, col int, op Op, v int64) (out []CompressedPredicate, unhandled, alwaysFalse bool) {
	switch op {
	case Eq:
		return append(preds, CompressedPredicate{Kind: PredInt64Range, Col: col, LoI64: v, HiI64: v, HasLo: true, HasHi: true}), false, false
	case Ge:
		return append(preds, CompressedPredicate{Kind: PredInt64Range, Col: col, LoI64: v, HasLo: true}), false, false
	case Gt:
		if v == math.MaxInt64 {
			return preds, false, true
		}
		return append(preds, CompressedPredicate{Kind: PredInt64Range, Col: col, LoI64: v + 1, HasLo: true}), false, false
	case Le:
		return append(preds, CompressedPredicate{Kind: PredInt64Range, Col: col, HiI64: v, HasHi: true}), false, false
	case Lt:
		if v == math.MinInt64 {
			return preds, false, true
		}
		return append(preds, CompressedPredicate{Kind: PredInt64Range, Col: col, HiI64: v - 1, HasHi: true}), false, false
	default:
		return preds, true, false
	}
}
func appendFloat64CmpPred(preds []CompressedPredicate, col int, op Op, f float64) (out []CompressedPredicate, unhandled bool) {
	switch op {
	case Eq:
		return append(preds, CompressedPredicate{Kind: PredFloat64Range, Col: col, LoF64: f, HiF64: f, HasLo: true, HasHi: true}), false
	case Ge:
		return append(preds, CompressedPredicate{Kind: PredFloat64Range, Col: col, LoF64: f, HasLo: true}), false
	case Gt:
		return append(preds, CompressedPredicate{Kind: PredFloat64Range, Col: col, LoF64: f, HasLo: true, StrictLo: true}), true
	case Le:
		return append(preds, CompressedPredicate{Kind: PredFloat64Range, Col: col, HiF64: f, HasHi: true}), false
	case Lt:
		return append(preds, CompressedPredicate{Kind: PredFloat64Range, Col: col, HiF64: f, HasHi: true, StrictHi: true}), true
	default:
		return preds, true
	}
}

func appendBytesCmpPred(preds []CompressedPredicate, col int, op Op, b []byte) (out []CompressedPredicate, unhandled bool) {
	switch op {
	case Eq:
		return append(preds, CompressedPredicate{Kind: PredBytesEq, Col: col, BytesVal: b}), false
	case Ge:
		return append(preds, CompressedPredicate{Kind: PredBytesRange, Col: col, LoBytes: b, HasLo: true}), false
	case Gt:
		return append(preds, CompressedPredicate{Kind: PredBytesRange, Col: col, LoBytes: b, HasLo: true, StrictLo: true}), true
	case Le:
		return append(preds, CompressedPredicate{Kind: PredBytesRange, Col: col, HiBytes: b, HasHi: true}), false
	case Lt:
		return append(preds, CompressedPredicate{Kind: PredBytesRange, Col: col, HiBytes: b, HasHi: true, StrictHi: true}), true
	default:
		return preds, true
	}
}

func sqlOpToQueryOp(op sqlast.CmpOp) (Op, bool) {
	switch op {
	case sqlast.OpEq:
		return Eq, true
	case sqlast.OpGe:
		return Ge, true
	case sqlast.OpGt:
		return Gt, true
	case sqlast.OpLe:
		return Le, true
	case sqlast.OpLt:
		return Lt, true
	default:
		return 0, false
	}
}

// intersectSortedU32 intersects two strictly ascending uint32 slices into dst.
func intersectSortedU32(dst, a, b []uint32) []uint32 {
	dst = dst[:0]
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		av, bv := a[i], b[j]
		if av == bv {
			dst = append(dst, av)
			i++
			j++
		} else if av < bv {
			i++
		} else {
			j++
		}
	}
	return dst
}

func predSelectivityCost(kind CompressedPredKind, enc columnbatch.Encoding) int {
	switch kind {
	case PredIsNull, PredIsNotNull:
		return 0
	case PredBoolEq:
		switch enc {
		case columnbatch.EncConst, columnbatch.EncRLE:
			return 0
		default:
			return 2
		}
	case PredBytesEq:
		switch enc {
		case columnbatch.EncConst, columnbatch.EncRLE, columnbatch.EncDict:
			return 0
		default:
			return 3
		}
	case PredBytesIn, PredBytesNotIn:
		switch enc {
		case columnbatch.EncConst, columnbatch.EncRLE, columnbatch.EncDict:
			return 1
		default:
			return 4
		}
	case PredInt64Range, PredInt64In, PredInt64NotIn:
		switch enc {
		case columnbatch.EncConst, columnbatch.EncRLE, columnbatch.EncDict, columnbatch.EncDoD, columnbatch.EncDeltaFOR:
			return 1
		default:
			return 2
		}
	case PredFloat64Range, PredBytesRange:
		switch enc {
		case columnbatch.EncConst, columnbatch.EncRLE, columnbatch.EncDict, columnbatch.EncALP:
			return 2
		default:
			return 3
		}
	case PredBytesLike:
		switch enc {
		case columnbatch.EncConst, columnbatch.EncRLE, columnbatch.EncDict:
			return 4
		default:
			return 5
		}
	default:
		return 6
	}
}

func evalCompressedPreds(
	vs *columnbatch.VerifiedStripe,
	rows int,
	preds []CompressedPredicate,
	sc *CompressedExecScratch,
) (sel []uint32, hasSel bool, residual []CompressedPredicate, err error) {
	if len(preds) == 0 {
		return nil, false, sc.residual[:0], nil
	}
	residual = sc.residual[:0]
	n := len(preds)
	// Keep short conjunctions on the stack. A larger predicate list reuses
	// one worker-owned array for both halves across every stripe.
	var local [32]int
	buf := local[:]
	if n > len(local)/2 {
		sc.predOrder = resetSliceCap(sc.predOrder, 2*n)
		buf = sc.predOrder
	}
	order := buf[:n:n]
	for i := 0; i < n; i++ {
		order[i] = i
	}
	// Evaluate predicates in selectivity/cost order (EncConst/EncRLE/EncDict Eq FIRST,
	// numeric ranges next, text LIKE/ILIKE LAST) using the already-verified stripe
	// so CRC32C runs exactly once per immutable stripe.
	if n > 1 {
		costs := buf[n : 2*n : 2*n]
		for i := 0; i < n; i++ {
			costs[i] = predSelectivityCost(preds[i].Kind, vs.ColEncoding(preds[i].Col))
		}
		for i := 1; i < n; i++ {
			idx := order[i]
			c := costs[idx]
			j := i - 1
			for j >= 0 && costs[order[j]] > c {
				order[j+1] = order[j]
				j--
			}
			order[j+1] = idx
		}
	}

	for oi := 0; oi < n; oi++ {
		p := &preds[order[oi]]
		matched, handled, keepResidual, err := evalSingleCompressedPred(p, vs, rows, hasSel, sc.sel, sc)
		if err != nil {
			sc.residual = residual
			return nil, false, nil, err
		}
		if !handled {
			sc.predSel = matched
			residual = append(residual, *p)
			continue
		}
		hasSel = sc.mergeSelection(matched, hasSel)
		if keepResidual {
			residual = append(residual, *p)
		}
		if len(sc.sel) == 0 {
			sc.residual = residual
			return sc.sel, true, residual, nil
		}
	}
	sc.residual = residual
	return sc.sel, hasSel, residual, nil
}

func evalSingleCompressedPred(
	p *CompressedPredicate,
	vs *columnbatch.VerifiedStripe,
	rows int,
	hasSel bool,
	sel []uint32,
	sc *CompressedExecScratch,
) (matched []uint32, handled, keepResidual bool, err error) {
	switch p.Kind {
	case PredInt64Range:
		matched, handled, err = vs.FilterInt64Range(p.Col, p.LoI64, p.HiI64, p.HasLo, p.HasHi, sc.predSel, &sc.opScratch)
	case PredFloat64Range:
		matched, handled, err = vs.FilterFloat64Range(p.Col, p.LoF64, p.HiF64, p.HasLo, p.HasHi, sc.predSel, &sc.opScratch)
		// FilterEncodedFloat64Range is inclusive; keep boundary exclusion in residual.
		keepResidual = p.StrictLo || p.StrictHi
	case PredBoolEq:
		matched, handled, err = vs.FilterBoolEq(p.Col, p.BoolVal, sc.predSel, &sc.opScratch)
	case PredBytesEq:
		matched, handled, err = vs.FilterDictEq(p.Col, p.BytesVal, sc.predSel, &sc.opScratch)
		if err == nil && !handled {
			matched, handled, err = vs.MatchTextEq(p.Col, p.BytesVal, sc.predSel, &sc.opScratch)
		}
	case PredBytesIn:
		matched, handled, err = vs.FilterDictInBytes(p.Col, p.BytesIn, sc.predSel, &sc.opScratch)
	case PredBytesNotIn:
		matched, handled, err = vs.FilterDictNotInBytes(p.Col, p.BytesIn, sc.predSel, &sc.opScratch)
	case PredInt64In:
		matched, handled, err = vs.FilterInt64In(p.Col, p.I64In, sc.predSel, &sc.opScratch)
	case PredInt64NotIn:
		matched, handled, err = vs.FilterInt64NotIn(p.Col, p.I64In, sc.predSel, &sc.opScratch)
	case PredIsNull:
		matched, handled, err = vs.FilterIsNull(p.Col, sc.predSel, &sc.opScratch)
	case PredIsNotNull:
		matched, handled, err = vs.FilterIsNotNull(p.Col, sc.predSel, &sc.opScratch)
	case PredBytesRange:
		matched, handled, err = vs.FilterDictRange(p.Col, p.LoBytes, p.HiBytes, p.HasLo, p.HasHi, sc.predSel, &sc.opScratch)
		keepResidual = p.StrictLo || p.StrictHi
	case PredBytesLike:
		rowLo, rowHi := 0, rows
		if hasSel && len(sel) > 0 {
			rowLo, rowHi = int(sel[0]), int(sel[len(sel)-1])+1
		}
		matched, handled, err = vs.MatchTextLikeRange(p.Col, p.Pattern, p.CaseInsensitive, rowLo, rowHi, sc.predSel, &sc.opScratch)
	}
	return matched, handled, keepResidual, err
}

func asciiLowerByte(b byte) byte {
	if b >= 'A' && b <= 'Z' {
		return b + ('a' - 'A')
	}
	return b
}

func hasNonASCII(b []byte) bool {
	for _, c := range b {
		if c >= 0x80 {
			return true
		}
	}
	return false
}

func containsFoldASCII(haystack, needle []byte) bool {
	if len(needle) == 0 {
		return true
	}
	if len(needle) > len(haystack) {
		return false
	}
	if hasNonASCII(haystack) || hasNonASCII(needle) {
		return bytes.Contains(bytes.ToLower(haystack), bytes.ToLower(needle))
	}
	first := asciiLowerByte(needle[0])
	limit := len(haystack) - len(needle)
	for i := 0; i <= limit; i++ {
		if asciiLowerByte(haystack[i]) != first {
			continue
		}
		match := true
		for j := 1; j < len(needle); j++ {
			if asciiLowerByte(haystack[i+j]) != asciiLowerByte(needle[j]) {
				match = false
				break
			}
		}
		if match {
			return true
		}
	}
	return false
}

func evalResidualRow(b *columnbatch.Batch, row int, cols []int, preds []CompressedPredicate) bool {
	for i := range preds {
		p := &preds[i]
		ci := joinColPos(cols, p.Col)
		if ci < 0 {
			return false
		}
		col := &b.Cols[ci]
		if p.Kind == PredIsNull {
			if !col.IsNull(row) {
				return false
			}
			continue
		}
		if p.Kind == PredIsNotNull {
			if col.IsNull(row) {
				return false
			}
			continue
		}
		if col.IsNull(row) {
			return false
		}
		switch p.Kind {
		case PredInt64Range:
			v := col.I64[row]
			if (p.HasLo && v < p.LoI64) || (p.HasHi && v > p.HiI64) {
				return false
			}
		case PredFloat64Range:
			v := col.F64[row]
			if math.IsNaN(v) || (p.HasLo && (v < p.LoF64 || (p.StrictLo && v == p.LoF64))) || (p.HasHi && (v > p.HiF64 || (p.StrictHi && v == p.HiF64))) {
				return false
			}
		case PredBoolEq:
			if col.Bool(row) != p.BoolVal {
				return false
			}
		case PredBytesEq:
			if !bytes.Equal(col.Bytes(row), p.BytesVal) {
				return false
			}
		case PredBytesRange:
			v := col.Bytes(row)
			if p.HasLo {
				c := bytes.Compare(v, p.LoBytes)
				if c < 0 || (p.StrictLo && c == 0) {
					return false
				}
			}
			if p.HasHi {
				c := bytes.Compare(v, p.HiBytes)
				if c > 0 || (p.StrictHi && c == 0) {
					return false
				}
			}
		case PredBytesLike:
			if !likeMatch(p.Pattern, byteview.String(col.Bytes(row)), p.CaseInsensitive) {
				return false
			}
		case PredBytesTokens:
			v := col.Bytes(row)
			for _, tok := range p.Tokens {
				if !containsFoldASCII(v, tok) {
					return false
				}
			}
		case PredBytesIn:
			v := col.Bytes(row)
			found := false
			for _, needle := range p.BytesIn {
				if bytes.Equal(v, needle) {
					found = true
					break
				}
			}
			if !found {
				return false
			}
		case PredInt64In:
			v := col.I64[row]
			found := false
			for _, needle := range p.I64In {
				if v == needle {
					found = true
					break
				}
			}
			if !found {
				return false
			}
		case PredBytesNotIn:
			v := col.Bytes(row)
			for _, needle := range p.BytesIn {
				if bytes.Equal(v, needle) {
					return false
				}
			}
		case PredInt64NotIn:
			v := col.I64[row]
			for _, needle := range p.I64In {
				if v == needle {
					return false
				}
			}
		}
	}
	return true
}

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

// extractCompressedPredicates extracts conjunctive (AND) filter predicates
// from a compiled query plan into CompressedPredicate descriptors for WSK1/VTT1
// block skip pruning and Lane 1 zero-decompression stripe operators.
// hasUnhandled is true whenever any part of where still requires exact row-level
// evaluation via compiledPredicate.evalColumnar after compressed pre-filtering.
// alwaysFalse is true when conjunctive bounds are provably contradictory.
func extractCompressedPredicates(
	dst []CompressedPredicate,
	where *compiledPredicate,
	valuePaths []compiledPath,
	colNames []string,
	schema *ColumnarSchema,
) (preds []CompressedPredicate, hasUnhandled bool, alwaysFalse bool) {
	preds, _, _, hasUnhandled, alwaysFalse = extractCompressedPredicatesInto(dst, nil, nil, where, valuePaths, colNames, schema)
	return preds, hasUnhandled, alwaysFalse
}

// extractCompressedPredicatesInto behaves like extractCompressedPredicates
// while reusing bytesIn and i64In backing arrays across calls for 0 allocs/op.
func extractCompressedPredicatesInto(
	dst []CompressedPredicate,
	bytesIn [][]byte,
	i64In []int64,
	where *compiledPredicate,
	valuePaths []compiledPath,
	colNames []string,
	schema *ColumnarSchema,
) (preds []CompressedPredicate, outBytes [][]byte, outI64 []int64, hasUnhandled bool, alwaysFalse bool) {
	preds = dst[:0]
	arenas := compressedPredArenas{bytesIn: bytesIn[:0], i64In: i64In[:0]}
	if where == nil || len(colNames) == 0 {
		return preds, arenas.bytesIn, arenas.i64In, false, false
	}
	colIdx := func(pathCol int) (int, columnbatch.ColType, bool) {
		if pathCol < 0 || pathCol >= len(valuePaths) || !valuePaths[pathCol].topLevel {
			return -1, columnbatch.TypeDynamic, false
		}
		name := valuePaths[pathCol].name
		idx := -1
		if schema != nil && len(schema.Columns) == len(colNames) {
			idx = schema.IndexOf(name)
		} else {
			for i, cn := range colNames {
				if cn == name {
					idx = i
					break
				}
			}
		}
		if idx < 0 {
			return -1, columnbatch.TypeDynamic, false
		}
		return idx, schema.TypeAt(idx), true
	}

	hasSiblingNotNull := func(kids []*compiledPredicate, col int) bool {
		for _, k := range kids {
			if k != nil && k.kind == predNot && len(k.kids) == 1 && k.kids[0] != nil &&
				k.kids[0].kind == predIsNull && k.kids[0].col == col {
				return true
			}
		}
		return false
	}

	var walk func(n *compiledPredicate, andSiblings []*compiledPredicate)
	walk = func(n *compiledPredicate, andSiblings []*compiledPredicate) {
		if n == nil || alwaysFalse {
			return
		}
		if n.sem != semanticDefault {
			hasUnhandled = true
			return
		}
		switch n.kind {
		case predAnd:
			for _, kid := range n.kids {
				walk(kid, n.kids)
			}
		case predOr:
			if folded, ok := tryFoldSameColOrPred(n, colIdx, &arenas); ok {
				preds = append(preds, folded)
				return
			}
			hasUnhandled = true
		case predIsNull:
			ci, _, ok := colIdx(n.col)
			if !ok {
				hasUnhandled = true
				return
			}
			preds = append(preds, CompressedPredicate{Kind: PredIsNull, Col: ci})
		case predNot:
			if len(n.kids) != 1 || n.kids[0] == nil || n.kids[0].sem != semanticDefault {
				hasUnhandled = true
				return
			}
			kid := n.kids[0]
			if kid.kind == predIsNull {
				ci, _, ok := colIdx(kid.col)
				if !ok {
					hasUnhandled = true
					return
				}
				preds = append(preds, CompressedPredicate{Kind: PredIsNotNull, Col: ci})
				return
			}
			if kid.kind == predIn && hasSiblingNotNull(andSiblings, kid.col) &&
				len(kid.lits) >= 1 && len(kid.lits) <= maxCompressedInList {
				ci, ct, ok := colIdx(kid.col)
				if !ok {
					hasUnhandled = true
					return
				}
				switch ct {
				case columnbatch.TypeBytes:
					allStr := true
					for i := range kid.lits {
						if kid.lits[i].kind != kindString {
							allStr = false
							break
						}
					}
					if allStr {
						preds = append(preds, CompressedPredicate{Kind: PredBytesNotIn, Col: ci, BytesIn: arenas.appendBytes(kid.lits)})
						return
					}
				case columnbatch.TypeInt64, columnbatch.TypeDecimal:
					allInt := true
					for i := range kid.lits {
						if kid.lits[i].kind != kindNumber || !kid.lits[i].isInt {
							allInt = false
							break
						}
					}
					if allInt {
						preds = append(preds, CompressedPredicate{Kind: PredInt64NotIn, Col: ci, I64In: arenas.appendI64(kid.lits)})
						return
					}
				}
			}
			hasUnhandled = true
		case predCmp:
			ci, ct, ok := colIdx(n.col)
			if !ok {
				hasUnhandled = true
				return
			}
			if n.op == Ne {
				switch {
				case ct == columnbatch.TypeBytes && n.lit.kind == kindString:
					preds = append(preds, CompressedPredicate{Kind: PredBytesNotIn, Col: ci, BytesIn: arenas.appendSingleBytes(byteview.Bytes(n.lit.sval))})
					return
				case (ct == columnbatch.TypeInt64 || ct == columnbatch.TypeDecimal) && n.lit.kind == kindNumber && n.lit.isInt:
					preds = append(preds, CompressedPredicate{Kind: PredInt64NotIn, Col: ci, I64In: arenas.appendSingleI64(n.lit.ival)})
					return
				case ct == columnbatch.TypeBool && n.lit.kind == kindBool:
					preds = append(preds, CompressedPredicate{Kind: PredBoolEq, Col: ci, BoolVal: !n.lit.bval})
					return
				}
				hasUnhandled = true
				return
			}
			switch n.lit.kind {
			case kindNumber:
				fv, fok := n.lit.float64OfNumber()
				if (ct == columnbatch.TypeFloat64 || !n.lit.isInt) && (!fok || math.IsNaN(fv)) {
					hasUnhandled = true
					return
				}
				var uh, af bool
				preds, uh, af = appendTypedRangePred(preds, ci, ct, n.lit.isInt, n.lit.ival, fv, n.op)
				alwaysFalse = alwaysFalse || af
				hasUnhandled = hasUnhandled || uh
			case kindString:
				var uh bool
				preds, uh = appendBytesCmpPred(preds, ci, n.op, byteview.Bytes(n.lit.sval))
				hasUnhandled = hasUnhandled || uh
			case kindBool:
				if n.op == Eq && ct == columnbatch.TypeBool {
					preds = append(preds, CompressedPredicate{Kind: PredBoolEq, Col: ci, BoolVal: n.lit.bval})
					return
				}
				if n.op == Eq {
					preds = append(preds, CompressedPredicate{Kind: PredBoolEq, Col: ci, BoolVal: n.lit.bval})
				}
				hasUnhandled = true
			default:
				hasUnhandled = true
			}
		case predLike:
			ci, _, ok := colIdx(n.col)
			if !ok {
				hasUnhandled = true
				return
			}
			preds = appendBytesLikePred(preds, ci, n.pattern, n.insensitive)
		case predIn:
			ci, ct, ok := colIdx(n.col)
			if !ok || len(n.lits) == 0 {
				hasUnhandled = true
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
					if next, ok := appendSingleNumEq(preds, ci, ct, lit.isInt, lit.ival, fv); ok {
						preds = next
						return
					}
				case kindString:
					preds = append(preds, CompressedPredicate{Kind: PredBytesEq, Col: ci, BytesVal: byteview.Bytes(lit.sval)})
					return
				}
			}
			if len(n.lits) > 1 && len(n.lits) <= maxCompressedInList {
				switch ct {
				case columnbatch.TypeBytes:
					allStr := true
					for i := range n.lits {
						if n.lits[i].kind != kindString {
							allStr = false
							break
						}
					}
					if allStr {
						preds = append(preds, CompressedPredicate{Kind: PredBytesIn, Col: ci, BytesIn: arenas.appendBytes(n.lits)})
						return
					}
				case columnbatch.TypeInt64, columnbatch.TypeDecimal:
					allInt := true
					for i := range n.lits {
						if n.lits[i].kind != kindNumber || !n.lits[i].isInt {
							allInt = false
							break
						}
					}
					if allInt {
						preds = append(preds, CompressedPredicate{Kind: PredInt64In, Col: ci, I64In: arenas.appendI64(n.lits)})
						return
					}
				}
			}
			// Multi-element IN: push min/max hull for sound block skip pruning & range narrowing; keep exact IN check in residual.
			hasUnhandled = true
			preds = appendInHull(preds, ci, ct, n.lits)
		default:
			hasUnhandled = true
		}
	}
	walk(where, nil)
	return preds, arenas.bytesIn, arenas.i64In, hasUnhandled, alwaysFalse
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

// extractASTCompressedPreds extracts conjunctive (AND) filter predicates from a
// SQL AST WHERE clause into CompressedPredicate descriptors.
func (ms *tbMergeScratch) extractASTCompressedPreds(
	where *sqlast.Expr,
	schema *ColumnarSchema,
	args []any,
) (preds []CompressedPredicate, hasUnhandled bool, alwaysFalse bool) {
	preds = ms.preds[:0]
	arenas := &ms.predArenas
	if where == nil {
		return preds, false, false
	}
	if schema == nil {
		return preds, true, false
	}
	resolveNum := func(op sqlast.Operand) (isInt bool, iv int64, fv float64, ok bool) {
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
	resolveStr := func(op sqlast.Operand) (string, bool) {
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
	resolveBool := func(op sqlast.Operand) (bool, bool) {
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
	colIdx := func(p *sqlast.PathExpr) (int, columnbatch.ColType, bool) {
		if p == nil || len(p.Segments) != 1 || p.Segments[0].Key == "" {
			return -1, columnbatch.TypeDynamic, false
		}
		ci := schema.IndexOf(p.Segments[0].Key)
		if ci < 0 {
			return -1, columnbatch.TypeDynamic, false
		}
		return ci, schema.TypeAt(ci), true
	}

	var walk func(e *sqlast.Expr)
	walk = func(e *sqlast.Expr) {
		if e == nil || alwaysFalse {
			return
		}
		if e.Negated && e.Kind != sqlast.ExprAnd && e.Kind != sqlast.ExprIsNull && e.Kind != sqlast.ExprIn {
			hasUnhandled = true
			return
		}
		switch e.Kind {
		case sqlast.ExprAnd:
			if e.Negated {
				hasUnhandled = true
				return
			}
			for _, kid := range e.Kids {
				walk(kid)
			}
		case sqlast.ExprOr:
			if e.Negated {
				hasUnhandled = true
				return
			}
			if folded, ok := tryFoldASTSameColOrPred(e, colIdx, resolveNum, resolveStr, arenas); ok {
				preds = append(preds, folded)
				return
			}
			hasUnhandled = true
		case sqlast.ExprIsNull:
			ci, _, ok := colIdx(e.Path)
			if !ok {
				hasUnhandled = true
				return
			}
			if e.Negated {
				preds = append(preds, CompressedPredicate{Kind: PredIsNotNull, Col: ci})
			} else {
				preds = append(preds, CompressedPredicate{Kind: PredIsNull, Col: ci})
			}
		case sqlast.ExprCompare:
			if e.RightPath != nil || e.ScalarLeft != nil || e.ScalarRight != nil || e.Subquery != nil || e.Agg != sqlast.AggNone {
				hasUnhandled = true
				return
			}
			ci, ct, ok := colIdx(e.Path)
			if !ok {
				hasUnhandled = true
				return
			}
			if e.Op == sqlast.OpNe {
				if isInt, iv, _, nok := resolveNum(e.Value); nok && isInt && (ct == columnbatch.TypeInt64 || ct == columnbatch.TypeDecimal) {
					preds = append(preds, CompressedPredicate{Kind: PredInt64NotIn, Col: ci, I64In: arenas.appendSingleI64(iv)})
					return
				}
				if s, sok := resolveStr(e.Value); sok && ct == columnbatch.TypeBytes {
					preds = append(preds, CompressedPredicate{Kind: PredBytesNotIn, Col: ci, BytesIn: arenas.appendSingleBytes(byteview.Bytes(s))})
					return
				}
				if bv, bok := resolveBool(e.Value); bok && ct == columnbatch.TypeBool {
					preds = append(preds, CompressedPredicate{Kind: PredBoolEq, Col: ci, BoolVal: !bv})
					return
				}
				hasUnhandled = true
				return
			}
			qOp, opOK := sqlOpToQueryOp(e.Op)
			if !opOK {
				hasUnhandled = true
				return
			}
			if isInt, iv, fv, nok := resolveNum(e.Value); nok {
				if (ct == columnbatch.TypeInt64 || ct == columnbatch.TypeDecimal) && !isInt {
					hasUnhandled = true
					return
				}
				if ct != columnbatch.TypeInt64 && ct != columnbatch.TypeDecimal && ct != columnbatch.TypeFloat64 {
					hasUnhandled = true
					return
				}
				var uh, af bool
				preds, uh, af = appendTypedRangePred(preds, ci, ct, isInt, iv, fv, qOp)
				alwaysFalse = alwaysFalse || af
				hasUnhandled = hasUnhandled || uh
				return
			}
			if s, sok := resolveStr(e.Value); sok && ct == columnbatch.TypeBytes {
				var uh bool
				preds, uh = appendBytesCmpPred(preds, ci, qOp, byteview.Bytes(s))
				hasUnhandled = hasUnhandled || uh
				return
			}
			if bv, bok := resolveBool(e.Value); bok && ct == columnbatch.TypeBool && qOp == Eq {
				preds = append(preds, CompressedPredicate{Kind: PredBoolEq, Col: ci, BoolVal: bv})
				return
			}
			hasUnhandled = true
		case sqlast.ExprBetween:
			if len(e.List) != 2 || e.ScalarLeft != nil {
				hasUnhandled = true
				return
			}
			ci, ct, ok := colIdx(e.Path)
			if !ok {
				hasUnhandled = true
				return
			}
			li, liv, lfv, lok := resolveNum(e.List[0])
			hi, hiv, hfv, hok := resolveNum(e.List[1])
			if lok && hok {
				if (ct == columnbatch.TypeInt64 || ct == columnbatch.TypeDecimal) && li && hi {
					if liv > hiv {
						alwaysFalse = true
						return
					}
					preds = append(preds, CompressedPredicate{Kind: PredInt64Range, Col: ci, LoI64: liv, HiI64: hiv, HasLo: true, HasHi: true})
					return
				}
				if ct == columnbatch.TypeFloat64 {
					if lfv > hfv {
						alwaysFalse = true
						return
					}
					preds = append(preds, CompressedPredicate{Kind: PredFloat64Range, Col: ci, LoF64: lfv, HiF64: hfv, HasLo: true, HasHi: true})
					return
				}
			}
			hasUnhandled = true
		case sqlast.ExprLike:
			ci, ct, ok := colIdx(e.Path)
			if !ok || ct != columnbatch.TypeBytes {
				hasUnhandled = true
				return
			}
			pat, pok := resolveStr(e.Value)
			if !pok {
				hasUnhandled = true
				return
			}
			preds = appendBytesLikePred(preds, ci, pat, e.Insensitive)
		case sqlast.ExprIn:
			var uh, af bool
			preds, uh, af = appendASTInPred(preds, e, colIdx, resolveNum, resolveStr, args, arenas)
			hasUnhandled = hasUnhandled || uh
			alwaysFalse = alwaysFalse || af
		default:
			hasUnhandled = true
		}
	}
	walk(where)
	return preds, hasUnhandled, alwaysFalse
}

func appendASTInPred(
	preds []CompressedPredicate,
	e *sqlast.Expr,
	colIdx func(*sqlast.PathExpr) (int, columnbatch.ColType, bool),
	resolveNum func(sqlast.Operand) (bool, int64, float64, bool),
	resolveStr func(sqlast.Operand) (string, bool),
	args []any,
	arenas *compressedPredArenas,
) (out []CompressedPredicate, unhandled, alwaysFalse bool) {
	if len(e.List) == 0 || len(e.List) > maxCompressedInList || e.Subquery != nil {
		return preds, true, false
	}
	ci, ct, ok := colIdx(e.Path)
	if !ok {
		return preds, true, false
	}
	if e.Negated {
		// SQL 3VL: any NULL inside NOT IN list yields no matching rows.
		for _, op := range e.List {
			if op.Kind == sqlast.OperandNull || (op.Kind == sqlast.OperandParam && (op.Ordinal < 0 || op.Ordinal >= len(args) || args[op.Ordinal] == nil)) {
				return preds, false, true
			}
		}
	} else if len(e.List) == 1 {
		if isInt, iv, fv, nok := resolveNum(e.List[0]); nok {
			if ((ct == columnbatch.TypeInt64 || ct == columnbatch.TypeDecimal) && isInt) || ct == columnbatch.TypeFloat64 {
				preds, _ = appendSingleNumEq(preds, ci, ct, isInt, iv, fv)
				return preds, false, false
			}
		} else if s, sok := resolveStr(e.List[0]); sok && ct == columnbatch.TypeBytes {
			return append(preds, CompressedPredicate{Kind: PredBytesEq, Col: ci, BytesVal: byteview.Bytes(s)}), false, false
		}
		return preds, true, false
	}
	switch ct {
	case columnbatch.TypeBytes:
		start := len(arenas.bytesIn)
		for _, op := range e.List {
			s, sok := resolveStr(op)
			if !sok {
				return preds, true, false
			}
			arenas.bytesIn = append(arenas.bytesIn, byteview.Bytes(s))
		}
		kind := PredBytesIn
		if e.Negated {
			kind = PredBytesNotIn
		}
		return append(preds, CompressedPredicate{Kind: kind, Col: ci, BytesIn: slices.Clip(arenas.bytesIn[start:])}), false, false
	case columnbatch.TypeInt64, columnbatch.TypeDecimal:
		start := len(arenas.i64In)
		for _, op := range e.List {
			isInt, iv, _, nok := resolveNum(op)
			if !nok || !isInt {
				return preds, true, false
			}
			arenas.i64In = append(arenas.i64In, iv)
		}
		kind := PredInt64In
		if e.Negated {
			kind = PredInt64NotIn
		}
		return append(preds, CompressedPredicate{Kind: kind, Col: ci, I64In: slices.Clip(arenas.i64In[start:])}), false, false
	default:
		return preds, true, false
	}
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
	physCol := -1
	var ct columnbatch.ColType
	bytesStart := len(arenas.bytesIn)
	i64Start := len(arenas.i64In)
	count := 0
	rollback := func() (CompressedPredicate, bool) {
		clear(arenas.bytesIn[bytesStart:])
		arenas.bytesIn = arenas.bytesIn[:bytesStart]
		arenas.i64In = arenas.i64In[:i64Start]
		return CompressedPredicate{}, false
	}
	addLit := func(lit scalar) bool {
		if count >= maxCompressedInList {
			return false
		}
		switch ct {
		case columnbatch.TypeBytes:
			if lit.kind != kindString {
				return false
			}
			arenas.bytesIn = append(arenas.bytesIn, byteview.Bytes(lit.sval))
		case columnbatch.TypeInt64, columnbatch.TypeDecimal:
			if lit.kind != kindNumber || !lit.isInt {
				return false
			}
			arenas.i64In = append(arenas.i64In, lit.ival)
		default:
			return false
		}
		count++
		return true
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
			if n.op != Eq {
				return false
			}
			if targetCol < 0 {
				ci, cType, ok := colIdx(n.col)
				if !ok || (cType != columnbatch.TypeBytes && cType != columnbatch.TypeInt64 && cType != columnbatch.TypeDecimal) {
					return false
				}
				targetCol, physCol, ct = n.col, ci, cType
			} else if n.col != targetCol {
				return false
			}
			return addLit(n.lit)
		case predIn:
			if len(n.lits) == 0 {
				return false
			}
			if targetCol < 0 {
				ci, cType, ok := colIdx(n.col)
				if !ok || (cType != columnbatch.TypeBytes && cType != columnbatch.TypeInt64 && cType != columnbatch.TypeDecimal) {
					return false
				}
				targetCol, physCol, ct = n.col, ci, cType
			} else if n.col != targetCol {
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
	if !visit(root) || count == 0 {
		return rollback()
	}
	if ct == columnbatch.TypeBytes {
		if count == 1 {
			b := arenas.bytesIn[bytesStart]
			arenas.bytesIn[bytesStart] = nil
			arenas.bytesIn = arenas.bytesIn[:bytesStart]
			return CompressedPredicate{Kind: PredBytesEq, Col: physCol, BytesVal: b}, true
		}
		return CompressedPredicate{Kind: PredBytesIn, Col: physCol, BytesIn: slices.Clip(arenas.bytesIn[bytesStart:])}, true
	}
	if count == 1 {
		v := arenas.i64In[i64Start]
		arenas.i64In = arenas.i64In[:i64Start]
		return CompressedPredicate{Kind: PredInt64Range, Col: physCol, LoI64: v, HiI64: v, HasLo: true, HasHi: true}, true
	}
	return CompressedPredicate{Kind: PredInt64In, Col: physCol, I64In: slices.Clip(arenas.i64In[i64Start:])}, true
}

func tryFoldASTSameColOrPred(
	root *sqlast.Expr,
	colIdx func(*sqlast.PathExpr) (int, columnbatch.ColType, bool),
	resolveNum func(sqlast.Operand) (bool, int64, float64, bool),
	resolveStr func(sqlast.Operand) (string, bool),
	arenas *compressedPredArenas,
) (CompressedPredicate, bool) {
	if root == nil || root.Kind != sqlast.ExprOr || root.Negated || len(root.Kids) == 0 {
		return CompressedPredicate{}, false
	}
	physCol := -1
	var ct columnbatch.ColType
	bytesStart := len(arenas.bytesIn)
	i64Start := len(arenas.i64In)
	count := 0
	checkCol := func(p *sqlast.PathExpr) bool {
		ci, cType, ok := colIdx(p)
		if !ok || (cType != columnbatch.TypeBytes && cType != columnbatch.TypeInt64 && cType != columnbatch.TypeDecimal) {
			return false
		}
		if physCol < 0 {
			physCol, ct = ci, cType
			return true
		}
		return ci == physCol
	}
	addOp := func(op sqlast.Operand) bool {
		if count >= maxCompressedInList {
			return false
		}
		switch ct {
		case columnbatch.TypeBytes:
			s, ok := resolveStr(op)
			if !ok {
				return false
			}
			arenas.bytesIn = append(arenas.bytesIn, byteview.Bytes(s))
		case columnbatch.TypeInt64, columnbatch.TypeDecimal:
			isInt, iv, _, ok := resolveNum(op)
			if !ok || !isInt {
				return false
			}
			arenas.i64In = append(arenas.i64In, iv)
		default:
			return false
		}
		count++
		return true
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
	if !visit(root) || count == 0 {
		return CompressedPredicate{}, false
	}
	if ct == columnbatch.TypeBytes {
		bytesOut := slices.Clip(arenas.bytesIn[bytesStart:])
		if count == 1 {
			return CompressedPredicate{Kind: PredBytesEq, Col: physCol, BytesVal: bytesOut[0]}, true
		}
		return CompressedPredicate{Kind: PredBytesIn, Col: physCol, BytesIn: bytesOut}, true
	}
	i64Out := arenas.i64In[i64Start:len(arenas.i64In):len(arenas.i64In)]
	if count == 1 {
		v := i64Out[0]
		return CompressedPredicate{Kind: PredInt64Range, Col: physCol, LoI64: v, HiI64: v, HasLo: true, HasHi: true}, true
	}
	return CompressedPredicate{Kind: PredInt64In, Col: physCol, I64In: i64Out}, true
}
