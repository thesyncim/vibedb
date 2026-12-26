package query

import (
	"bytes"
	"math"
	"strconv"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson/x/byteview"
)

func mergeCompressedSel(sc *CompressedExecScratch, matched []uint32, hasSel bool) bool {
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
	case PredBytesEq:
		switch enc {
		case columnbatch.EncConst, columnbatch.EncRLE, columnbatch.EncDict:
			return 0
		default:
			return 3
		}
	case PredInt64Range:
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
	stripe []byte,
	rows int,
	preds []CompressedPredicate,
	sc *CompressedExecScratch,
) (sel []uint32, hasSel bool, residual []CompressedPredicate, err error) {
	residual = sc.residual[:0]
	n := len(preds)
	var orderBuf [16]int
	var costBuf [16]int
	var colBuf [16]int
	var encBuf [16]columnbatch.Encoding
	var order []int
	if n <= len(orderBuf) {
		order = orderBuf[:n]
	} else {
		order = make([]int, n)
	}
	for i := 0; i < n; i++ {
		order[i] = i
	}
	// Validate VCSB header + CRC32C ONCE per block for all predicates, and
	// evaluate predicates in selectivity/cost order (EncConst/EncRLE/EncDict Eq FIRST,
	// numeric ranges next, text LIKE/ILIKE LAST) so selective filters narrow the row
	// range before expensive text codecs run.
	hasVerified := columnbatch.OpenVerifiedStripe(stripe, &sc.verified) == nil
	if n > 1 {
		var costs []int
		if n <= len(costBuf) {
			costs = costBuf[:n]
		} else {
			costs = make([]int, n)
		}
		if hasVerified {
			for i := 0; i < n; i++ {
				costs[i] = predSelectivityCost(preds[i].Kind, sc.verified.ColEncoding(preds[i].Col))
			}
		} else {
			var cols []int
			var encs []columnbatch.Encoding
			if n <= len(colBuf) {
				cols = colBuf[:n]
				encs = encBuf[:n]
			} else {
				cols = make([]int, n)
				encs = make([]columnbatch.Encoding, n)
			}
			for i := 0; i < n; i++ {
				cols[i] = preds[i].Col
			}
			if eErr := columnbatch.StripeColEncodings(stripe, cols, encs); eErr == nil {
				for i := 0; i < n; i++ {
					costs[i] = predSelectivityCost(preds[i].Kind, encs[i])
				}
			} else {
				for i := 0; i < n; i++ {
					costs[i] = predSelectivityCost(preds[i].Kind, columnbatch.EncRaw)
				}
			}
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
		var (
			matched []uint32
			handled bool
		)
		switch p.Kind {
		case PredInt64Range:
			if hasVerified {
				matched, handled, err = sc.verified.FilterInt64Range(
					p.Col, p.LoI64, p.HiI64, p.HasLo, p.HasHi, sc.predSel, &sc.opScratch,
				)
			} else {
				matched, handled, err = columnbatch.FilterEncodedInt64Range(
					stripe, p.Col, p.LoI64, p.HiI64, p.HasLo, p.HasHi, sc.predSel, &sc.opScratch,
				)
			}
		case PredFloat64Range:
			if hasVerified {
				matched, handled, err = sc.verified.FilterFloat64Range(
					p.Col, p.LoF64, p.HiF64, p.HasLo, p.HasHi, sc.predSel, &sc.opScratch,
				)
			} else {
				matched, handled, err = columnbatch.FilterEncodedFloat64Range(
					stripe, p.Col, p.LoF64, p.HiF64, p.HasLo, p.HasHi, sc.predSel, &sc.opScratch,
				)
			}
			if err == nil && handled && (p.StrictLo || p.StrictHi) {
				// FilterEncodedFloat64Range is inclusive; keep boundary exclusion in residual.
				hasSel = mergeCompressedSel(sc, matched, hasSel)
				residual = append(residual, *p)
				if len(sc.sel) == 0 {
					sc.residual = residual
					return sc.sel, true, residual, nil
				}
				continue
			}
		case PredBytesEq:
			if hasVerified {
				matched, handled, err = sc.verified.FilterDictEq(
					p.Col, p.BytesVal, sc.predSel, &sc.opScratch,
				)
				if err == nil && !handled {
					matched, handled, err = sc.verified.MatchTextEq(
						p.Col, p.BytesVal, sc.predSel, &sc.opScratch,
					)
				}
			} else {
				matched, handled, err = columnbatch.FilterEncodedDictEq(
					stripe, p.Col, p.BytesVal, sc.predSel, &sc.opScratch,
				)
				if err == nil && !handled {
					matched, handled, err = columnbatch.MatchEncodedTextEq(
						stripe, p.Col, p.BytesVal, sc.predSel, &sc.opScratch,
					)
				}
			}
		case PredBytesRange:
			if hasVerified {
				matched, handled, err = sc.verified.FilterDictRange(
					p.Col, p.LoBytes, p.HiBytes, p.HasLo, p.HasHi, sc.predSel, &sc.opScratch,
				)
			} else {
				matched, handled, err = columnbatch.FilterEncodedDictRange(
					stripe, p.Col, p.LoBytes, p.HiBytes, p.HasLo, p.HasHi, sc.predSel, &sc.opScratch,
				)
			}
			if err == nil && handled && (p.StrictLo || p.StrictHi) {
				hasSel = mergeCompressedSel(sc, matched, hasSel)
				residual = append(residual, *p)
				if len(sc.sel) == 0 {
					sc.residual = residual
					return sc.sel, true, residual, nil
				}
				continue
			}
		case PredBytesLike:
			rowLo, rowHi := 0, rows
			if hasSel && len(sc.sel) > 0 {
				rowLo = int(sc.sel[0])
				rowHi = int(sc.sel[len(sc.sel)-1]) + 1
			}
			if hasVerified {
				matched, handled, err = sc.verified.MatchTextLikeRange(
					p.Col, p.Pattern, p.CaseInsensitive, rowLo, rowHi, sc.predSel, &sc.opScratch,
				)
			} else if hasSel && len(sc.sel) > 0 {
				matched, handled, err = columnbatch.MatchEncodedTextLikeRange(
					stripe, p.Col, p.Pattern, p.CaseInsensitive, rowLo, rowHi, sc.predSel, &sc.opScratch,
				)
			} else {
				matched, handled, err = columnbatch.MatchEncodedTextLike(
					stripe, p.Col, p.Pattern, p.CaseInsensitive, sc.predSel, &sc.opScratch,
				)
			}
		case PredBoolEq, PredBytesTokens:
			handled = false
		}
		if err != nil {
			return nil, false, nil, err
		}
		if !handled {
			sc.predSel = matched
			residual = append(residual, *p)
			continue
		}
		hasSel = mergeCompressedSel(sc, matched, hasSel)
		if len(sc.sel) == 0 {
			sc.residual = residual
			return sc.sel, true, residual, nil
		}
	}
	sc.residual = residual
	_ = rows
	return sc.sel, hasSel, residual, nil
}

func containsFoldASCII(haystack, needle []byte) bool {
	if len(needle) == 0 {
		return true
	}
	if len(needle) > len(haystack) {
		return false
	}
	for i := range haystack {
		if haystack[i] >= 0x80 {
			return bytes.Contains(bytes.ToLower(haystack), bytes.ToLower(needle))
		}
	}
	for i := range needle {
		if needle[i] >= 0x80 {
			return bytes.Contains(bytes.ToLower(haystack), bytes.ToLower(needle))
		}
	}
	first := needle[0]
	if first >= 'A' && first <= 'Z' {
		first += 'a' - 'A'
	}
	limit := len(haystack) - len(needle)
	for i := 0; i <= limit; i++ {
		c := haystack[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c != first {
			continue
		}
		match := true
		for j := 1; j < len(needle); j++ {
			a := haystack[i+j]
			if a >= 'A' && a <= 'Z' {
				a += 'a' - 'A'
			}
			b := needle[j]
			if b >= 'A' && b <= 'Z' {
				b += 'a' - 'A'
			}
			if a != b {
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
		}
	}
	return true
}

// extractCompressedPredicates extracts conjunctive (AND) filter predicates
// from a compiled query plan into CompressedPredicate descriptors for WSK1/VTT1
// block skip pruning and Lane 1 zero-decompression stripe operators.
// hasUnhandled is true whenever any part of where still requires exact row-level
// evaluation via evalColumnarPredicate after compressed pre-filtering.
// alwaysFalse is true when conjunctive bounds are provably contradictory.
func extractCompressedPredicates(
	dst []CompressedPredicate,
	where *compiledPredicate,
	valuePaths []compiledPath,
	colNames []string,
	schema *ColumnarSchema,
) (preds []CompressedPredicate, hasUnhandled bool, alwaysFalse bool) {
	preds = dst[:0]
	if where == nil || len(colNames) == 0 {
		return preds, false, false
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

	var walk func(n *compiledPredicate)
	walk = func(n *compiledPredicate) {
		if n == nil || alwaysFalse {
			return
		}
		switch n.kind {
		case predAnd:
			for _, kid := range n.kids {
				walk(kid)
			}
		case predCmp:
			ci, ct, ok := colIdx(n.col)
			if !ok {
				hasUnhandled = true
				return
			}
			if n.op == Ne {
				hasUnhandled = true
				return
			}
			switch n.lit.kind {
			case kindNumber:
				if ct == columnbatch.TypeFloat64 || !n.lit.isInt {
					f, fok := n.lit.float64OfNumber()
					if !fok || math.IsNaN(f) {
						hasUnhandled = true
						return
					}
					var uh bool
					preds, uh = appendFloat64CmpPred(preds, ci, n.op, f)
					if uh {
						hasUnhandled = true
					}
					return
				}
				var uh, af bool
				preds, uh, af = appendInt64CmpPred(preds, ci, n.op, n.lit.ival)
				if af {
					alwaysFalse = true
				} else if uh {
					hasUnhandled = true
				}
			case kindString:
				var uh bool
				preds, uh = appendBytesCmpPred(preds, ci, n.op, byteview.Bytes(n.lit.sval))
				if uh {
					hasUnhandled = true
				}
			case kindBool:
				if n.op == Eq {
					preds = append(preds, CompressedPredicate{Kind: PredBoolEq, Col: ci, BoolVal: n.lit.bval})
					// FilterEncoded does not have a dedicated bool operator yet; skip pruning uses it cleanly.
					hasUnhandled = true
				} else {
					hasUnhandled = true
				}
			default:
				hasUnhandled = true
			}
		case predLike:
			ci, _, ok := colIdx(n.col)
			if !ok {
				hasUnhandled = true
				return
			}
			preds = append(preds, CompressedPredicate{
				Kind:            PredBytesLike,
				Col:             ci,
				Pattern:         n.pattern,
				PatternBytes:    byteview.Bytes(n.pattern),
				CaseInsensitive: n.insensitive,
			})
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
					if ct == columnbatch.TypeFloat64 || !lit.isInt {
						if f, fok := lit.float64OfNumber(); fok && !math.IsNaN(f) {
							preds = append(preds, CompressedPredicate{Kind: PredFloat64Range, Col: ci, LoF64: f, HiF64: f, HasLo: true, HasHi: true})
							return
						}
					} else {
						preds = append(preds, CompressedPredicate{Kind: PredInt64Range, Col: ci, LoI64: lit.ival, HiI64: lit.ival, HasLo: true, HasHi: true})
						return
					}
				case kindString:
					preds = append(preds, CompressedPredicate{Kind: PredBytesEq, Col: ci, BytesVal: byteview.Bytes(lit.sval)})
					return
				}
			}
			// Multi-element IN: push min/max hull for sound block skip pruning & range narrowing; keep exact IN check in residual.
			hasUnhandled = true
			if n.lits[0].kind == kindNumber {
				if ct == columnbatch.TypeFloat64 || !n.lits[0].isInt {
					var lo, hi float64
					valid := true
					for i := range n.lits {
						if n.lits[i].kind != kindNumber {
							valid = false
							break
						}
						f, fok := n.lits[i].float64OfNumber()
						if !fok || math.IsNaN(f) {
							valid = false
							break
						}
						if i == 0 || f < lo {
							lo = f
						}
						if i == 0 || f > hi {
							hi = f
						}
					}
					if valid {
						preds = append(preds, CompressedPredicate{Kind: PredFloat64Range, Col: ci, LoF64: lo, HiF64: hi, HasLo: true, HasHi: true})
					}
				} else {
					var lo, hi int64
					valid := true
					for i := range n.lits {
						if n.lits[i].kind != kindNumber || !n.lits[i].isInt {
							valid = false
							break
						}
						v := n.lits[i].ival
						if i == 0 || v < lo {
							lo = v
						}
						if i == 0 || v > hi {
							hi = v
						}
					}
					if valid {
						preds = append(preds, CompressedPredicate{Kind: PredInt64Range, Col: ci, LoI64: lo, HiI64: hi, HasLo: true, HasHi: true})
					}
				}
			} else if n.lits[0].kind == kindString {
				var lo, hi []byte
				valid := true
				for i := range n.lits {
					if n.lits[i].kind != kindString {
						valid = false
						break
					}
					b := byteview.Bytes(n.lits[i].sval)
					if i == 0 || bytes.Compare(b, lo) < 0 {
						lo = b
					}
					if i == 0 || bytes.Compare(b, hi) > 0 {
						hi = b
					}
				}
				if valid {
					preds = append(preds, CompressedPredicate{Kind: PredBytesRange, Col: ci, LoBytes: lo, HiBytes: hi, HasLo: true, HasHi: true})
				}
			}
		default:
			hasUnhandled = true
		}
	}
	walk(where)
	return preds, hasUnhandled, alwaysFalse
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
func extractASTCompressedPreds(
	dst []CompressedPredicate,
	where *sqlast.Expr,
	schema *ColumnarSchema,
	args []any,
) (preds []CompressedPredicate, hasUnhandled bool, alwaysFalse bool) {
	preds = dst[:0]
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
		if e.Negated && e.Kind != sqlast.ExprAnd {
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
		case sqlast.ExprCompare:
			if e.RightPath != nil || e.ScalarLeft != nil || e.ScalarRight != nil || e.Subquery != nil || e.Agg != sqlast.AggNone {
				hasUnhandled = true
				return
			}
			ci, ct, ok := colIdx(e.Path)
			qOp, opOK := sqlOpToQueryOp(e.Op)
			if !ok || !opOK {
				hasUnhandled = true
				return
			}
			if isInt, iv, fv, nok := resolveNum(e.Value); nok {
				if ct == columnbatch.TypeInt64 || ct == columnbatch.TypeDecimal {
					if !isInt {
						hasUnhandled = true
						return
					}
					var uh, af bool
					preds, uh, af = appendInt64CmpPred(preds, ci, qOp, iv)
					if af {
						alwaysFalse = true
					} else if uh {
						hasUnhandled = true
					}
					return
				}
				if ct == columnbatch.TypeFloat64 {
					var uh bool
					preds, uh = appendFloat64CmpPred(preds, ci, qOp, fv)
					if uh {
						hasUnhandled = true
					}
					return
				}
				hasUnhandled = true
				return
			}
			if s, sok := resolveStr(e.Value); sok && ct == columnbatch.TypeBytes {
				var uh bool
				preds, uh = appendBytesCmpPred(preds, ci, qOp, byteview.Bytes(s))
				if uh {
					hasUnhandled = true
				}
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
			preds = append(preds, CompressedPredicate{
				Kind:            PredBytesLike,
				Col:             ci,
				Pattern:         pat,
				PatternBytes:    byteview.Bytes(pat),
				CaseInsensitive: e.Insensitive,
			})
		case sqlast.ExprIn:
			if len(e.List) != 1 || e.Subquery != nil {
				hasUnhandled = true
				return
			}
			ci, ct, ok := colIdx(e.Path)
			if !ok {
				hasUnhandled = true
				return
			}
			if isInt, iv, fv, nok := resolveNum(e.List[0]); nok {
				if (ct == columnbatch.TypeInt64 || ct == columnbatch.TypeDecimal) && isInt {
					preds = append(preds, CompressedPredicate{Kind: PredInt64Range, Col: ci, LoI64: iv, HiI64: iv, HasLo: true, HasHi: true})
					return
				}
				if ct == columnbatch.TypeFloat64 {
					preds = append(preds, CompressedPredicate{Kind: PredFloat64Range, Col: ci, LoF64: fv, HiF64: fv, HasLo: true, HasHi: true})
					return
				}
			} else if s, sok := resolveStr(e.List[0]); sok && ct == columnbatch.TypeBytes {
				preds = append(preds, CompressedPredicate{Kind: PredBytesEq, Col: ci, BytesVal: byteview.Bytes(s)})
				return
			}
			hasUnhandled = true
		default:
			hasUnhandled = true
		}
	}
	walk(where)
	return preds, hasUnhandled, alwaysFalse
}
