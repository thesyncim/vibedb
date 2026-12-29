package query

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/bits"
	"strconv"
	"strings"
	"sync"

	"github.com/thesyncim/vibecodec/columnbatch"
	sqlast "github.com/thesyncim/vibedb/sql"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibemem/memlife"
)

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
	order := stackOrAlloc(orderBuf[:], n)
	for i := 0; i < n; i++ {
		order[i] = i
	}
	// Validate VCSB header + CRC32C ONCE per block for all predicates, and
	// evaluate predicates in selectivity/cost order (EncConst/EncRLE/EncDict Eq FIRST,
	// numeric ranges next, text LIKE/ILIKE LAST) so selective filters narrow the row
	// range before expensive text codecs run.
	hasVerified := columnbatch.OpenVerifiedStripe(stripe, &sc.verified) == nil
	if n > 1 {
		costs := stackOrAlloc(costBuf[:], n)
		if hasVerified {
			for i := 0; i < n; i++ {
				costs[i] = predSelectivityCost(preds[i].Kind, sc.verified.ColEncoding(preds[i].Col))
			}
		} else {
			cols := stackOrAlloc(colBuf[:], n)
			encs := stackOrAlloc(encBuf[:], n)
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
		matched, handled, keepResidual, err := evalSingleCompressedPred(p, stripe, rows, hasVerified, hasSel, sc.sel, sc)
		if err != nil {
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
	stripe []byte,
	rows int,
	hasVerified, hasSel bool,
	sel []uint32,
	sc *CompressedExecScratch,
) (matched []uint32, handled, keepResidual bool, err error) {
	switch p.Kind {
	case PredInt64Range:
		if hasVerified {
			matched, handled, err = sc.verified.FilterInt64Range(p.Col, p.LoI64, p.HiI64, p.HasLo, p.HasHi, sc.predSel, &sc.opScratch)
		} else {
			matched, handled, err = columnbatch.FilterEncodedInt64Range(stripe, p.Col, p.LoI64, p.HiI64, p.HasLo, p.HasHi, sc.predSel, &sc.opScratch)
		}
	case PredFloat64Range:
		if hasVerified && sc.verified.ColEncoding(p.Col) == columnbatch.EncALP {
			if alpMatched, alpOK := tryFilterStripeALPZeroDecomp(stripe, rows, p.Col, p.LoF64, p.HiF64, p.HasLo, p.HasHi, p.StrictLo, p.StrictHi, sc.predSel); alpOK {
				return alpMatched, true, false, nil
			}
		}
		if hasVerified {
			matched, handled, err = sc.verified.FilterFloat64Range(p.Col, p.LoF64, p.HiF64, p.HasLo, p.HasHi, sc.predSel, &sc.opScratch)
		} else {
			matched, handled, err = columnbatch.FilterEncodedFloat64Range(stripe, p.Col, p.LoF64, p.HiF64, p.HasLo, p.HasHi, sc.predSel, &sc.opScratch)
		}
		// FilterEncodedFloat64Range is inclusive; keep boundary exclusion in residual.
		keepResidual = p.StrictLo || p.StrictHi
	case PredBytesEq:
		if hasVerified && sc.verified.ColEncoding(p.Col) == columnbatch.EncFSST {
			if fsstMatched, fsstOK := tryFilterStripeFSSTZeroDecomp(stripe, rows, p.Col, p.BytesVal, false, sc.predSel); fsstOK {
				return fsstMatched, true, false, nil
			}
		}
		if hasVerified {
			matched, handled, err = sc.verified.FilterDictEq(p.Col, p.BytesVal, sc.predSel, &sc.opScratch)
			if err == nil && !handled {
				matched, handled, err = sc.verified.MatchTextEq(p.Col, p.BytesVal, sc.predSel, &sc.opScratch)
			}
		} else {
			matched, handled, err = columnbatch.FilterEncodedDictEq(stripe, p.Col, p.BytesVal, sc.predSel, &sc.opScratch)
			if err == nil && !handled {
				matched, handled, err = columnbatch.MatchEncodedTextEq(stripe, p.Col, p.BytesVal, sc.predSel, &sc.opScratch)
			}
		}
	case PredBytesRange:
		if hasVerified {
			matched, handled, err = sc.verified.FilterDictRange(p.Col, p.LoBytes, p.HiBytes, p.HasLo, p.HasHi, sc.predSel, &sc.opScratch)
		} else {
			matched, handled, err = columnbatch.FilterEncodedDictRange(stripe, p.Col, p.LoBytes, p.HiBytes, p.HasLo, p.HasHi, sc.predSel, &sc.opScratch)
		}
		keepResidual = p.StrictLo || p.StrictHi
	case PredBytesLike:
		if hasVerified && sc.verified.ColEncoding(p.Col) == columnbatch.EncFSST {
			if prefix, pok := extractLiteralLikePrefix(p.Pattern, p.CaseInsensitive); pok {
				if fsstMatched, fsstOK := tryFilterStripeFSSTZeroDecomp(stripe, rows, p.Col, prefix, true, sc.predSel); fsstOK {
					return fsstMatched, true, false, nil
				}
			}
		}
		rowLo, rowHi := 0, rows
		if hasSel && len(sel) > 0 {
			rowLo, rowHi = int(sel[0]), int(sel[len(sel)-1])+1
		}
		if hasVerified {
			matched, handled, err = sc.verified.MatchTextLikeRange(p.Col, p.Pattern, p.CaseInsensitive, rowLo, rowHi, sc.predSel, &sc.opScratch)
		} else if hasSel && len(sel) > 0 {
			matched, handled, err = columnbatch.MatchEncodedTextLikeRange(stripe, p.Col, p.Pattern, p.CaseInsensitive, rowLo, rowHi, sc.predSel, &sc.opScratch)
		} else {
			matched, handled, err = columnbatch.MatchEncodedTextLike(stripe, p.Col, p.Pattern, p.CaseInsensitive, sc.predSel, &sc.opScratch)
		}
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
		if col.IsNull(row) {
			return false
		}
		switch p.Kind {
		case PredInt64Range:
			v := col.I64[row]
			if (p.HasLo && v < p.LoI64) || (p.HasHi && v > p.HiI64) {
				return false
			}
		case PredInt128Range:
			if col.Type != columnbatch.TypeInt64 && col.Type != columnbatch.TypeDecimal {
				return false
			}
			v := exprjit.Int128FromI64(col.I64[row])
			if (p.HasLo && v.CmpSigned(p.LoI128) < 0) || (p.HasHi && v.CmpSigned(p.HiI128) > 0) {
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
		if n.sem != semanticDefault {
			hasUnhandled = true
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
			// Multi-element IN: push min/max hull for sound block skip pruning & range narrowing; keep exact IN check in residual.
			hasUnhandled = true
			preds = appendInHull(preds, ci, ct, n.lits)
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
				if ((ct == columnbatch.TypeInt64 || ct == columnbatch.TypeDecimal) && isInt) || ct == columnbatch.TypeFloat64 {
					preds, _ = appendSingleNumEq(preds, ci, ct, isInt, iv, fv)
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

const (
	sotaKernelCacheMax = 32
	sotaMinBatchRows   = 16
	sotaScratchMaxCap  = 1 << 20
	vcsbHeaderBytes    = 16
	vcsbColAllValid    = uint8(1 << 0)
	vcsbColAllNull     = uint8(1 << 1)
	alpHeaderBytes     = 20
	alpMaxExp          = 18
	alpMaxSafeMantissa = int64(9_007_199_254_740_991)
)

var sotaALPPow10 = [alpMaxExp + 1]float64{
	1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9,
	1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18,
}

type sotaPredScratch struct {
	views     []exprjit.StringView16
	i128      []exprjit.Int128
	nulls     []uint64
	excBitmap []uint64
	excVals   []float64
	packed    []byte
	outIdx    []uint32
	dictStrs  []string
}

func (s *sotaPredScratch) resetForPool() bool {
	if s == nil {
		return false
	}
	s.views = memlife.ReuseCap(s.views, sotaScratchMaxCap/16)
	s.i128 = memlife.ReuseCap(s.i128, sotaScratchMaxCap/16)
	s.nulls = memlife.ReuseCap(s.nulls, sotaScratchMaxCap/64)
	s.excBitmap = memlife.ReuseCap(s.excBitmap, sotaScratchMaxCap/64)
	s.excVals = memlife.ReuseCap(s.excVals, sotaScratchMaxCap/8)
	s.packed = memlife.ReuseBytes(s.packed, sotaScratchMaxCap)
	s.outIdx = memlife.ReuseCap(s.outIdx, sotaScratchMaxCap/4)
	clear(s.dictStrs)
	s.dictStrs = memlife.ReuseCap(s.dictStrs, 4096)
	return true
}

var (
	sotaJITCache        = exprjit.NewCodeCache(exprjit.DefaultCodeCacheBytes)
	sotaPredScratchPool = memlife.NewPool(func() *sotaPredScratch { return &sotaPredScratch{} }, (*sotaPredScratch).resetForPool)

	sotaStrViewMu    sync.RWMutex
	sotaStrViewCache = make(map[exprjit.StrView16Query]*exprjit.CompiledStrView16, 16)

	sotaInt128Mu    sync.RWMutex
	sotaInt128Cache = make(map[exprjit.Int128Query]*exprjit.CompiledInt128, 16)

	sotaEddiesOnce sync.Once
	sotaEddiesExec *exprjit.EddiesExecutor
	sotaEddiesErr  error
)

func getSotaEddiesExecutor() (*exprjit.EddiesExecutor, error) {
	sotaEddiesOnce.Do(func() {
		sotaEddiesExec, sotaEddiesErr = exprjit.NewEddiesExecutor(sotaJITCache, exprjit.EddiesConfig{})
	})
	return sotaEddiesExec, sotaEddiesErr
}

// EvalEddiesMultiConjunctAgg executes a multi-conjunct filter+aggregate through
// vibeexpr v0.4.0's adaptive EddiesExecutor (Hellerstein (1-sel)/cost ranking).
func EvalEddiesMultiConjunctAgg(conjuncts []exprjit.EddiesConjunct, aggProg *exprjit.Program, in *exprjit.EvalInput, res *exprjit.EvalResult) error {
	ex, err := getSotaEddiesExecutor()
	if err != nil {
		return err
	}
	return ex.EvalConjunctAgg(conjuncts, aggProg, in, res)
}

func acquireStrView16Kernel(q exprjit.StrView16Query) (*exprjit.CompiledStrView16, error) {
	sotaStrViewMu.RLock()
	cp := sotaStrViewCache[q]
	sotaStrViewMu.RUnlock()
	if cp != nil {
		return cp, nil
	}
	compiled, err := exprjit.CompileStrView16(q)
	if err != nil {
		return nil, err
	}
	sotaStrViewMu.Lock()
	if old := sotaStrViewCache[q]; old != nil {
		sotaStrViewMu.Unlock()
		compiled.Release()
		return old, nil
	}
	if len(sotaStrViewCache) >= sotaKernelCacheMax {
		for k, v := range sotaStrViewCache {
			v.Release()
			delete(sotaStrViewCache, k)
			break
		}
	}
	sotaStrViewCache[q] = compiled
	sotaStrViewMu.Unlock()
	return compiled, nil
}

func acquireInt128Kernel(q exprjit.Int128Query) (*exprjit.CompiledInt128, error) {
	sotaInt128Mu.RLock()
	cp := sotaInt128Cache[q]
	sotaInt128Mu.RUnlock()
	if cp != nil {
		return cp, nil
	}
	compiled, err := exprjit.CompileInt128(q)
	if err != nil {
		return nil, err
	}
	sotaInt128Mu.Lock()
	if old := sotaInt128Cache[q]; old != nil {
		sotaInt128Mu.Unlock()
		compiled.Release()
		return old, nil
	}
	if len(sotaInt128Cache) >= sotaKernelCacheMax {
		for k, v := range sotaInt128Cache {
			v.Release()
			delete(sotaInt128Cache, k)
			break
		}
	}
	sotaInt128Cache[q] = compiled
	sotaInt128Mu.Unlock()
	return compiled, nil
}

func buildStrView16FromColumn(dst []exprjit.StringView16, col *columnbatch.Column) ([]exprjit.StringView16, bool) {
	if col == nil || col.Type != columnbatch.TypeBytes || col.Rows <= 0 {
		return dst[:0], false
	}
	rows := col.Rows
	dst = resize(dst, rows)
	hasDict := col.HasDict()
	if !hasDict && len(col.Refs) < rows {
		return dst[:0], false
	}
	arena := col.Arena
	for r := range rows {
		if col.IsNull(r) {
			dst[r] = exprjit.StringView16{}
			continue
		}
		var off, length int
		if hasDict {
			off, length = columnbatch.UnpackRef(col.DictRefs[col.DictCodes[r]])
		} else {
			off, length = columnbatch.UnpackRef(col.Refs[r])
		}
		if off < 0 || length < 0 || uint64(off)+uint64(length) > uint64(len(arena)) {
			return dst[:0], false
		}
		if length <= exprjit.StringView16MaxInline {
			dst[r] = exprjit.MakeStringView16Inline(arena[off : off+length])
		} else {
			dst[r] = exprjit.StringView16{
				Len:    uint32(length),
				Prefix: binary.BigEndian.Uint32(arena[off : off+4]),
				Tail:   uint64(off),
			}
		}
	}
	return dst, true
}

// FilterStrView16Column filters a TypeBytes column via exprjit.CompileStrView16
// (inline <=12B comparisons in registers, zero-copy arena offset for >12B).
func FilterStrView16Column(col *columnbatch.Column, op exprjit.StrView16Op, target []byte, out []uint32) ([]uint32, bool, error) {
	if col == nil || col.Type != columnbatch.TypeBytes || col.Rows <= 0 {
		return out[:0], false, nil
	}
	sc := sotaPredScratchPool.Get()
	defer sotaPredScratchPool.Put(sc)

	views, ok := buildStrView16FromColumn(sc.views, col)
	if !ok {
		return out[:0], false, nil
	}
	sc.views = views
	cp, err := acquireStrView16Kernel(exprjit.StrView16Query{Op: op, Sink: exprjit.SinkFilterIndices})
	if err != nil {
		return out[:0], false, err
	}
	out = resize(out, col.Rows)
	in := exprjit.StrView16Input{
		RowCount:   col.Rows,
		Col:        views,
		Arena:      col.Arena,
		ColNoNull:  !col.HasNulls(),
		Target:     target,
		OutIndices: out,
	}
	if col.HasNulls() {
		in.Nulls = col.Nulls
	}
	var res exprjit.EvalResult
	if err := cp.Eval(&in, &res); err != nil {
		return out[:0], false, err
	}
	return out[:res.Count], true, nil
}

// EvalInt128Column executes a cached native/fallback exprjit.CompiledInt128
// kernel over a 128-bit integer column (DECIMAL(38,s) / UUID).
func EvalInt128Column(q exprjit.Int128Query, vals []exprjit.Int128, nulls []uint64, paramA, paramB exprjit.Int128, outIndices []uint32, outBitmask []uint64, res *exprjit.Int128Result) error {
	cp, err := acquireInt128Kernel(q)
	if err != nil {
		return err
	}
	in := exprjit.Int128Input{
		RowCount:   len(vals),
		Col:        vals,
		Nulls:      nulls,
		ColNoNull:  len(nulls) == 0,
		ParamA:     paramA,
		ParamB:     paramB,
		OutIndices: outIndices,
		OutBitmask: outBitmask,
	}
	return cp.Eval(&in, res)
}

func filterInt128Residual(col *columnbatch.Column, lo, hi exprjit.Int128, hasLo, hasHi bool, out []uint32) ([]uint32, bool) {
	if col == nil || (col.Type != columnbatch.TypeInt64 && col.Type != columnbatch.TypeDecimal) || col.Rows <= 0 {
		return out[:0], false
	}
	var op exprjit.Int128Op
	paramA, paramB := lo, hi
	switch {
	case hasLo && hasHi:
		op = exprjit.Int128OpBetween
	case hasLo:
		op = exprjit.Int128OpGe
	case hasHi:
		op = exprjit.Int128OpLe
		paramA = hi
	default:
		return out[:0], false
	}
	sc := sotaPredScratchPool.Get()
	defer sotaPredScratchPool.Put(sc)

	sc.i128 = resize(sc.i128, col.Rows)
	for r := range col.Rows {
		sc.i128[r] = exprjit.Int128FromI64(col.I64[r])
	}
	out = resize(out, col.Rows)
	var nulls []uint64
	if col.HasNulls() {
		nulls = col.Nulls
	}
	var res exprjit.Int128Result
	if err := EvalInt128Column(exprjit.Int128Query{Op: op, Sink: exprjit.SinkFilterIndices}, sc.i128, nulls, paramA, paramB, out, nil, &res); err != nil {
		return out[:0], false
	}
	return out[:res.Count], true
}

func extractLiteralLikePrefix(pattern string, insensitive bool) ([]byte, bool) {
	if insensitive || len(pattern) < 2 || pattern[len(pattern)-1] != '%' {
		return nil, false
	}
	prefix := pattern[:len(pattern)-1]
	if strings.ContainsAny(prefix, "%_\\") {
		return nil, false
	}
	return byteview.Bytes(prefix), true
}

func dictPackedWidth(dictLen int) (uint64, bool) {
	if dictLen <= 0 {
		return 2, true
	}
	need := bits.Len(uint(dictLen - 1))
	for _, w := range [...]uint64{2, 4, 8, 16, 32} {
		if int(w) >= need {
			return w, true
		}
	}
	return 0, false
}

func packCodesLSB(dst []byte, codes []uint32, width uint64) []byte {
	nBytes := (len(codes)*int(width) + 7) >> 3
	dst = resize(dst, nBytes)
	clear(dst)
	if width == 8 {
		for i, c := range codes {
			dst[i] = byte(c)
		}
		return dst
	}
	w := uint(width)
	mask := (uint64(1) << w) - 1
	for i, c := range codes {
		bitOff := uint(i) * w
		bi := bitOff >> 3
		shift := bitOff & 7
		v := (uint64(c) & mask) << shift
		for v != 0 && bi < uint(len(dst)) {
			dst[bi] |= byte(v)
			v >>= 8
			bi++
		}
	}
	return dst
}

// EvalDictPredicateJIT rewrites a dictionary string predicate via
// exprjit.RewriteDictPredicate (zero-string-decode integer bitset/bitmap IR)
// and evaluates it over col.DictCodes via the shared exprjit.CodeCache.
func EvalDictPredicateJIT(col *columnbatch.Column, kind exprjit.DictPredKind, target string, inSet []string, out []uint32) ([]uint32, bool, error) {
	if col == nil || !col.HasDict() || col.Rows <= 0 {
		return out[:0], false, nil
	}
	width, ok := dictPackedWidth(len(col.DictRefs))
	if !ok {
		return out[:0], false, nil
	}
	sc := sotaPredScratchPool.Get()
	defer sotaPredScratchPool.Put(sc)

	sc.dictStrs = resize(sc.dictStrs, len(col.DictRefs))
	for i := range col.DictRefs {
		sc.dictStrs[i] = string(col.DictBytes(uint32(i)))
	}
	prog, bitmap, ok := exprjit.RewriteDictPredicate(sc.dictStrs, 0, width, kind, target, inSet)
	if !ok {
		return out[:0], false, nil
	}
	prog.Sink = exprjit.SinkFilterIndices
	sc.packed = packCodesLSB(sc.packed, col.DictCodes, width)
	out = resize(out, col.Rows)

	in := exprjit.EvalInput{
		RowCount:   col.Rows,
		Bitset:     bitmap,
		OutIndices: out,
	}
	in.CompressedCols[0] = sc.packed
	if col.HasNulls() {
		in.ColNulls[0] = col.Nulls
	}
	var res exprjit.EvalResult
	if err := sotaJITCache.Eval(prog, &in, &res); err != nil {
		return out[:0], false, err
	}
	return out[:res.Count], true, nil
}

func evalResidualBatch(dst []uint32, b *columnbatch.Batch, chunkStart, chunkRows int, selSlice []uint32, cols []int, residual []CompressedPredicate) []uint32 {
	dst = dst[:0]
	if len(residual) == 0 {
		if selSlice == nil {
			for r := range chunkRows {
				dst = append(dst, uint32(r))
			}
			return dst
		}
		for _, sr := range selSlice {
			dst = append(dst, uint32(int(sr)-chunkStart))
		}
		return dst
	}
	if selSlice == nil && chunkRows >= sotaMinBatchRows {
		if matched, usedIdx, ok := tryEvalFirstResidualJIT(b, cols, residual, dst); ok {
			if len(residual) == 1 {
				return matched
			}
			keep := 0
			for _, r := range matched {
				if evalResidualRowSkip(b, int(r), cols, residual, usedIdx) {
					matched[keep] = r
					keep++
				}
			}
			return matched[:keep]
		}
	}
	if selSlice == nil {
		for r := range chunkRows {
			if evalResidualRow(b, r, cols, residual) {
				dst = append(dst, uint32(r))
			}
		}
		return dst
	}
	for _, sr := range selSlice {
		localRow := int(sr) - chunkStart
		if evalResidualRow(b, localRow, cols, residual) {
			dst = append(dst, uint32(localRow))
		}
	}
	return dst
}

func evalResidualRowSkip(b *columnbatch.Batch, row int, cols []int, preds []CompressedPredicate, skipIdx int) bool {
	for i := range preds {
		if i == skipIdx {
			continue
		}
		if !evalResidualRow(b, row, cols, preds[i:i+1]) {
			return false
		}
	}
	return true
}

func tryEvalFirstResidualJIT(b *columnbatch.Batch, cols []int, preds []CompressedPredicate, dst []uint32) ([]uint32, int, bool) {
	for i := range preds {
		p := &preds[i]
		ci := joinColPos(cols, p.Col)
		if ci < 0 || ci >= len(b.Cols) {
			continue
		}
		col := &b.Cols[ci]
		switch p.Kind {
		case PredBytesEq:
			if col.HasDict() {
				if m, ok, err := EvalDictPredicateJIT(col, exprjit.DictPredEq, byteview.String(p.BytesVal), nil, dst); err == nil && ok {
					return m, i, true
				}
			}
			if m, ok, err := FilterStrView16Column(col, exprjit.StrOpEq, p.BytesVal, dst); err == nil && ok {
				return m, i, true
			}
		case PredBytesRange:
			if p.HasLo != p.HasHi {
				op, target := exprjit.StrOpGe, p.LoBytes
				if p.HasLo && p.StrictLo {
					op = exprjit.StrOpGt
				} else if p.HasHi {
					op, target = exprjit.StrOpLe, p.HiBytes
					if p.StrictHi {
						op = exprjit.StrOpLt
					}
				}
				if m, ok, err := FilterStrView16Column(col, op, target, dst); err == nil && ok {
					return m, i, true
				}
			}
		case PredBytesLike:
			if prefix, ok := extractLiteralLikePrefix(p.Pattern, p.CaseInsensitive); ok {
				if col.HasDict() {
					if m, dok, err := EvalDictPredicateJIT(col, exprjit.DictPredPrefix, byteview.String(prefix), nil, dst); err == nil && dok {
						return m, i, true
					}
				}
				if m, sok, err := FilterStrView16Column(col, exprjit.StrOpPrefix, prefix, dst); err == nil && sok {
					return m, i, true
				}
			}
		case PredInt128Range:
			if m, ok := filterInt128Residual(col, p.LoI128, p.HiI128, p.HasLo, p.HasHi, dst); ok {
				return m, i, true
			}
		}
	}
	return dst[:0], -1, false
}

type stripeALPView struct {
	allNull  bool
	nullData []byte
	scale    float64
	bw       int
	minM     int64
	packed   []byte
	excCount int
	excIdx   []byte
	excBits  []byte
}

func parseStripeALPCol(stripe []byte, colIdx, rows int) (stripeALPView, bool) {
	if rows <= 0 || colIdx < 0 || len(stripe) < vcsbHeaderBytes || string(stripe[:4]) != "VCSB" || stripe[4] != 1 || stripe[5] != 0 {
		return stripeALPView{}, false
	}
	numCols := int(binary.LittleEndian.Uint16(stripe[6:8]))
	if colIdx >= numCols {
		return stripeALPView{}, false
	}
	pos := vcsbHeaderBytes
	var colType columnbatch.ColType
	var enc columnbatch.Encoding
	var colFlags uint8
	var payload []byte
	for i := 0; i <= colIdx; i++ {
		if len(stripe)-pos < 2 {
			return stripeALPView{}, false
		}
		nameLen := int(binary.LittleEndian.Uint16(stripe[pos : pos+2]))
		pos += 2
		if nameLen+8 > len(stripe)-pos {
			return stripeALPView{}, false
		}
		pos += nameLen
		colType = columnbatch.ColType(stripe[pos])
		enc = columnbatch.Encoding(stripe[pos+1])
		colFlags = stripe[pos+2]
		pLen := int(binary.LittleEndian.Uint32(stripe[pos+4 : pos+8]))
		pos += 8
		if pLen < 0 || pLen > len(stripe)-pos {
			return stripeALPView{}, false
		}
		payload = stripe[pos : pos+pLen]
		pos += pLen
	}
	if colType != columnbatch.TypeFloat64 || enc != columnbatch.EncALP {
		return stripeALPView{}, false
	}
	var out stripeALPView
	switch colFlags {
	case vcsbColAllNull:
		out.allNull = true
		return out, true
	case vcsbColAllValid:
	case 0:
		nb := columnbatch.NullWords(rows) * 8
		if len(payload) < nb {
			return stripeALPView{}, false
		}
		out.nullData = payload[:nb]
		payload = payload[nb:]
	default:
		return stripeALPView{}, false
	}
	// Only FOR mode (mode==0) with power-of-2 bitwidth and fac>=exp (exact pow10 multiplier).
	if len(payload) < alpHeaderBytes+4 {
		return stripeALPView{}, false
	}
	exp, fac, mode, bw := payload[0], payload[1], payload[2], int(payload[3])
	if mode != 0 || exp > alpMaxExp || fac > alpMaxExp || fac < exp {
		return stripeALPView{}, false
	}
	if bw != 2 && bw != 4 && bw != 8 && bw != 16 && bw != 32 {
		return stripeALPView{}, false
	}
	minM := int64(binary.LittleEndian.Uint64(payload[4:12]))
	maxM := int64(binary.LittleEndian.Uint64(payload[12:20]))
	if minM > maxM || minM < -alpMaxSafeMantissa || maxM > alpMaxSafeMantissa {
		return stripeALPView{}, false
	}
	packedLen := (rows*bw + 7) >> 3
	if len(payload) < alpHeaderBytes+packedLen+4 {
		return stripeALPView{}, false
	}
	excCount := int(binary.LittleEndian.Uint32(payload[alpHeaderBytes+packedLen : alpHeaderBytes+packedLen+4]))
	excBase := alpHeaderBytes + packedLen + 4
	if excCount < 0 || excCount > rows || excBase+excCount*12 != len(payload) {
		return stripeALPView{}, false
	}
	out.scale = sotaALPPow10[fac-exp]
	out.bw = bw
	out.minM = minM
	out.packed = payload[alpHeaderBytes : alpHeaderBytes+packedLen]
	out.excCount = excCount
	out.excIdx = payload[excBase : excBase+excCount*4]
	out.excBits = payload[excBase+excCount*4:]
	return out, true
}

func tryFilterStripeALPZeroDecomp(stripe []byte, rows, colIdx int, lo, hi float64, hasLo, hasHi, strictLo, strictHi bool, dst []uint32) ([]uint32, bool) {
	if (!hasLo && !hasHi) || (hasLo && math.IsNaN(lo)) || (hasHi && math.IsNaN(hi)) {
		return dst[:0], false
	}
	av, ok := parseStripeALPCol(stripe, colIdx, rows)
	if !ok {
		return dst[:0], false
	}
	if av.allNull {
		return dst[:0], true
	}

	nodes := make([]exprjit.Node, 0, 6)
	nodes = append(nodes, exprjit.ColRefALP(0, uint64(av.bw), av.minM))
	filterIdx := int32(-1)
	if hasLo {
		nodes = append(nodes, exprjit.F64Const(lo))
		op := exprjit.OpF64Ge
		if strictLo {
			op = exprjit.OpF64Gt
		}
		filterIdx = int32(len(nodes))
		nodes = append(nodes, exprjit.Binary(op, 0, filterIdx-1))
	}
	if hasHi {
		cIdx := int32(len(nodes))
		nodes = append(nodes, exprjit.F64Const(hi))
		op := exprjit.OpF64Le
		if strictHi {
			op = exprjit.OpF64Lt
		}
		hIdx := int32(len(nodes))
		nodes = append(nodes, exprjit.Binary(op, 0, cIdx))
		if filterIdx >= 0 {
			nodes = append(nodes, exprjit.Binary(exprjit.OpAnd, filterIdx, hIdx))
			filterIdx = int32(len(nodes) - 1)
		} else {
			filterIdx = hIdx
		}
	}
	prog := &exprjit.Program{
		Nodes:      nodes,
		NumCols:    1,
		FilterNode: int(filterIdx),
		ValueNode:  -1,
		GroupCol:   -1,
		GroupCol2:  -1,
		Sink:       exprjit.SinkFilterIndices,
	}

	sc := sotaPredScratchPool.Get()
	defer sotaPredScratchPool.Put(sc)

	dst = resize(dst, rows)
	in := exprjit.EvalInput{
		RowCount:   rows,
		OutIndices: dst,
	}
	in.CompressedCols[0] = av.packed
	in.ALPScale[0] = av.scale
	if len(av.nullData) > 0 {
		nw := columnbatch.NullWords(rows)
		sc.nulls = resize(sc.nulls, nw)
		for i := range nw {
			sc.nulls[i] = binary.LittleEndian.Uint64(av.nullData[i*8 : i*8+8])
		}
		in.ColNulls[0] = sc.nulls
	}
	if av.excCount > 0 {
		nw := columnbatch.NullWords(rows)
		sc.excBitmap = resize(sc.excBitmap, nw)
		clear(sc.excBitmap)
		sc.excVals = resize(sc.excVals, rows)
		for k := range av.excCount {
			r := int(binary.LittleEndian.Uint32(av.excIdx[k*4 : k*4+4]))
			sc.excBitmap[r>>6] |= uint64(1) << (uint(r) & 63)
			sc.excVals[r] = math.Float64frombits(binary.LittleEndian.Uint64(av.excBits[k*8 : k*8+8]))
		}
		in.ALPExcBitmap[0] = sc.excBitmap
		in.ALPExcVals[0] = sc.excVals
	}
	var res exprjit.EvalResult
	if err := sotaJITCache.Eval(prog, &in, &res); err != nil {
		return dst[:0], false
	}
	return dst[:res.Count], true
}
