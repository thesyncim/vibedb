package query

import (
	"bytes"
	"math"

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
		return append(preds, CompressedPredicate{Kind: PredBytesRange, Col: col, LoBytes: b, HasLo: true, StrictLo: true}), false
	case Le:
		return append(preds, CompressedPredicate{Kind: PredBytesRange, Col: col, HiBytes: b, HasHi: true}), false
	case Lt:
		return append(preds, CompressedPredicate{Kind: PredBytesRange, Col: col, HiBytes: b, HasHi: true, StrictHi: true}), false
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

// unionSortedU32 unions two strictly ascending uint32 slices into dst without duplicates.
func unionSortedU32(dst, a, b []uint32) []uint32 {
	dst = dst[:0]
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		av, bv := a[i], b[j]
		if av == bv {
			dst = append(dst, av)
			i++
			j++
		} else if av < bv {
			dst = append(dst, av)
			i++
		} else {
			dst = append(dst, bv)
			j++
		}
	}
	dst = append(dst, a[i:]...)
	dst = append(dst, b[j:]...)
	return dst
}

func filterBytesInMatchTextEq(
	vs *columnbatch.VerifiedStripe,
	col int,
	needles [][]byte,
	sc *CompressedExecScratch,
) ([]uint32, bool, error) {
	if len(needles) == 0 {
		return sc.predSel[:0], true, nil
	}
	if len(needles) > maxCompressedInList || vs.ColType(col) != columnbatch.TypeBytes {
		return sc.predSel[:0], false, nil
	}
	union := sc.predSel[:0]
	litBuf := sc.chunkSel[:0]
	tmp := sc.nextSel[:0]
	haveFirst := false
	for i, needle := range needles {
		dup := false
		for j := range i {
			if bytes.Equal(needles[j], needle) {
				dup = true
				break
			}
		}
		if dup {
			continue
		}
		var ok bool
		var err error
		if !haveFirst {
			union, ok, err = vs.MatchTextEq(col, needle, union, &sc.opScratch)
			if err != nil || !ok {
				sc.predSel = union[:0]
				sc.chunkSel = litBuf[:0]
				sc.nextSel = tmp[:0]
				return sc.predSel, false, err
			}
			haveFirst = true
			continue
		}
		litBuf, ok, err = vs.MatchTextEq(col, needle, litBuf, &sc.opScratch)
		if err != nil || !ok {
			sc.predSel = union[:0]
			sc.chunkSel = litBuf[:0]
			sc.nextSel = tmp[:0]
			return sc.predSel, false, err
		}
		if len(litBuf) == 0 {
			continue
		}
		if len(union) == 0 {
			union, litBuf = litBuf, union
			continue
		}
		tmp = unionSortedU32(tmp, union, litBuf)
		union, tmp = tmp, union
	}
	sc.chunkSel = litBuf
	sc.nextSel = tmp
	sc.predSel = union
	return union, true, nil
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
		if err == nil && !handled {
			matched, handled, err = filterBytesInMatchTextEq(vs, p.Col, p.BytesIn, sc)
		}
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
		matched, handled, err = columnbatch.FilterEncodedBytesRangeStrict(vs, p.Col, p.LoBytes, p.HiBytes, p.HasLo, p.HasHi, p.StrictLo, p.StrictHi, sc.predSel, &sc.opScratch)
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
