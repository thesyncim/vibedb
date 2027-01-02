package query

import (
	"bytes"
	"math"
	"math/bits"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibejson/x/byteview"
)

// filterColumnar applies any residual predicate to the scan's selection.
// A nil input selects the whole batch. Check active before using the result:
// a predicate that matches nothing can also return a nil slice.
func (pred *compiledPredicate) filterColumnar(
	b *columnbatch.Batch, valToBatch []int, sel []uint16, sc *columnarPredScratch,
) (rows []uint16, active int, err error) {
	if pred == nil {
		if sel == nil {
			return nil, b.Rows, nil
		}
		return sel, len(sel), nil
	}
	rows, ok := pred.evalColumnar(b, valToBatch, sel, sc, 0)
	if !ok {
		return nil, 0, errColumnarNeedFallback
	}
	return rows, len(rows), nil
}

func (pred *compiledPredicate) evalColumnar(
	b *columnbatch.Batch,
	valToBatch []int,
	selIn []uint16,
	sc *columnarPredScratch,
	orDepth int,
) ([]uint16, bool) {
	if pred.sem != semanticDefault {
		return nil, false
	}
	switch pred.kind {
	case predCmp:
		return pred.evalColumnarCmp(b, valToBatch, selIn, sc)
	case predLike:
		return pred.evalColumnarLike(b, valToBatch, selIn, sc)
	case predIsNull:
		slot := valToBatch[pred.col]
		if slot < 0 {
			sc.selA = allRowsSel(b.Rows, selIn, sc.selA)
			return sc.selA, true
		}
		sc.selA = columnbatch.FilterIsNull(&b.Cols[slot], selIn, sc.selA)
		return sc.selA, true
	case predNot:
		return pred.evalColumnarNot(b, valToBatch, selIn, sc)
	case predAnd:
		cur := selIn
		for _, kid := range pred.kids {
			next, ok := kid.evalColumnar(b, valToBatch, cur, sc, orDepth)
			if !ok {
				return nil, false
			}
			if len(next) == 0 {
				return next, true
			}
			cur = next
		}
		return cur, true
	case predOr:
		return pred.evalColumnarOr(b, valToBatch, selIn, sc, orDepth)
	case predIn:
		slot := valToBatch[pred.col]
		if slot < 0 || len(pred.lits) == 0 {
			return sc.selA[:0], true
		}
		out, ok := filterColumnarIn(&b.Cols[slot], pred.lits, selIn, sc.selA)
		if !ok {
			return nil, false
		}
		sc.selA = out
		return sc.selA, true
	default:
		return nil, false
	}
}

func (pred *compiledPredicate) evalColumnarCmp(
	b *columnbatch.Batch,
	valToBatch []int,
	selIn []uint16,
	sc *columnarPredScratch,
) ([]uint16, bool) {
	slot := valToBatch[pred.col]
	if slot < 0 {
		// Absent column is NULL: all comparisons with NULL are false.
		return sc.selA[:0], true
	}
	col := &b.Cols[slot]
	cbOp, ok := columnBatchCompareOp(pred.op)
	if !ok {
		return nil, false
	}
	switch col.Type {
	case columnbatch.TypeInt64:
		if pred.lit.kind != kindNumber {
			return nil, false
		}
		if pred.lit.isInt {
			sc.selA = columnbatch.FilterInt64(cbOp, col, pred.lit.ival, selIn, sc.selA)
			return sc.selA, true
		}
		f, ok := pred.lit.float64OfNumber()
		if !ok {
			return nil, false
		}
		out, ok := filterInt64WithFloat(pred.op, col, f, selIn, sc.selA)
		if !ok {
			return nil, false
		}
		sc.selA = out
		return sc.selA, true
	case columnbatch.TypeFloat64:
		f, ok := pred.lit.float64OfNumber()
		if !ok {
			return nil, false
		}
		sc.selA = columnbatch.FilterFloat64(cbOp, col, f, selIn, sc.selA)
		return sc.selA, true
	case columnbatch.TypeDecimal:
		if pred.lit.kind != kindNumber {
			return nil, false
		}
		scaled, ok := scaleLiteralToInt64Exact(pred.lit, int(col.Scale))
		if !ok {
			return nil, false
		}
		sc.selA = columnbatch.FilterInt64(cbOp, col, scaled, selIn, sc.selA)
		return sc.selA, true
	case columnbatch.TypeBool:
		if pred.lit.kind != kindBool || (pred.op != Eq && pred.op != Ne) {
			return nil, false
		}
		want := pred.lit.bval
		if pred.op == Ne {
			want = !want
		}
		sc.selA = filterBoolCol(col, want, selIn, sc.selA)
		return sc.selA, true
	case columnbatch.TypeBytes:
		if pred.lit.kind != kindString {
			return nil, false
		}
		target := byteview.Bytes(pred.lit.sval)
		if pred.op == Eq {
			sc.selA = columnbatch.FilterBytesEQ(col, target, selIn, sc.selA)
			return sc.selA, true
		}
		sc.selA = filterBytesCmp(pred.op, col, target, selIn, sc.selA)
		return sc.selA, true
	default:
		return nil, false
	}
}

func (pred *compiledPredicate) evalColumnarLike(
	b *columnbatch.Batch,
	valToBatch []int,
	selIn []uint16,
	sc *columnarPredScratch,
) ([]uint16, bool) {
	slot := valToBatch[pred.col]
	if slot < 0 {
		return sc.selA[:0], true
	}
	col := &b.Cols[slot]
	if col.Type != columnbatch.TypeBytes {
		return nil, false
	}
	if prefix, ok := likePurePrefix(pred.pattern, pred.insensitive); ok {
		sc.selA = columnbatch.FilterBytesPrefix(col, byteview.Bytes(prefix), selIn, sc.selA)
		return sc.selA, true
	}
	out := sc.selA[:0]
	if selIn == nil {
		for r := 0; r < b.Rows; r++ {
			if !col.IsNull(r) && likeMatch(pred.pattern, byteview.String(col.Bytes(r)), pred.insensitive) {
				out = append(out, uint16(r))
			}
		}
	} else {
		for _, r := range selIn {
			i := int(r)
			if !col.IsNull(i) && likeMatch(pred.pattern, byteview.String(col.Bytes(i)), pred.insensitive) {
				out = append(out, r)
			}
		}
	}
	sc.selA = out
	return sc.selA, true
}

func (pred *compiledPredicate) evalColumnarNot(
	b *columnbatch.Batch,
	valToBatch []int,
	selIn []uint16,
	sc *columnarPredScratch,
) ([]uint16, bool) {
	if len(pred.kids) != 1 {
		return nil, false
	}
	kid := pred.kids[0]
	if kid.kind == predIsNull {
		slot := valToBatch[kid.col]
		if slot < 0 {
			return sc.selA[:0], true
		}
		sc.selA = columnbatch.FilterNotNull(&b.Cols[slot], selIn, sc.selA)
		return sc.selA, true
	}
	if kid.kind == predIn && kid.sem == semanticDefault {
		slot := valToBatch[kid.col]
		if slot < 0 || len(kid.lits) == 0 {
			sc.selA = allRowsSel(b.Rows, selIn, sc.selA)
			return sc.selA, true
		}
		matched, ok := filterColumnarIn(&b.Cols[slot], kid.lits, selIn, sc.selNot)
		if !ok {
			return nil, false
		}
		sc.selNot = matched
		out := sc.selA[:0]
		mi := 0
		if selIn == nil {
			for r := 0; r < b.Rows; r++ {
				if mi < len(matched) && int(matched[mi]) == r {
					mi++
					continue
				}
				out = append(out, uint16(r))
			}
		} else {
			for _, r := range selIn {
				if mi < len(matched) && matched[mi] == r {
					mi++
					continue
				}
				out = append(out, r)
			}
		}
		sc.selA = out
		return sc.selA, true
	}
	return nil, false
}

func (pred *compiledPredicate) evalColumnarOr(
	b *columnbatch.Batch,
	valToBatch []int,
	selIn []uint16,
	sc *columnarPredScratch,
	orDepth int,
) ([]uint16, bool) {
	if len(pred.kids) == 0 {
		return sc.selA[:0], true
	}
	for len(sc.orBase) <= orDepth {
		sc.orBase = append(sc.orBase, nil)
		sc.orAccum = append(sc.orAccum, nil)
		sc.orMerge = append(sc.orMerge, nil)
	}
	// Copy selIn into this depth's dedicated base buffer so nested ORs
	// never clobber our input selection or accumulated union.
	var baseIn []uint16
	if selIn != nil {
		sc.orBase[orDepth] = append(sc.orBase[orDepth][:0], selIn...)
		baseIn = sc.orBase[orDepth]
	}
	sc.orAccum[orDepth] = sc.orAccum[orDepth][:0]
	for _, kid := range pred.kids {
		branch, ok := kid.evalColumnar(b, valToBatch, baseIn, sc, orDepth+1)
		if !ok {
			return nil, false
		}
		if len(branch) > 0 {
			if len(sc.orAccum[orDepth]) == 0 {
				sc.orAccum[orDepth] = append(sc.orAccum[orDepth][:0], branch...)
			} else {
				sc.orMerge[orDepth] = unionSortedUint16Into(sc.orMerge[orDepth][:0], sc.orAccum[orDepth], branch)
				sc.orAccum[orDepth], sc.orMerge[orDepth] = sc.orMerge[orDepth], sc.orAccum[orDepth]
			}
		}
	}
	sc.selA = append(sc.selA[:0], sc.orAccum[orDepth]...)
	return sc.selA, true
}

func allRowsSel(rows int, selIn, dst []uint16) []uint16 {
	if selIn != nil {
		return append(dst[:0], selIn...)
	}
	dst = resetSliceCap(dst, rows)
	for i := 0; i < rows; i++ {
		dst[i] = uint16(i)
	}
	return dst
}

func appendSetBitsU16(out []uint16, word uint64, base uint16) []uint16 {
	for word != 0 {
		out = append(out, base+uint16(bits.TrailingZeros64(word)))
		word &= word - 1
	}
	return out
}

func filterBoolCol(col *columnbatch.Column, want bool, selIn, selOut []uint16) []uint16 {
	out := selOut[:0]
	if col == nil || col.Rows == 0 {
		return out
	}
	bools := col.Bools
	hasNulls := col.HasNulls()
	nulls := col.Nulls

	if selIn == nil {
		var invert uint64
		if !want {
			invert = ^uint64(0)
		}
		fullWords := col.Rows >> 6
		for w := 0; w < fullWords; w++ {
			word := bools[w] ^ invert
			if hasNulls {
				word &^= nulls[w]
			}
			if word == 0 {
				continue
			}
			base := uint16(w << 6)
			if word == ^uint64(0) {
				start := len(out)
				if cap(out) < start+64 {
					next := make([]uint16, start+64, (start+64)*2)
					copy(next, out)
					out = next
				} else {
					out = out[:start+64]
				}
				dst := out[start : start+64]
				for k := uint16(0); k < 64; k++ {
					dst[k] = base + k
				}
				continue
			}
			out = appendSetBitsU16(out, word, base)
		}
		if rem := col.Rows & 63; rem != 0 {
			word := (bools[fullWords] ^ invert) & ((uint64(1) << uint(rem)) - 1)
			if hasNulls {
				word &^= nulls[fullWords]
			}
			out = appendSetBitsU16(out, word, uint16(fullWords<<6))
		}
		return out
	}

	var wantBit uint64
	if want {
		wantBit = 1
	}
	if !hasNulls {
		for _, r := range selIn {
			if (bools[r>>6]>>(uint(r)&63))&1 == wantBit {
				out = append(out, r)
			}
		}
		return out
	}
	for _, r := range selIn {
		w := r >> 6
		s := uint(r) & 63
		if (nulls[w]>>s)&1 == 0 && (bools[w]>>s)&1 == wantBit {
			out = append(out, r)
		}
	}
	return out
}

func filterBytesMatch(col *columnbatch.Column, match func([]byte) bool, selIn, selOut []uint16) []uint16 {
	out := selOut[:0]
	if col.HasDict() && len(col.DictRefs) <= columnbatch.MaxDictFilterEntries &&
		(len(col.DictRefs) == 1 || selIn == nil || len(col.DictRefs) <= len(selIn)) {
		arena := col.Arena
		var matchBits [32]uint64
		matchCount := 0
		var singleCode uint32
		for d, ref := range col.DictRefs {
			off, length := columnbatch.UnpackRef(ref)
			if match(arena[off : off+length]) {
				matchBits[d>>6] |= uint64(1) << (uint(d) & 63)
				matchCount++
				singleCode = uint32(d)
			}
		}
		return columnbatch.FilterDictCodes(col, &matchBits, matchCount, singleCode, selIn, selOut)
	}
	if selIn == nil {
		for i := 0; i < col.Rows; i++ {
			if !col.IsNull(i) && match(col.Bytes(i)) {
				out = append(out, uint16(i))
			}
		}
		return out
	}
	for _, r := range selIn {
		if i := int(r); !col.IsNull(i) && match(col.Bytes(i)) {
			out = append(out, r)
		}
	}
	return out
}

func filterBytesCmp(op Op, col *columnbatch.Column, target []byte, selIn, selOut []uint16) []uint16 {
	out := selOut[:0]
	if col == nil || col.Rows == 0 {
		return out
	}
	if selIn != nil && len(selIn) == 0 {
		return out
	}
	match := func(b []byte) bool {
		if op == Ne {
			return len(b) != len(target) || !bytes.Equal(b, target)
		}
		c := bytes.Compare(b, target)
		switch op {
		case Lt:
			return c < 0
		case Le:
			return c <= 0
		case Gt:
			return c > 0
		case Ge:
			return c >= 0
		default:
			return false
		}
	}
	return filterBytesMatch(col, match, selIn, selOut)
}

func filterInt64WithFloat(op Op, col *columnbatch.Column, target float64, selIn, selOut []uint16) ([]uint16, bool) {
	const (
		minInt64F64        = -9223372036854775808.0 // -2^63 (exact in float64)
		maxInt64PlusOneF64 = 9223372036854775808.0  // +2^63 (exact in float64)
	)
	if math.IsNaN(target) {
		if op == Ne {
			return columnbatch.FilterNotNull(col, selIn, selOut), true
		}
		return selOut[:0], true
	}
	if target >= maxInt64PlusOneF64 {
		switch op {
		case Lt, Le, Ne:
			return columnbatch.FilterNotNull(col, selIn, selOut), true
		case Eq, Gt, Ge:
			return selOut[:0], true
		default:
			return nil, false
		}
	}
	if target < minInt64F64 {
		switch op {
		case Gt, Ge, Ne:
			return columnbatch.FilterNotNull(col, selIn, selOut), true
		case Eq, Lt, Le:
			return selOut[:0], true
		default:
			return nil, false
		}
	}
	if math.Trunc(target) == target {
		cbOp, ok := columnBatchCompareOp(op)
		if !ok {
			return nil, false
		}
		return columnbatch.FilterInt64(cbOp, col, int64(target), selIn, selOut), true
	}
	// target has a non-zero fractional part (hence |target| < 2^53), so Floor/Ceil are exact int64.
	switch op {
	case Eq:
		return selOut[:0], true
	case Ne:
		return columnbatch.FilterNotNull(col, selIn, selOut), true
	case Lt, Le:
		return columnbatch.FilterInt64(columnbatch.OpLE, col, int64(math.Floor(target)), selIn, selOut), true
	case Gt, Ge:
		return columnbatch.FilterInt64(columnbatch.OpGE, col, int64(math.Ceil(target)), selIn, selOut), true
	default:
		return nil, false
	}
}

func filterColumnarIn(col *columnbatch.Column, lits []scalar, selIn, selOut []uint16) ([]uint16, bool) {
	out := selOut[:0]
	switch col.Type {
	case columnbatch.TypeInt64:
		for i := range lits {
			if lits[i].kind != kindNumber || !lits[i].isInt {
				return nil, false
			}
		}
		match := func(v int64) bool {
			for i := range lits {
				if v == lits[i].ival {
					return true
				}
			}
			return false
		}
		if selIn == nil {
			for i := 0; i < col.Rows; i++ {
				if !col.IsNull(i) && match(col.I64[i]) {
					out = append(out, uint16(i))
				}
			}
			return out, true
		}
		for _, r := range selIn {
			i := int(r)
			if !col.IsNull(i) && match(col.I64[i]) {
				out = append(out, r)
			}
		}
		return out, true
	case columnbatch.TypeBytes:
		for i := range lits {
			if lits[i].kind != kindString {
				return nil, false
			}
		}
		if col.Rows == 0 || len(lits) == 0 || (selIn != nil && len(selIn) == 0) {
			return out, true
		}
		match := func(b []byte) bool {
			for i := range lits {
				if len(b) == len(lits[i].sval) && bytes.Equal(b, byteview.Bytes(lits[i].sval)) {
					return true
				}
			}
			return false
		}
		return filterBytesMatch(col, match, selIn, selOut), true
	default:
		return nil, false
	}
}

func scaleLiteralToInt64Exact(lit scalar, scale int) (int64, bool) {
	if scale < 0 {
		return 0, false
	}
	if lit.isInt {
		v := lit.ival
		for i := 0; i < scale; i++ {
			if v > math.MaxInt64/10 || v < math.MinInt64/10 {
				return 0, false
			}
			v *= 10
		}
		return v, true
	}
	num := lit.num
	if len(num) == 0 {
		return 0, false
	}
	neg := false
	i := 0
	switch num[0] {
	case '-':
		neg = true
		i = 1
	case '+':
		i = 1
	}
	if i >= len(num) {
		return 0, false
	}
	maxMag := uint64(math.MaxInt64)
	if neg {
		maxMag = uint64(1) << 63
	}
	var acc uint64
	seenDot := false
	fracUsed := 0
	seenDigit := false
	for ; i < len(num); i++ {
		c := num[i]
		if c == '.' {
			if seenDot {
				return 0, false
			}
			seenDot = true
			continue
		}
		if c < '0' || c > '9' {
			// Reject scientific notation or invalid chars; fall back to exact decimal path.
			return 0, false
		}
		seenDigit = true
		d := uint64(c - '0')
		if seenDot {
			if fracUsed >= scale {
				if d != 0 {
					// Literal has non-zero precision beyond column scale; cannot represent exactly.
					return 0, false
				}
				continue
			}
			fracUsed++
		}
		if acc > (maxMag-d)/10 {
			return 0, false
		}
		acc = acc*10 + d
	}
	if !seenDigit {
		return 0, false
	}
	for fracUsed < scale {
		if acc > maxMag/10 {
			return 0, false
		}
		acc *= 10
		fracUsed++
	}
	if neg {
		if acc == uint64(1)<<63 {
			return math.MinInt64, true
		}
		return -int64(acc), true
	}
	return int64(acc), true
}

func unionSortedUint16Into(dst, a, b []uint16) []uint16 {
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		switch {
		case a[i] < b[j]:
			dst = append(dst, a[i])
			i++
		case b[j] < a[i]:
			dst = append(dst, b[j])
			j++
		default:
			dst = append(dst, a[i])
			i++
			j++
		}
	}
	dst = append(dst, a[i:]...)
	dst = append(dst, b[j:]...)
	return dst
}
