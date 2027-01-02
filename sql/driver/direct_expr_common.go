package driver

import (
	"math"
	"strconv"
	"strings"

	"github.com/thesyncim/vibecodec/columnbatch"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	exprjit "github.com/thesyncim/vibeexpr"
)

type directLikeKind uint8

const (
	dLikeInvalid directLikeKind = iota
	dLikeAny
	dLikeExact
	dLikePrefix
	dLikeContains
)

var exprCompareOpTable = [...]exprjit.Op{
	sqlast.OpEq: exprjit.OpEq, sqlast.OpNe: exprjit.OpNe,
	sqlast.OpLt: exprjit.OpLt, sqlast.OpLe: exprjit.OpLe,
	sqlast.OpGt: exprjit.OpGt, sqlast.OpGe: exprjit.OpGe,
}

func exprCompareOp(op sqlast.CmpOp) (exprjit.Op, bool) {
	if op < sqlast.OpEq || op > sqlast.OpGe {
		return 0, false
	}
	return exprCompareOpTable[op], true
}

func exprStrCompareOp(op sqlast.CmpOp) (exprjit.StrView16Op, bool) {
	switch op {
	case sqlast.OpEq:
		return exprjit.StrOpEq, true
	case sqlast.OpNe:
		return exprjit.StrOpNe, true
	case sqlast.OpLt:
		return exprjit.StrOpLt, true
	case sqlast.OpLe:
		return exprjit.StrOpLe, true
	case sqlast.OpGt:
		return exprjit.StrOpGt, true
	case sqlast.OpGe:
		return exprjit.StrOpGe, true
	default:
		return exprjit.StrOpNone, false
	}
}

func isASCIIBytes(s []byte) bool {
	var acc byte
	for _, ch := range s {
		acc |= ch
	}
	return acc < 0x80
}

func isASCIIString(s string) bool {
	var acc byte
	for i := range len(s) {
		acc |= s[i]
	}
	return acc < 0x80
}

func hasASCIIUpperBytes(s []byte) bool {
	for _, ch := range s {
		if ch >= 'A' && ch <= 'Z' {
			return true
		}
	}
	return false
}

// parseLikePatternSpan classifies escape-free, '_'-free LIKE/ILIKE patterns
// into exact, prefix ('pre%'), contains ('%sub%'), or wildcard-all ('%').
// Returns the byte span [start:end] of the literal needle within pat.
// Suffix-only ('%suf') and multi-wildcard ('a%b', '%a%b%') patterns return dLikeInvalid.
func parseLikePatternSpan[S ~string | ~[]byte](pat S) (start, end int, kind directLikeKind) {
	for i := range len(pat) {
		if pat[i] == '\\' || pat[i] == '_' {
			return 0, 0, dLikeInvalid
		}
	}
	leadEnd := 0
	for leadEnd < len(pat) && pat[leadEnd] == '%' {
		leadEnd++
	}
	if leadEnd == len(pat) {
		if len(pat) == 0 {
			return 0, 0, dLikeExact
		}
		return 0, 0, dLikeAny
	}
	trailStart := len(pat)
	for trailStart > leadEnd && pat[trailStart-1] == '%' {
		trailStart--
	}
	for i := leadEnd; i < trailStart; i++ {
		if pat[i] == '%' {
			return 0, 0, dLikeInvalid
		}
	}
	switch {
	case leadEnd > 0 && trailStart < len(pat):
		return leadEnd, trailStart, dLikeContains
	case trailStart < len(pat):
		return leadEnd, trailStart, dLikePrefix
	case leadEnd == 0:
		return leadEnd, trailStart, dLikeExact
	default:
		return 0, 0, dLikeInvalid
	}
}

func strOpForLike(kind directLikeKind, insensitive bool) exprjit.StrView16Op {
	switch kind {
	case dLikeExact:
		if insensitive {
			return exprjit.StrOpIEq
		}
		return exprjit.StrOpEq
	case dLikePrefix, dLikeAny:
		if insensitive {
			return exprjit.StrOpIPrefix
		}
		return exprjit.StrOpPrefix
	case dLikeContains:
		if insensitive {
			return exprjit.StrOpIContains
		}
		return exprjit.StrOpContains
	default:
		return exprjit.StrOpNone
	}
}

func unwrapLowerCol(se *sqlast.ScalarExpr) (*sqlast.PathExpr, bool) {
	if se == nil || se.Kind != sqlast.ScalarFunc || se.Value.Kind != sqlast.OperandString ||
		!strings.EqualFold(se.Value.Text, "lower") || len(se.Whens) != 1 {
		return nil, false
	}
	arg := se.Whens[0].Result
	if arg == nil || arg.Kind != sqlast.ScalarPath || arg.Path == nil {
		return nil, false
	}
	return arg.Path, true
}

func coerceDurableStringArg(raw any, dst []byte) ([]byte, bool) {
	switch x := raw.(type) {
	case string:
		return append(dst[:0], x...), true
	case []byte:
		if x != nil {
			return append(dst[:0], x...), true
		}
	case *string:
		if x != nil {
			return append(dst[:0], *x...), true
		}
	case *[]byte:
		if x != nil && *x != nil {
			return append(dst[:0], *x...), true
		}
	}
	return dst[:0], false
}

func parseInt64TextNoAlloc(s string) (int64, bool) {
	if len(s) == 0 || s == "-0" {
		return 0, false
	}
	neg := false
	i := 0
	if s[0] == '-' {
		neg = true
		i = 1
	} else if s[0] == '+' {
		i = 1
	}
	if i >= len(s) {
		return 0, false
	}
	maxMag := uint64(math.MaxInt64)
	if neg {
		maxMag = uint64(1) << 63
	}
	var acc uint64
	for ; i < len(s); i++ {
		c := s[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		d := uint64(c - '0')
		if acc > (maxMag-d)/10 {
			return 0, false
		}
		acc = acc*10 + d
	}
	if neg {
		if acc == uint64(1)<<63 {
			return math.MinInt64, true
		}
		return -int64(acc), true
	}
	return int64(acc), true
}

func parseFiniteFloat64(s string) (float64, bool) {
	f, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, false
	}
	return f, true
}

func scalarIsFloatHint(se *sqlast.ScalarExpr, cSchema *query.ColumnarSchema) bool {
	if se == nil {
		return false
	}
	switch se.Kind {
	case sqlast.ScalarPath:
		if cSchema != nil {
			if name, ok := directColumn(se.Path); ok {
				if idx := cSchema.IndexOf(name); idx >= 0 && idx < len(cSchema.Types) {
					return cSchema.Types[idx] == columnbatch.TypeFloat64
				}
			}
		}
	case sqlast.ScalarLiteral:
		if se.Value.Kind == sqlast.OperandNumber {
			if cSchema == nil {
				_, ok := parseInt64TextNoAlloc(se.Value.Text)
				return !ok
			}
			_, err := strconv.ParseInt(se.Value.Text, 10, 64)
			return err != nil
		}
	case sqlast.ScalarUnary:
		return scalarIsFloatHint(se.Left, cSchema)
	case sqlast.ScalarBinary:
		return scalarIsFloatHint(se.Left, cSchema) || scalarIsFloatHint(se.Right, cSchema)
	case sqlast.ScalarCase:
		if scalarIsFloatHint(se.Else, cSchema) {
			return true
		}
		for i := range se.Whens {
			if scalarIsFloatHint(se.Whens[i].Result, cSchema) {
				return true
			}
		}
	case sqlast.ScalarFunc:
		if se.Value.Kind != sqlast.OperandString {
			return false
		}
		if strings.EqualFold(se.Value.Text, "sqrt") {
			return true
		}
		if strings.EqualFold(se.Value.Text, "abs") && len(se.Whens) == 1 {
			return scalarIsFloatHint(se.Whens[0].Result, cSchema)
		}
	}
	return false
}

func scalarFloatOp(op sqlast.ScalarOp) (exprjit.Op, bool) {
	switch op {
	case sqlast.ScalarAdd:
		return exprjit.OpF64Add, true
	case sqlast.ScalarSubtract:
		return exprjit.OpF64Sub, true
	case sqlast.ScalarMultiply:
		return exprjit.OpF64Mul, true
	case sqlast.ScalarDivide:
		return exprjit.OpF64Div, true
	default:
		return 0, false
	}
}

func scalarIntOp(op sqlast.ScalarOp) (exprjit.Op, bool) {
	switch op {
	case sqlast.ScalarAdd:
		return exprjit.OpAdd, true
	case sqlast.ScalarSubtract:
		return exprjit.OpSub, true
	case sqlast.ScalarMultiply:
		return exprjit.OpMul, true
	case sqlast.ScalarBitAnd:
		return exprjit.OpBitAnd, true
	case sqlast.ScalarBitOr:
		return exprjit.OpBitOr, true
	case sqlast.ScalarBitXor:
		return exprjit.OpBitXor, true
	default:
		return 0, false
	}
}

func intSQLTypeWidthBits(t sqlast.SQLType) (uint8, bool) {
	switch t {
	case sqlast.SQLTypeInt2:
		return 16, true
	case sqlast.SQLTypeInt4:
		return 32, true
	case sqlast.SQLTypeInt8:
		return 64, true
	default:
		return 0, false
	}
}

func resolveScalarIntSQLType(se *sqlast.ScalarExpr, lookup func(segments []sqlast.Segment) sqlast.SQLType) (sqlast.SQLType, bool) {
	if se == nil {
		return sqlast.SQLTypeUnknown, false
	}
	switch se.Kind {
	case sqlast.ScalarPath:
		if se.Path == nil || lookup == nil {
			return sqlast.SQLTypeUnknown, false
		}
		t := lookup(se.Path.Segments)
		if !t.IsInteger() {
			return sqlast.SQLTypeUnknown, false
		}
		return t, true
	case sqlast.ScalarLiteral:
		t := sqlast.OperandType(se.Value)
		if !t.IsInteger() {
			return sqlast.SQLTypeUnknown, false
		}
		return t, true
	case sqlast.ScalarUnary:
		t, ok := resolveScalarIntSQLType(se.Left, lookup)
		if !ok {
			return sqlast.SQLTypeUnknown, false
		}
		if se.Op == sqlast.ScalarBitNot {
			return t, true
		}
		if se.Op == sqlast.ScalarPositive || se.Op == sqlast.ScalarNegative {
			nt := sqlast.NegateType(t)
			return nt, nt.IsInteger()
		}
		return sqlast.SQLTypeUnknown, false
	case sqlast.ScalarBinary:
		if se.Op.BitShift() {
			return resolveScalarIntSQLType(se.Left, lookup)
		}
		switch se.Op {
		case sqlast.ScalarAdd, sqlast.ScalarSubtract, sqlast.ScalarMultiply, sqlast.ScalarDivide,
			sqlast.ScalarModulo, sqlast.ScalarBitAnd, sqlast.ScalarBitOr, sqlast.ScalarBitXor:
			l, okL := resolveScalarIntSQLType(se.Left, lookup)
			r, okR := resolveScalarIntSQLType(se.Right, lookup)
			if !okL || !okR {
				return sqlast.SQLTypeUnknown, false
			}
			at := sqlast.ArithmeticType(l, r)
			return at, at.IsInteger()
		}
		return sqlast.SQLTypeUnknown, false
	case sqlast.ScalarFunc:
		if se.Value.Kind == sqlast.OperandString && strings.EqualFold(se.Value.Text, "abs") && len(se.Whens) == 1 {
			return resolveScalarIntSQLType(se.Whens[0].Result, lookup)
		}
		return sqlast.SQLTypeUnknown, false
	default:
		return sqlast.SQLTypeUnknown, false
	}
}

func shiftLeftIntervalBounds(aLo, aHi, k int64, widthBits uint8) (lo, hi int64, ok bool) {
	if k < 0 || k >= int64(widthBits) {
		return 0, 0, false
	}
	if k == 0 {
		switch widthBits {
		case 16:
			if aLo < math.MinInt16 || aHi > math.MaxInt16 {
				return 0, 0, false
			}
		case 32:
			if aLo < math.MinInt32 || aHi > math.MaxInt32 {
				return 0, 0, false
			}
		case 64:
		default:
			return 0, 0, false
		}
		return aLo, aHi, true
	}
	switch widthBits {
	case 16:
		if aLo < (math.MinInt16>>uint(k)) || aHi > (math.MaxInt16>>uint(k)) {
			return 0, 0, false
		}
		return aLo << uint(k), aHi << uint(k), true
	case 32:
		if aLo < (math.MinInt32>>uint(k)) || aHi > (math.MaxInt32>>uint(k)) {
			return 0, 0, false
		}
		return aLo << uint(k), aHi << uint(k), true
	case 64:
		if aLo >= (math.MinInt64>>uint(k)) && aHi <= (math.MaxInt64>>uint(k)) {
			return aLo << uint(k), aHi << uint(k), true
		}
		return math.MinInt64, math.MaxInt64, true
	default:
		return 0, 0, false
	}
}

func modIntervalBounds(aLo, aHi, d int64) (int64, int64, bool) {
	if d == 0 {
		return 0, 0, false
	}
	if d == 1 || d == -1 {
		return 0, 0, true
	}
	if d == math.MinInt64 {
		return math.MinInt64 + 1, math.MaxInt64, true
	}
	ad := d
	if ad < 0 {
		ad = -ad
	}
	lim := ad - 1
	switch {
	case aLo >= 0:
		return 0, min(aHi, lim), true
	case aHi <= 0:
		return max(aLo, -lim), 0, true
	default:
		return -lim, lim, true
	}
}

func absIntervalBounds(aLo, aHi int64) (int64, int64, bool) {
	if aLo == math.MinInt64 {
		return 0, 0, false
	}
	switch {
	case aLo >= 0:
		return aLo, aHi, true
	case aHi <= 0:
		return -aHi, -aLo, true
	default:
		return 0, max(-aLo, aHi), true
	}
}

func scalarBinaryOpBounds(sop sqlast.ScalarOp, aLo, aHi, bLo, bHi int64) (exprjit.Op, int64, int64, bool) {
	switch sop {
	case sqlast.ScalarAdd:
		lo, ok := addI64Exact(aLo, bLo)
		hi, ok2 := addI64Exact(aHi, bHi)
		return exprjit.OpAdd, lo, hi, ok && ok2
	case sqlast.ScalarSubtract:
		lo, ok := subI64Exact(aLo, bHi)
		hi, ok2 := subI64Exact(aHi, bLo)
		return exprjit.OpSub, lo, hi, ok && ok2
	case sqlast.ScalarMultiply:
		lo, hi, ok := mulIntervalExact(aLo, aHi, bLo, bHi)
		return exprjit.OpMul, lo, hi, ok
	case sqlast.ScalarBitAnd:
		switch {
		case aLo >= 0 && bLo >= 0:
			return exprjit.OpBitAnd, 0, min(aHi, bHi), true
		case aLo >= 0:
			return exprjit.OpBitAnd, 0, aHi, true
		case bLo >= 0:
			return exprjit.OpBitAnd, 0, bHi, true
		default:
			return exprjit.OpBitAnd, math.MinInt64, math.MaxInt64, true
		}
	case sqlast.ScalarBitOr:
		return exprjit.OpBitOr, math.MinInt64, math.MaxInt64, true
	case sqlast.ScalarBitXor:
		return exprjit.OpBitXor, math.MinInt64, math.MaxInt64, true
	default:
		return 0, 0, 0, false
	}
}

func fillHashProbeTable(keysDst *[]int64, occDst *[]uint64, vals []int64) {
	capN := 16
	for capN < len(vals)*2 {
		capN <<= 1
	}
	keys := growSlice(*keysDst, capN)
	occ := growSlice(*occDst, columnbatch.NullWords(capN))
	clear(occ)
	*keysDst = keys
	*occDst = occ
	mask := uint64(capN - 1)
	for _, k := range vals {
		slot := exprjit.HashMix64(uint64(k)) & mask
		for {
			w, bit := slot>>6, uint64(1)<<(slot&63)
			if occ[w]&bit == 0 {
				occ[w] |= bit
				keys[slot] = k
				break
			}
			if keys[slot] == k {
				break
			}
			slot = (slot + 1) & mask
		}
	}
}

func parseBracketArrayString(s string, trimQuotes bool, parse func(string) (int64, bool), dst *[]int64) bool {
	if len(s) < 2 {
		return false
	}
	openB, closeB := s[0], s[len(s)-1]
	if !((openB == '[' && closeB == ']') || (openB == '{' && closeB == '}')) {
		return false
	}
	body := s[1 : len(s)-1]
	out := (*dst)[:0]
	for len(body) > 0 {
		comma := strings.IndexByte(body, ',')
		var seg string
		if comma < 0 {
			seg = body
			body = ""
		} else {
			seg = body[:comma]
			body = body[comma+1:]
		}
		tok := strings.TrimSpace(seg)
		if len(tok) == 0 {
			return false
		}
		if trimQuotes && len(tok) >= 2 && tok[0] == '"' && tok[len(tok)-1] == '"' {
			tok = tok[1 : len(tok)-1]
		}
		v, ok := parse(tok)
		if !ok {
			return false
		}
		out = append(out, v)
		if comma >= 0 && len(body) == 0 {
			return false
		}
	}
	if len(out) == 0 {
		return false
	}
	*dst = out
	return true
}
