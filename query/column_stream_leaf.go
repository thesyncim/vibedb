package query

import (
	"math"
	"strings"

	"github.com/thesyncim/vibedb/internal/storeio"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson/x/byteview"
)

type leafQueryBuilder struct {
	c       *columnStream
	p       *plan
	keyOff  int
	inOff   int
	predLen int
	orLen   int
	hasOr   bool
}

var (
	alpMinDec = storeio.ALPDecimal{Mant: math.MinInt64, Scale: 0}
	alpMaxDec = storeio.ALPDecimal{Mant: math.MaxInt64, Scale: 0}
)

func (b *leafQueryBuilder) allocBytes(s string) ([]byte, bool) {
	if len(s) > len(b.c.leafKeyBytes)-b.keyOff {
		return nil, false
	}
	dst := b.c.leafKeyBytes[b.keyOff : b.keyOff+len(s)]
	copy(dst, s)
	b.keyOff += len(s)
	return dst, true
}

func (b *leafQueryBuilder) topKey(col int) ([]byte, bool) {
	if col < 0 || col >= len(b.p.valuePaths) || b.p.valuePaths[col].join != joinPathOuter {
		return nil, false
	}
	name, ok := rawTopLevelPointerName(b.p.valuePaths[col].indexPath())
	if !ok {
		return nil, false
	}
	return b.allocBytes(name)
}

func parseALPDecimalBytes(raw []byte) (storeio.ALPDecimal, bool) {
	if len(raw) == 0 {
		return storeio.ALPDecimal{}, false
	}
	neg, i := raw[0] == '-', 0
	if neg || raw[0] == '+' {
		i = 1
	}
	if i >= len(raw) {
		return storeio.ALPDecimal{}, false
	}
	var mant uint64
	seenDigit, seenDot, scale := false, false, uint8(0)
	for ; i < len(raw); i++ {
		ch := raw[i]
		if ch == '.' && !seenDot {
			seenDot = true
			continue
		}
		if ch < '0' || ch > '9' {
			return storeio.ALPDecimal{}, false
		}
		d := uint64(ch - '0')
		if mant > (uint64(math.MaxInt64)-d)/10 {
			return storeio.ALPDecimal{}, false
		}
		mant, seenDigit = mant*10+d, true
		if seenDot {
			if scale++; scale > 18 {
				return storeio.ALPDecimal{}, false
			}
		}
	}
	if !seenDigit {
		return storeio.ALPDecimal{}, false
	}
	val := int64(mant)
	if neg {
		val = -val
	}
	return storeio.ALPDecimal{Mant: val, Scale: scale}, true
}

func parsePlainALPDecimal(lit scalar) (storeio.ALPDecimal, bool) {
	if lit.kind != kindNumber {
		return storeio.ALPDecimal{}, false
	}
	if lit.isInt {
		return storeio.ALPDecimal{Mant: lit.ival, Scale: 0}, true
	}
	return parseALPDecimalBytes(lit.num)
}

func likeSimplePrefix(pattern string) (string, bool) {
	if len(pattern) == 0 || pattern[len(pattern)-1] != '%' {
		return "", false
	}
	pfx := pattern[:len(pattern)-1]
	for i := range len(pfx) {
		if ch := pfx[i]; ch == '%' || ch == '_' || ch == '\\' || ch == '"' || ch < 0x20 {
			return "", false
		}
	}
	return pfx, true
}

func leafEqDecPred(key []byte, dec storeio.ALPDecimal, neg bool) storeio.LeafPredicate {
	return storeio.LeafPredicate{Key: key, Op: storeio.LeafPredEqDecimal, DecLo: dec, DecHi: dec, LoIncl: true, HiIncl: true, Negate: neg}
}

func leafRangeDecPred(key []byte, op sqlast.CmpOp, dec storeio.ALPDecimal) (storeio.LeafPredicate, bool) {
	lo, hi, loIncl, hiIncl := alpMinDec, alpMaxDec, true, true
	switch op {
	case sqlast.OpGt:
		lo, loIncl = dec, false
	case sqlast.OpGe:
		lo, loIncl = dec, true
	case sqlast.OpLt:
		hi, hiIncl = dec, false
	case sqlast.OpLe:
		hi, hiIncl = dec, true
	default:
		return storeio.LeafPredicate{}, false
	}
	return storeio.LeafPredicate{Key: key, Op: storeio.LeafPredRangeDecimal, DecLo: lo, DecHi: hi, LoIncl: loIncl, HiIncl: hiIncl}, true
}

func queryCmpToSQL(op Op) sqlast.CmpOp {
	switch op {
	case Gt:
		return sqlast.OpGt
	case Ge:
		return sqlast.OpGe
	case Lt:
		return sqlast.OpLt
	case Le:
		return sqlast.OpLe
	default:
		return 0
	}
}

func (b *leafQueryBuilder) pushPred(lp storeio.LeafPredicate) bool {
	if b.predLen >= len(b.c.leafPreds) {
		return false
	}
	b.c.leafPreds[b.predLen] = lp
	b.predLen++
	return true
}

func (b *leafQueryBuilder) setOrPair(a, c storeio.LeafPredicate) bool {
	if b.hasOr || b.orLen+2 > len(b.c.leafOrPreds) {
		return false
	}
	b.hasOr = true
	b.c.leafOrPreds[b.orLen], b.c.leafOrPreds[b.orLen+1] = a, c
	b.orLen += 2
	return true
}

func (b *leafQueryBuilder) compileLitEq(key []byte, lit scalar, neg bool) (storeio.LeafPredicate, bool) {
	switch lit.kind {
	case kindString:
		if !isUnescapedJSONString(lit.sval) {
			return storeio.LeafPredicate{}, false
		}
		sb, ok := b.allocBytes(lit.sval)
		if !ok {
			return storeio.LeafPredicate{}, false
		}
		return storeio.LeafPredicate{Key: key, Op: storeio.LeafPredEqString, Str: sb, Negate: neg}, true
	case kindNumber:
		dec, ok := parsePlainALPDecimal(lit)
		if !ok {
			return storeio.LeafPredicate{}, false
		}
		return leafEqDecPred(key, dec, neg), true
	default:
		return storeio.LeafPredicate{}, false
	}
}

func (b *leafQueryBuilder) compileAtom(cp *compiledPredicate, dst *storeio.LeafPredicate) bool {
	if cp == nil || cp.sem != semanticDefault {
		return false
	}
	switch cp.kind {
	case predIsNull:
		key, ok := b.topKey(cp.col)
		if !ok {
			return false
		}
		*dst = storeio.LeafPredicate{Key: key, Op: storeio.LeafPredIsNull}
		return true
	case predNot:
		if len(cp.kids) != 1 || cp.kids[0] == nil || cp.kids[0].kind != predIsNull {
			return false
		}
		key, ok := b.topKey(cp.kids[0].col)
		if !ok {
			return false
		}
		*dst = storeio.LeafPredicate{Key: key, Op: storeio.LeafPredIsNotNull}
		return true
	case predLike:
		if cp.insensitive {
			return false
		}
		pfx, ok := likeSimplePrefix(cp.pattern)
		if !ok {
			return false
		}
		key, ok := b.topKey(cp.col)
		if !ok {
			return false
		}
		sb, ok := b.allocBytes(pfx)
		if !ok {
			return false
		}
		*dst = storeio.LeafPredicate{Key: key, Op: storeio.LeafPredPrefixString, Str: sb}
		return true
	case predIn:
		if len(cp.lits) == 0 || len(cp.lits) > len(b.c.leafInStrs)-b.inOff {
			return false
		}
		key, ok := b.topKey(cp.col)
		if !ok {
			return false
		}
		start := b.inOff
		for _, lit := range cp.lits {
			if lit.kind != kindString || !isUnescapedJSONString(lit.sval) {
				return false
			}
			sb, ok := b.allocBytes(lit.sval)
			if !ok {
				return false
			}
			b.c.leafInStrs[b.inOff] = sb
			b.inOff++
		}
		*dst = storeio.LeafPredicate{Key: key, Op: storeio.LeafPredInStrings, Strs: b.c.leafInStrs[start:b.inOff]}
		return true
	case predCmp:
		// Never lower != to Negate=true: evalPredicateOnValue flips missing/null to true.
		if cp.op != Eq && cp.op != Lt && cp.op != Le && cp.op != Gt && cp.op != Ge {
			return false
		}
		key, ok := b.topKey(cp.col)
		if !ok {
			return false
		}
		if cp.op == Eq {
			var eok bool
			*dst, eok = b.compileLitEq(key, cp.lit, false)
			return eok
		}
		dec, ok := parsePlainALPDecimal(cp.lit)
		if !ok {
			return false
		}
		*dst, ok = leafRangeDecPred(key, queryCmpToSQL(cp.op), dec)
		return ok
	default:
		return false
	}
}

func (b *leafQueryBuilder) collectAnd(cp *compiledPredicate) bool {
	if cp == nil {
		return false
	}
	if cp.kind == predAnd {
		var likeCols [32]int
		nLike := 0
		for _, kid := range cp.kids {
			if kid != nil && kid.kind == predLike && !kid.insensitive {
				if _, ok := likeSimplePrefix(kid.pattern); ok && nLike < len(likeCols) {
					likeCols[nLike] = kid.col
					nLike++
				}
			}
		}
		for _, kid := range cp.kids {
			if kid == nil {
				return false
			}
			if kid.kind == predIsString {
				guarded := false
				for i := range nLike {
					if likeCols[i] == kid.col {
						guarded = true
						break
					}
				}
				if !guarded {
					return false
				}
				continue
			}
			if !b.collectAnd(kid) {
				return false
			}
		}
		return true
	}
	if cp.kind == predOr {
		if b.hasOr || len(cp.kids) == 0 || len(cp.kids) > len(b.c.leafOrPreds) {
			return false
		}
		b.hasOr = true
		for _, kid := range cp.kids {
			if !b.compileAtom(kid, &b.c.leafOrPreds[b.orLen]) {
				return false
			}
			b.orLen++
		}
		return true
	}
	if cp.kind == predCmp && cp.op == Ne {
		if b.predLen+2 > len(b.c.leafPreds) {
			return false
		}
		key, ok := b.topKey(cp.col)
		if !ok {
			return false
		}
		neg, ok := b.compileLitEq(key, cp.lit, true)
		if !ok {
			return false
		}
		return b.pushPred(storeio.LeafPredicate{Key: key, Op: storeio.LeafPredIsNotNull}) && b.pushPred(neg)
	}
	var lp storeio.LeafPredicate
	if b.predLen >= len(b.c.leafPreds) || !b.compileAtom(cp, &lp) {
		return false
	}
	// Merge complementary lower/upper decimal bounds on the same key (e.g. BETWEEN).
	if lp.Op == storeio.LeafPredRangeDecimal {
		isMin := lp.DecLo == alpMinDec && lp.LoIncl
		isMax := lp.DecHi == alpMaxDec && lp.HiIncl
		for i := range b.predLen {
			prev := &b.c.leafPreds[i]
			if prev.Op != storeio.LeafPredRangeDecimal || string(prev.Key) != string(lp.Key) {
				continue
			}
			prevMin, prevMax := prev.DecLo == alpMinDec && prev.LoIncl, prev.DecHi == alpMaxDec && prev.HiIncl
			if isMax && !isMin && prevMin && !prevMax {
				prev.DecLo, prev.LoIncl = lp.DecLo, lp.LoIncl
				return true
			}
			if isMin && !isMax && prevMax && !prevMin {
				prev.DecHi, prev.HiIncl = lp.DecHi, lp.HiIncl
				return true
			}
		}
	}
	return b.pushPred(lp)
}

func (c *columnStream) compileLeafQueryForStmt(s *Statement, p *plan, args []any, dst *storeio.LeafQuery) bool {
	if p == nil {
		return false
	}
	b := leafQueryBuilder{c: c, p: p}
	if p.where != nil && !b.collectAnd(p.where) {
		return false
	}
	if s != nil && s.onlyScalarWhere() && !b.collectScalarWhere(s.tree.Where, args) {
		return false
	}
	if b.predLen == 0 && b.orLen == 0 {
		return false
	}
	dst.Preds, dst.OrPreds, dst.Project, dst.Limit = c.leafPreds[:b.predLen], c.leafOrPreds[:b.orLen], nil, 0
	return true
}

func (b *leafQueryBuilder) collectScalarWhere(expr *sqlast.Expr, args []any) bool {
	if expr == nil {
		return false
	}
	if expr.Kind == sqlast.ExprAnd {
		for _, kid := range expr.Kids {
			if exprHasScalar(kid) && !b.collectScalarWhere(kid, args) {
				return false
			}
		}
		return true
	}
	if !exprHasScalar(expr) {
		return true
	}
	if expr.Kind != sqlast.ExprScalarCompare || expr.Negated || expr.ScalarLeft == nil || expr.ScalarRight == nil {
		return false
	}
	op, fn, litExpr := expr.Op, expr.ScalarLeft, expr.ScalarRight
	if litExpr.Kind == sqlast.ScalarBinary || litExpr.Kind == sqlast.ScalarFunc {
		fn, litExpr, op = litExpr, fn, flipCmpOp(op)
	}
	if fn.Kind == sqlast.ScalarFunc && strings.EqualFold(fn.Value.Text, "lower") {
		return b.compileLowerEq(fn, op, litExpr, args)
	}
	if fn.Kind == sqlast.ScalarBinary && fn.Op == sqlast.ScalarCoalesce {
		return b.compileCoalesceCmp(fn, op, litExpr, args)
	}
	return false
}

func scalarTopKey(e *sqlast.ScalarExpr, b *leafQueryBuilder) ([]byte, bool) {
	if e == nil || e.Kind != sqlast.ScalarPath || e.Path == nil {
		return nil, false
	}
	p := e.Path
	if p.Source != 0 || p.MergedUsing != 0 || p.JSONStep || len(p.Segments) != 1 || p.Segments[0].IsIndex {
		return nil, false
	}
	if key := p.Segments[0].Key; len(key) > 0 && !strings.ContainsAny(key, "/~") {
		return b.allocBytes(key)
	}
	return nil, false
}

type resolvedScalarLit struct {
	str   string
	dec   storeio.ALPDecimal
	isStr bool
	isDec bool
}

func resolveScalarLit(e *sqlast.ScalarExpr, args []any) (resolvedScalarLit, bool) {
	if e == nil || e.Kind != sqlast.ScalarLiteral {
		return resolvedScalarLit{}, false
	}
	strLit := func(s string) (resolvedScalarLit, bool) {
		return resolvedScalarLit{str: s, isStr: true}, isUnescapedJSONString(s)
	}
	decLit := func(raw []byte) (resolvedScalarLit, bool) {
		d, ok := parseALPDecimalBytes(raw)
		return resolvedScalarLit{dec: d, isDec: ok}, ok
	}
	switch e.Value.Kind {
	case sqlast.OperandString:
		if e.Value.Type != sqlast.SQLTypeUnknown && e.Value.Type != sqlast.SQLTypeText {
			return resolvedScalarLit{}, false
		}
		return strLit(e.Value.Text)
	case sqlast.OperandNumber:
		return decLit([]byte(e.Value.Text))
	case sqlast.OperandParam:
		if e.Value.Ordinal < 0 || e.Value.Ordinal >= len(args) {
			return resolvedScalarLit{}, false
		}
		switch v := args[e.Value.Ordinal].(type) {
		case string:
			return strLit(v)
		case *string:
			if v == nil {
				return resolvedScalarLit{}, false
			}
			return strLit(*v)
		case Number:
			return decLit(byteview.Bytes(string(v)))
		case *Number:
			if v == nil {
				return resolvedScalarLit{}, false
			}
			return decLit(byteview.Bytes(string(*v)))
		case int:
			return resolvedScalarLit{dec: storeio.ALPDecimal{Mant: int64(v)}, isDec: true}, true
		case int64:
			return resolvedScalarLit{dec: storeio.ALPDecimal{Mant: v}, isDec: true}, true
		}
	}
	return resolvedScalarLit{}, false
}

func compareALPDecimalsExact(a, b storeio.ALPDecimal) (int, bool) {
	am, bm, as, bs := a.Mant, b.Mant, int(a.Scale), int(b.Scale)
	for as < bs {
		if am > math.MaxInt64/10 || am < math.MinInt64/10 {
			return 0, false
		}
		am, as = am*10, as+1
	}
	for bs < as {
		if bm > math.MaxInt64/10 || bm < math.MinInt64/10 {
			return 0, false
		}
		bm, bs = bm*10, bs+1
	}
	switch {
	case am < bm:
		return -1, true
	case am > bm:
		return 1, true
	default:
		return 0, true
	}
}

func (b *leafQueryBuilder) compileLowerEq(fn *sqlast.ScalarExpr, op sqlast.CmpOp, litExpr *sqlast.ScalarExpr, args []any) bool {
	if op != sqlast.OpEq || len(fn.Whens) != 1 {
		return false
	}
	key, ok := scalarTopKey(fn.Whens[0].Result, b)
	if !ok {
		return false
	}
	lit, ok := resolveScalarLit(litExpr, args)
	if !ok || !lit.isStr {
		return false
	}
	// Restrict strictly to ASCII (< 0x80) so Unicode case-folding falls back cleanly.
	var alphaPos [6]int
	alphaCount := 0
	for i := range len(lit.str) {
		ch := lit.str[i]
		if ch >= 0x80 {
			return false
		}
		if ch >= 'A' && ch <= 'Z' {
			return b.pushPred(storeio.LeafPredicate{Key: key, Op: storeio.LeafPredIsNull}) &&
				b.pushPred(storeio.LeafPredicate{Key: key, Op: storeio.LeafPredIsNotNull})
		}
		if ch >= 'a' && ch <= 'z' {
			if alphaCount >= len(alphaPos) {
				return false
			}
			alphaPos[alphaCount] = i
			alphaCount++
		}
	}
	perms := 1 << uint(alphaCount)
	if perms == 1 {
		sb, ok := b.allocBytes(lit.str)
		return ok && b.pushPred(storeio.LeafPredicate{Key: key, Op: storeio.LeafPredEqString, Str: sb})
	}
	if perms > len(b.c.leafInStrs)-b.inOff {
		return false
	}
	start := b.inOff
	for mask := range perms {
		dst, ok := b.allocBytes(lit.str)
		if !ok {
			return false
		}
		for j := range alphaCount {
			if mask&(1<<uint(j)) != 0 {
				dst[alphaPos[j]] -= 'a' - 'A'
			}
		}
		b.c.leafInStrs[b.inOff] = dst
		b.inOff++
	}
	return b.pushPred(storeio.LeafPredicate{Key: key, Op: storeio.LeafPredInStrings, Strs: b.c.leafInStrs[start:b.inOff]})
}

func (b *leafQueryBuilder) compileCoalesceEqNe(key []byte, op sqlast.CmpOp, eq, negEq storeio.LeafPredicate, sameLit bool) bool {
	isNull := storeio.LeafPredicate{Key: key, Op: storeio.LeafPredIsNull}
	if op == sqlast.OpEq {
		if sameLit {
			return b.setOrPair(eq, isNull)
		}
		return b.pushPred(eq)
	}
	if sameLit {
		return b.pushPred(storeio.LeafPredicate{Key: key, Op: storeio.LeafPredIsNotNull}) && b.pushPred(negEq)
	}
	return b.setOrPair(isNull, negEq)
}

func (b *leafQueryBuilder) compileCoalesceCmp(fn *sqlast.ScalarExpr, op sqlast.CmpOp, valExpr *sqlast.ScalarExpr, args []any) bool {
	if fn.Left == nil || fn.Right == nil {
		return false
	}
	key, ok := scalarTopKey(fn.Left, b)
	if !ok {
		return false
	}
	lit, ok := resolveScalarLit(fn.Right, args)
	if !ok {
		return false
	}
	val, ok := resolveScalarLit(valExpr, args)
	if !ok {
		return false
	}
	if lit.isStr && val.isStr && (op == sqlast.OpEq || op == sqlast.OpNe) {
		vb, ok := b.allocBytes(val.str)
		if !ok {
			return false
		}
		eq := storeio.LeafPredicate{Key: key, Op: storeio.LeafPredEqString, Str: vb}
		negEq := eq
		negEq.Negate = true
		return b.compileCoalesceEqNe(key, op, eq, negEq, lit.str == val.str)
	}
	if !(lit.isDec && val.isDec) {
		return false
	}
	c, ok := compareALPDecimalsExact(lit.dec, val.dec)
	if !ok {
		return false
	}
	if op == sqlast.OpEq || op == sqlast.OpNe {
		return b.compileCoalesceEqNe(key, op, leafEqDecPred(key, val.dec, false), leafEqDecPred(key, val.dec, true), c == 0)
	}
	rng, ok := leafRangeDecPred(key, op, val.dec)
	if !ok {
		return false
	}
	litMatches := (op == sqlast.OpGt && c > 0) || (op == sqlast.OpGe && c >= 0) || (op == sqlast.OpLt && c < 0) || (op == sqlast.OpLe && c <= 0)
	if litMatches {
		return b.setOrPair(storeio.LeafPredicate{Key: key, Op: storeio.LeafPredIsNull}, rng)
	}
	return b.pushPred(rng)
}
