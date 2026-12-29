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

func parsePlainALPDecimal(lit scalar) (storeio.ALPDecimal, bool) {
	if lit.kind != kindNumber {
		return storeio.ALPDecimal{}, false
	}
	if lit.isInt {
		return storeio.ALPDecimal{Mant: lit.ival, Scale: 0}, true
	}
	raw := lit.num
	if len(raw) == 0 {
		return storeio.ALPDecimal{}, false
	}
	neg := false
	i := 0
	if raw[0] == '-' {
		neg = true
		i = 1
	} else if raw[0] == '+' {
		i = 1
	}
	if i >= len(raw) {
		return storeio.ALPDecimal{}, false
	}
	var mant uint64
	const maxPos = uint64(math.MaxInt64)
	seenDigit := false
	seenDot := false
	scale := uint8(0)
	for ; i < len(raw); i++ {
		ch := raw[i]
		if ch == '.' && !seenDot {
			seenDot = true
			continue
		}
		if ch < '0' || ch > '9' {
			return storeio.ALPDecimal{}, false
		}
		seenDigit = true
		d := uint64(ch - '0')
		if mant > (maxPos-d)/10 {
			return storeio.ALPDecimal{}, false
		}
		mant = mant*10 + d
		if seenDot {
			scale++
			if scale > 18 {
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

func likeSimplePrefix(pattern string) (string, bool) {
	if len(pattern) == 0 || pattern[len(pattern)-1] != '%' {
		return "", false
	}
	pfx := pattern[:len(pattern)-1]
	for i := range len(pfx) {
		ch := pfx[i]
		if ch == '%' || ch == '_' || ch == '\\' || ch == '"' || ch < 0x20 {
			return "", false
		}
	}
	return pfx, true
}

func (b *leafQueryBuilder) compileAtom(cp *compiledPredicate, dst *storeio.LeafPredicate) bool {
	if cp == nil {
		return false
	}
	if cp.sem != semanticDefault {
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
		sbytes, ok := b.allocBytes(pfx)
		if !ok {
			return false
		}
		*dst = storeio.LeafPredicate{Key: key, Op: storeio.LeafPredPrefixString, Str: sbytes}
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
		switch cp.lit.kind {
		case kindString:
			if cp.op != Eq || !isUnescapedJSONString(cp.lit.sval) {
				return false
			}
			sb, ok := b.allocBytes(cp.lit.sval)
			if !ok {
				return false
			}
			*dst = storeio.LeafPredicate{Key: key, Op: storeio.LeafPredEqString, Str: sb}
			return true
		case kindNumber:
			dec, ok := parsePlainALPDecimal(cp.lit)
			if !ok {
				return false
			}
			if cp.op == Eq {
				*dst = storeio.LeafPredicate{Key: key, Op: storeio.LeafPredEqDecimal, DecLo: dec, DecHi: dec, LoIncl: true, HiIncl: true}
				return true
			}
			lo := storeio.ALPDecimal{Mant: math.MinInt64, Scale: 0}
			hi := storeio.ALPDecimal{Mant: math.MaxInt64, Scale: 0}
			loIncl, hiIncl := true, true
			switch cp.op {
			case Gt:
				lo, loIncl = dec, false
			case Ge:
				lo, loIncl = dec, true
			case Lt:
				hi, hiIncl = dec, false
			case Le:
				hi, hiIncl = dec, true
			}
			*dst = storeio.LeafPredicate{
				Key: key, Op: storeio.LeafPredRangeDecimal,
				DecLo: lo, DecHi: hi, LoIncl: loIncl, HiIncl: hiIncl,
			}
			return true
		default:
			return false
		}
	default:
		return false
	}
}

func (b *leafQueryBuilder) collectAnd(cp *compiledPredicate) bool {
	if cp == nil {
		return false
	}
	if cp.kind == predAnd {
		// Record columns covered by a predLike in this conjunction so SQL's
		// companion predIsString(col) guard can be safely folded away.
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
		// Lower `col != lit` to `(col IS NOT NULL) AND (NOT (col = lit))` so
		// NULL and missing values stay FALSE under PostgreSQL 3-valued logic.
		if b.predLen+2 > len(b.c.leafPreds) {
			return false
		}
		key, ok := b.topKey(cp.col)
		if !ok {
			return false
		}
		var neg storeio.LeafPredicate
		switch cp.lit.kind {
		case kindString:
			if !isUnescapedJSONString(cp.lit.sval) {
				return false
			}
			sb, ok := b.allocBytes(cp.lit.sval)
			if !ok {
				return false
			}
			neg = storeio.LeafPredicate{Key: key, Op: storeio.LeafPredEqString, Str: sb, Negate: true}
		case kindNumber:
			dec, ok := parsePlainALPDecimal(cp.lit)
			if !ok {
				return false
			}
			neg = storeio.LeafPredicate{Key: key, Op: storeio.LeafPredEqDecimal, DecLo: dec, DecHi: dec, LoIncl: true, HiIncl: true, Negate: true}
		default:
			return false
		}
		b.c.leafPreds[b.predLen] = storeio.LeafPredicate{Key: key, Op: storeio.LeafPredIsNotNull}
		b.c.leafPreds[b.predLen+1] = neg
		b.predLen += 2
		return true
	}
	if b.predLen >= len(b.c.leafPreds) {
		return false
	}
	var lp storeio.LeafPredicate
	if !b.compileAtom(cp, &lp) {
		return false
	}
	// Merge complementary lower/upper decimal bounds on the same key (e.g. BETWEEN).
	if lp.Op == storeio.LeafPredRangeDecimal {
		isMin := lp.DecLo.Mant == math.MinInt64 && lp.DecLo.Scale == 0 && lp.LoIncl
		isMax := lp.DecHi.Mant == math.MaxInt64 && lp.DecHi.Scale == 0 && lp.HiIncl
		for i := range b.predLen {
			prev := &b.c.leafPreds[i]
			if prev.Op != storeio.LeafPredRangeDecimal || string(prev.Key) != string(lp.Key) {
				continue
			}
			prevMin := prev.DecLo.Mant == math.MinInt64 && prev.DecLo.Scale == 0 && prev.LoIncl
			prevMax := prev.DecHi.Mant == math.MaxInt64 && prev.DecHi.Scale == 0 && prev.HiIncl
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
	b.c.leafPreds[b.predLen] = lp
	b.predLen++
	return true
}

func (c *columnStream) compileLeafQueryForStmt(s *Statement, p *plan, args []any, dst *storeio.LeafQuery) bool {
	if p == nil {
		return false
	}
	b := leafQueryBuilder{c: c, p: p}
	if p.where != nil {
		if !b.collectAnd(p.where) {
			return false
		}
	}
	if s != nil && s.onlyScalarWhere() {
		if !b.collectScalarWhere(s.tree.Where, args) {
			return false
		}
	}
	if b.predLen == 0 && b.orLen == 0 {
		return false
	}
	dst.Preds = c.leafPreds[:b.predLen]
	dst.OrPreds = c.leafOrPreds[:b.orLen]
	dst.Project = nil
	dst.Limit = 0
	return true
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
	b.c.leafOrPreds[b.orLen] = a
	b.c.leafOrPreds[b.orLen+1] = c
	b.orLen += 2
	return true
}

func (b *leafQueryBuilder) collectScalarWhere(expr *sqlast.Expr, args []any) bool {
	if expr == nil {
		return false
	}
	if expr.Kind == sqlast.ExprAnd {
		for _, kid := range expr.Kids {
			if !exprHasScalar(kid) {
				continue
			}
			if !b.collectScalarWhere(kid, args) {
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
	op := expr.Op
	fn, litExpr := expr.ScalarLeft, expr.ScalarRight
	if litExpr.Kind == sqlast.ScalarBinary || litExpr.Kind == sqlast.ScalarFunc {
		fn, litExpr = litExpr, fn
		switch op {
		case sqlast.OpLt:
			op = sqlast.OpGt
		case sqlast.OpLe:
			op = sqlast.OpGe
		case sqlast.OpGt:
			op = sqlast.OpLt
		case sqlast.OpGe:
			op = sqlast.OpLe
		}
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
	key := p.Segments[0].Key
	if len(key) == 0 || strings.ContainsAny(key, "/~") {
		return nil, false
	}
	return b.allocBytes(key)
}

func resolveScalarLit(e *sqlast.ScalarExpr, args []any) (strVal string, isStr bool, decVal storeio.ALPDecimal, isDec bool, ok bool) {
	if e == nil || e.Kind != sqlast.ScalarLiteral {
		return "", false, storeio.ALPDecimal{}, false, false
	}
	switch e.Value.Kind {
	case sqlast.OperandString:
		if e.Value.Type != sqlast.SQLTypeUnknown && e.Value.Type != sqlast.SQLTypeText {
			return "", false, storeio.ALPDecimal{}, false, false
		}
		if !isUnescapedJSONString(e.Value.Text) {
			return "", false, storeio.ALPDecimal{}, false, false
		}
		return e.Value.Text, true, storeio.ALPDecimal{}, false, true
	case sqlast.OperandNumber:
		dec, dok := parsePlainALPDecimal(scalar{kind: kindNumber, num: []byte(e.Value.Text)})
		if !dok {
			return "", false, storeio.ALPDecimal{}, false, false
		}
		return "", false, dec, true, true
	case sqlast.OperandParam:
		if e.Value.Ordinal < 0 || e.Value.Ordinal >= len(args) {
			return "", false, storeio.ALPDecimal{}, false, false
		}
		switch v := args[e.Value.Ordinal].(type) {
		case string:
			if !isUnescapedJSONString(v) {
				return "", false, storeio.ALPDecimal{}, false, false
			}
			return v, true, storeio.ALPDecimal{}, false, true
		case *string:
			if v == nil || !isUnescapedJSONString(*v) {
				return "", false, storeio.ALPDecimal{}, false, false
			}
			return *v, true, storeio.ALPDecimal{}, false, true
		case Number:
			dec, ok := parsePlainALPDecimal(scalar{kind: kindNumber, num: byteview.Bytes(string(v))})
			return "", false, dec, ok, ok
		case *Number:
			if v == nil {
				return "", false, storeio.ALPDecimal{}, false, false
			}
			dec, ok := parsePlainALPDecimal(scalar{kind: kindNumber, num: byteview.Bytes(string(*v))})
			return "", false, dec, ok, ok
		case int:
			return "", false, storeio.ALPDecimal{Mant: int64(v), Scale: 0}, true, true
		case int64:
			return "", false, storeio.ALPDecimal{Mant: v, Scale: 0}, true, true
		default:
			return "", false, storeio.ALPDecimal{}, false, false
		}
	default:
		return "", false, storeio.ALPDecimal{}, false, false
	}
}

func compareALPDecimalsExact(a, b storeio.ALPDecimal) (int, bool) {
	am, bm := a.Mant, b.Mant
	as, bs := int(a.Scale), int(b.Scale)
	for as < bs {
		if am > math.MaxInt64/10 || am < math.MinInt64/10 {
			return 0, false
		}
		am *= 10
		as++
	}
	for bs < as {
		if bm > math.MaxInt64/10 || bm < math.MinInt64/10 {
			return 0, false
		}
		bm *= 10
		bs++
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
	lit, isStr, _, _, ok := resolveScalarLit(litExpr, args)
	if !ok || !isStr {
		return false
	}
	// Restrict strictly to ASCII (< 0x80) so Unicode case-folding falls back cleanly.
	var alphaPos [6]int
	alphaCount := 0
	for i := range len(lit) {
		ch := lit[i]
		if ch >= 0x80 {
			return false
		}
		if ch >= 'A' && ch <= 'Z' {
			// LOWER(x) can never produce an uppercase ASCII letter: match 0 rows.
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
		sb, ok := b.allocBytes(lit)
		if !ok {
			return false
		}
		return b.pushPred(storeio.LeafPredicate{Key: key, Op: storeio.LeafPredEqString, Str: sb})
	}
	if perms > len(b.c.leafInStrs)-b.inOff {
		return false
	}
	start := b.inOff
	for mask := range perms {
		if len(lit) > len(b.c.leafKeyBytes)-b.keyOff {
			return false
		}
		dst := b.c.leafKeyBytes[b.keyOff : b.keyOff+len(lit)]
		copy(dst, lit)
		for j := range alphaCount {
			if mask&(1<<uint(j)) != 0 {
				dst[alphaPos[j]] -= 'a' - 'A'
			}
		}
		b.keyOff += len(lit)
		b.c.leafInStrs[b.inOff] = dst
		b.inOff++
	}
	return b.pushPred(storeio.LeafPredicate{
		Key:  key,
		Op:   storeio.LeafPredInStrings,
		Strs: b.c.leafInStrs[start:b.inOff],
	})
}

func (b *leafQueryBuilder) compileCoalesceCmp(fn *sqlast.ScalarExpr, op sqlast.CmpOp, valExpr *sqlast.ScalarExpr, args []any) bool {
	if fn.Left == nil || fn.Right == nil {
		return false
	}
	key, ok := scalarTopKey(fn.Left, b)
	if !ok {
		return false
	}
	litStr, litIsStr, litDec, litIsDec, ok := resolveScalarLit(fn.Right, args)
	if !ok {
		return false
	}
	valStr, valIsStr, valDec, valIsDec, ok := resolveScalarLit(valExpr, args)
	if !ok {
		return false
	}
	if litIsStr && valIsStr {
		if op != sqlast.OpEq && op != sqlast.OpNe {
			return false
		}
		vb, ok := b.allocBytes(valStr)
		if !ok {
			return false
		}
		eq := storeio.LeafPredicate{Key: key, Op: storeio.LeafPredEqString, Str: vb}
		isNull := storeio.LeafPredicate{Key: key, Op: storeio.LeafPredIsNull}
		if op == sqlast.OpEq {
			if litStr == valStr {
				return b.setOrPair(eq, isNull)
			}
			return b.pushPred(eq)
		}
		// op == OpNe
		negEq := storeio.LeafPredicate{Key: key, Op: storeio.LeafPredEqString, Str: vb, Negate: true}
		if litStr == valStr {
			return b.pushPred(storeio.LeafPredicate{Key: key, Op: storeio.LeafPredIsNotNull}) && b.pushPred(negEq)
		}
		return b.setOrPair(isNull, negEq)
	}
	if litIsDec && valIsDec {
		cmpVal, cok := compareALPDecimalsExact(litDec, valDec)
		if !cok {
			return false
		}
		isNull := storeio.LeafPredicate{Key: key, Op: storeio.LeafPredIsNull}
		switch op {
		case sqlast.OpEq:
			eq := storeio.LeafPredicate{Key: key, Op: storeio.LeafPredEqDecimal, DecLo: valDec, DecHi: valDec, LoIncl: true, HiIncl: true}
			if cmpVal == 0 {
				return b.setOrPair(eq, isNull)
			}
			return b.pushPred(eq)
		case sqlast.OpNe:
			negEq := storeio.LeafPredicate{Key: key, Op: storeio.LeafPredEqDecimal, DecLo: valDec, DecHi: valDec, LoIncl: true, HiIncl: true, Negate: true}
			if cmpVal == 0 {
				return b.pushPred(storeio.LeafPredicate{Key: key, Op: storeio.LeafPredIsNotNull}) && b.pushPred(negEq)
			}
			return b.setOrPair(isNull, negEq)
		case sqlast.OpLt, sqlast.OpLe, sqlast.OpGt, sqlast.OpGe:
			lo := storeio.ALPDecimal{Mant: math.MinInt64, Scale: 0}
			hi := storeio.ALPDecimal{Mant: math.MaxInt64, Scale: 0}
			loIncl, hiIncl := true, true
			var litMatches bool
			switch op {
			case sqlast.OpGt:
				lo, loIncl, litMatches = valDec, false, cmpVal > 0
			case sqlast.OpGe:
				lo, loIncl, litMatches = valDec, true, cmpVal >= 0
			case sqlast.OpLt:
				hi, hiIncl, litMatches = valDec, false, cmpVal < 0
			case sqlast.OpLe:
				hi, hiIncl, litMatches = valDec, true, cmpVal <= 0
			}
			rng := storeio.LeafPredicate{
				Key: key, Op: storeio.LeafPredRangeDecimal,
				DecLo: lo, DecHi: hi, LoIncl: loIncl, HiIncl: hiIncl,
			}
			if litMatches {
				return b.setOrPair(isNull, rng)
			}
			return b.pushPred(rng)
		default:
			return false
		}
	}
	return false
}
