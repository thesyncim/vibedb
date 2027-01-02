package driver

import (
	"bytes"
	"encoding/binary"
	"errors"
	"strconv"
	"strings"

	"github.com/thesyncim/vibecodec/columnbatch"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/orderedkey"
)

var errPrefixLimitStop = errors.New("vibedb: columnar prefix scan limit reached")

type prefixBoundSpec struct {
	inputIdx   int // $n input index (0..s.NumInput()-1), or -1 for literal
	literalKey []byte
	lower      bool
	inclusive  bool
}

type prefixPKColSpec struct {
	name string
	kind pkColKind
}

type durableColumnarPrefixPlan struct {
	pkCols      []prefixPKColSpec
	maxKeyBytes int
	prefixLen   int
	rangeCol    int
	prefixEq    []prefixBoundSpec
	terms       []prefixBoundSpec
	fetchCols   []int
	projPos     []int
	limitOp     *sqlast.Operand
	offsetOp    *sqlast.Operand
	batch       columnbatch.Batch
	boolInts    [][]int64
	strViews    [][]exprjit.StringView16
	uuidHi      [][]int64
	uuidLo      [][]int64
	tsMicros    [][]int64
	prefixBuf   []byte
	loBuf       []byte
	hiBuf       []byte
	lowerBuf    []byte
	upperBuf    []byte
}

func resolvePrefixPKCols(t *table, pkPaths []string) ([]prefixPKColSpec, bool) {
	pkCols := make([]prefixPKColSpec, len(pkPaths))
	for i, ptr := range pkPaths {
		if !strings.HasPrefix(ptr, "/") || strings.ContainsAny(ptr[1:], "/~") {
			return nil, false
		}
		name := ptr[1:]
		kind := resolvePKColKind(t, ptr, name)
		if kind == pkKindUnknown {
			return nil, false
		}
		pkCols[i] = prefixPKColSpec{name: name, kind: kind}
	}
	return pkCols, true
}

func compilePrefixPlanBounds(
	s *stmt,
	pkCols []prefixPKColSpec,
	prog *primaryRangeProgram,
	prefixLen, rangeCol, maxKeyBytes int,
) (prefixEq, terms []prefixBoundSpec, ok bool) {
	prefixEq = make([]prefixBoundSpec, prefixLen)
	for i := range prefixLen {
		spec, specOK := compilePrefixBoundSpec(s, pkCols[i].kind, prog.prefixEq[i], true, true, maxKeyBytes)
		if !specOK {
			return nil, nil, false
		}
		prefixEq[i] = spec
	}
	terms = make([]prefixBoundSpec, len(prog.terms))
	if len(prog.terms) > 0 {
		if rangeCol < 0 || rangeCol >= len(pkCols) {
			return nil, nil, false
		}
		for i, term := range prog.terms {
			if len(term.list) != 0 {
				return nil, nil, false
			}
			spec, specOK := compilePrefixBoundSpec(s, pkCols[rangeCol].kind, term.operand, term.lower, term.inclusive, maxKeyBytes)
			if !specOK {
				return nil, nil, false
			}
			terms[i] = spec
		}
	}
	if prefixLen == 0 && len(terms) == 0 {
		return nil, nil, false
	}
	return prefixEq, terms, true
}

func planDurableColumnarPrefix(
	s *stmt,
	t *table,
	sel *sqlast.SelectStmt,
	cSchema *query.ColumnarSchema,
	headers []string,
) *durableColumnarPrefixPlan {
	if s == nil || t == nil || t.meta == nil || t.meta.Schema == nil ||
		sel.Where == nil || len(headers) == 0 || len(headers) > dirtyJSONMaxProjCols {
		return nil
	}
	if len(sel.DistinctOnExprs()) != 0 || len(sel.GroupByScalarExprs()) != 0 {
		return nil
	}
	var (
		pkPaths []string
		prog    *primaryRangeProgram
	)
	if len(t.meta.PrimaryKeys) > 1 {
		pkPaths = t.meta.PrimaryKeys
		prog = compileCompositePrimaryRangeProgram(sel.Where, pkPaths)
	} else if t.meta.PrimaryKey != "" {
		pkPaths = []string{t.meta.PrimaryKey}
		prog = compilePrimaryRangeProgram(sel.Where, t.meta.PrimaryKey)
	} else {
		return nil
	}
	if prog == nil || prog.exactPoint || !prefixWhereFullyCovered(sel.Where, pkPaths, prog) {
		return nil
	}
	limits, err := t.mutationLimits()
	if err != nil {
		return nil
	}
	pkCols, ok := resolvePrefixPKCols(t, pkPaths)
	if !ok {
		return nil
	}
	prefixLen, rangeCol := len(prog.prefixEq), prog.rangeCol
	if len(pkPaths) == 1 {
		prefixLen, rangeCol = 0, 0
	}
	if !verifyPrefixOrderBy(sel.OrderBy, pkCols, prefixLen) {
		return nil
	}
	projCols, ok := resolveDirectSelectCols(sel, cSchema, headers)
	if !ok {
		return nil
	}
	fetchCols, projPos, ok := buildColumnarProjMap(cSchema, projCols, -1)
	if !ok {
		return nil
	}
	prefixEq, terms, ok := compilePrefixPlanBounds(s, pkCols, prog, prefixLen, rangeCol, limits.MaxKeyBytes)
	if !ok {
		return nil
	}
	return &durableColumnarPrefixPlan{
		pkCols:      pkCols,
		maxKeyBytes: limits.MaxKeyBytes,
		prefixLen:   prefixLen,
		rangeCol:    rangeCol,
		prefixEq:    prefixEq,
		terms:       terms,
		fetchCols:   fetchCols,
		projPos:     projPos,
		limitOp:     sel.Limit,
		offsetOp:    sel.Offset,
	}
}

func isPlainPKLeafShape(expr *sqlast.Expr) bool {
	return !expr.Negated && expr.Subquery == nil && expr.RightPath == nil &&
		expr.ScalarLeft == nil && expr.ScalarRight == nil &&
		expr.Agg == sqlast.AggNone && expr.Path != nil
}

func prefixWhereFullyCovered(where *sqlast.Expr, pkPaths []string, prog *primaryRangeProgram) bool {
	if len(pkPaths) == 1 {
		return prog.coversPredicate && verifySinglePKRangeWhere(where, pkPaths[0])
	}
	prefixLen := len(prog.prefixEq)
	rangeCol := prog.rangeCol
	seenEq := make([]int, len(pkPaths))
	var check func(*sqlast.Expr) bool
	check = func(expr *sqlast.Expr) bool {
		if expr == nil {
			return false
		}
		if expr.Kind == sqlast.ExprAnd {
			if len(expr.Kids) == 0 {
				return false
			}
			for i := range expr.Kids {
				if !check(expr.Kids[i]) {
					return false
				}
			}
			return true
		}
		if !isPlainPKLeafShape(expr) {
			return false
		}
		var scratch [128]byte
		ptr := byteview.String(expr.Path.AppendPointer(scratch[:0]))
		colIdx := -1
		for i, pk := range pkPaths {
			if pk == ptr {
				colIdx = i
				break
			}
		}
		if colIdx < 0 {
			return false
		}
		if colIdx < prefixLen {
			if expr.Kind != sqlast.ExprCompare || expr.Op != sqlast.OpEq {
				return false
			}
			seenEq[colIdx]++
			return seenEq[colIdx] == 1
		}
		if colIdx != rangeCol || rangeCol >= len(pkPaths) {
			return false
		}
		return isPlainRangeLeaf(expr)
	}
	if !check(where) {
		return false
	}
	for i := range prefixLen {
		if seenEq[i] != 1 {
			return false
		}
	}
	return true
}

func verifySinglePKRangeWhere(where *sqlast.Expr, pkPath string) bool {
	if where == nil {
		return false
	}
	if where.Kind == sqlast.ExprAnd {
		if len(where.Kids) == 0 {
			return false
		}
		for i := range where.Kids {
			if !verifySinglePKRangeWhere(where.Kids[i], pkPath) {
				return false
			}
		}
		return true
	}
	if !isPlainPKLeafShape(where) {
		return false
	}
	var scratch [128]byte
	if byteview.String(where.Path.AppendPointer(scratch[:0])) != pkPath {
		return false
	}
	return isPlainRangeLeaf(where)
}

func isPlainRangeLeaf(expr *sqlast.Expr) bool {
	switch expr.Kind {
	case sqlast.ExprCompare:
		switch expr.Op {
		case sqlast.OpGt, sqlast.OpGe, sqlast.OpLt, sqlast.OpLe:
			return true
		}
	case sqlast.ExprBetween:
		return !expr.Negated && len(expr.List) == 2
	}
	return false
}

func verifyPrefixOrderBy(terms []sqlast.OrderTerm, pkCols []prefixPKColSpec, prefixLen int) bool {
	nextPK := prefixLen
	for i := range terms {
		term := &terms[i]
		if term.Desc || term.Scalar != nil || term.Output != 0 || term.Path == nil {
			return false
		}
		name, ok := directColumn(term.Path)
		if !ok {
			return false
		}
		isConst := false
		for j := range prefixLen {
			if pkCols[j].name == name {
				isConst = true
				break
			}
		}
		if isConst {
			continue
		}
		if nextPK >= len(pkCols) || pkCols[nextPK].name != name {
			return false
		}
		nextPK++
	}
	return true
}

func compilePrefixBoundSpec(
	s *stmt,
	kind pkColKind,
	op sqlast.Operand,
	lower, inclusive bool,
	maxKeyBytes int,
) (prefixBoundSpec, bool) {
	spec := prefixBoundSpec{
		inputIdx:  -1,
		lower:     lower,
		inclusive: inclusive,
	}
	switch op.Kind {
	case sqlast.OperandParam:
		if op.Ordinal < 0 || op.Ordinal >= s.params {
			return prefixBoundSpec{}, false
		}
		inIdx, ok := resolveDirectParamIdx(s, op.Ordinal)
		if !ok {
			return prefixBoundSpec{}, false
		}
		spec.inputIdx = inIdx
		return spec, true
	case sqlast.OperandNumber:
		if kind != pkKindInt64 && kind != pkKindInt4 && kind != pkKindInt2 {
			return prefixBoundSpec{}, false
		}
		v, err := strconv.ParseInt(op.Text, 10, 64)
		if err != nil || !pkIntBoundsOK(kind, v) {
			return prefixBoundSpec{}, false
		}
		var buf [16]byte
		out := orderedkey.AppendInt64Ascending(buf[:0], v)
		if len(out) > maxKeyBytes {
			return prefixBoundSpec{}, false
		}
		spec.literalKey = append([]byte(nil), out...)
		return spec, true
	case sqlast.OperandString:
		var buf [256]byte
		var out []byte
		var ok bool
		switch kind {
		case pkKindUUID:
			out, ok = appendCanonicalUUIDTextOrderedKey(buf[:0], byteview.Bytes(op.Text), maxKeyBytes)
		case pkKindText:
			if len(op.Text)+2 <= maxKeyBytes {
				out, ok = orderedkey.AppendString(buf[:0], byteview.Bytes(op.Text), orderedkey.Ascending)
			}
		default:
			return prefixBoundSpec{}, false
		}
		if !ok {
			return prefixBoundSpec{}, false
		}
		spec.literalKey = append([]byte(nil), out...)
		return spec, true
	case sqlast.OperandBool:
		if kind != pkKindBool {
			return prefixBoundSpec{}, false
		}
		var buf [4]byte
		out, ok := orderedkey.AppendBool(buf[:0], op.Bool, orderedkey.Ascending)
		if !ok {
			return prefixBoundSpec{}, false
		}
		spec.literalKey = append([]byte(nil), out...)
		return spec, true
	default:
		return prefixBoundSpec{}, false
	}
}

func appendPrefixPKGoArg(dst []byte, kind pkColKind, arg any, rem int) ([]byte, bool, bool) {
	if kind == pkKindInt64 || kind == pkKindInt4 || kind == pkKindInt2 {
		var v int64
		switch x := arg.(type) {
		case int:
			v = int64(x)
		case int32:
			v = int64(x)
		case int16:
			v = int64(x)
		case *int:
			if x == nil {
				return dst, true, true
			}
			v = int64(*x)
		case *int32:
			if x == nil {
				return dst, true, true
			}
			v = int64(*x)
		case *int16:
			if x == nil {
				return dst, true, true
			}
			v = int64(*x)
		default:
			return appendCompositePKGoArg(dst, kind, arg, rem)
		}
		if !pkIntBoundsOK(kind, v) {
			return dst, false, false
		}
		out := orderedkey.AppendInt64Ascending(dst, v)
		if len(out)-len(dst) > rem {
			return dst, false, false
		}
		return out, false, true
	}
	return appendCompositePKGoArg(dst, kind, arg, rem)
}

func parseWireParamInt64(p DirectWireParam) (int64, bool) {
	if p.IsNull {
		return 0, false
	}
	raw := p.Raw
	if p.Format == 1 {
		switch p.OID {
		case pgDirectOIDInt8, 0:
			if len(raw) != 8 {
				return 0, false
			}
			return int64(binary.BigEndian.Uint64(raw)), true
		case pgDirectOIDInt4:
			if len(raw) != 4 {
				return 0, false
			}
			return int64(int32(binary.BigEndian.Uint32(raw))), true
		case pgDirectOIDInt2:
			if len(raw) != 2 {
				return 0, false
			}
			return int64(int16(binary.BigEndian.Uint16(raw))), true
		default:
			return 0, false
		}
	}
	v, err := strconv.ParseInt(byteview.String(raw), 10, 64)
	return v, err == nil
}

func (pr *durableColumnarPrefixPlan) encodeBound(
	dst []byte,
	spec *prefixBoundSpec,
	kind pkColKind,
	rem int,
	args []any,
	wireParams *[DirectWireMaxParams]DirectWireParam,
	wireCount int,
) ([]byte, bool, bool) {
	if len(spec.literalKey) != 0 {
		if len(spec.literalKey) > rem {
			return dst, false, false
		}
		return append(dst, spec.literalKey...), false, true
	}
	if wireParams != nil {
		if spec.inputIdx < 0 || spec.inputIdx >= wireCount {
			return dst, false, false
		}
		return appendCompositePKWireParam(dst, kind, wireParams[spec.inputIdx], rem)
	}
	if spec.inputIdx < 0 || spec.inputIdx >= len(args) {
		return dst, false, false
	}
	return appendPrefixPKGoArg(dst, kind, args[spec.inputIdx], rem)
}

func (pr *durableColumnarPrefixPlan) encodePrefixEq(
	args []any,
	wireParams *[DirectWireMaxParams]DirectWireParam,
	wireCount int,
) (isNull, ok bool) {
	pr.prefixBuf = pr.prefixBuf[:0]
	for i := range pr.prefixLen {
		rem := pr.maxKeyBytes - len(pr.prefixBuf)
		if rem <= 0 {
			return false, false
		}
		var colOK bool
		pr.prefixBuf, isNull, colOK = pr.encodeBound(
			pr.prefixBuf, &pr.prefixEq[i], pr.pkCols[i].kind, rem, args, wireParams, wireCount,
		)
		if !colOK {
			return false, false
		}
		if isNull {
			return true, true
		}
	}
	return false, true
}

func (pr *durableColumnarPrefixPlan) selectPrefixRangeBounds(
	rem int,
	args []any,
	wireParams *[DirectWireMaxParams]DirectWireParam,
	wireCount int,
) (hasLo, loExcl, hasHi, hiExcl, isNull, ok bool) {
	rangeKind := pr.pkCols[pr.rangeCol].kind
	var candBuf [256]byte
	for i := range pr.terms {
		term := &pr.terms[i]
		cand, colNull, colOK := pr.encodeBound(
			candBuf[:0], term, rangeKind, rem, args, wireParams, wireCount,
		)
		if !colOK {
			return false, false, false, false, false, false
		}
		if colNull {
			return false, false, false, false, true, true
		}
		if term.lower {
			if !hasLo {
				pr.loBuf = append(pr.loBuf[:0], cand...)
				hasLo, loExcl = true, !term.inclusive
			} else if cmp := bytes.Compare(cand, pr.loBuf); cmp > 0 {
				pr.loBuf = append(pr.loBuf[:0], cand...)
				loExcl = !term.inclusive
			} else if cmp == 0 && !term.inclusive {
				loExcl = true
			}
			continue
		}
		if !hasHi {
			pr.hiBuf = append(pr.hiBuf[:0], cand...)
			hasHi, hiExcl = true, !term.inclusive
		} else if cmp := bytes.Compare(cand, pr.hiBuf); cmp < 0 {
			pr.hiBuf = append(pr.hiBuf[:0], cand...)
			hiExcl = !term.inclusive
		} else if cmp == 0 && !term.inclusive {
			hiExcl = true
		}
	}
	return hasLo, loExcl, hasHi, hiExcl, false, true
}

func (pr *durableColumnarPrefixPlan) finalizePrefixBounds(
	prefix []byte,
	hasLo, loExcl, hasHi, hiExcl bool,
) (lower, upper []byte, lowerExclusive, empty bool) {
	if hasLo && hasHi {
		cmp := bytes.Compare(pr.loBuf, pr.hiBuf)
		if cmp > 0 || (cmp == 0 && (loExcl || hiExcl)) {
			return nil, nil, false, true
		}
	}
	isLastCol := pr.rangeCol == len(pr.pkCols)-1
	if hasLo {
		pr.lowerBuf = append(pr.lowerBuf[:0], prefix...)
		pr.lowerBuf = append(pr.lowerBuf, pr.loBuf...)
		if loExcl {
			if isLastCol {
				lowerExclusive = true
			} else {
				pr.lowerBuf = append(pr.lowerBuf, 0xff)
			}
		}
		lower = pr.lowerBuf
	} else if len(prefix) > 0 {
		pr.lowerBuf = append(pr.lowerBuf[:0], prefix...)
		lower = pr.lowerBuf
	}
	if hasHi {
		pr.upperBuf = append(pr.upperBuf[:0], prefix...)
		pr.upperBuf = append(pr.upperBuf, pr.hiBuf...)
		if !hiExcl {
			if isLastCol {
				pr.upperBuf = append(pr.upperBuf, 0x00)
			} else {
				pr.upperBuf = append(pr.upperBuf, 0xff)
			}
		}
		upper = pr.upperBuf
	} else if len(prefix) > 0 {
		pr.upperBuf = append(pr.upperBuf[:0], prefix...)
		pr.upperBuf = append(pr.upperBuf, 0xff)
		upper = pr.upperBuf
	}
	return lower, upper, lowerExclusive, false
}

func (pr *durableColumnarPrefixPlan) bindBounds(
	args []any,
	wireParams *[DirectWireMaxParams]DirectWireParam,
	wireCount int,
) (lower, upper []byte, lowerExclusive, empty, ok bool) {
	isNull, okEq := pr.encodePrefixEq(args, wireParams, wireCount)
	if !okEq {
		return nil, nil, false, false, false
	}
	if isNull {
		return nil, nil, false, true, true
	}
	prefix := pr.prefixBuf
	if len(pr.terms) == 0 {
		if len(prefix) == 0 {
			return nil, nil, false, false, false
		}
		pr.lowerBuf = append(pr.lowerBuf[:0], prefix...)
		pr.upperBuf = append(pr.upperBuf[:0], prefix...)
		pr.upperBuf = append(pr.upperBuf, 0xff)
		return pr.lowerBuf, pr.upperBuf, false, false, true
	}
	rem := pr.maxKeyBytes - len(prefix)
	if rem <= 0 {
		return nil, nil, false, false, false
	}
	hasLo, loExcl, hasHi, hiExcl, rangeNull, okRange := pr.selectPrefixRangeBounds(rem, args, wireParams, wireCount)
	if !okRange {
		return nil, nil, false, false, false
	}
	if rangeNull {
		return nil, nil, false, true, true
	}
	lower, upper, lowerExclusive, empty = pr.finalizePrefixBounds(prefix, hasLo, loExcl, hasHi, hiExcl)
	return lower, upper, lowerExclusive, empty, true
}

func (pr *durableColumnarPrefixPlan) resolveLimitOffset(
	s *stmt,
	op *sqlast.Operand,
	args []any,
	wireParams *[DirectWireMaxParams]DirectWireParam,
	wireCount int,
) (int64, bool) {
	if op.Kind == sqlast.OperandNumber {
		v, err := strconv.ParseInt(op.Text, 10, 64)
		return v, err == nil
	}
	if op.Kind != sqlast.OperandParam {
		return 0, false
	}
	if wireParams != nil {
		idx, ok := resolveDirectParamIdx(s, op.Ordinal)
		if !ok || idx >= wireCount {
			return 0, false
		}
		return parseWireParamInt64(wireParams[idx])
	}
	return resolveDurableIntArg(s, op, args)
}
