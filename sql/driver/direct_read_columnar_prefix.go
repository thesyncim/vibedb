package driver

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/thesyncim/vibecodec/columnbatch"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/orderedkey"
	"github.com/thesyncim/vibekit/pgv3enc"
)

var errPrefixLimitStop = errors.New("vibedb: columnar prefix scan limit reached")

type prefixBoundSpec struct {
	paramIdx   int // positional ordinal (0..s.params-1), or -1 for literal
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
	if prog == nil || prog.exactPoint {
		return nil
	}
	if !prefixWhereFullyCovered(sel.Where, pkPaths, prog) {
		return nil
	}
	limits, err := t.mutationLimits()
	if err != nil {
		return nil
	}
	pkCols := make([]prefixPKColSpec, len(pkPaths))
	for i, ptr := range pkPaths {
		if !strings.HasPrefix(ptr, "/") || strings.ContainsAny(ptr[1:], "/~") {
			return nil
		}
		name := ptr[1:]
		kind := resolvePKColKind(t, ptr, name)
		if kind == pkKindUnknown {
			return nil
		}
		pkCols[i] = prefixPKColSpec{name: name, kind: kind}
	}
	prefixLen := len(prog.prefixEq)
	rangeCol := prog.rangeCol
	if len(pkPaths) == 1 {
		prefixLen = 0
		rangeCol = 0
	}
	if !verifyPrefixOrderBy(sel.OrderBy, pkCols, prefixLen) {
		return nil
	}
	projCols, ok := resolveDirectSelectCols(sel, cSchema, headers)
	if !ok {
		return nil
	}
	fetchCols, projPos, ok := buildColumnarProjMap(cSchema, projCols)
	if !ok {
		return nil
	}
	prefixEq := make([]prefixBoundSpec, prefixLen)
	for i := range prefixLen {
		spec, specOK := compilePrefixBoundSpec(s, pkCols[i].kind, prog.prefixEq[i], true, true, limits.MaxKeyBytes)
		if !specOK {
			return nil
		}
		prefixEq[i] = spec
	}
	terms := make([]prefixBoundSpec, len(prog.terms))
	if len(prog.terms) > 0 {
		if rangeCol < 0 || rangeCol >= len(pkCols) {
			return nil
		}
		for i, term := range prog.terms {
			if len(term.list) != 0 {
				return nil
			}
			spec, specOK := compilePrefixBoundSpec(s, pkCols[rangeCol].kind, term.operand, term.lower, term.inclusive, limits.MaxKeyBytes)
			if !specOK {
				return nil
			}
			terms[i] = spec
		}
	}
	if prefixLen == 0 && len(terms) == 0 {
		return nil
	}
	pr := &durableColumnarPrefixPlan{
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
	return pr
}

func buildColumnarProjMap(cSchema *query.ColumnarSchema, projCols []string) ([]int, []int, bool) {
	fetch := make([]int, 0, len(projCols))
	projPhys := make([]int, len(projCols))
	for i, name := range projCols {
		idx := cSchema.IndexOf(name)
		if idx < 0 || idx >= len(cSchema.Types) || !isDirectColumnarTypeSupported(cSchema.Types[idx]) {
			return nil, nil, false
		}
		projPhys[i] = idx
		if !slices.Contains(fetch, idx) {
			fetch = append(fetch, idx)
		}
	}
	slices.Sort(fetch)
	projPos := make([]int, len(projPhys))
	for i, idx := range projPhys {
		projPos[i] = slices.Index(fetch, idx)
	}
	return fetch, projPos, true
}

func prefixWhereFullyCovered(where *sqlast.Expr, pkPaths []string, prog *primaryRangeProgram) bool {
	if len(pkPaths) == 1 {
		if !prog.coversPredicate {
			return false
		}
		return verifySinglePKRangeWhere(where, pkPaths[0])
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
		if expr.Negated || expr.Subquery != nil || expr.RightPath != nil ||
			expr.ScalarLeft != nil || expr.ScalarRight != nil ||
			expr.Agg != sqlast.AggNone || expr.Path == nil {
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
	if where.Negated || where.Subquery != nil || where.RightPath != nil ||
		where.ScalarLeft != nil || where.ScalarRight != nil ||
		where.Agg != sqlast.AggNone || where.Path == nil {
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
		paramIdx:  -1,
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
		spec.paramIdx = op.Ordinal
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

func (pr *durableColumnarPrefixPlan) bindBounds(
	args []any,
	wireParams *[DirectWireMaxParams]DirectWireParam,
	wireCount int,
) (lower, upper []byte, lowerExclusive, empty, ok bool) {
	pr.prefixBuf = pr.prefixBuf[:0]
	for i := range pr.prefixLen {
		rem := pr.maxKeyBytes - len(pr.prefixBuf)
		if rem <= 0 {
			return nil, nil, false, false, false
		}
		var isNull, colOK bool
		pr.prefixBuf, isNull, colOK = pr.encodeBound(
			pr.prefixBuf, &pr.prefixEq[i], pr.pkCols[i].kind, rem, args, wireParams, wireCount,
		)
		if !colOK {
			return nil, nil, false, false, false
		}
		if isNull {
			return nil, nil, false, true, true
		}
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
	rangeKind := pr.pkCols[pr.rangeCol].kind
	var (
		hasLo, loExcl bool
		hasHi, hiExcl bool
		candBuf       [256]byte
	)
	for i := range pr.terms {
		term := &pr.terms[i]
		cand, isNull, colOK := pr.encodeBound(
			candBuf[:0], term, rangeKind, rem, args, wireParams, wireCount,
		)
		if !colOK {
			return nil, nil, false, false, false
		}
		if isNull {
			return nil, nil, false, true, true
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
	if hasLo && hasHi {
		cmp := bytes.Compare(pr.loBuf, pr.hiBuf)
		if cmp > 0 || (cmp == 0 && (loExcl || hiExcl)) {
			return nil, nil, false, true, true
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
	return lower, upper, lowerExclusive, false, true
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

func (sc *directColumnarScan) execPrefixRange(
	ctx context.Context,
	dst []byte,
	colOIDs []int32,
	formats []int16,
	s *stmt,
	args []any,
	anyFallible bool,
	flush func([]byte) error,
) ([]byte, int64, bool, error) {
	return sc.execPrefixRangeCommon(ctx, dst, colOIDs, formats, s, args, nil, 0, anyFallible, flush)
}

func (sc *directColumnarScan) execPrefixRangeWireParams(
	ctx context.Context,
	dst []byte,
	colOIDs []int32,
	formats []int16,
	s *stmt,
	params *[DirectWireMaxParams]DirectWireParam,
	paramCount int,
	anyFallible bool,
	flush func([]byte) error,
) ([]byte, int64, bool, error) {
	return sc.execPrefixRangeCommon(ctx, dst, colOIDs, formats, s, nil, params, paramCount, anyFallible, flush)
}

func (sc *directColumnarScan) execPrefixRangeCommon(
	ctx context.Context,
	dst []byte,
	colOIDs []int32,
	formats []int16,
	s *stmt,
	args []any,
	wireParams *[DirectWireMaxParams]DirectWireParam,
	wireCount int,
	anyFallible bool,
	flush func([]byte) error,
) ([]byte, int64, bool, error) {
	pr := sc.prefixRange
	if pr == nil || len(colOIDs) != len(pr.projPos) {
		return dst, 0, false, nil
	}
	lim := int64(-1)
	if pr.limitOp != nil {
		var ok bool
		if lim, ok = pr.resolveLimitOffset(s, pr.limitOp, args, wireParams, wireCount); !ok || lim < 0 {
			return dst, 0, false, nil
		}
	}
	off := int64(0)
	if pr.offsetOp != nil {
		var ok bool
		if off, ok = pr.resolveLimitOffset(s, pr.offsetOp, args, wireParams, wireCount); !ok || off < 0 {
			return dst, 0, false, nil
		}
	}
	lower, upper, lowerExclusive, empty, ok := pr.bindBounds(args, wireParams, wireCount)
	if !ok {
		return dst, 0, false, nil
	}
	if empty || lim == 0 {
		return dst, 0, true, nil
	}
	baseLen := len(dst)
	out := dst[:baseLen]
	var (
		skipped    int64
		emitted    int64
		flushedAny bool
		encFailed  bool
		ctxErr     error
		flushErr   error
	)
	err := sc.table.ScanColumnarRangeInto(lower, upper, lowerExclusive, pr.fetchCols, &pr.batch, nil, func(batch *columnbatch.Batch, startRow, endRow int) error {
		row := startRow
		if skipped < off {
			skip := min(int64(endRow-row), off-skipped)
			skipped += skip
			row += int(skip)
			if row >= endRow {
				return nil
			}
		}
		chunkEnd := endRow
		if lim >= 0 && int64(chunkEnd-row) > lim-emitted {
			chunkEnd = row + int(lim-emitted)
		}
		if chunkEnd-row >= 8 {
			if (row&63) != 0 && prefixBatchHasNulls(batch, pr.projPos) {
				alignEnd := min(chunkEnd, (row+63)&^63)
				for ; row < alignEnd; row++ {
					if emitted&1023 == 0 && emitted > 0 {
						if cErr := contextCheckpoint(ctx); cErr != nil {
							ctxErr = cErr
							return cErr
						}
					}
					rowStart := len(out)
					nextOut, okRow := appendColumnarBatchRowAtPGv3(out, batch, row, pr.projPos, colOIDs, formats)
					if !okRow {
						if !flushedAny {
							out = dst[:baseLen]
						} else {
							out = nextOut[:rowStart]
						}
						encFailed = true
						return errColumnarWireFailed
					}
					out = nextOut
					emitted++
					var stop bool
					var fErr error
					if out, _, _, stop, fErr = maybeFlushPGDirect(out, baseLen, int(emitted), anyFallible, &flushedAny, flush); stop {
						if fErr != nil {
							flushErr = fErr
							return fErr
						}
						encFailed = true
						return errColumnarWireFailed
					}
				}
				if lim >= 0 && emitted >= lim {
					return errPrefixLimitStop
				}
			}
			if chunkEnd-row >= 8 {
				var cErr, fErr error
				var used bool
				out, row, emitted, used, cErr, fErr = tryEncodePrefixBatchWireBinary(
					ctx, pr, batch, row, chunkEnd, colOIDs, formats, dst, out, baseLen, emitted, anyFallible, &flushedAny, flush,
				)
				if cErr != nil {
					ctxErr = cErr
					return cErr
				}
				if fErr != nil {
					flushErr = fErr
					return fErr
				}
				if used && lim >= 0 && emitted >= lim {
					return errPrefixLimitStop
				}
			}
		}
		for ; row < chunkEnd; row++ {
			if emitted&1023 == 0 && emitted > 0 {
				if cErr := contextCheckpoint(ctx); cErr != nil {
					ctxErr = cErr
					return cErr
				}
			}
			rowStart := len(out)
			nextOut, okRow := appendColumnarBatchRowAtPGv3(out, batch, row, pr.projPos, colOIDs, formats)
			if !okRow {
				if !flushedAny {
					out = dst[:baseLen]
				} else {
					out = nextOut[:rowStart]
				}
				encFailed = true
				return errColumnarWireFailed
			}
			out = nextOut
			emitted++
			var stop bool
			var fErr error
			if out, _, _, stop, fErr = maybeFlushPGDirect(out, baseLen, int(emitted), anyFallible, &flushedAny, flush); stop {
				if fErr != nil {
					flushErr = fErr
					return fErr
				}
				encFailed = true
				return errColumnarWireFailed
			}
			if lim >= 0 && emitted >= lim {
				return errPrefixLimitStop
			}
		}
		return nil
	})
	if errors.Is(err, errPrefixLimitStop) {
		return out, emitted, true, nil
	}
	if ctxErr != nil {
		return out[:0], emitted, true, ctxErr
	}
	if flushErr != nil {
		return out[:0], emitted, true, flushErr
	}
	if encFailed {
		if flushedAny {
			return out[:0], emitted, true, errColumnarWireFailed
		}
		return dst[:baseLen], 0, false, nil
	}
	if err != nil {
		if flushedAny {
			return out[:0], emitted, true, err
		}
		return dst[:baseLen], 0, false, nil
	}
	return out, emitted, true, nil
}

func prefixBatchHasNulls(batch *columnbatch.Batch, projPos []int) bool {
	for _, pos := range projPos {
		if batch.Cols[pos].HasNulls() {
			return true
		}
	}
	return false
}

func ensurePrefixStrViews(pr *durableColumnarPrefixPlan, width, colIdx, n int) []exprjit.StringView16 {
	if len(pr.strViews) < width {
		pr.strViews = make([][]exprjit.StringView16, width)
	}
	if cap(pr.strViews[colIdx]) < n {
		pr.strViews[colIdx] = make([]exprjit.StringView16, n)
	}
	return pr.strViews[colIdx][:n]
}

func ensurePrefixUUIDBufs(pr *durableColumnarPrefixPlan, width, colIdx, n int) ([]int64, []int64) {
	if len(pr.uuidHi) < width {
		pr.uuidHi = make([][]int64, width)
		pr.uuidLo = make([][]int64, width)
	}
	if cap(pr.uuidHi[colIdx]) < n {
		pr.uuidHi[colIdx] = make([]int64, n)
		pr.uuidLo[colIdx] = make([]int64, n)
	}
	return pr.uuidHi[colIdx][:n], pr.uuidLo[colIdx][:n]
}

func fillPrefixStrViews(dst []exprjit.StringView16, col *columnbatch.Column, row, chunkEnd int) bool {
	arenaLen := len(col.Arena)
	for k := range chunkEnd - row {
		r := row + k
		if col.IsNull(r) {
			dst[k] = exprjit.StringView16{}
			continue
		}
		off, ln := columnbatch.UnpackRef(col.Refs[r])
		if off < 0 || ln < 0 || off > arenaLen || ln > arenaLen-off || uint64(ln) > math.MaxUint32-4 {
			return false
		}
		if ln <= 12 {
			dst[k] = exprjit.MakeInlineStringView16(col.Arena[off : off+ln])
		} else {
			dst[k] = exprjit.StringView16{
				Len:    uint32(ln),
				Prefix: binary.BigEndian.Uint32(col.Arena[off : off+4]),
				Tail:   uint64(off),
			}
		}
	}
	return true
}

func ensurePrefixTSBufs(pr *durableColumnarPrefixPlan, width, colIdx, n int) []int64 {
	if len(pr.tsMicros) < width {
		pr.tsMicros = make([][]int64, width)
	}
	if cap(pr.tsMicros[colIdx]) < n {
		pr.tsMicros[colIdx] = make([]int64, n)
	}
	return pr.tsMicros[colIdx][:n]
}

func preparePrefixWireChunk(
	pr *durableColumnarPrefixPlan,
	batch *columnbatch.Batch,
	row, chunkEnd int,
	colOIDs []int32,
	formats []int16,
) (specs [exprjit.MaxCols]exprjit.WireColSpec, ok bool) {
	width := len(colOIDs)
	n := chunkEnd - row
	if width < 1 || width > exprjit.MaxCols || n < 8 {
		return specs, false
	}
	for i := range width {
		fmtCode := pgDirectFormatFor(formats, i)
		col := &batch.Cols[pr.projPos[i]]
		if col.HasNulls() && ((row&63) != 0 || (row>>6) >= len(col.Nulls)) {
			return specs, false
		}
		switch col.Type {
		case columnbatch.TypeInt64:
			if (fmtCode != 0 && fmtCode != 1) || len(col.I64) < chunkEnd {
				return specs, false
			}
			switch colOIDs[i] {
			case pgDirectOIDInt8:
				if fmtCode == 1 {
					specs[i] = exprjit.WireColSpec{Kind: exprjit.WireColInt64, ColIdx: i}
				} else {
					specs[i] = exprjit.WireColSpec{Kind: exprjit.WireColInt64Text, ColIdx: i}
				}
			case pgDirectOIDInt4:
				for r := row; r < chunkEnd; r++ {
					if !col.IsNull(r) && (col.I64[r] < math.MinInt32 || col.I64[r] > math.MaxInt32) {
						return specs, false
					}
				}
				if fmtCode == 1 {
					specs[i] = exprjit.WireColSpec{Kind: exprjit.WireColInt4, ColIdx: i}
				} else {
					specs[i] = exprjit.WireColSpec{Kind: exprjit.WireColInt64Text, ColIdx: i}
				}
			case pgDirectOIDInt2:
				for r := row; r < chunkEnd; r++ {
					if !col.IsNull(r) && (col.I64[r] < math.MinInt16 || col.I64[r] > math.MaxInt16) {
						return specs, false
					}
				}
				if fmtCode == 1 {
					specs[i] = exprjit.WireColSpec{Kind: exprjit.WireColInt2, ColIdx: i}
				} else {
					specs[i] = exprjit.WireColSpec{Kind: exprjit.WireColInt64Text, ColIdx: i}
				}
			default:
				return specs, false
			}
		case columnbatch.TypeFloat64:
			if fmtCode != 1 || colOIDs[i] != pgDirectOIDFloat8 || len(col.F64) < chunkEnd {
				return specs, false
			}
			specs[i] = exprjit.WireColSpec{Kind: exprjit.WireColFloat64, ColIdx: i}
		case columnbatch.TypeBool:
			if (fmtCode != 0 && fmtCode != 1) || colOIDs[i] != pgDirectOIDBool {
				return specs, false
			}
			if fmtCode == 1 {
				specs[i] = exprjit.WireColSpec{Kind: exprjit.WireColBool, ColIdx: i}
			} else {
				specs[i] = exprjit.WireColSpec{Kind: exprjit.WireColBoolText, ColIdx: i}
			}
		case columnbatch.TypeBytes:
			if len(col.Refs) < chunkEnd {
				return specs, false
			}
			switch colOIDs[i] {
			case pgDirectOIDText, pgDirectOIDVarchar, pgDirectOIDName:
				if fmtCode != 0 && fmtCode != 1 {
					return specs, false
				}
				if !fillPrefixStrViews(ensurePrefixStrViews(pr, width, i, n), col, row, chunkEnd) {
					return specs, false
				}
				specs[i] = exprjit.WireColSpec{Kind: exprjit.WireColStrView16, ColIdx: i}
			case pgDirectOIDDate:
				if fmtCode != 0 || !fillPrefixStrViews(ensurePrefixStrViews(pr, width, i, n), col, row, chunkEnd) {
					return specs, false
				}
				specs[i] = exprjit.WireColSpec{Kind: exprjit.WireColStrView16, ColIdx: i}
			case pgDirectOIDTimestamp, pgDirectOIDTimestamptz:
				if fmtCode != 1 {
					return specs, false
				}
				tKind := typedTimestamp
				if colOIDs[i] == pgDirectOIDTimestamptz {
					tKind = typedTimestampTZ
				}
				tsBuf := ensurePrefixTSBufs(pr, width, i, n)
				arenaLen := len(col.Arena)
				for k := range n {
					r := row + k
					if col.IsNull(r) {
						tsBuf[k] = 0
						continue
					}
					off, ln := columnbatch.UnpackRef(col.Refs[r])
					if off < 0 || ln < 0 || off > arenaLen || ln > arenaLen-off {
						return specs, false
					}
					v, tsOK := parseTemporalValue(tKind, byteview.String(col.Arena[off:off+ln]))
					if !tsOK || v < math.MinInt64+exprjit.PGEpochUnixMicros {
						return specs, false
					}
					tsBuf[k] = v
				}
				specs[i] = exprjit.WireColSpec{Kind: exprjit.WireColTimestamp64, ColIdx: i}
			case pgDirectOIDUUID:
				if fmtCode == 0 {
					if !fillPrefixStrViews(ensurePrefixStrViews(pr, width, i, n), col, row, chunkEnd) {
						return specs, false
					}
					specs[i] = exprjit.WireColSpec{Kind: exprjit.WireColStrView16, ColIdx: i}
				} else if fmtCode == 1 {
					his, los := ensurePrefixUUIDBufs(pr, width, i, n)
					arenaLen := len(col.Arena)
					for k := range n {
						r := row + k
						if col.IsNull(r) {
							his[k], los[k] = 0, 0
							continue
						}
						off, ln := columnbatch.UnpackRef(col.Refs[r])
						if off < 0 || ln < 0 || off > arenaLen || ln > arenaLen-off {
							return specs, false
						}
						hi, lo, uOK := parseCanonicalUUIDBiased(col.Arena[off : off+ln])
						if !uOK {
							return specs, false
						}
						his[k], los[k] = hi, lo
					}
					specs[i] = exprjit.WireColSpec{Kind: exprjit.WireColUUID16Biased, ColIdx: i}
				} else {
					return specs, false
				}
			default:
				return specs, false
			}
		default:
			return specs, false
		}
	}
	return specs, true
}

func prefixWireNeedBytes(
	batch *columnbatch.Batch,
	projPos []int,
	specs []exprjit.WireColSpec,
	strViews [][]exprjit.StringView16,
	baseRow, lo, hi int,
) (needBytes, maxRowBytes int, ok bool) {
	nRows := hi - lo
	if nRows <= 0 {
		return 0, 0, true
	}
	hasStrView := false
	staticMax := uint64(7)
	for _, sp := range specs {
		switch sp.Kind {
		case exprjit.WireColInt64, exprjit.WireColFloat64, exprjit.WireColTimestamp64:
			staticMax += 12
		case exprjit.WireColInt4:
			staticMax += 8
		case exprjit.WireColInt2:
			staticMax += 6
		case exprjit.WireColBool, exprjit.WireColBoolText:
			staticMax += 5
		case exprjit.WireColUUID16, exprjit.WireColUUID16Biased:
			staticMax += 20
		case exprjit.WireColInt64Text:
			staticMax += 24
		case exprjit.WireColStrView16:
			hasStrView = true
		}
	}
	if !hasStrView {
		if staticMax > uint64(pgDirectMaxDataRowBytes) || nRows > math.MaxInt/int(staticMax) {
			return 0, 0, false
		}
		return nRows * int(staticMax), int(staticMax), true
	}
	total := uint64(0)
	maxRow := uint64(0)
	for r := lo; r < hi; r++ {
		rowBytes := uint64(7)
		for i := range specs {
			col := &batch.Cols[projPos[i]]
			if col.IsNull(r) {
				rowBytes += 4
				continue
			}
			switch specs[i].Kind {
			case exprjit.WireColInt64, exprjit.WireColFloat64, exprjit.WireColTimestamp64:
				rowBytes += 12
			case exprjit.WireColInt4:
				rowBytes += 8
			case exprjit.WireColInt2:
				rowBytes += 6
			case exprjit.WireColBool, exprjit.WireColBoolText:
				rowBytes += 5
			case exprjit.WireColInt64Text:
				rowBytes += 24
			case exprjit.WireColUUID16, exprjit.WireColUUID16Biased:
				rowBytes += 20
			case exprjit.WireColStrView16:
				sLen := uint64(strViews[i][r-baseRow].Len)
				if sLen > math.MaxUint32-4 || rowBytes > uint64(math.MaxUint32)-(4+sLen) {
					return 0, 0, false
				}
				rowBytes += 4 + sLen
			}
		}
		if rowBytes > maxRow {
			maxRow = rowBytes
		}
		if rowBytes > uint64(math.MaxInt)-total {
			return 0, 0, false
		}
		total += rowBytes
	}
	return int(total), int(maxRow), true
}

func tryEncodePrefixBatchWireBinary(
	ctx context.Context,
	pr *durableColumnarPrefixPlan,
	batch *columnbatch.Batch,
	row, chunkEnd int,
	colOIDs []int32,
	formats []int16,
	dst, out []byte,
	baseLen int,
	emitted int64,
	anyFallible bool,
	flushedAny *bool,
	flush func([]byte) error,
) (nextOut []byte, nextRow int, nextEmitted int64, used bool, ctxErr error, flushErr error) {
	width := len(colOIDs)
	specs, ok := preparePrefixWireChunk(pr, batch, row, chunkEnd, colOIDs, formats)
	if !ok {
		return out, row, emitted, false, nil, nil
	}
	wb, err := query.SharedExprJIT().CompileWire(specs[:width])
	if err != nil || wb == nil {
		return out, row, emitted, false, nil, nil
	}
	fixedOnly := wb.Plan().FixedWidthOnly()
	rowBytes := int(wb.Plan().MaxRowBytes())
	totalNeedBytes := (chunkEnd - row) * rowBytes
	maxSingle := rowBytes
	if !fixedOnly {
		var okSz bool
		totalNeedBytes, maxSingle, okSz = prefixWireNeedBytes(batch, pr.projPos, specs[:width], pr.strViews, row, row, chunkEnd)
		if !okSz || maxSingle > pgDirectMaxDataRowBytes {
			return out, row, emitted, false, nil, nil
		}
	}
	if anyFallible && flush != nil && (len(out)-baseLen)+totalNeedBytes >= pgDirectFlushThreshold {
		return out, row, emitted, false, nil, nil
	}
	startRow := row
	for subRow := row; subRow < chunkEnd; {
		if emitted > 0 {
			if cErr := contextCheckpoint(ctx); cErr != nil {
				return out, subRow, emitted, subRow > startRow, cErr, nil
			}
		}
		maxSubRows := 256
		if fixedOnly {
			maxSubRows = 1024
			if flush != nil && !anyFallible {
				if len(out) >= pgDirectFlushThreshold {
					if fErr := flush(out); fErr != nil {
						return out, subRow, emitted, subRow > startRow, nil, fErr
					}
					*flushedAny = true
					out = dst[:0]
				}
				maxSubRows = min(maxSubRows, max(64, ((pgDirectFlushThreshold-len(out))/rowBytes)&^63))
			}
		}
		subEnd := min(chunkEnd, subRow+maxSubRows)
		subN := subEnd - subRow
		needBytes := subN * rowBytes
		if !fixedOnly {
			var okSub bool
			needBytes, _, okSub = prefixWireNeedBytes(batch, pr.projPos, specs[:width], pr.strViews, row, subRow, subEnd)
			if !okSub {
				return out, subRow, emitted, subRow > startRow, nil, nil
			}
			if flush != nil && !anyFallible && len(out) > 0 && len(out)+needBytes > pgDirectFlushThreshold {
				if fErr := flush(out); fErr != nil {
					return out, subRow, emitted, subRow > startRow, nil, fErr
				}
				*flushedAny = true
				out = dst[:0]
			}
		}
		cur := len(out)
		if cap(out)-cur < needBytes {
			out = slices.Grow(out, needBytes)
		}
		in := wireBinaryInputPool.Get()
		in.RowCount = subN
		in.Out = out[cur : cur+needBytes]
		for i := range width {
			col := &batch.Cols[pr.projPos[i]]
			switch specs[i].Kind {
			case exprjit.WireColFloat64:
				in.F64Cols[i] = col.F64[subRow:subEnd]
			case exprjit.WireColBool, exprjit.WireColBoolText:
				if len(pr.boolInts) < width {
					pr.boolInts = make([][]int64, width)
				}
				if cap(pr.boolInts[i]) < subN {
					pr.boolInts[i] = make([]int64, subN)
				}
				bBuf := pr.boolInts[i][:subN]
				for k := range subN {
					if col.Bool(subRow + k) {
						bBuf[k] = 1
					} else {
						bBuf[k] = 0
					}
				}
				in.Cols[i] = bBuf
			case exprjit.WireColTimestamp64:
				in.Cols[i] = pr.tsMicros[i][subRow-row : subEnd-row]
			case exprjit.WireColUUID16Biased:
				in.Cols[i] = pr.uuidHi[i][subRow-row : subEnd-row]
				in.UUIDLoCols[i] = pr.uuidLo[i][subRow-row : subEnd-row]
			case exprjit.WireColStrView16:
				in.StrCols[i] = pr.strViews[i][subRow-row : subEnd-row]
				in.StrArenas[i] = col.Arena
			default:
				in.Cols[i] = col.I64[subRow:subEnd]
			}
			if col.HasNulls() {
				in.ColNulls[i] = col.Nulls[subRow>>6:]
			}
		}
		written, emitErr := wb.Emit(in)
		wireBinaryInputPool.Put(in)
		if emitErr != nil {
			return out, subRow, emitted, subRow > startRow, nil, nil
		}
		out = out[:cur+written]
		emitted += int64(subN)
		subRow = subEnd
		if flush != nil && !anyFallible && len(out) >= pgDirectFlushThreshold {
			if fErr := flush(out); fErr != nil {
				return out, subRow, emitted, subRow > startRow, nil, fErr
			}
			*flushedAny = true
			out = dst[:0]
		}
	}
	return out, chunkEnd, emitted, true, nil, nil
}

func appendColumnarBatchRowAtPGv3(
	dst []byte,
	batch *columnbatch.Batch,
	row int,
	projPos []int,
	oids []int32,
	formats []int16,
) ([]byte, bool) {
	width := len(oids)
	if width <= 8 && len(formats) <= 1 {
		var fmtCode int16
		if len(formats) == 1 {
			fmtCode = formats[0]
		}
		start := len(dst)
		perCol := 24
		if fmtCode == 1 {
			perCol = 12
		}
		need := 7 + width*perCol
		if cap(dst)-start >= need {
			buf := dst[:start+need]
			buf[start] = 'D'
			binary.BigEndian.PutUint16(buf[start+5:start+7], uint16(width))
			pos := start + 7
			for i := range width {
				col := &batch.Cols[projPos[i]]
				if col.Type == columnbatch.TypeInt64 && oids[i] == pgDirectOIDInt8 && !col.IsNull(row) {
					if fmtCode == 0 {
						pos = writeDirectInt64TextAt(buf, pos, col.I64[row])
					} else {
						buf[pos], buf[pos+1], buf[pos+2], buf[pos+3] = 0, 0, 0, 8
						binary.BigEndian.PutUint64(buf[pos+4:pos+12], uint64(col.I64[row]))
						pos += 12
					}
					continue
				}
				out := buf[:pos]
				for j := i; j < width; j++ {
					var ok bool
					out, ok = appendColumnarBatchCellAtPGv3(out, &batch.Cols[projPos[j]], row, oids[j], fmtCode)
					if !ok {
						return dst, false
					}
				}
				if len(out)-start-1 > pgDirectMaxDataRowBytes {
					return dst, false
				}
				return pgv3enc.FinishDataRow(out, start), true
			}
			binary.BigEndian.PutUint32(buf[start+1:start+5], uint32(pos-start-1))
			return buf[:pos], true
		}
	}
	out, start := pgv3enc.BeginDataRow(dst, uint16(width))
	for i := range width {
		var ok bool
		out, ok = appendColumnarBatchCellAtPGv3(out, &batch.Cols[projPos[i]], row, oids[i], pgDirectFormatFor(formats, i))
		if !ok {
			return dst, false
		}
	}
	if len(out)-start-1 > pgDirectMaxDataRowBytes {
		return dst, false
	}
	return pgv3enc.FinishDataRow(out, start), true
}

func appendColumnarBatchCellAtPGv3(dst []byte, col *columnbatch.Column, row int, oid int32, fmtCode int16) ([]byte, bool) {
	if col.IsNull(row) {
		return pgv3enc.AppendNull(dst), true
	}
	switch col.Type {
	case columnbatch.TypeInt64:
		if oid == pgDirectOIDFloat8 {
			return appendPGDirectFloat64(dst, float64(col.I64[row]), oid, fmtCode)
		}
		return appendPGDirectInt64(dst, col.I64[row], oid, fmtCode)
	case columnbatch.TypeDecimal:
		return appendPGDirectDecimal(dst, col.I64[row], col.Scale, oid, fmtCode)
	case columnbatch.TypeFloat64:
		return appendPGDirectFloat64(dst, col.F64[row], oid, fmtCode)
	case columnbatch.TypeBool:
		return appendPGDirectBool(dst, col.Bool(row), oid, fmtCode)
	case columnbatch.TypeBytes:
		return appendPGDirectColumnarBytes(dst, col.Bytes(row), oid, fmtCode)
	case columnbatch.TypeDynamic:
		if col.DynamicKindAt(row) != columnbatch.DynJSON {
			return dst, false
		}
		return appendPGDirectJSONRaw(dst, col.DynamicBytes(row), oid, fmtCode)
	default:
		return dst, false
	}
}
