package driver

import (
	sqldriver "database/sql/driver"
	"math"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
	vibejsonsimd "github.com/thesyncim/vibejson/simd"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibemem/memlife"
)

const (
	compositePKMaxCols         = 8
	compositePKMaxUpdateAssign = 16
)

// matchCompositePKPointPredicate recognizes an exact AND-conjunction of
// equality predicates covering every column of primaryKeys in any order,
// returning the matched operands in primaryKeys declaration order with zero
// heap allocations.
func matchCompositePKPointPredicate(
	where *sqlast.Expr,
	primaryKeys []string,
) (ops [compositePKMaxCols]sqlast.Operand, arity int, ok bool) {
	n := len(primaryKeys)
	if where == nil || n <= 1 || n > compositePKMaxCols {
		return ops, 0, false
	}
	var seen [compositePKMaxCols]bool
	var matched int
	if !collectCompositePKPointTerms(where, primaryKeys, &ops, &seen, &matched) {
		return ops, 0, false
	}
	if matched != n {
		return ops, 0, false
	}
	return ops, n, true
}

func collectCompositePKPointTerms(
	expr *sqlast.Expr,
	primaryKeys []string,
	ops *[compositePKMaxCols]sqlast.Operand,
	seen *[compositePKMaxCols]bool,
	matched *int,
) bool {
	if expr == nil {
		return false
	}
	if expr.Kind == sqlast.ExprAnd {
		if expr.Negated || len(expr.Kids) == 0 {
			return false
		}
		for _, kid := range expr.Kids {
			if !collectCompositePKPointTerms(kid, primaryKeys, ops, seen, matched) {
				return false
			}
		}
		return true
	}
	if expr.Kind != sqlast.ExprCompare || expr.Op != sqlast.OpEq || expr.Negated ||
		expr.Subquery != nil || expr.Path == nil || expr.RightPath != nil ||
		expr.Agg != sqlast.AggNone {
		return false
	}
	var pbuf [128]byte
	ptr := byteview.String(expr.Path.AppendPointer(pbuf[:0]))
	idx := -1
	for i, pk := range primaryKeys {
		if pk == ptr {
			idx = i
			break
		}
	}
	if idx < 0 || seen[idx] {
		return false
	}
	seen[idx] = true
	ops[idx] = expr.Value
	*matched++
	return true
}

// bindTypedCompositePKKeyStack validates and canonicalizes composite PK WHERE
// operands against t's declared column types before encoding into dst. It
// returns bail=true when any column or operand requires the full SQL engine.
func bindTypedCompositePKKeyStack(
	dst []byte,
	t *table,
	ops *[compositePKMaxCols]sqlast.Operand,
	arity int,
	args []any,
	maxKeyBytes int,
) (key []byte, matchable, bail bool, err error) {
	if t == nil || t.meta == nil || len(t.meta.PrimaryKeys) != arity {
		return dst[:0], false, true, nil
	}
	out := dst[:0]
	for i := range arity {
		ptr := t.meta.PrimaryKeys[i]
		name, okName := unescapeTopLevelPointerKey(ptr)
		if !okName {
			return dst[:0], false, true, nil
		}
		kind := resolvePKColKind(t, ptr, name)
		rem := maxKeyBytes - len(out)
		if rem <= 0 {
			return dst[:0], false, false, nil
		}
		op := ops[i]
		if op.Kind == sqlast.OperandNull {
			return dst[:0], false, false, nil
		}
		switch kind {
		case pkKindUUID:
			var raw []byte
			switch op.Kind {
			case sqlast.OperandString:
				raw = byteview.Bytes(op.Text)
			case sqlast.OperandParam:
				if op.Ordinal < 0 || op.Ordinal >= len(args) {
					return dst[:0], false, true, nil
				}
				switch v := args[op.Ordinal].(type) {
				case nil:
					return dst[:0], false, false, nil
				case string:
					raw = byteview.Bytes(v)
				case *string:
					if v == nil {
						return dst[:0], false, false, nil
					}
					raw = byteview.Bytes(*v)
				case []byte:
					raw = v
				default:
					return dst[:0], false, true, nil
				}
			default:
				return dst[:0], false, true, nil
			}
			var ok bool
			out, ok = appendCanonicalUUIDTextOrderedKey(out, raw, rem)
			if !ok {
				return dst[:0], false, true, nil
			}
		case pkKindInt64, pkKindInt4, pkKindInt2:
			if op.Kind != sqlast.OperandNumber && op.Kind != sqlast.OperandParam {
				return dst[:0], false, true, nil
			}
			if op.Kind == sqlast.OperandNumber {
				if op.Text == "-0" {
					return dst[:0], false, true, nil
				}
				if kind != pkKindInt64 {
					v, perr := strconv.ParseInt(op.Text, 10, 64)
					if perr != nil || !pkIntBoundsOK(kind, v) {
						return dst[:0], false, true, nil
					}
				}
			} else if kind != pkKindInt64 && op.Ordinal >= 0 && op.Ordinal < len(args) {
				switch v := args[op.Ordinal].(type) {
				case nil:
				case int:
					if !pkIntBoundsOK(kind, int64(v)) {
						return dst[:0], false, true, nil
					}
				case int64:
					if !pkIntBoundsOK(kind, v) {
						return dst[:0], false, true, nil
					}
				case int32:
					if !pkIntBoundsOK(kind, int64(v)) {
						return dst[:0], false, true, nil
					}
				case int16:
					if !pkIntBoundsOK(kind, int64(v)) {
						return dst[:0], false, true, nil
					}
				case int8:
					if !pkIntBoundsOK(kind, int64(v)) {
						return dst[:0], false, true, nil
					}
				case *int64:
					if v != nil && !pkIntBoundsOK(kind, *v) {
						return dst[:0], false, true, nil
					}
				default:
					return dst[:0], false, true, nil
				}
			}
			var m, isNull bool
			out, m, isNull, err = appendPrimaryRangeOperand(out, op, args, rem)
			if err != nil {
				return dst[:0], false, false, err
			}
			if !m || isNull {
				return dst[:0], false, false, nil
			}
		case pkKindText:
			if op.Kind != sqlast.OperandString && op.Kind != sqlast.OperandParam {
				return dst[:0], false, true, nil
			}
			var m, isNull bool
			out, m, isNull, err = appendPrimaryRangeOperand(out, op, args, rem)
			if err != nil {
				return dst[:0], false, false, err
			}
			if !m || isNull {
				return dst[:0], false, false, nil
			}
		case pkKindBool:
			if op.Kind != sqlast.OperandBool && op.Kind != sqlast.OperandParam {
				return dst[:0], false, true, nil
			}
			var m, isNull bool
			out, m, isNull, err = appendPrimaryRangeOperand(out, op, args, rem)
			if err != nil {
				return dst[:0], false, false, err
			}
			if !m || isNull {
				return dst[:0], false, false, nil
			}
		default:
			return dst[:0], false, true, nil
		}
	}
	return out, true, false, nil
}

// bindCompositePKKeyStack encodes a composite primary key directly into dst
// (typically a stack array) in declaration order with zero heap allocations.
func bindCompositePKKeyStack(
	dst []byte,
	ops *[compositePKMaxCols]sqlast.Operand,
	arity int,
	args []any,
	maxKeyBytes int,
) (key []byte, matchable bool, err error) {
	out := dst[:0]
	for i := range arity {
		rem := maxKeyBytes - len(out)
		if rem <= 0 {
			return dst[:0], false, nil
		}
		var m, isNull bool
		out, m, isNull, err = appendPrimaryRangeOperand(out, ops[i], args, rem)
		if err != nil {
			return dst[:0], false, err
		}
		if !m || isNull {
			// NULL or oversized key component cannot match any stored row.
			return dst[:0], false, nil
		}
	}
	return out, true, nil
}

type singlePassJSONPatch struct {
	column   string
	value    []byte
	matched  bool
	shadowed bool
}

// skipFlatJSONValue advances past one RFC 8259 JSON value starting at doc[i].
func skipFlatJSONValue(doc []byte, i int) (int, bool) {
	i = skipWS(doc, i)
	if i >= len(doc) {
		return 0, false
	}
	switch doc[i] {
	case '"':
		i++
		for i < len(doc) {
			b := doc[i]
			if b == '\\' {
				i += 2
				continue
			}
			if b == '"' {
				return i + 1, true
			}
			i++
		}
		return 0, false
	case '{', '[':
		depth := 1
		i++
		inStr := false
		for i < len(doc) {
			b := doc[i]
			if inStr {
				if b == '\\' {
					i += 2
					continue
				}
				if b == '"' {
					inStr = false
				}
				i++
				continue
			}
			switch b {
			case '"':
				inStr = true
			case '{', '[':
				depth++
			case '}', ']':
				depth--
				if depth == 0 {
					return i + 1, true
				}
			}
			i++
		}
		return 0, false
	default:
		start := i
		for i < len(doc) {
			b := doc[i]
			if b == ',' || b == '}' || b == ']' || b == ' ' || b == '\t' || b == '\r' || b == '\n' {
				break
			}
			i++
		}
		return i, i > start
	}
}

// patchJSONObjectSinglePass applies top-level patches to a flat JSON object in
// a single linear byte scan without building a vibejson structural index or
// running a second pass. Contiguous untouched members are copied in bulk spans.
// Returns ok=false on escaped keys, duplicate patched keys, or malformed JSON
// so callers fall back cleanly to patchJSONObjectInto.
func patchJSONObjectSinglePass(
	dst []byte,
	doc []byte,
	patches []singlePassJSONPatch,
	maxDocumentBytes int,
) (out []byte, ok bool) {
	n := len(doc)
	i := skipWS(doc, 0)
	if i >= n || doc[i] != '{' {
		return dst, false
	}
	i++

	// Last-patch-wins deduplication without allocations.
	for p := range patches {
		patches[p].matched = false
		patches[p].shadowed = false
		for prev := range p {
			if !patches[prev].shadowed && patches[prev].column == patches[p].column {
				patches[prev].shadowed = true
			}
		}
	}

	out = dst[:0]
	out = append(out, '{')
	spanStart := i
	wroteAny := false

	for {
		i = skipWS(doc, i)
		if i >= n {
			return dst, false
		}
		if doc[i] == '}' {
			if spanStart < i {
				out = append(out, doc[spanStart:i]...)
			}
			i++
			break
		}
		if doc[i] != '"' {
			return dst, false
		}
		keyStart := i + 1
		keyEnd := keyStart
		for keyEnd < n {
			b := doc[keyEnd]
			if b == '\\' {
				// Escaped key name -> fall back to full parser.
				return dst, false
			}
			if b == '"' {
				break
			}
			keyEnd++
		}
		if keyEnd >= n {
			return dst, false
		}
		keyName := byteview.String(doc[keyStart:keyEnd])
		afterKey := skipWS(doc, keyEnd+1)
		if afterKey >= n || doc[afterKey] != ':' {
			return dst, false
		}
		valStart := skipWS(doc, afterKey+1)
		valEnd, vok := skipFlatJSONValue(doc, valStart)
		if !vok {
			return dst, false
		}
		wroteAny = true

		matchIdx := -1
		for p := range patches {
			if !patches[p].shadowed && patches[p].column == keyName {
				if patches[p].matched {
					// Duplicate key in doc -> fall back to last-occurrence-wins index patcher.
					return dst, false
				}
				patches[p].matched = true
				matchIdx = p
				break
			}
		}
		if matchIdx >= 0 {
			// Flush untouched prefix up to valStart, then emit new value.
			out = append(out, doc[spanStart:valStart]...)
			out = append(out, patches[matchIdx].value...)
			spanStart = valEnd
		}

		i = skipWS(doc, valEnd)
		if i >= n {
			return dst, false
		}
		if doc[i] == ',' {
			i++
			continue
		}
		if doc[i] == '}' {
			if spanStart < i {
				out = append(out, doc[spanStart:i]...)
			}
			i++
			break
		}
		return dst, false
	}

	// Ensure no trailing non-whitespace bytes.
	if skipWS(doc, i) != n {
		return dst, false
	}

	// Append any missing patched columns before closing '}'.
	for p := range patches {
		if patches[p].shadowed || patches[p].matched {
			continue
		}
		if wroteAny {
			out = append(out, ',')
		}
		out = appendJSONString(out, patches[p].column)
		out = append(out, ':')
		out = append(out, patches[p].value...)
		wroteAny = true
	}
	out = append(out, '}')
	if maxDocumentBytes > 0 && len(out) > maxDocumentBytes {
		return dst, false
	}
	return out, true
}

func (d *database) onDeleteKeysLocked(name string, t *table, keys []string) {
	t.conflicts.recordKeys(keys)
	d.hnswOnDeleteKeysLocked(name, t, keys)
	d.sidecarsOnDeleteKeysLocked(name, t, keys)
}

func (d *database) onDeleteSingleKeyLocked(name string, t *table, key []byte) {
	var ks [1]string
	ks[0] = byteview.String(key)
	d.hnswOnDeleteKeysLocked(name, t, ks[:])
	d.sidecarsOnDeleteKeysLocked(name, t, ks[:])
}

// tryExecCompositePKDeleteLocked executes a single-row composite-PK DELETE
// directly via stack-encoded key lookup without snapshots, range scans, or the
// full dml.Write/fileAccess pipeline.
func (c *conn) tryExecCompositePKDeleteLocked(
	statement *query.DMLStatement,
	args []any,
	t *table,
	limits durable.Options,
	returning *query.Statement,
) (sqldriver.Result, bool, error) {
	if returning != nil || statement.JoinFilter() != nil ||
		len(t.meta.PrimaryKeys) <= 1 || len(t.meta.PrimaryKeys) > compositePKMaxCols ||
		t.isColumnar() || t.collection == nil || c.activeRole != "" {
		return nil, false, nil
	}
	del := statement.Tree().Delete
	if del == nil || del.Filter == nil || del.Filter.Where == nil ||
		len(del.OrderBy) != 0 || del.Limit != nil {
		return nil, false, nil
	}
	name := statement.Table()
	d := c.db
	if t.meta.hasTriggerActions() ||
		d.hasReferencingForeignKeysLocked(name) ||
		(d.rangeIdx != nil && d.rangeIdx.hasExcludes(name)) ||
		c.clusterBinding(name) != nil {
		return nil, false, nil
	}
	ops, arity, ok := matchCompositePKPointPredicate(del.Filter.Where, t.meta.PrimaryKeys)
	if !ok {
		return nil, false, nil
	}
	var keyBuf [256]byte
	key, matchable, bail, err := bindTypedCompositePKKeyStack(keyBuf[:], t, &ops, arity, args, limits.MaxKeyBytes)
	if bail {
		return nil, false, nil
	}
	if err != nil {
		return nil, true, err
	}
	if !matchable {
		return affectedResult(0), true, nil
	}
	before := t.collection.LatestGeneration()
	deleted, err := t.collection.Delete(key)
	if err != nil {
		if collectionMutationPublished(t.collection, before, err) {
			t.conflicts.recordKeyBytes(key)
			d.onDeleteSingleKeyLocked(name, t, key)
		}
		return nil, true, err
	}
	if !deleted {
		return affectedResult(0), true, nil
	}
	if !t.conflicts.recordWriteNoActiveAtomic() {
		t.conflicts.recordKeyBytes(key)
	}
	d.onDeleteSingleKeyLocked(name, t, key)
	return affectedResult(1), true, nil
}

func encodeDirectBool(dst []byte, b bool, colKind simpleMultiColKind) ([]byte, int64, bool, bool) {
	if colKind != smColBool && colKind != smColUntyped {
		return dst, 0, false, false
	}
	return appendJSONBool(dst, b), 0, false, true
}

func encodeDirectNull(dst []byte, colReq bool) ([]byte, int64, bool, bool) {
	if colReq {
		return dst, 0, false, false
	}
	return append(dst, "null"...), 0, false, true
}

// encodeDirectUpdateScalar encodes one simple UPDATE assignment operand into
// dst without boxing into any. Returns ok=false for expressions, JSON coercion
// edge cases, or out-of-range values so the caller falls back cleanly.
func encodeDirectUpdateScalar(
	dst []byte,
	op sqlast.Operand,
	args []any,
	colKind simpleMultiColKind,
	colBits int,
	colLimit int,
	colReq bool,
) (out []byte, intVal int64, isInt bool, ok bool) {
	switch op.Kind {
	case sqlast.OperandNull:
		return encodeDirectNull(dst, colReq)
	case sqlast.OperandBool:
		return encodeDirectBool(dst, op.Bool, colKind)
	case sqlast.OperandNumber:
		if !validJSONNumber(op.Text) {
			return dst, 0, false, false
		}
		if op.Text == "-0" {
			if colKind == smColFloat {
				return append(dst, '0'), 0, false, true
			}
			return dst, 0, false, false
		}
		if v, err := strconv.ParseInt(op.Text, 10, 64); err == nil {
			return encodeDirectUpdateInt64(dst, v, colKind, colBits)
		}
		if colKind != smColFloat && colKind != smColUntyped {
			return dst, 0, false, false
		}
		fv, err := strconv.ParseFloat(op.Text, 64)
		if err != nil || math.IsNaN(fv) || math.IsInf(fv, 0) {
			return dst, 0, false, false
		}
		if colKind == smColFloat {
			out, ok = appendStoredFloat(dst, fv)
			return out, 0, false, ok
		}
		if fv == 0 {
			return append(dst, '0'), 0, false, true
		}
		return append(dst, op.Text...), 0, false, true
	case sqlast.OperandString:
		return encodeDirectUpdateText(dst, op.Text, colKind, colLimit, appendJSONString)
	case sqlast.OperandParam:
		if op.Ordinal < 0 || op.Ordinal >= len(args) {
			return dst, 0, false, false
		}
		switch v := args[op.Ordinal].(type) {
		case nil:
			return encodeDirectNull(dst, colReq)
		case bool:
			return encodeDirectBool(dst, v, colKind)
		case int:
			return encodeDirectUpdateInt64(dst, int64(v), colKind, colBits)
		case int8:
			return encodeDirectUpdateInt64(dst, int64(v), colKind, colBits)
		case int16:
			return encodeDirectUpdateInt64(dst, int64(v), colKind, colBits)
		case int32:
			return encodeDirectUpdateInt64(dst, int64(v), colKind, colBits)
		case int64:
			return encodeDirectUpdateInt64(dst, v, colKind, colBits)
		case float32:
			if colKind != smColFloat && colKind != smColUntyped {
				return dst, 0, false, false
			}
			if colKind == smColFloat {
				out, ok = appendStoredFloat(dst, float64(v))
				return out, 0, false, ok
			}
			if math.IsNaN(float64(v)) || math.IsInf(float64(v), 0) {
				return dst, 0, false, false
			}
			if v == 0 {
				v = 0
			}
			out, ok = vibejsonsimd.AppendFloat32(dst, v)
			return out, 0, false, ok
		case float64:
			if colKind != smColFloat && colKind != smColUntyped {
				return dst, 0, false, false
			}
			if colKind == smColFloat {
				out, ok = appendStoredFloat(dst, v)
				return out, 0, false, ok
			}
			if math.IsNaN(v) || math.IsInf(v, 0) {
				return dst, 0, false, false
			}
			if v == 0 {
				v = 0
			}
			out, ok = vibejsonsimd.AppendFloat64(dst, v)
			return out, 0, false, ok
		case string:
			return encodeDirectUpdateText(dst, v, colKind, colLimit, appendJSONString)
		case []byte:
			return encodeDirectUpdateText(dst, v, colKind, colLimit, appendJSONStringBytes)
		default:
			return dst, 0, false, false
		}
	default:
		return dst, 0, false, false
	}
}

func encodeDirectUpdateText[S string | []byte](
	dst []byte,
	v S,
	colKind simpleMultiColKind,
	colLimit int,
	appendEscaped func([]byte, S) []byte,
) (out []byte, intVal int64, isInt bool, ok bool) {
	if colKind != smColText && colKind != smColUntyped {
		return dst, 0, false, false
	}
	if colLimit < math.MaxInt {
		if len(v) > colLimit && utf8.RuneCountInString(string(v)) > colLimit {
			return dst, 0, false, false
		}
	}
	if !utf8.ValidString(string(v)) {
		return dst, 0, false, false
	}
	if plainInsertText(v) {
		dst = append(dst, '"')
		dst = append(dst, v...)
		dst = append(dst, '"')
		return dst, 0, false, true
	}
	return appendEscaped(dst, v), 0, false, true
}

func encodeDirectUpdateInt64(
	dst []byte,
	v int64,
	colKind simpleMultiColKind,
	colBits int,
) (out []byte, intVal int64, isInt bool, ok bool) {
	switch colKind {
	case smColInt:
		if spare := 64 - colBits; v<<spare>>spare != v {
			return dst, 0, false, false
		}
		return strconv.AppendInt(dst, v, 10), v, true, true
	case smColFloat:
		if !isPlainFloatInt(v) {
			return dst, 0, false, false
		}
		return strconv.AppendInt(dst, v, 10), 0, false, true
	case smColUntyped:
		return strconv.AppendInt(dst, v, 10), v, true, true
	default:
		return dst, 0, false, false
	}
}

// tryExecCompositePKUpdateLocked executes an eligible single-row composite-PK
// multi-column UPDATE directly using:
//   - stack-encoded composite PK lookup
//   - selective column-only index diffing (skips PGFTS when SET columns do not
//     intersect any indexed column path)
//   - single-pass flat JSON field patching without vibejson index construction
//     or full document re-encoding
func (c *conn) tryExecCompositePKUpdateLocked(
	statement *query.DMLStatement,
	args []any,
	t *table,
	limits durable.Options,
	returning *query.Statement,
) (sqldriver.Result, bool, error) {
	if returning != nil || statement.JoinFilter() != nil ||
		len(t.meta.PrimaryKeys) <= 1 || len(t.meta.PrimaryKeys) > compositePKMaxCols ||
		t.isColumnar() || t.collection == nil || t.meta.Schema == nil ||
		c.activeRole != "" || !t.meta.tableCaps().Has(TableCapNoGenerated) {
		return nil, false, nil
	}
	upd := statement.Tree().Update
	if upd == nil || upd.Filter == nil || upd.Filter.Where == nil ||
		len(upd.OrderBy) != 0 || upd.Limit != nil ||
		len(upd.Assignments) == 0 || len(upd.Assignments) > compositePKMaxUpdateAssign {
		return nil, false, nil
	}
	name := statement.Table()
	d := c.db
	if t.meta.hasTriggerActions() ||
		len(t.meta.Checks) != 0 || len(t.meta.ForeignKeys) != 0 ||
		d.hasReferencingForeignKeysLocked(name) ||
		(d.rangeIdx != nil && d.rangeIdx.hasExcludes(name)) ||
		d.stageHasNonRangePGFTSDerivedIndexesLocked(name) ||
		c.clusterBinding(name) != nil ||
		assignsKey(upd, t.meta) {
		return nil, false, nil
	}
	ops, arity, ok := matchCompositePKPointPredicate(upd.Filter.Where, t.meta.PrimaryKeys)
	if !ok {
		return nil, false, nil
	}

	// Validate assignments and encode scalar values into the connection's reusable scratch buffer.
	var patches [compositePKMaxUpdateAssign]singlePassJSONPatch
	vals := c.insertKeyRaw[:0]
	defer func() {
		c.insertKeyRaw = memlife.ReuseBytes(vals, maxRetainedFlatInsertBuf)
	}()
	var valStart [compositePKMaxUpdateAssign]int
	var valEnd [compositePKMaxUpdateAssign]int
	var singleIntVal int64
	var singleIntBits int
	var singleIntReq bool
	var singleIntCol string
	fields := t.meta.Schema.Fields
	pgftsEntries := d.pgftsIdx.tableEntries(name)
	pgftsDirty := false
	rangeDirty := false

	for ai := range upd.Assignments {
		a := &upd.Assignments[ai]
		if a.Expr != nil || a.Column == "" || strings.IndexByte(a.Column, '/') >= 0 || strings.IndexByte(a.Column, '"') >= 0 {
			return nil, false, nil
		}
		var f *schemaFieldMeta
		for fi := range fields {
			cand := &fields[fi]
			if len(cand.Path) >= 2 && cand.Path[0] == '/' && cand.Path[1:] == a.Column {
				f = cand
				break
			}
		}
		if f == nil || slices.Contains(t.meta.PrimaryKeys, f.Path) {
			return nil, false, nil
		}
		colName := f.Path[1:]
		if strings.IndexByte(colName, '/') >= 0 || strings.IndexByte(colName, '"') >= 0 {
			return nil, false, nil
		}
		colKind, colBits, colLimit, cok := classifySimpleMultiCol(f)
		if !cok {
			return nil, false, nil
		}
		valStart[ai] = len(vals)
		var iv int64
		var isInt, eok bool
		vals, iv, isInt, eok = encodeDirectUpdateScalar(vals, a.Value, args, colKind, colBits, colLimit, f.Required)
		if !eok {
			return nil, false, nil
		}
		valEnd[ai] = len(vals)
		patches[ai].column = colName
		if len(upd.Assignments) == 1 && isInt && colKind == smColInt {
			singleIntVal = iv
			singleIntBits = colBits
			singleIntReq = f.Required
			singleIntCol = colName
		}
		// Selective index diffing: only mark PGFTS dirty if a SET column matches
		// an indexed column path.
		if !pgftsDirty && pgftsEntries.len() != 0 {
			for i := range pgftsEntries.len() {
				e := pgftsEntries.at(i)
				p := e.meta.ColumnPath
				if len(p) == len(colName)+1 && p[0] == '/' && p[1:] == colName {
					pgftsDirty = true
					break
				}
			}
		}
		if !rangeDirty && d.rangeIdx != nil && d.rangeIdx.tableHasDirtyColumn(name, colName) {
			rangeDirty = true
		}
	}
	for ai := range upd.Assignments {
		patches[ai].value = vals[valStart[ai]:valEnd[ai]]
	}

	var keyBuf [256]byte
	key, matchable, bail, err := bindTypedCompositePKKeyStack(keyBuf[:], t, &ops, arity, args, limits.MaxKeyBytes)
	if bail {
		return nil, false, nil
	}
	if err != nil {
		return nil, true, err
	}
	if !matchable {
		return affectedResult(0), true, nil
	}

	// Single unindexed NOT NULL integer column update: zero doc fetch, zero re-encode.
	if len(upd.Assignments) == 1 && singleIntReq && singleIntBits > 0 && !pgftsDirty && !rangeDirty {
		indexed := false
		for i := range t.meta.Indexes {
			for _, fp := range t.meta.Indexes[i].Paths {
				if len(fp) == len(singleIntCol)+1 && fp[0] == '/' && fp[1:] == singleIntCol {
					indexed = true
					break
				}
			}
			if indexed {
				break
			}
		}
		if !indexed {
			var fieldKeyBuf [128]byte
			fk := appendQuotedField(fieldKeyBuf[:0], singleIntCol)
			h, updated, derr := t.collection.UpdateJSONIntFieldDirect(
				key, fk, durable.FieldDeltaSetInt64.Within(singleIntBits), singleIntVal,
			)
			if derr != nil {
				return nil, true, derr
			}
			if h {
				if updated {
					if !t.conflicts.recordWriteNoActiveAtomic() {
						t.conflicts.recordKeyBytes(key)
					}
					return affectedResult(1), true, nil
				}
				return affectedResult(0), true, nil
			}
		}
	}

	// Fetch existing row without opening a snapshot.
	oldDoc, found, err := t.collection.LatestAppendDocument(c.pointRaw[:0], key)
	if err != nil {
		return nil, true, err
	}
	c.pointRaw = oldDoc
	if !found {
		return affectedResult(0), true, nil
	}

	// Single-pass flat JSON field patcher without vibejson structural indexing.
	newDoc, pok := patchJSONObjectSinglePass(c.flatInsertBuf[:0], oldDoc, patches[:len(upd.Assignments)], limits.MaxDocumentBytes)
	if !pok {
		// Fall back to full pooled-index patcher for escaped/duplicate keys.
		var jp [compositePKMaxUpdateAssign]jsonObjectPatch
		for ai := range upd.Assignments {
			jp[ai] = jsonObjectPatch{column: patches[ai].column, value: patches[ai].value}
		}
		var perr error
		newDoc, perr = patchJSONObjectInto(c.flatInsertBuf[:0], oldDoc, jp[:len(upd.Assignments)], limits.MaxDocumentBytes)
		if perr != nil {
			return nil, true, perr
		}
	}
	c.flatInsertBuf = newDoc

	if len(newDoc) > limits.MaxDocumentBytes {
		return nil, true, durable.ErrDocumentTooLarge
	}
	before := t.collection.LatestGeneration()
	_, putErr := t.collection.Put(key, newDoc)
	if !collectionMutationPublished(t.collection, before, putErr) {
		return nil, true, mapDurableUniqueConstraintError(putErr)
	}
	if !t.conflicts.recordWriteNoActiveAtomic() {
		t.conflicts.recordKeyBytes(key)
	}
	if pgftsDirty || rangeDirty {
		var oneSeed [1]seedDocument
		oneSeed[0] = seedDocument{key: byteview.String(key), document: newDoc}
		if rangeDirty {
			d.rangeOnPutSeedsLocked(name, t, oneSeed[:])
		}
		if pgftsDirty {
			d.pgftsOnPutSeedsLocked(name, t, oneSeed[:])
		}
	}
	return affectedResult(1), true, mapDurableUniqueConstraintError(putErr)
}
