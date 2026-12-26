package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	dml "github.com/thesyncim/vibedb/internal/stmt"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
	vibejsonsimd "github.com/thesyncim/vibejson/simd"
	"github.com/thesyncim/vibejson/x/byteview"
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
	for i < len(doc) && (doc[i] == ' ' || doc[i] == '\t' || doc[i] == '\r' || doc[i] == '\n') {
		i++
	}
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
	i := 0
	for i < n && (doc[i] == ' ' || doc[i] == '\t' || doc[i] == '\r' || doc[i] == '\n') {
		i++
	}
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
		for i < n && (doc[i] == ' ' || doc[i] == '\t' || doc[i] == '\r' || doc[i] == '\n') {
			i++
		}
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
		afterKey := keyEnd + 1
		for afterKey < n && (doc[afterKey] == ' ' || doc[afterKey] == '\t' || doc[afterKey] == '\r' || doc[afterKey] == '\n') {
			afterKey++
		}
		if afterKey >= n || doc[afterKey] != ':' {
			return dst, false
		}
		valStart := afterKey + 1
		for valStart < n && (doc[valStart] == ' ' || doc[valStart] == '\t' || doc[valStart] == '\r' || doc[valStart] == '\n') {
			valStart++
		}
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

		i = valEnd
		for i < n && (doc[i] == ' ' || doc[i] == '\t' || doc[i] == '\r' || doc[i] == '\n') {
			i++
		}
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
	for i < n && (doc[i] == ' ' || doc[i] == '\t' || doc[i] == '\r' || doc[i] == '\n') {
		i++
	}
	if i != n {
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
	if hasTriggerActions(t.meta) ||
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
	key, matchable, err := bindCompositePKKeyStack(keyBuf[:], &ops, arity, args, limits.MaxKeyBytes)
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
			var ks [1]string
			ks[0] = byteview.String(key)
			d.hnswOnDeleteKeysLocked(name, t, ks[:])
			d.sidecarsOnDeleteKeysLocked(name, t, ks[:])
		}
		return nil, true, err
	}
	if !deleted {
		return affectedResult(0), true, nil
	}
	if !t.conflicts.recordWriteNoActiveAtomic() {
		t.conflicts.recordKeyBytes(key)
	}
	var ks [1]string
	ks[0] = byteview.String(key)
	d.hnswOnDeleteKeysLocked(name, t, ks[:])
	d.sidecarsOnDeleteKeysLocked(name, t, ks[:])
	return affectedResult(1), true, nil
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
		if colReq {
			return dst, 0, false, false
		}
		return append(dst, "null"...), 0, false, true
	case sqlast.OperandBool:
		if colKind != smColBool && colKind != smColUntyped {
			return dst, 0, false, false
		}
		if op.Bool {
			return append(dst, "true"...), 0, false, true
		}
		return append(dst, "false"...), 0, false, true
	case sqlast.OperandNumber:
		if !validJSONNumber(op.Text) {
			return dst, 0, false, false
		}
		if v, err := strconv.ParseInt(op.Text, 10, 64); err == nil {
			switch colKind {
			case smColInt:
				if spare := 64 - colBits; v<<spare>>spare != v {
					return dst, 0, false, false
				}
				return append(dst, op.Text...), v, true, true
			case smColFloat:
				if !isPlainFloatInt(v) {
					return dst, 0, false, false
				}
				return append(dst, op.Text...), 0, false, true
			case smColUntyped:
				return append(dst, op.Text...), v, true, true
			default:
				return dst, 0, false, false
			}
		}
		if colKind != smColFloat && colKind != smColUntyped {
			return dst, 0, false, false
		}
		fv, err := strconv.ParseFloat(op.Text, 64)
		if err != nil || math.IsNaN(fv) || math.IsInf(fv, 0) {
			return dst, 0, false, false
		}
		return append(dst, op.Text...), 0, false, true
	case sqlast.OperandString:
		if colKind != smColText && colKind != smColUntyped {
			return dst, 0, false, false
		}
		if colLimit < math.MaxInt {
			if len(op.Text) > colLimit && utf8.RuneCountInString(op.Text) > colLimit {
				return dst, 0, false, false
			}
		}
		if !utf8.ValidString(op.Text) {
			return dst, 0, false, false
		}
		if plainInsertText(op.Text) {
			dst = append(dst, '"')
			dst = append(dst, op.Text...)
			dst = append(dst, '"')
			return dst, 0, false, true
		}
		return appendJSONString(dst, op.Text), 0, false, true
	case sqlast.OperandParam:
		if op.Ordinal < 0 || op.Ordinal >= len(args) {
			return dst, 0, false, false
		}
		switch v := args[op.Ordinal].(type) {
		case nil:
			if colReq {
				return dst, 0, false, false
			}
			return append(dst, "null"...), 0, false, true
		case bool:
			if colKind != smColBool && colKind != smColUntyped {
				return dst, 0, false, false
			}
			if v {
				return append(dst, "true"...), 0, false, true
			}
			return append(dst, "false"...), 0, false, true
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
			out, ok = vibejsonsimd.AppendFloat32(dst, v)
			return out, 0, false, ok
		case float64:
			if colKind != smColFloat && colKind != smColUntyped {
				return dst, 0, false, false
			}
			out, ok = vibejsonsimd.AppendFloat64(dst, v)
			return out, 0, false, ok
		case string:
			if colKind != smColText && colKind != smColUntyped {
				return dst, 0, false, false
			}
			if colLimit < math.MaxInt {
				if len(v) > colLimit && utf8.RuneCountInString(v) > colLimit {
					return dst, 0, false, false
				}
			}
			if !utf8.ValidString(v) {
				return dst, 0, false, false
			}
			if plainInsertText(v) {
				dst = append(dst, '"')
				dst = append(dst, v...)
				dst = append(dst, '"')
				return dst, 0, false, true
			}
			return appendJSONString(dst, v), 0, false, true
		case []byte:
			if colKind != smColText && colKind != smColUntyped {
				return dst, 0, false, false
			}
			if colLimit < math.MaxInt {
				if len(v) > colLimit && utf8.RuneCount(v) > colLimit {
					return dst, 0, false, false
				}
			}
			if !utf8.Valid(v) {
				return dst, 0, false, false
			}
			if plainInsertText(v) {
				dst = append(dst, '"')
				dst = append(dst, v...)
				dst = append(dst, '"')
				return dst, 0, false, true
			}
			return appendJSONStringBytes(dst, v), 0, false, true
		default:
			return dst, 0, false, false
		}
	default:
		return dst, 0, false, false
	}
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
	if hasTriggerActions(t.meta) ||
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

	// Validate assignments and encode scalar values into a stack/scratch buffer.
	var patches [compositePKMaxUpdateAssign]singlePassJSONPatch
	var valBuf [512]byte
	vals := valBuf[:0]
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
			if len(cand.Path) >= 2 && cand.Path[0] == '/' &&
				(cand.Path[1:] == a.Column || eqFoldASCII(cand.Path[1:], a.Column)) {
				f = cand
				break
			}
		}
		if f == nil {
			return nil, false, nil
		}
		colName := f.Path[1:]
		if strings.IndexByte(colName, '/') >= 0 || strings.IndexByte(colName, '"') >= 0 {
			return nil, false, nil
		}
		colKind, colBits, colLimit := classifySimpleMultiCol(f.SQLType)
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
		if !pgftsDirty && len(pgftsEntries) != 0 {
			for _, e := range pgftsEntries {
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
	key, matchable, err := bindCompositePKKeyStack(keyBuf[:], &ops, arity, args, limits.MaxKeyBytes)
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
			fk := append(fieldKeyBuf[:0], '"')
			fk = append(fk, singleIntCol...)
			fk = append(fk, '"', ':')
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

// fileChange is what a connection keeps for UPDATE and DELETE of file tables
// outside a transaction.
type fileChange struct {
	work   changeWork
	access fileAccess
}

// changeRowsLocked runs an UPDATE or DELETE of a file table outside a
// transaction. The caller holds the database lock.
func (c *conn) changeRowsLocked(ctx context.Context, statement *query.DMLStatement, args []any, t *table, returning *query.Statement, returned *query.Cursor) (sqldriver.Result, error) {
	if returning != nil && returned == nil {
		return nil, errors.New("vibedb: internal RETURNING cursor is nil")
	}
	limits, err := tableMutationLimits(t)
	if err != nil {
		return nil, err
	}
	if statement.Kind() == query.DMLUpdate {
		if res, handled, derr := c.tryExecCompositePKUpdateLocked(statement, args, t, limits, returning); handled {
			return res, derr
		}
	} else {
		if res, handled, derr := c.tryExecCompositePKDeleteLocked(statement, args, t, limits, returning); handled {
			return res, derr
		}
	}
	if c.fileChange == nil {
		c.fileChange = new(fileChange)
	}
	name, w, access := statement.Table(), &c.fileChange.work, &c.fileChange.access
	*access = fileAccess{c: c, table: t, name: name, limits: limits, claims: access.claims, rows: c.insertSeeds[:0], removed: access.removed[:0], raw: access.raw}
	defer func() {
		c.insertSeeds, access.rows = access.rows, nil
		c.resetInsertSeeds()
		clear(access.removed)
		if 16*cap(access.removed) > maxRetainedAccessBytes {
			access.removed = nil
		}
		if cap(access.raw) > maxRetainedAccessBytes {
			access.raw = nil
		}
		access.c, access.table, access.keys = nil, nil, nil
		w.end()
	}()

	update := statement.Kind() == query.DMLUpdate
	var source dml.Source = &w.remove
	var rules dml.Rules
	if update {
		if err := c.beginUpdateRows(&w.rows, statement, args, t, t.schema, &c.insertTape, limits); err != nil {
			return nil, err
		}
		w.update.Table = &w.rows
		source, rules = &w.update, &w.update
	} else if err := c.routeDelete(statement, args); err != nil {
		return nil, err
	}
	keys, err := c.changedKeysLocked(ctx, statement, args, t, limits, w)
	if err != nil {
		return nil, err
	}

	incoming := c.db.hasReferencingForeignKeysLocked(name)
	foreign := incoming || update && len(t.meta.ForeignKeys) != 0
	if foreign || update && assignsKey(statement.Tree().Update, t.meta) {
		w.keys = changedForeignKeys{conn: c, table: name, foreign: foreign, incoming: incoming}
		w.after = append(w.after, &w.keys)
		access.keys = &w.keys
	}
	if returning != nil {
		w.returning = changedReturning{returningRows: returningRows{conn: c, statement: returning}}
		if len(w.joined.source.ends) != 0 {
			w.returning.joined = &w.joined
		}
		w.after = append(w.after, &w.returning)
	}
	rows := dml.Rows{Reader: access, Keys: keys, Whole: true}
	if update {
		w.update.Select(rows)
	} else {
		w.remove.Select(rows)
		w.remove.KeysOnly = len(w.after) == 0
	}
	n, err := w.write.Run(ctx, source, dml.Target{Whole: true, Txn: access, Writer: access, Rules: rules, After: w.after})
	if err == nil {
		err = access.Commit(ctx)
	}
	if err != nil {
		return nil, err
	}
	if returning != nil {
		*returned = w.returning.cursor
	}
	return affectedResult(n), nil
}

// assignsKey reports whether an UPDATE can store rows under other keys.
func assignsKey(update *sqlast.UpdateStmt, meta *tableMeta) bool {
	for i := range update.Assignments {
		column := update.Assignments[i].Column
		if len(meta.PrimaryKeys) == 0 && column == strings.TrimPrefix(meta.PrimaryKey, "/") {
			return true
		}
		for _, key := range meta.PrimaryKeys {
			if column == strings.TrimPrefix(key, "/") {
				return true
			}
		}
	}
	return false
}

// changedKeysLocked returns the keys of the rows an UPDATE or DELETE selects.
// The key an UPDATE names may have no row.
func (c *conn) changedKeysLocked(ctx context.Context, statement *query.DMLStatement, args []any, t *table, limits durable.Options, w *changeWork) ([]string, error) {
	tree := statement.Tree()
	var filter *sqlast.SelectStmt
	if tree.Update != nil {
		filter = tree.Update.Filter
	} else {
		filter = tree.Delete.Filter
	}
	if join := statement.JoinFilter(); join != nil {
		cursor, err := c.runJoinFilterLocked(ctx, filter, join, statement.JoinKey(), args, t)
		if err != nil {
			return nil, err
		}
		if tree.Update != nil {
			w.rows.joined = &w.joined
		}
		err = w.joined.read(ctx, &cursor, t, statement.JoinKey(), !join.RequiresCatalog(), tree.Update, limits.MaxKeyBytes, limits.MaxDocumentBytes)
		return w.joined.keys, err
	}
	if u := tree.Update; u != nil && filter != nil && u.Limit == nil && len(u.OrderBy) == 0 &&
		filter.Where != nil && filter.Where.Kind == sqlast.ExprCompare && !filter.Where.Negated &&
		isPrimaryPredicate(filter.Where, t.rowKeyPath()) {
		return c.bindPointPredicateKeys(filter.Where, args, limits.MaxKeyBytes)
	}
	if u := tree.Update; u != nil && filter != nil && u.Limit == nil && len(u.OrderBy) == 0 &&
		filter.Where != nil && len(t.meta.PrimaryKeys) > 1 && len(t.meta.PrimaryKeys) <= compositePKMaxCols {
		if ops, arity, ok := matchCompositePKPointPredicate(filter.Where, t.meta.PrimaryKeys); ok {
			var keyBuf [256]byte
			key, matchable, err := bindCompositePKKeyStack(keyBuf[:], &ops, arity, args, limits.MaxKeyBytes)
			if err != nil {
				return nil, err
			}
			clear(c.pointKeys)
			if !matchable {
				c.pointKeys = c.pointKeys[:0]
				return c.pointKeys, nil
			}
			c.pointKeys = append(c.pointKeys[:0], string(key))
			return c.pointKeys, nil
		}
	}
	return c.matchingKeysLocked(ctx, statement, args, t, limits, len(w.rows.document))
}

func (c *conn) matchingKeysLocked(
	ctx context.Context,
	statement *query.DMLStatement,
	args []any,
	t *table,
	limits durable.Options,
	valueBytes int,
) ([]string, error) {
	window, err := newMutationWindow(
		statement, args, t.meta.PrimaryKey, limits.MaxBatchDocuments)
	if err != nil {
		return nil, err
	}
	if window.limited && window.limit == 0 {
		c.matchKeys = c.matchKeys[:0]
		return c.matchKeys, nil
	}
	budget := mutationMatchBudget{
		table:        statement.Table(),
		maxDocuments: limits.MaxBatchDocuments,
		maxBytes:     limits.MaxBatchBytes,
		valueBytes:   valueBytes,
	}
	var where *sqlast.Expr
	switch statement.Tree().Kind {
	case sqlast.KindUpdate:
		if statement.Tree().Update.Filter != nil {
			where = statement.Tree().Update.Filter.Where
		}
	case sqlast.KindDelete:
		if statement.Tree().Delete.Filter != nil {
			where = statement.Tree().Delete.Filter.Where
		}
	}
	keys, point, err := primaryPredicateKeys(
		where, t.rowKeyPath(), args, c.pointKeys,
		limits.MaxKeyBytes)
	c.pointKeys = keys
	if !point && err == nil && where != nil && len(t.meta.PrimaryKeys) > 1 && len(t.meta.PrimaryKeys) <= compositePKMaxCols {
		if ops, arity, ok := matchCompositePKPointPredicate(where, t.meta.PrimaryKeys); ok {
			var keyBuf [256]byte
			var key []byte
			var matchable bool
			key, matchable, err = bindCompositePKKeyStack(keyBuf[:], &ops, arity, args, limits.MaxKeyBytes)
			if err == nil {
				clear(c.pointKeys)
				if !matchable {
					c.pointKeys = c.pointKeys[:0]
				} else {
					c.pointKeys = append(c.pointKeys[:0], string(key))
				}
				keys = c.pointKeys
				point = true
			}
		}
	}
	if point || err != nil {
		if err != nil {
			return nil, err
		}
		if t.collection == nil {
			clear(keys)
			c.pointKeys = keys[:0]
			return c.pointKeys, nil
		}
		present := keys[:0]
		selector := newMutationKeySelector(window, limits.MaxBatchDocuments)
		selector.keys = c.matchKeys[:0]
		cancellable := ctx.Done() != nil
		for _, key := range keys {
			if cancellable {
				if err := contextCheckpoint(ctx); err != nil {
					return nil, err
				}
			}
			var found bool
			if t.isColumnar() {
				found, err = hasColumnarKeyInTable(t.collection, byteview.Bytes(key))
			} else {
				found, err = t.collection.LatestContainsKey(byteview.Bytes(key))
			}
			if err != nil {
				return nil, err
			}
			if found {
				if window.limited {
					selector.add(key)
				} else {
					if err := budget.admit(len(key)); err != nil {
						return nil, err
					}
					present = append(present, key)
				}
			}
		}
		clear(keys[len(present):])
		c.pointKeys = present
		if !window.limited {
			sortMutationKeys(present)
			return present, nil
		}
		if err := admitMutationSelection(&budget, selector.keys); err != nil {
			return nil, err
		}
		c.matchKeys = selector.keys
		return c.matchKeys, nil
	}

	clear(c.matchKeys)
	keys = c.matchKeys[:0]
	selector := newMutationKeySelector(window, limits.MaxBatchDocuments)
	selector.keys = keys
	filter, err := statement.Filter(&c.exec, args, func(key, _ []byte) error {
		if window.limited {
			selector.add(string(key))
			return nil
		}
		if err := budget.admit(len(key)); err != nil {
			return err
		}
		keys = append(keys, string(key))
		return nil
	})
	if err != nil {
		return nil, err
	}
	if t.collection == nil {
		if err := filter.Done(); err != nil {
			return nil, err
		}
		if window.limited {
			if err := admitMutationSelection(&budget, selector.keys); err != nil {
				return nil, err
			}
			c.matchKeys = selector.keys
			return c.matchKeys, nil
		}
		c.matchKeys = keys
		return keys, nil
	}
	snapshot := t.collection.SnapshotLatestInto
	if statement.UsesFullText() {
		snapshot = t.collection.SnapshotInto // the text index covers folded leaves
	}
	if err := snapshot(&c.insertSnapshot); err != nil {
		return nil, err
	}
	defer c.insertSnapshot.Close()
	if err := c.rangeMutationRows(t, &c.insertSnapshot, where, args, limits.MaxKeyBytes, filter, filter.Add); err != nil {
		return nil, err
	}
	_ = c.insertSnapshot.Close()
	if err := filter.Done(); err != nil {
		return nil, err
	}
	if window.limited {
		if err := admitMutationSelection(&budget, selector.keys); err != nil {
			return nil, err
		}
		c.matchKeys = selector.keys
		return c.matchKeys, nil
	}
	sortMutationKeys(keys)
	c.matchKeys = keys
	return keys, nil
}

// sortMutationKeys puts the rows of an UPDATE or DELETE in primary-key order,
// in which every engine changes them.
func sortMutationKeys(keys []string) {
	if !slices.IsSorted(keys) {
		slices.Sort(keys)
	}
}

func admitMutationSelection(
	budget *mutationMatchBudget,
	keys []string,
) error {
	for _, key := range keys {
		if err := budget.admit(len(key)); err != nil {
			return err
		}
	}
	return nil
}

// mutationMatchBudget bounds the result of a filtered UPDATE or DELETE while
// the table is still being scanned. The durable batch has the same limits, but
// discovering them only after retaining every matching key would let a
// statement that must fail grow memory with table cardinality.
type mutationMatchBudget struct {
	table        string
	documents    int
	maxDocuments int
	bytes        int
	maxBytes     int
	valueBytes   int
}

func (b *mutationMatchBudget) admit(keyBytes int) error {
	if b.documents >= b.maxDocuments {
		return fmt.Errorf(
			"vibedb: statement matches more than %d documents in table %q: %w",
			b.maxDocuments, b.table, durable.ErrBatchTooLarge,
		)
	}
	if keyBytes > b.maxBytes-b.bytes ||
		b.valueBytes > b.maxBytes-b.bytes-keyBytes {
		return fmt.Errorf(
			"vibedb: statement exceeds the %d-byte mutation batch limit for table %q: %w",
			b.maxBytes, b.table, durable.ErrBatchTooLarge,
		)
	}
	b.documents++
	b.bytes += keyBytes + b.valueBytes
	return nil
}
