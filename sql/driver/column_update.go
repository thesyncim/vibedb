package driver

import (
	"bytes"
	"errors"
	"fmt"
	"strconv"
	"unicode/utf8"

	ext "github.com/thesyncim/vibedb-ext"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/bytemap"
)

// ApplyColumnAssignments materializes a declared-column UPDATE over one
// canonical document. It is used under the local writer lock and by the RF3
// coordinator before emitting a digest-guarded replacement. Existing values
// remain raw JSON bytes; only assigned scalars are encoded.
func ApplyColumnAssignments(document []byte, assignments []sqlast.UpdateAssignment, args []any, maxBytes int) ([]byte, error) {
	return applyColumnAssignments(document, nil, assignments, args, nil, maxBytes, nil, ExprEnv{})
}

// ApplyColumnAssignmentsWithDefaults materializes a declared-column UPDATE over
// one canonical document, evaluating any `col = DEFAULT` assignments against
// constraints (and optional env for SERIAL/IDENTITY columns) before
// falling back to JSON null when a column has no declared DEFAULT.
func ApplyColumnAssignmentsWithDefaults(
	document []byte,
	assignments []sqlast.UpdateAssignment,
	args []any,
	maxBytes int,
	constraints *ClusterTableConstraints,
	env ExprEnv,
) ([]byte, error) {
	var meta *tableMeta
	if constraints != nil {
		meta = constraints.meta
	}
	return applyColumnAssignments(document, nil, assignments, args, nil, maxBytes, meta, env)
}

// applyColumnAssignmentsWithExpressions materializes an ordinary declared-
// column UPDATE using the one-row computed-assignment projection returned by
// query.DMLStatement.EvaluateUpdateExpressions. Direct operands and computed
// cells are collected before the document is patched, so every right-hand side
// observes the same pre-update row.
func applyColumnAssignmentsWithExpressions(
	document []byte,
	assignments []sqlast.UpdateAssignment,
	args []any,
	evaluated *query.Cursor,
	maxBytes int,
	meta *tableMeta,
	env ExprEnv,
) ([]byte, error) {
	return applyColumnAssignments(
		document, nil, assignments, args, evaluated, maxBytes, meta, env,
	)
}

func materializeColumnAssignmentsWithMeta(
	statement *query.DMLStatement,
	exec *query.Exec,
	document []byte,
	assignments []sqlast.UpdateAssignment,
	args []any,
	maxBytes int,
	meta *tableMeta,
	env ExprEnv,
) ([]byte, error) {
	if statement == nil || !statement.HasUpdateExpressions() {
		return applyColumnAssignments(document, nil, assignments, args, nil, maxBytes, meta, env)
	}
	cursor, err := statement.EvaluateUpdateExpressions(
		exec, document, args, maxBytes,
	)
	if err != nil {
		return nil, err
	}
	return applyColumnAssignmentsWithExpressions(
		document, assignments, args, &cursor, maxBytes, meta, env,
	)
}

// MaterializePreparedUpdateAssignments evaluates and applies one prepared
// UPDATE assignment list over document. Every computed right-hand side sees
// the same pre-update document, and direct assignments are patched only after
// all computed values have been collected. statement and exec are mutable,
// single-consumer query state owned by the caller; document and args are
// borrowed only for this call, while the returned document is owned.
//
// This is the pre-storage materialization boundary. It intentionally does not
// validate a table schema, routing key, or canonical storage representation;
// distributed coordinators must perform those checks before retaining or
// publishing the returned bytes.
func MaterializePreparedUpdateAssignments(
	statement *query.DMLStatement,
	exec *query.Exec,
	document []byte,
	args []any,
	maxBytes int,
) ([]byte, error) {
	return MaterializePreparedUpdateAssignmentsWithDefaults(statement, exec, document, args, maxBytes, nil, ExprEnv{})
}

// MaterializePreparedUpdateAssignmentsWithDefaults behaves like
// MaterializePreparedUpdateAssignments while also evaluating any `col = DEFAULT`
// assignments against constraints (and optional env).
func MaterializePreparedUpdateAssignmentsWithDefaults(
	statement *query.DMLStatement,
	exec *query.Exec,
	document []byte,
	args []any,
	maxBytes int,
	constraints *ClusterTableConstraints,
	env ExprEnv,
) ([]byte, error) {
	if statement == nil || statement.Tree() == nil ||
		statement.Tree().Kind != sqlast.KindUpdate ||
		statement.Tree().Update == nil {
		return nil, errors.New("vibedb: prepared UPDATE assignments require an UPDATE statement")
	}
	var meta *tableMeta
	if constraints != nil {
		meta = constraints.meta
	}
	return materializeColumnAssignmentsWithMeta(
		statement, exec, document,
		statement.Tree().Update.Assignments, args, maxBytes, meta, env,
	)
}

// materializeConflictUpdate applies the shared conflict selector before any
// assignment. The false/unknown branch returns the original row and matched=false;
// callers still own publication, key/ownership fences, affected rows and RETURNING.
func materializeConflictUpdate(
	statement *query.DMLStatement,
	exec *query.Exec,
	document, excluded []byte,
	args []any,
	maxBytes int,
) ([]byte, bool, error) {
	return materializeConflictUpdateWithMeta(statement, exec, document, excluded, args, maxBytes, nil, ExprEnv{})
}

func materializeConflictUpdateWithMeta(
	statement *query.DMLStatement,
	exec *query.Exec,
	document, excluded []byte,
	args []any,
	maxBytes int,
	meta *tableMeta,
	env ExprEnv,
) ([]byte, bool, error) {
	if statement == nil || statement.Tree().Insert == nil || statement.Tree().Insert.OnConflictUpdate == nil {
		return nil, false, errors.New("vibedb: expected a prepared conflict action")
	}
	action := statement.Tree().Insert.OnConflictUpdate
	var evaluated *query.Cursor
	if statement.HasConflictUpdateExpressions() {
		cursor, err := statement.EvaluateConflictUpdateExpressions(exec, document, excluded, args, maxBytes)
		if err != nil {
			return nil, false, err
		}
		if exec.Result.RowCount == 0 {
			return document, false, nil
		}
		if statement.ConflictUpdateExpressionCount() != 0 {
			evaluated = &cursor
		}
	}
	if action.WholeDocument() {
		return excluded, true, nil
	}
	value, err := applyColumnAssignments(document, excluded, action.Assignments, args, evaluated, maxBytes, meta, env)
	return value, true, err
}

// resolveConflictUpdateDocumentWith is conflictUpdateRow for a streamed
// INSERT ... SELECT, whose source cursor lives in c.exec: it runs on the
// caller's executor, refuses a row that changes its key, and returns a copy.
func (c *conn) resolveConflictUpdateDocumentWith(
	exec *query.Exec,
	statement *query.DMLStatement,
	tableName string,
	existingKey string,
	existingDoc []byte,
	candidateDoc []byte,
	args []any,
	schema *store.Schema,
	meta *tableMeta,
	limits durable.Options,
	tape *[]vibejson.IndexEntry,
	extractKey func(doc []byte) (string, error),
	rowActions bool,
) ([]byte, bool, error) {
	finalDoc, matched, err := c.conflictUpdateRow(
		exec, statement, tableName, existingDoc, candidateDoc, args, schema, meta, limits.MaxDocumentBytes, tape, c.exprEnv(), rowActions,
	)
	if err != nil || !matched {
		return nil, false, err
	}
	if extractKey != nil {
		finalKey, keyErr := extractKey(finalDoc)
		if keyErr != nil {
			return nil, false, keyErr
		}
		if finalKey != existingKey {
			return nil, false, fmt.Errorf(
				"%w: conflict replacement key %q does not match existing key %q",
				ErrUpdatePrimaryKey, finalKey, existingKey,
			)
		}
	}
	return bytes.Clone(finalDoc), true, nil
}

// conflictUpdateRow evaluates DO UPDATE's WHERE and SET and applies the
// table's rules to the result, which it lends until the executor runs again.
func (c *conn) conflictUpdateRow(
	exec *query.Exec,
	statement *query.DMLStatement,
	tableName string,
	existingDoc, candidateDoc []byte,
	args []any,
	schema *store.Schema,
	meta *tableMeta,
	maxBytes int,
	tape *[]vibejson.IndexEntry,
	env ExprEnv,
	rowActions bool,
) ([]byte, bool, error) {
	finalDoc, matched, err := materializeConflictUpdateWithMeta(
		statement, exec, existingDoc, candidateDoc, args, maxBytes, meta, env,
	)
	if err != nil || !matched {
		return nil, false, err
	}
	if rowActions {
		// BEFORE UPDATE sees the existing row as OLD and the conflict
		// action's result as NEW; generated columns follow its rewrite.
		finalDoc, err = rewriteTriggerImagesInto(nil, meta, finalDoc, existingDoc, sqlast.TriggerUpdate, maxBytes)
		if err != nil {
			return nil, false, err
		}
	}
	if meta != nil {
		var extensions *ext.Manager
		var wasmFuncs *wasmFuncRegistry
		if c.db != nil {
			extensions = c.db.extensions
			wasmFuncs = c.db.wasmFuncs
		}
		finalDoc, err = applyGeneratedColumnsWithRuntime(
			finalDoc, meta, maxBytes, false,
			extensions, wasmFuncs,
		)
		if err != nil {
			return nil, false, err
		}
	}
	if err := validateDocument(schema, finalDoc, maxBytes, tape); err != nil {
		return nil, false, err
	}
	if rowActions {
		if err := meta.validateAfterBeforeRow(finalDoc, c.sqlClock()); err != nil {
			return nil, false, err
		}
	} else if meta != nil {
		// A table with row actions reaches here only from a statement that
		// runs them; any other caller is refused rather than skip them.
		if err := meta.validateCheckConstraints(finalDoc, c.sqlClock()); err != nil {
			return nil, false, err
		}
	}
	if err := c.checkUpsertShardKeyImmutable(tableName, existingDoc, finalDoc); err != nil {
		return nil, false, err
	}
	return finalDoc, true, nil
}

func (meta *tableMeta) lookupJSONContainerColumn(colName string) (allowed bool, declared bool) {
	if meta == nil || meta.Schema == nil || colName == "" {
		return false, false
	}
	var ptrBuf [64]byte
	ptr := appendUpdateColumnPointer(ptrBuf[:0], colName)
	ptrStr := byteview.String(ptr)
	for i := range meta.Schema.Fields {
		f := &meta.Schema.Fields[i]
		if f.Path == ptrStr {
			if eqFoldASCII(f.SQLType, "JSON") || eqFoldASCII(f.SQLType, "JSONB") {
				return true, true
			}
			return f.Types&(uint16(store.SchemaObject)|uint16(store.SchemaArray)) != 0, true
		}
	}
	return false, false
}

// ApplyColumnAssignmentsWithExcluded materializes the conflict branch of an
// INSERT ... ON CONFLICT DO UPDATE. Ordinary operands are bound exactly as they
// are for UPDATE; OperandExcluded copies the effective top-level value from
// the candidate INSERT document. Missing candidate fields become JSON null,
// matching this dialect's existing missing/NULL scalar model.
func ApplyColumnAssignmentsWithExcluded(
	document []byte,
	excluded []byte,
	assignments []sqlast.UpdateAssignment,
	args []any,
	maxBytes int,
) ([]byte, error) {
	return applyColumnAssignments(document, excluded, assignments, args, nil, maxBytes, nil, ExprEnv{})
}

func applyColumnAssignments(
	document []byte,
	excluded []byte,
	assignments []sqlast.UpdateAssignment,
	args []any,
	evaluated *query.Cursor,
	maxBytes int,
	meta *tableMeta,
	env ExprEnv,
) ([]byte, error) {
	return (*columnUpdateScratch)(nil).applyAssignments(document, excluded, assignments, args, evaluated, maxBytes, meta, env)
}

type materializedAssignment struct {
	key        []byte
	value      []byte
	lastMember int
}

const inlineAssignLimit = 8

// A non-nil scratch borrows the result until the next point update.
func (scratch *columnUpdateScratch) applyAssignments(
	document []byte,
	excluded []byte,
	assignments []sqlast.UpdateAssignment,
	args []any,
	evaluated *query.Cursor,
	maxBytes int,
	meta *tableMeta,
	env ExprEnv,
) ([]byte, error) {
	if len(assignments) == 0 {
		return nil, errors.New("vibedb: column UPDATE has no assignments")
	}
	var local [4]materializedAssignment
	var materialized []materializedAssignment
	if len(assignments) <= len(local) {
		materialized = local[:len(assignments)]
	} else {
		materialized = make([]materializedAssignment, len(assignments))
	}
	var byColumn bytemap.Table[uint32]
	if len(assignments) > inlineAssignLimit {
		byColumn.Reserve(len(assignments))
	}
	hasExcluded, err := scratch.materializeAssignmentsInto(materialized, &byColumn, excluded, assignments, args, evaluated, maxBytes, meta, env)
	if err != nil {
		return nil, err
	}
	if hasExcluded {
		if err := applyExcludedAssignmentValues(excluded, assignments, materialized, meta); err != nil {
			return nil, err
		}
	}

	var root vibejson.Node
	if scratch != nil {
		if err := validateDocument(nil, document, maxBytes, &scratch.tape); err != nil {
			return nil, err
		}
		root = (vibejson.Index{Src: document, Entries: scratch.tape}).Root()
	} else {
		parsed, err := vibejson.ParseOptions(document, vibejson.Options{ZeroCopy: true})
		if err != nil {
			return nil, fmt.Errorf("vibedb: column UPDATE requires an object document: %w", err)
		}
		root = parsed.Node()
	}
	return scratch.rewriteObjectWithAssignments(root, assignments, materialized, &byColumn, maxBytes)
}

func (scratch *columnUpdateScratch) materializeAssignmentsInto(
	materialized []materializedAssignment,
	byColumn *bytemap.Table[uint32],
	excluded []byte,
	assignments []sqlast.UpdateAssignment,
	args []any,
	evaluated *query.Cursor,
	maxBytes int,
	meta *tableMeta,
	env ExprEnv,
) (bool, error) {
	hasExcluded := false
	expressions := 0
	for i := range assignments {
		switch {
		case assignments[i].Expr != nil &&
			assignments[i].Value.Kind != sqlast.OperandExpression:
			return false, fmt.Errorf(
				"vibedb: UPDATE assignment %q carries an expression without its expression marker",
				assignments[i].Column,
			)
		case assignments[i].Expr == nil &&
			assignments[i].Value.Kind == sqlast.OperandExpression:
			return false, fmt.Errorf(
				"vibedb: UPDATE assignment %q requires a computed expression",
				assignments[i].Column,
			)
		case assignments[i].Expr != nil:
			expressions++
		}
	}
	if expressions != 0 {
		if evaluated == nil {
			return false, fmt.Errorf(
				"vibedb: UPDATE has %d computed assignment(s) but no evaluated row",
				expressions,
			)
		}
		if !evaluated.Next() {
			return false, fmt.Errorf(
				"vibedb: UPDATE computed assignment projection returned no row: %w",
				query.ErrScalarResultShape,
			)
		}
	} else if evaluated != nil {
		return false, errors.New(
			"vibedb: direct UPDATE assignments were given an expression result",
		)
	}
	expression := 0
	for i := range assignments {
		var value []byte
		if assignments[i].Expr != nil {
			cell := evaluated.Cell(expression)
			expression++
			value = cell.JSON()
			if cell.Kind() == query.TypeNumber {
				buf := scratch.scalarBuf(i, len(assignments))
				if integer, ok := canonicalComputedIntegerInto(buf, value, maxBytes); ok {
					value = integer
				}
			}
			kind := (vibejson.RawValue{Src: value}).Kind()
			if kind == jsondoc.Object || kind == jsondoc.Array {
				allowed, declared := meta.lookupJSONContainerColumn(assignments[i].Column)
				if !declared {
					allowed = assignments[i].Expr.Kind == sqlast.ScalarFunc ||
						assignments[i].Expr.Kind == sqlast.ScalarCast
				}
				if !allowed {
					return false, &query.ScalarTypeError{
						Pos:       assignments[i].Expr.Pos,
						Operation: "UPDATE SET",
						Left:      cell.Kind(),
						Right:     query.TypeAny,
					}
				}
			}
		} else if assignments[i].Value.Kind == sqlast.OperandExcluded {
			if excluded == nil {
				return false, errors.New("vibedb: EXCLUDED is only available to ON CONFLICT DO UPDATE")
			}
			value = []byte("null")
			hasExcluded = true
		} else if assignments[i].Value.Kind == sqlast.OperandDefault {
			var err error
			value, err = meta.resolveUpdateAssignmentDefault(assignments[i].Column, maxBytes, env)
			if err != nil {
				return false, err
			}
		} else {
			var err error
			buf := scratch.scalarBuf(i, len(assignments))
			value, err = encodeAssignmentScalarInto(buf, assignments[i].Value, args, meta, assignments[i].Column)
			if err != nil {
				return false, err
			}
		}
		materialized[i] = materializedAssignment{value: value, lastMember: -1}
		if len(assignments) > inlineAssignLimit {
			byColumn.PutString(assignments[i].Column, uint32(i))
		}
	}
	if expression != expressions {
		return false, fmt.Errorf(
			"vibedb: UPDATE consumed %d of %d computed assignments: %w",
			expression, expressions, query.ErrScalarResultShape,
		)
	}
	if evaluated != nil && evaluated.Next() {
		return false, fmt.Errorf(
			"vibedb: UPDATE computed assignment projection returned more than one row: %w",
			query.ErrScalarResultShape,
		)
	}
	return hasExcluded, nil
}

func applyExcludedAssignmentValues(
	excluded []byte,
	assignments []sqlast.UpdateAssignment,
	materialized []materializedAssignment,
	meta *tableMeta,
) error {
	candidate, err := vibejson.ParseOptions(excluded, vibejson.Options{ZeroCopy: true})
	if err != nil {
		return fmt.Errorf("vibedb: EXCLUDED requires an object document: %w", err)
	}
	candidateIter, ok := candidate.Node().ObjectIter()
	if !ok {
		return errors.New("vibedb: EXCLUDED requires an object document")
	}
	var keyScratch [64]byte
	keyText := keyScratch[:0]
	for {
		key, value, ok := candidateIter.NextRaw()
		if !ok {
			break
		}
		var keyBytes []byte
		var textErr error
		keyBytes, keyText, textErr = decodeJSONObjectKey(key, keyText)
		if textErr != nil {
			return fmt.Errorf("vibedb: decode EXCLUDED column name: %w", textErr)
		}
		for i := range assignments {
			if assignments[i].Value.Kind == sqlast.OperandExcluded &&
				assignments[i].Value.Text == byteview.String(keyBytes) {
				materialized[i].value = value.Bytes()
			}
		}
	}
	for i := range assignments {
		if assignments[i].Value.Kind != sqlast.OperandExcluded {
			continue
		}
		kind := (vibejson.RawValue{Src: materialized[i].value}).Kind()
		if kind == jsondoc.Object || kind == jsondoc.Array {
			if meta != nil && !meta.isJSONColumn(assignments[i].Value.Text) && !meta.isJSONColumn(assignments[i].Column) {
				return fmt.Errorf("vibedb: EXCLUDED column %q is not a scalar", assignments[i].Value.Text)
			}
		}
	}
	return nil
}

func (scratch *columnUpdateScratch) rewriteObjectWithAssignments(
	root vibejson.Node,
	assignments []sqlast.UpdateAssignment,
	materialized []materializedAssignment,
	byColumn *bytemap.Table[uint32],
	maxBytes int,
) ([]byte, error) {
	iter, ok := root.ObjectIter()
	if !ok {
		return nil, errors.New("vibedb: column UPDATE requires an object document")
	}
	memberCount, _ := root.ObjectLen()
	var keyScratch [64]byte
	keyText := keyScratch[:0]
	for member := 0; ; member++ {
		key, _, ok := iter.NextRaw()
		if !ok {
			break
		}
		var keyBytes []byte
		keyBytes, keyText, _ = decodeJSONObjectKey(key, keyText)
		if len(assignments) > inlineAssignLimit {
			if assignment, assigned := byColumn.Get(keyBytes); assigned {
				materialized[assignment].lastMember = member
			}
		} else {
			keyStr := byteview.String(keyBytes)
			for j := len(assignments) - 1; j >= 0; j-- {
				if assignments[j].Column == keyStr {
					materialized[j].lastMember = member
					break
				}
			}
		}
	}

	var replacementAt intIntMap
	if len(materialized) > inlineAssignLimit {
		replacementAt = newIntIntMap(len(materialized))
	}
	missing := 0
	for i := range materialized {
		if materialized[i].lastMember < 0 {
			materialized[i].key = appendJSONString(nil, assignments[i].Column)
			missing++
			continue
		}
		if len(materialized) > inlineAssignLimit {
			replacementAt.set(materialized[i].lastMember, i)
		}
	}

	updatedBytes := 2
	outputMembers := memberCount + missing
	if outputMembers > 1 {
		updatedBytes += outputMembers - 1
	}
	iter, _ = root.ObjectIter()
	for member := 0; ; member++ {
		key, value, ok := iter.NextRaw()
		if !ok {
			break
		}
		valueBytes := value.Bytes()
		if replacementAt.len() > 0 {
			if assignment, replace := replacementAt.get(member); replace {
				valueBytes = materialized[assignment].value
			}
		} else {
			for j := len(materialized) - 1; j >= 0; j-- {
				if materialized[j].lastMember == member {
					valueBytes = materialized[j].value
					break
				}
			}
		}
		add := len(key.Bytes()) + 1 + len(valueBytes)
		if updatedBytes > maxBytes || add > maxBytes-updatedBytes {
			return nil, durable.ErrDocumentTooLarge
		}
		updatedBytes += add
	}
	for i := range materialized {
		if materialized[i].lastMember >= 0 {
			continue
		}
		add := len(materialized[i].key) + 1 + len(materialized[i].value)
		if updatedBytes > maxBytes || add > maxBytes-updatedBytes {
			return nil, durable.ErrDocumentTooLarge
		}
		updatedBytes += add
	}
	if updatedBytes > maxBytes {
		return nil, durable.ErrDocumentTooLarge
	}

	var updated []byte
	if scratch != nil {
		updated = scratch.doc[:0]
	}
	if cap(updated) < updatedBytes {
		size := updatedBytes
		if scratch != nil && size <= maxRetainedFlatInsertBuf {
			size = min(maxRetainedFlatInsertBuf, max(size, 64, cap(updated)*2))
		}
		updated = make([]byte, 0, size)
	}
	if scratch != nil && cap(updated) <= maxRetainedFlatInsertBuf {
		scratch.doc = updated
	}
	updated = append(updated, '{')
	wrote := 0
	iter, _ = root.ObjectIter()
	for member := 0; ; member++ {
		key, value, ok := iter.NextRaw()
		if !ok {
			break
		}
		if wrote != 0 {
			updated = append(updated, ',')
		}
		updated = key.AppendJSON(updated)
		updated = append(updated, ':')
		if replacementAt.len() > 0 {
			if assignment, replace := replacementAt.get(member); replace {
				updated = append(updated, materialized[assignment].value...)
			} else {
				updated = value.AppendJSON(updated)
			}
		} else {
			replaced := false
			for j := len(materialized) - 1; j >= 0; j-- {
				if materialized[j].lastMember == member {
					updated = append(updated, materialized[j].value...)
					replaced = true
					break
				}
			}
			if !replaced {
				updated = value.AppendJSON(updated)
			}
		}
		wrote++
	}
	for i := range materialized {
		if materialized[i].lastMember >= 0 {
			continue
		}
		if wrote != 0 {
			updated = append(updated, ',')
		}
		updated = append(updated, materialized[i].key...)
		updated = append(updated, ':')
		updated = append(updated, materialized[i].value...)
		wrote++
	}
	return append(updated, '}'), nil
}

func appendUpdateColumnPointer(dst []byte, column string) []byte {
	dst = append(dst, '/')
	for i := 0; i < len(column); i++ {
		switch column[i] {
		case '~':
			dst = append(dst, '~', '0')
		case '/':
			dst = append(dst, '~', '1')
		default:
			dst = append(dst, column[i])
		}
	}
	return dst
}

func encodeAssignmentScalar(operand sqlast.Operand, args []any) ([]byte, error) {
	return encodeAssignmentScalarInto(nil, operand, args, nil, "")
}

func encodeAssignmentScalarInto(buf []byte, operand sqlast.Operand, args []any, meta *tableMeta, column string) ([]byte, error) {
	// A literal needs no interface value.
	switch {
	case operand.Kind == sqlast.OperandNumber:
		if !validJSONNumber(operand.Text) {
			return nil, errors.New("vibedb: invalid numeric parameter")
		}
		return append(buf, operand.Text...), nil
	case operand.Kind == sqlast.OperandString && !(operand.Text == "null" && meta.isJSONColumn(column)) && utf8.ValidString(operand.Text):
		return appendJSONString(buf, operand.Text), nil
	}
	value, err := operandValueWithValidation(operand, args, false, true, meta, column)
	if err != nil {
		return nil, err
	}
	for {
		switch v := value.(type) {
		case *bool:
			if v == nil {
				return jsonNullBytes, nil
			}
			if *v {
				return jsonTrueBytes, nil
			}
			return jsonFalseBytes, nil
		case *int64:
			if v == nil {
				return jsonNullBytes, nil
			}
			return strconv.AppendInt(buf, *v, 10), nil
		case *float64:
			if v == nil {
				return jsonNullBytes, nil
			}
			value = *v
		case *string:
			if v == nil {
				return jsonNullBytes, nil
			}
			if !utf8.ValidString(*v) {
				return nil, errors.New("vibedb: column string must be valid UTF-8")
			}
			return appendJSONString(buf, *v), nil
		case *query.Number:
			if v == nil {
				return jsonNullBytes, nil
			}
			value = *v
		default:
			goto encode
		}
	}
encode:
	switch v := value.(type) {
	case nil:
		return jsonNullBytes, nil
	case bool:
		if v {
			return jsonTrueBytes, nil
		}
		return jsonFalseBytes, nil
	case vibejson.RawValue:
		raw, ok := flatInsertRawValueBytes(v)
		if !ok {
			return nil, errors.New("vibedb: invalid numeric parameter")
		}
		return raw, nil
	}
	return appendScalarJSON(buf, value)
}
