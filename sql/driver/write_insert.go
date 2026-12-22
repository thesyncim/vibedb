package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"sync"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
	vibejsonsimd "github.com/thesyncim/vibejson/simd"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibejson/x/scanner"
)

func insertConflictTargetMatchesPrimary(insert *sqlast.InsertStmt, meta *tableMeta) bool {
	if insert.ConflictTarget == nil && len(insert.ConflictTargets) == 0 {
		return true
	}
	if meta == nil || len(meta.PrimaryKeys) > 1 {
		return false
	}
	target := insert.ConflictTarget
	if len(insert.ConflictTargets) == 1 {
		target = insert.ConflictTargets[0]
	} else if len(insert.ConflictTargets) > 1 || target == nil {
		return false
	}
	pk := meta.PrimaryKey
	if len(meta.PrimaryKeys) == 1 {
		pk = meta.PrimaryKeys[0]
	}
	if pk == "" {
		return false
	}
	var scratch [256]byte
	return string(target.AppendPointer(scratch[:0])) == pk
}

func (c *conn) insertLocked(
	ctx context.Context,
	statement *query.DMLStatement,
	args []any,
	t *table,
	source *insertSelectPlan,
	returning *query.Statement,
	returned *query.Cursor,
) (sqldriver.Result, error) {
	tree := statement.Tree().Insert
	var targetUniqueIdx *indexMeta
	if !insertConflictTargetMatchesPrimary(tree, t.meta) {
		var targetErr error
		targetUniqueIdx, targetErr = resolveInsertConflictTarget(statement.SQL(), tree, t.meta)
		if targetErr != nil {
			return nil, targetErr
		}
	}
	limits, err := tableMutationLimits(t)
	if err != nil {
		return nil, err
	}
	maxInsertRows := limits.MaxBatchDocuments
	maxInsertBytes := limits.MaxBatchBytes
	if t.isColumnar() && source == nil &&
		c.db.replicatedApplyTable == nil && c.db.replicatedChildStageClaim == nil {
		if columnarMaxInsertRows > maxInsertRows {
			maxInsertRows = columnarMaxInsertRows
		}
		if columnarMaxInsertBytes > maxInsertBytes {
			maxInsertBytes = columnarMaxInsertBytes
		}
	}
	if source == nil && len(tree.Rows) > maxInsertRows {
		return nil, fmt.Errorf(
			"vibedb: INSERT has %d rows, durable batch limit is %d: %w",
			len(tree.Rows), maxInsertRows, durable.ErrBatchTooLarge,
		)
	}
	if source != nil {
		return c.insertSelectLocked(
			ctx, statement, args, t, limits, source, returning, returned,
		)
	}
	if t.isColumnar() && returning == nil {
		if res, handled, directErr := c.tryInsertColumnarValuesDirect(ctx, tree, args, t, limits); handled {
			return res, directErr
		}
	}
	conflictUpdate := tree.OnConflictUpdate
	if err := validateConflictAction(statement, tree.Table, t.meta, args); err != nil {
		return nil, err
	}

	// Resolve and validate every candidate before deciding which conflict
	// branch it takes. Besides matching SQL constraint order, this lets routing
	// preflight the authored INSERT batch rather than a set of post-images whose
	// conflict updates could conceal a cross-shard candidate.
	clear(c.insertSeeds)
	c.insertSeeds = c.insertSeeds[:0]
	useSeen := len(tree.Rows) > 1
	everyIndex := arbitratesEveryIndex(tree, t.meta)
	dropSeen := len(tree.Rows) > maxRetainedInsertSeen
	var seen map[string]struct{}
	if useSeen {
		if c.insertSeen == nil {
			c.insertSeen = make(map[string]struct{}, len(tree.Rows))
		} else {
			clear(c.insertSeen)
		}
		seen = c.insertSeen
	}
	candidateBytes := 0
	cancellable := contextCanCancel(ctx)
	var flatBufPtr *[]byte
	if returning == nil {
		c.flatInsertBuf = c.flatInsertBuf[:0]
		flatBufPtr = &c.flatInsertBuf
	}
	c.insertKeyRaw = c.insertKeyRaw[:0]
	inserts := valuesInsert{
		rows:      newInsertRows(t.meta, t.schema, InsertedColumns{Overriding: tree.Overriding, Columns: tree.Columns}, c.exprEnv(&c.seqSession), limits.MaxDocumentBytes, &c.insertTape),
		statement: statement, insert: tree, args: args,
		primary: t.primary, primaries: t.primaries, maxKeyBytes: limits.MaxKeyBytes,
		rawValidated: c.argsRawValidated, storeChecksTypes: !tree.HasConflictAction(),
		documents: flatBufPtr, keys: &c.insertKeyRaw,
	}
	if inserts.rows.triggers {
		// Trigger tables insert through a transaction, which runs the rows'
		// AFTER actions.
		return nil, errTriggerShape
	}
	defer c.resetInsertScratch(returning == nil, useSeen, dropSeen)
	for i := range tree.Rows {
		if cancellable {
			if err := contextCheckpoint(ctx); err != nil {
				return nil, err
			}
		}
		document, key, err := inserts.row(&tree.Rows[i])
		if err != nil {
			return nil, err
		}
		if seen != nil {
			if _, duplicate := seen[key]; duplicate && !everyIndex {
				if targetUniqueIdx == nil {
					if tree.OnConflictDoNothing {
						continue
					}
					if conflictUpdate != nil {
						return nil, fmt.Errorf(
							"%w: candidate key %q appears twice in one VALUES batch",
							ErrUpsertCardinality, key,
						)
					}
				}
				return nil, inserts.refuse(document, fmt.Errorf(
					"%w: %q appears twice in one VALUES batch",
					ErrDuplicatePrimaryKey, key,
				))
			}
			seen[key] = struct{}{}
		}
		if len(key) > maxInsertBytes-candidateBytes ||
			len(document) > maxInsertBytes-candidateBytes-len(key) {
			return nil, fmt.Errorf(
				"vibedb: INSERT exceeds the %d-byte durable batch limit: %w",
				maxInsertBytes, durable.ErrBatchTooLarge,
			)
		}
		candidateBytes += len(key) + len(document)
		c.insertSeeds = append(c.insertSeeds, seedDocument{key: key, document: document})
	}
	if err := c.routeInsertSeeds(tree.Table, c.insertSeeds); err != nil {
		return nil, err
	}

	seeds := c.insertSeeds
	if targetUniqueIdx != nil || everyIndex || conflictUpdate != nil && t.collection != nil {
		seeds, err = c.resolveConflictSeeds(ctx, statement, args, t, targetUniqueIdx, seeds, limits)
		if err != nil {
			return nil, err
		}
	} else if tree.OnConflictDoNothing && t.collection != nil {
		if snapshotErr := t.collection.SnapshotInto(&c.insertSnapshot); snapshotErr != nil {
			return nil, snapshotErr
		}
		defer c.insertSnapshot.Close()
		candidates := seeds
		seeds = candidates[:0]
		for _, candidate := range candidates {
			if cancellable {
				if err := contextCheckpoint(ctx); err != nil {
					return nil, err
				}
			}
			found, err := snapshotContainsKeyForTable(t, &c.insertSnapshot, byteview.Bytes(candidate.key))
			if err != nil {
				return nil, err
			}
			if !found {
				seeds = append(seeds, candidate)
			}
		}
		_ = c.insertSnapshot.Close()
	}
	if err := validateTableUniquePostimages(ctx, t, seeds, nil); err != nil {
		return nil, err
	}
	if err := c.db.validateExcludeConstraintsLocked(tree.Table, seeds, nil, tree.HasConflictAction()); err != nil {
		return nil, err
	}
	fkUpsertCascade := conflictUpdate != nil && c.db.hasReferencingForeignKeysLocked(tree.Table)
	if !fkUpsertCascade {
		if err := c.db.validateInsertForeignKeysAutocommitLocked(ctx, tree.Table, t, seeds); err != nil {
			return nil, err
		}
	}
	if returning != nil {
		if returned == nil {
			return nil, errors.New("vibedb: internal RETURNING cursor is nil")
		}
		c.pointDocs.Reset()
		for i := range seeds {
			if _, err := c.pointDocs.Append(seeds[i].document); err != nil {
				return nil, err
			}
		}
		cursor, err := returning.RunInto(
			&c.exec, query.FromSegment(&c.pointDocs), nil,
		)
		if err != nil {
			return nil, err
		}
		*returned = cursor
	}
	if fkUpsertCascade {
		if err := contextCheckpoint(ctx); err != nil {
			return nil, err
		}
		if handled, fkErr := c.commitUpdateWithFKAutocommitLocked(ctx, tree.Table, t, seeds); handled {
			if fkErr != nil {
				return nil, fkErr
			}
			return affectedResult(int64(len(seeds))), nil
		}
	}
	if t.collection == nil {
		if err := contextCheckpoint(ctx); err != nil {
			return nil, err
		}
		_, err := c.db.materializeLocked(tree.Table, seeds)
		if t.collection != nil {
			// materializeLocked retains the live table when the file was
			// published but its namespace fence could not be acknowledged.
			// Such an unknown outcome is still a logical write for every
			// transaction that began before it.
			t.conflicts.recordSeeds(seeds)
			c.db.hnswOnPutSeedsLocked(tree.Table, t, seeds)
			c.db.sidecarsOnPutSeedsLocked(tree.Table, t, seeds)
		}
		if err != nil {
			return nil, err
		}
		return affectedResult(int64(len(seeds))), nil
	}
	if !tree.HasConflictAction() {
		if err := c.rejectExistingSeedsForTable(ctx, t, seeds); err != nil {
			return nil, err
		}
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	beforeGeneration := t.collection.Generation()
	err = putSeedsAtomicForTable(t, seeds)
	if collectionMutationPublished(t.collection, beforeGeneration, err) {
		t.conflicts.recordSeeds(seeds)
		c.db.hnswOnPutSeedsLocked(tree.Table, t, seeds)
		c.db.sidecarsOnPutSeedsLocked(tree.Table, t, seeds)
	}
	if err != nil {
		return nil, err
	}
	return affectedResult(int64(len(seeds))), nil
}

func (c *conn) rejectExistingSeedsForTable(
	ctx context.Context,
	t *table,
	seeds []seedDocument,
) error {
	if !t.isColumnar() {
		return c.rejectExistingSeeds(ctx, t.collection, seeds)
	}
	cancellable := ctx.Done() != nil
	for _, seed := range seeds {
		if cancellable {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
		}
		found, err := hasColumnarKeyInTable(t.collection, byteview.Bytes(seed.key))
		if err != nil {
			return err
		}
		if found {
			return fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, seed.key)
		}
	}
	return nil
}

func (c *conn) rejectExistingSeeds(
	ctx context.Context,
	collection *durable.Table,
	seeds []seedDocument,
) error {
	cancellable := ctx.Done() != nil
	for _, seed := range seeds {
		if cancellable {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
		}
		found, err := collection.ContainsKey(byteview.Bytes(seed.key))
		if err != nil {
			return err
		}
		if found {
			return fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, seed.key)
		}
	}
	return nil
}

func putSeedsAtomic(collection *durable.Table, seeds []seedDocument) error {
	switch len(seeds) {
	case 0:
		return nil
	case 1:
		_, err := collection.Put(byteview.Bytes(seeds[0].key), seeds[0].document)
		return mapDurableUniqueConstraintError(err)
	}
	return mapDurableUniqueConstraintError(durable.PutBatch(collection, seeds, func(seed seedDocument) ([]byte, []byte) {
		return byteview.Bytes(seed.key), seed.document
	}))
}

const (
	maxRetainedFlatInsertBuf = 256 << 10
	maxRetainedInsertSeeds   = 256
	maxRetainedInsertSeen    = 256
	maxRetainedColScratch    = 256
)

func (c *conn) resetInsertSeeds() {
	if cap(c.insertSeeds) > maxRetainedInsertSeeds {
		c.insertSeeds = nil
		return
	}
	clear(c.insertSeeds)
	c.insertSeeds = c.insertSeeds[:0]
}

func (c *conn) resetInsertKeyRaw() {
	if cap(c.insertKeyRaw) > maxRetainedFlatInsertBuf {
		c.insertKeyRaw = nil
	} else {
		c.insertKeyRaw = c.insertKeyRaw[:0]
	}
}

func (c *conn) resetInsertScratch(resetFlatBuf, resetSeen, dropSeen bool) {
	c.resetInsertSeeds()
	c.resetInsertKeyRaw()
	if resetFlatBuf {
		if cap(c.flatInsertBuf) > maxRetainedFlatInsertBuf {
			c.flatInsertBuf = nil
		} else {
			c.flatInsertBuf = c.flatInsertBuf[:0]
		}
	}
	if resetSeen && c.insertSeen != nil {
		if dropSeen || len(c.insertSeen) > maxRetainedInsertSeen {
			c.insertSeen = nil
		} else {
			clear(c.insertSeen)
		}
	}
}

type flatInsertDocument struct {
	insert   *sqlast.InsertStmt
	row      *sqlast.InsertRow
	args     []any
	ordinals []uint32
	// json holds the row's values for JSON and JSONB columns, by column; nil
	// when the table has none.
	json []flatInsertJSON
	err  error
}

// flatInsertJSON is one value: text read as JSON, or SQL NULL, which has no
// member. Neither set, the column takes its operand as any other does.
type flatInsertJSON struct {
	raw    []byte
	absent bool
}

var flatInsertEncoder = sync.OnceValue(compileFlatInsertEncoder)

var flatInsertDocumentPool = sync.Pool{
	New: func() any { return new(flatInsertDocument) },
}

func compileFlatInsertEncoder() vibejson.Encoder[flatInsertDocument] {
	encoder, err := vibejson.CompileEncoder[flatInsertDocument](vibejson.EncoderOptions{})
	if err != nil {
		panic(fmt.Sprintf("vibedb: compile flat INSERT encoder: %v", err))
	}
	return encoder
}

// MarshalVibeJSON writes the already-compiled key order directly through
// vibejson. It deliberately emits one syntactically valid null after a scalar
// error so hook-validation builds still see a valid object; the caller rejects
// the output through d.err and never publishes it.
func (d *flatInsertDocument) MarshalVibeJSON(
	w vibejson.TrustedAppender,
) vibejson.TrustedAppender {
	w = w.RawByteUnchecked('{')
	wrote := 0
	for _, ordinal := range d.ordinals {
		column := d.insert.Columns[ordinal]
		if d.row.Values[ordinal].Kind == sqlast.OperandDefault || len(d.json) != 0 && d.json[ordinal].absent {
			continue
		}
		if wrote != 0 {
			w = w.RawByteUnchecked(',')
		}
		wrote++
		w = w.String(column.Segments[0].Key).RawByteUnchecked(':')
		if d.err != nil {
			w = w.Null()
			continue
		}
		if len(d.json) != 0 && d.json[ordinal].raw != nil {
			w = w.RawBytesUnchecked(d.json[ordinal].raw)
			continue
		}
		value, err := flatInsertOperand(&d.row.Values[ordinal], d.args)
		if err == nil {
			w, err = appendFlatInsertScalar(w, value)
		}
		if err != nil {
			d.err = err
			w = w.Null()
		}
	}
	return w.RawByteUnchecked('}')
}

func encodeFlatInsertDocumentWithExprs(
	src string,
	insert *sqlast.InsertStmt,
	row *sqlast.InsertRow,
	args []any,
	maxDocumentBytes int,
	env ExprEnv,
	meta *tableMeta,
) ([]byte, error) {
	if len(insert.Columns) != len(row.Values) {
		return nil, errors.New("vibedb: internal flat INSERT shape is incomplete")
	}
	var cols []sqlast.ResultColumn
	exprMap := make([]int, len(insert.Columns))
	for i := range insert.Columns {
		exprMap[i] = -1
		if i < len(row.Exprs) && row.Exprs[i] != nil {
			exprMap[i] = len(cols)
			cols = append(cols, sqlast.ResultColumn{Scalar: row.Exprs[i], Pos: row.Exprs[i].Pos})
		}
	}
	var evalExec query.Exec
	env.bind(&evalExec.Options)
	var evalCursor query.Cursor
	if len(cols) > 0 {
		sel := &sqlast.SelectStmt{Columns: cols, Params: len(args)}
		evalStmt, err := query.PrepareParsedStatement(src, sel)
		if err != nil {
			return nil, err
		}
		defer evalStmt.Release()
		defer evalExec.Release()
		cur, err := evalStmt.RunInto(&evalExec, query.Source{}, args)
		if err != nil {
			return nil, err
		}
		if !cur.Next() {
			return nil, errors.New("vibedb: INSERT VALUES expression evaluation returned no row")
		}
		evalCursor = cur
	}
	buf := make([]byte, 0, len(insert.Columns)*24+2)
	buf = append(buf, '{')
	wrote := 0
	for i, col := range insert.Columns {
		if row.Values[i].Kind == sqlast.OperandDefault {
			continue
		}
		var value []byte
		if exprMap[i] >= 0 {
			value = computedColumnJSON(meta, col.Segments[0].Key, evalCursor.Cell(exprMap[i]), maxDocumentBytes)
		} else {
			var err error
			value, err = encodeAssignmentScalarInto(nil, row.Values[i], args, meta, col.Segments[0].Key)
			if err != nil {
				return nil, err
			}
		}
		if value == nil {
			continue
		}
		if wrote > 0 {
			buf = append(buf, ',')
		}
		wrote++
		buf = appendJSONString(buf, col.Spec())
		buf = append(buf, ':')
		buf = append(buf, value...)
	}
	buf = append(buf, '}')
	if len(buf) > maxDocumentBytes {
		return nil, durable.ErrDocumentTooLarge
	}
	return buf, nil
}

func encodeFlatInsertDocument(
	ordinals []uint32,
	keyJSONBytes uint64,
	insert *sqlast.InsertStmt,
	row *sqlast.InsertRow,
	args []any,
	maxDocumentBytes int,
) ([]byte, error) {
	return encodeFlatInsertDocumentInto(nil, ordinals, keyJSONBytes, insert, row, args, maxDocumentBytes, false, nil)
}

// Prepared numeric and string literals have stable string headers in the AST.
// Borrow it during both the capacity pass and encoding instead of boxing it.
func flatInsertOperand(op *sqlast.Operand, args []any) (any, error) {
	switch op.Kind {
	case sqlast.OperandNumber:
		return (*query.Number)(&op.Text), nil
	case sqlast.OperandString:
		return &op.Text, nil
	}
	return operandValueWithValidation(*op, args, false, false, nil, "")
}

func encodeFlatInsertDocumentInto(
	dst []byte,
	ordinals []uint32,
	keyJSONBytes uint64,
	insert *sqlast.InsertStmt,
	row *sqlast.InsertRow,
	args []any,
	maxDocumentBytes int,
	rawValidated bool,
	meta *tableMeta,
) ([]byte, error) {
	if len(ordinals) == 0 || len(insert.Columns) != len(row.Values) {
		return dst, errors.New("vibedb: internal flat INSERT shape is incomplete")
	}
	if maxDocumentBytes < 0 {
		return dst, durable.ErrDocumentTooLarge
	}
	maxBytes := uint64(maxDocumentBytes)
	encodedBytes := uint64(2)                      // opening and closing object braces
	structuralBytes := uint64(len(insert.Columns)) // one colon per field
	if len(insert.Columns) > 1 {
		structuralBytes += uint64(len(insert.Columns) - 1) // commas
	}
	document := flatInsertDocumentPool.Get().(*flatInsertDocument)
	defer releaseFlatInsertDocument(document)
	document.insert, document.row, document.args, document.ordinals = insert, row, args, ordinals
	hasJSON := len(meta.jsonColumns()) != 0
	if hasJSON {
		document.json = append(document.json[:0], make([]flatInsertJSON, len(insert.Columns))...)
	}
	for index := range insert.Columns {
		if row.Values[index].Kind == sqlast.OperandDefault {
			continue
		}
		var value any
		var err error
		if column := insert.Columns[index].Segments[0].Key; hasJSON && isJSONColumn(meta, column) {
			value, err = operandValueWithValidation(row.Values[index], args, false, !rawValidated, meta, column)
			if value == nil && err == nil {
				document.json[index].absent = true
				continue
			}
			if raw, ok := value.(vibejson.RawValue); ok {
				raw = raw.TrimSpace()
				document.json[index].raw = raw.Src
				if !addFlatEncodedBytes(&encodedBytes, uint64(len(raw.Src)), maxBytes) {
					return dst, durable.ErrDocumentTooLarge
				}
				continue
			}
		} else {
			value, err = flatInsertOperand(&row.Values[index], args)
		}
		if err != nil {
			return dst, err
		}
		scalarBytes, err := flatScalarEncodedCapacityWithRaw(value, maxBytes, rawValidated)
		if err != nil {
			return dst, err
		}
		if !addFlatEncodedBytes(&encodedBytes, scalarBytes, maxBytes) {
			return dst, durable.ErrDocumentTooLarge
		}
	}
	// Inspect operands before rejecting immutable key/structure overhead so an
	// unbound or malformed scalar retains binding-error priority.
	if !addFlatEncodedBytes(&encodedBytes, keyJSONBytes, maxBytes) ||
		!addFlatEncodedBytes(&encodedBytes, structuralBytes, maxBytes) {
		return dst, durable.ErrDocumentTooLarge
	}
	need := int(encodedBytes)
	if dst == nil {
		dst = make([]byte, 0, need)
	} else if cap(dst)-len(dst) < need {
		grown := make([]byte, len(dst), len(dst)+max(need, cap(dst)))
		copy(grown, dst)
		dst = grown
	}
	encoded, err := flatInsertEncoder().AppendJSON(dst, document)
	if document.err != nil {
		return dst, document.err
	}
	return encoded, err
}

func releaseFlatInsertDocument(document *flatInsertDocument) {
	clear(document.json)
	*document = flatInsertDocument{json: document.json[:0]}
	flatInsertDocumentPool.Put(document)
}

func flatScalarEncodedCapacity(value any, limit uint64) (uint64, error) {
	return flatScalarEncodedCapacityWithRaw(value, limit, false)
}

func flatScalarEncodedCapacityWithRaw(value any, limit uint64, rawValidated bool) (uint64, error) {
	var encoded uint64
	switch value := value.(type) {
	case nil:
		encoded = 4
	case bool:
		if value {
			encoded = 4
		} else {
			encoded = 5
		}
	case int:
		encoded = flatIntBytes(int64(value))
	case int8:
		encoded = flatIntBytes(int64(value))
	case int16:
		encoded = flatIntBytes(int64(value))
	case int32:
		encoded = flatIntBytes(int64(value))
	case int64:
		encoded = flatIntBytes(value)
	case uint:
		encoded = flatUintBytes(uint64(value))
	case uint8:
		encoded = flatUintBytes(uint64(value))
	case uint16:
		encoded = flatUintBytes(uint64(value))
	case uint32:
		encoded = flatUintBytes(uint64(value))
	case uint64:
		encoded = flatUintBytes(value)
	case float32:
		return flatFloat64EncodedBytes(float64(value), limit)
	case float64:
		return flatFloat64EncodedBytes(value, limit)
	case string:
		return flatJSONStringEncodedBytes(value, limit)
	case []byte:
		return flatJSONStringEncodedBytes(byteview.String(value), limit)
	case query.Number:
		encoded = uint64(len(value))
	case vibejson.RawValue:
		if rawValidated {
			encoded = uint64(len(value.TrimSpace().Src))
		} else {
			raw, ok := flatInsertRawValueBytes(value)
			if !ok {
				return 0, errors.New("vibedb: raw parameter must be valid JSON")
			}
			encoded = uint64(len(raw))
		}
	case *bool:
		if *value {
			encoded = 4
		} else {
			encoded = 5
		}
	case *int64:
		encoded = flatIntBytes(*value)
	case *float64:
		return flatFloat64EncodedBytes(*value, limit)
	case *string:
		return flatJSONStringEncodedBytes(*value, limit)
	case *query.Number:
		encoded = uint64(len(*value))
	default:
		return 0, fmt.Errorf("vibedb: %T is not a JSON scalar driver value", value)
	}
	if encoded > limit {
		return 0, durable.ErrDocumentTooLarge
	}
	return encoded, nil
}

func flatFloat64EncodedBytes(value float64, limit uint64) (uint64, error) {
	var scratch [32]byte
	encoded, ok := vibejsonsimd.AppendFloat64(scratch[:0], value)
	if !ok {
		return 0, errors.New("vibedb: numeric parameters must be finite JSON numbers")
	}
	if uint64(len(encoded)) > limit {
		return 0, durable.ErrDocumentTooLarge
	}
	return uint64(len(encoded)), nil
}

func addFlatEncodedBytes(total *uint64, additional, limit uint64) bool {
	if *total > limit || additional > limit-*total {
		return false
	}
	*total += additional
	return true
}

// flatJSONStringEncodedBytes validates UTF-8 and returns the exact byte count
// emitted by TrustedAppender.String under HTML-safe JSON escaping. One scanner
// pass therefore replaces a separate validation pass and
// a conservative capacity guess.
func flatJSONStringEncodedBytes(value string, limit uint64) (uint64, error) {
	encoded := uint64(2)
	tooLarge := false
	if !addFlatEncodedBytes(&encoded, uint64(len(value)), limit) {
		tooLarge = true
	}
	raw := byteview.Bytes(value)
	for cursor := 0; cursor < len(raw); {
		special := scanner.IndexHTMLStringSpecial(raw, cursor)
		if special == len(raw) {
			break
		}
		if raw[special] < utf8.RuneSelf {
			extra := uint64(1)
			switch raw[special] {
			case '\b', '\f', '\n', '\r', '\t', '"', '\\':
			default:
				extra = 5
			}
			if !tooLarge && !addFlatEncodedBytes(&encoded, extra, limit) {
				tooLarge = true
			}
			cursor = special + 1
			continue
		}
		r, width := utf8.DecodeRune(raw[special:])
		if r == utf8.RuneError && width == 1 {
			return 0, errors.New("vibedb: a flat INSERT string must be valid UTF-8")
		}
		if (r == '\u2028' || r == '\u2029') && !tooLarge &&
			!addFlatEncodedBytes(&encoded, 3, limit) {
			tooLarge = true
		}
		cursor = special + width
	}
	if tooLarge {
		return 0, durable.ErrDocumentTooLarge
	}
	return encoded, nil
}

func flatIntBytes(value int64) uint64 {
	if value >= 0 {
		return flatUintBytes(uint64(value))
	}
	return 1 + flatUintBytes(uint64(-(value+1))+1)
}

func flatUintBytes(value uint64) uint64 {
	encoded := uint64(1)
	for value >= 10 {
		value /= 10
		encoded++
	}
	return encoded
}

func appendFlatInsertScalar(
	w vibejson.TrustedAppender,
	value any,
) (vibejson.TrustedAppender, error) {
	switch value := value.(type) {
	case nil:
		return w.Null(), nil
	case bool:
		return w.Bool(value), nil
	case int:
		return w.Int(int64(value)), nil
	case int8:
		return w.Int(int64(value)), nil
	case int16:
		return w.Int(int64(value)), nil
	case int32:
		return w.Int(int64(value)), nil
	case int64:
		return w.Int(value), nil
	case uint:
		return w.Uint(uint64(value)), nil
	case uint8:
		return w.Uint(uint64(value)), nil
	case uint16:
		return w.Uint(uint64(value)), nil
	case uint32:
		return w.Uint(uint64(value)), nil
	case uint64:
		return w.Uint(value), nil
	case float32:
		// Preserve the old flat-INSERT rule: widen first, then choose the
		// shortest exact float64 spelling.
		return w.Float64(float64(value)), nil
	case float64:
		return w.Float64(value), nil
	case string:
		return w.String(value), nil
	case []byte:
		return w.String(byteview.String(value)), nil
	case query.Number:
		return appendFlatInsertNumber(w, byteview.Bytes(string(value)))
	case vibejson.RawValue:
		// RawValue was already validated during the capacity pass
		// (flatScalarEncodedCapacityWithRaw / runtimeValues); avoid re-parsing.
		return w.RawBytesUnchecked(value.TrimSpace().Src), nil
	case *bool:
		return w.Bool(*value), nil
	case *int64:
		return w.Int(*value), nil
	case *float64:
		return w.Float64(*value), nil
	case *string:
		return w.String(*value), nil
	case *query.Number:
		return appendFlatInsertNumber(w, byteview.Bytes(string(*value)))
	default:
		return w, fmt.Errorf("vibedb: %T is not a JSON scalar driver value", value)
	}
}

func appendFlatInsertNumber(
	w vibejson.TrustedAppender,
	raw []byte,
) (vibejson.TrustedAppender, error) {
	if !vibejson.ValidNumber(raw) {
		return w, fmt.Errorf("vibedb: invalid JSON number %q", raw)
	}
	return w.RawBytesUnchecked(raw), nil
}

// flatInsertRawValueBytes validates a vibejson.RawValue parameter for flat
// INSERT encoding.
func flatInsertRawValueBytes(value vibejson.RawValue) ([]byte, bool) {
	raw := value.TrimSpace().Src
	if len(raw) == 0 {
		return nil, false
	}
	return raw, vibejson.Valid(raw)
}
