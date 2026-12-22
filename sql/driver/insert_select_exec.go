package driver

import (
	"bytes"
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"unsafe"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// insertSelectPlan is the driver-owned catalog binding for the independently
// compiled source of INSERT ... SELECT. The query.Statement itself is owned
// and released by DMLStatement. Prepare the routing and target fields once
// so each execution can reuse the same encoded keys.
type insertSelectPlan struct {
	statement    *query.Statement
	tree         *sqlast.SelectStmt
	dependencies []physicalDependency
	catalogJoin  bool
	fields       []insertSelectField
	// snapshot, during one execution whose query reads temporary tables,
	// is that query's source.
	snapshot *query.Source
	// page is the source as a pageable SELECT, built on first streamed use.
	page *stmt
}

type insertSelectField struct {
	key     []byte
	integer bool
	json    bool // SQL NULL leaves the member out
}

func (c *conn) prepareInsertSelectFields(ctx context.Context, plan *insertSelectPlan, table string, columns []*sqlast.PathExpr) error {
	if c.db != nil {
		if err := rlockContext(ctx, &c.db.mu); err != nil {
			return err
		}
		defer c.db.mu.RUnlock()
	}
	meta := c.columnTableMetaLocked(table)
	plan.fields = make([]insertSelectField, len(columns))
	var buf [128]byte
	for i, col := range columns {
		key := col.Segments[0].Key
		field := &plan.fields[i]
		field.key = append(appendJSONString(nil, key), ':')
		if meta == nil || meta.Schema == nil {
			continue
		}
		ptr := appendUpdateColumnPointer(buf[:0], key)
		for j := range meta.Schema.Fields {
			decl := &meta.Schema.Fields[j]
			if decl.Path == string(ptr) {
				field.integer = store.SchemaType(decl.Types)&^store.SchemaNull == store.SchemaInteger
				field.json = isJSONColumn(meta, key)
				break
			}
		}
	}
	return nil
}

// Computed SQL numbers may have exact exponent notation (e.g. 1e1). A
// declared integer needs the plain spelling. Never round a fractional value
// or convert through float64, and leave decimal or document columns untouched.
func (plan *insertSelectPlan) appendRow(dst []byte, cursor *query.Cursor, maxBytes int) []byte {
	dst = append(dst, '{')
	var buf [32]byte
	wrote := false
	for i, field := range plan.fields {
		cell := cursor.Cell(i)
		if field.json && cell.IsNull() {
			continue
		}
		if wrote {
			dst = append(dst, ',')
		}
		wrote = true
		dst = append(dst, field.key...)
		if field.integer && cell.Kind() == query.TypeNumber {
			if v, ok := cell.Int64(); ok {
				dst = strconv.AppendInt(dst, v, 10)
				continue
			}
			if raw := cell.Payload(); len(raw) != 0 {
				if integer, ok := canonicalComputedIntegerInto(buf[:0], raw, maxBytes-len(dst)); ok {
					dst = append(dst, integer...)
					continue
				}
			}
		}
		dst = cell.AppendJSON(dst)
	}
	return append(dst, '}')
}

const insertSelectIntermediateResource = "INSERT SELECT source, atomic staging, and RETURNING"

type insertSelectIntermediateBudget struct {
	limit int64
	used  int64
}

func newInsertSelectIntermediateBudget(
	options query.ExecOptions,
	sourceBytes int64,
) (insertSelectIntermediateBudget, error) {
	limit := options.IntermediateBytes
	switch {
	case limit < -1:
		return insertSelectIntermediateBudget{}, fmt.Errorf(
			"query: IntermediateBytes must be -1, zero, or positive, got %d",
			limit,
		)
	case limit == 0:
		limit = query.DefaultIntermediateBytes
	}
	budget := insertSelectIntermediateBudget{limit: limit}
	if err := budget.admit(sourceBytes); err != nil {
		return insertSelectIntermediateBudget{}, err
	}
	return budget, nil
}

func (b *insertSelectIntermediateBudget) admit(bytes int64) error {
	if bytes <= 0 {
		return nil
	}
	required := b.used + bytes
	if required < b.used {
		required = math.MaxInt64
	}
	if b.limit >= 0 && required > b.limit {
		return &query.IntermediateBudgetError{
			Resource: insertSelectIntermediateResource,
			Bytes:    required,
			Limit:    b.limit,
		}
	}
	b.used = required
	return nil
}

func (b *insertSelectIntermediateBudget) release(bytes int64) {
	if bytes <= 0 {
		return
	}
	b.used -= bytes
	if b.used < 0 {
		b.used = 0
	}
}

func insertSelectStagedRowBytes(
	document []byte,
	key string,
	tape []vibejson.IndexEntry,
) int64 {
	return insertSelectStagedRowBytesFor(
		document, key, tape, int64(unsafe.Sizeof(seedDocument{})),
	)
}

func insertSelectStagedRowBytesFor(
	document []byte,
	key string,
	tape []vibejson.IndexEntry,
	recordBytes int64,
) int64 {
	bytes := insertSelectSaturatedAdd(int64(len(document)), int64(len(key)))
	// pointDocs rebuilds and retains one equivalent classic tape per staged
	// document. The validation tape supplies its exact entry cardinality.
	tapeBytes := insertSelectSaturatedProduct(
		len(tape), int64(unsafe.Sizeof(vibejson.IndexEntry{})),
	)
	bytes = insertSelectSaturatedAdd(bytes, tapeBytes)
	// The logical staging account includes the retained publication record and
	// document handle in addition to their variable-width bytes. This is
	// conservative for compact/shape-taped Segment representations and keeps
	// admission independent of whichever representation Segment selects.
	bytes = insertSelectSaturatedAdd(bytes, recordBytes)
	bytes = insertSelectSaturatedAdd(
		bytes, int64(unsafe.Sizeof(vibejson.Index{})),
	)
	return bytes
}

func insertSelectSaturatedAdd(left, right int64) int64 {
	if left < 0 || right < 0 || left > math.MaxInt64-right {
		return math.MaxInt64
	}
	return left + right
}

func insertSelectSaturatedProduct(count int, width int64) int64 {
	if count < 0 || width < 0 || (width != 0 && int64(count) > math.MaxInt64/width) {
		return math.MaxInt64
	}
	return int64(count) * width
}

// runInsertSelectReturning executes RETURNING inside the same logical
// IntermediateBytes account as the source and atomic staging. RETURNING
// invalidates the source root Result, so only that root is released; nested
// source spools and every staged document remain live until publication.
func runInsertSelectReturning(
	returning *query.Statement,
	exec *query.Exec,
	source query.Source,
	budget *insertSelectIntermediateBudget,
	sourceRootBytes int64,
) (query.Cursor, error) {
	if returning == nil || exec == nil || budget == nil {
		return query.Cursor{}, errors.New(
			"vibedb: internal INSERT SELECT RETURNING account is incomplete",
		)
	}
	if sourceRootBytes < 0 || sourceRootBytes > budget.used {
		return query.Cursor{}, fmt.Errorf(
			"vibedb: internal INSERT SELECT source root charge %d exceeds live charge %d",
			sourceRootBytes, budget.used,
		)
	}
	budget.release(sourceRootBytes)
	base := budget.used
	remaining := int64(-1)
	if budget.limit >= 0 {
		remaining = budget.limit - base
	}

	options := exec.Options
	childLimit := remaining
	if childLimit == 0 {
		// Zero selects query's default limit. Use the smallest real limit instead
		// so RunIntermediateInto still invalidates the source Result, arbitrates
		// ResultRows/ResultBytes normally, and reports the exact first rejected
		// RETURNING shape. A valid SQL RETURNING list always retains more than one
		// byte; the parent admission below remains the fail-closed backstop.
		childLimit = 1
	}
	exec.Options.IntermediateBytes = childLimit
	cursor, retained, err := returning.RunIntermediateInto(exec, source, nil)
	exec.Options = options
	if err != nil {
		var intermediate *query.IntermediateBudgetError
		if errors.As(err, &intermediate) {
			return query.Cursor{}, &query.IntermediateBudgetError{
				Resource: insertSelectIntermediateResource,
				Bytes: insertSelectSaturatedAdd(
					base, intermediate.Bytes,
				),
				Limit: budget.limit,
			}
		}
		return query.Cursor{}, err
	}
	// The child just proved this admission against the exact remainder. Keep
	// the parent account honest for the cancellation/publication tail.
	if err := budget.admit(retained); err != nil {
		return query.Cursor{}, err
	}
	return cursor, nil
}

// insertSelectLocked is the two-phase INSERT ... SELECT executor. The source
// plan is fully materialized from a coherent pre-statement snapshot first.
// Every surviving document, primary key, schema check, conflict decision,
// routing decision, RETURNING row, and cancellation point is then resolved in
// connection-owned staging before the one durable publication primitive runs.
func (c *conn) insertSelectLocked(
	ctx context.Context,
	statement *query.DMLStatement,
	args []any,
	t *table,
	limits durable.Options,
	source *insertSelectPlan,
	returning *query.Statement,
	returned *query.Cursor,
) (sqldriver.Result, error) {
	tree := statement.Tree().Insert
	conflictUpdate := tree.OnConflictUpdate
	if err := validateConflictAction(statement, tree.Table, t.meta, args); err != nil {
		return nil, err
	}
	targetUniqueIdx, err := resolveInsertConflictTarget(statement.SQL(), tree, t.meta)
	if err != nil {
		return nil, err
	}
	cursor, sourceRetained, err := c.runInsertSourceLocked(ctx, source, args)
	if err != nil {
		return nil, err
	}
	intermediate, err := newInsertSelectIntermediateBudget(
		c.exec.Options, sourceRetained,
	)
	if err != nil {
		return nil, err
	}
	sourceRootBytes := c.exec.Result.RetainedBytes()
	everyIndex := arbitratesEveryIndex(tree, t.meta)
	uniqueMatcher, err := newUniqueInsertSelectMatcher(t, targetUniqueIdx)
	if err != nil {
		return nil, err
	}
	defer uniqueMatcher.close()
	placement := c.clusterBinding(tree.Table)
	clear(c.insertSeeds)
	seeds := c.insertSeeds[:0]
	c.insertKeyRaw = c.insertKeyRaw[:0]
	if c.insertSeen == nil {
		c.insertSeen = make(map[string]struct{})
	} else {
		clear(c.insertSeen)
	}
	defer func() {
		if cap(seeds) > maxRetainedInsertSeeds {
			c.insertSeeds = nil
		} else {
			clear(seeds)
			c.insertSeeds = seeds[:0]
		}
		if len(c.insertSeen) > maxRetainedInsertSeen {
			c.insertSeen = nil
		} else {
			clear(c.insertSeen)
		}
		c.resetInsertKeyRaw()
	}()
	c.pointDocs.Reset()
	conflictScratch := c.pointRaw[:0]
	var rowDocBuf []byte
	stagedBytes := 0
	cancellable := ctx.Done() != nil
	row := 0
	for {
		next, nextErr := cursor.NextWithCancel(c.exec.Options.Cancel)
		if nextErr != nil {
			c.pointRaw = conflictScratch
			return nil, nextErr
		}
		if !next {
			break
		}
		if cancellable {
			if err := contextCheckpoint(ctx); err != nil {
				c.pointRaw = conflictScratch
				return nil, err
			}
		}
		var document []byte
		if len(source.fields) > 0 {
			rowDocBuf = source.appendRow(rowDocBuf[:0], &cursor, limits.MaxDocumentBytes)
			document = append([]byte(nil), rowDocBuf...)
		} else {
			cell := cursor.Cell(0)
			if cell.Kind() != query.TypeJSON {
				c.pointRaw = conflictScratch
				return nil, &query.InsertSelectShapeError{
					Pos: insertSelectOutputPosition(tree), Columns: 1,
					Type: cell.Kind(), Row: row,
				}
			}
			document = cell.Payload()
		}
		document, err = applyColumnDefaultsAndIdentity(
			document, t.meta, limits.MaxDocumentBytes, InsertedColumns{Overriding: tree.Overriding, Columns: tree.Columns}, c.exprEnv(&c.seqSession),
		)
		if err != nil {
			c.pointRaw = conflictScratch
			return nil, err
		}
		if err := validateCheckConstraints(t.meta, document, c.sqlClock()); err != nil {
			c.pointRaw = conflictScratch
			return nil, err
		}
		if err := validateDocumentWithIntermediateBudget(
			t.schema, document, limits.MaxDocumentBytes, &c.insertTape,
			&intermediate,
		); err != nil {
			c.pointRaw = conflictScratch
			return nil, err
		}
		keyStart := len(c.insertKeyRaw)
		var key string
		var keyCharge int64
		c.insertKeyRaw, key, keyCharge, err = appendTableDocumentKeyBudgeted(
			c.insertKeyRaw, document, t, limits.MaxKeyBytes, &intermediate,
		)
		if err != nil {
			c.pointRaw = conflictScratch
			return nil, err
		}
		if _, duplicate := c.insertSeen[key]; duplicate && !everyIndex {
			c.insertKeyRaw = c.insertKeyRaw[:keyStart]
			intermediate.release(keyCharge)
			if tree.OnConflictDoNothing && uniqueMatcher == nil {
				row++
				continue
			}
			if conflictUpdate != nil && targetUniqueIdx == nil {
				c.pointRaw = conflictScratch
				return nil, fmt.Errorf(
					"%w: candidate key %q appears twice in one SELECT source",
					ErrUpsertCardinality, key,
				)
			}
			c.pointRaw = conflictScratch
			return nil, fmt.Errorf(
				"%w: %q appears twice in one SELECT source",
				ErrDuplicatePrimaryKey, key,
			)
		}
		if uniqueMatcher != nil && tree.OnConflictDoNothing {
			skip, skipErr := uniqueMatcher.shouldSkipRow(ctx, document, limits.MaxKeyBytes)
			if skipErr != nil {
				c.pointRaw = conflictScratch
				return nil, skipErr
			}
			if skip {
				c.insertKeyRaw = c.insertKeyRaw[:keyStart]
				intermediate.release(keyCharge)
				row++
				continue
			}
		}
		c.insertSeen[key] = struct{}{}
		if tree.OnConflictDoNothing && uniqueMatcher == nil && !everyIndex && t.collection != nil {
			var found bool
			found, err = collectionContainsKeyForTable(t, byteview.Bytes(key))
			if err != nil {
				c.pointRaw = conflictScratch
				return nil, err
			}
			if found {
				row++
				continue
			}
		}
		if len(seeds) >= limits.MaxBatchDocuments {
			c.pointRaw = conflictScratch
			return nil, fmt.Errorf(
				"vibedb: INSERT SELECT admits more than %d documents: %w",
				limits.MaxBatchDocuments, durable.ErrBatchTooLarge,
			)
		}
		if len(key) > limits.MaxBatchBytes-stagedBytes ||
			len(document) > limits.MaxBatchBytes-stagedBytes-len(key) {
			c.pointRaw = conflictScratch
			return nil, fmt.Errorf(
				"vibedb: INSERT SELECT exceeds the %d-byte durable batch limit: %w",
				limits.MaxBatchBytes, durable.ErrBatchTooLarge,
			)
		}
		if err := intermediate.admit(insertSelectStagedRowBytesFor(
			document, key, c.insertTape,
			int64(unsafe.Sizeof(seedDocument{})),
		)); err != nil {
			c.pointRaw = conflictScratch
			return nil, err
		}
		ordinal, appendErr := c.pointDocs.Append(document)
		if appendErr != nil {
			c.pointRaw = conflictScratch
			return nil, appendErr
		}
		owned := c.pointDocs.DocAt(ordinal).Src
		// A published key is also retained by the transaction-conflict clock.
		// Detach it from the connection's reusable packed scratch before either
		// storage or that clock can outlive this execution.
		seeds = append(seeds, seedDocument{
			key: strings.Clone(key), document: owned,
		})
		stagedBytes += len(key) + len(document)
		row++
	}
	c.pointRaw = conflictScratch
	if conflictUpdate != nil || everyIndex {
		if err := c.routeInsertSeedsWithBinding(placement, seeds); err != nil {
			return nil, err
		}
		// Rows must not alias c.pointDocs, which RETURNING resets below.
		for i := range seeds {
			seeds[i].document = bytes.Clone(seeds[i].document)
		}
		if targetUniqueIdx != nil || everyIndex || t.collection != nil {
			seeds, err = c.resolveConflictSeeds(ctx, statement, args, t, targetUniqueIdx, seeds, limits)
			if err != nil {
				return nil, err
			}
		}
		if returning != nil {
			c.pointDocs.Reset()
			for i := range seeds {
				if _, err := c.pointDocs.Append(seeds[i].document); err != nil {
					return nil, err
				}
			}
		}
	} else {
		if (!tree.OnConflictDoNothing || uniqueMatcher != nil) && t.collection != nil {
			if err := c.rejectExistingSeedsForTable(ctx, t, seeds); err != nil {
				return nil, err
			}
		}
		if err := c.routeInsertSeedsWithBinding(placement, seeds); err != nil {
			return nil, err
		}
	}
	if err := validateTableUniquePostimages(ctx, t, seeds, nil); err != nil {
		return nil, err
	}
	if err := c.db.validateExcludeConstraintsLocked(tree.Table, seeds, nil, tree.HasConflictAction()); err != nil {
		return nil, err
	}
	// Always validate outgoing foreign keys for all resulting seeds (both brand-new
	// inserts and conflict-updated rows), even when incoming FK cascade propagation
	// runs below or returns handled == false.
	if err := c.db.validateInsertForeignKeysAutocommitLocked(ctx, tree.Table, t, seeds); err != nil {
		return nil, err
	}
	fkUpsertCascade := conflictUpdate != nil && c.db.hasReferencingForeignKeysLocked(tree.Table)
	if returning != nil {
		if returned == nil {
			return nil, errors.New("vibedb: internal RETURNING cursor is nil")
		}
		resultCursor, err := runInsertSelectReturning(
			returning, &c.exec, query.FromSegment(&c.pointDocs),
			&intermediate, sourceRootBytes,
		)
		if err != nil {
			return nil, err
		}
		*returned = resultCursor
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	if len(seeds) == 0 {
		return result{}, nil
	}
	if fkUpsertCascade {
		if handled, fkErr := c.commitUpdateWithFKAutocommitLocked(ctx, tree.Table, t, seeds); handled {
			if fkErr != nil {
				return nil, fkErr
			}
			return result{affected: int64(len(seeds))}, nil
		}
	}
	if t.collection == nil {
		_, err := c.db.materializeLocked(tree.Table, seeds)
		if t.collection != nil {
			t.conflicts.recordSeeds(seeds)
			c.db.hnswOnPutSeedsLocked(tree.Table, t, seeds)
			c.db.sidecarsOnPutSeedsLocked(tree.Table, t, seeds)
		}
		if err != nil {
			return nil, err
		}
		return result{affected: int64(len(seeds))}, nil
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
	return result{affected: int64(len(seeds))}, nil
}

func insertSelectOutputPosition(insert *sqlast.InsertStmt) int {
	if insert != nil && insert.Source != nil && len(insert.Source.Columns) != 0 {
		return insert.Source.Columns[0].Pos
	}
	if insert != nil {
		return insert.SourcePos
	}
	return 0
}

func (c *conn) runInsertSourceLocked(
	ctx context.Context,
	plan *insertSelectPlan,
	args []any,
) (query.Cursor, int64, error) {
	if plan == nil || plan.statement == nil {
		return query.Cursor{}, 0, errors.New(
			"vibedb: INSERT SELECT has no prepared source plan",
		)
	}
	statement := plan.statement
	if n := statement.NumParams(); len(args) > n {
		args = args[:n]
	}
	if sourceIndependentStatement(statement) {
		return statement.RunIntermediateInto(&c.exec, query.Source{}, args)
	}
	requiresCatalog := statement.RequiresCatalog()
	if requiresCatalog {
		clear(c.joinCatalog)
		collections := c.joinCatalog[:0]
		for _, dependency := range plan.dependencies {
			table := c.db.tables[dependency.name]
			if table == nil {
				c.releaseJoinCatalog(collections)
				return query.Cursor{}, 0, missingTableDependency(
					dependency.name, dependency.pos, false,
				)
			}
			if table.meta.isUnpopulatedMatView() {
				c.releaseJoinCatalog(collections)
				return query.Cursor{}, 0, fmt.Errorf(
					"%w: %q; run REFRESH MATERIALIZED VIEW to populate it",
					ErrMaterializedViewNotPopulated, dependency.name,
				)
			}
			collections = append(collections, durable.NamedTable{
				Name: dependency.name, Table: table.collection,
			})
		}
		if err := durable.SnapshotTablesIntoContext(
			ctx, &c.joinSnapshot, collections,
		); err != nil {
			c.releaseJoinCatalog(collections)
			return query.Cursor{}, 0, err
		}
		c.releaseJoinCatalog(collections)
		var (
			cursor   query.Cursor
			retained int64
			err      error
		)
		if statement.UsesDirectCatalogExecution() {
			cursor, retained, err = statement.RunIntermediateInto(
				&c.exec,
				query.FromFileDatabase(c.joinSnapshot, statement.Table()),
				args,
			)
		} else {
			var source query.Source
			source, err = c.materializeDurableJoinSource(
				ctx, &c.joinSnapshot, statement.Table(), plan.dependencies,
			)
			if err == nil {
				cursor, retained, err = statement.RunIntermediateInto(
					&c.exec, source, args,
				)
			}
		}
		closeErr := c.joinSnapshot.Close()
		if err != nil || closeErr != nil {
			return query.Cursor{}, 0, errors.Join(err, closeErr)
		}
		return cursor, retained, nil
	}
	table := c.db.tables[statement.Table()]
	if table == nil {
		return query.Cursor{}, 0, missingTableDependency(
			statement.Table(),
			insertSourceDependencyPosition(plan, statement.Table()), false,
		)
	}
	if table.meta.isUnpopulatedMatView() {
		return query.Cursor{}, 0, fmt.Errorf(
			"%w: %q; run REFRESH MATERIALIZED VIEW to populate it",
			ErrMaterializedViewNotPopulated, statement.Table(),
		)
	}
	if table.collection == nil {
		return statement.RunIntermediateInto(
			&c.exec, query.FromSnapshot(store.Snapshot{}), args,
		)
	}
	if err := table.collection.SnapshotInto(&c.insertSnapshot); err != nil {
		return query.Cursor{}, 0, err
	}
	cursor, retained, runErr := statement.RunIntermediateInto(
		&c.exec, query.FromFile(&c.insertSnapshot), args,
	)
	closeErr := c.insertSnapshot.Close()
	if runErr != nil || closeErr != nil {
		return query.Cursor{}, 0, errors.Join(runErr, closeErr)
	}
	return cursor, retained, nil
}

func insertSourceDependencyPosition(plan *insertSelectPlan, name string) int {
	if plan != nil {
		for i := range plan.dependencies {
			if plan.dependencies[i].name == name {
				return plan.dependencies[i].pos
			}
		}
		if plan.tree != nil && len(plan.tree.From) != 0 {
			return plan.tree.From[0].Pos
		}
	}
	return 0
}

func insertSelectSeenKeyBytesLen(encoded int) int64 {
	return int64(encoded) + int64(unsafe.Sizeof("")) + 8
}

type insertSelectStageAccount struct {
	budget          insertSelectIntermediateBudget
	sourceRootBytes int64
	active          bool
}

// stageInsertSelect evaluates the source against the transaction view that
// existed at statement entry, then resolves every fallible write decision into
// statement-local storage. applyResolvedMutations remains the only publication
// into the transaction overlay, so an error cannot expose a prefix even to the
// next statement in the same transaction.
func (t *tx) stageInsertSelect(
	ctx context.Context,
	statement *query.DMLStatement,
	args []any,
	state *txTable,
	plan *insertSelectPlan,
	dst []stagedTxMutation,
	account *insertSelectStageAccount,
	actionMeta *tableMeta,
	images *txTriggerImages,
) ([]stagedTxMutation, error) {
	if account == nil {
		return dst, errors.New(
			"vibedb: internal transaction INSERT SELECT account is nil",
		)
	}
	*account = insertSelectStageAccount{}
	cursor, sourceRetained, err := t.runInsertSource(ctx, plan, args)
	if err != nil {
		return dst, err
	}
	c := t.conn
	intermediate, err := newInsertSelectIntermediateBudget(
		c.exec.Options, sourceRetained,
	)
	if err != nil {
		return dst, err
	}
	sourceRootBytes := c.exec.Result.RetainedBytes()
	c.pointDocs.Reset()
	c.insertKeyRaw = c.insertKeyRaw[:0]
	if c.insertSeen == nil {
		c.insertSeen = make(map[string]struct{})
	} else {
		clear(c.insertSeen)
	}
	defer clear(c.insertSeen)
	scratch := c.pointRaw[:0]
	prospectiveDistinct := state.writes.count()
	prospectiveBytes := state.stagedBytes
	insert := statement.Tree().Insert
	conflictUpdate := insert.OnConflictUpdate
	placement := c.clusterBinding(insert.Table)
	var txTableMeta *tableMeta
	if state.incarnation != nil {
		txTableMeta = state.incarnation.meta
	} else if tbl := c.db.tables[insert.Table]; tbl != nil {
		txTableMeta = tbl.meta
	}
	if targetUniqueIdx, targetErr := resolveInsertConflictTarget(statement.SQL(), insert, txTableMeta); targetErr != nil {
		return dst, targetErr
	} else if targetUniqueIdx != nil {
		return dst, sqlast.NewFeatureNotSupportedError(
			statement.SQL(), insert.Pos,
			"non-primary-key ON CONFLICT target must execute through the unique-index conflict path",
		)
	}
	var rowDocBuf []byte
	var conflictCandidates []seedDocument
	cancellable := ctx.Done() != nil
	row := 0
	for {
		next, nextErr := cursor.NextWithCancel(c.exec.Options.Cancel)
		if nextErr != nil {
			c.pointRaw = scratch
			return dst, nextErr
		}
		if !next {
			break
		}
		if cancellable {
			if err := contextCheckpoint(ctx); err != nil {
				c.pointRaw = scratch
				return dst, err
			}
		}
		var document []byte
		if len(plan.fields) > 0 {
			rowDocBuf = plan.appendRow(rowDocBuf[:0], &cursor, state.limits.MaxDocumentBytes)
			document = append([]byte(nil), rowDocBuf...)
		} else {
			cell := cursor.Cell(0)
			if cell.Kind() != query.TypeJSON {
				c.pointRaw = scratch
				return dst, &query.InsertSelectShapeError{
					Pos: insertSelectOutputPosition(insert), Columns: 1,
					Type: cell.Kind(), Row: row,
				}
			}
			document = cell.Payload()
		}
		document, err = applyColumnDefaultsAndIdentity(
			document, txTableMeta, state.limits.MaxDocumentBytes, InsertedColumns{Overriding: insert.Overriding, Columns: insert.Columns}, c.exprEnv(&c.seqSession),
		)
		if err != nil {
			c.pointRaw = scratch
			return dst, err
		}
		if actionMeta != nil {
			document, err = rewriteTriggerRow(actionMeta, document, false, state.limits.MaxDocumentBytes)
			if err != nil {
				c.pointRaw = scratch
				return dst, err
			}
		}
		if txTableMeta != nil {
			if err := validateAfterBeforeRow(txTableMeta, document, t.conn.sqlClock()); err != nil {
				c.pointRaw = scratch
				return dst, err
			}
		}
		if err := validateDocumentWithIntermediateBudget(
			state.schema, document, state.limits.MaxDocumentBytes,
			&state.validationTape, &intermediate,
		); err != nil {
			c.pointRaw = scratch
			return dst, err
		}
		keyStart := len(c.insertKeyRaw)
		var key string
		var keyCharge int64
		if state.incarnation != nil && len(state.incarnation.primaries) > 1 {
			c.insertKeyRaw, key, keyCharge, err = appendTableDocumentKeyBudgeted(
				c.insertKeyRaw, document, state.incarnation,
				state.limits.MaxKeyBytes, &intermediate,
			)
		} else {
			c.insertKeyRaw, key, keyCharge, err = appendDocumentKeyBudgeted(
				c.insertKeyRaw, document, state.primaryKey,
				state.primary, state.limits.MaxKeyBytes, &intermediate,
			)
		}
		if err != nil {
			c.pointRaw = scratch
			return dst, err
		}
		if _, duplicate := c.insertSeen[key]; duplicate {
			c.insertKeyRaw = c.insertKeyRaw[:keyStart]
			intermediate.release(keyCharge)
			if insert.OnConflictDoNothing {
				row++
				continue
			}
			if conflictUpdate != nil {
				c.pointRaw = scratch
				return dst, fmt.Errorf(
					"%w: candidate key %q appears twice in one SELECT source",
					ErrUpsertCardinality, key,
				)
			}
			c.pointRaw = scratch
			return dst, fmt.Errorf(
				"%w: %q appears twice in one SELECT source",
				ErrDuplicatePrimaryKey, key,
			)
		}
		c.insertSeen[key] = struct{}{}
		if conflictUpdate != nil {
			if err := intermediate.admit(insertSelectStagedRowBytesFor(
				document, key, state.validationTape,
				int64(unsafe.Sizeof(seedDocument{})),
			)); err != nil {
				c.pointRaw = scratch
				return dst, err
			}
			conflictCandidates = append(conflictCandidates, seedDocument{
				key: strings.Clone(key), document: bytes.Clone(document),
			})
			row++
			continue
		}
		var found bool
		found, err = state.contains(key)
		if err != nil {
			c.pointRaw = scratch
			return dst, err
		}
		if found {
			if insert.OnConflictDoNothing {
				row++
				continue
			}
			c.pointRaw = scratch
			return dst, fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, key)
		}
		nextDistinct := prospectiveDistinct
		nextBytes := prospectiveBytes
		if previous, present := state.writes.get(key); present {
			nextBytes -= len(key) + len(previous.document())
		} else {
			nextDistinct++
		}
		if nextDistinct > state.limits.MaxBatchDocuments {
			c.pointRaw = scratch
			return dst, fmt.Errorf(
				"%w: INSERT SELECT would bring table %q above %d transaction keys: %w",
				ErrTransactionTooLarge, insert.Table,
				state.limits.MaxBatchDocuments, durable.ErrBatchTooLarge,
			)
		}
		if len(key) > state.limits.MaxBatchBytes-nextBytes ||
			len(document) > state.limits.MaxBatchBytes-nextBytes-len(key) {
			c.pointRaw = scratch
			return dst, fmt.Errorf(
				"%w: INSERT SELECT exceeds the %d-byte transaction batch limit for table %q: %w",
				ErrTransactionTooLarge, state.limits.MaxBatchBytes,
				insert.Table, durable.ErrBatchTooLarge,
			)
		}
		if err := intermediate.admit(insertSelectStagedRowBytesFor(
			document, key, state.validationTape,
			int64(unsafe.Sizeof(stagedTxMutation{})),
		)); err != nil {
			c.pointRaw = scratch
			return dst, err
		}
		ordinal, appendErr := c.pointDocs.Append(document)
		if appendErr != nil {
			c.pointRaw = scratch
			return dst, appendErr
		}
		dst = append(dst, stagedTxMutation{
			key: key, document: c.pointDocs.DocAt(ordinal).Src,
		})
		prospectiveDistinct = nextDistinct
		prospectiveBytes = nextBytes + len(key) + len(document)
		row++
	}
	if conflictUpdate != nil {
		var extractKey func([]byte) (string, error)
		if !isSyntheticRowID(state.primaryKey) {
			extractKey = func(doc []byte) (string, error) {
				if state.incarnation != nil {
					return tableDocumentKey(state.incarnation, doc, state.limits.MaxKeyBytes)
				}
				return documentKey(doc, state.primaryKey, state.primary, state.limits.MaxKeyBytes)
			}
		}
		for i := range conflictCandidates {
			if cancellable {
				if err := contextCheckpoint(ctx); err != nil {
					c.pointRaw = scratch
					return dst, err
				}
			}
			cand := conflictCandidates[i]
			t.trackSerializablePointRead(state, cand.key)
			var found bool
			scratch, found, err = state.appendRaw(scratch[:0], cand.key)
			if err != nil {
				c.pointRaw = scratch
				return dst, err
			}
			finalDocument := cand.document
			if found {
				var matched bool
				finalDocument, matched, err = c.resolveConflictUpdateDocument(
					statement, insert.Table, cand.key, scratch, cand.document, args,
					state.schema, txTableMeta, state.limits, &state.validationTape, extractKey,
					actionMeta != nil,
				)
				if err != nil {
					c.pointRaw = scratch
					return dst, err
				}
				if !matched {
					continue
				}
			}
			nextDistinct := prospectiveDistinct
			nextBytes := prospectiveBytes
			if previous, present := state.writes.get(cand.key); present {
				nextBytes -= len(cand.key) + len(previous.document())
			} else {
				nextDistinct++
			}
			if nextDistinct > state.limits.MaxBatchDocuments {
				c.pointRaw = scratch
				return dst, fmt.Errorf(
					"%w: INSERT SELECT would bring table %q above %d transaction keys: %w",
					ErrTransactionTooLarge, insert.Table,
					state.limits.MaxBatchDocuments, durable.ErrBatchTooLarge,
				)
			}
			if len(cand.key) > state.limits.MaxBatchBytes-nextBytes ||
				len(finalDocument) > state.limits.MaxBatchBytes-nextBytes-len(cand.key) {
				c.pointRaw = scratch
				return dst, fmt.Errorf(
					"%w: INSERT SELECT exceeds the %d-byte transaction batch limit for table %q: %w",
					ErrTransactionTooLarge, state.limits.MaxBatchBytes,
					insert.Table, durable.ErrBatchTooLarge,
				)
			}
			if images != nil {
				old, rowEvent := []byte(nil), sqlast.TriggerInsert
				if found {
					old, rowEvent = scratch, sqlast.TriggerUpdate
				}
				if err := images.addEvent(old, rowEvent, state.limits.MaxBatchBytes); err != nil {
					c.pointRaw = scratch
					return dst, err
				}
			}
			ordinal, appendErr := c.pointDocs.Append(finalDocument)
			if appendErr != nil {
				c.pointRaw = scratch
				return dst, appendErr
			}
			dst = append(dst, stagedTxMutation{
				key: cand.key, document: c.pointDocs.DocAt(ordinal).Src,
			})
			prospectiveDistinct = nextDistinct
			prospectiveBytes = nextBytes + len(cand.key) + len(finalDocument)
		}
	}
	c.pointRaw = scratch
	if err := c.routeInsertStagedWithBinding(placement, dst); err != nil {
		return dst, err
	}
	account.budget = intermediate
	account.sourceRootBytes = sourceRootBytes
	account.active = true
	return dst, nil
}

func (t *tx) runInsertSource(
	ctx context.Context,
	plan *insertSelectPlan,
	args []any,
) (query.Cursor, int64, error) {
	if plan == nil || plan.statement == nil {
		return query.Cursor{}, 0, errors.New(
			"vibedb: INSERT SELECT has no prepared transaction source plan",
		)
	}
	statement := plan.statement
	if n := statement.NumParams(); len(args) > n {
		args = args[:n]
	}
	if plan.snapshot != nil {
		return statement.RunIntermediateInto(&t.conn.exec, *plan.snapshot, args)
	}
	if sourceIndependentStatement(statement) {
		return statement.RunIntermediateInto(&t.conn.exec, query.Source{}, args)
	}
	requiresCatalog := statement.RequiresCatalog()
	if requiresCatalog {
		for _, dependency := range plan.dependencies {
			if st := t.tables[dependency.name]; st != nil && st.incarnation != nil &&
				st.incarnation.meta.isUnpopulatedMatView() {
				return query.Cursor{}, 0, fmt.Errorf(
					"%w: %q; run REFRESH MATERIALIZED VIEW to populate it",
					ErrMaterializedViewNotPopulated, dependency.name,
				)
			}
		}
		source, err := t.conn.materializeTransactionJoinSource(
			ctx, t, statement.Table(), plan.dependencies,
		)
		if err != nil {
			return query.Cursor{}, 0, err
		}
		return statement.RunIntermediateInto(&t.conn.exec, source, args)
	}
	if st := t.tables[statement.Table()]; st != nil && st.incarnation != nil &&
		st.incarnation.meta.isUnpopulatedMatView() {
		return query.Cursor{}, 0, fmt.Errorf(
			"%w: %q; run REFRESH MATERIALIZED VIEW to populate it",
			ErrMaterializedViewNotPopulated, statement.Table(),
		)
	}
	source, err := t.querySource(statement.Table())
	if err != nil {
		pos := insertSourceDependencyPosition(plan, statement.Table())
		if errors.Is(err, ErrTableNotFound) {
			return query.Cursor{}, 0, missingTableDependency(
				statement.Table(), pos, true,
			)
		}
		return query.Cursor{}, 0, err
	}
	return statement.RunIntermediateInto(&t.conn.exec, source, args)
}

// uniqueInsertSelectMatcher tracks secondary UNIQUE conflict arbitration during
// INSERT ... SELECT ... ON CONFLICT (unique_col) DO NOTHING.
type uniqueInsertSelectMatcher struct {
	t           *table
	compiledIdx compiledUniqueIndex
	snapshot    *durable.Snapshot
	workspace   durable.IndexWorkspace
	masks       []store.Mask
	tupleArena  []byte
	seenUnique  map[string]struct{}
	docScratch  []byte
}

func newUniqueInsertSelectMatcher(
	t *table,
	targetIdx *indexMeta,
) (*uniqueInsertSelectMatcher, error) {
	if targetIdx == nil {
		return nil, nil
	}
	compiledIdx, err := compileSingleUniqueIndex(targetIdx)
	if err != nil {
		return nil, err
	}
	m := &uniqueInsertSelectMatcher{
		t:           t,
		compiledIdx: compiledIdx,
		seenUnique:  make(map[string]struct{}),
	}
	if t.collection != nil {
		snap, err := t.collection.Snapshot()
		if err != nil {
			return nil, err
		}
		m.snapshot = snap
	}
	return m, nil
}

func (m *uniqueInsertSelectMatcher) close() {
	if m == nil {
		return
	}
	m.workspace.Release()
	if m.snapshot != nil {
		_ = m.snapshot.Close()
		m.snapshot = nil
	}
}

// shouldSkipRow reports whether document conflicts on the target secondary
// UNIQUE index (in either the current SELECT batch or the pre-statement
// snapshot) and therefore must be skipped by ON CONFLICT (unique_col) DO NOTHING.
func (m *uniqueInsertSelectMatcher) shouldSkipRow(
	ctx context.Context,
	document []byte,
	maxKeyBytes int,
) (bool, error) {
	if m == nil {
		return false, nil
	}
	var tupleBuf [128]byte
	tuple, present, err := appendUniqueTupleKey(tupleBuf[:0], document, m.compiledIdx)
	if err != nil {
		return false, err
	}
	if !present {
		return false, nil
	}
	if _, dup := m.seenUnique[string(tuple)]; dup {
		return true, nil
	}
	if m.snapshot != nil {
		_, _, found, err := findUniqueConflictRowLocked(
			ctx, m.t, m.snapshot, m.compiledIdx, document, tuple,
			&m.workspace, &m.masks, m.docScratch[:0], maxKeyBytes,
		)
		if err != nil {
			return false, err
		}
		if found {
			return true, nil
		}
	}
	start := len(m.tupleArena)
	m.tupleArena = append(m.tupleArena, tuple...)
	m.seenUnique[byteview.String(m.tupleArena[start:len(m.tupleArena):len(m.tupleArena)])] = struct{}{}
	return false, nil
}
