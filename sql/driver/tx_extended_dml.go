package driver

import (
	"bytes"
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"math/bits"
	"strings"

	"github.com/thesyncim/vibedb/ext"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// tryExecExtendedMutationNoReturningContext intercepts transactional
// UPDATE ... FROM, DELETE ... USING, and secondary-UNIQUE INSERT ... ON CONFLICT
// (unique_col[, ...]) mutations before the core single-table / PK-only tx path.
func (t *tx) tryExecExtendedMutationNoReturningContext(
	ctx context.Context,
	prepared *stmt,
	args []any,
) (bool, sqldriver.Result, error) {
	if t == nil || prepared == nil || prepared.mutation == nil {
		return false, nil, nil
	}
	res, handled, err := t.tryExecExtendedMutationCore(ctx, prepared, args, nil, nil)
	return handled, res, err
}

// tryExecExtendedMutationReturningContext intercepts transactional
// UPDATE ... FROM ... RETURNING, DELETE ... USING ... RETURNING, and
// secondary-UNIQUE INSERT ... ON CONFLICT ... RETURNING mutations.
func (t *tx) tryExecExtendedMutationReturningContext(
	ctx context.Context,
	prepared *stmt,
	args []any,
) (bool, query.Cursor, error) {
	if t == nil || prepared == nil || prepared.mutation == nil {
		return false, query.Cursor{}, nil
	}
	var cursor query.Cursor
	_, handled, err := t.tryExecExtendedMutationCore(ctx, prepared, args, prepared.query, &cursor)
	return handled, cursor, err
}

func (t *tx) tryExecExtendedMutationCore(
	ctx context.Context,
	prepared *stmt,
	args []any,
	returning *query.Statement,
	returned *query.Cursor,
) (sqldriver.Result, bool, error) {
	statement := prepared.mutation
	if statement.JoinFilter() != nil &&
		(statement.Kind() == query.DMLUpdate || statement.Kind() == query.DMLDelete) {
		res, err := t.execTxJoinMutationContext(ctx, prepared, args, returning, returned)
		return res, true, err
	}
	if statement.Kind() == query.DMLInsert {
		tree := statement.Tree().Insert
		if tree != nil && (tree.ConflictTarget != nil || len(tree.ConflictTargets) != 0) {
			if t.isSecondaryUniqueConflictTarget(statement.SQL(), tree) {
				res, err := t.execTxInsertUniqueConflictContext(ctx, prepared, args, returning, returned)
				return res, true, err
			}
		}
	}
	return nil, false, nil
}

// isSecondaryUniqueConflictTarget checks (using transaction or catalog metadata)
// whether an INSERT ON CONFLICT clause targets a non-PK column set.
func (t *tx) isSecondaryUniqueConflictTarget(source string, tree *sqlast.InsertStmt) bool {
	if t == nil || tree == nil || (tree.ConflictTarget == nil && len(tree.ConflictTargets) == 0) {
		return false
	}
	var meta *tableMeta
	if st := t.tables[tree.Table]; st != nil && st.incarnation != nil {
		meta = st.incarnation.meta
	}
	if meta == nil && t.ddl != nil {
		if tbl, ok := t.shadowTableLocked(tree.Table); ok && tbl != nil {
			meta = tbl.meta
		}
	}
	if meta == nil && t.conn != nil && t.conn.db != nil {
		t.conn.db.mu.RLock()
		if tbl := t.conn.db.tables[tree.Table]; tbl != nil {
			meta = tbl.meta
		}
		t.conn.db.mu.RUnlock()
	}
	if meta == nil {
		return false
	}
	idx, err := resolveInsertConflictTarget(source, tree, meta)
	return err == nil && idx != nil
}

// prepareTxExtendedMutation begins an extended mutation. Temporary tables
// the statement reads are outside the transaction view.
func (t *tx) prepareTxExtendedMutation(
	ctx context.Context,
	prepared *stmt,
) (string, *txTable, error) {
	statement := prepared.mutation
	ctx = withCooperativeCancellation(ctx, t.conn.exec.Options.Cancel)
	if err := contextCheckpoint(ctx); err != nil {
		return "", nil, err
	}
	if t.done {
		return "", nil, errors.New("vibedb: transaction is finished")
	}
	if err := t.conn.requireDirectWriteAllowed(); err != nil {
		return "", nil, err
	}
	if t.refusesWrites() {
		return "", nil, ErrReadOnlyTransaction
	}
	if err := prepared.validateTransactionViewDependencies(); err != nil {
		return "", nil, err
	}
	if err := t.validateViewTableTarget(statement.Tree()); err != nil {
		return "", nil, err
	}
	dependencies := t.conn.durableDependencies(prepared.dependencies)
	if err := t.beginMutationStatementOver(ctx, statement, prepared, dependencies); err != nil {
		return "", nil, err
	}
	tableName := statement.Table()
	state, ok := t.tables[tableName]
	if !ok {
		return "", nil, fmt.Errorf(
			"%w: %q was not present when the transaction began",
			ErrTableNotFound, tableName,
		)
	}
	if !t.shadowTableExists(tableName) {
		return "", nil, fmt.Errorf("%w: %q", ErrTableNotFound, tableName)
	}
	return tableName, state, nil
}

// beginTxExtendedTriggers fires the BEFORE statement triggers of an extended
// mutation. The outermost statement opens the undo boundary that covers every
// action of its trigger tree; finish closes it.
func (t *tx) beginTxExtendedTriggers(ctx context.Context, triggers *dmlTriggers) (finish func(error) error, err error) {
	finish = func(err error) error { return err }
	if !triggers.beforeStatement {
		return finish, nil
	}
	if t.conn.triggerDepth == 0 {
		if err := t.savepoint(triggerMark); err != nil {
			return finish, err
		}
		finish = func(err error) error { return finishTriggerMark(t, err) }
	}
	return finish, triggers.fireBefore(ctx)
}

func (t *tx) execTxJoinMutationContext(
	ctx context.Context,
	prepared *stmt,
	args []any,
	returning *query.Statement,
	returned *query.Cursor,
) (sqldriver.Result, error) {
	return t.execTxJoinMutation(ctx, prepared, args, returning, returned, nil)
}

// joinedRows runs a mutation's join filter over the rows it may read. The
// cursor's first cell is the target row; the assignments follow.
type joinedRows func() (query.Cursor, error)

// execTxJoinMutation applies a join-selected UPDATE or DELETE. rows selects
// the target rows when the filter reads relations outside the transaction
// view, such as temporary tables; nil reads the transaction view.
func (t *tx) execTxJoinMutation(
	ctx context.Context,
	prepared *stmt,
	args []any,
	returning *query.Statement,
	returned *query.Cursor,
	rows joinedRows,
) (_ sqldriver.Result, resultErr error) {
	ctx = withCooperativeCancellation(ctx, t.conn.exec.Options.Cancel)
	tableName, state, err := t.prepareTxExtendedMutation(ctx, prepared)
	if err != nil {
		return nil, err
	}
	statement := prepared.mutation
	jf := statement.JoinFilter()
	event := sqlast.TriggerUpdate
	if statement.Kind() == query.DMLDelete {
		event = sqlast.TriggerDelete
	}
	triggers, actions := txStatementTriggers(prepared, state, event, false)
	var images txTriggerImages
	limits := state.limits

	var txMeta *tableMeta
	if state.incarnation != nil {
		txMeta = state.incarnation.meta
	}

	var filterTree *sqlast.SelectStmt
	if statement.Kind() == query.DMLUpdate {
		assignments := statement.Tree().Update.Assignments
		if err := validateDeclaredColumnAssignments(tableName, txMeta, assignments); err != nil {
			return nil, err
		}
		if err := validateColumnAssignmentBindings(assignments, args); err != nil {
			return nil, err
		}
		if err := statement.ValidateUpdateExpressionBindings(args); err != nil {
			return nil, err
		}
		if err := t.conn.routeDelete(statement, args); err != nil {
			return nil, err
		}
		filterTree = statement.Tree().Update.Filter
	} else {
		if err := t.conn.routeDelete(statement, args); err != nil {
			return nil, err
		}
		filterTree = statement.Tree().Delete.Filter
	}

	if actions {
		finish, err := t.beginTxExtendedTriggers(ctx, &triggers)
		defer func() { resultErr = finish(resultErr) }()
		if err != nil {
			return nil, err
		}
	}
	if rows == nil {
		rows = func() (query.Cursor, error) {
			deps := appendSelectScalarSubqueryDependencies(
				selectExecutablePhysicalDependencies(filterTree), filterTree,
			)
			source, err := t.conn.materializeTransactionJoinSource(ctx, t, jf.Table(), deps)
			if err != nil {
				return query.Cursor{}, err
			}
			return runMutationJoin(jf, &t.conn.exec, source, args, state.incarnation)
		}
	}
	cursor, err := rows()
	if err != nil {
		return nil, err
	}

	clear(t.staged)
	staged := t.staged[:0]
	defer func() {
		clear(staged)
		t.staged = staged[:0]
	}()

	seen := make(map[string]struct{})
	var keys []string

	if statement.Kind() == query.DMLDelete {
		for cursor.Next() {
			if err := contextCheckpoint(ctx); err != nil {
				return nil, err
			}
			key, err := txJoinedTargetKey(state, &cursor, limits.MaxKeyBytes)
			if err != nil {
				return nil, err
			}
			if _, dup := seen[key]; dup {
				continue
			}
			seen[key] = struct{}{}
			if actions {
				old := cursor.Cell(0).Payload()
				if _, err := rewriteTriggerImagesInto(nil, triggers.meta, nil, old, event, limits.MaxDocumentBytes); err != nil {
					return nil, err
				}
				if triggers.afterRows || triggers.afterStatement && returning != nil {
					if err := images.add(old, limits.MaxBatchBytes); err != nil {
						return nil, err
					}
				}
			}
			keys = append(keys, key)
			staged = append(staged, stagedTxMutation{key: key, remove: true})
		}
		if err := t.consumePrimaryMutationGuard(tableName, keys); err != nil {
			return nil, err
		}
		return t.commitTxExtendedStagedTail(ctx, prepared, tableName, state, staged, returning, returned, nil, triggersIf(actions, &triggers), &images)
	}

	// DMLUpdate (UPDATE ... FROM)
	var joined joinedReturning
	assignments := statement.Tree().Update.Assignments
	var patchBuf [8]jsonObjectPatch
	patches := patchBuf[:0]
	if len(assignments) > len(patchBuf) {
		patches = make([]jsonObjectPatch, len(assignments))
	} else {
		patches = patchBuf[:len(assignments)]
	}
	var routeScratch []byte
	for cursor.Next() {
		if err := contextCheckpoint(ctx); err != nil {
			return nil, err
		}
		oldDoc := cursor.Cell(0).Payload()
		key, err := txJoinedTargetKey(state, &cursor, limits.MaxKeyBytes)
		if err != nil {
			return nil, err
		}
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		for i, a := range assignments {
			cell := cursor.Cell(1 + i)
			val := cell.JSON()
			if cell.IsNull() || len(val) == 0 {
				val = jsonNullBytes
			} else if cell.Kind() == query.TypeNumber {
				if integer, ok := canonicalComputedInteger(val, limits.MaxDocumentBytes); ok {
					val = integer
				}
			}
			patches[i] = jsonObjectPatch{
				column: a.Column,
				value:  val,
			}
		}
		patched, err := patchJSONObject(oldDoc, patches, limits.MaxDocumentBytes)
		if err != nil {
			return nil, err
		}
		patched, err = applyUpdateAssignmentDefaults(
			patched, assignments, txMeta, limits.MaxDocumentBytes, t.conn.exprEnv(&t.conn.seqSession),
		)
		if err != nil {
			return nil, err
		}
		if actions {
			if triggers.afterRows {
				if err := images.add(oldDoc, limits.MaxBatchBytes); err != nil {
					return nil, err
				}
			}
			patched, err = rewriteTriggerImagesInto(nil, triggers.meta, patched, oldDoc, event, limits.MaxDocumentBytes)
			if err != nil {
				return nil, err
			}
		}
		patched, err = applyGeneratedColumns(patched, txMeta, limits.MaxDocumentBytes, false)
		if err != nil {
			return nil, err
		}
		if err := validateDocument(
			state.schema, patched, limits.MaxDocumentBytes, &state.validationTape,
		); err != nil {
			return nil, err
		}
		if err := validateAfterBeforeRow(txMeta, patched, t.conn.sqlClock()); err != nil {
			return nil, err
		}
		routeScratch, err = t.conn.routeUpdateInto(statement, args, patched, routeScratch[:0])
		if err != nil {
			return nil, err
		}
		if txMeta == nil || !isSyntheticRowID(txMeta.PrimaryKey) {
			newKey, err := txTableDocumentKey(state, patched, limits.MaxKeyBytes)
			if err != nil {
				return nil, err
			}
			if newKey != key {
				return nil, fmt.Errorf(
					"%w: replacement key %q does not match selected key %q",
					ErrUpdatePrimaryKey, newKey, key,
				)
			}
		}
		keys = append(keys, key)
		joined.capture(&cursor, statement.Tree().Update)
		staged = append(staged, stagedTxMutation{key: key, document: patched})
	}
	if err := t.consumePrimaryMutationGuard(tableName, keys); err != nil {
		return nil, err
	}
	return t.commitTxExtendedStagedTail(ctx, prepared, tableName, state, staged, returning, returned, &joined, triggersIf(actions, &triggers), &images)
}

// admitStagedMutations checks that one statement's staged rows keep the
// table's transaction write set within its document and byte limits.
func (t *tx) admitStagedMutations(tableName string, state *txTable, staged []stagedTxMutation) error {
	limits := state.limits
	limit := limits.MaxBatchDocuments
	distinct := state.highWaterKeys
	if distinct < state.writes.count() {
		distinct = state.writes.count()
	}
	for _, mutation := range staged {
		if _, present := state.writes.get(mutation.key); !present {
			distinct++
		}
	}
	if distinct > limit {
		return fmt.Errorf(
			"%w: statement would bring table %q to %d distinct keys, limit %d: %w",
			ErrTransactionTooLarge, tableName, distinct, limit, durable.ErrBatchTooLarge,
		)
	}
	stagedBytes := state.highWaterBytes
	if stagedBytes < state.stagedBytes {
		stagedBytes = state.stagedBytes
	}
	probeBytes := state.stagedBytes
	for _, mutation := range staged {
		if previous, ok := state.writes.get(mutation.key); ok {
			probeBytes -= len(mutation.key) + len(previous.document())
		}
		probeBytes += len(mutation.key) + len(mutation.document)
		if probeBytes > stagedBytes {
			stagedBytes = probeBytes
		}
		if stagedBytes > limits.MaxBatchBytes {
			return fmt.Errorf(
				"%w: statement would stage %d key/document bytes for table %q, limit %d: %w",
				ErrTransactionTooLarge, stagedBytes, tableName,
				limits.MaxBatchBytes, durable.ErrBatchTooLarge,
			)
		}
	}
	return nil
}

func triggersIf(actions bool, triggers *dmlTriggers) *dmlTriggers {
	if !actions {
		return nil
	}
	return triggers
}

func (t *tx) execTxInsertUniqueConflictContext(
	ctx context.Context,
	prepared *stmt,
	args []any,
	returning *query.Statement,
	returned *query.Cursor,
) (_ sqldriver.Result, resultErr error) {
	ctx = withCooperativeCancellation(ctx, t.conn.exec.Options.Cancel)
	tableName, state, err := t.prepareTxExtendedMutation(ctx, prepared)
	if err != nil {
		return nil, err
	}
	statement := prepared.mutation
	tree := statement.Tree().Insert
	limits := state.limits

	var txMeta *tableMeta
	if state.incarnation != nil {
		txMeta = state.incarnation.meta
	}
	targetUniqueIdx, err := resolveInsertConflictTarget(statement.SQL(), tree, txMeta)
	if err != nil {
		return nil, err
	}
	if targetUniqueIdx == nil ||
		t.insertSelectStreamable(statement, prepared, state, returning, nil) {
		// Target resolved to PK after refresh, or an INSERT ... SELECT
		// that streams with its own arbiter: the standard tx path.
		return t.execMutationCore(ctx, statement, args, returning, returned, prepared)
	}
	conflictUpdate := tree.OnConflictUpdate
	if conflictUpdate != nil {
		if err := validateUpsertConflictAction(
			tableName, mutationTargetRelation(tableName, tree.Alias), txMeta, conflictUpdate,
		); err != nil {
			return nil, err
		}
		if err := validateColumnAssignmentBindings(conflictUpdate.Assignments, args); err != nil {
			return nil, err
		}
		if err := statement.ValidateConflictUpdateExpressionBindings(args); err != nil {
			return nil, err
		}
	}
	compiledIdx, err := compileSingleUniqueIndex(targetUniqueIdx)
	if err != nil {
		return nil, err
	}
	triggers, actions := txStatementTriggers(prepared, state, sqlast.TriggerInsert, conflictUpdate != nil)
	var images txTriggerImages
	if actions {
		finish, err := t.beginTxExtendedTriggers(ctx, &triggers)
		defer func() { resultErr = finish(resultErr) }()
		if err != nil {
			return nil, err
		}
	}

	var candidates []seedDocument
	if prepared.insertSource != nil {
		cursor, sourceRetained, srcErr := t.runInsertSource(ctx, prepared.insertSource, args)
		if srcErr != nil {
			return nil, srcErr
		}
		intermediate, budgetErr := newInsertSelectIntermediateBudget(t.conn.exec.Options, sourceRetained)
		if budgetErr != nil {
			return nil, budgetErr
		}
		var extMgr *ext.Manager
		var customFuncs *wasmFuncRegistry
		if t.conn.db != nil {
			extMgr = t.conn.db.extensions
			customFuncs = t.conn.db.wasmFuncs
		}
		var rowDocBuf []byte
		seenPK := make(map[string]struct{})
		candidateBytes := 0
		row := 0
		for {
			next, nextErr := cursor.NextWithCancel(t.conn.exec.Options.Cancel)
			if nextErr != nil {
				return nil, nextErr
			}
			if !next {
				break
			}
			if err := contextCheckpoint(ctx); err != nil {
				return nil, err
			}
			var document []byte
			if len(prepared.insertSource.fields) > 0 {
				rowDocBuf = prepared.insertSource.appendRow(rowDocBuf[:0], &cursor, limits.MaxDocumentBytes)
				document = bytes.Clone(rowDocBuf)
			} else {
				cell := cursor.Cell(0)
				if cell.Kind() != query.TypeJSON {
					return nil, &query.InsertSelectShapeError{
						Pos: insertSelectOutputPosition(tree), Columns: 1,
						Type: cell.Kind(), Row: row,
					}
				}
				document = bytes.Clone(cell.Payload())
			}
			document, err = applyColumnDefaultsAndIdentityOnly(
				document, txMeta, limits.MaxDocumentBytes, tree.Overriding, t.conn.exprEnv(&t.conn.seqSession),
			)
			if err != nil {
				return nil, err
			}
			document, err = applyGeneratedColumnsWithRuntime(
				document, txMeta, limits.MaxDocumentBytes, true, extMgr, customFuncs,
			)
			if err != nil {
				return nil, err
			}
			if actions {
				document, err = rewriteTriggerRow(triggers.meta, document, false, limits.MaxDocumentBytes)
				if err != nil {
					return nil, err
				}
			}
			if err := validateDocumentWithIntermediateBudget(
				state.schema, document, limits.MaxDocumentBytes, &state.validationTape, &intermediate,
			); err != nil {
				return nil, err
			}
			if txMeta != nil {
				if err := validateAfterBeforeRow(txMeta, document, t.conn.sqlClock()); err != nil {
					return nil, err
				}
			}
			var key string
			if state.incarnation != nil && len(state.incarnation.primaries) > 1 {
				key, err = tableDocumentKey(state.incarnation, document, limits.MaxKeyBytes)
			} else {
				key, err = documentKey(document, state.primaryKey, state.primary, limits.MaxKeyBytes)
			}
			if err != nil {
				return nil, err
			}
			if !isSyntheticRowID(state.primaryKey) {
				if _, dupPK := seenPK[key]; dupPK {
					return nil, fmt.Errorf("%w: %q appears twice in one SELECT source", ErrDuplicatePrimaryKey, key)
				}
				seenPK[key] = struct{}{}
			}
			if len(candidates) >= limits.MaxBatchDocuments {
				return nil, fmt.Errorf(
					"vibedb: INSERT SELECT admits more than %d documents: %w",
					limits.MaxBatchDocuments, durable.ErrBatchTooLarge,
				)
			}
			if len(key) > limits.MaxBatchBytes-candidateBytes ||
				len(document) > limits.MaxBatchBytes-candidateBytes-len(key) {
				return nil, fmt.Errorf(
					"vibedb: INSERT exceeds the %d-byte durable batch limit: %w",
					limits.MaxBatchBytes, durable.ErrBatchTooLarge,
				)
			}
			candidateBytes += len(key) + len(document)
			candidates = append(candidates, seedDocument{key: strings.Clone(key), document: document})
			row++
		}
	} else {
		candidates = make([]seedDocument, 0, len(tree.Rows))
		var seenPK map[string]struct{}
		if len(tree.Rows) > 1 {
			seenPK = make(map[string]struct{}, len(tree.Rows))
		}
		candidateBytes := 0
		for i := range tree.Rows {
			if err := contextCheckpoint(ctx); err != nil {
				return nil, err
			}
			document, key, err := resolveInsertRow(
				statement, tree, &tree.Rows[i], args,
				txMeta, state.primary, limits, t.conn.exprEnv(&t.conn.seqSession),
			)
			if err == nil && state.incarnation != nil && len(state.incarnation.primaries) > 1 {
				key, err = tableDocumentKey(state.incarnation, document, limits.MaxKeyBytes)
			}
			if err != nil {
				return nil, err
			}
			if actions {
				document, err = rewriteTriggerRow(triggers.meta, document, false, limits.MaxDocumentBytes)
				if err != nil {
					return nil, err
				}
			}
			if err := validateDocument(
				state.schema, document, limits.MaxDocumentBytes, &state.validationTape,
			); err != nil {
				return nil, err
			}
			if err := validateAfterBeforeRow(txMeta, document, t.conn.sqlClock()); err != nil {
				return nil, err
			}
			if _, dupPK := seenPK[key]; dupPK {
				return nil, fmt.Errorf("%w: %q appears twice in one VALUES batch", ErrDuplicatePrimaryKey, key)
			}
			if seenPK != nil {
				seenPK[key] = struct{}{}
			}
			if len(key) > limits.MaxBatchBytes-candidateBytes ||
				len(document) > limits.MaxBatchBytes-candidateBytes-len(key) {
				return nil, fmt.Errorf(
					"vibedb: INSERT exceeds the %d-byte durable batch limit: %w",
					limits.MaxBatchBytes, durable.ErrBatchTooLarge,
				)
			}
			candidateBytes += len(key) + len(document)
			candidates = append(candidates, seedDocument{key: key, document: document})
		}
	}
	if err := t.conn.routeInsertSeeds(tableName, candidates); err != nil {
		return nil, err
	}

	// Determine whether compiledIdx is physically indexed in state.snapshot.
	snapHasIdx := false
	if state.snapshot != nil && !state.truncated &&
		(state.incarnation == nil || !state.incarnation.isColumnar()) {
		for _, info := range state.snapshot.AppendIndexes(nil) {
			if info.Name == compiledIdx.name {
				snapHasIdx = true
				break
			}
		}
	}

	clear(t.staged)
	staged := t.staged[:0]
	defer func() {
		clear(staged)
		t.staged = staged[:0]
	}()

	var workspace durable.IndexWorkspace
	defer workspace.Release()
	var masks []store.Mask
	var tupleBuf [128]byte
	var tupleArena []byte
	var seenUnique map[string]struct{}
	if len(candidates) > 1 {
		seenUnique = make(map[string]struct{}, len(candidates))
	}
	scratch := t.conn.pointRaw[:0]
	defer func() { t.conn.pointRaw = scratch[:0] }()

	for i := range candidates {
		if err := contextCheckpoint(ctx); err != nil {
			return nil, err
		}
		cand := candidates[i]
		tuple, present, tupleErr := appendUniqueTupleKey(tupleBuf[:0], cand.document, compiledIdx)
		if tupleErr != nil {
			return nil, tupleErr
		}
		if present && seenUnique != nil {
			if _, dup := seenUnique[string(tuple)]; dup {
				if tree.OnConflictDoNothing {
					continue
				}
				return nil, fmt.Errorf(
					"%w: ON CONFLICT DO UPDATE command cannot affect row a second time on unique index %q",
					ErrUpsertCardinality, targetUniqueIdx.Name,
				)
			}
			start := len(tupleArena)
			tupleArena = append(tupleArena, tuple...)
			seenUnique[byteview.String(tupleArena[start:len(tupleArena):len(tupleArena)])] = struct{}{}
		}

		var (
			existingKey string
			found       bool
		)
		if present {
			existingKey, scratch, found, err = findUniqueConflictRowInTxLocked(
				ctx, state, compiledIdx, cand.document, tuple, snapHasIdx,
				&workspace, &masks, scratch[:0], limits.MaxKeyBytes,
			)
			if err != nil {
				return nil, err
			}
		}

		if found {
			if tree.OnConflictDoNothing {
				continue
			}
			var extractKey func([]byte) (string, error)
			if !isSyntheticRowID(state.primaryKey) {
				extractKey = func(doc []byte) (string, error) {
					return txTableDocumentKey(state, doc, limits.MaxKeyBytes)
				}
			}
			finalDoc, matched, matErr := t.conn.resolveConflictUpdateDocument(
				statement, tableName, existingKey, scratch, cand.document, args,
				state.schema, txMeta, limits, &state.validationTape, extractKey,
				actions,
			)
			if matErr != nil {
				return nil, matErr
			}
			if !matched {
				continue
			}
			if actions && triggers.afterRows {
				if err := images.addEvent(scratch, sqlast.TriggerUpdate, limits.MaxBatchBytes); err != nil {
					return nil, err
				}
			}
			staged = append(staged, stagedTxMutation{key: existingKey, document: finalDoc})
			continue
		}

		// Non-conflicting on target unique index: PK conflict is NOT arbitrated
		// by this conflict target and must fail with ErrDuplicatePrimaryKey.
		var pkExists bool
		scratch, pkExists, err = state.appendRaw(scratch[:0], cand.key)
		if err != nil {
			return nil, err
		}
		if pkExists {
			return nil, fmt.Errorf("%w: %q already exists", ErrDuplicatePrimaryKey, cand.key)
		}
		if actions && triggers.afterRows {
			if err := images.addEvent(nil, sqlast.TriggerInsert, limits.MaxBatchBytes); err != nil {
				return nil, err
			}
		}
		staged = append(staged, stagedTxMutation{key: cand.key, document: cand.document})
	}

	return t.commitTxExtendedStagedTail(ctx, prepared, tableName, state, staged, returning, returned, nil, triggersIf(actions, &triggers), &images)
}

func findUniqueConflictRowInTxLocked(
	ctx context.Context,
	state *txTable,
	compiledIdx compiledUniqueIndex,
	document []byte,
	targetTuple []byte,
	snapHasIdx bool,
	workspace *durable.IndexWorkspace,
	masks *[]store.Mask,
	dstDoc []byte,
	maxKeyBytes int,
) (existingKey string, existingDoc []byte, found bool, err error) {
	var rowTupleBuf [128]byte
	// 1. Check uncommitted transaction overlay first (shadows snapshot).
	for wi := range state.writes.count() {
		k, m := state.writes.at(wi)
		if m.remove {
			continue
		}
		rowTuple, present, tupleErr := appendUniqueTupleKey(rowTupleBuf[:0], m.document(), compiledIdx)
		if tupleErr != nil {
			return "", dstDoc[:0], false, tupleErr
		}
		if present && bytes.Equal(rowTuple, targetTuple) {
			return k, append(dstDoc[:0], m.document()...), true, nil
		}
	}
	if state.snapshot == nil || state.truncated {
		return "", dstDoc[:0], false, nil
	}

	// 2. Probe physical index in snapshot (O(log N)), skipping shadowed keys.
	if snapHasIdx {
		var values [store.MaxIndexColumns]vibejson.Index
		var entries [store.MaxIndexColumns]vibejson.IndexEntry
		probe, present, probeErr := uniqueProbeValues(document, compiledIdx, &values, &entries)
		if probeErr != nil {
			return "", dstDoc[:0], false, probeErr
		}
		if !present {
			return "", dstDoc[:0], false, nil
		}
		*masks, err = state.snapshot.AppendIndexMasksInto((*masks)[:0], workspace, compiledIdx.name, probe...)
		if err != nil {
			return "", dstDoc[:0], false, fmt.Errorf(
				"vibedb: probe unique index %q: %w", compiledIdx.name, err,
			)
		}
		hasMatch := false
		for _, m := range *masks {
			if bits.OnesCount64(m.Bits) > 0 {
				hasMatch = true
				break
			}
		}
		if !hasMatch {
			return "", dstDoc[:0], false, nil
		}
		scanErr := state.snapshot.RangeMasksRaw(*masks, func(key, raw []byte) error {
			kStr := string(key)
			if shadowed := state.writes.has(kStr); shadowed {
				return nil
			}
			existingKey = kStr
			existingDoc = append(dstDoc[:0], raw...)
			found = true
			return errStopUniqueProbe
		})
		if scanErr != nil && !errors.Is(scanErr, errStopUniqueProbe) {
			return "", dstDoc[:0], false, scanErr
		}
		return existingKey, existingDoc, found, nil
	}

	// 3. Fallback scan for columnar tables or staged unique indexes created in this tx.
	scanErr := rangeTableSnapshotRaw(state.incarnation, state.snapshot, maxKeyBytes, func(key, raw []byte) error {
		if err := contextCheckpoint(ctx); err != nil {
			return err
		}
		kStr := string(key)
		if shadowed := state.writes.has(kStr); shadowed {
			return nil
		}
		rowTuple, present, tupleErr := appendUniqueTupleKey(rowTupleBuf[:0], raw, compiledIdx)
		if tupleErr != nil {
			return tupleErr
		}
		if present && bytes.Equal(rowTuple, targetTuple) {
			existingKey = kStr
			existingDoc = append(dstDoc[:0], raw...)
			found = true
			return errStopUniqueProbe
		}
		return nil
	})
	if scanErr != nil && !errors.Is(scanErr, errStopUniqueProbe) {
		return "", dstDoc[:0], false, scanErr
	}
	return existingKey, existingDoc, found, nil
}

func txJoinedTargetKey(state *txTable, cursor *query.Cursor, maxKeyBytes int) (string, error) {
	if state.incarnation != nil {
		return joinedTargetKey(state.incarnation, cursor, maxKeyBytes)
	}
	return txTableDocumentKey(state, cursor.Cell(0).Payload(), maxKeyBytes)
}

func txTableDocumentKey(state *txTable, document []byte, maxKeyBytes int) (string, error) {
	if state.incarnation != nil {
		return tableDocumentKey(state.incarnation, document, maxKeyBytes)
	}
	return documentKey(document, state.primaryKey, state.primary, maxKeyBytes)
}

// commitTxExtendedStagedTail publishes an extended mutation's resolved rows.
// With AFTER triggers the rows are published first and the triggers fire
// before RETURNING is built, because trigger statements reuse the
// connection's executor and point documents.
func (t *tx) commitTxExtendedStagedTail(
	ctx context.Context,
	prepared *stmt,
	tableName string,
	state *txTable,
	staged []stagedTxMutation,
	returning *query.Statement,
	returned *query.Cursor,
	joined *joinedReturning,
	triggers *dmlTriggers,
	images *txTriggerImages,
) (_ sqldriver.Result, resultErr error) {
	statement := prepared.mutation
	if err := t.admitStagedMutations(tableName, state, staged); err != nil {
		return nil, err
	}
	if err := t.resolveStagedMutationsContext(ctx, state, staged); err != nil {
		return nil, err
	}
	if err := validateTransactionUniqueStatement(ctx, state, staged); err != nil {
		return nil, err
	}
	fired := triggers != nil && (triggers.afterRows && len(staged) > 0 || triggers.afterStatement)
	if fired {
		if !triggers.beforeStatement && t.conn.triggerDepth == 0 {
			if err := t.savepoint(triggerMark); err != nil {
				return nil, err
			}
			defer func() { resultErr = finishTriggerMark(t, resultErr) }()
		}
		if err := t.publishTxExtendedStaged(ctx, prepared, tableName, state, staged); err != nil {
			return nil, err
		}
		if triggers.afterRows {
			for i := range staged {
				row := &staged[i]
				if err := triggers.fireRow(ctx, row.document, images.get(i), images.event(i, triggers.events[0])); err != nil {
					return nil, err
				}
			}
		}
		if err := triggers.fireAfter(ctx); err != nil {
			return nil, err
		}
	}
	if returning != nil {
		if returned == nil {
			return nil, errors.New("vibedb: internal RETURNING cursor is nil")
		}
		t.conn.pointDocs.Reset()
		for i := range staged {
			var document []byte
			if statement.Kind() == query.DMLDelete && fired {
				document = images.get(i)
			} else if statement.Kind() == query.DMLDelete {
				raw, found, err := state.appendRaw(t.conn.pointRaw[:0], staged[i].key)
				if err != nil {
					return nil, err
				}
				if !found {
					continue
				}
				document = raw
			} else {
				document = joined.document(i, staged[i].document)
			}
			if _, err := t.conn.pointDocs.Append(document); err != nil {
				return nil, err
			}
		}
		cursor, err := returning.RunInto(
			&t.conn.exec, query.FromSegment(&t.conn.pointDocs), nil,
		)
		if err != nil {
			return nil, err
		}
		*returned = cursor
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	if !fired {
		if err := t.publishTxExtendedStaged(ctx, prepared, tableName, state, staged); err != nil {
			return nil, err
		}
	}
	return result{affected: int64(len(staged))}, nil
}

func (t *tx) publishTxExtendedStaged(ctx context.Context, owner *stmt, tableName string, state *txTable, staged []stagedTxMutation) error {
	if handled, err := t.commitTxStagedWithFK(ctx, tableName, state, staged, nil, owner); err != nil || handled {
		return err
	}
	return t.applyResolvedMutations(state, staged)
}
