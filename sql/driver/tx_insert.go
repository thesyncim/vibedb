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
)

// stageInsert stages the rows an INSERT adds or updates. A streamed INSERT
// ... SELECT has finished the statement and returns its result.
func (t *tx) stageInsert(ctx context.Context, m *txStatement, args []any, returning *query.Statement, returned *query.Cursor) (sqldriver.Result, error) {
	statement, prepared, state, limits := m.statement, m.prepared, m.state, m.limits
	tableName, actionMeta, work := m.tableName, m.actionMeta, m.work
	after, afterStatement := m.triggers.afterRows, m.triggers.afterStatement
	tree := statement.Tree().Insert
	if err := validateInsertConflictTarget(statement.SQL(), tree, state.incarnation.meta); err != nil {
		// A streamed INSERT ... SELECT arbitrates a unique index that
		// is not the primary key itself.
		index, resolveErr := resolveInsertConflictTarget(statement.SQL(), tree, state.incarnation.meta)
		if resolveErr != nil || index == nil ||
			!t.insertSelectStreamable(statement, prepared, state, returning, actionMeta) {
			return nil, err
		}
	}
	conflictUpdate := tree.OnConflictUpdate
	if err := validateConflictAction(statement, tableName, state.incarnation.meta, args); err != nil {
		return nil, err
	}
	if t.insertSelectStreamable(statement, prepared, state, returning, actionMeta) {
		var streamTriggers *dmlTriggers
		if actionMeta != nil {
			streamTriggers = &m.triggers
		}
		affected, err := t.streamInsertSelect(
			ctx, statement, args, state, prepared.insertSource,
			streamTriggers, actionMeta, returning, returned,
		)
		if err != nil {
			return nil, err
		}
		return result{affected: affected}, nil
	}
	if prepared != nil && prepared.insertSource != nil {
		var err error
		var images *txTriggerImages
		if after && conflictUpdate != nil {
			images = &m.prior
		}
		m.staged, err = t.stageInsertSelect(
			ctx, statement, args, state, prepared.insertSource, m.staged,
			&m.source, actionMeta, images,
		)
		if err != nil {
			return nil, err
		}
		if after || afterStatement {
			// Nested trigger statements reuse the connection's point
			// documents, which hold the staged rows.
			detachStagedDocuments(m.staged)
		}
		return nil, nil
	}
	// Counting replaceable tombstones walks the whole overlay, so do it
	// only when the statement could exceed the bound without them.
	remainingDocuments := limits.MaxBatchDocuments - state.writes.count()
	if !tree.HasConflictAction() && len(tree.Rows) > remainingDocuments {
		for wi := range state.writes.count() {
			if _, m := state.writes.at(wi); m.remove {
				remainingDocuments++
			}
		}
	}
	if !tree.HasConflictAction() && len(tree.Rows) > remainingDocuments {
		return nil, fmt.Errorf(
			"%w: INSERT has %d rows but table %q has room for at most %d transaction keys: %w",
			ErrTransactionTooLarge, len(tree.Rows), tableName,
			remainingDocuments, durable.ErrBatchTooLarge,
		)
	}
	// Small maps stay on the stack. Reuse larger duplicate checks only
	// within the same retention bound as staged rows. The deferred
	// clear releases borrowed keys on errors and successful statements.
	var seen map[string]struct{}
	if n := len(tree.Rows); n > 8 && n <= 128 {
		if work.seen == nil {
			work.seen = make(map[string]struct{}, n)
		}
		seen = work.seen
	} else {
		seen = make(map[string]struct{}, n)
	}
	scratch := t.conn.pointRaw[:0]
	prospectiveBytes := state.stagedBytes
	peakBytes := max(state.highWaterBytes, prospectiveBytes)
	candidateBytes := 0
	placement := t.conn.clusterBinding(tableName)
	routeState := insertPreflightState{}
	cancellable := contextCanCancel(ctx)
	var txTableMeta *tableMeta
	if state.incarnation != nil {
		txTableMeta = state.incarnation.meta
	} else if tbl := t.conn.db.tables[tree.Table]; tbl != nil {
		txTableMeta = tbl.meta
	}
	if len(tree.Rows) > 1 && len(tree.Columns) > 0 && cap(work.batch) == 0 {
		work.batch = make([]byte, 0, min(len(tree.Rows)*128, 32<<10))
	}
	inserts := valuesInsert{
		rows:      newInsertRows(txTableMeta, state.schema, InsertedColumns{Overriding: tree.Overriding, Columns: tree.Columns}, t.conn.exprEnv(&t.conn.seqSession), limits.MaxDocumentBytes, &state.validationTape),
		statement: statement, insert: tree, args: args,
		primary: state.primary, maxKeyBytes: limits.MaxKeyBytes,
		rawValidated: t.conn.argsRawValidated,
		documents:    &work.batch, keys: &work.keys,
	}
	if state.incarnation != nil {
		inserts.primaries = state.incarnation.primaries
	}
	for i := range tree.Rows {
		if cancellable {
			if err := contextCheckpoint(ctx); err != nil {
				t.conn.pointRaw = scratch
				return nil, err
			}
		}
		document, key, err := inserts.row(&tree.Rows[i])
		if err != nil {
			return nil, err
		}
		if len(key) > limits.MaxBatchBytes-candidateBytes ||
			len(document) > limits.MaxBatchBytes-candidateBytes-len(key) {
			t.conn.pointRaw = scratch
			return nil, fmt.Errorf(
				"%w: INSERT candidates exceed the %d-byte batch limit for table %q: %w",
				ErrTransactionTooLarge,
				limits.MaxBatchBytes, tableName, durable.ErrBatchTooLarge,
			)
		}
		candidateBytes += len(key) + len(document)
		if placement != nil {
			if err := routeState.add(placement, document, i); err != nil {
				t.conn.pointRaw = scratch
				return nil, err
			}
		}
		if _, duplicate := seen[key]; duplicate {
			if tree.OnConflictDoNothing {
				continue
			}
			if conflictUpdate != nil {
				t.conn.pointRaw = scratch
				return nil, fmt.Errorf(
					"%w: candidate key %q appears twice in one VALUES batch",
					ErrUpsertCardinality, key,
				)
			}
			return nil, fmt.Errorf("%w: %q appears twice in one VALUES batch",
				ErrDuplicatePrimaryKey, key)
		}
		seen[key] = struct{}{}
		t.trackSerializablePointRead(state, key)
		var found bool
		scratch, found, err = state.appendRaw(scratch[:0], key)
		if err != nil {
			t.conn.pointRaw = scratch
			return nil, err
		}
		if found && tree.OnConflictDoNothing {
			continue
		}
		finalDocument := document
		if found && conflictUpdate != nil {
			var extractKey func([]byte) (string, error)
			if !isSyntheticRowID(state.primaryKey) {
				extractKey = func(doc []byte) (string, error) {
					if state.incarnation != nil {
						return tableDocumentKey(state.incarnation, doc, limits.MaxKeyBytes)
					}
					return documentKey(doc, state.primaryKey, state.primary, limits.MaxKeyBytes)
				}
			}
			var matched bool
			finalDocument, matched, err = t.conn.resolveConflictUpdateDocument(
				statement, tableName, key, scratch, document, args,
				state.schema, txTableMeta, limits, &state.validationTape, extractKey,
				actionMeta != nil,
			)
			if err != nil {
				t.conn.pointRaw = scratch
				return nil, err
			}
			if !matched {
				continue
			}
		} else if found {
			t.conn.pointRaw = scratch
			return nil, t.conn.duplicateKey(key)
		}
		if previous, ok := state.writes.get(key); ok {
			prospectiveBytes -= len(key) + len(previous.document())
		}
		if len(key) > limits.MaxBatchBytes-prospectiveBytes ||
			len(finalDocument) > limits.MaxBatchBytes-prospectiveBytes-len(key) {
			t.conn.pointRaw = scratch
			return nil, fmt.Errorf(
				"%w: INSERT conflict action would exceed the %d-byte transaction batch limit for table %q: %w",
				ErrTransactionTooLarge, limits.MaxBatchBytes, tableName,
				durable.ErrBatchTooLarge,
			)
		}
		prospectiveBytes += len(key) + len(finalDocument)
		peakBytes = max(peakBytes, prospectiveBytes)
		if prospectiveBytes > limits.MaxBatchBytes {
			t.conn.pointRaw = scratch
			return nil, fmt.Errorf(
				"%w: INSERT would stage %d key/document bytes for table %q, limit %d: %w",
				ErrTransactionTooLarge, prospectiveBytes, tableName,
				limits.MaxBatchBytes, durable.ErrBatchTooLarge,
			)
		}
		if peakBytes > limits.MaxBatchBytes {
			t.conn.pointRaw = scratch
			return nil, fmt.Errorf(
				"%w: INSERT would stage %d key/document bytes for table %q, limit %d: %w",
				ErrTransactionTooLarge, peakBytes, tableName,
				limits.MaxBatchBytes, durable.ErrBatchTooLarge,
			)
		}
		if after && conflictUpdate != nil {
			old, rowEvent := []byte(nil), sqlast.TriggerInsert
			if found {
				old, rowEvent = scratch, sqlast.TriggerUpdate
			}
			if err := m.prior.addEvent(old, rowEvent, limits.MaxBatchBytes); err != nil {
				t.conn.pointRaw = scratch
				return nil, err
			}
		}
		m.staged = append(m.staged, stagedTxMutation{key: key, document: finalDocument})
	}
	t.conn.pointRaw = scratch
	if err := t.conn.routeInsertStaged(tableName, m.staged); err != nil {
		return nil, err
	}
	return nil, nil
}

// uniqueIndexArbitrates checks (using transaction or catalog metadata)
// whether a unique index other than the primary key decides an INSERT's
// conflicts.
func (t *tx) uniqueIndexArbitrates(source string, tree *sqlast.InsertStmt) bool {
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
	return err == nil && (idx != nil || tree.Source == nil && arbitratesEveryIndex(tree, meta))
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
	if targetUniqueIdx == nil && (tree.Source != nil || !arbitratesEveryIndex(tree, txMeta)) ||
		t.insertSelectStreamable(statement, prepared, state, returning, nil) {
		// Target resolved to PK after refresh, or an INSERT ... SELECT
		// that streams with its own arbiter: the standard tx path.
		return t.execMutationCore(ctx, statement, args, returning, returned, prepared)
	}
	conflictUpdate := tree.OnConflictUpdate
	if err := validateConflictAction(statement, tableName, txMeta, args); err != nil {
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
				document, txMeta, limits.MaxDocumentBytes, InsertedColumns{Overriding: tree.Overriding, Columns: tree.Columns}, t.conn.exprEnv(&t.conn.seqSession),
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
		inserts := valuesInsert{
			rows:      newInsertRows(txMeta, state.schema, InsertedColumns{Overriding: tree.Overriding, Columns: tree.Columns}, t.conn.exprEnv(&t.conn.seqSession), limits.MaxDocumentBytes, &state.validationTape),
			statement: statement, insert: tree, args: args,
			primary: state.primary, maxKeyBytes: limits.MaxKeyBytes,
		}
		if state.incarnation != nil {
			inserts.primaries = state.incarnation.primaries
		}
		if candidates, err = inserts.conflictCandidates(ctx, targetUniqueIdx, limits); err != nil {
			return nil, err
		}
	}
	if err := t.conn.routeInsertSeeds(tableName, candidates); err != nil {
		return nil, err
	}

	clear(t.staged)
	staged := t.staged[:0]
	defer func() {
		clear(staged)
		t.staged = staged[:0]
	}()

	rows := newTxConflictRows(t, state)
	defer rows.workspace.Release()
	conflicts := insertConflicts{
		conn: t.conn, statement: statement, args: args, table: tableName,
		schema: state.schema, meta: txMeta, limits: limits, arbiter: targetUniqueIdx, rowActions: actions, rows: rows,
		key: func(document []byte) (string, error) { return txTableDocumentKey(state, document, limits.MaxKeyBytes) },
	}
	err = conflicts.resolve(ctx, candidates, func(key string, before, after []byte) error {
		if after == nil {
			return nil
		}
		if actions && triggers.afterRows {
			event := sqlast.TriggerInsert
			if before != nil {
				event = sqlast.TriggerUpdate
			}
			if err := images.addEvent(before, event, limits.MaxBatchBytes); err != nil {
				return err
			}
		}
		staged = append(staged, stagedTxMutation{key: key, document: after})
		return nil
	})
	if err != nil {
		return nil, err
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
