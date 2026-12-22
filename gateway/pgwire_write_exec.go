package gateway

import (
	"context"
	"errors"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

// A prepared statement can predate CREATE TRIGGER. Check a new
// generation before dispatching it through the direct write path.
func (p *postgresWriteStatement) newTriggerBinding() bool {
	snap := p.session.backend.Executor.catalog.Current()
	return snap != nil && snap.Generation() != p.catalogGeneration && snap.declaredTableConstraints(p.table).HasTriggers()
}

func (p *postgresWriteStatement) Exec(ctx context.Context, args []any) (driver.Result, error) {
	result, _, err := p.execWrite(ctx, args, nil)
	return result, err
}

func writeCompletion(result *Result, err error) (driver.Result, [][]byte, error) {
	if err != nil {
		return driver.Result{}, nil, err
	}
	return driver.Result{RowsAffected: result.RowsAffected}, result.ReturningDocs, nil
}

func (p *postgresWriteStatement) execWrite(ctx context.Context, args []any, image *returningImage) (driver.Result, [][]byte, error) {
	s := p.session
	if p.closed || s.state == driver.SessionClosed {
		return driver.Result{}, nil, driver.ErrSessionClosed
	}
	if s.state == driver.SessionFailedTransaction {
		return driver.Result{}, nil, driver.ErrTransactionFailed
	}
	if s.distTx != nil && s.distTx.Expired(ctx) {
		return driver.Result{}, nil, distributedtxn.ErrTransactionExpired
	}
	// Writes targeting a table created, altered, truncated, or dropped inside
	// the current DDL transaction execute against the session's shadow state.
	if s.state == driver.SessionInTransaction && s.txDDL != nil &&
		(p.txDDLTarget || s.txDDL.createdTables[p.table] || s.txDDL.alteredTables[p.table] ||
			s.txDDL.truncatedTables[p.table] || s.txDDL.droppedTables[p.table]) {
		if s.backend.Executor.catalog.Current().declaredTableConstraints(p.table).HasRowActions() {
			return driver.Result{}, nil, errTriggerNeedsInteractive
		}
		return writeCompletion(s.execTxDDLWrite(ctx, p, args))
	}
	// Inside an explicit transaction every write is staged in the interactive
	// transaction or refused there. Nothing falls back to the autocommit path:
	// a statement committed by itself would survive the block's ROLLBACK.
	if s.distTx != nil || (s.backend != nil && s.backend.DistributedTxn != nil && s.backend.Write == nil) {
		return p.execDistributedWrite(ctx, args, image)
	}
	if s.state == driver.SessionIdle && s.backend != nil &&
		s.backend.DistributedTxn != nil && (p.requireDistributedTx || argsHaveRawJSONContainer(args) ||
		p.newTriggerBinding()) {
		return p.execDistributedWrite(ctx, args, image)
	}
	// The durable autocommit path commits INSERT ... VALUES and exact
	// primary-key UPDATE through a direct recipe that carries no RETURNING
	// documents, so it answered both with no rows after committing. Those two
	// shapes run in their own interactive transaction, which stages and
	// returns the complete written document; every other RETURNING shape
	// returns its rows through the durable path.
	if p.returning != nil && s.state == driver.SessionIdle && s.backend != nil &&
		s.backend.DistributedTxn != nil && p.directReturningLosesRows() {
		return p.execDistributedWrite(ctx, args, image)
	}
	// A foreign key relates rows of two tables. The one-request path reads the
	// other table before it commits, so a concurrent write there could leave an
	// orphan row; a transaction validates that read at commit, and commits
	// CASCADE and SET NULL together with the parent row.
	if s.state == driver.SessionIdle && s.backend != nil &&
		s.backend.DistributedTxn != nil && p.needsForeignKeyTransaction() {
		return p.execDistributedWrite(ctx, args, image)
	}
	if s.state == driver.SessionInTransaction {
		if s.backend == nil || s.backend.WriteBatch == nil || p.returning != nil || p.insertSelectSQL != "" {
			return driver.Result{}, nil, sqlast.NewFeatureNotSupportedError(p.text, 0, "distributed writes require auto-commit mode")
		}
		if len(args) != p.params {
			return driver.Result{}, nil, ErrPlanParameters
		}
		var txParamBuf []byte
		params := make([]shardservice.Param, len(args))
		for i, value := range args {
			var err error
			params[i], err = postgresWriteParamInto(value, p.ParamKind(i) == driver.ParamDocument, &txParamBuf)
			if err != nil {
				return driver.Result{}, nil, err
			}
			// Own borrowed string/document slices so buffered writes stay valid
			// across subsequent statements (such as batched COPY FROM STDIN).
			if (params[i].Kind == shardservice.ParamString || params[i].Kind == shardservice.ParamDocument) && len(params[i].Bytes) > 0 {
				start := len(txParamBuf)
				txParamBuf = append(txParamBuf, params[i].Bytes...)
				params[i].Bytes = txParamBuf[start:len(txParamBuf):len(txParamBuf)]
			}
		}
		s.txWrites = append(s.txWrites, Query{
			SQL: p.text, Params: params, ParamTypes: p.paramTypes, Class: ClassBatch,
		})
		return driver.Result{RowsAffected: 1}, nil, nil
	}
	if s.state != driver.SessionIdle {
		return driver.Result{}, nil, sqlast.NewFeatureNotSupportedError(p.text, 0, "distributed writes require auto-commit mode")
	}
	if p.kind == sqlast.KindInsert {
		s.kept.active = true
		defer func() { s.kept = keptInsertRows{} }()
	}
	result, err := p.execAutoCommitWrite(ctx, args)
	if s.backend != nil && s.backend.DistributedTxn != nil && (p.autocommitNeedsTransaction(err) || p.refusedUnexplained(err)) {
		return p.execDistributedWrite(ctx, args, image)
	}
	return writeCompletion(result, err)
}

// autocommitNeedsTransaction reports a one-request refusal that proves nothing
// was staged and that the statement's own transaction does not share: its size,
// an expression as a key, an UPDATE or DELETE shape the request planner does
// not cover, or a key written twice: an INSERT repeats it, or an UPDATE gives
// one row a unique value that another row gives up.
func (p *postgresWriteStatement) autocommitNeedsTransaction(err error) bool {
	if err == nil || errors.Is(err, durable.ErrCommitOutcomeUnknown) {
		return false
	}
	return errors.Is(err, ErrTransactionMutationLimit) || errors.Is(err, ErrTransactionByteLimit) ||
		errors.Is(err, errInsertKeyExpression) ||
		errors.Is(err, ErrReplicatedSQLTransactionDuplicate) ||
		p.kind != sqlast.KindInsert && errors.Is(err, ErrReplicatedSQLTransactionUnsupported)
}

// refusedUnexplained reports an INSERT or UPDATE a shard refused for its data,
// where the refusal does not say what PostgreSQL would. It names no column
// or CHECK, and with several bad rows the shards, not the row order, decide
// which one it reports. Nothing was stored, so running the statement again
// in a transaction that reads finds the exact error, or stores the rows if
// the conflict is gone by then. An unknown outcome proves nothing and is
// never run again.
//
// A duplicate is already exact for one row. The rerun stores the rows this
// attempt completed (keptInsertRows), so new values cannot hide the error.
//
// The rerun goes away once the shard returns the row and rule it refused.
func (p *postgresWriteStatement) refusedUnexplained(err error) bool {
	if p.kind != sqlast.KindInsert && p.kind != sqlast.KindUpdate || errors.Is(err, durable.ErrCommitOutcomeUnknown) {
		return false
	}
	if p.kind == sqlast.KindInsert && p.insertSelectSQL == "" && store.IsNotNullViolation(err) {
		// The gateway found a NULL key before it sent any row. One row has no
		// earlier error.
		return !p.insertOneRow
	}
	var refusal *ReplicatedDataRefusalError
	if !errors.As(err, &refusal) {
		return false
	}
	if refusal.HasDetail && (refusal.Relation == 1 || p.insertOneRow) {
		// Single-shard DirectMutate validated rows in statement order and
		// returned the exact (RowIndex, SQLState, Detail) on the first attempt.
		return false
	}
	switch refusal.Code {
	case replicatedstate.ResultKeyExists:
		return !p.insertOneRow
	}
	return true
}

// directReturningLosesRows reports a RETURNING statement the durable direct
// path would commit without returning its rows: INSERT ... VALUES, and UPDATE
// whose condition is one exact primary-key equality, on tables without global
// indexes. Tables with global indexes (e.g. UNIQUE columns) route through
// replicated_sql_transaction.go, which supports global index maintenance and
// populates ReturningDocs.
func (p *postgresWriteStatement) directReturningLosesRows() bool {
	if !p.directReturningLoses {
		return false
	}
	if p.session != nil && p.session.backend != nil &&
		p.session.backend.Executor != nil && p.session.backend.Executor.catalog != nil {
		if snap := p.session.backend.Executor.catalog.Current(); snap != nil && snap.tableHasGlobalIndex(p.table) {
			return false
		}
	}
	return true
}

func (p *postgresWriteStatement) needsForeignKeyTransaction() bool {
	if !p.distributedTxCompatible || p.session == nil || p.session.backend == nil ||
		p.session.backend.Executor == nil || p.session.backend.Executor.catalog == nil {
		return false
	}
	snap := p.session.backend.Executor.catalog.Current()
	if snap == nil || snap.Generation() == p.catalogGeneration {
		return p.foreignKeyTx
	}
	// A foreign key may have been declared since Prepare.
	return len(snap.declaredTableConstraints(p.table).ForeignKeys()) != 0 ||
		len(snap.referencingForeignKeys(p.table)) != 0
}

// writesForeignKeys reports whether a statement can add a reference to a parent
// row, or remove or change a row that others reference. An UPDATE that assigns
// no referencing and no referenced column does neither.
func writesForeignKeys(snap *Snapshot, parsed *sqlast.Statement) bool {
	table := parsed.Table()
	constraints := snap.declaredTableConstraints(table)
	switch parsed.Kind {
	case sqlast.KindInsert:
		return len(constraints.ForeignKeys()) != 0
	case sqlast.KindDelete:
		return len(snap.referencingForeignKeys(table)) != 0
	case sqlast.KindUpdate:
		if parsed.Update == nil {
			return false
		}
		assigned := func(columns []string) bool {
			// A whole document, or a generated column, can change any of them.
			return len(parsed.Update.Assignments) == 0 || constraints.HasGenerated() ||
				slices.ContainsFunc(parsed.Update.Assignments, func(a sqlast.UpdateAssignment) bool {
					return slices.ContainsFunc(columns, func(c string) bool { return strings.EqualFold(a.Column, c) })
				})
		}
		for _, fk := range constraints.ForeignKeys() {
			if assigned(fk.Columns) {
				return true
			}
		}
		for _, ref := range snap.referencingForeignKeys(table) {
			if _, columns := resolveParentRefColumns(snap, table, ref.fk.RefColumns); assigned(columns) {
				return true
			}
		}
	}
	return false
}

// changesJoinedRows reports UPDATE ... FROM, DELETE ... USING, and an UPDATE
// or DELETE with a WITH clause.
func changesJoinedRows(parsed *sqlast.Statement) bool {
	var filter *sqlast.SelectStmt
	switch {
	case parsed.Update != nil:
		filter = parsed.Update.Filter
	case parsed.Delete != nil:
		filter = parsed.Delete.Filter
	}
	return filter != nil && (len(filter.From) > 1 || filter.With != nil)
}

func computeDirectReturningLosesRows(statement *sqlast.Statement, snapshot *Snapshot) bool {
	if statement == nil {
		return false
	}
	if snapshot != nil && snapshot.tableHasGlobalIndex(statement.Table()) {
		return false
	}
	switch statement.Kind {
	case sqlast.KindInsert:
		return statement.Insert != nil && statement.Insert.Source == nil
	case sqlast.KindUpdate:
		if statement.Update == nil || snapshot == nil {
			return false
		}
		entry, ok := snapshot.replicatedTableAtBytes(byteview.Bytes(statement.Update.Table))
		if !ok {
			return false
		}
		profile, ok := snapshot.replicatedTableProfileAt(entry)
		return ok && replicatedSQLExactPrimaryFilter(statement.Update.Filter, profile.PrimaryKeys)
	}
	return false
}

// execAutoCommitWrite runs one autocommit statement on the durable path, as
// one request.
func (p *postgresWriteStatement) execAutoCommitWrite(ctx context.Context, args []any) (out *Result, err error) {
	s := p.session
	if len(args) != p.params {
		return nil, ErrPlanParameters
	}
	if s.flag.Canceled() {
		return nil, query.ErrCanceled
	}
	s.paramTextBuf = s.paramTextBuf[:0]
	var params []shardservice.Param
	detachScratch := false
	if len(args) > 0 {
		prevLen := len(s.params)
		params = slices.Grow(s.params[:0], len(args))[:len(args)]
		if len(args) < prevLen {
			clear(s.params[len(args):prevLen])
		}
		s.params = params
		hasDocs := len(p.documents) != 0
		for i, value := range args {
			var perr error
			isDoc := false
			if hasDocs {
				_, isDoc = p.documents[i]
			}
			params[i], perr = postgresWriteParamInto(value, isDoc, &s.paramTextBuf)
			if perr != nil {
				clear(params[:i])
				s.params = s.params[:0]
				return nil, perr
			}
			if len(params[i].Bytes) > maxRetainedPostgresWriteParamPayload {
				detachScratch = true
			}
		}
	} else if len(s.params) > 0 {
		clear(s.params)
		s.params = s.params[:0]
	}
	if detachScratch || cap(s.params) > maxRetainedPostgresWriteParams {
		defer func() { s.params = nil }()
	}
	if cap(s.paramTextBuf) > maxRetainedPostgresWriteParamTextBytes {
		defer func() { s.paramTextBuf = nil }()
	}
	ctx, err = s.beginStatement(ctx)
	if err != nil {
		return nil, err
	}
	defer func() {
		err = s.statementError(err)
		s.endStatement()
	}()
	result, err := s.backend.Write(ctx, s.authority, Query{
		SQL: p.text, Params: params, ParamTypes: p.paramTypes, Class: ClassBatch,
	})
	// Only the one durable request of the direct path can prove that nothing
	// was admitted. INSERT ... SELECT reads its source before the request, so
	// none of its errors is such proof.
	singleRequest := true
	if !errors.Is(err, durable.ErrCommitOutcomeUnknown) &&
		errors.Is(err, ErrReplicatedSQLTransactionUnsupported) {
		if p.insertSelectSQL != "" {
			singleRequest = false
			result, err = p.execInsertSelect(ctx, params)
		} else if p.kind != sqlast.KindInsert && s.backend.DistributedTxn != nil {
			return nil, err
		}
	}
	if errors.Is(err, durable.ErrCommitOutcomeUnknown) {
		return nil, err
	}
	if errors.Is(err, ErrDurableSQLAborted) {
		var snapshot *Snapshot
		if s.backend != nil && s.backend.Executor != nil && s.backend.Executor.catalog != nil {
			snapshot = s.backend.Executor.catalog.Current()
		}
		if refusal := replicatedDataRefusal(err, snapshot, p.table); refusal != nil {
			return nil, refusal
		}
		return nil, errors.Join(driver.ErrTransactionConflict, err)
	}
	if errors.Is(err, ErrReplicatedSQLTransactionUnsupported) {
		return nil, sqlast.NewFeatureNotSupportedError(p.text, 0, "RF3 writes require INSERT VALUES (optional primary-key ON CONFLICT without global indexes), primary-key UPDATE, or primary-key equality/IN DELETE")
	}
	if err != nil {
		if s.backend != nil && s.backend.Executor != nil {
			s.backend.Executor.noteSchemaRefusal(err)
		}
		return nil, postgresWriteFailure(ctx, err, singleRequest)
	}
	if result == nil || result.Kind != shardservice.ResponseCompletion {
		return nil, ErrDurableSQLRequest
	}
	if s.backend != nil && s.backend.DistributedTxn != nil && p.table != "" {
		if s.backend.DistributedTxn.ActiveTxnCount() == 0 {
			if inv, ok := s.backend.DistributedTxn.Participants().(interface{ InvalidateTable(string) }); ok {
				inv.InvalidateTable(p.table)
			}
		}
	}
	return result, nil
}

func (p *postgresWriteStatement) execDistributedWrite(ctx context.Context, args []any, image *returningImage) (out driver.Result, docs [][]byte, err error) {
	s := p.session
	if len(args) != p.params {
		return driver.Result{}, nil, ErrPlanParameters
	}
	if s.flag.Canceled() {
		return driver.Result{}, nil, query.ErrCanceled
	}
	ctx, err = s.beginStatement(ctx)
	if err != nil {
		return driver.Result{}, nil, err
	}
	defer func() {
		err = s.statementError(err)
		s.endStatement()
	}()
	if s.state == driver.SessionInTransaction && s.distTx != nil {
		out, docs, err = s.execTriggerAwareWrite(ctx, s.distTx, p.text, args, image)
		return out, docs, postgresReadFailure(ctx, err)
	}
	if s.state != driver.SessionIdle {
		return driver.Result{}, nil, driver.ErrNoTransaction
	}
	err = s.runStandaloneTx(ctx, func(dtx *DistributedTxSession) error {
		var err error
		out, docs, err = s.execTriggerAwareWrite(ctx, dtx, p.text, args, image)
		return err
	})
	if err != nil {
		return driver.Result{}, nil, err
	}
	return out, docs, nil
}

// runStandaloneTx runs one autocommit statement in its own transaction.
// Nothing the statement does leaves the transaction before COMMIT. So when it
// fails on a stale catalog generation it runs again under a newer one, for as
// long as there is one, and any other failure of an unavailable group is as
// harmless as for a read.
func (s *postgresSession) runStandaloneTx(ctx context.Context, statement func(*DistributedTxSession) error) error {
	executor := s.backend.Executor
	for {
		snap := executor.catalog.Current()
		if snap == nil {
			return ErrNoCatalog
		}
		dtx, err := s.beginStandaloneTx(ctx, driver.TxOptions{})
		if err != nil {
			return err
		}
		if err = statement(dtx); err == nil {
			if _, err = dtx.Commit(ctx); err != nil {
				// A cancellation before commit admission can leave the transaction active.
				_ = dtx.Rollback(context.WithoutCancel(ctx))
				return transactionCommitFailure(err)
			}
			return nil
		}
		_ = dtx.Rollback(ctx)
		if !errors.Is(err, ErrStaleGeneration) || ctx.Err() != nil ||
			executor.refreshAfterCatalogMiss(ctx, snap.Generation()) != nil {
			return postgresReadFailure(ctx, err)
		}
	}
}

// Keep the invoker scoped to one statement. CALL and direct writes use the
// same path, including any nested audit inserts and SET ROLE changes.
func (s *postgresSession) execTriggerAwareWrite(ctx context.Context, tx *DistributedTxSession, text string, args []any, image *returningImage) (driver.Result, [][]byte, error) {
	tx.triggerInvoker = s
	defer func() { tx.triggerInvoker = nil }()
	w := s.writeScratch
	if len(text) > maxPostgresReadCacheSQLBytes {
		// Still use cursor-owned output without retaining a large parse arena.
		w = new(postgresWriteScratch)
	} else if w == nil {
		w = new(postgresWriteScratch)
		s.writeScratch = w
	}
	snap := tx.executor.catalog.Current()
	if w.text == "" || w.text != text || w.generation != snap.Generation() || w.stmt.ClockBound {
		w.text = ""
		w.stmt = sqlast.Statement{}
		if err := s.bindStatement(ctx, &w.parser, &w.stmt, text, nil); err != nil {
			return driver.Result{}, nil, err
		}
		var err error
		if w.types, err = bindWrite(ctx, snap, &w.stmt); err != nil {
			return driver.Result{}, nil, err
		}
		w.text, w.generation = text, snap.Generation()
	}
	return tx.execParsedWithReturning(ctx, snap, &w.stmt, text, args, w.types, image)
}

// updateAssignsPrimaryKey reports whether an UPDATE assigns a primary-key
// column of table, or replaces whole documents (which may change the key).
func updateAssignsPrimaryKey(update *sqlast.UpdateStmt, snap *Snapshot, table string) bool {
	_, pkColumns, _ := tableMetaFromSnapshot(snap, table)
	for i := range update.Assignments {
		for _, col := range pkColumns {
			if strings.EqualFold(update.Assignments[i].Column, col) {
				return true
			}
		}
	}
	return false
}
