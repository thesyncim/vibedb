package driver

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

// insertStreamMark is the statement savepoint of a streamed INSERT ... SELECT.
// Rows reach the transaction overlay as the source produces them, so a later
// failure rolls back to this mark and no prefix of the statement survives.
const insertStreamMark = "\x00vibedb_insert_stream"

// insertSelectStreaming lets tests pin the statement-local path, which still
// serves statements that cannot stream.
var insertSelectStreaming = true

// insertSelectStreamed counts streamed statements, for tests.
var insertSelectStreamed atomic.Int64

// insertSelectStream pages an INSERT ... SELECT source through the same
// producers as a procedure cursor and writes each row straight into the
// target's write set. Memory is one source page plus the write set, which
// spills to disk, so the statement has no row or byte limit of its own.
type insertSelectStream struct {
	t           *tx
	ctx         context.Context
	state       *txTable
	plan        *insertSelectPlan
	meta        *tableMeta
	insert      *sqlast.InsertStmt
	mark        *savepointTableMark
	rowDoc      []byte
	budget      insertSelectIntermediateBudget
	row         int
	affected    int64
	cancellable bool
	placement   *placementBinding
	route       insertPreflightState
}

// insertSelectPageStmt returns the source as a SELECT statement the paged
// producers accept, or nil when the source cannot be paged.
func (plan *insertSelectPlan) pageStmt(c *conn) *stmt {
	if plan.page != nil && plan.page.conn == c {
		return plan.page
	}
	if plan.statement == nil || plan.tree == nil {
		return nil
	}
	plan.page = &stmt{
		conn:  c,
		tree:  &sqlast.Statement{Kind: sqlast.KindSelect, Select: plan.tree},
		query: plan.statement,
	}
	return plan.page
}

// insertSelectStreamSourceShape reports whether the source can be paged
// without consulting transaction state: one table or a supported join of
// tables, none of them the target.
func insertSelectStreamSourceShape(c *conn, target string, plan *insertSelectPlan) bool {
	if plan == nil || plan.snapshot != nil || plan.tree == nil {
		return false
	}
	for _, dependency := range plan.dependencies {
		if dependency.name == target {
			return false
		}
	}
	page := plan.pageStmt(c)
	if page == nil {
		return false
	}
	if len(plan.tree.From) > 1 {
		// Inputs are resolved against the transaction's view later.
		return page.pageJoinShape()
	}
	_, ok := page.singleTablePages()
	return ok
}

// insertSelectStreamable reports whether this INSERT ... SELECT can stream
// into the transaction. Unique, exclusion and foreign key constraints are
// checked once the source is drained (validateStreamedConstraints). Triggers,
// RETURNING, ON CONFLICT DO UPDATE and targets whose write set cannot spill
// keep the statement-local path.
func (t *tx) insertSelectStreamable(
	statement *query.DMLStatement,
	prepared *stmt,
	state *txTable,
	returning *query.Statement,
	actionMeta *tableMeta,
) bool {
	if !insertSelectStreaming || prepared == nil || prepared.insertSource == nil || returning != nil || actionMeta != nil ||
		!txSpillSupported || t.ddl != nil || len(t.savepoints) >= maxSavepointFrames ||
		state == nil || state.incarnation == nil || state.readCut != nil || state.pointBacked ||
		!stagedCommitEligible(state.incarnation) {
		return false
	}
	insert := statement.Tree().Insert
	meta := state.incarnation.meta
	if insert == nil || insert.OnConflictUpdate != nil || meta == nil || hasTriggerActions(meta) {
		return false
	}
	if target, err := resolveInsertConflictTarget(statement.SQL(), insert, meta); err != nil || target != nil {
		return false
	}
	plan := prepared.insertSource
	if !insertSelectStreamSourceShape(t.conn, insert.Table, plan) {
		return false
	}
	for i := range plan.tree.From {
		source := t.tables[plan.tree.From[i].Name]
		if source == nil || source.snapshot == nil ||
			source.incarnation != nil && source.incarnation.meta.isUnpopulatedMatView() {
			return false
		}
	}
	return true
}

// streamInsertSelect runs an eligible INSERT ... SELECT. The caller has
// checked insertSelectStreamable.
func (t *tx) streamInsertSelect(
	ctx context.Context,
	statement *query.DMLStatement,
	args []any,
	state *txTable,
	plan *insertSelectPlan,
) (affected int64, err error) {
	if err := t.spillFailure(); err != nil {
		return 0, err
	}
	if err := t.savepoint(insertStreamMark); err != nil {
		return 0, err
	}
	insertSelectStreamed.Add(1)
	defer func() { err = finishStatementMark(t, insertStreamMark, err) }()
	frame := &t.savepoints[len(t.savepoints)-1]
	c := t.conn
	if n := plan.statement.NumParams(); len(args) > n {
		args = args[:n]
	}
	s := &c.insertStream
	*s = insertSelectStream{
		t: t, ctx: ctx, state: state, plan: plan,
		meta: state.incarnation.meta, insert: statement.Tree().Insert,
		mark: frame.tables[state.name], rowDoc: s.rowDoc[:0],
		budget:      insertSelectIntermediateBudget{limit: -1},
		cancellable: ctx.Done() != nil,
		placement:   c.clusterBinding(statement.Tree().Insert.Table),
	}
	defer func() {
		rowDoc := s.rowDoc
		if cap(rowDoc) > 64<<10 {
			rowDoc = nil
		}
		*s = insertSelectStream{rowDoc: rowDoc[:0], route: insertPreflightState{text: s.route.text[:0]}}
		c.resetInsertKeyRaw()
	}()
	if s.mark == nil {
		return 0, errors.New("vibedb: internal INSERT SELECT statement mark is missing")
	}
	if c.insertPages == nil {
		c.insertPages = new(localCursorPages)
	}
	q := c.insertPages
	q.ctx, q.step, q.args = ctx, plan.pageStmt(c), args
	if len(plan.tree.From) == 1 {
		q.disk = t.tables[plan.tree.From[0].Name]
	}
	err = q.drainInto(s)
	if closeErr := q.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return 0, err
	}
	if err := t.validateStreamedConstraints(ctx, state, s.mark); err != nil {
		return 0, err
	}
	return s.affected, nil
}

// validateStreamedConstraints checks, once a streamed statement's rows are
// all in the write set, the constraints that need every row: unique and
// exclusion constraints and outgoing foreign keys. Each check sorts the
// statement's rows externally, so memory stays bounded. A failure rolls the
// statement back to mark.
func (t *tx) validateStreamedConstraints(ctx context.Context, state *txTable, mark *savepointTableMark) error {
	c := t.conn
	meta := state.incarnation.meta
	spillLimit := c.exec.Options.SpillBytes
	if len(state.uniqueIndexes) != 0 {
		snap := state.snapshot
		if state.truncated {
			snap = nil
		}
		if err := validateUniqueRun(ctx, &uniqueRunScope{
			state: state, indexes: state.uniqueIndexes, table: state.incarnation,
			snap: snap, mark: mark, sorter: &c.ingestSort, spillLimit: spillLimit,
		}); err != nil {
			return err
		}
	}
	if err := c.db.validateTxExcludeLocked(state.name, state, nil); err != nil {
		return err
	}
	if len(meta.ForeignKeys) != 0 {
		c.db.mu.RLock()
		plan := newFKMutationPlan(c.db, t, c.exprEnv(&c.seqSession))
		err := validateForeignKeyRun(ctx, plan, state.name, meta, &state.writes, mark, &c.ingestSort, spillLimit)
		plan.close()
		c.db.mu.RUnlock()
		if err != nil {
			return err
		}
	}
	return nil
}

func finishStatementMark(t *tx, name string, err error) error {
	if err != nil {
		if undo := t.rollbackToSavepoint(name); undo != nil {
			err = errors.Join(err, undo)
		}
	}
	if closeErr := t.releaseSavepoint(name); closeErr != nil {
		return errors.Join(err, closeErr)
	}
	return err
}

// consume validates one source row and writes it into the target.
func (s *insertSelectStream) consume(cursor *query.Cursor) error {
	t, state := s.t, s.state
	c := t.conn
	limits := state.limits
	if s.cancellable {
		if err := contextCheckpoint(s.ctx); err != nil {
			return err
		}
	}
	var document []byte
	if len(s.plan.fields) > 0 {
		s.rowDoc = s.plan.appendRow(s.rowDoc[:0], cursor, limits.MaxDocumentBytes)
		document = s.rowDoc
	} else {
		cell := cursor.Cell(0)
		if cell.Kind() != query.TypeJSON {
			return &query.InsertSelectShapeError{
				Pos: insertSelectOutputPosition(s.insert), Columns: 1,
				Type: cell.Kind(), Row: s.row,
			}
		}
		document = cell.Payload()
	}
	row := s.row
	s.row++
	document, err := applyColumnDefaultsAndIdentity(
		document, s.meta, limits.MaxDocumentBytes, s.insert.Overriding, c.exprEnv(&c.seqSession),
	)
	if err != nil {
		return err
	}
	if err := validateAfterBeforeRow(s.meta, document, c.sqlClock()); err != nil {
		return err
	}
	if s.placement != nil {
		if err := s.route.add(s.placement, document, row); err != nil {
			return err
		}
	}
	s.budget.used = 0
	if err := validateDocumentWithIntermediateBudget(
		state.schema, document, limits.MaxDocumentBytes,
		&state.validationTape, &s.budget,
	); err != nil {
		return err
	}
	var key string
	if len(state.incarnation.primaries) > 1 {
		c.insertKeyRaw, key, _, err = appendTableDocumentKeyBudgeted(
			c.insertKeyRaw[:0], document, state.incarnation,
			limits.MaxKeyBytes, &s.budget,
		)
	} else {
		c.insertKeyRaw, key, _, err = appendDocumentKeyBudgeted(
			c.insertKeyRaw[:0], document, state.primaryKey,
			state.primary, limits.MaxKeyBytes, &s.budget,
		)
	}
	if err != nil {
		return err
	}
	existed := false
	if previous, present := state.writes.get(key); present {
		if !previous.remove {
			return s.duplicate(key)
		}
		existed = previous.existed
	} else {
		t.trackSerializablePointRead(state, key)
		if state.snapshot != nil && !state.truncated {
			found, err := state.snapshot.ContainsKey(byteview.Bytes(key))
			if err != nil {
				return err
			}
			if found {
				return s.duplicate(key)
			}
		}
	}
	if state.writes.count() >= limits.MaxBatchDocuments && !existed {
		return fmt.Errorf(
			"%w: INSERT SELECT would bring table %q above %d transaction keys: %w",
			ErrTransactionTooLarge, s.insert.Table, limits.MaxBatchDocuments,
			durable.ErrBatchTooLarge,
		)
	}
	if len(key) > limits.MaxBatchBytes-state.stagedBytes ||
		len(document) > limits.MaxBatchBytes-state.stagedBytes-len(key) {
		return fmt.Errorf(
			"%w: INSERT SELECT exceeds the %d-byte transaction batch limit for table %q: %w",
			ErrTransactionTooLarge, limits.MaxBatchBytes, s.insert.Table, durable.ErrBatchTooLarge,
		)
	}
	if err := t.stageKnown(state, key, document, false, existed); err != nil {
		return err
	}
	s.affected++
	return nil
}

// duplicate classifies a key that is already live: skipped under ON CONFLICT
// DO NOTHING, otherwise a duplicate either within this statement's source or
// against an existing row.
func (s *insertSelectStream) duplicate(key string) error {
	if s.insert.OnConflictDoNothing {
		return nil
	}
	if s.writtenByStatement(key) {
		return fmt.Errorf(
			"%w: %q appears twice in one SELECT source",
			ErrDuplicatePrimaryKey, key,
		)
	}
	return fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, key)
}

// writtenByStatement reports whether key was first written, or overwritten,
// after the statement mark. It runs only on the error path.
func (s *insertSelectStream) writtenByStatement(key string) bool {
	if _, ok := s.mark.undo[key]; ok {
		return true
	}
	w := &s.state.writes
	if w.spill != nil {
		ordinal, _, ok := w.spill.find(key, w.spill.hash(key))
		return ok && ordinal >= uint64(s.mark.orderLen)
	}
	return s.mark.orderLen < len(w.order) && slices.Contains(w.order[s.mark.orderLen:], key)
}

// streamInsertTargetLocked reports whether an autocommit INSERT ... SELECT
// should run as an implicit transaction so that it can stream. The
// transaction rechecks eligibility against its own view and falls back to
// the statement-local path when that fails. The caller holds d.mu.
func (c *conn) streamInsertTargetLocked(m *query.DMLStatement, prepared *stmt) bool {
	if !insertSelectStreaming || m.Kind() != query.DMLInsert || prepared == nil || prepared.mutation != m ||
		prepared.insertSource == nil || prepared.hasTempDep || !txSpillSupported || c.tx != nil {
		return false
	}
	d := c.db
	if d.replicatedApplyTable != nil || d.replicatedChildStageClaim != nil {
		return false
	}
	insert := m.Tree().Insert
	t := d.tables[m.Table()]
	if insert == nil || insert.OnConflictUpdate != nil || t == nil || t.meta == nil ||
		!stagedCommitEligible(t) || hasTriggerActions(t.meta) {
		return false
	}
	return insertSelectStreamSourceShape(c, m.Table(), prepared.insertSource)
}
