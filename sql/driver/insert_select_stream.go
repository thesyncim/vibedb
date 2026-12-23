package driver

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/tableaccess"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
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

	// ON CONFLICT DO UPDATE: the statement, its full arguments, an executor
	// of its own (the source cursor lives in the connection's), the store
	// image of a conflicting row, and the keys the write set held before
	// the mark when it is still on the heap.
	statement  *query.DMLStatement
	args       []any
	upsert     bool
	exec       *query.Exec
	raw        []byte
	extractKey func([]byte) (string, error)
	preMark    map[string]struct{}
	// arbiter, when set, arbitrates ON CONFLICT on a unique index that is
	// not the primary key.
	arbiter *streamArbiter

	// Triggers: the table's actions run BEFORE each row; AFTER ROW events
	// queue in events and fire once the source is drained. RETURNING rows
	// queue in returning.
	actionMeta *tableMeta
	afterRows  bool
	events     *ingestSpool
	returning  *ingestSpool
	eventHead  [5]byte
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
// checked once the source is drained (validateStreamedConstraints); AFTER
// ROW triggers and RETURNING replay from spools after that; a unique-index
// conflict target is arbitrated by a streamArbiter. An upsert into a
// referenced table, RETURNING from a trigger action and targets whose write
// set cannot spill keep the statement-local path.
func (t *tx) insertSelectStreamable(
	statement *query.DMLStatement,
	prepared *stmt,
	state *txTable,
	returning *query.Statement,
	actionMeta *tableMeta,
) bool {
	if !insertSelectStreaming || prepared == nil || prepared.insertSource == nil ||
		returning != nil && t.conn.triggerDepth > 0 ||
		!txSpillSupported || t.ddl != nil || len(t.savepoints) >= maxSavepointFrames ||
		state == nil || state.incarnation == nil || state.readCut != nil || state.pointBacked ||
		!stagedCommitEligible(state.incarnation) {
		return false
	}
	insert := statement.Tree().Insert
	meta := state.incarnation.meta
	if insert == nil || meta == nil {
		return false
	}
	if arbiter, err := conflictArbiter(insert, meta); err != nil ||
		insert.HasConflictAction() && arbiter == tableaccess.AnyIndex && len(state.uniqueIndexes) != 0 {
		// The stream arbitrates one index at a time.
		return false
	}
	if insert.OnConflictUpdate != nil {
		if conflictAssignsKey(insert.OnConflictUpdate, meta) {
			return false
		}
		// An update of referenced columns cascades to child rows.
		t.conn.db.mu.RLock()
		incoming := t.conn.db.hasReferencingForeignKeysLocked(insert.Table)
		t.conn.db.mu.RUnlock()
		if incoming {
			return false
		}
	}
	return prepared.insertSource.statement != nil
}

// conflictAssignsKey reports whether DO UPDATE may give a row another primary key.
func conflictAssignsKey(action *sqlast.InsertConflictUpdate, meta *tableMeta) bool {
	if isSyntheticRowID(meta.PrimaryKey) {
		return false
	}
	if action.WholeDocument() {
		return true
	}
	if len(meta.PrimaryKeys) > 1 {
		return assignsAny(action, meta, meta.PrimaryKeys)
	}
	primary := [1]string{meta.PrimaryKey}
	return assignsAny(action, meta, primary[:])
}

// assignsAny reports whether DO UPDATE may change what one of pointers names.
// A generated column may change with any other.
func assignsAny(action *sqlast.InsertConflictUpdate, meta *tableMeta, pointers []string) bool {
	if action.WholeDocument() {
		return true
	}
	for _, pointer := range pointers {
		if i := strings.IndexByte(pointer[1:], '/'); i >= 0 {
			pointer = pointer[:i+1]
		}
		column := columnNameFromPointer(pointer)
		for i := range action.Assignments {
			if action.Assignments[i].Column == column {
				return true
			}
		}
		if meta.Schema == nil {
			continue
		}
		for i := range meta.Schema.Fields {
			if field := &meta.Schema.Fields[i]; field.Path == pointer && field.GeneratedExpr != "" {
				return true
			}
		}
	}
	return false
}

// insertSelectPaged reports whether the source pages through the procedure
// cursor producers. Any other source (a derived table, CTE, set operation,
// VALUES, a source that reads the target or a temporary table) is evaluated
// whole first and its cursor feeds the same sink.
func (t *tx) insertSelectPaged(target string, plan *insertSelectPlan) bool {
	if !insertSelectStreamSourceShape(t.conn, target, plan) {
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
	triggers *dmlTriggers,
	actionMeta *tableMeta,
	returning *query.Statement,
	returned *query.Cursor,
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
	fullArgs := args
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
		statement:   statement, args: fullArgs,
		upsert:     statement.Tree().Insert.OnConflictUpdate != nil,
		actionMeta: actionMeta,
		afterRows:  triggers != nil && triggers.afterRows,
	}
	if target, err := resolveInsertConflictTarget(s.insert, s.meta); err != nil {
		return 0, err
	} else if target != nil {
		if s.arbiter, err = t.newStreamArbiter(state, target); err != nil {
			return 0, err
		}
		defer s.arbiter.close()
	}
	if s.upsert {
		s.exec = &query.Exec{Options: c.exec.Options}
		if !isSyntheticRowID(state.primaryKey) {
			s.extractKey = func(doc []byte) (string, error) {
				return tableDocumentKey(state.incarnation, doc, state.limits.MaxKeyBytes)
			}
		}
	}
	spillLimit := c.exec.Options.SpillBytes
	if s.afterRows {
		s.events = new(ingestSpool)
		s.events.reset(spillLimit)
	}
	var stream *insertReturning
	if returning != nil {
		if returned == nil {
			return 0, errors.New("vibedb: internal RETURNING cursor is nil")
		}
		stream = &insertReturning{stmt: returning, exec: query.Exec{Options: c.exec.Options}}
		stream.spool.reset(spillLimit)
		s.returning = &stream.spool
	}
	events := s.events
	defer func() {
		if events != nil {
			events.close()
		}
		if stream != nil && err != nil {
			stream.close()
		}
	}()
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
	if t.insertSelectPaged(s.insert.Table, plan) {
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
	} else {
		err = s.drainCursor(ctx, args)
	}
	if err != nil {
		return 0, err
	}
	if err := t.validateStreamedConstraints(ctx, state, s.mark); err != nil {
		return 0, err
	}
	// Trigger actions may run statements, including another streamed
	// INSERT ... SELECT that reuses s; keep what is still needed.
	affected = s.affected
	if events != nil {
		if err := fireStreamedRowEvents(ctx, triggers, events); err != nil {
			return 0, err
		}
	}
	if triggers != nil {
		if err := triggers.fireAfter(ctx); err != nil {
			return 0, err
		}
	}
	if stream != nil {
		if err := stream.spool.rewind(); err != nil {
			return 0, err
		}
		if _, err := stream.next(returned); err != nil {
			return 0, err
		}
		c.returningStream = stream
	}
	return affected, nil
}

// drainCursor feeds a source that cannot page: the query engine evaluates
// it against the statement's view before the first row is written, so a
// source that reads the target sees none of the statement's own rows.
func (s *insertSelectStream) drainCursor(ctx context.Context, args []any) error {
	t := s.t
	cursor, _, err := t.runInsertSource(ctx, s.plan, args)
	if err != nil {
		return err
	}
	for {
		next, err := cursor.NextWithCancel(t.conn.exec.Options.Cancel)
		if err != nil || !next {
			return err
		}
		if err := s.consume(&cursor); err != nil {
			return err
		}
	}
}

// dropReturningStream discards a RETURNING remainder that no rows took.
func (c *conn) dropReturningStream() {
	if c.returningStream != nil {
		c.returningStream.close()
		c.returningStream = nil
	}
}

// fireStreamedRowEvents replays a streamed statement's queued AFTER ROW
// events in source order, as PostgreSQL fires its queued events at the end
// of the statement. A record is event | old length u32 | old | new.
func fireStreamedRowEvents(ctx context.Context, triggers *dmlTriggers, events *ingestSpool) error {
	if err := events.rewind(); err != nil {
		return err
	}
	for {
		rec, ok, err := events.next()
		if err != nil || !ok {
			return err
		}
		event := sqlast.TriggerEvent(rec[0])
		n := binary.LittleEndian.Uint32(rec[1:5])
		var old []byte
		if n > 0 {
			old = rec[5 : 5+n]
		}
		// A trigger action may run statements on this connection; the
		// record must outlive them.
		doc := bytes.Clone(rec[5+n:])
		old = bytes.Clone(old)
		if err := triggers.fireRow(ctx, doc, old, event); err != nil {
			return err
		}
	}
}

// insertReturning streams a streamed statement's RETURNING rows to the
// client: the final rows queue in spool while the statement runs, and each
// call to next projects the next bounded chunk of them on an executor of
// its own, so the client reads any number of rows in bounded memory.
type insertReturning struct {
	stmt  *query.Statement
	exec  query.Exec
	seg   store.Segment
	spool ingestSpool
}

// insertReturningChunk bounds the rows of one RETURNING chunk.
const insertReturningChunk = 1024

// insertReturningChunkBytes bounds the document bytes of one chunk.
const insertReturningChunkBytes = 4 << 20

// next projects the next chunk into cursor. It reports false when no rows
// remain.
func (r *insertReturning) next(cursor *query.Cursor) (bool, error) {
	r.seg.Reset()
	rows, bytes := 0, 0
	for rows < insertReturningChunk && bytes < insertReturningChunkBytes {
		doc, ok, err := r.spool.next()
		if err != nil {
			return false, err
		}
		if !ok {
			break
		}
		if _, err := r.seg.Append(doc); err != nil {
			return false, err
		}
		rows++
		bytes += len(doc)
	}
	cur, err := r.stmt.RunInto(&r.exec, query.FromSegment(&r.seg), nil)
	if err != nil {
		return false, err
	}
	*cursor = cur
	return rows > 0, nil
}

func (r *insertReturning) close() {
	r.spool.close()
	r.seg.Reset()
}

// validateStreamedConstraints checks, once a streamed statement's rows are
// all in the write set, the constraints that need every row: unique and
// exclusion constraints and outgoing foreign keys. Each check sorts the
// statement's rows externally, so memory stays bounded. A failure rolls the
// statement back to mark.
func (t *tx) validateStreamedConstraints(ctx context.Context, state *txTable, mark *savepointTableMark) error {
	c := t.conn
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
	return t.checkParents(ctx, state, mark)
}

// checkParents checks that the parents of every row written since mark exist.
func (t *tx) checkParents(ctx context.Context, state *txTable, mark *savepointTableMark) error {
	c, meta := t.conn, state.incarnation.meta
	if len(meta.ForeignKeys) == 0 {
		return nil
	}
	c.db.mu.RLock()
	defer c.db.mu.RUnlock()
	plan := newFKMutationPlan(c.db, t, c.exprEnv())
	defer plan.close()
	return validateForeignKeyRun(ctx, plan, state.name, meta, &state.writes, mark, &c.ingestSort, c.exec.Options.SpillBytes)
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
		document, s.meta, limits.MaxDocumentBytes, s.insert.Overriding, c.exprEnv(),
	)
	if err != nil {
		return err
	}
	if s.actionMeta != nil {
		document, err = rewriteTriggerRow(s.actionMeta, document, false, limits.MaxDocumentBytes)
		if err != nil {
			return err
		}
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
	var existing []byte
	if s.arbiter != nil {
		ck, cdoc, found, err := s.arbiter.conflict(s.ctx, state, document)
		if err != nil {
			return err
		}
		switch {
		case found && !s.upsert:
			return nil // DO NOTHING
		case found:
			key, existing, existed = ck, cdoc, true
			if previous, present := state.writes.get(key); present {
				// The arbiter only returns live rows.
				if s.writtenByStatementLive(key) {
					return fmt.Errorf(
						"%w: conflict tuple of key %q appears twice in one SELECT source",
						ErrUpsertCardinality, key,
					)
				}
				existed = previous.existed
			}
		default:
			// Only the arbiter index is arbitrated: a primary key
			// conflict is an error.
			if previous, present := state.writes.get(key); present {
				if !previous.remove {
					return s.duplicateKey(key)
				}
				existed = previous.existed
			} else if state.snapshot != nil && !state.truncated {
				t.trackSerializablePointRead(state, key)
				found, err := state.snapshot.ContainsKey(byteview.Bytes(key))
				if err != nil {
					return err
				}
				if found {
					return s.duplicateKey(key)
				}
			}
		}
	} else if previous, present := state.writes.get(key); present {
		if !previous.remove {
			if !s.upsert {
				return s.duplicate(key)
			}
			if s.writtenByStatementLive(key) {
				return fmt.Errorf(
					"%w: candidate key %q appears twice in one SELECT source",
					ErrUpsertCardinality, key,
				)
			}
			existing = previous.document()
		}
		existed = previous.existed
	} else {
		t.trackSerializablePointRead(state, key)
		if state.snapshot != nil && !state.truncated {
			if s.upsert {
				var found bool
				s.raw, found, err = snapshotAppendRawForTable(state.incarnation, state.snapshot, s.raw[:0], byteview.Bytes(key))
				if err != nil {
					return err
				}
				if found {
					existing, existed = s.raw, true
				}
			} else {
				found, err := state.snapshot.ContainsKey(byteview.Bytes(key))
				if err != nil {
					return err
				}
				if found {
					return s.duplicate(key)
				}
			}
		}
	}
	event := sqlast.TriggerInsert
	if existing != nil {
		final, matched, err := c.resolveConflictUpdateDocumentWith(
			s.exec, s.statement, s.insert.Table, key, existing, document, s.args,
			state.schema, s.meta, limits, &state.validationTape, s.extractKey,
			s.actionMeta != nil,
		)
		if err != nil || !matched {
			return err
		}
		document, event = final, sqlast.TriggerUpdate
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
	if s.events != nil {
		s.eventHead[0] = byte(event)
		binary.LittleEndian.PutUint32(s.eventHead[1:], uint32(len(existing)))
		if err := s.events.add(s.eventHead[:], existing, document); err != nil {
			return err
		}
	}
	if s.returning != nil {
		if err := s.returning.add(document); err != nil {
			return err
		}
	}
	if err := t.stageKnown(state, key, document, false, existed); err != nil {
		return err
	}
	if s.arbiter != nil {
		if err := s.arbiter.written(key, existing, document); err != nil {
			return err
		}
	}
	s.affected++
	return nil
}

// writtenByStatementLive reports whether a key that is live in the write set
// was written after the statement mark: an upsert may touch each key once.
func (s *insertSelectStream) writtenByStatementLive(key string) bool {
	if _, ok := s.mark.undo[key]; ok {
		return true
	}
	w := &s.state.writes
	if w.spill != nil {
		ordinal, _, ok := w.spill.find(key, w.spill.hash(key))
		return ok && ordinal >= uint64(s.mark.orderLen)
	}
	if s.mark.orderLen == 0 {
		return true
	}
	if s.preMark == nil {
		// The heap set is bounded by the spill threshold.
		s.preMark = make(map[string]struct{}, s.mark.orderLen)
		for _, k := range w.order[:s.mark.orderLen] {
			s.preMark[k] = struct{}{}
		}
	}
	_, before := s.preMark[key]
	return !before
}

// duplicate classifies a key that is already live: skipped under ON CONFLICT
// DO NOTHING, otherwise a duplicate either within this statement's source or
// against an existing row.
func (s *insertSelectStream) duplicate(key string) error {
	if s.insert.OnConflictDoNothing {
		return nil
	}
	return s.duplicateKey(key)
}

// duplicateKey reports a primary key that is already live.
func (s *insertSelectStream) duplicateKey(key string) error {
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
	if d.closed || d.replicatedApplyTable != nil || d.replicatedChildStageClaim != nil {
		return false
	}
	// Settle the catalog and revalidate the prepared view bindings first, as
	// the statement-local path does; a failure is reported by that path.
	if d.settleCatalogLocked() != nil || prepared.validateViewDependenciesLocked() != nil ||
		d.validateViewTableTargetLocked(m.Tree()) != nil {
		return false
	}
	insert := m.Tree().Insert
	t := d.tables[m.Table()]
	if insert == nil || t == nil || t.meta == nil || !stagedCommitEligible(t) {
		return false
	}
	return prepared.insertSource.statement != nil
}
