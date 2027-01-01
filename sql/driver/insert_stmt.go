package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"math"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	dml "github.com/thesyncim/vibedb/pkg/stmt"
	"github.com/thesyncim/vibedb/pkg/tableaccess"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

// insertBatchRows bounds how many VALUES rows are encoded before they are
// written.
const insertBatchRows = 256

// insertWork is one INSERT: the rows it stores, the table's rules
// for them and the steps that follow. A connection keeps it between
// statements.
type insertWork struct {
	write      dml.Write
	values     valuesInsert
	placement  *placementBinding
	route      insertPreflightState
	row        int
	batch      int  // rows to a batch
	cancels    bool // the statement's context can be canceled
	encode     bool // Each encodes rows directly into its batch (ON CONFLICT)
	hasArbiter bool // arbiter was already resolved by the caller
	arbiter    string
	selected   [][]byte // the query's rows, in place of VALUES

	upsert   dml.Upsert
	conflict conflictUpdate

	after     []dml.After
	keys      insertedForeignKeys
	updated   updatedParents
	triggers  insertedTriggers
	returning returningRows
	log       dml.Log
}

// begin sets up a statement that takes batches of at most batch rows. The
// caller fills in the encoder of its rows, which is zero.
func (w *insertWork) begin(ctx context.Context, placement *placementBinding, batch int) *valuesInsert {
	w.placement, w.row, w.batch = placement, 0, batch
	if placement != nil {
		w.route = insertPreflightState{Text: w.route.Text[:0]}
	}
	w.after, w.cancels = w.after[:0], contextCanCancel(ctx)
	return &w.values
}

// end drops what the statement lent and keeps the buffers.
func (w *insertWork) end() {
	tsvScratch, tsvBuf := w.values.tsvScratch, w.values.tsvBuf[:0]
	exprPlan := w.values.exprPlan
	exprPlan.reset()
	w.values, w.placement, w.selected, w.encode, w.hasArbiter, w.arbiter = valuesInsert{tsvScratch: tsvScratch, tsvBuf: tsvBuf, exprPlan: exprPlan}, nil, nil, false, false, ""
	if w.upsert.Rows != nil {
		w.upsert.Release(maxRetainedAccessBytes)
		w.conflict = conflictUpdate{}
	}
	if len(w.after) != 0 {
		w.updated, w.keys = updatedParents{}, insertedForeignKeys{}
		w.triggers, w.returning = insertedTriggers{}, returningRows{}
		clear(w.after)
	}
}

// Each implements dml.Source. It only counts the rows of VALUES or the query:
// Apply encodes each one, because an expression in it may draw from the
// sequence that the row's defaults draw from next.
func (w *insertWork) Each(ctx context.Context, c *tableaccess.Changes, emit dml.Emitter) error {
	if w.encode {
		return w.encodeEach(ctx, c, emit)
	}
	total := len(w.values.insert.Rows) + len(w.selected)
	for i := range total {
		if c.Insert(nil, nil); c.Len() == w.batch && i+1 < total {
			if err := emit.Emit(); err != nil {
				return err
			}
		}
	}
	return nil
}

func (w *insertWork) resetBatchArenas() {
	f := &w.values
	if f.keys != nil {
		*f.keys = (*f.keys)[:0]
	}
	if f.documents != nil {
		*f.documents = (*f.documents)[:0]
	}
}

func (w *insertWork) encodeRow(ctx context.Context) ([]byte, string, error) {
	if w.cancels {
		if err := contextCheckpoint(ctx); err != nil {
			return nil, "", err
		}
	}
	w.values.rows.refused = false
	document, key, err := w.next()
	if err == nil && w.placement != nil {
		err = w.route.Add(w.placement, document, w.row)
	}
	return document, key, err
}

// encodeEach encodes rows directly into c in batches of w.batch, avoiding an
// intermediate placeholder batch when Upsert runs without separate Rules.
func (w *insertWork) encodeEach(ctx context.Context, c *tableaccess.Changes, emit dml.Emitter) error {
	f := &w.values
	w.resetBatchArenas()
	if p := f.rows.triggerPlan; p != nil {
		prev := p.ctx
		p.ctx = ctx
		defer func() { p.ctx = prev }()
	}
	total := len(f.insert.Rows) + len(w.selected)
	for range total {
		document, key, err := w.encodeRow(ctx)
		if err != nil {
			if !f.rows.refused {
				c.Reset()
				return err
			}
			if c.Len() != 0 {
				if first := emit.Emit(); first != nil {
					return first
				}
			}
			return err
		}
		c.Insert(byteview.Bytes(key), document)
		w.row++
		if c.Len() == w.batch {
			if err := emit.Emit(); err != nil {
				return err
			}
			w.resetBatchArenas()
		}
	}
	return nil
}

// next encodes and completes the statement's next row.
func (w *insertWork) next() ([]byte, string, error) {
	if w.selected != nil {
		return w.values.complete(w.selected[w.row])
	}
	return w.values.row(&w.values.insert.Rows[w.row])
}

// Apply implements dml.Rules.
func (w *insertWork) Apply(ctx context.Context, in *tableaccess.Changes, from int, out *tableaccess.Changes) (int, error) {
	f := &w.values
	w.resetBatchArenas()
	if p := f.rows.triggerPlan; p != nil {
		prev := p.ctx
		p.ctx = ctx
		defer func() { p.ctx = prev }()
	}
	for i := from; i < in.Len(); i++ {
		document, key, err := w.encodeRow(ctx)
		if err != nil {
			if !f.rows.refused {
				// PostgreSQL reads a value as its column's type before it
				// stores any row, so this comes before a duplicate key.
				out.Reset()
			}
			return i - from, err
		}
		out.Insert(byteview.Bytes(key), document)
		w.row++
	}
	return in.Len() - from, nil
}

// insertedForeignKeys checks that every inserted row's parents exist, once
// all rows are written: a row may refer to a later one.
type insertedForeignKeys struct {
	t     *tx
	state *txTable
	mark  int // depth of the statement's savepoint
}

func (*insertedForeignKeys) Changed(context.Context, *tableaccess.Changes) error { return nil }

func (k *insertedForeignKeys) Done(ctx context.Context) error {
	return k.t.checkParents(ctx, k.state, k.t.savepoints[k.mark].tableMark(k.state.name))
}

// insertedTriggers fires the AFTER triggers of an INSERT, and of the updates
// an ON CONFLICT makes instead.
type insertedTriggers struct{ dmlTriggers }

func (d *insertedTriggers) Changed(ctx context.Context, c *tableaccess.Changes) error {
	if !d.afterRows {
		return nil
	}
	for i := range c.Len() {
		event := sqlast.TriggerInsert
		if c.Kind(i) == tableaccess.Update {
			event = sqlast.TriggerUpdate
		}
		_, old := c.Old(i)
		_, document := c.New(i)
		if err := d.fireRow(ctx, document, old, event); err != nil {
			return err
		}
	}
	return nil
}

func (d *insertedTriggers) Done(ctx context.Context) error { return d.fireAfter(ctx) }

// returningRows runs RETURNING over the rows a statement stored.
type returningRows struct {
	conn      *conn
	statement *query.Statement
	cursor    query.Cursor
	started   bool
}

func (r *returningRows) start() {
	if !r.started {
		r.conn.pointDocs.Reset()
		r.started = true
	}
}

func (r *returningRows) Changed(_ context.Context, c *tableaccess.Changes) error {
	r.start()
	for i := range c.Len() {
		_, document := c.New(i)
		if _, err := r.conn.pointDocs.Append(document); err != nil {
			return err
		}
	}
	return nil
}

func (r *returningRows) Done(context.Context) error {
	r.start()
	cursor, err := r.statement.RunInto(&r.conn.exec, query.FromSegment(&r.conn.pointDocs), nil)
	if err == nil {
		r.cursor = cursor
	}
	return err
}

// insertRows runs a transaction's INSERT ... VALUES, and an INSERT ... SELECT
// with ON CONFLICT that cannot stream.
func (t *tx) insertRows(ctx context.Context, m *txStatement, args []any, returning *query.Statement, returned *query.Cursor) (_ sqldriver.Result, resultErr error) {
	if returning != nil && returned == nil {
		return nil, errors.New("vibedb: internal RETURNING cursor is nil")
	}
	c, state, work, tree := t.conn, m.state, m.work, m.statement.Tree().Insert
	if len(tree.Rows) > m.limits.MaxBatchDocuments {
		return nil, fmt.Errorf(
			"%w: INSERT has %d rows and a transaction holds at most %d for table %q: %w",
			ErrTransactionTooLarge, len(tree.Rows), m.limits.MaxBatchDocuments, m.tableName, durable.ErrBatchTooLarge,
		)
	}
	meta := state.incarnation.meta
	w := &work.insert
	v := w.begin(ctx, c.clusterBinding(m.tableName), insertBatchRows)
	v.rows.begin(len(tree.Rows), meta, state.schema, tree.Overriding, c.exprEnv(), m.limits.MaxDocumentBytes, &state.validationTape)
	if m.triggers.beforeDynamic {
		v.rows.triggerPlan, _ = m.triggers.Engine.(*localTriggerPlan)
	}
	v.statement, v.insert, v.args = m.statement, tree, args
	v.primary, v.primaries, v.maxKeyBytes = state.primary, state.incarnation.primaries, m.limits.MaxKeyBytes
	v.rawValidated = c.argsRawValidated
	v.documents, v.keys = &work.batch, &work.keys
	v.allDirectFlat = true
	defer w.end()
	access := state.accessFor(t)
	source, rules, err := w.source(c, access, access, m.limits, m.actionMeta != nil)
	if err != nil {
		return nil, err
	}
	if tree.HasConflictAction() {
		if err := access.probe.open(state.uniqueIndexes); err != nil {
			return nil, err
		}
		defer access.probe.close()
	}
	if tree.Source != nil {
		if w.selected, err = t.selectConflictRows(ctx, m, args); err != nil {
			return nil, err
		}
	}

	if tree.OnConflictUpdate != nil && t.referenced(m.tableName) {
		w.updated = updatedParents{t: t, owner: m.prepared, table: m.tableName}
		w.after = append(w.after, &w.updated)
	}
	if tree.OnConflictUpdate != nil && meta.Partitioning != nil && meta.Partitioning.isChild() && t.partConflict == nil {
		w.after = append(w.after, &partitionChildUpdateGuard{db: c.db, table: state.incarnation})
	}
	if len(meta.ForeignKeys) != 0 {
		w.keys = insertedForeignKeys{t: t, state: state, mark: len(t.savepoints)}
		w.after = append(w.after, &w.keys)
	}
	last := &w.after
	if after := m.triggers.afterRows || m.triggers.afterStatement; after {
		// Trigger statements reuse the connection's scratch, so they and
		// RETURNING read the rows back from a log.
		if !m.triggers.beforeStatement && c.triggerDepth == 0 {
			if err := t.savepoint(triggerMark); err != nil {
				return nil, err
			}
			w.keys.mark++
			defer func() { resultErr = finishTriggerMark(t, resultErr) }()
		}
		defer w.log.Close()
		w.log.Readers = w.log.Readers[:0]
		last = &w.log.Readers
		w.after = append(w.after, &w.log)
		w.triggers = insertedTriggers{m.triggers}
		*last = append(*last, &w.triggers)
	}
	if returning != nil {
		w.returning = returningRows{conn: c, statement: returning}
		*last = append(*last, &w.returning)
	}
	canCanonical := w.selected == nil && !tree.HasConflictAction() &&
		!m.triggers.beforeDynamic && !m.triggers.afterRows && !m.triggers.afterStatement &&
		!state.nonCanonicalStaged
	prevCanonical := t.canonicalInsertActive
	if canCanonical {
		t.canonicalInsertActive = true
		v.canonicalActive = &t.canonicalInsertActive
	} else {
		state.nonCanonicalStaged = true
	}
	rows, err := w.write.Run(ctx, source, dml.Target{Whole: true, Txn: (*txAccess)(t), Writer: access, Rules: rules, After: w.after})
	v.canonicalActive = nil
	t.canonicalInsertActive = prevCanonical
	if canCanonical {
		if v.allDirectFlat {
			state.canonicalStaged = true
		} else {
			state.nonCanonicalStaged = true
		}
	}
	if err != nil {
		return nil, conflictError(err)
	}
	if returning != nil {
		*returned = w.returning.cursor
	}
	return result{affected: rows}, nil
}

// insertedParents is insertedForeignKeys outside a transaction.
type insertedParents struct{ access *fileAccess }

func (*insertedParents) Changed(context.Context, *tableaccess.Changes) error { return nil }

func (p *insertedParents) Done(ctx context.Context) error {
	a := p.access
	return a.c.db.validateInsertForeignKeysAutocommitLocked(ctx, a.name, a.table, a.rows)
}

// fileInsert is what a connection keeps for INSERT ... VALUES into file
// tables outside a transaction.
type fileInsert struct {
	work    insertWork
	access  fileAccess
	parents insertedParents
}

// insertValuesLocked runs INSERT ... VALUES without ON CONFLICT into a file
// table outside a transaction.
func (c *conn) insertValuesLocked(ctx context.Context, statement *query.DMLStatement, args []any, t *table, limits durable.Options, returning *query.Statement, returned *query.Cursor) (sqldriver.Result, error) {
	if returning != nil && returned == nil {
		return nil, errors.New("vibedb: internal RETURNING cursor is nil")
	}
	tree := statement.Tree().Insert
	if c.fileInsert == nil {
		c.fileInsert = new(fileInsert)
	}
	f := c.fileInsert
	w, access := &f.work, &f.access
	c.flatInsertBuf, c.insertKeyRaw = c.flatInsertBuf[:0], c.insertKeyRaw[:0]
	v := w.begin(ctx, c.clusterBinding(tree.Table), math.MaxInt)
	v.rows.begin(len(tree.Rows), t.meta, t.schema, tree.Overriding, c.exprEnv(), limits.MaxDocumentBytes, &c.insertTape)
	v.statement, v.insert, v.args = statement, tree, args
	v.primary, v.primaries, v.maxKeyBytes = t.primary, t.primaries, limits.MaxKeyBytes
	v.rawValidated, v.storeChecksTypes = c.argsRawValidated, true
	v.documents, v.keys = &c.flatInsertBuf, &c.insertKeyRaw
	*access = fileAccess{c: c, table: t, name: tree.Table, limits: limits, claims: access.claims, rows: c.insertSeeds[:0], values: &w.values}
	defer func() {
		c.insertSeeds, access.rows = access.rows, nil
		access.c, access.table = nil, nil
		w.end()
		c.resetInsertScratch()
	}()
	if len(t.meta.ForeignKeys) != 0 {
		f.parents.access = access
		w.after = append(w.after, &f.parents)
	}
	if returning != nil {
		w.returning = returningRows{conn: c, statement: returning}
		w.after = append(w.after, &w.returning)
	}
	rows, err := w.write.Run(ctx, w, dml.Target{Whole: true, Txn: access, Writer: access, Rules: w, After: w.after})
	if err == nil {
		err = access.Commit(ctx)
	}
	if err != nil {
		return nil, err
	}
	if returning != nil {
		*returned = w.returning.cursor
	}
	return affectedResult(rows), nil
}

// memoryParents checks that every stored row's parents exist and records the
// links to them, once all rows are written. It also runs the ON UPDATE rules
// of the foreign keys that refer to a changed row.
type memoryParents struct {
	access *memoryAccess
	owner  *stmt
}

func (*memoryParents) Changed(context.Context, *tableaccess.Changes) error { return nil }

func (p *memoryParents) Done(ctx context.Context) error {
	a := p.access
	c, t := a.c, a.table
	if len(a.updated) != 0 || !t.directFKs() {
		plan := c.memoryFKPlan()
		defer plan.close()
		plan.triggerOwner = p.owner
		for i := range a.undo {
			u := &a.undo[i]
			now := t.rows.get(u.key)
			plan.recordEdit(t.name, u.key, u.old, now, now == nil, u.old != nil)
		}
		return plan.stageMemoryRows(ctx, t, a.updated)
	}
	for i := range a.undo {
		if i&255 == 0 {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
		}
		key := a.undo[i].key
		document := t.rows.get(key)
		if document == nil {
			for j := range t.fks {
				t.fks[j].unlink(key)
			}
			continue
		}
		if err := c.temps.checkDirectFKs(t, document); err != nil {
			return err
		}
		t.publishFKs(key)
	}
	return nil
}

// memoryInsert is what a connection keeps for INSERT into memory tables.
type memoryInsert struct {
	work    insertWork
	access  memoryAccess
	parents memoryParents
	keys    []byte
}

// insertRowsMemory runs INSERT into a memory or temporary table. selected
// holds the rows of its query, if it has one. The caller fires BEFORE
// STATEMENT triggers and owns the savepoint of a statement with triggers.
func (c *conn) insertRowsMemory(ctx context.Context, s *stmt, t *tempTable, args []any, selected [][]byte, actions bool, arbiter string, triggers *dmlTriggers, returning *query.Statement, returned *query.Cursor, recordTxUndo bool) (int64, error) {
	if returning != nil && returned == nil {
		return 0, errors.New("vibedb: internal RETURNING cursor is nil")
	}
	tree, limits := s.tree.Insert, tempMutationLimits()
	// A trigger's own INSERT may run while this one fires its triggers.
	m := c.memoryInsert
	if c.memoryInsert = nil; m == nil {
		m = new(memoryInsert)
	}
	w, access := &m.work, &m.access
	c.flatInsertBuf = c.flatInsertBuf[:0]
	v := w.begin(ctx, nil, insertBatchRows)
	v.rows.begin(len(tree.Rows)+len(selected), t.meta, t.schema, tree.Overriding, c.exprEnv(), limits.MaxDocumentBytes, &c.insertTape)
	if triggers != nil && triggers.beforeDynamic {
		v.rows.triggerPlan, _ = triggers.Engine.(*localTriggerPlan)
	}
	v.statement, v.insert, v.args = s.mutation, tree, args
	v.primary, v.primaries, v.maxKeyBytes = t.primary, t.primaries, limits.MaxKeyBytes
	v.rawValidated = c.argsRawValidated
	v.documents, v.keys, v.memory = &c.flatInsertBuf, &m.keys, t
	w.selected = selected
	w.hasArbiter, w.arbiter = true, arbiter
	if len(tree.Rows)+len(selected) == 1 {
		// Rows of one batch cannot share a trigger's output buffer.
		w.values.rows.image = &c.triggerScratch
	}
	access.c, access.table = c, t
	defer func() {
		access.forget()
		access.c, access.table = nil, nil
		w.end()
		w.log.Close()
		if cap(m.keys) > maxRetainedFlatInsertBuf {
			m.keys = nil
		}
		if cap(c.flatInsertBuf) > maxRetainedFlatInsertBuf {
			c.flatInsertBuf = nil
		}
		c.memoryInsert = m
	}()
	source, rules, err := w.source(c, access, access, limits, actions)
	if err != nil {
		return 0, err
	}
	fires := triggers.afterRows || triggers.afterStatement
	cascades := tree.OnConflictUpdate != nil && t.incoming != 0
	if returning != nil {
		w.returning = returningRows{conn: c, statement: returning}
	}
	if returning != nil && cascades && !fires {
		// Only the caller's savepoint could undo a change to another table,
		// and there is none without triggers, so RETURNING runs before it.
		w.after = append(w.after, &w.returning)
	}
	if len(t.fks) != 0 || cascades {
		m.parents = memoryParents{access: access, owner: s}
		w.after = append(w.after, &m.parents)
	}
	last := &w.after
	if fires {
		w.log.Readers = w.log.Readers[:0]
		last = &w.log.Readers
		w.after = append(w.after, &w.log)
		w.triggers = insertedTriggers{*triggers}
		*last = append(*last, &w.triggers)
	}
	if returning != nil && (fires || !cascades) {
		*last = append(*last, &w.returning)
	}
	rows, err := w.write.Run(ctx, source, dml.Target{Txn: access, Writer: access, Rules: rules, After: w.after})
	if err == nil {
		if recordTxUndo {
			for _, u := range access.undo {
				c.temps.txUndo = append(c.temps.txUndo, tempTxUndo{tbl: t, key: u.key, old: u.old})
			}
		}
		if returning != nil {
			*returned = w.returning.cursor
		}
	}
	return rows, conflictError(err)
}
