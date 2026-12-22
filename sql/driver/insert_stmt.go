package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"

	dml "github.com/thesyncim/vibedb/internal/stmt"
	"github.com/thesyncim/vibedb/internal/tableaccess"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

// insertBatchRows bounds how many VALUES rows are encoded before they are
// written.
const insertBatchRows = 256

// insertWork is one INSERT ... VALUES: the rows it stores, the table's rules
// for them and the steps that follow. A connection keeps it between
// statements.
type insertWork struct {
	write     dml.Write
	values    valuesInsert
	placement *placementBinding
	route     insertPreflightState
	row       int
	batch     int // rows to a batch

	after     []dml.After
	keys      insertedForeignKeys
	triggers  insertedTriggers
	returning returningRows
	log       dml.Log
}

// begin sets up the statement whose rows f encodes.
func (w *insertWork) begin(f valuesInsert, placement *placementBinding) {
	w.values, w.placement, w.row, w.batch = f, placement, 0, insertBatchRows
	w.route = insertPreflightState{text: w.route.text[:0]}
	w.after = w.after[:0]
	if f.rows.completes && f.rows.meta.compiledConstraintsFor().perRow {
		// An expression in VALUES may draw from the sequence a default also
		// draws from. PostgreSQL finishes one row before it starts the next.
		for i := range f.insert.Rows {
			if len(f.insert.Rows[i].Exprs) != 0 {
				w.batch = 1
				break
			}
		}
	}
}

// end drops what the statement lent and keeps the buffers.
func (w *insertWork) end() {
	w.values, w.placement = valuesInsert{}, nil
	w.keys, w.triggers, w.returning = insertedForeignKeys{}, insertedTriggers{}, returningRows{}
	clear(w.after)
}

// Each implements dml.Source over the rows of VALUES.
func (w *insertWork) Each(ctx context.Context, c *tableaccess.Changes, emit func() error) error {
	f := &w.values
	cancellable := contextCanCancel(ctx)
	for i := range f.insert.Rows {
		if cancellable {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
		}
		document, err := f.encode(&f.insert.Rows[i])
		if err != nil {
			return err
		}
		if c.Insert(nil, document); c.Len() < w.batch {
			continue
		}
		if err := emit(); err != nil {
			return err
		}
		if f.documents != nil {
			*f.documents = (*f.documents)[:0]
		}
	}
	return nil
}

// Apply implements dml.Rules.
func (w *insertWork) Apply(_ context.Context, in *tableaccess.Changes, from int, out *tableaccess.Changes) (int, error) {
	f := &w.values
	if f.keys != nil {
		*f.keys = (*f.keys)[:0]
	}
	for i := from; i < in.Len(); i++ {
		_, document := in.New(i)
		f.rows.refused = false
		document, key, err := f.complete(document)
		if err == nil && w.placement != nil {
			err = w.route.add(w.placement, document, w.row)
		}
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
	return k.t.checkParents(ctx, k.state, k.t.savepoints[k.mark].tables[k.state.name])
}

// insertedTriggers fires the AFTER triggers of an INSERT.
type insertedTriggers struct{ dmlTriggers }

func (d *insertedTriggers) Changed(ctx context.Context, c *tableaccess.Changes) error {
	if !d.afterRows {
		return nil
	}
	for i := range c.Len() {
		_, document := c.New(i)
		if err := d.fireRow(ctx, document, nil, sqlast.TriggerInsert); err != nil {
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

// insertValues runs a transaction's INSERT ... VALUES without ON CONFLICT.
func (t *tx) insertValues(ctx context.Context, m *txStatement, args []any, returning *query.Statement, returned *query.Cursor) (_ sqldriver.Result, resultErr error) {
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
	w.begin(valuesInsert{
		rows:      newInsertRows(len(tree.Rows), meta, state.schema, tree.Overriding, c.exprEnv(), m.limits.MaxDocumentBytes, &state.validationTape),
		statement: m.statement, insert: tree, args: args,
		primary: state.primary, primaries: state.incarnation.primaries, maxKeyBytes: m.limits.MaxKeyBytes,
		rawValidated: c.argsRawValidated,
		documents:    &work.batch, keys: &work.keys,
	}, c.clusterBinding(m.tableName))
	defer w.end()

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
	access := state.accessFor(t)
	rows, err := w.write.Run(ctx, w, dml.Target{Txn: (*txAccess)(t), Writer: access, Rules: w, After: w.after})
	if err != nil {
		return nil, err
	}
	if returning != nil {
		*returned = w.returning.cursor
	}
	return result{affected: rows}, nil
}
