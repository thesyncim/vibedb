package gateway

import (
	"context"
	"errors"
	"math"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/stmt"
	"github.com/thesyncim/vibedb/internal/tableaccess"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
	vibejson "github.com/thesyncim/vibejson"
)

// maxPooledInsertBytes bounds each buffer an idle clusterInsert keeps. A
// larger statement allocates its own and gives them up.
const maxPooledInsertBytes = 1 << 20
const indexEntryBytes = int(unsafe.Sizeof(vibejson.IndexEntry{}))

// clusterInsert is one INSERT, with or without ON CONFLICT. It prepares every
// row first, as PostgreSQL reads a value as its column's type before it stores
// any row, and is then the source of the statement's rows. The transaction
// copies keys and documents as it stages them. AFTER actions still read the
// documents, and each nested statement borrows its own clusterInsert.
type clusterInsert struct {
	keys  *pooledRowKey
	batch int // rows to a batch
	// refused is the error of the first row that broke NOT NULL or CHECK.
	// The rows before it still look for duplicate keys, which come first.
	refused error

	docs [][]byte // the rows to store, up to the refused one
	ends []int    // where each one's key ends in key

	doc, key []byte // arenas
	layout   query.InsertFlatLayout
	flat     driver.FlatInsertPlan
	tape     []vibejson.IndexEntry

	write   stmt.Write
	table   *clusterTable
	txn     clusterTxn
	upsert  stmt.Upsert
	update  clusterConflictUpdate
	effects insertEffects
	after   [1]stmt.After
}

var clusterInserts = memlife.NewPool(func() *clusterInsert { return &clusterInsert{table: allocClusterTable()} }, nil)

func (w *clusterInsert) release() {
	if w.keys != nil {
		rowKeyEncoders.Put(w.keys)
	}
	w.keys, w.refused = nil, nil
	w.docs = memlife.ResetSlice(w.docs, maxPooledInsertBytes/24)
	w.ends = memlife.ReuseCap(w.ends, maxPooledInsertBytes/8)
	w.doc = memlife.ReuseBytes(w.doc, maxPooledInsertBytes)
	w.key = memlife.ReuseBytes(w.key, maxPooledInsertBytes)
	w.flat.Reset()
	w.table.release(maxPooledInsertBytes)
	w.upsert.Release(maxPooledInsertBytes)
	w.txn = clusterTxn{
		tables: memlife.ResetSlice(w.txn.tables, 128),
		names:  memlife.ResetSlice(w.txn.names, 128),
	}
	w.update, w.effects, w.after[0] = clusterConflictUpdate{}, insertEffects{}, nil
	w.tape = memlife.ReuseCap(w.tape, maxPooledInsertBytes/indexEntryBytes)
	clusterInserts.Put(w)
}

// prepareValues runs every row of VALUES through its rules. A document that
// outlives the statement goes to the caller: into image when there is one,
// else into fresh memory.
func (w *clusterInsert) prepareValues(
	parsed *sqlast.Statement, text string, args []any,
	constraints *driver.ClusterTableConstraints, dml *query.DMLStatement,
	env driver.ExprEnv, maxDocBytes int, image *returningImage,
) error {
	insert := parsed.Insert
	rows := constraints.InsertRows(len(insert.Rows), insert.Overriding, env, maxDocBytes, &w.tape)
	flat := len(insert.Columns) != 0
	var encoder driver.FlatInsertEncoder
	if flat {
		layout := &w.layout
		if len(insert.Columns) > 128 {
			layout = new(query.InsertFlatLayout)
		}
		encoder = driver.NewFlatInsertEncoder(layout, insert, constraints)
		encoder.BindExpressions(text, env)
	}
	if !parsed.ReturnsRows() || len(insert.Rows) != 1 {
		image = nil
	}
	if parsed.ReturnsRows() && image == nil {
		w.docs, w.doc = nil, nil
		if flat && len(insert.Rows) > 1 {
			w.doc = make([]byte, 0, min(len(insert.Rows)*128, 32<<10))
		}
	}
	for i := range insert.Rows {
		row := &insert.Rows[i]
		var doc []byte
		var err error
		// The flat encoder writes canonical form except for raw JSON
		// arguments. Rows with expressions take another encoder.
		canonical := flat && len(row.Exprs) == 0 && !distributedRowHasRawJSON(row, args)
		switch {
		case !flat:
			if len(row.Values) != 1 {
				return ErrPlanParameters
			}
			doc, err = dml.Document(row.Values[0], args)
			if err == nil {
				doc, err = rows.Prepare(doc, canonical)
			}
		case image != nil:
			var buf []byte
			buf, doc, err = rows.PrepareFlatInto(image.buf[:0], &encoder, &w.flat, row, args, canonical)
			image.buf = buf[:0]
		default:
			w.doc, doc, err = rows.PrepareFlatInto(w.doc, &encoder, &w.flat, row, args, canonical)
		}
		if err != nil {
			if !rows.Refused() {
				return err
			}
			w.refused = err
			return nil
		}
		w.docs = append(w.docs, doc)
	}
	return nil
}

// restore checks rows an earlier attempt of the statement completed.
func (w *clusterInsert) restore(rows *driver.InsertRows, earlier [][]byte) error {
	w.docs = make([][]byte, 0, len(earlier)) // RETURNING may keep them
	for _, doc := range earlier {
		doc, err := rows.Restore(doc)
		if err != nil {
			if !rows.Refused() {
				return err
			}
			w.refused = err
			return nil
		}
		w.docs = append(w.docs, doc)
	}
	return nil
}

// open encodes every row's key and points the statement at its table.
func (w *clusterInsert) open(
	s *DistributedTxSession, snap *Snapshot, table string, pkPointers []string, programs []GlobalIndexProgram, readsClock bool,
) (err error) {
	if w.keys, err = borrowRowKey(pkPointers); err != nil {
		return err
	}
	for _, doc := range w.docs {
		if w.key, err = w.keys.Append(w.key, doc, math.MaxInt); err != nil {
			return err
		}
		w.ends = append(w.ends, len(w.key))
	}
	return w.table.reset(s, snap, table, programs, readsClock)
}

// Each implements stmt.Source.
func (w *clusterInsert) Each(_ context.Context, c *tableaccess.Changes, emit func() error) error {
	start := 0
	for i, end := range w.ends {
		c.Insert(w.key[start:end:end], w.docs[i])
		start = end
		if c.Len() == w.batch {
			if err := emit(); err != nil {
				return err
			}
		}
	}
	if w.refused == nil {
		return nil
	}
	if err := emit(); err != nil {
		return err
	}
	return w.refused
}

// store writes the rows. The caller holds the statement's savepoint. All of
// them form one batch, so one parallel round trip decides which keys exist.
func (w *clusterInsert) store(ctx context.Context) (int64, error) {
	w.batch = math.MaxInt
	return w.finish(w.write.Run(ctx, w, stmt.Target{Writer: w.table, After: w.steps()}))
}

// storeConflicts writes the rows of INSERT ... ON CONFLICT. A nil update is
// DO NOTHING.
func (w *clusterInsert) storeConflicts(
	ctx context.Context, s *DistributedTxSession, snap *Snapshot, table, arbiter string, update *clusterConflictUpdate,
) (int64, error) {
	w.batch = tableaccess.DefaultBatchRows
	w.txn.session, w.txn.snap = s, snap
	w.txn.tables, w.txn.names = append(w.txn.tables[:0], w.table), append(w.txn.names[:0], table)
	w.upsert.Rows, w.upsert.Table, w.upsert.Writer, w.upsert.Arbiter = w, w.table, w.table, arbiter
	if update != nil {
		w.update = *update
		w.update.keys = w.keys
		w.upsert.Action = &w.update
	}
	return w.finish(w.write.Run(ctx, &w.upsert, stmt.Target{Txn: &w.txn, Writer: w.table, After: w.steps()}))
}

func (w *clusterInsert) steps() []stmt.After {
	if !w.effects.needed() {
		return nil
	}
	w.after[0] = &w.effects
	return w.after[:]
}

func (w *clusterInsert) finish(rows int64, err error) (int64, error) {
	switch {
	case err == nil:
	case errors.Is(err, tableaccess.ErrKeyExists):
		err = driver.ErrDuplicatePrimaryKey
	case errors.Is(err, stmt.ErrRowChangedTwice):
		err = driver.ErrUpsertCardinality
	}
	return rows, err
}
