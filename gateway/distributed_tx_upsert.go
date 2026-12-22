package gateway

import (
	"bytes"
	"context"
	"errors"
	"math"

	"github.com/thesyncim/vibedb/internal/rowkey"
	"github.com/thesyncim/vibedb/internal/stmt"
	"github.com/thesyncim/vibedb/internal/tableaccess"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
)

// clusterUpsert is the working memory of one INSERT ... ON CONFLICT.
type clusterUpsert struct {
	upsert  stmt.Upsert
	write   stmt.Write
	txn     clusterTxn
	rows    preparedRows
	update  clusterConflictUpdate
	effects upsertEffects
	after   [1]stmt.After
}

func (u *clusterUpsert) release() {
	u.upsert.Release(maxPooledInsertBytes)
	clear(u.txn.tables)
	u.txn = clusterTxn{tables: u.txn.tables[:0], names: u.txn.names[:0]}
	u.rows, u.update, u.effects = preparedRows{}, clusterConflictUpdate{}, upsertEffects{}
}

// upsertPreparedRows runs INSERT ... ON CONFLICT over checked rows. A nil
// update is DO NOTHING.
func (s *DistributedTxSession) upsertPreparedRows(
	ctx context.Context, snap *Snapshot, table string, pkPointers []string,
	programs []GlobalIndexProgram, docs [][]byte, b *distributedInsertBuffer,
	arbiter string, update *clusterConflictUpdate, effects *upsertEffects,
) (int64, error) {
	encoder, err := borrowRowKey(pkPointers)
	if err != nil {
		return 0, err
	}
	defer releaseRowKey(encoder)
	if err := b.open(s, snap, table, programs, encoder, docs); err != nil {
		return 0, err
	}
	u := &b.upsert
	defer u.release()
	u.rows = preparedRows{keys: b.key, ends: b.ends, docs: docs}
	u.txn.session, u.txn.snap = s, snap
	u.txn.tables, u.txn.names = append(u.txn.tables[:0], b.table), append(u.txn.names[:0], table)
	u.upsert.Rows, u.upsert.Table, u.upsert.Writer, u.upsert.Arbiter = &u.rows, b.table, b.table, arbiter
	if update != nil {
		u.update = *update
		u.update.keys = encoder
		u.upsert.Action = &u.update
	}
	to := stmt.Target{Txn: &u.txn, Writer: b.table}
	if effects != nil {
		u.after[0] = effects
		to.After = u.after[:]
	}
	n, err := u.write.Run(ctx, &u.upsert, to)
	u.after[0] = nil
	switch {
	case errors.Is(err, tableaccess.ErrKeyExists):
		err = driver.ErrDuplicatePrimaryKey
	case errors.Is(err, stmt.ErrRowChangedTwice):
		err = driver.ErrUpsertCardinality
	}
	return n, err
}

// preparedRows proposes rows whose rules already ran.
type preparedRows struct {
	keys []byte
	ends []int
	docs [][]byte
}

func (p *preparedRows) Each(_ context.Context, c *tableaccess.Changes, emit func() error) error {
	start := 0
	for i, end := range p.ends {
		c.Insert(p.keys[start:end:end], p.docs[i])
		start = end
		if c.Len() == tableaccess.DefaultBatchRows {
			if err := emit(); err != nil {
				return err
			}
		}
	}
	return nil
}

// clusterConflictUpdate is DO UPDATE's SET and WHERE.
type clusterConflictUpdate struct {
	dml         *query.DMLStatement
	exec        *query.Exec // set when SET or WHERE holds an expression
	action      *sqlast.InsertConflictUpdate
	args        []any
	maxDocBytes int
	constraints *driver.ClusterTableConstraints
	env         driver.ExprEnv
	keys        *rowkey.Encoder
}

func (u *clusterConflictUpdate) Update(_ context.Context, dst, old, excluded []byte) ([]byte, int, bool, error) {
	doc, ok, err := materializeInteractiveConflictUpdate(
		u.dml, u.exec, u.action, old, excluded, u.args, u.maxDocBytes, u.constraints, u.env,
	)
	if err != nil || !ok {
		return dst, 0, false, err
	}
	start := len(dst)
	if dst, err = u.keys.Append(dst, doc, math.MaxInt); err != nil {
		return dst, 0, false, err
	}
	key := len(dst) - start
	return append(dst, doc...), key, true, nil
}

// upsertEffects checks foreign keys, fires AFTER ROW triggers and collects
// RETURNING once the statement's rows are written.
type upsertEffects struct {
	s           *DistributedTxSession
	snap        *Snapshot
	table       string
	constraints *driver.ClusterTableConstraints
	// Transition tables of the INSERT and of the UPDATE half.
	inserted, updated *driver.TransitionAggregates

	children, parents, actions, returning bool

	docs [][]byte // new rows, in statement order
	olds [][]byte // the row each replaced, nil for an insert
}

func (e *upsertEffects) needed() bool { return e.children || e.parents || e.actions || e.returning }

func (e *upsertEffects) Changed(_ context.Context, c *tableaccess.Changes) error {
	for i := range c.Len() {
		_, doc := c.New(i)
		var old []byte
		if c.Kind(i) == tableaccess.Update {
			// An updated row lives in the upsert's scratch. An inserted one
			// is the statement's own document.
			doc = bytes.Clone(doc)
			if e.parents || e.actions {
				_, old = c.Old(i)
				old = bytes.Clone(old)
			}
		}
		e.docs = append(e.docs, doc)
		if e.parents || e.actions {
			e.olds = append(e.olds, old)
		}
	}
	return nil
}

func (e *upsertEffects) Done(ctx context.Context) error {
	if e.children && len(e.docs) != 0 {
		if err := e.s.validateClusterForeignKeysInteractive(ctx, e.snap, e.table, e.docs); err != nil {
			return err
		}
	}
	if e.parents {
		var moved []parentUpdateDocs
		for i, old := range e.olds {
			if old != nil {
				moved = append(moved, parentUpdateDocs{oldDoc: old, newDoc: e.docs[i]})
			}
		}
		if len(moved) != 0 {
			if err := e.s.enforceClusterForeignKeysOnUpdateInteractive(ctx, e.snap, e.table, moved, 0); err != nil {
				return err
			}
		}
	}
	if e.actions {
		for i, old := range e.olds {
			event, state := sqlast.TriggerInsert, e.inserted
			if old != nil {
				event, state = sqlast.TriggerUpdate, e.updated
			}
			if err := e.s.observeAfterTriggerImages(ctx, e.snap, e.constraints, e.docs[i], old, event, state); err != nil {
				return err
			}
		}
	}
	return nil
}
