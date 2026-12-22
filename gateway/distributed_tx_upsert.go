package gateway

import (
	"bytes"
	"context"
	"math"

	"github.com/thesyncim/vibedb/internal/rowkey"
	"github.com/thesyncim/vibedb/internal/tableaccess"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
)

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

// insertEffects checks foreign keys, fires AFTER ROW triggers and collects
// RETURNING once the statement's rows are written.
type insertEffects struct {
	s           *DistributedTxSession
	snap        *Snapshot
	table       string
	constraints *driver.ClusterTableConstraints
	// Transition tables of the INSERT and of the UPDATE half.
	inserted, updated *driver.TransitionAggregates

	children, parents, actions, returning bool

	// all says that docs holds every row before any is written: a statement
	// without ON CONFLICT stores what it proposes.
	all  bool
	docs [][]byte // new rows, in statement order
	olds [][]byte // the row each replaced, nil for an insert; empty if none was
}

func (e *insertEffects) needed() bool { return e.children || e.parents || e.actions || e.returning }

func (e *insertEffects) Changed(_ context.Context, c *tableaccess.Changes) error {
	if e.all {
		return nil
	}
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

func (e *insertEffects) Done(ctx context.Context) error {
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
		for i, doc := range e.docs {
			var old []byte
			event, state := sqlast.TriggerInsert, e.inserted
			if len(e.olds) != 0 && e.olds[i] != nil {
				old, event, state = e.olds[i], sqlast.TriggerUpdate, e.updated
			}
			if err := e.s.observeAfterTriggerImages(ctx, e.snap, e.constraints, doc, old, event, state); err != nil {
				return err
			}
		}
	}
	return nil
}
