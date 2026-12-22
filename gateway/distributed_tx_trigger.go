package gateway

import (
	"context"
	"sync"

	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
)

func (s *DistributedTxSession) execTriggeredDML(ctx context.Context, snap *Snapshot, parsed *sqlast.Statement, text string, args []any) (driver.Result, [][]byte, error) {
	return s.execTriggeredDMLInto(ctx, snap, parsed, text, args, nil)
}

// A statement can affect zero rows. Run these hooks outside the row loops
// and below the outer savepoint so a failed nested write rolls back its caller.
// ON CONFLICT DO UPDATE runs both statement events even without a conflict.
func (s *DistributedTxSession) execTriggeredDMLInto(ctx context.Context, snap *Snapshot, parsed *sqlast.Statement, text string, args []any, image *returningImage) (driver.Result, [][]byte, error) {
	var event sqlast.TriggerEvent
	switch parsed.Kind {
	case sqlast.KindInsert:
		event = sqlast.TriggerInsert
	case sqlast.KindUpdate:
		event = sqlast.TriggerUpdate
	case sqlast.KindDelete:
		event = sqlast.TriggerDelete
	default:
		return driver.Result{}, nil, ErrPlanParameters
	}
	c := snap.declaredTableConstraints(parsed.Table())
	// Failed nested writes, including FK actions, must unwind only their
	// own transition frames before a PL/pgSQL handler can continue.
	base := s.batch
	defer func() {
		for s.batch != base {
			popTransitionBatch(&s.batch)
		}
	}()
	primary := c.HasStatementTriggers(event)
	conflict := parsed.Insert != nil && parsed.Insert.OnConflictUpdate != nil && c.HasStatementTriggers(sqlast.TriggerUpdate)
	if primary {
		if err := s.runStatementTriggers(ctx, snap, c, event, false, nil); err != nil {
			return driver.Result{}, nil, err
		}
	}
	if conflict {
		if err := s.runStatementTriggers(ctx, snap, c, sqlast.TriggerUpdate, false, nil); err != nil {
			return driver.Result{}, nil, err
		}
	}
	var aggregate, onConflict *driver.TransitionAggregates
	if primary && c.HasTransitionAggregates(event) {
		aggregate = borrowTransitionAggregates()
		defer releaseTransitionAggregates(aggregate)
	}
	if conflict && c.HasTransitionAggregates(sqlast.TriggerUpdate) {
		onConflict = borrowTransitionAggregates()
		defer releaseTransitionAggregates(onConflict)
	}
	var res driver.Result
	var docs [][]byte
	var err error
	switch event {
	case sqlast.TriggerInsert:
		res, docs, err = s.execInsertRows(ctx, snap, parsed, text, args, c, aggregate, onConflict, image)
	case sqlast.TriggerUpdate:
		res, docs, err = s.execUpdateRows(ctx, snap, parsed, text, args, c, aggregate)
	case sqlast.TriggerDelete:
		res, docs, err = s.execDeleteRows(ctx, snap, parsed, text, args, c, aggregate)
	}
	if err == nil && conflict {
		err = s.runStatementTriggers(ctx, snap, c, sqlast.TriggerUpdate, true, onConflict)
	}
	if err == nil && primary {
		err = s.runStatementTriggers(ctx, snap, c, event, true, aggregate)
	}
	if err != nil {
		return driver.Result{}, nil, err
	}
	return res, docs, nil
}

func (s *DistributedTxSession) fireStatementTriggers(ctx context.Context, snap *Snapshot, c *driver.ClusterTableConstraints, event sqlast.TriggerEvent, after bool) error {
	if !c.HasStatementTriggers(event) {
		return nil
	}
	return s.runStatementTriggers(ctx, snap, c, event, after, nil)
}

func (s *DistributedTxSession) runStatementTriggers(ctx context.Context, snap *Snapshot, c *driver.ClusterTableConstraints, event sqlast.TriggerEvent, after bool, aggregate *driver.TransitionAggregates) error {
	// A transition INSERT SELECT requires permission and a valid target
	// even when the source statement changes no rows.
	if !after {
		err := c.ValidateTransitionTargets(event, func(table string) (*driver.ClusterTableConstraints, error) {
			if invoker := s.triggerInvoker; invoker != nil {
				if err := invoker.CheckTablePrivilege(ctx, table, sqlast.PrivInsert); err != nil {
					return nil, err
				}
			}
			if _, ok := snap.lookupDeclaration(table); !ok {
				return nil, driver.ErrTableNotFound
			}
			return snap.declaredTableConstraints(table), nil
		})
		if err != nil {
			return err
		}
	}
	e := s.borrowTriggerEmitter(ctx, snap)
	defer e.release()
	if err := c.FireStatementTriggers(event, after, e.emit, aggregate, e); err != nil {
		return err
	}
	if after {
		return nil
	}
	return s.openTransitionBatches(snap, c, event)
}

var errTriggerNeedsInteractive = sqlStateError{"0A000", "row trigger actions require interactive DML"}

// The outer statement owns the savepoint. Re-entering through ExecParsed
// would create another savepoint with the same name and reread the catalog.
func (s *DistributedTxSession) afterTriggerRow(ctx context.Context, snap *Snapshot, c *driver.ClusterTableConstraints, doc []byte, event sqlast.TriggerEvent) error {
	return s.afterTriggerImages(ctx, snap, c, doc, nil, event)
}

func (s *DistributedTxSession) afterTriggerImages(ctx context.Context, snap *Snapshot, c *driver.ClusterTableConstraints, doc, old []byte, event sqlast.TriggerEvent) error {
	e := s.borrowTriggerEmitter(ctx, snap)
	defer e.release()
	return c.AfterImages(doc, old, event, e.emit, e)
}

// The procedural VM holds its emitter until the current program returns.
// Reuse the callback across rows, borrowing a separate frame for recursion.
type distributedTriggerEmitter struct {
	session *DistributedTxSession
	ctx     context.Context
	snap    *Snapshot
	emit    func(*sqlast.Statement, string, []any) error
}

var distributedTriggerEmitters sync.Pool

func newDistributedTriggerEmitter() *distributedTriggerEmitter {
	e := new(distributedTriggerEmitter)
	e.emit = func(stmt *sqlast.Statement, text string, args []any) error {
		return e.session.emitTriggerInsert(e.ctx, e.snap, stmt, text, args)
	}
	return e
}

func (s *DistributedTxSession) borrowTriggerEmitter(ctx context.Context, snap *Snapshot) *distributedTriggerEmitter {
	e, _ := distributedTriggerEmitters.Get().(*distributedTriggerEmitter)
	if e == nil {
		e = newDistributedTriggerEmitter()
	}
	e.session, e.ctx, e.snap = s, ctx, snap
	return e
}

func (e *distributedTriggerEmitter) release() {
	e.session, e.ctx, e.snap = nil, nil, nil
	distributedTriggerEmitters.Put(e)
}

func (s *DistributedTxSession) emitTriggerInsert(ctx context.Context, snap *Snapshot, stmt *sqlast.Statement, text string, args []any) error {
	if s.triggerDepth >= 32 {
		return sqlStateError{"54001", "trigger nesting depth exceeded"}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if stmt == nil || stmt.Kind != sqlast.KindInsert || stmt.Insert == nil || stmt.Insert.Source != nil || stmt.Insert.HasConflictAction() || stmt.ReturnsRows() {
		return errTriggerNeedsInteractive
	}
	if invoker := s.triggerInvoker; invoker != nil {
		if err := invoker.CheckTablePrivilege(ctx, stmt.Table(), sqlast.PrivInsert); err != nil {
			return err
		}
	}
	for b := s.batch; b != nil; b = b.previous {
		if b.stmt == stmt && b.depth == s.triggerDepth {
			s.triggerDepth++
			err := b.start(ctx, snap, s)
			if err == nil {
				_, _, err = s.execInsertRows(ctx, snap, stmt, text, args, b.target, b.aggregate, nil, nil)
			}
			s.triggerDepth--
			return err
		}
	}
	s.triggerDepth++
	_, _, err := s.execTriggeredDML(ctx, snap, stmt, text, args)
	s.triggerDepth--
	return err
}
