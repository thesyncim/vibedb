package gateway

import (
	"context"
	"sync"

	"github.com/thesyncim/vibedb/internal/stmt"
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
	base, cascades, outer := s.batch, len(s.cascades), s.statement
	s.statement = nil
	defer func() {
		s.statement = outer
		s.dropCascades(cascades)
		for s.batch != base {
			popTransitionBatch(&s.batch)
		}
	}()
	statement := c.HasStatementTriggers(event)
	hasConflict := parsed.Insert != nil && parsed.Insert.OnConflictUpdate != nil
	conflict := hasConflict && c.HasStatementTriggers(sqlast.TriggerUpdate)
	if !statement && !conflict {
		res, docs, err := s.execRows(ctx, snap, parsed, text, args, c, event, nil, nil, image)
		if err == nil && len(s.cascades) != cascades {
			err = s.finishCascades(ctx, cascades)
		}
		if err != nil {
			return driver.Result{}, nil, err
		}
		return res, docs, nil
	}
	e := s.borrowTriggerEmitter(ctx, snap)
	defer e.release()
	work := clusterTriggers{Table: c, Engine: e}
	work.Add(event, statement)
	if hasConflict {
		work.Add(sqlast.TriggerUpdate, conflict)
	}
	if err := work.Before(ctx); err != nil {
		return driver.Result{}, nil, err
	}
	s.statement = &work
	res, docs, err := s.execRows(ctx, snap, parsed, text, args, c, event, e.frames[0], e.frames[1], image)
	if err == nil {
		err = work.Done(ctx)
	}
	if err == nil {
		err = s.finishCascades(ctx, cascades)
	}
	if err != nil {
		return driver.Result{}, nil, err
	}
	return res, docs, nil
}

func (s *DistributedTxSession) execRows(ctx context.Context, snap *Snapshot, parsed *sqlast.Statement, text string, args []any, c *driver.ClusterTableConstraints, event sqlast.TriggerEvent, aggregate, onConflict *driver.TransitionAggregates, image *returningImage) (driver.Result, [][]byte, error) {
	switch event {
	case sqlast.TriggerInsert:
		return s.execInsertRows(ctx, snap, parsed, text, args, c, aggregate, onConflict, image)
	case sqlast.TriggerUpdate:
		return s.execUpdateRows(ctx, snap, parsed, text, args, c, aggregate)
	default:
		return s.execDeleteRows(ctx, snap, parsed, text, args, c, aggregate)
	}
}

// clusterTriggers orders one statement's triggers on a cluster table.
type clusterTriggers = stmt.Triggers[driver.ClusterTableConstraints]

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
	return s.openTransitionBatches(ctx, snap, c, event)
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
	// frames hold the transition rows of each event of the statement that
	// borrowed the emitter as its stmt.TriggerEngine.
	frames [3]*driver.TransitionAggregates
}

// FireStatement runs the statement triggers for stmt.Triggers.
func (e *distributedTriggerEmitter) FireStatement(ctx context.Context, c *driver.ClusterTableConstraints, slot int, event sqlast.TriggerEvent, after bool) error {
	if err := e.session.runStatementTriggers(ctx, e.snap, c, event, after, e.frames[slot]); err != nil {
		return err
	}
	if !after && c.HasTransitionAggregates(event) {
		e.frames[slot] = borrowTransitionAggregates()
	}
	return nil
}

// FireRow runs the AFTER ROW triggers for stmt.Triggers.
func (e *distributedTriggerEmitter) FireRow(ctx context.Context, c *driver.ClusterTableConstraints, slot int, event sqlast.TriggerEvent, doc, old []byte) error {
	return e.session.observeAfterTriggerImages(ctx, e.snap, c, doc, old, event, e.frames[slot])
}

var distributedTriggerEmitters sync.Pool

func newDistributedTriggerEmitter() *distributedTriggerEmitter {
	e := new(distributedTriggerEmitter)
	e.emit = func(insert *sqlast.Statement, text string, args []any) error {
		return e.session.emitTriggerInsert(e.ctx, e.snap, insert, text, args)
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
	for i, frame := range e.frames {
		if frame != nil {
			releaseTransitionAggregates(frame)
			e.frames[i] = nil
		}
	}
	e.session, e.ctx, e.snap = nil, nil, nil
	distributedTriggerEmitters.Put(e)
}

func (s *DistributedTxSession) emitTriggerInsert(ctx context.Context, snap *Snapshot, insert *sqlast.Statement, text string, args []any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if insert == nil || insert.Kind != sqlast.KindInsert || insert.Insert == nil || insert.Insert.Source != nil || insert.Insert.HasConflictAction() || insert.ReturnsRows() {
		return stmt.ErrTriggerShape
	}
	if invoker := s.triggerInvoker; invoker != nil {
		if err := invoker.CheckTablePrivilege(ctx, insert.Table(), sqlast.PrivInsert); err != nil {
			return err
		}
	}
	depth := s.triggerDepth
	if err := stmt.EnterTrigger(&s.triggerDepth); err != nil {
		return err
	}
	defer func() { s.triggerDepth-- }()
	for b := s.batch; b != nil; b = b.previous {
		if b.insert == insert && b.depth == depth {
			err := b.stream.Start(ctx)
			if err == nil {
				_, _, err = s.execInsertRows(ctx, snap, insert, text, args, b.stream.Table, b.engine.frames[0], nil, nil)
			}
			return err
		}
	}
	_, _, err := s.execTriggeredDML(ctx, snap, insert, text, args)
	return err
}
