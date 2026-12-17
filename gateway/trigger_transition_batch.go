package gateway

import (
	"context"
	"sync"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
)

// Each INSERT SELECT owns one statement boundary, even when it produces no
// rows. Key by the borrowed compiled INSERT so two actions writing the same
// table have independent accumulators. No transition images are retained.
type transitionBatch struct {
	previous  *transitionBatch
	stmt      *sqlast.Statement
	target    *driver.ClusterTableConstraints
	depth     uint8
	started   bool
	aggregate *driver.TransitionAggregates
}

var transitionBatchPool sync.Pool

func popTransitionBatch(link **transitionBatch) {
	b := *link
	*link = b.previous
	if b.aggregate != nil {
		releaseTransitionAggregates(b.aggregate)
	}
	*b = transitionBatch{}
	transitionBatchPool.Put(b)
}

func (s *DistributedTxSession) openTransitionBatches(snap *Snapshot, source *driver.ClusterTableConstraints, event sqlast.TriggerEvent) error {
	return driver.VisitTransitionInserts(source, event, func(stmt *sqlast.Statement) error {
		target := snap.declaredTableConstraints(stmt.Table())
		if !target.HasStatementTriggers(sqlast.TriggerInsert) {
			return nil
		}
		b, _ := transitionBatchPool.Get().(*transitionBatch)
		if b == nil {
			b = new(transitionBatch)
		}
		*b = transitionBatch{previous: s.batch, stmt: stmt, target: target, depth: s.triggerDepth}
		s.batch = b
		return nil
	})
}

// Start on the first emitted row, or at statement completion if empty.
func (b *transitionBatch) start(ctx context.Context, snap *Snapshot, s *DistributedTxSession) error {
	if b.started {
		return nil
	}
	if err := s.runStatementTriggers(ctx, snap, b.target, sqlast.TriggerInsert, false, nil); err != nil {
		return err
	}
	if b.target.HasTransitionAggregates(sqlast.TriggerInsert) {
		b.aggregate = borrowTransitionAggregates()
	}
	b.started = true
	return nil
}

// The driver calls this after each named action. Remove the frame only
// after nested statements finish, since they may also edit the list.
func (e *distributedTriggerEmitter) EndTransitionInsert(stmt *sqlast.Statement) error {
	s := e.session
	for b := s.batch; b != nil; b = b.previous {
		if b.stmt != stmt || b.depth != s.triggerDepth {
			continue
		}
		if s.triggerDepth >= 32 {
			return sqlStateError{"54001", "trigger nesting depth exceeded"}
		}
		s.triggerDepth++
		err := b.start(e.ctx, e.snap, s)
		if err == nil {
			err = s.runStatementTriggers(e.ctx, e.snap, b.target, sqlast.TriggerInsert, true, b.aggregate)
		}
		s.triggerDepth--
		if err != nil {
			return err
		}
		link := &s.batch
		for *link != b {
			link = &(*link).previous
		}
		popTransitionBatch(link)
		return nil
	}
	return nil
}
