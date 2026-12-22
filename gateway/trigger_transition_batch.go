package gateway

import (
	"context"
	"sync"

	"github.com/thesyncim/vibedb/internal/stmt"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
)

// Each INSERT SELECT owns one statement boundary, even when it produces no
// rows. Key by the borrowed compiled INSERT so two actions writing the same
// table have independent accumulators. No transition images are retained.
type transitionBatch struct {
	previous *transitionBatch
	insert   *sqlast.Statement
	depth    int
	stream   stmt.RowStream[driver.ClusterTableConstraints]
	engine   *distributedTriggerEmitter
}

var transitionBatchPool sync.Pool

func popTransitionBatch(link **transitionBatch) {
	b := *link
	*link = b.previous
	b.engine.release()
	*b = transitionBatch{}
	transitionBatchPool.Put(b)
}

func (s *DistributedTxSession) openTransitionBatches(ctx context.Context, snap *Snapshot, source *driver.ClusterTableConstraints, event sqlast.TriggerEvent) error {
	return driver.VisitTransitionInserts(source, event, func(insert *sqlast.Statement) error {
		target := snap.declaredTableConstraints(insert.Table())
		if !target.HasStatementTriggers(sqlast.TriggerInsert) {
			return nil
		}
		b, _ := transitionBatchPool.Get().(*transitionBatch)
		if b == nil {
			b = new(transitionBatch)
		}
		*b = transitionBatch{previous: s.batch, insert: insert, depth: s.triggerDepth, engine: s.borrowTriggerEmitter(ctx, snap)}
		b.stream.Table, b.stream.Engine = target, b.engine
		b.stream.Add(sqlast.TriggerInsert, true)
		s.batch = b
		return nil
	})
}

// The driver calls this after each named action. Remove the frame only
// after nested statements finish, since they may also edit the list.
func (e *distributedTriggerEmitter) EndTransitionInsert(insert *sqlast.Statement) error {
	s := e.session
	for b := s.batch; b != nil; b = b.previous {
		if b.insert != insert || b.depth != s.triggerDepth {
			continue
		}
		if err := stmt.EnterTrigger(&s.triggerDepth); err != nil {
			return err
		}
		err := b.stream.End(e.ctx)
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
