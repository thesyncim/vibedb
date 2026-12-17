package gateway

import (
	"context"
	"sync"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
)

// Nesting, ON CONFLICT and cascading mutations each have independent
// transition streams. Only statements declaring an aggregate borrow state.
var transitionAggregatesPool sync.Pool

func borrowTransitionAggregates() *driver.TransitionAggregates {
	a, _ := transitionAggregatesPool.Get().(*driver.TransitionAggregates)
	if a == nil {
		return new(driver.TransitionAggregates)
	}
	return a
}
func releaseTransitionAggregates(a *driver.TransitionAggregates) {
	a.Reset()
	transitionAggregatesPool.Put(a)
}
func (s *DistributedTxSession) observeAfterTriggerImages(ctx context.Context, snap *Snapshot, c *driver.ClusterTableConstraints, doc, old []byte, event sqlast.TriggerEvent, aggregate *driver.TransitionAggregates) error {
	if aggregate != nil {
		if err := aggregate.Observe(c, event, doc, old); err != nil {
			return err
		}
	}
	return s.afterTriggerImages(ctx, snap, c, doc, old, event)
}
func (s *DistributedTxSession) afterCascadeDelete(ctx context.Context, snap *Snapshot, c *driver.ClusterTableConstraints, docs [][]byte) error {
	var aggregate *driver.TransitionAggregates
	if c.HasTransitionAggregates(sqlast.TriggerDelete) {
		aggregate = borrowTransitionAggregates()
		defer releaseTransitionAggregates(aggregate)
	}
	for _, doc := range docs {
		if err := s.observeAfterTriggerImages(ctx, snap, c, nil, doc, sqlast.TriggerDelete, aggregate); err != nil {
			return err
		}
	}
	if !c.HasStatementTriggers(sqlast.TriggerDelete) {
		return nil
	}
	return s.runStatementTriggers(ctx, snap, c, sqlast.TriggerDelete, true, aggregate)
}
