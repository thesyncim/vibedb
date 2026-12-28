package driver

import (
	"github.com/thesyncim/vibedb/internal/sqlfunc"
	ast "github.com/thesyncim/vibedb/sql"
)

func validStatementProgram(fn *sqlfunc.Trigger) bool {
	return fn.ReturnNull && len(fn.Columns) == 0 && fn.RewriteColumn == "" && fn.Body != ""
}

func (t *TriggerInfo) matchesEvent(event ast.TriggerEvent) bool {
	events := ast.TriggerEvent(t.Events)
	if events == 0 {
		events = ast.TriggerInsert | ast.TriggerUpdate
	}
	return events&event != 0
}

func (m *tableMeta) hasStatementTriggers(event ast.TriggerEvent) bool {
	if m == nil {
		return false
	}
	for i := range m.Triggers {
		t := &m.Triggers[i]
		if t.Statement && t.matchesEvent(event) {
			return true
		}
	}
	return false
}

// A statement has no OLD or NEW row. The same compiled action runs once
// even when the mutation matches no rows. The caller owns rollback.
func (m *tableMeta) fireStatementTriggers(event ast.TriggerEvent, after bool, emit triggerEmitter, agg *TransitionAggregates, tx ...TriggerTransaction) error {
	if m == nil {
		return nil
	}
	start := 0
	for i := range m.Triggers {
		t := &m.Triggers[i]
		if !t.Statement || t.After != after || !t.matchesEvent(event) {
			continue
		}
		if t.Transition {
			if m.queryTransition(i) {
				if agg == nil {
					return errTriggerShape
				}
				if err := agg.queries.emit(&m.compiledConstraintsFor().checks[i], emit); err != nil {
					return err
				}
			} else if m.bufferedJoin(i) {
				if agg == nil {
					return errTriggerShape
				}
				if err := agg.joins.emit(m, i, emit, tx...); err != nil {
					return err
				}
			} else if p := m.aggregateProgram(i); p != nil {
				if err := agg.emitAggregate(p, start, emit); err != nil {
					return err
				}
				start += len(p.fn.Aggregates)
			}
			if len(tx) > 0 {
				if sink, ok := tx[0].(interface{ EndTransitionInsert(*ast.Statement) error }); ok {
					a := m.compiledConstraintsFor().checks[i].triggerForEvent(event).action
					if err := sink.EndTransitionInsert(a.insert); err != nil {
						return err
					}
				}
			}
			continue
		}
		check := &m.compiledConstraintsFor().checks[i]
		if _, err := runRowTrigger(nil, check.triggerForEvent(event), *t, nil, nil, 0, emit, tx...); err != nil {
			return err
		}
	}
	return nil
}

// HasStatementTriggers reports whether event requires statement-level work.
func (c *ClusterTableConstraints) HasStatementTriggers(event ast.TriggerEvent) bool {
	return c != nil && c.meta.hasStatementTriggers(event)
}

// FireStatementTriggers executes the matching bindings in name order. Emit
// borrows the compiled statement and arguments for the duration of the call.
func (c *ClusterTableConstraints) FireStatementTriggers(event ast.TriggerEvent, after bool, emit triggerEmitter, agg *TransitionAggregates, tx ...TriggerTransaction) error {
	if c == nil {
		return nil
	}
	return c.meta.fireStatementTriggers(event, after, emit, agg, tx...)
}
