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

func hasStatementTriggers(m *tableMeta, event ast.TriggerEvent) bool {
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
func fireStatementTriggers(m *tableMeta, event ast.TriggerEvent, after bool, emit triggerEmitter) error {
	if m == nil {
		return nil
	}
	for i := range m.Triggers {
		t := &m.Triggers[i]
		if !t.Statement || t.Transition || t.After != after || !t.matchesEvent(event) {
			continue
		}
		check := &m.compiledConstraintsFor().checks[i]
		if _, err := runRowTrigger(nil, triggerForEvent(check, event), *t, nil, nil, 0, emit); err != nil {
			return err
		}
	}
	return nil
}

// HasStatementTriggers reports whether event requires statement-level work.
func (c *ClusterTableConstraints) HasStatementTriggers(event ast.TriggerEvent) bool {
	return c != nil && hasStatementTriggers(c.meta, event)
}

// FireStatementTriggers executes the matching bindings in name order. Emit
// borrows the compiled statement and arguments for the duration of the call.
func (c *ClusterTableConstraints) FireStatementTriggers(event ast.TriggerEvent, after bool, emit triggerEmitter) error {
	if c == nil {
		return nil
	}
	return fireStatementTriggers(c.meta, event, after, emit)
}
