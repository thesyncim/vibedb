package driver

import ast "github.com/thesyncim/vibedb/sql"

func transitionEvent(events uint8, old bool) bool {
	event := ast.TriggerEvent(events)
	return event == ast.TriggerUpdate || old && event == ast.TriggerDelete || !old && event == ast.TriggerInsert
}

// Projection inserts stream directly from affected rows. A target statement
// trigger would require grouping those inserts under a single statement
// boundary even on an empty source. Refuse that shape before any writes.
func validateTransitionTargets(m *tableMeta, event ast.TriggerEvent, lookup func(string) (*tableMeta, error)) error {
	if m == nil {
		return nil
	}
	for i := range m.Triggers {
		t := &m.Triggers[i]
		if !t.Transition || !t.matchesEvent(event) {
			continue
		}
		a := m.compiledConstraintsFor().checks[i].action
		if a == nil || a.fn == nil {
			return errTriggerShape
		}
		target, err := lookup(a.fn.InsertTable)
		if err != nil {
			return err
		}
		if len(a.fn.Aggregates) == 0 && hasStatementTriggers(target, ast.TriggerInsert) {
			return &wasmFuncError{"0A000", "transition projection target has an INSERT statement trigger"}
		}
	}
	return nil
}

func (c *conn) transitionTarget(name string) (*tableMeta, error) {
	if c.memory != nil {
		if t := c.lookupTempTable(name); t != nil {
			return t.meta, nil
		}
	} else if layout, ok := c.tx.tableLayoutAtBegin(name); ok && layout.incarnation != nil {
		return layout.incarnation.meta, nil
	}
	return nil, ErrTableNotFound
}

// ValidateTransitionTargets verifies projected inserts even on zero rows.
func (c *ClusterTableConstraints) ValidateTransitionTargets(event ast.TriggerEvent, lookup func(string) (*ClusterTableConstraints, error)) error {
	if c == nil {
		return nil
	}
	return validateTransitionTargets(c.meta, event, func(name string) (*tableMeta, error) {
		t, err := lookup(name)
		if t == nil || err != nil {
			return nil, err
		}
		return t.meta, nil
	})
}
