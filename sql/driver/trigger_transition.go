package driver

import (
	"context"

	ast "github.com/thesyncim/vibedb/sql"
)

func transitionEvent(events uint8, old bool) bool {
	event := ast.TriggerEvent(events)
	return event == ast.TriggerUpdate || old && event == ast.TriggerDelete || !old && event == ast.TriggerInsert
}

// A compiled insert identifies one transition statement. Two bindings
// with identical SQL still own independent nested statement boundaries.
func visitTransitionPrograms(m *tableMeta, event ast.TriggerEvent, visit func(*TriggerInfo, *triggerProgram) error) error {
	if m == nil {
		return nil
	}
	for i := range m.Triggers {
		t := &m.Triggers[i]
		if !t.Transition || !t.matchesEvent(event) {
			continue
		}
		a := triggerForEvent(&m.compiledConstraintsFor().checks[i], event).action
		if a == nil || a.fn == nil || a.insert == nil {
			return errTriggerShape
		}
		if err := visit(t, a); err != nil {
			return err
		}
	}
	return nil
}

// VisitTransitionInserts reports the borrowed INSERT statement that will
// accompany each projected row, even when the source has no matching rows.
func VisitTransitionInserts(c *ClusterTableConstraints, event ast.TriggerEvent, visit func(*ast.Statement) error) error {
	if c == nil {
		return nil
	}
	return visitTransitionPrograms(c.meta, event, func(_ *TriggerInfo, a *triggerProgram) error { return visit(a.insert) })
}

func validateTransitionTargets(m *tableMeta, event ast.TriggerEvent, lookup func(string) (*tableMeta, error)) error {
	return visitTransitionPrograms(m, event, func(_ *TriggerInfo, a *triggerProgram) error {
		_, err := lookup(a.fn.InsertTable)
		return err
	})
}

// SQL streams a transition relation into one INSERT. Execute row handlers
// as documents arrive, and bracket the stream with exactly one pair of
// statement handlers. Starting lazily preserves source BEFORE ordering.
type transitionChild struct {
	step    *stmt
	binding *TriggerInfo
	started bool
}

func (p *localTriggerPlan) prepareTransitions(ctx context.Context, m *tableMeta, event ast.TriggerEvent) error {
	return visitTransitionPrograms(m, event, func(binding *TriggerInfo, a *triggerProgram) error {
		c := p.owner.conn
		target, err := c.transitionTarget(a.fn.InsertTable)
		if err != nil {
			return err
		}
		child := p.children[a.insert]
		// A memory UPDATE may replace the rows and rebuild compiled checks.
		// Reuse the child by immutable binding, and retire the stale AST key.
		if child == nil {
			for id, prior := range p.children {
				if prior.binding == binding {
					delete(p.children, id)
					p.children[a.insert] = prior
					child = prior
					break
				}
			}
		}
		if !hasStatementTriggers(target, ast.TriggerInsert) {
			if child != nil {
				child.step.Close()
				delete(p.children, a.insert)
			}
			return nil
		}
		if child == nil {
			step, err := c.prepareContext(ctx, a.fn.InsertSQL)
			if err != nil {
				return err
			}
			if step.tree.Kind != ast.KindInsert {
				step.Close()
				return errTriggerShape
			}
			if p.children == nil {
				p.children = make(map[*ast.Statement]*transitionChild)
			}

			child = &transitionChild{step: step, binding: binding}
			p.children[a.insert] = child
		}
		child.step.transitionChild = target
		child.started = false
		return child.step.checkRBAC()
	})
}

func (t *transitionChild) start(ctx context.Context) error {
	if t.started {
		return nil
	}
	if err := t.step.fireLocalStatementTrigger(ctx, t.step.transitionChild, ast.TriggerInsert, false); err != nil {
		return err
	}
	t.started = true
	return nil
}

func (p *localTriggerPlan) EndTransitionInsert(insert *ast.Statement) error {
	if len(p.children) == 0 {
		return nil
	}
	child := p.children[insert]
	if child == nil {
		return nil
	}
	if err := child.start(p.ctx); err != nil {
		return err
	}
	child.started = false
	return child.step.fireLocalStatementTrigger(p.ctx, child.step.transitionChild, ast.TriggerInsert, true)
}

func (c *conn) transitionTarget(name string) (*tableMeta, error) {
	// A temporary table shadows a durable one of the same name.
	if t := c.lookupTempTable(name); t != nil {
		return t.meta, nil
	}
	if c.memory != nil || c.tx == nil {
		return nil, ErrTableNotFound
	}
	if layout, ok := c.tx.tableLayoutAtBegin(name); ok && layout.incarnation != nil {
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
