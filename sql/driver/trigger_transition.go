package driver

import (
	"context"

	sqlstmt "github.com/thesyncim/vibedb/internal/stmt"
	ast "github.com/thesyncim/vibedb/sql"
)

func transitionEvent(events uint8, old bool) bool {
	event := ast.TriggerEvent(events)
	return event == ast.TriggerUpdate || old && event == ast.TriggerDelete || !old && event == ast.TriggerInsert
}

// A compiled insert identifies one transition statement. Two bindings
// with identical SQL still own independent nested statement boundaries.
func (m *tableMeta) visitTransitionPrograms(event ast.TriggerEvent, visit func(*TriggerInfo, *triggerProgram) error) error {
	if m == nil {
		return nil
	}
	for i := range m.Triggers {
		t := &m.Triggers[i]
		if !t.Transition || !t.matchesEvent(event) {
			continue
		}
		a := m.compiledConstraintsFor().checks[i].triggerForEvent(event).action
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
	return c.meta.visitTransitionPrograms(event, func(_ *TriggerInfo, a *triggerProgram) error { return visit(a.insert) })
}

func (m *tableMeta) validateTransitionTargets(event ast.TriggerEvent, lookup func(string) (*tableMeta, error)) error {
	return m.visitTransitionPrograms(event, func(_ *TriggerInfo, a *triggerProgram) error {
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
	stream  sqlstmt.RowStream[tableMeta]
}

func (p *localTriggerPlan) prepareTransitions(ctx context.Context, m *tableMeta, event ast.TriggerEvent) error {
	return m.visitTransitionPrograms(event, func(binding *TriggerInfo, a *triggerProgram) error {
		c := p.owner.conn
		target, err := c.transitionTarget(a.fn.InsertTable)
		if err != nil {
			return err
		}
		child := p.findChild(a.insert)
		// A memory UPDATE may replace the rows and rebuild compiled checks.
		// Reuse the child by immutable binding, and retire the stale AST key.
		if child == nil {
			for i := range p.children {
				if p.children[i].child.binding == binding {
					p.children[i].insert = a.insert
					child = p.children[i].child
					break
				}
			}
		}
		if !target.hasStatementTriggers(ast.TriggerInsert) {
			if child != nil {
				child.step.Close()
				for i := range p.children {
					if p.children[i].insert == a.insert {
						last := len(p.children) - 1
						p.children[i] = p.children[last]
						p.children[last] = transitionChildEntry{}
						p.children = p.children[:last]
						break
					}
				}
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
			child = &transitionChild{step: step, binding: binding}
			p.children = append(p.children, transitionChildEntry{insert: a.insert, child: child})
		}
		child.step.transitionChild = target
		child.stream = sqlstmt.RowStream[tableMeta]{}
		child.stream.Table, child.stream.Engine = target, child.step.localTriggers()
		child.stream.Add(ast.TriggerInsert, true)
		return child.step.checkRBAC()
	})
}

func (p *localTriggerPlan) EndTransitionInsert(insert *ast.Statement) error {
	if len(p.children) == 0 {
		return nil
	}
	child := p.findChild(insert)
	if child == nil {
		return nil
	}
	return child.stream.End(p.ctx)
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
	return c.meta.validateTransitionTargets(event, func(name string) (*tableMeta, error) {
		t, err := lookup(name)
		if t == nil || err != nil {
			return nil, err
		}
		return t.meta, nil
	})
}
