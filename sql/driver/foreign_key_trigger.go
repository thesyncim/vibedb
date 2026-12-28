package driver

import (
	"bytes"
	"context"

	"github.com/thesyncim/vibedb/internal/bytemap"
	ast "github.com/thesyncim/vibedb/sql"
)

// Trace potential cascading writes at catalog publication. Only schemas
// with triggered FK children need a directory. Mark each ancestor once,
// including cycles, so ordinary DML never walks the schema.
func (e *catalogLayoutEpoch) addCascadeParents(tables *nameTable[*table], child *table) {
	for _, fk := range child.meta.ForeignKeys {
		if (e.fkTriggerTargets != nil && e.fkTriggerTargets.HasString(fk.RefTable)) || (fk.OnDelete == fkActionNoAction || fk.OnDelete == fkActionRestrict) && (fk.OnUpdate == fkActionNoAction || fk.OnUpdate == fkActionRestrict) {
			continue
		}
		if e.fkTriggerTargets == nil {
			e.fkTriggerTargets = bytemap.NewSet(4)
		}
		e.fkTriggerTargets.AddString(fk.RefTable)
		if parent := tables.get(fk.RefTable); parent != nil {
			e.addCascadeParents(tables, parent)
		}
	}
}

func (d *database) fkTriggerTargetLocked(parent string) bool {
	e := d.layoutEpoch.Load()
	return e != nil && e.fkTriggerTargets != nil && e.fkTriggerTargets.HasString(parent)
}

type cascadeEvent struct {
	meta  *tableMeta
	event ast.TriggerEvent
}
type cascadeRow struct {
	cascadeEvent
	old, doc []byte
}
type cascadeActions struct {
	statements []cascadeEvent
	rows       []cascadeRow
}

// Keep transition images in the owning plan. DELETE may retire the page
// containing OLD. Patched UPDATE rows and their originals are plan-owned.
func (p *fkMutationPlan) queueCascade(m *tableMeta, event ast.TriggerEvent, old, doc []byte) error {
	statement := m.hasStatementTriggers(event)
	row := false
	for i := range m.Triggers {
		tr := &m.Triggers[i]
		if tr.After && (!tr.Statement || tr.Transition) && tr.matchesEvent(event) {
			row = true
			break
		}
	}
	if !statement && !row {
		return nil
	}
	if p.tx == nil && p.memory == nil {
		return errTriggerShape
	}
	if p.actions == nil {
		p.actions = &p.scratch.actions
	}
	e := cascadeEvent{m, event}
	if statement {
		seen := false
		for _, prior := range p.actions.statements {
			if prior == e {
				seen = true
				break
			}
		}
		if !seen {
			p.actions.statements = append(p.actions.statements, e)
		}
	}
	if row {
		if event == ast.TriggerDelete {
			old = bytes.Clone(old)
		}
		p.actions.rows = append(p.actions.rows, cascadeRow{e, old, doc})
	}
	return nil
}

func (a *cascadeActions) fire(ctx context.Context, s *stmt, after bool) error {
	// The plan is shared with the initiating statement. Borrow a separate
	// frame for each table/event that needs aggregation. Ordinary cascades
	// allocate no group slice and do not materialize a trigger plan here.
	type cascadeGroup struct {
		event cascadeEvent
		agg   *TransitionAggregates
	}
	var grouped []cascadeGroup
	var plan *localTriggerPlan
	if len(a.statements) != 0 {
		plan = s.localTriggers()
		parent := plan.aggregates
		plan.aggregates = nil
		defer func() { plan.aggregates = parent }()
	}
	if after {
		for _, e := range a.statements {
			if e.meta.hasTransitionAggregates(e.event) {
				found := false
				for i := range grouped {
					if grouped[i].event == e {
						found = true
						break
					}
				}
				if !found {
					grouped = append(grouped, cascadeGroup{event: e, agg: new(TransitionAggregates)})
				}
			}
		}
		for _, r := range a.rows {
			if len(grouped) > 0 {
				var agg *TransitionAggregates
				for i := range grouped {
					if grouped[i].event == r.cascadeEvent {
						agg = grouped[i].agg
						break
					}
				}
				plan.aggregates = agg
			}
			if err := s.fireLocalTrigger(ctx, r.meta, r.doc, r.old, r.event); err != nil {
				return err
			}
		}
	}
	for _, e := range a.statements {
		if len(grouped) > 0 {
			var agg *TransitionAggregates
			for i := range grouped {
				if grouped[i].event == e {
					agg = grouped[i].agg
					break
				}
			}
			plan.aggregates = agg
		}
		if err := s.fireLocalStatementTrigger(ctx, e.meta, e.event, after); err != nil {
			return err
		}
	}
	return nil
}

// applyTriggeredTx runs child BEFORE STATEMENT triggers, writes the cascaded
// rows, and runs child AFTER triggers. Callers that still have parent AFTER
// triggers to run call stageTriggeredTx instead and fire the child AFTER
// triggers afterwards so the order matches PostgreSQL 16.
func (p *fkMutationPlan) applyTriggeredTx(ctx context.Context) (err error) {
	t := p.tx
	if err = t.savepoint(triggerMark); err != nil {
		return err
	}
	defer func() { err = finishTriggerMark(t, err) }()
	s := p.triggerOwner
	if s == nil {
		s = &stmt{conn: t.conn}
		defer s.Close()
	}
	if err = p.stageTriggeredTx(ctx, s); err != nil {
		return err
	}
	return p.finishCascadeTx(ctx, s)
}

func (p *fkMutationPlan) stageTriggeredTx(ctx context.Context, s *stmt) error {
	t := p.tx
	p.db.mu.RUnlock()
	defer p.db.mu.RLock()
	t.staged = nil
	if err := p.actions.fire(ctx, s, false); err != nil {
		return err
	}
	p.db.mu.RLock()
	err := p.applyToTx(ctx)
	p.db.mu.RUnlock()
	return err
}

func (p *fkMutationPlan) finishCascadeTx(ctx context.Context, s *stmt) error {
	p.db.mu.RUnlock()
	defer p.db.mu.RLock()
	return p.actions.fire(ctx, s, true)
}

func (p *fkMutationPlan) applyTriggeredMemory(ctx context.Context) (err error) {
	c := p.memoryConn
	// Independent append-only audit tables cannot observe the pending FK
	// edits. Validate the final view, run effects under append marks, then
	// publish the edits once. A failed effect rewinds only its own targets.
	if s := p.triggerOwner; s != nil && c.memory != nil {
		lp := s.localTriggers()
		if p.independentEffects(lp) {
			mark := memoryTriggerMark{tables: lp.marks}
			lp.marks = lp.marks[:0]
			defer func() { err = c.finishMemoryTrigger(mark, err) }()
			if err = p.actions.fire(ctx, s, false); err != nil {
				return err
			}
			if err = p.validateMemoryRows(ctx); err != nil {
				return err
			}
			if err = p.actions.fire(ctx, s, true); err != nil {
				return err
			}
			if err = contextCheckpoint(ctx); err != nil {
				return err
			}
			p.publishMemoryRows()
			return nil
		}
		clear(lp.marks)
		lp.marks = lp.marks[:0]
	}
	var mark memoryTriggerMark
	if c.temps.inTx {
		if err = c.temps.savepoint(triggerMark); err != nil {
			return err
		}
	} else {
		c.temps.beginTx(false)
		mark.tx = &memoryTx{catalog: c.temps}
	}
	defer func() { err = c.finishMemoryTrigger(mark, err) }()
	s := p.triggerOwner
	if s == nil {
		s = &stmt{conn: c}
		defer s.Close()
	}
	if err = p.actions.fire(ctx, s, false); err != nil {
		return err
	}
	if err = p.applyMemoryRows(ctx); err != nil {
		return err
	}
	return p.actions.fire(ctx, s, true)
}

// stageTriggeredMemory runs child BEFORE STATEMENT triggers and applies the
// cascaded memory edits while leaving child AFTER triggers to run behind the
// parent's AFTER triggers. The caller holds the outer memory trigger mark.
func (p *fkMutationPlan) stageTriggeredMemory(ctx context.Context, s *stmt) error {
	if err := p.actions.fire(ctx, s, false); err != nil {
		return err
	}
	return p.applyMemoryRows(ctx)
}

func (p *fkMutationPlan) independentEffects(lp *localTriggerPlan) bool {
	for i := range p.tables {
		if len(p.tables[i].edits) == 0 {
			continue
		}
		if !lp.addTriggerTargets(p.memory.tables.get(p.tables[i].name).meta) {
			return false
		}
	}
	if len(lp.marks) == 0 || !lp.collectNestedTargets() {
		return false
	}
	for _, m := range lp.marks {
		if p.tableEditsLen(m.table.name) != 0 {
			return false
		}
	}
	return true
}
