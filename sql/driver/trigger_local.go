package driver

import (
	"context"
	"database/sql/driver"
	"errors"

	ast "github.com/thesyncim/vibedb-ext/sql"
	sqlstmt "github.com/thesyncim/vibedb/pkg/stmt"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibekit/bytemap"
)

var errTriggerShape = sqlstmt.ErrTriggerShape

const triggerMark = "\x00vibedb_trigger"

type triggerSavepoint interface {
	savepoint(string) error
	rollbackToSavepoint(string) error
	releaseSavepoint(string) error
}

func finishSavepointMark(mark triggerSavepoint, name string, err error) error {
	if err != nil {
		if undo := mark.rollbackToSavepoint(name); undo != nil {
			err = errors.Join(err, undo)
		}
	}
	if closeErr := mark.releaseSavepoint(name); closeErr != nil {
		return errors.Join(err, closeErr)
	}
	return err
}

func finishTriggerMark(mark triggerSavepoint, err error) error {
	return finishSavepointMark(mark, triggerMark, err)
}

// Resolve the target again inside the transaction. Concurrent schema changes
// either select the new binding or invalidate the transaction at commit.
func (c *conn) triggerAutocommit(ctx context.Context, mutation *query.DMLStatement, args []any, prepared *stmt, returning *query.Statement, returned *query.Cursor) (driver.Result, error) {
	// The implicit transaction reuses one connection-owned shell, so a
	// warm autocommit statement allocates nothing to open it.
	if c.implicitTx == nil {
		c.implicitTx = new(tx)
	}
	for attempt := 0; attempt < maxRowLockReadCommittedRetries; attempt++ {
		tx, err := c.beginDriverTx(ctx, driver.TxOptions{}, c.implicitTx)
		if err != nil {
			c.implicitTx = nil
			return nil, err
		}
		// Join-selected UPDATE and DELETE and secondary-unique upserts run on
		// their own row selectors, as they do inside an explicit transaction.
		var res driver.Result
		handled := false
		if prepared != nil && prepared.mutation == mutation {
			res, handled, err = c.tx.tryExecExtendedMutationCore(ctx, prepared, args, returning, returned)
		}
		if !handled {
			res, err = c.tx.execMutationCore(ctx, mutation, args, returning, returned, prepared)
		}
		if err != nil {
			c.dropReturningStream()
			if rollback := tx.Rollback(); rollback != nil {
				return nil, errors.Join(err, rollback)
			}
			if errors.Is(err, ErrTransactionConflict) {
				continue
			}
			return nil, err
		}
		if err = tx.Commit(); err != nil {
			c.dropReturningStream()
			if errors.Is(err, ErrTransactionConflict) {
				continue
			}
			return nil, err
		}
		return res, nil
	}
	return nil, errors.New("vibedb: autocommit statement exceeded conflict retry limit")
}

func (c *conn) triggerTargetLocked(m *query.DMLStatement) bool {
	updates := m.Kind() == query.DMLUpdate || m.Kind() == query.DMLDelete ||
		m.Kind() == query.DMLInsert && m.Tree().Insert.OnConflictUpdate != nil
	if updates && c.db.fkTriggerTargetLocked(m.Table()) {
		return true
	}
	t := c.db.tables.get(m.Table())
	if m.Kind() == query.DMLDelete {
		return t != nil && t.meta.hasDeleteTriggers()
	}
	return t != nil && t.meta.hasTriggerActions()
}

// Cache the compiled insert on the owning prepared statement. Do not retain
// row values or cancellation contexts between calls.
type transitionChildEntry struct {
	insert *ast.Statement
	child  *transitionChild
}

type localTriggerPlan struct {
	children []transitionChildEntry
	// aggregates is the frame in use. eventFrames keep the transition rows of
	// each of the statement's events apart, and warm across executions.
	aggregates  *TransitionAggregates
	eventFrames [3]*TransitionAggregates
	stepIdx     bytemap.Table[uint32]
	steps       []*stmt
	ctx         context.Context
	owner       *stmt
	callback    triggerEmitter
	marks       []memoryTriggerTable
	exception   *triggerExceptionMarks
}

func (p *localTriggerPlan) findChild(insert *ast.Statement) *transitionChild {
	for i := range p.children {
		if p.children[i].insert == insert {
			return p.children[i].child
		}
	}
	return nil
}

func (p *localTriggerPlan) emit(insert *ast.Statement, text string, args []any) error {
	if scoped := p.findChild(insert); scoped != nil {
		if err := scoped.stream.Start(p.ctx); err != nil {
			return err
		}
		_, err := scoped.step.exec(p.ctx, args)
		return err
	}
	c := p.owner.conn
	var child *stmt
	if idx, ok := p.stepIdx.GetString(text); ok {
		child = p.steps[idx]
	}
	if child == nil {
		var err error
		child, err = c.prepareContext(p.ctx, text)
		if err != nil {
			return err
		}
		if child.tree.Kind != ast.KindInsert || child.params != len(args) {
			child.Close()
			return errTriggerShape
		}
		// A prepared parent may outlive arbitrarily many trigger replacements.
		// Cap the retained plans at one full set of bindings.
		if len(p.steps) >= maxTableTriggers {
			for _, old := range p.steps {
				old.Close()
			}
			clear(p.steps)
			p.steps = p.steps[:0]
			p.stepIdx.Reset()
		}
		p.stepIdx.PutString(text, uint32(len(p.steps)))
		p.steps = append(p.steps, child)
	}
	_, err := child.exec(p.ctx, args)
	return err
}

func (s *stmt) localTriggers() *localTriggerPlan {
	if s.triggerPlan == nil {
		s.triggerPlan = &localTriggerPlan{owner: s}
		s.triggerPlan.callback = s.triggerPlan.emit
	}
	return s.triggerPlan
}

// FireStatement runs the statement triggers for sqlstmt.Triggers.
func (p *localTriggerPlan) FireStatement(ctx context.Context, meta *tableMeta, slot int, event ast.TriggerEvent, after bool) error {
	p.aggregates = p.eventFrames[slot]
	err := p.owner.fireLocalStatementTrigger(ctx, meta, event, after)
	if !after {
		p.eventFrames[slot] = p.aggregates
	}
	return err
}

// FireRow runs the AFTER ROW triggers for sqlstmt.Triggers.
func (p *localTriggerPlan) FireRow(ctx context.Context, meta *tableMeta, slot int, event ast.TriggerEvent, doc, old []byte) error {
	p.aggregates = p.eventFrames[slot]
	return p.owner.fireLocalTrigger(ctx, meta, doc, old, event)
}

func (s *stmt) fireLocalTrigger(ctx context.Context, meta *tableMeta, doc, old []byte, event ast.TriggerEvent) error {
	if err := sqlstmt.EnterTrigger(&s.conn.triggerDepth); err != nil {
		return err
	}
	defer func() { s.conn.triggerDepth-- }()
	p := s.localTriggers()
	if p.aggregates != nil {
		if err := p.aggregates.observe(meta, event, doc, old); err != nil {
			p.aggregates.Reset()
			return err
		}
	}
	p.ctx = ctx
	err := meta.fireAfterImages(doc, old, event, p.callback, p)
	p.ctx = nil
	return err
}

func (s *stmt) fireLocalStatementTrigger(ctx context.Context, meta *tableMeta, event ast.TriggerEvent, after bool) error {
	p := s.localTriggers()
	if !after {
		if err := p.prepareTransitions(ctx, meta, event); err != nil {
			return err
		}
	}
	if err := sqlstmt.EnterTrigger(&s.conn.triggerDepth); err != nil {
		return err
	}
	defer func() { s.conn.triggerDepth-- }()
	if !after {
		if meta.hasTransitionAggregates(event) {
			if p.aggregates == nil {
				p.aggregates = new(TransitionAggregates)
			} else {
				p.aggregates.Reset()
			}
		} else {
			p.aggregates = nil
		}
	} else if p.aggregates != nil {
		defer p.aggregates.Reset()
	}
	p.ctx = ctx
	err := meta.fireStatementTriggers(event, after, p.callback, p.aggregates, p)
	p.ctx = nil
	return err
}

// All nested actions use the root statement's undo boundary. INSERT appends
// rows and UPDATE publishes a staged replacement. Capture the old table and
// append position once for each reachable target, including shared leaves.
// Tables with foreign keys or synthetic IDs need a catalog transaction instead.
type memoryTriggerTable struct {
	table *tempTable
	rows  int
}

type memoryTriggerMark struct {
	tables []memoryTriggerTable
	tx     driver.Tx
	// durable marks the open transaction of a file session, whose
	// savepoint also covers its temporary tables.
	durable bool
}

func (t *tempTable) appendOnlyTarget() bool {
	return t != nil && !t.syntheticPK && t.incoming == 0 && len(t.fks) == 0 && t.rows.columns == nil
}

func (p *localTriggerPlan) addMemoryTarget(t *tempTable) bool {
	if !t.appendOnlyTarget() {
		return false
	}
	for i, m := range p.marks {
		if m.table == t {
			// A DELETE whose effects can observe the original table needs
			// immediate physical removal under a full transaction mark.
			return i != 0 || p.owner.tree.Kind != ast.KindDelete
		}
	}
	p.marks = append(p.marks, memoryTriggerTable{t, t.rows.count})
	return true
}

func (p *localTriggerPlan) collectMemoryTargets(root *tempTable) bool {
	if !p.addMemoryTarget(root) {
		return false
	}
	return p.collectNestedTargets()
}

func (p *localTriggerPlan) collectNestedTargets() bool {
	for j := 0; j < len(p.marks); j++ {
		if !p.addTriggerTargets(p.marks[j].table.meta) {
			return false
		}
	}
	return true
}

func (p *localTriggerPlan) addTriggerTargets(meta *tableMeta) bool {
	tables := p.owner.conn.temps.tables
	if len(meta.Triggers) == 0 {
		return true
	}
	checks := meta.compiledConstraintsFor().checks
	for i, tr := range meta.Triggers {
		if checks[i].action != nil && checks[i].action.fn.VM != nil && checks[i].action.fn.VM.HasDynamic {
			return false
		}
		if (!tr.After && !tr.Statement) || checks[i].action == nil {
			continue
		}
		fn := checks[i].action.fn
		if fn.InsertTable != "" && !p.addMemoryTarget(tables.get(fn.InsertTable)) {
			return false
		}
		for _, step := range fn.Steps {
			if a := step.Action; a != nil && a.InsertTable != "" && !p.addMemoryTarget(tables.get(a.InsertTable)) {
				return false
			}
		}
	}

	return true
}

func (s *stmt) beginMemoryTrigger(ctx context.Context, parent *tempTable) (memoryTriggerMark, error) {
	var m memoryTriggerMark
	c := s.conn
	p := s.localTriggers()
	if p.collectMemoryTargets(parent) {
		m.tables = p.marks
		p.marks = p.marks[:0]
		return m, nil
	}
	clear(p.marks)
	p.marks = p.marks[:0]
	if c.memory == nil {
		// A trigger on a temporary table of a file session may write
		// durable tables: its statement needs a transaction.
		if c.tx != nil {
			m.durable = true
			return m, c.tx.savepoint(triggerMark)
		}
		tx, err := c.BeginTx(ctx, driver.TxOptions{})
		m.tx = tx
		return m, err
	}
	if c.temps.inTx {
		return m, c.temps.savepoint(triggerMark)
	}
	c.temps.beginTx(false)
	m.tx = &memoryTx{catalog: c.temps}
	return m, nil
}

func (c *conn) finishTriggerTables(tables []memoryTriggerTable, failed bool) {
	if failed {
		for _, m := range tables {
			m.table.rows.rewind(m.rows)
			c.temps.tables.set(m.table.name, m.table)
		}
		c.temps.readSet = nil
	}
	clear(tables)
}

func (c *conn) finishMemoryTrigger(mark memoryTriggerMark, err error) error {
	if len(mark.tables) > 0 {
		c.finishTriggerTables(mark.tables, err != nil)
		return err
	}
	if mark.durable {
		return finishTriggerMark(c.tx, err)
	}
	tx := mark.tx
	if tx == nil {
		return finishTriggerMark(c.temps, err)
	}
	if err != nil {
		if undo := tx.Rollback(); undo != nil {
			return errors.Join(err, undo)
		}
		return err
	}
	return tx.Commit()
}

// rewriteTriggerImageReusing writes the row BEFORE triggers return into
// scratch. It stays valid until the next call with the same scratch.
func rewriteTriggerImageReusing(scratch *[]byte, meta *tableMeta, doc, old []byte, event ast.TriggerEvent, maxBytes int, tx ...TriggerTransaction) ([]byte, error) {
	out, err := rewriteTriggerImagesInto((*scratch)[:0], meta, doc, old, event, maxBytes, tx...)
	if err == nil && len(out) > 0 && cap(out) <= 64<<10 && (len(doc) == 0 || &out[0] != &doc[0]) {
		*scratch = out[:0]
	}
	return out, err
}
