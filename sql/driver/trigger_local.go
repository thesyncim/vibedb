package driver

import (
	"context"
	"database/sql/driver"
	"errors"

	"github.com/thesyncim/vibedb/query"
	ast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
)

var errTriggerShape = &wasmFuncError{"0A000", "trigger actions require a plain INSERT or UPDATE"}
var errTriggerCycle = &wasmFuncError{"54001", "recursive trigger execution"}

const triggerMark = "\x00vibedb_trigger"

type triggerSavepoint interface {
	savepoint(string) error
	rollbackToSavepoint(string) error
	releaseSavepoint(string) error
}

func finishTriggerMark(mark triggerSavepoint, err error) error {
	if err != nil {
		if undo := mark.rollbackToSavepoint(triggerMark); undo != nil {
			err = errors.Join(err, undo)
		}
	}
	if closeErr := mark.releaseSavepoint(triggerMark); closeErr != nil {
		return errors.Join(err, closeErr)
	}
	return err
}

// Resolve the target again inside the transaction. Concurrent schema changes
// either select the new binding or invalidate the transaction at commit.
func (c *conn) triggerAutocommit(ctx context.Context, mutation *query.DMLStatement, args []any, prepared *stmt, returning *query.Statement, returned *query.Cursor) (driver.Result, error) {
	tx, err := c.BeginTx(ctx, driver.TxOptions{})
	if err != nil {
		return nil, err
	}
	res, err := c.tx.execMutationCore(ctx, mutation, args, returning, returned, prepared)
	if err != nil {
		if rollback := tx.Rollback(); rollback != nil {
			return nil, errors.Join(err, rollback)
		}
		return nil, err
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	return res, nil
}

func (c *conn) triggerTargetLocked(m *query.DMLStatement) bool {
	if m.Kind() != query.DMLInsert && m.Kind() != query.DMLUpdate {
		return false
	}
	t := c.db.tables[m.Table()]
	return t != nil && hasTriggerActions(t.meta)
}

func checkTriggerShape(s *stmt) error {
	if s == nil || s.insertSource != nil || s.mutation.JoinFilter() != nil || s.tree.Insert != nil && s.tree.Insert.OnConflictUpdate != nil {
		return errTriggerShape
	}
	return nil
}

// Cache the compiled insert on the owning prepared statement. Do not retain
// row values or cancellation contexts between calls.
type localTriggerPlan struct {
	steps    map[string]*stmt
	ctx      context.Context
	owner    *stmt
	callback triggerEmitter
}

func (p *localTriggerPlan) emit(_ *ast.Statement, text string, args []any) error {
	c := p.owner.conn
	child := p.steps[text]
	if child == nil {
		var err error
		child, err = c.prepareContext(p.ctx, text)
		if err != nil {
			return err
		}
		if child.tree.Kind != ast.KindInsert || child.params != len(args) || c.memory == nil && child.tempOp {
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
		}
		p.steps[text] = child
	}
	_, err := child.exec(p.ctx, args)
	return err
}

func (s *stmt) fireLocalTrigger(ctx context.Context, meta *tableMeta, doc []byte, update bool) error {
	if s.triggerPlan == nil {
		s.triggerPlan = &localTriggerPlan{owner: s, steps: make(map[string]*stmt)}
	}
	p := s.triggerPlan
	if p.callback == nil {
		p.callback = p.emit
	}
	p.ctx = ctx
	err := fireAfterTriggers(meta, doc, update, p.callback)
	p.ctx = nil
	return err
}

// Plain memory INSERT appends to the table and UPDATE installs a staged
// replacement. Either can be undone by restoring the old table and its
// append boundary. Avoid snapshotting the database for an audit INSERT.
// FK cascades or multiple effect targets need the full transaction mark.
type memoryTriggerMark struct {
	parent, child *tempTable
	rows, audits  int
	tx            driver.Tx
}

func appendOnlyTarget(t *tempTable) bool {
	return t != nil && !t.syntheticPK && t.incoming == 0 && len(t.fks) == 0 && t.rows.columns == nil
}
func (c *conn) beginMemoryTrigger(parent *tempTable) (memoryTriggerMark, error) {
	var m memoryTriggerMark
	if c.triggerActive {
		return m, errTriggerCycle
	}
	if appendOnlyTarget(parent) {
		m.parent, m.rows = parent, parent.rows.count
		checks := parent.meta.compiledConstraintsFor().checks
		for i, t := range parent.meta.Triggers {
			if !t.After || checks[i].action == nil {
				continue
			}
			other := c.temps.tables[checks[i].action.fn.InsertTable]
			if !appendOnlyTarget(other) || other == parent || m.child != nil && m.child != other {
				m = memoryTriggerMark{}
				break
			}
			m.child, m.audits = other, other.rows.count
		}
		if m.parent != nil {
			return m, nil
		}
	}
	if c.temps.inTx {
		return m, c.temps.savepoint(triggerMark)
	}
	c.temps.beginTx(false)
	m.tx = &memoryTx{catalog: c.temps}
	return m, nil
}
func (c *conn) finishMemoryTrigger(mark memoryTriggerMark, err error) error {
	if mark.parent != nil {
		if err != nil {
			mark.parent.rows.rewind(mark.rows)
			c.temps.tables[mark.parent.name] = mark.parent
			if mark.child != nil {
				mark.child.rows.rewind(mark.audits)
				c.temps.tables[mark.child.name] = mark.child
			}
			c.temps.readSnapshot = store.DatabaseSnapshot{}
		}
		return err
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

// Memory rows copy the staged bytes. Only retain a separately owned rewrite
// buffer, never a borrowed source row or an unusually large document.
func (c *conn) rewriteMemoryRow(meta *tableMeta, doc []byte, update bool, maxBytes int) ([]byte, error) {
	out, err := rewriteTriggerRowInto(c.triggerScratch[:0], meta, doc, update, maxBytes)
	if err == nil && len(out) > 0 && cap(out) <= 64<<10 && (len(doc) == 0 || &out[0] != &doc[0]) {
		c.triggerScratch = out[:0]
	}
	return out, err
}

func (s *stmt) fireMemoryTriggers(ctx context.Context, meta *tableMeta, docs [][]byte, update bool) error {
	s.conn.triggerActive = true
	defer func() { s.conn.triggerActive = false }()
	for _, doc := range docs {
		if err := s.fireLocalTrigger(ctx, meta, doc, update); err != nil {
			return err
		}
	}
	return nil
}
