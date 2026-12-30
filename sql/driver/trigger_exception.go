package driver

import (
	"context"
	"fmt"
	"strconv"

	ast "github.com/thesyncim/vibedb-ext/sql"
)

// TriggerTransaction isolates nested PL/pgSQL blocks in the same transaction
// that owns the triggering row. Targets are borrowed compiled INSERTs.
type TriggerTransaction interface {
	BeginTriggerException([]*ast.Statement) error
	EndTriggerException(bool) error
}

func (f *triggerVMFrame) BeginException(context.Context) error {
	if len(f.owner.inserts) == 0 {
		return nil
	}
	if f.tx == nil {
		return errTriggerShape
	}
	return f.tx.BeginTriggerException(f.owner.inserts)
}

func (f *triggerVMFrame) EndException(_ context.Context, failed bool) error {
	if len(f.owner.inserts) == 0 {
		return nil
	}
	return f.tx.EndTriggerException(failed)
}

func (f *triggerVMFrame) ExceptionState(err error) string { return procedureExceptionState(err) }

// Keep marks separate from the parent statement's undo buffer. Rewind
// append-only targets by row count. The fallback covers catalog mutations
// such as foreign key index edits that require a transactional snapshot.
type triggerExceptionMarks struct {
	tables  []memoryTriggerTable
	offsets []int
}

func (p *localTriggerPlan) BeginTriggerException(inserts []*ast.Statement) error {
	c := p.owner.conn
	if c.tx != nil {
		return c.tx.savepoint(exceptionMark)
	}
	if p.exception == nil {
		p.exception = new(triggerExceptionMarks)
	}
	m := p.exception
	start := len(m.tables)
	sub := localTriggerPlan{owner: p.owner, marks: m.tables[start:]}
	ok := true
	for _, ins := range inserts {
		if ins == nil || !sub.addMemoryTarget(c.temps.tables.get(ins.Table())) {
			ok = false
			break
		}
	}
	if ok && sub.collectNestedTargets() {
		m.tables = append(m.tables, sub.marks...)
	} else {
		clear(sub.marks)
		if err := c.temps.savepoint(exceptionMark); err != nil {
			return err
		}
		start = -1
	}
	m.offsets = append(m.offsets, start)
	return nil
}

func (p *localTriggerPlan) EndTriggerException(failed bool) error {
	c := p.owner.conn
	var tx triggerSavepoint
	if c.tx != nil {
		tx = c.tx
	} else {
		m := p.exception
		if m == nil || len(m.offsets) == 0 {
			return errTriggerShape
		}
		i := len(m.offsets) - 1
		start := m.offsets[i]
		m.offsets = m.offsets[:i]
		if start >= 0 {
			tables := m.tables[start:]
			m.tables = m.tables[:start]
			c.finishTriggerTables(tables, failed)
			return nil
		}
		tx = c.temps
	}
	if failed {
		if err := tx.rollbackToSavepoint(exceptionMark); err != nil {
			return err
		}
	}
	return tx.releaseSavepoint(exceptionMark)
}

// A protected trigger consumes the diagnostic synchronously. Keep formatted
// bytes separate from both the row scratch and the VM arena. If an error
// escapes the VM, detach the buffer even when rollback wrapped the error.
type triggerDiagnostic struct{ message []byte }

func (d *triggerDiagnostic) Error() string           { return string(d.message) }
func (d *triggerDiagnostic) Unwrap() error           { return ErrDuplicatePrimaryKey }
func (d *triggerDiagnostic) SQLMessageBytes() []byte { return d.message }

func (c *conn) duplicateKey(key string) error {
	f := c.triggerFrame
	if f == nil {
		return fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, key)
	}
	if f.duplicate == nil {
		f.duplicate = new(triggerDiagnostic)
	}
	d := f.duplicate
	b := append(d.message[:0], ErrDuplicatePrimaryKey.Error()...)
	b = append(b, ':', ' ')
	d.message = strconv.AppendQuote(b, key)
	return d
}
