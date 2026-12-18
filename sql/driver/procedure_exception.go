package driver

import (
	"context"
	"errors"
)

const exceptionMark = "\x00vibedb_exception"

func (p *procedureCall) exceptionTx() triggerSavepoint {
	c := p.conn
	if c.tx != nil {
		return c.tx
	}
	return c.temps
}

func (p *procedureCall) BeginException(context.Context) error {
	if err := p.exceptionTx().savepoint(exceptionMark); err != nil {
		return err
	}
	p.BeginCursorScope()
	return nil
}

func (p *procedureCall) EndException(_ context.Context, failed bool) error {
	p.EndCursorScope(failed)
	tx := p.exceptionTx()
	if failed {
		if err := tx.rollbackToSavepoint(exceptionMark); err != nil {
			return err
		}
	}
	return tx.releaseSavepoint(exceptionMark)
}

func (p *procedureCall) ExceptionState(e error) string { return ProcedureExceptionState(e) }

// ProcedureExceptionState recognizes write errors without SQLState methods.
// Transport failures and internal errors must abort the containing CALL.
func ProcedureExceptionState(e error) string {
	switch {
	case errors.Is(e, ErrDuplicatePrimaryKey), errors.Is(e, ErrUniqueConstraint):
		return "23505"
	case errors.Is(e, ErrForeignKeyViolation):
		return "23503"
	case errors.Is(e, ErrCheckViolation):
		return "23514"
	}
	return ""
}
