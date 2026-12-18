package gateway

import (
	"context"

	"github.com/thesyncim/vibedb/sql/driver"
)

const exceptionMark = "vibedb_exception"

func (p *postgresCall) BeginException(ctx context.Context) error {
	if err := p.session.Savepoint(ctx, exceptionMark); err != nil {
		return err
	}
	p.BeginCursorScope()
	return nil
}

func (p *postgresCall) EndException(ctx context.Context, failed bool) error {
	p.EndCursorScope(failed)
	if failed {
		if err := p.session.RollbackTo(ctx, exceptionMark); err != nil {
			return err
		}
	}
	return p.session.ReleaseSavepoint(ctx, exceptionMark)
}

func (p *postgresCall) ExceptionState(e error) string { return driver.ProcedureExceptionState(e) }
