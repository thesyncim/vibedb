package gateway

import sqlast "github.com/thesyncim/vibedb/sql"

const exceptionMark = "vibedb_exception"

func (e *distributedTriggerEmitter) BeginTriggerException(_ []*sqlast.Statement) error {
	return e.session.Savepoint(e.ctx, exceptionMark)
}
func (e *distributedTriggerEmitter) EndTriggerException(failed bool) error {
	if failed {
		if err := e.session.RollbackTo(e.ctx, exceptionMark); err != nil {
			return err
		}
	}
	return e.session.ReleaseSavepoint(e.ctx, exceptionMark)
}
