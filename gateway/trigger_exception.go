package gateway

import sqlast "github.com/thesyncim/vibedb/sql"

func (e *distributedTriggerEmitter) BeginTriggerException(_ []*sqlast.Statement) error {
	return e.session.Savepoint(exceptionMark)
}
func (e *distributedTriggerEmitter) EndTriggerException(failed bool) error {
	if failed {
		if err := e.session.RollbackTo(exceptionMark); err != nil {
			return err
		}
	}
	return e.session.ReleaseSavepoint(exceptionMark)
}
