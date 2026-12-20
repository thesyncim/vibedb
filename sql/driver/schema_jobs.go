package driver

import (
	"context"

	"github.com/thesyncim/vibedb/internal/dbjob"
	sqlast "github.com/thesyncim/vibedb/sql"
)

type JobInfo = dbjob.Info

func (c *conn) jobRegistry() *dbjob.Registry {
	if c.db != nil {
		return &c.db.jobs
	}
	return &c.memory.jobs
}

// Job control remains available with a cursor or failed transaction, but
// a retired publisher must never serve or mutate its old job directory.
func (s *Session) checkJobSession(ctx context.Context) error {
	if err := s.liveDatabase(); err != nil {
		return err
	}
	return contextCheckpoint(ctx)
}

func (s *Session) Jobs(ctx context.Context) ([]JobInfo, error) {
	if err := s.checkJobSession(ctx); err != nil {
		return nil, err
	}
	return s.conn.jobRegistry().Inspect(ctx, s.conn.jobOwner)
}

func (s *Session) CancelJob(ctx context.Context, id uint64) (bool, error) {
	if err := s.checkJobSession(ctx); err != nil {
		return false, err
	}
	return s.conn.jobRegistry().RequestCancel(ctx, s.conn.jobOwner, id)
}

// BindJobOwner scopes job visibility to the authenticated wire principal.
// Call once during session initialization, before handing it to the client.
func (s *Session) BindJobOwner(user string) { s.conn.jobOwner = user }

// SchemaJobTarget returns the object name and statement kind for DDL.
func SchemaJobTarget(s *sqlast.Statement) (string, string) {
	if s == nil {
		return "", ""
	}
	switch s.Kind {
	case sqlast.KindCreateTrigger:
		return s.CreateTrigger.Table, s.Kind.String()
	case sqlast.KindDropTrigger:
		return s.DropTrigger.Table, s.Kind.String()
	case sqlast.KindCreateSequence:
		return s.CreateSequence.Name, s.Kind.String()
	case sqlast.KindAlterSequence:
		return s.AlterSequence.Name, s.Kind.String()
	case sqlast.KindDropSequence:
		return s.DropSequence.Name, s.Kind.String()
	case sqlast.KindDropIndex:
		if !s.DropIndex.HasTable {
			return s.DropIndex.Name, s.Kind.String()
		}
	case sqlast.KindTruncate:
		if len(s.Truncate.Tables) > 1 {
			return "", s.Kind.String()
		}
	case sqlast.KindCreateTable, sqlast.KindDropTable, sqlast.KindAlterTable, sqlast.KindCreateIndex,
		sqlast.KindCreateView, sqlast.KindDropView, sqlast.KindRefreshMaterializedView, sqlast.KindAnalyze,
		sqlast.KindCreatePropertyGraph, sqlast.KindDropPropertyGraph, sqlast.KindCreateFunction, sqlast.KindDropFunction, sqlast.KindCreateProcedure, sqlast.KindDropProcedure,
		sqlast.KindCreateExtension, sqlast.KindDropExtension, sqlast.KindComment, sqlast.KindAlterOwner,
		sqlast.KindCreateRole, sqlast.KindDropRole, sqlast.KindAlterRole, sqlast.KindGrant, sqlast.KindRevoke:
	default:
		return "", ""
	}
	return s.Table(), s.Kind.String()
}

// BeginImport tracks a streaming COPY under the authenticated session.
func (s *Session) BeginImport(ctx context.Context, table string) (context.Context, dbjob.Handle, error) {
	if err := s.ready(ctx); err != nil {
		return ctx, dbjob.Handle{}, err
	}
	return s.conn.jobRegistry().BeginDirect(ctx, s.conn.jobOwner, dbjob.Spec{Kind: dbjob.Import, Table: table, Operation: "COPY FROM"})
}
