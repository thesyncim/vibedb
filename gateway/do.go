package gateway

import (
	"context"
	"errors"

	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/internal/sqlfunc"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
)

// postgresDo executes an anonymous PL/pgSQL DO block using the same
// postgresProcedureHost and transaction/savepoint semantics as CALL.
type postgresDo struct {
	driver.ProcedureRun[pgwire.BackendStatement]
	host postgresProcedureHost
}

func (s *postgresSession) prepareDo(ctx context.Context, src string, block *sqlast.DoStmt) (pgwire.BackendStatement, error) {
	if err := s.checkNotFailed(); err != nil {
		return nil, err
	}
	spec := sqlfunc.FuncSpec{
		Name:       "inline_code_block",
		Schema:     "pg_catalog",
		Language:   "plpgsql",
		ReturnType: "void",
		Body:       block.Source,
	}
	def, err := driver.CompileProcedure(spec)
	if errors.Is(err, sqlfunc.ErrUnsupportedBlock) {
		return nil, sqlast.NewFeatureNotSupportedError(src, block.Pos, err.Error())
	}
	if err != nil {
		return nil, err
	}
	if def.Steps() > 0 {
		if err := s.requireCapability(serviceauthz.CapabilityDataWrite); err != nil {
			return nil, err
		}
		if s.txDDL != nil || s.hasActiveTempTables() {
			return nil, sqlast.NewFeatureNotSupportedError("DO", block.Pos, "distributed DO with SQL requires a committed table catalog without temporary tables")
		}
		if s.backend.DistributedTxn == nil && s.backend.WriteBatch == nil {
			return nil, sqlast.NewFeatureNotSupportedError("DO", block.Pos, "distributed SQL DO blocks require an atomic transaction backend")
		}
	}
	p := &postgresDo{}
	p.host = postgresProcedureHost{postgresSession: s, cursors: &p.ProcedureCursors}
	if err := p.Prepare(ctx, &p.host, def, nil); err != nil {
		return nil, err
	}
	return p, nil
}

func (*postgresDo) Kind() sqlast.Kind              { return sqlast.KindDo }
func (*postgresDo) ReturnsRows() bool              { return false }
func (*postgresDo) NumParams() int                 { return 0 }
func (*postgresDo) ParamKind(int) driver.ParamKind { return driver.ParamScalar }
func (*postgresDo) ParamPosition(int) int          { return 0 }
func (*postgresDo) Columns() []string              { return nil }
func (*postgresDo) AppendSchema(dst []query.OutputColumn) []query.OutputColumn {
	return dst
}
func (*postgresDo) QueryInto(context.Context, []any, *pgwire.BackendRows) error {
	return errors.New("gateway: DO returns no rows")
}

func (p *postgresDo) Close() error {
	err := p.ProcedureRun.Close()
	*p = postgresDo{}
	return err
}

func (p *postgresDo) Exec(ctx context.Context, args []any) (driver.Result, error) {
	if len(args) != 0 {
		return driver.Result{}, ErrPlanParameters
	}
	s := p.host.postgresSession
	if s == nil {
		return driver.Result{}, driver.ErrSessionClosed
	}
	if err := s.checkNotFailed(); err != nil {
		return driver.Result{}, err
	}
	if p.Def.Steps() == 0 {
		stmt, err := s.beginStatement(ctx)
		if err != nil {
			return driver.Result{}, err
		}
		defer s.endStatement()
		return driver.Result{}, s.statementError(p.Execute(stmt, false, nil))
	}
	if err := s.requireCapability(serviceauthz.CapabilityDataWrite); err != nil {
		return driver.Result{}, err
	}
	if s.txReadOnly {
		return driver.Result{}, driver.ErrReadOnlyTransaction
	}
	implicit := s.state == driver.SessionIdle
	return driver.Result{}, p.Execute(ctx, implicit, nil)
}
