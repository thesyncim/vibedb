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

// A portal owns its statement programs and parameter scratch. The authoritative
// definition is rechecked on every invocation, even after a prepared parse.
type postgresCall struct {
	dynamic    *driver.DynamicProcedure[pgwire.BackendStatement]
	session    *postgresSession
	call       *sqlast.CallStmt
	def        *driver.Procedure
	record     []byte
	generation uint64
	steps      []pgwire.BackendStatement
	bound      []any
}

func (s *postgresSession) prepareProcedureCall(ctx context.Context, call *sqlast.CallStmt) (pgwire.BackendStatement, error) {
	p := &postgresCall{session: s, call: call}
	if err := p.refresh(ctx); err != nil {
		return nil, err
	}
	return p, nil
}

func (p *postgresCall) refresh(ctx context.Context) error {
	s := p.session
	if s == nil || s.state == driver.SessionClosed {
		return driver.ErrSessionClosed
	}
	if s.state == driver.SessionFailedTransaction {
		return driver.ErrTransactionFailed
	}
	if err := s.requireCapability(serviceauthz.CapabilityDataWrite); err != nil {
		return err
	}
	auth, err := serviceauthz.WithAuthority(ctx, s.authority)
	if err != nil {
		return err
	}
	snapshot := s.backend.Executor.catalog.Current()
	if snapshot == nil {
		return errors.New("gateway: no table catalog available for CALL")
	}
	generation := snapshot.Generation()
	if s.txDDL != nil || s.hasActiveTempTables() {
		return sqlast.NewFeatureNotSupportedError("CALL", 0, "distributed CALL requires a committed table catalog without temporary tables")
	}
	var cached []byte
	if p.generation == generation {
		cached = p.record
	}
	record, spec, err := s.backend.resolveProcedure(auth, p.call.Schema, p.call.Name, cached)
	if err != nil {
		return err
	}
	if spec == nil {
		return nil
	}
	if len(spec.Params) != len(p.call.Args) {
		return sqlStateError{"42883", "procedure with these arguments does not exist"}
	}
	def, err := driver.CompileProcedure(*spec)
	if err != nil {
		return err
	}
	if def.Steps() > 0 && s.backend.DistributedTxn == nil && s.backend.WriteBatch == nil {
		return sqlast.NewFeatureNotSupportedError("CALL", 0, "distributed SQL procedures require an atomic transaction backend")
	}
	// Prepare each mutation as the invoker. This retains ordinary RBAC, routing
	// and statement checks and never enters a separate auto-commit write path.
	candidate := postgresCall{session: s, call: p.call, def: def, record: record, generation: generation, steps: make([]pgwire.BackendStatement, 0, def.Steps())}
	maxArgs := 0
	for i := 0; i < def.Steps(); i++ {
		if def.StepSQL(i) == "" {
			candidate.steps = append(candidate.steps, nil)
			continue
		}
		step, err := s.Prepare(ctx, def.StepSQL(i))
		if err != nil {
			_ = candidate.Close()
			return err
		}
		candidate.steps = append(candidate.steps, step)
		if step.NumParams() != def.StepParams(i) {
			_ = candidate.Close()
			return errors.New("gateway: invalid procedure parameter mapping")
		}
		if step.ReturnsRows() {
			_ = candidate.Close()
			return sqlast.NewFeatureNotSupportedError("CALL", 0, "procedure statements cannot return rows")
		}
		maxArgs = max(maxArgs, step.NumParams())
	}
	candidate.bound = make([]any, maxArgs)
	if err := p.Close(); err != nil {
		_ = candidate.Close()
		return err
	}
	*p = candidate
	return nil
}

func (*postgresCall) Kind() sqlast.Kind                                          { return sqlast.KindCall }
func (*postgresCall) ReturnsRows() bool                                          { return false }
func (p *postgresCall) NumParams() int                                           { return p.call.Params }
func (*postgresCall) ParamKind(int) driver.ParamKind                             { return driver.ParamScalar }
func (*postgresCall) ParamPosition(int) int                                      { return 0 }
func (*postgresCall) Columns() []string                                          { return nil }
func (*postgresCall) AppendSchema(dst []query.OutputColumn) []query.OutputColumn { return dst }
func (*postgresCall) QueryInto(context.Context, []any, *pgwire.BackendRows) error {
	return errors.New("gateway: CALL returns no rows")
}
func (p *postgresCall) Close() error {
	var result error
	if p.dynamic != nil {
		result = p.dynamic.Close()
	}
	for _, step := range p.steps {
		if step == nil {
			continue
		}
		if err := step.Close(); err != nil {
			result = errors.Join(result, err)
		}
	}
	*p = postgresCall{}
	return result
}

func (p *postgresCall) ExecMutation(ctx context.Context, index int, locals []sqlfunc.Value) error {
	if p.steps[index] == nil {
		if p.dynamic == nil {
			p.dynamic = new(driver.DynamicProcedure[pgwire.BackendStatement])
		}
		d := p.dynamic
		if err := d.Bind(ctx, p.def, index, locals, p.session.prepareDynamic); err != nil {
			return err
		}
		_, err := d.Step.Exec(ctx, d.Args)
		return d.Finish(err, !p.session.backend.rbacEnabled())
	}
	bound, err := p.def.BindLocals(index, locals, p.bound)
	if err != nil {
		return err
	}
	_, err = p.steps[index].Exec(ctx, bound)
	clear(bound)
	return err
}

func (p *postgresCall) Exec(ctx context.Context, args []any) (driver.Result, error) {
	if err := p.refresh(ctx); err != nil {
		return driver.Result{}, err
	}
	var values [8]any
	s := p.session
	if len(p.steps) == 0 {
		// Mutation steps enter their own statement contexts. A scalar block
		// needs its own context so a pgwire CancelRequest can interrupt loops.
		stmt, err := s.beginStatement(ctx)
		if err != nil {
			return driver.Result{}, err
		}
		defer s.endStatement()
		return driver.Result{}, s.statementError(p.def.BindCall(stmt, p.call, args, &values))
	}
	if err := p.def.BindCall(ctx, p.call, args, &values); err != nil {
		return driver.Result{}, err
	}
	if s.txReadOnly {
		return driver.Result{}, driver.ErrReadOnlyTransaction
	}
	implicit := s.state == driver.SessionIdle
	// All savepoint operations resolve the most recent matching name, so
	// this internal mark shadows a user savepoint without releasing it.
	const mark = "vibedb_procedure"
	if implicit {
		if err := s.Begin(ctx, driver.TxOptions{}); err != nil {
			return driver.Result{}, err
		}
	} else if err := s.Savepoint(ctx, mark); err != nil {
		return driver.Result{}, err
	}
	var err error
	if p.def.IsBlock() {
		err = p.def.RunBlock(ctx, &values, p)
	} else {
		for i, step := range p.steps {
			bound := p.def.BindStep(i, &values, p.bound)
			_, err = step.Exec(ctx, bound)
			clear(bound)
			if err != nil {
				break
			}
		}
	}
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		cleanup := context.WithoutCancel(ctx)
		if implicit {
			return driver.Result{}, errors.Join(err, s.Rollback(cleanup))
		}
		if undo := s.RollbackTo(cleanup, mark); undo != nil {
			s.MarkFailed()
			return driver.Result{}, errors.Join(err, undo)
		}
		if release := s.ReleaseSavepoint(cleanup, mark); release != nil {
			s.MarkFailed()
			return driver.Result{}, errors.Join(err, release)
		}
		return driver.Result{}, err
	}
	if implicit {
		return driver.Result{}, s.Commit(ctx)
	}
	if err = s.ReleaseSavepoint(ctx, mark); err != nil {
		s.MarkFailed()
	}
	return driver.Result{}, err
}

func (s *postgresSession) prepareDynamic(ctx context.Context, text string, n int) (pgwire.BackendStatement, error) {
	step, err := s.Prepare(ctx, text)
	if err != nil {
		return nil, err
	}
	if step.NumParams() != n || step.ReturnsRows() {
		_ = step.Close()
		return nil, sqlStateError{"0A000", "EXECUTE requires a mutation without RETURNING"}
	}
	return step, nil
}
