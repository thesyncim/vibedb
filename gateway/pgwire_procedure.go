package gateway

import (
	"context"
	"errors"
	"slices"
	"sync"

	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/internal/sqlfunc"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
)

// Keep the borrowed row cursor off the static CALL path. One reusable
// cursor serves every dynamic query in this invocation, including loops.
type postgresDynamicCall struct {
	driver.DynamicProcedure[pgwire.BackendStatement]
	rows   *pgwire.BackendRows
	schema []query.OutputColumn
}

// A portal owns its statement programs and parameter scratch. The authoritative
// definition is rechecked on every invocation, even after a prepared parse.
type postgresCall struct {
	literals []any
	driver.ProcedureCursors
	inputs     [8]any
	dynamic    *postgresDynamicCall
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

// readCallDefinition uses the session's current authority, cancellation
// flag and reusable RPC workspace. Release it before preparing nested DML.
func (s *postgresSession) readCallDefinition(ctx context.Context, call *sqlast.CallStmt, cached []byte) ([]byte, *sqlfunc.FuncSpec, error) {
	auth, err := s.beginStatement(ctx)
	if err != nil {
		return nil, nil, err
	}
	defer s.endStatement()
	if err := auth.Err(); err != nil {
		return nil, nil, err
	}
	return s.backend.resolveProcedure(auth, call.Schema, call.Name, cached)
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
	record, spec, err := s.readCallDefinition(ctx, p.call, cached)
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
	// A prepared portal has already described its columns. Do not execute a
	// replaced definition against that description, even after DROP/CREATE.
	if p.def != nil && !slices.Equal(p.def.AppendOutputSchema(nil), def.AppendOutputSchema(nil)) {
		return sqlStateError{"0A000", "cached plan must not change result type"}
	}
	if def.Steps() > 0 && s.backend.DistributedTxn == nil && s.backend.WriteBatch == nil {
		return sqlast.NewFeatureNotSupportedError("CALL", 0, "distributed SQL procedures require an atomic transaction backend")
	}
	// Prepare each mutation as the invoker. This retains ordinary RBAC, routing
	// and statement checks and never enters a separate auto-commit write path.
	candidate := postgresCall{session: s, call: p.call, def: def, literals: def.PrepareInputs(p.call), record: record, generation: generation, steps: make([]pgwire.BackendStatement, 0, def.Steps())}
	maxArgs := 0
	for i := 0; i < def.Steps(); i++ {
		if def.StepSQL(i) == "" {
			candidate.steps = append(candidate.steps, nil)
			continue
		}
		step, err := s.prepareProcedureStep(ctx, def.StepSQL(i), def.StepParams(i), def.StepInto(i))
		if err != nil {
			_ = candidate.Close()
			return err
		}
		candidate.steps = append(candidate.steps, step)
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

func (*postgresCall) Kind() sqlast.Kind              { return sqlast.KindCall }
func (p *postgresCall) ReturnsRows() bool            { return len(p.Columns()) != 0 }
func (p *postgresCall) NumParams() int               { return p.call.Params }
func (*postgresCall) ParamKind(int) driver.ParamKind { return driver.ParamScalar }
func (*postgresCall) ParamPosition(int) int          { return 0 }
func (p *postgresCall) Columns() []string            { return p.def.OutputColumns() }
func (p *postgresCall) AppendSchema(dst []query.OutputColumn) []query.OutputColumn {
	return p.def.AppendOutputSchema(dst)
}

// Each output row owns its bytes across later CALLs and statement close.
type callOutput struct {
	exec      query.Exec
	closeRows func() error
}

var callOutputs sync.Pool

func (o *callOutput) release() error {
	o.exec.Options = query.ExecOptions{}
	o.exec.Result.ResetForReuse(64 << 10)
	callOutputs.Put(o)
	return nil
}

func (p *postgresCall) QueryInto(ctx context.Context, args []any, rows *pgwire.BackendRows) error {
	if err := rows.CheckDestination(); err != nil {
		return err
	}
	if p.session == nil {
		return driver.ErrSessionClosed
	}
	if !p.ReturnsRows() {
		return errors.New("gateway: CALL returns no rows")
	}
	o, _ := callOutputs.Get().(*callOutput)
	if o == nil {
		o = new(callOutput)
		o.closeRows = o.release
	}
	s := p.session
	o.exec.Options = query.ExecOptions{Clock: p.session.clock.current, Cancel: s.flag, Memory: s.statementMemory(), ResultRows: s.rows, ResultBytes: s.bytes, IntermediateBytes: s.intermediate, SpillBytes: s.tempFileLimit, Extensions: s.queryExtensions()}
	if _, err := p.execute(ctx, args, &o.exec); err != nil {
		_ = o.release()
		return err
	}
	cur, err := query.NewResultCursor(&o.exec.Result)
	if err == nil {
		err = rows.SetMaterialized(cur, o.closeRows)
	}
	if err != nil {
		_ = o.release()
	}
	return err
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
			p.dynamic = new(postgresDynamicCall)
		}
		d := p.dynamic
		if err := d.Bind(ctx, p.def, index, locals, p.inputs[:], p.session.prepareProcedureStep); err != nil {
			return err
		}
		var err error
		if d.Into() {
			if d.rows == nil {
				d.rows = new(pgwire.BackendRows)
				d.rows.AllowStreaming(true)
			}
			if err = d.Step.QueryInto(ctx, d.Args, d.rows); err == nil {
				if id := p.def.CursorID(index); id != 0 {
					err = p.openProcedureCursor(ctx, id, d.Step, d.rows)
				} else {
					err = d.Fetch(locals, d.Step.Columns(), d.rows)
				}
			} else if cleanup := d.rows.Close(); cleanup != nil {
				err = errors.Join(err, cleanup)
			}
		} else {
			_, err = d.Step.Exec(ctx, d.Args)
		}
		return d.Finish(err, !p.session.backend.rbacEnabled())
	}
	bound, err := p.def.BindLocals(index, locals, p.inputs[:], p.bound)
	if err != nil {
		return err
	}
	if p.def.StepInto(index) {
		defer clear(bound)
		if err := p.session.checkProcedureResult(ctx, p.steps[index]); err != nil {
			return err
		}
		if p.dynamic == nil {
			p.dynamic = new(postgresDynamicCall)
		}
		if p.dynamic.rows == nil {
			p.dynamic.rows = new(pgwire.BackendRows)
			p.dynamic.rows.AllowStreaming(true)
		}
		rows := p.dynamic.rows
		if err = p.steps[index].QueryInto(ctx, bound, rows); err != nil {
			if cleanup := rows.Close(); cleanup != nil {
				return errors.Join(err, cleanup)
			}
			return err
		}
		if id := p.def.CursorID(index); id != 0 {
			return p.openProcedureCursor(ctx, id, p.steps[index], rows)
		}
		return p.def.FetchInto(index, locals, p.steps[index].Columns(), rows)
	}
	_, err = p.steps[index].Exec(ctx, bound)
	clear(bound)
	return err
}

func (p *postgresCall) Exec(ctx context.Context, args []any) (driver.Result, error) {
	return p.execute(ctx, args, nil)
}

func (p *postgresCall) execute(ctx context.Context, args []any, out *query.Exec) (driver.Result, error) {
	if err := p.refresh(ctx); err != nil {
		return driver.Result{}, err
	}
	defer clear(p.inputs[:])
	s := p.session
	if len(p.steps) == 0 {
		// Mutation steps enter their own statement contexts. A scalar block
		// needs its own context so a pgwire CancelRequest can interrupt loops.
		stmt, err := s.beginStatement(ctx)
		if err != nil {
			return driver.Result{}, err
		}
		defer s.endStatement()
		return driver.Result{}, s.statementError(p.def.BindPreparedCallInto(stmt, p.call, args, &p.inputs, out, p.literals))
	}
	if err := p.def.BindPreparedCallInto(ctx, p.call, args, &p.inputs, nil, p.literals); err != nil {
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
		defer p.ResetCursors()
		if !implicit && len(p.def.OutputColumns()) != 0 {
			p.ProcedureCursors.Registry = &s.portals
		}
		err = p.def.RunBlockInto(ctx, &p.inputs, p, out)
	} else {
		for i, step := range p.steps {
			bound := p.def.BindStep(i, &p.inputs, p.bound)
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

func (s *postgresSession) prepareProcedureStep(ctx context.Context, text string, n int, into bool) (pgwire.BackendStatement, error) {
	step, err := s.Prepare(ctx, text)
	if err != nil {
		return nil, err
	}
	if step.NumParams() != n || step.ReturnsRows() != into {
		_ = step.Close()
		return nil, sqlStateError{"0A000", "EXECUTE parameter count or INTO target does not match statement"}
	}
	if into {
		if err := s.checkProcedureResult(ctx, step); err != nil {
			_ = step.Close()
			return nil, err
		}
	}
	return step, nil
}

// Recheck privileges at execution because a prepared CALL can outlive
// a SET ROLE or REVOKE. SELECT already carries its own relation checks.
func (s *postgresSession) checkProcedureResult(ctx context.Context, step pgwire.BackendStatement) error {
	if step.Kind() == sqlast.KindSelect {
		return nil
	}
	if err := s.requireCapability(serviceauthz.CapabilityDataRead); err != nil {
		return err
	}
	if !s.backend.rbacEnabled() {
		return nil
	}
	if wrapped, ok := step.(*postgresRBACStatement); ok {
		step = wrapped.inner
	}
	target, ok := step.(*postgresWriteStatement)
	if !ok {
		return sqlStateError{"0A000", "unsupported procedure RETURNING target"}
	}
	return s.CheckTablePrivilege(ctx, target.table, sqlast.PrivSelect)
}
