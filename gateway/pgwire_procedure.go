package gateway

import (
	"context"
	"errors"
	"slices"

	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/internal/sqlfunc"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibemem/memlife"
)

// postgresProcedureHost prepares and runs the statements of one CALL as the
// invoker, with ordinary RBAC, routing and transactions.
type postgresProcedureHost struct {
	*postgresSession
	cursors *driver.ProcedureCursors
	rows    *postgresStepRows
}

// postgresStepRows is the cursor that every row-returning statement of one
// CALL reuses, loops included. A CALL without one never allocates it.
type postgresStepRows struct {
	pgwire.BackendRows
	schema []query.OutputColumn
}

// A portal owns its statement programs and parameter scratch. The authoritative
// definition is rechecked on every invocation, even after a prepared parse.
type postgresCall struct {
	driver.ProcedureRun[pgwire.BackendStatement]
	host       postgresProcedureHost
	call       *sqlast.CallStmt
	record     []byte
	generation uint64
	overloaded bool
}

func (s *postgresSession) prepareProcedureCall(ctx context.Context, call *sqlast.CallStmt) (pgwire.BackendStatement, error) {
	p := &postgresCall{call: call}
	p.host = postgresProcedureHost{postgresSession: s, cursors: &p.ProcedureCursors}
	if err := p.refreshArgs(ctx, nil); err != nil {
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

// readCallDefinitions uses the session's current authority, cancellation
// flag and reusable RPC workspace. Release it before preparing nested DML.
func (s *postgresSession) readCallDefinitions(ctx context.Context, call *sqlast.CallStmt, cached []byte) ([]byte, []sqlfunc.FuncSpec, error) {
	auth, err := s.beginStatement(ctx)
	if err != nil {
		return nil, nil, err
	}
	defer s.endStatement()
	if err := auth.Err(); err != nil {
		return nil, nil, err
	}
	return s.backend.resolveProcedureSpecs(auth, call.Schema, call.Name, cached)
}

func (p *postgresCall) refreshArgs(ctx context.Context, args []any) error {
	s := p.host.postgresSession
	if err := s.checkNotFailed(); err != nil {
		return err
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
	if !p.overloaded && p.generation == generation {
		cached = p.record
	}
	record, specs, err := s.readCallDefinitions(ctx, p.call, cached)
	if err != nil {
		return err
	}
	if len(specs) == 0 {
		return nil
	}
	overloaded := len(specs) > 1
	var spec *sqlfunc.FuncSpec
	if !overloaded {
		if len(specs[0].Params) != len(p.call.Args) {
			return sqlStateError{"42883", "procedure with these arguments does not exist"}
		}
		spec = &specs[0]
	} else {
		procName, err := driver.ProcedureName(p.call.Schema, p.call.Name)
		if err != nil {
			return err
		}
		var deferred bool
		spec, deferred, err = driver.ResolveProcedureSpecOverload(procName, specs, p.call.Args, args)
		if err != nil {
			return err
		}
		if deferred {
			p.overloaded = true
			p.record = nil
			p.generation = generation
			return nil
		}
	}
	def, err := driver.CompileProcedure(*spec)
	if err != nil {
		return err
	}
	// A prepared portal has already described its columns. Do not execute a
	// replaced definition against that description, even after DROP/CREATE.
	if p.Def != nil && !overloaded && !p.overloaded && !slices.Equal(p.Def.AppendOutputSchema(nil), def.AppendOutputSchema(nil)) {
		return sqlStateError{"0A000", "cached plan must not change result type"}
	}
	if def.Steps() > 0 && s.backend.DistributedTxn == nil && s.backend.WriteBatch == nil {
		return sqlast.NewFeatureNotSupportedError("CALL", 0, "distributed SQL procedures require an atomic transaction backend")
	}
	var run driver.ProcedureRun[pgwire.BackendStatement]
	if err := run.Prepare(ctx, &p.host, def, p.call); err != nil {
		return err
	}
	if err := p.ProcedureRun.Close(); err != nil {
		return errors.Join(err, run.Close())
	}
	p.ProcedureRun, p.record, p.generation, p.overloaded = run, record, generation, overloaded
	return nil
}

func (*postgresCall) Kind() sqlast.Kind              { return sqlast.KindCall }
func (p *postgresCall) ReturnsRows() bool            { return p.Def != nil && len(p.Columns()) != 0 }
func (p *postgresCall) NumParams() int               { return p.call.Params }
func (*postgresCall) ParamKind(int) driver.ParamKind { return driver.ParamScalar }
func (*postgresCall) ParamPosition(int) int          { return 0 }
func (p *postgresCall) Columns() []string {
	if p.Def == nil {
		return nil
	}
	return p.Def.OutputColumns()
}
func (p *postgresCall) AppendSchema(dst []query.OutputColumn) []query.OutputColumn {
	if p.Def == nil {
		return dst
	}
	return p.Def.AppendOutputSchema(dst)
}

// Each output row owns its bytes across later CALLs and statement close.
type callOutput struct {
	exec      query.Exec
	closeRows func() error
}

var callOutputs memlife.Pool[callOutput]

func acquireCallOutput() *callOutput {
	o := callOutputs.Get()
	if o.closeRows == nil {
		o.closeRows = o.release
	}
	return o
}

func (o *callOutput) release() error {
	o.exec.ResetReadForReuse(64 << 10)
	callOutputs.Put(o)
	return nil
}

func (p *postgresCall) QueryInto(ctx context.Context, args []any, rows *pgwire.BackendRows) error {
	if err := rows.CheckDestination(); err != nil {
		return err
	}
	if p.host.postgresSession == nil {
		return driver.ErrSessionClosed
	}
	if !p.ReturnsRows() {
		return errors.New("gateway: CALL returns no rows")
	}
	o := acquireCallOutput()
	s := p.host.postgresSession
	o.exec.Options = query.ExecOptions{Clock: s.clock.current, Cancel: s.flag, Memory: s.statementMemory(), ResultRows: s.rows, ResultBytes: s.bytes, IntermediateBytes: s.intermediate, SpillBytes: s.tempFileLimit, Extensions: s.queryExtensions(), Settings: s.settings}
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
	err := p.ProcedureRun.Close()
	*p = postgresCall{}
	return err
}

func (h *postgresProcedureHost) ExecStep(ctx context.Context, step pgwire.BackendStatement, args []any) error {
	_, err := step.Exec(ctx, args)
	return err
}

func (h *postgresProcedureHost) QueryStep(ctx context.Context, step pgwire.BackendStatement, args []any, cursor int) ([]string, driver.ProcedureRows, error) {
	if err := h.checkProcedureResult(ctx, step); err != nil {
		return nil, nil, err
	}
	if h.rows == nil {
		h.rows = new(postgresStepRows)
		h.rows.AllowStreaming(true)
	}
	rows := &h.rows.BackendRows
	if err := step.QueryInto(ctx, args, rows); err != nil {
		if cleanup := rows.Close(); cleanup != nil {
			err = errors.Join(err, cleanup)
		}
		return nil, nil, err
	}
	if cursor == 0 {
		return step.Columns(), rows, nil
	}
	if h.cursors.Registry == nil {
		return nil, nil, h.cursors.OpenCursorSchema(ctx, cursor, step.Columns(), rows, nil)
	}
	schema := step.AppendSchema(h.rows.schema[:0])
	err := h.cursors.OpenCursorSchema(ctx, cursor, step.Columns(), rows, schema)
	clear(schema)
	if cap(schema) <= 64 {
		h.rows.schema = schema[:0]
	}
	return nil, nil, err
}

// ReusePlans refuses with table privileges: an EXECUTE is then prepared, and
// so authorized, under the current identity every time.
func (h *postgresProcedureHost) ReusePlans() bool { return !h.backend.rbacEnabled() }

// SupportsDynamicDDL enables dynamic DDL EXECUTE inside PL/pgSQL procedures and
// DO blocks when the backend supports coordinated transactional DDL.
func (h *postgresProcedureHost) SupportsDynamicDDL() bool {
	return h.backend != nil && (h.backend.DDL != nil || h.backend.DDLBatch != nil)
}

func (p *postgresCall) Exec(ctx context.Context, args []any) (driver.Result, error) {
	return p.execute(ctx, args, nil)
}

func (p *postgresCall) execute(ctx context.Context, args []any, out *query.Exec) (driver.Result, error) {
	if err := p.refreshArgs(ctx, args); err != nil {
		return driver.Result{}, err
	}
	if p.Def == nil {
		return driver.Result{}, sqlStateError{"42725", "procedure " + p.call.Name + " is not unique"}
	}
	s := p.host.postgresSession
	if p.Def.Steps() == 0 {
		// Mutation steps enter their own statement contexts. A scalar block
		// needs its own context so a pgwire CancelRequest can interrupt loops.
		stmt, err := s.beginStatement(ctx)
		if err != nil {
			return driver.Result{}, err
		}
		defer s.endStatement()
		if err = p.Bind(args); err == nil {
			err = p.Execute(stmt, false, out)
		}
		return driver.Result{}, s.statementError(err)
	}
	if err := p.Bind(args); err != nil {
		return driver.Result{}, err
	}
	if s.txReadOnly {
		return driver.Result{}, driver.ErrReadOnlyTransaction
	}
	implicit := s.state == driver.SessionIdle
	if !implicit && p.Def.IsBlock() && len(p.Def.OutputColumns()) != 0 {
		p.Registry = &s.portals
	}
	return driver.Result{}, p.Execute(ctx, implicit, out)
}

func (h *postgresProcedureHost) PrepareStep(ctx context.Context, text string, n int, into bool) (pgwire.BackendStatement, error) {
	step, err := h.Prepare(ctx, text)
	if err != nil {
		return nil, err
	}
	if step.NumParams() != n || step.ReturnsRows() != into {
		_ = step.Close()
		return nil, sqlStateError{"0A000", "EXECUTE parameter count or INTO target does not match statement"}
	}
	if into {
		if err := h.checkProcedureResult(ctx, step); err != nil {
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
	step = planOf(step)
	if wrapped, ok := step.(*postgresRBACStatement); ok {
		step = wrapped.inner
	}
	target, ok := step.(*postgresWriteStatement)
	if !ok {
		return sqlStateError{"0A000", "unsupported procedure RETURNING target"}
	}
	return s.CheckTablePrivilege(ctx, target.table, sqlast.PrivSelect)
}
