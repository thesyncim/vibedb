package driver

import (
	"context"
	"database/sql/driver"
	"errors"
	"math"
	"slices"

	ast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibeexpr/sqlfunc"
)

// procedureCall runs the statements of one prepared CALL on its connection.
type procedureCall struct {
	ProcedureRun[*stmt]
	reader     *cursorColumns
	pages      *localCursorPages
	openID     int
	conn       *conn
	catalog    *procedureCatalog
	generation uint64
	overloaded bool
}

func (s *stmt) prepareCall(ctx context.Context) error {
	// Do not lock or resolve a filesystem path on a warmed CALL.
	if old := s.funcDDL.call; old != nil && !old.overloaded && old.generation == old.catalog.generation.Load() {
		return nil
	}
	return s.prepareCallForArgs(ctx, nil)
}

func (s *stmt) prepareCallForArgs(ctx context.Context, args []any) error {
	call := s.tree.Call
	name, err := ProcedureName(call.Schema, call.Name)
	if err != nil {
		return err
	}
	r, path := s.conn.procedureRegistry()
	overloads, generation, loaded := r.lookupByName(name)
	if !loaded {
		r.mu.Lock()
		err = r.load(path)
		if err == nil {
			if snap := r.snap.Load(); snap != nil {
				overloads = snap.overloads(name)
				generation = snap.generation
			}
		}
		r.mu.Unlock()
		if err != nil {
			return err
		}
	}
	if len(overloads) == 0 {
		return missingProcedure(name)
	}
	var def *Procedure
	overloaded := len(overloads) > 1
	if !overloaded {
		if len(overloads[0].spec.Params) != len(call.Args) {
			return missingProcedure(name)
		}
		def = &overloads[0]
	} else {
		var deferred bool
		def, deferred, err = resolveProcedureOverload(name, overloads, call.Args, args)
		if err != nil {
			return err
		}
		if deferred {
			// Bound parameters will disambiguate the overload at execution time.
			return nil
		}
	}
	if old := s.funcDDL.call; old != nil {
		if !overloaded && !old.overloaded && !slices.Equal(old.Def.spec.Params, def.spec.Params) {
			return &wasmFuncError{"0A000", "cached CALL signature changed"}
		}
		if old.Def == def {
			old.generation = generation
			old.overloaded = overloaded
			return nil
		}
	}
	plan := &procedureCall{conn: s.conn, catalog: r, generation: generation, overloaded: overloaded}
	if err := plan.Prepare(ctx, plan, def, call); err != nil {
		return err
	}
	if old := s.funcDDL.call; old != nil {
		_ = old.Close()
	}
	s.funcDDL.call = plan
	return nil
}

func (s *stmt) execCall(ctx context.Context, args []any, out *query.Exec) (driver.Result, error) {
	if s.funcDDL.call == nil || s.funcDDL.call.overloaded {
		if err := s.prepareCallForArgs(ctx, args); err != nil {
			return nil, err
		}
	} else if err := s.prepareCall(ctx); err != nil {
		return nil, err
	}
	call, c := s.funcDDL.call, s.conn
	if err := call.Bind(args); err != nil {
		return nil, err
	}
	implicit := false
	if len(call.Def.sql) != 0 {
		if err := c.requireDirectWriteAllowed(); err != nil {
			return nil, err
		}
		implicit = c.tx == nil && (c.memory == nil || !c.temps.inTx)
		if implicit && len(call.Def.sql) == 1 && !call.Def.IsBlock() {
			// A single statement already has atomic auto-commit. An outer
			// transaction would copy the memory catalog just to execute one DML.
			return driver.RowsAffected(0), call.RunStep(ctx, 0)
		}
		if !implicit && call.Def.IsBlock() {
			call.Registry = &c.portals
			if c.portals.buffers == nil && call.Def.exportsCursor() {
				c.borrowPortalBuffers()
			}
			if c.memory != nil {
				c.temps.portals = &c.portals
			}
		}
	}
	return driver.RowsAffected(0), call.Execute(ctx, implicit, out)
}

func (call *procedureCall) ExecStep(ctx context.Context, step *stmt, args []any) error {
	_, err := step.exec(ctx, args)
	return err
}

func (call *procedureCall) QueryStep(ctx context.Context, step *stmt, args []any, cursor int) ([]string, ProcedureRows, error) {
	if cursor != 0 {
		return nil, nil, call.openLocal(ctx, cursor, step, args)
	}
	r, err := step.queryRows(ctx, args)
	if err != nil {
		return nil, nil, err
	}
	return r.Columns(), (*procedureCursor)(r), nil
}

func (call *procedureCall) ReusePlans() bool { return true }

func (call *procedureCall) Begin(ctx context.Context, _ TxOptions) error {
	c := call.conn
	if c.memory == nil {
		_, err := c.BeginTx(ctx, driver.TxOptions{})
		return err
	}
	if err := c.usable(ctx); err != nil {
		return err
	}
	c.temps.beginMemoryTx(false)
	return nil
}

func (call *procedureCall) Commit(context.Context) error {
	if tx := call.conn.tx; tx != nil {
		return tx.Commit()
	}
	call.conn.temps.commitTx()
	return nil
}

func (call *procedureCall) Rollback(context.Context) error {
	if tx := call.conn.tx; tx != nil {
		return tx.Rollback()
	}
	call.conn.temps.rollbackTx()
	return nil
}

func (call *procedureCall) marks() triggerSavepoint {
	if tx := call.conn.tx; tx != nil {
		return tx
	}
	return call.conn.temps
}

func (call *procedureCall) Savepoint(_ context.Context, name string) error {
	return call.marks().savepoint(name)
}

func (call *procedureCall) RollbackTo(_ context.Context, name string) error {
	return call.marks().rollbackToSavepoint(name)
}

func (call *procedureCall) ReleaseSavepoint(_ context.Context, name string) error {
	return call.marks().releaseSavepoint(name)
}

// MarkFailed has nothing to do: a local mark is lost only with its transaction.
func (call *procedureCall) MarkFailed() {}

func (p *Procedure) exportsCursor() bool {
	return slices.ContainsFunc(p.spec.Params, func(param sqlfunc.ParamSpec) bool {
		return param.Type == "REFCURSOR" && param.Mode != ""
	})
}

// IsBlock reports whether control flow is determined by the PL/pgSQL VM.
func (p *Procedure) IsBlock() bool { return p.block != nil }

// Steps returns the number of ordered SQL mutations, zero for scalar blocks.
func (p *Procedure) Steps() int { return len(p.sql) }

// prepareInputs converts literal operands once. Invalid literals are left for
// execution so errors surface at the same point as invalid bound parameters.
func (p *Procedure) prepareInputs(call *ast.CallStmt) []any {
	if call == nil || len(call.Args) != len(p.spec.Params) {
		return nil
	}
	var literals []any
	for i, op := range call.Args {
		if p.spec.Params[i].Mode == "OUT" || op.Kind == ast.OperandParam || op.Kind == ast.OperandNull {
			continue
		}
		if literals == nil {
			literals = make([]any, len(call.Args))
		}
		v, err := procedureInput(op, p.spec.Params[i].Type, nil)
		if err != nil {
			return nil
		}
		literals[i] = v
	}
	return literals
}

// bindCall converts the arguments and takes the literals prepared once.
func (p *Procedure) bindCall(call *ast.CallStmt, args []any, values []any, literals []any) error {
	if call == nil {
		if len(p.spec.Params) == 0 && len(args) == 0 {
			return nil
		}
		return missingProcedure(p.spec.Name)
	}
	if len(call.Args) != len(p.spec.Params) {
		return missingProcedure(p.spec.Name)
	}
	if len(args) != call.Params {
		return errors.New("invalid CALL parameters")
	}
	for i, op := range call.Args {
		if p.spec.Params[i].Mode == "OUT" {
			values[i] = nil
			continue
		}
		if op.Kind != ast.OperandParam && i < len(literals) {
			values[i] = literals[i]
			continue
		}
		v, err := procedureInput(op, p.spec.Params[i].Type, args)
		if err != nil {
			return err
		}
		values[i] = v
	}
	return nil
}

// runBlock evaluates the procedure after entering the caller's transaction. It
// also captures any output row before the VM frame is released. The executor
// and its cursors are absent when the body has no statements.
func (p *Procedure) runBlock(ctx context.Context, values []any, executor sqlfunc.MutationExecutor, cursors *ProcedureCursors, out *query.Exec) error {
	// Detach the frame for the duration of this invocation. Nested calls
	// must never reuse the outer frame while its locals are live.
	var sc *sqlFuncScratch
	if cursors != nil && cursors.Registry != nil {
		if b := cursors.Registry.buffers; b != nil && b.frame != nil {
			sc, b.frame = b.frame, nil
			defer func() { b.frame = sc }()
			defer sc.eval.ReleaseFrame()
		}
	}
	if sc == nil {
		sc = sqlFuncScratchPool.Get()
		defer sqlFuncScratchPool.Put(sc)
	}
	buf := sc.extBuf[:0]
	var inputsBuf [8]sqlfunc.Value
	var inputs []sqlfunc.Value
	if n := len(p.spec.Params); n <= len(inputsBuf) {
		inputs = inputsBuf[:n]
	} else {
		inputs = make([]sqlfunc.Value, n)
	}
	for i, v := range values[:len(p.spec.Params)] {
		switch x := v.(type) {
		case int64:
			inputs[i] = sqlfunc.Int64Value(x)
		case float64:
			inputs[i] = sqlfunc.Float64Value(x)
		case bool:
			inputs[i] = sqlfunc.BoolValue(x)
		case string:
			start := len(buf)
			buf = append(buf, x...)
			inputs[i] = sqlfunc.TextValue(buf[start:len(buf):len(buf)])
		default:
			inputs[i] = sqlfunc.NullValue()
		}
	}
	if cap(buf) <= 64<<10 {
		sc.extBuf = buf[:0]
	}
	if err := p.block.EvalProcedure(ctx, inputs, sc.eval, executor); err != nil {
		return err
	}
	if cursors != nil && len(p.outputs) > 0 {
		if err := p.exportPortals(cursors, inputs); err != nil {
			return err
		}
	}
	if out != nil && len(p.outputs) > 0 {
		return p.captureOutputs(out, inputs, buf, sc)
	}
	return nil
}

// bindProcedureSlots binds the current VM frame. Materialize text because the
// VM reuses its scratch arena after the call and a transaction may retain data.
func bindProcedureSlots(order []int, locals []sqlfunc.Value, inputs, bound []any) ([]any, error) {
	bound = bound[:len(order)]
	for i, slot := range order {
		if slot <= 0 || slot > len(locals) {
			clear(bound)
			return nil, &wasmFuncError{"42P02", "invalid procedure parameter slot"}
		}
		v := locals[slot-1]
		// VM slots may be reassigned, and USING expressions can occupy
		// synthetic slots. Only borrow a box if its scalar value still matches.
		if box, ok := procedureInputBox(inputs, v); ok {
			bound[i] = box
			continue
		}
		switch v.Kind {
		case sqlfunc.KindNull:
			bound[i] = nil
		case sqlfunc.KindInt64:
			bound[i] = v.Int64
		case sqlfunc.KindFloat64:
			bound[i] = v.Float
		case sqlfunc.KindBool:
			bound[i] = v.Bool
		case sqlfunc.KindText:
			bound[i] = string(v.Bytes)
		default:
			clear(bound)
			return nil, &wasmFuncError{"42804", "unsupported procedure binding type"}
		}
	}
	return bound, nil
}

func procedureInputBox(inputs []any, v sqlfunc.Value) (any, bool) {
	if v.Kind != sqlfunc.KindInt64 && v.Kind != sqlfunc.KindText && v.Kind != sqlfunc.KindFloat64 {
		return nil, false
	}
	for _, box := range inputs {
		switch x := box.(type) {
		case int64:
			if v.Kind == sqlfunc.KindInt64 && x == v.Int64 {
				return box, true
			}
		case string:
			if v.Kind == sqlfunc.KindText && x == string(v.Bytes) {
				return box, true
			}
		case float64:
			if v.Kind == sqlfunc.KindFloat64 && math.Float64bits(x) == math.Float64bits(v.Float) {
				return box, true
			}
		}
	}
	return nil, false
}
