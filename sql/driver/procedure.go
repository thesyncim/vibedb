package driver

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/sqlfunc"
	"github.com/thesyncim/vibedb/query"
	ast "github.com/thesyncim/vibedb/sql"
)

// Definitions are immutable. Each prepared CALL owns its connection-bound
// plans, so a replacement never mutates a running invocation.
type procedureStep struct {
	into  bool
	sql   string
	order []int
}

// Procedure is the immutable compiled definition shared by SQL sessions and gateways.
type Procedure struct {
	outputs []string
	spec    sqlfunc.FuncSpec
	sql     []procedureStep
	block   *sqlfunc.CompiledFunc
}

type procedureCatalog struct {
	generation atomic.Uint64
	mu         sync.Mutex
	entries    map[string]*Procedure
}

type procedureFile struct {
	Version    int
	Procedures map[string]sqlfunc.FuncSpec
}

func (c *conn) procedureRegistry() (*procedureCatalog, string) {
	if c.memory != nil {
		return &c.memory.procedures, ""
	}
	return &c.db.procedures, filepath.Join(c.db.dataDir, "procedures.json")
}

// ProcedureName returns the canonical catalog key.
func ProcedureName(schema, name string) (string, error) {
	if schema != "" && !strings.EqualFold(schema, "public") {
		return "", &wasmFuncError{"3F000", "only public procedures are supported"}
	}
	return strings.ToLower(name), nil
}

// CompileProcedure validates the body and resolves parameter ordinals.
func CompileProcedure(spec sqlfunc.FuncSpec) (*Procedure, error) {
	if spec.Name == "" || len(spec.Params) > 8 || spec.ReturnType != "void" {
		return nil, errors.New("invalid procedure definition")
	}
	for i, x := range spec.Params {
		switch x.Type {
		case "INTEGER", "BIGINT", "TEXT", "REFCURSOR", "BOOLEAN", "DOUBLE", "REAL":
		default:
			return nil, &wasmFuncError{"0A000", "unsupported procedure input type " + x.Type}
		}
		for _, prev := range spec.Params[:i] {
			if x.Name != "" && strings.EqualFold(x.Name, prev.Name) {
				return nil, &wasmFuncError{"42P13", "duplicate procedure argument"}
			}
		}
	}
	spec.Params = slices.Clone(spec.Params)
	p := &Procedure{spec: spec}
	for _, param := range spec.Params {
		if param.Mode == "" {
			continue
		}
		if spec.Language != "plpgsql" || (param.Mode != "OUT" && param.Mode != "INOUT") {
			return nil, &wasmFuncError{"0A000", "invalid procedure output mode or language"}
		}
		name := param.Name
		if name == "" {
			name = "column" + strconv.Itoa(len(p.outputs)+1)
		}
		p.outputs = append(p.outputs, name)
	}
	switch spec.Language {
	case "plpgsql":
		var err error
		p.block, err = sqlfunc.CompileProcedure(spec, p.addMutation)
		if err != nil {
			return nil, err
		}
		for i, q := range p.sql {
			if q.sql != "" && q.into != (p.block.IntoTargets(i).Count > 0 || p.CursorID(i) != 0) {
				return nil, &wasmFuncError{"0A000", "procedure query requires INTO"}
			}
		}
	case "sql":
		rewritten, order, maxArg, err := rewriteDriverNumberedParameters(spec.Body)
		if err != nil {
			return nil, err
		}
		body, err := ast.SplitStatements(rewritten)
		if err != nil {
			return nil, err
		}
		if len(body) == 0 {
			return nil, errors.New("empty SQL procedure")
		}
		for _, src := range body {
			st, err := ast.ParseStatement(src)
			if err != nil {
				return nil, err
			}
			if maxArg > len(spec.Params) || st.Params() > len(order) {
				return nil, &wasmFuncError{"42P02", "SQL procedure bodies require declared $n parameters"}
			}
			p.sql = append(p.sql, procedureStep{sql: src, order: order[:st.Params()]})
			order = order[st.Params():]
			switch st.Kind {
			case ast.KindInsert, ast.KindUpdate, ast.KindDelete:
			default:
				return nil, &wasmFuncError{"0A000", "SQL procedures support INSERT, UPDATE and DELETE"}
			}
		}
		if len(order) != 0 {
			return nil, errors.New("mismatched procedure body parameters")
		}
	default:
		return nil, &wasmFuncError{"0A000", "unsupported procedure language"}
	}
	return p, nil
}

func (p *Procedure) addMutation(src string, order []int) error {
	if src == "" && len(order) > 0 {
		p.sql = append(p.sql, procedureStep{sql: src, order: order})
		return nil
	}
	st, err := ast.ParseStatement(src)
	if err != nil {
		return err
	}
	if st.Explain || st.Kind != ast.KindInsert && st.Kind != ast.KindUpdate && st.Kind != ast.KindDelete && st.Kind != ast.KindSelect {
		return &wasmFuncError{"0A000", "unsupported procedure statement"}
	}
	if st.Params() != len(order) {
		return &wasmFuncError{"42P02", "invalid procedure parameter mapping"}
	}
	p.sql = append(p.sql, procedureStep{sql: src, order: order, into: st.ReturnsRows()})
	return nil
}

func (r *procedureCatalog) load(path string) error {
	if r.entries != nil {
		return nil
	}
	entries := make(map[string]*Procedure)
	if path != "" {
		raw, err := os.ReadFile(path)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if err == nil {
			var doc procedureFile
			if err = json.Unmarshal(raw, &doc); err != nil {
				return err
			}
			if doc.Version != 1 || doc.Procedures == nil {
				return errors.New("invalid procedure catalog")
			}
			for name, spec := range doc.Procedures {
				if name != spec.Name {
					return errors.New("invalid procedure catalog key")
				}
				p, e := CompileProcedure(spec)
				if e != nil {
					return e
				}
				entries[name] = p
			}
		}
	}
	r.entries = entries
	return nil
}

func marshalProcedures(entries map[string]*Procedure) ([]byte, error) {
	doc := procedureFile{1, make(map[string]sqlfunc.FuncSpec, len(entries))}
	for name, proc := range entries {
		doc.Procedures[name] = proc.spec
	}
	return json.Marshal(doc)
}

func (c *conn) changeProcedure(ctx context.Context, tree *ast.Statement) (driver.Result, error) {
	if err := c.requireDirectWriteAllowed(); err != nil {
		return nil, err
	}
	if c.tx != nil || c.temps != nil && c.temps.inTx {
		return nil, ErrTransactionActive
	}
	// Serialize sidecar replacement with the journal fence and snapshot
	// copies. Prepared execution only takes the registry lock on a miss.
	if c.memory == nil {
		if err := lockContext(ctx, &c.db.mu); err != nil {
			return nil, err
		}
		defer c.db.mu.Unlock()
		if c.db.closed {
			return nil, ErrDatabaseClosed
		}
	}
	r, path := c.procedureRegistry()
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.load(path); err != nil {
		return nil, err
	}
	name, err := procedureDDLName(tree)
	if err != nil {
		return nil, err
	}
	var old *sqlfunc.FuncSpec
	if entry := r.entries[name]; entry != nil {
		old = &entry.spec
	}
	compiled, changed, err := applyProcedureDDL(tree, name, old)
	if err != nil || !changed {
		return driver.RowsAffected(0), err
	}
	next := maps.Clone(r.entries)
	if compiled != nil {
		next[compiled.spec.Name] = compiled
	} else {
		delete(next, name)
	}
	if path != "" {
		data, err := marshalProcedures(next)
		if err != nil {
			return nil, err
		}
		c.db.advanceLayoutEpochLocked()
		if err = atomicWriteFile(path, data, c.db.directorySync); err != nil {
			r.entries = nil
			r.generation.Add(1)
			return nil, err
		}
	}
	r.entries = next
	r.generation.Add(1)
	return driver.RowsAffected(0), nil
}

func missingProcedure(name string) error {
	return &wasmFuncError{"42883", "procedure " + name + " does not exist"}
}

type procedureCall struct {
	reader   *cursorColumns
	pages    *localCursorPages
	openID   int
	literals []any
	ProcedureCursors
	inputs     [8]any
	conn       *conn
	dynamic    *DynamicProcedure[*stmt]
	catalog    *procedureCatalog
	generation uint64
	def        *Procedure
	steps      []*stmt
	bound      []any
}

func (call *procedureCall) close() {
	if call.dynamic != nil {
		_ = call.dynamic.Close()
	}
	for _, step := range call.steps {
		if step == nil {
			continue
		}
		_ = step.Close()
	}
}

func (s *stmt) prepareCall(ctx context.Context) error {
	// Do not lock or resolve a filesystem path on a warmed CALL.
	if old := s.funcDDL.call; old != nil && old.generation == old.catalog.generation.Load() {
		return nil
	}
	call := s.tree.Call
	name, err := ProcedureName(call.Schema, call.Name)
	if err != nil {
		return err
	}
	r, path := s.conn.procedureRegistry()
	r.mu.Lock()
	err = r.load(path)
	def := r.entries[name]
	generation := r.generation.Load()
	r.mu.Unlock()
	if err != nil {
		return err
	}
	if def == nil || len(def.spec.Params) != len(call.Args) {
		return missingProcedure(name)
	}
	if old := s.funcDDL.call; old != nil && !slices.Equal(old.def.spec.Params, def.spec.Params) {
		return &wasmFuncError{"0A000", "cached CALL signature changed"}
	}
	if old := s.funcDDL.call; old != nil && old.def == def {
		old.generation = generation
		return nil
	}
	plan := &procedureCall{conn: s.conn, literals: def.PrepareInputs(call), def: def, catalog: r, generation: generation}
	for _, q := range def.sql {
		if q.sql == "" {
			plan.steps = append(plan.steps, nil)
			continue
		}
		step, err := s.conn.prepareContext(ctx, q.sql)
		if err != nil {
			plan.close()
			return err
		}
		plan.steps = append(plan.steps, step)
		if !q.into {
			err = step.preflightExec(step.NumInput())
		}
		if err != nil {
			plan.close()
			return err
		}
		if step.params != len(q.order) {
			plan.close()
			return errors.New("invalid procedure parameter mapping")
		}
		if step.params > len(plan.bound) {
			plan.bound = make([]any, step.params)
		}
	}
	if old := s.funcDDL.call; old != nil {
		old.close()
	}
	s.funcDDL.call = plan
	return nil
}

func procedureInput(op ast.Operand, typ string, args []any) (any, error) {
	var v any
	switch op.Kind {
	case ast.OperandParam:
		if uint(op.Ordinal) >= uint(len(args)) {
			return nil, errors.New("invalid CALL argument index")
		}
		v = args[op.Ordinal]
	case ast.OperandNumber, ast.OperandString:
		v = op.Text
	case ast.OperandBool:
		v = op.Bool
	case ast.OperandNull:
		return nil, nil
	default:
		return nil, errors.New("unsupported CALL argument")
	}
	if v == nil {
		return nil, nil
	}
	switch x := v.(type) {
	case *query.Number:
		if x == nil {
			return nil, nil
		}
		v = string(*x)
	case query.Number:
		v = string(x)
	case *string:
		if x == nil {
			return nil, nil
		}
		v = *x
	case *bool:
		if x == nil {
			return nil, nil
		}
		v = *x
	case *int64:
		if x == nil {
			return nil, nil
		}
		v = *x
	case *float64:
		if x == nil {
			return nil, nil
		}
		v = *x
	case *[]byte:
		if x == nil {
			return nil, nil
		}
		v = string(*x)
	}
	if data, ok := v.([]byte); ok {
		v = string(data)
	}
	switch typ {
	case "TEXT", "REFCURSOR":
		if _, ok := v.(string); ok {
			return v, nil
		}
	case "BOOLEAN":
		switch x := v.(type) {
		case bool:
			return x, nil
		case string:
			return strconv.ParseBool(x)
		}
	case "BIGINT", "INTEGER":
		var n int64
		switch x := v.(type) {
		case int:
			n = int64(x)
		case int64:
			if typ != "INTEGER" || x >= math.MinInt32 && x <= math.MaxInt32 {
				return v, nil
			}
			n = x
		case string:
			i, err := strconv.ParseInt(x, 10, 64)
			if err != nil {
				return nil, err
			}
			n = i
		default:
			return nil, missingProcedure("with these arguments")
		}
		if typ == "INTEGER" && (n > math.MaxInt32 || n < math.MinInt32) {
			return nil, &wasmFuncError{"22003", "integer out of range"}
		}
		return n, nil
	case "DOUBLE", "REAL":
		switch x := v.(type) {
		case float64:
			return v, nil
		case int64:
			return float64(x), nil
		case string:
			return strconv.ParseFloat(x, 64)
		}
	}
	return nil, &wasmFuncError{"42883", fmt.Sprintf("invalid %s procedure argument", typ)}
}

func (s *stmt) execCall(ctx context.Context, args []any, out *query.Exec) (driver.Result, error) {
	if err := s.prepareCall(ctx); err != nil {
		return nil, err
	}
	call := s.funcDDL.call
	defer clear(call.inputs[:])
	if err := call.def.BindPreparedCallInto(ctx, s.tree.Call, args, &call.inputs, out, call.literals); err != nil {
		return nil, err
	}
	if len(call.steps) == 0 {
		return driver.RowsAffected(0), nil
	}
	c := s.conn
	if err := c.requireDirectWriteAllowed(); err != nil {
		return nil, err
	}
	var implicit driver.Tx
	var memory *tempCatalog
	var mark interface {
		savepoint(string) error
		rollbackToSavepoint(string) error
		releaseSavepoint(string) error
	}
	// A NUL cannot occur in a SQL identifier. Duplicate native marks
	// also shadow earlier marks through reverse lookup.
	const name = "\x00vibedb_procedure"
	if c.tx != nil {
		mark = c.tx
	} else if c.memory != nil && c.temps.inTx {
		mark = c.temps
	}
	if mark == nil {
		// A single statement already has atomic auto-commit. An outer
		// transaction would copy the memory catalog just to execute one DML.
		if len(call.steps) == 1 && !call.def.IsBlock() {
			return driver.RowsAffected(0), call.execStep(ctx, 0, &call.inputs)
		}
		if c.memory != nil {
			if err := c.usable(ctx); err != nil {
				return nil, err
			}
			memory = c.temps
			memory.beginMemoryTx(false)
		} else {
			tx, err := c.BeginTx(ctx, driver.TxOptions{})
			if err != nil {
				return nil, err
			}
			implicit = tx
		}
	} else if err := mark.savepoint(name); err != nil {
		return nil, err
	}
	var err error
	if call.def.IsBlock() {
		defer call.ResetCursors()
		if mark != nil {
			call.Registry = &c.portals
			if c.portals.buffers == nil {
				for _, param := range call.def.spec.Params {
					if param.Type == "REFCURSOR" && param.Mode != "" {
						c.borrowPortalBuffers()
						break
					}
				}
			}
			if c.memory != nil {
				c.temps.portals = &c.portals
			}
		}
		err = call.def.RunBlockInto(ctx, &call.inputs, call, out)
	} else {
		for j := range call.steps {
			err = call.execStep(ctx, j, &call.inputs)
			if err != nil {
				break
			}
		}
	}
	if err == nil {
		err = ctx.Err()
	}
	if memory != nil {
		if err != nil {
			memory.rollbackTx()
		} else {
			memory.commitTx()
		}
	} else if implicit != nil {
		if err != nil {
			return nil, errors.Join(err, implicit.Rollback())
		}
		err = implicit.Commit()
	} else {
		if err != nil {
			err = errors.Join(err, mark.rollbackToSavepoint(name))
		}
		if release := mark.releaseSavepoint(name); release != nil {
			// Release fails only for a missing mark or closed transaction.
			err = errors.Join(err, release, mark.rollbackToSavepoint(name))
		}
	}
	return driver.RowsAffected(0), err
}

func (call *procedureCall) execStep(ctx context.Context, index int, values *[8]any) error {
	step := call.steps[index]
	bound := call.def.BindStep(index, values, call.bound)
	_, err := step.exec(ctx, bound)
	clear(bound)
	return err
}

func (call *procedureCall) ExecMutation(ctx context.Context, index int, locals []sqlfunc.Value) error {
	if call.steps[index] == nil {
		if call.dynamic == nil {
			call.dynamic = new(DynamicProcedure[*stmt])
		}
		d := call.dynamic
		if err := d.Bind(ctx, call.def, index, locals, call.inputs[:], call.conn.prepareDynamic); err != nil {
			return err
		}
		if d.Into() {
			if id := call.def.CursorID(index); id != 0 {
				return d.Finish(call.openLocal(ctx, id, d.Step, d.Args), true)
			}
			r, err := d.Step.queryRows(ctx, d.Args)
			if err == nil {
				err = d.Fetch(locals, r.Columns(), (*procedureCursor)(r))
			}
			return d.Finish(err, true)
		}
		_, err := d.Step.exec(ctx, d.Args)
		return d.Finish(err, true)
	}
	bound, err := call.def.BindLocals(index, locals, call.inputs[:], call.bound)
	if err != nil {
		return err
	}
	if call.def.StepInto(index) {
		defer clear(bound)
		if id := call.def.CursorID(index); id != 0 {
			return call.openLocal(ctx, id, call.steps[index], bound)
		}
		r, err := call.steps[index].queryRows(ctx, bound)
		if err != nil {
			return err
		}
		return call.def.FetchInto(index, locals, r.Columns(), (*procedureCursor)(r))
	}
	_, err = call.steps[index].exec(ctx, bound)
	clear(bound)
	return err
}

func procedureDDLName(tree *ast.Statement) (string, error) {
	if tree != nil {
		if f := tree.CreateFunction; tree.Kind == ast.KindCreateProcedure && f != nil {
			return ProcedureName(f.Schema, f.Name)
		}
		if f := tree.DropFunction; tree.Kind == ast.KindDropProcedure && f != nil {
			return ProcedureName(f.Schema, f.Name)
		}
	}
	return "", errors.New("invalid procedure DDL")
}

// ChangeProcedureDefinition validates one catalog transition. An unchanged
// pointer means DROP IF EXISTS did not match. A nil replacement removes old.
func ChangeProcedureDefinition(tree *ast.Statement, old *sqlfunc.FuncSpec) (*sqlfunc.FuncSpec, error) {
	name, err := procedureDDLName(tree)
	if err != nil {
		return nil, err
	}
	result, changed, err := applyProcedureDDL(tree, name, old)
	if err != nil {
		return nil, err
	}
	if !changed {
		return old, nil
	}
	if result == nil {
		return nil, nil
	}
	return &result.spec, nil
}

func applyProcedureDDL(tree *ast.Statement, name string, old *sqlfunc.FuncSpec) (*Procedure, bool, error) {
	if old != nil && old.Name != name {
		return nil, false, errors.New("procedure catalog key mismatch")
	}
	if tree.Kind == ast.KindCreateProcedure {
		create := tree.CreateFunction
		spec := sqlfunc.FuncSpec{Name: strings.Clone(name), Body: strings.Clone(create.Source), ReturnType: "void", Language: create.Language}
		for _, param := range create.Params {
			spec.Params = append(spec.Params, sqlfunc.ParamSpec{Name: strings.Clone(param.Name), Type: param.Type, Mode: param.Mode})
		}
		if old != nil {
			if !create.OrReplace {
				return nil, false, &wasmFuncError{"42723", "procedure already exists"}
			}
			if !slices.Equal(old.Params, spec.Params) {
				return nil, false, &wasmFuncError{"42P13", "cannot change procedure signature"}
			}
		}
		def, err := CompileProcedure(spec)
		return def, err == nil, err
	}
	drop := tree.DropFunction
	matches := old != nil
	if matches && drop.HasArity {
		i := 0
		for _, param := range old.Params {
			if param.Mode == "OUT" {
				continue
			}
			if i >= len(drop.Types) || drop.Types[i] != param.Type {
				matches = false
				break
			}
			i++
		}
		matches = matches && i == len(drop.Types)
	}
	if !matches && !drop.IfExists {
		return nil, false, missingProcedure(name)
	}
	return nil, matches, nil
}

// BindCall converts arguments once and executes a scalar block, if present.
// SQL routines leave values for BindStep on the caller's transaction.
func (p *Procedure) BindCall(ctx context.Context, call *ast.CallStmt, args []any, values *[8]any) error {
	return p.BindCallInto(ctx, call, args, values, nil)
}

// BindCallInto also captures any output row before the VM frame is released.
func (p *Procedure) BindCallInto(ctx context.Context, call *ast.CallStmt, args []any, values *[8]any, out *query.Exec) error {
	return p.BindPreparedCallInto(ctx, call, args, values, out, nil)
}

// PrepareInputs converts literal operands once. Invalid literals are left for
// execution so errors surface at the same point as invalid bound parameters.
func (p *Procedure) PrepareInputs(call *ast.CallStmt) []any {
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

// BindPreparedCallInto uses the immutable literals prepared for this CALL.
func (p *Procedure) BindPreparedCallInto(ctx context.Context, call *ast.CallStmt, args []any, values *[8]any, out *query.Exec, literals []any) error {
	if call == nil || len(call.Args) != len(p.spec.Params) {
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
	if p.IsBlock() && len(p.sql) == 0 {
		return p.RunBlockInto(ctx, values, nil, out)
	}
	return nil
}

// IsBlock reports whether control flow is determined by the PL/pgSQL VM.
func (p *Procedure) IsBlock() bool { return p.block != nil }

// RunBlock evaluates the procedure after entering the caller's transaction.
func (p *Procedure) RunBlock(ctx context.Context, values *[8]any, executor sqlfunc.MutationExecutor) error {
	return p.RunBlockInto(ctx, values, executor, nil)
}

// RunBlockInto also captures any output row before the VM frame is released.
func (p *Procedure) RunBlockInto(ctx context.Context, values *[8]any, executor sqlfunc.MutationExecutor, out *query.Exec) error {
	// Detach the frame for the duration of this invocation. Nested calls
	// must never reuse the outer frame while its locals are live.
	var sc *sqlFuncScratch
	if call, ok := executor.(*procedureCall); ok && call.Registry != nil {
		if b := call.Registry.buffers; b != nil && b.frame != nil {
			sc, b.frame = b.frame, nil
			defer func() { b.frame = sc }()
		}
	}
	if sc == nil {
		sc = sqlFuncScratchPool.Get().(*sqlFuncScratch)
		defer sqlFuncScratchPool.Put(sc)
	}
	defer sc.eval.ReleaseFrame()
	buf := sc.extBuf[:0]
	var inputs [8]sqlfunc.Value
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
	if err := p.block.EvalProcedure(ctx, inputs[:len(p.spec.Params)], sc.eval, executor); err != nil {
		return err
	}
	if len(p.outputs) > 0 {
		if err := p.exportPortals(executor, inputs[:]); err != nil {
			return err
		}
	}
	if out != nil && len(p.outputs) > 0 {
		return p.captureOutputs(out, inputs[:], buf, sc)
	}
	return nil
}

// BindLocals binds the current VM frame. Materialize text because the VM
// reuses its scratch arena after the call and a transaction may retain data.
func (p *Procedure) BindLocals(index int, locals []sqlfunc.Value, inputs, bound []any) ([]any, error) {
	return bindProcedureSlots(p.sql[index].order, locals, inputs, bound)
}

func bindProcedureSlots(order []int, locals []sqlfunc.Value, inputs, bound []any) ([]any, error) {
	bound = bound[:len(order)]
	for i, slot := range order {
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

// Steps returns the number of ordered SQL mutations, zero for scalar blocks.
func (p *Procedure) Steps() int { return len(p.sql) }

// StepSQL returns the placeholder-normalized statement at index.
func (p *Procedure) StepSQL(index int) string { return p.sql[index].sql }

// StepParams returns the number of slots BindStep needs at index.
func (p *Procedure) StepParams(index int) int { return len(p.sql[index].order) }

// BindStep populates caller storage using the compiled placeholder order.
func (p *Procedure) BindStep(index int, values *[8]any, bound []any) []any {
	order := p.sql[index].order
	bound = bound[:len(order)]
	for i, n := range order {
		bound[i] = values[n-1]
	}
	return bound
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

// StepInto reports whether a static statement assigns result columns.
func (p *Procedure) StepInto(index int) bool { return p.sql[index].into }
