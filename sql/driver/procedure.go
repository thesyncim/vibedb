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
	sql   string
	order []int
}

type procedure struct {
	spec  sqlfunc.FuncSpec
	sql   []procedureStep
	block *sqlfunc.CompiledFunc
}

type procedureCatalog struct {
	generation atomic.Uint64
	mu         sync.Mutex
	entries    map[string]*procedure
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

func procedureName(schema, name string) (string, error) {
	if schema != "" && !strings.EqualFold(schema, "public") {
		return "", &wasmFuncError{"3F000", "only public procedures are supported"}
	}
	return strings.ToLower(name), nil
}

func compileProcedure(spec sqlfunc.FuncSpec) (*procedure, error) {
	if spec.Name == "" || len(spec.Params) > 8 || spec.ReturnType != "void" {
		return nil, errors.New("invalid procedure definition")
	}
	for i, x := range spec.Params {
		switch x.Type {
		case "INTEGER", "BIGINT", "TEXT", "BOOLEAN", "DOUBLE", "REAL":
		default:
			return nil, &wasmFuncError{"0A000", "unsupported procedure input type " + x.Type}
		}
		for _, prev := range spec.Params[:i] {
			if x.Name != "" && strings.EqualFold(x.Name, prev.Name) {
				return nil, &wasmFuncError{"42P13", "duplicate procedure argument"}
			}
		}
	}
	p := &procedure{spec: spec}
	switch spec.Language {
	case "plpgsql":
		var err error
		p.block, err = sqlfunc.Compile(spec)
		if err != nil {
			return nil, err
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
			p.sql = append(p.sql, procedureStep{src, order[:st.Params()]})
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

func (r *procedureCatalog) load(path string) error {
	if r.entries != nil {
		return nil
	}
	entries := make(map[string]*procedure)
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
				p, e := compileProcedure(spec)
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

func (c *conn) changeProcedure(tree *ast.Statement) (driver.Result, error) {
	if err := c.requireDirectWriteAllowed(); err != nil {
		return nil, err
	}
	if c.tx != nil || c.temps != nil && c.temps.inTx {
		return nil, ErrTransactionActive
	}
	r, path := c.procedureRegistry()
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.load(path); err != nil {
		return nil, err
	}
	next := maps.Clone(r.entries)
	if create := tree.CreateFunction; create != nil {
		name, err := procedureName(create.Schema, create.Name)
		if err != nil {
			return nil, err
		}
		spec := sqlfunc.FuncSpec{Name: strings.Clone(name), Body: strings.Clone(create.Source), ReturnType: "void", Language: create.Language}
		for _, param := range create.Params {
			spec.Params = append(spec.Params, sqlfunc.ParamSpec{Name: strings.Clone(param.Name), Type: param.Type})
		}
		if prev := next[name]; prev != nil {
			if !create.OrReplace {
				return nil, &wasmFuncError{"42723", "procedure already exists"}
			}
			if len(prev.spec.Params) != len(spec.Params) {
				return nil, &wasmFuncError{"42P13", "cannot change procedure signature"}
			}
			for i, a := range spec.Params {
				if a != prev.spec.Params[i] {
					return nil, &wasmFuncError{"42P13", "cannot change procedure signature"}
				}
			}
		}
		p, err := compileProcedure(spec)
		if err != nil {
			return nil, err
		}
		next[spec.Name] = p
	} else {
		drop := tree.DropFunction
		name, err := procedureName(drop.Schema, drop.Name)
		if err != nil {
			return nil, err
		}
		p := next[name]
		matches := p != nil
		if matches && drop.HasArity {
			matches = len(p.spec.Params) == len(drop.Types)
			if matches {
				for i, typ := range drop.Types {
					if typ != p.spec.Params[i].Type {
						matches = false
						break
					}
				}
			}
		}
		if !matches {
			if drop.IfExists {
				return driver.RowsAffected(0), nil
			}
			return nil, missingProcedure(name)
		}
		delete(next, name)
	}
	if path != "" {
		doc := procedureFile{1, make(map[string]sqlfunc.FuncSpec, len(next))}
		for n, p := range next {
			doc.Procedures[n] = p.spec
		}
		data, err := json.Marshal(doc)
		if err != nil {
			return nil, err
		}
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
	catalog    *procedureCatalog
	generation uint64
	def        *procedure
	steps      []*stmt
	bound      []any
}

func (call *procedureCall) close() {
	for _, step := range call.steps {
		_ = step.Close()
	}
}

func (s *stmt) prepareCall(ctx context.Context) error {
	// Do not lock or resolve a filesystem path on a warmed CALL.
	if old := s.funcDDL.call; old != nil && old.generation == old.catalog.generation.Load() {
		return nil
	}
	call := s.tree.Call
	name, err := procedureName(call.Schema, call.Name)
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
	if old := s.funcDDL.call; old != nil && old.def == def {
		old.generation = generation
		return nil
	}
	plan := &procedureCall{def: def, catalog: r, generation: generation}
	for _, q := range def.sql {
		step, err := s.conn.prepareContext(ctx, q.sql)
		if err != nil {
			plan.close()
			return err
		}
		plan.steps = append(plan.steps, step)
		if err = step.preflightExec(step.NumInput()); err != nil {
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
	case "TEXT":
		if text, ok := v.(string); ok {
			return text, nil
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
			return x, nil
		case int64:
			return float64(x), nil
		case string:
			return strconv.ParseFloat(x, 64)
		}
	}
	return nil, &wasmFuncError{"42883", fmt.Sprintf("invalid %s procedure argument", typ)}
}

func (s *stmt) execCall(ctx context.Context, args []any) (driver.Result, error) {
	if err := s.prepareCall(ctx); err != nil {
		return nil, err
	}
	call := s.funcDDL.call
	var values [8]any
	for i, op := range s.tree.Call.Args {
		v, err := procedureInput(op, call.def.spec.Params[i].Type, args)
		if err != nil {
			return nil, err
		}
		values[i] = v
	}
	if block := call.def.block; block != nil {
		var inputs [8]sqlfunc.Value
		for i, v := range values[:len(s.tree.Call.Args)] {
			switch x := v.(type) {
			case int64:
				inputs[i] = sqlfunc.Int64Value(x)
			case float64:
				inputs[i] = sqlfunc.Float64Value(x)
			case bool:
				inputs[i] = sqlfunc.BoolValue(x)
			case string:
				inputs[i] = sqlfunc.TextStringValue(x)
			default:
				inputs[i] = sqlfunc.NullValue()
			}
		}
		sc := sqlFuncScratchPool.Get().(*sqlFuncScratch)
		defer sqlFuncScratchPool.Put(sc)
		err := block.EvalBlockArgs(ctx, inputs[:len(s.tree.Call.Args)], sc.eval)
		return driver.RowsAffected(0), err
	}
	c := s.conn
	if err := c.requireDirectWriteAllowed(); err != nil {
		return nil, err
	}
	var implicit driver.Tx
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
		if len(call.steps) == 1 {
			return driver.RowsAffected(0), call.execStep(ctx, 0, &values)
		}
		tx, err := c.BeginTx(ctx, driver.TxOptions{})
		if err != nil {
			return nil, err
		}
		implicit = tx
	} else if err := mark.savepoint(name); err != nil {
		return nil, err
	}
	var err error
	for j := range call.steps {
		err = call.execStep(ctx, j, &values)
		if err != nil {
			break
		}
	}
	if err == nil {
		err = ctx.Err()
	}
	if implicit != nil {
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
	bound := call.bound[:step.params]
	for i, n := range call.def.sql[index].order {
		bound[i] = values[n-1]
	}
	_, err := step.exec(ctx, bound)
	clear(bound)
	return err
}
