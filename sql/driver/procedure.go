package driver

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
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
	"github.com/thesyncim/vibekit/bytemap"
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

type procedureSnap struct {
	index      bytemap.Table[uint32]
	byName     bytemap.Table[uint64] // (start << 32) | count
	procs      []Procedure
	generation uint64
}

func formatProcedureSig(name string, n int, at func(int) (string, bool)) string {
	var b strings.Builder
	b.WriteString(name)
	b.WriteByte('(')
	wrote := false
	for i := range n {
		t, ok := at(i)
		if !ok {
			continue
		}
		if wrote {
			b.WriteByte(',')
		}
		b.WriteString(t)
		wrote = true
	}
	b.WriteByte(')')
	return b.String()
}

// procedureSignature returns the canonical overload key for a procedure's
// input and INOUT argument types. OUT-only parameters do not participate in
// procedure identity.
func procedureSignature(name string, params []sqlfunc.ParamSpec) string {
	return formatProcedureSig(name, len(params), func(i int) (string, bool) {
		return params[i].Type, params[i].Mode != "OUT"
	})
}

func procedureDropSignature(name string, types []string) string {
	return formatProcedureSig(name, len(types), func(i int) (string, bool) {
		return types[i], true
	})
}

func buildProcedureSnap(procs []Procedure, generation uint64) *procedureSnap {
	if len(procs) == 0 {
		return &procedureSnap{generation: generation}
	}
	slices.SortFunc(procs, func(a, b Procedure) int {
		if c := strings.Compare(a.spec.Name, b.spec.Name); c != 0 {
			return c
		}
		return strings.Compare(procedureSignature(a.spec.Name, a.spec.Params), procedureSignature(b.spec.Name, b.spec.Params))
	})
	snap := &procedureSnap{
		procs:      procs,
		generation: generation,
	}
	snap.index.Reserve(len(procs))
	snap.byName.Reserve(len(procs))
	for i := 0; i < len(procs); {
		name := procs[i].spec.Name
		start := i
		for i < len(procs) && procs[i].spec.Name == name {
			snap.index.PutString(procedureSignature(name, procs[i].spec.Params), uint32(i))
			i++
		}
		snap.byName.PutString(name, (uint64(start)<<32)|uint64(i-start))
	}
	return snap
}

func (s *procedureSnap) overloads(name string) []Procedure {
	if s == nil || s.byName.Len() == 0 {
		return nil
	}
	packed, ok := s.byName.GetString(name)
	if !ok {
		return nil
	}
	start := int(packed >> 32)
	count := int(uint32(packed))
	return s.procs[start : start+count]
}

type procedureCatalog struct {
	generation atomic.Uint64
	snap       atomic.Pointer[procedureSnap]
	mu         sync.Mutex
}

func (r *procedureCatalog) lookupByName(name string) ([]Procedure, uint64, bool) {
	if snap := r.snap.Load(); snap != nil {
		return snap.overloads(name), snap.generation, true
	}
	return nil, 0, false
}

func (r *procedureCatalog) lookup(name string) (*Procedure, uint64, bool) {
	overloads, gen, loaded := r.lookupByName(name)
	if !loaded {
		return nil, 0, false
	}
	if len(overloads) == 1 {
		return &overloads[0], gen, true
	}
	return nil, gen, true
}

// ImageProcedures holds validated definitions at the checkpoint boundary.
type ImageProcedures map[string]sqlfunc.FuncSpec

type procedureFile struct {
	Version    int
	Procedures ImageProcedures
	Overloads  []sqlfunc.FuncSpec `json:"overloads,omitempty"`
}

func (c *conn) procedureRegistry() (*procedureCatalog, string) {
	if c.memory != nil {
		return &c.memory.procedures, ""
	}
	return &c.db.procedures, filepath.Join(c.db.dataDir, "procedures.json")
}

// ProcedureName returns the canonical catalog key.
func ProcedureName(schema, name string) (string, error) {
	if schema != "" && !eqFoldASCII(schema, "public") {
		return "", &wasmFuncError{"3F000", "only public procedures are supported"}
	}
	return lowerASCIIOwned(name), nil
}

// CompileProcedure validates the body and resolves parameter ordinals.
func CompileProcedure(spec sqlfunc.FuncSpec) (*Procedure, error) {
	if spec.Name == "" || len(spec.Params) > ast.MaxProcedureParams || spec.ReturnType != "void" {
		return nil, errors.New("invalid procedure definition")
	}
	for i, x := range spec.Params {
		switch x.Type {
		case "INTEGER", "BIGINT", "TEXT", "REFCURSOR", "BOOLEAN", "DOUBLE", "REAL":
		default:
			return nil, &wasmFuncError{"0A000", "unsupported procedure input type " + x.Type}
		}
		for _, prev := range spec.Params[:i] {
			if x.Name != "" && eqFoldASCII(x.Name, prev.Name) {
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
			if q.sql != "" && q.into != (p.block.IntoTargets(i).Count > 0 || p.cursorID(i) != 0) {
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
	if r.snap.Load() != nil {
		return nil
	}
	var procs []Procedure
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
			procs = make([]Procedure, 0, len(doc.Procedures)+len(doc.Overloads))
			seen := make(map[string]struct{}, len(doc.Procedures)+len(doc.Overloads))
			add := func(spec sqlfunc.FuncSpec) error {
				p, e := CompileProcedure(spec)
				if e != nil {
					return e
				}
				sig := procedureSignature(p.spec.Name, p.spec.Params)
				if _, dup := seen[sig]; dup {
					return errors.New("duplicate procedure signature in catalog")
				}
				seen[sig] = struct{}{}
				procs = append(procs, *p)
				return nil
			}
			for name, spec := range doc.Procedures {
				if name != spec.Name {
					return errors.New("invalid procedure catalog key")
				}
				if err := add(spec); err != nil {
					return err
				}
			}
			for _, spec := range doc.Overloads {
				if err := add(spec); err != nil {
					return err
				}
			}
		}
	}
	r.snap.Store(buildProcedureSnap(procs, r.generation.Load()))
	return nil
}

func newImageProcedures(procs []Procedure) ImageProcedures {
	definitions := make(ImageProcedures, len(procs))
	for i := range procs {
		if _, exists := definitions[procs[i].spec.Name]; !exists {
			definitions[procs[i].spec.Name] = procs[i].spec
		}
	}
	return definitions
}

func marshalProcedures(procs []Procedure) ([]byte, error) {
	definitions := make(ImageProcedures, len(procs))
	var overloads []sqlfunc.FuncSpec
	for i := range procs {
		spec := procs[i].spec
		if _, exists := definitions[spec.Name]; !exists {
			definitions[spec.Name] = spec
		} else {
			overloads = append(overloads, spec)
		}
	}
	return json.Marshal(procedureFile{Version: 1, Procedures: definitions, Overloads: overloads})
}

func (cur *procedureSnap) findForDDL(tree *ast.Statement, name string) (int, *sqlfunc.FuncSpec, error) {
	if cur == nil {
		return -1, nil, nil
	}
	if tree.Kind == ast.KindCreateProcedure {
		var params []sqlfunc.ParamSpec
		for _, param := range tree.CreateFunction.Params {
			params = append(params, sqlfunc.ParamSpec{Name: param.Name, Type: param.Type, Mode: param.Mode})
		}
		if idx, ok := cur.index.GetString(procedureSignature(name, params)); ok {
			return int(idx), &cur.procs[idx].spec, nil
		}
		return -1, nil, nil
	}
	if tree.DropFunction.HasArity {
		if idx, ok := cur.index.GetString(procedureDropSignature(name, tree.DropFunction.Types)); ok {
			return int(idx), &cur.procs[idx].spec, nil
		}
		return -1, nil, nil
	}
	matches := cur.overloads(name)
	if len(matches) > 1 {
		return -1, nil, &wasmFuncError{"42725", "procedure name " + name + " is not unique"}
	}
	if len(matches) == 1 {
		packed, _ := cur.byName.GetString(name)
		idx := int(packed >> 32)
		return idx, &cur.procs[idx].spec, nil
	}
	return -1, nil, nil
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
	cur := r.snap.Load()
	oldIdx, old, err := cur.findForDDL(tree, name)
	if err != nil {
		return nil, err
	}
	compiled, changed, err := applyProcedureDDL(tree, name, old)
	if err != nil || !changed {
		return driver.RowsAffected(0), err
	}
	var next []Procedure
	if cur != nil {
		next = make([]Procedure, 0, len(cur.procs)+1)
		next = append(next, cur.procs...)
	}
	if compiled != nil {
		if oldIdx >= 0 {
			next[oldIdx] = *compiled
		} else {
			next = append(next, *compiled)
		}
	} else if oldIdx >= 0 {
		last := len(next) - 1
		next[oldIdx] = next[last]
		next[last] = Procedure{}
		next = next[:last]
	}
	if path != "" {
		data, err := marshalProcedures(next)
		if err != nil {
			return nil, err
		}
		c.db.advanceLayoutEpochLocked()
		if err = atomicWriteFile(path, data, c.db.directorySync); err != nil {
			r.snap.Store(nil)
			r.generation.Add(1)
			return nil, err
		}
	}
	nextGen := r.generation.Load() + 1
	r.snap.Store(buildProcedureSnap(next, nextGen))
	r.generation.Store(nextGen)
	return driver.RowsAffected(0), nil
}

func missingProcedure(name string) error {
	return &wasmFuncError{"42883", "procedure " + name + " does not exist"}
}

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

func resolveProcedureOverload(name string, overloads []Procedure, ops []ast.Operand, args []any) (*Procedure, bool, error) {
	idx, deferred, err := resolveProcedureOverloadIdx(name, len(overloads), func(i int) []sqlfunc.ParamSpec {
		return overloads[i].spec.Params
	}, ops, args)
	if err != nil || deferred {
		return nil, deferred, err
	}
	return &overloads[idx], false, nil
}

// ResolveProcedureSpecOverload picks the best-matching overload among specs
// sharing name. When bound args are nil and placeholders leave a tie, it
// returns (nil, true, nil) so callers can defer resolution until execution.
func ResolveProcedureSpecOverload(name string, specs []sqlfunc.FuncSpec, ops []ast.Operand, args []any) (*sqlfunc.FuncSpec, bool, error) {
	idx, deferred, err := resolveProcedureOverloadIdx(name, len(specs), func(i int) []sqlfunc.ParamSpec {
		return specs[i].Params
	}, ops, args)
	if err != nil || deferred {
		return nil, deferred, err
	}
	return &specs[idx], false, nil
}

func resolveProcedureOverloadIdx(name string, count int, paramsAt func(int) []sqlfunc.ParamSpec, ops []ast.Operand, args []any) (int, bool, error) {
	bestIdx := -1
	bestScore := -1
	tied := false
	anyDeferred := false
	for i := range count {
		params := paramsAt(i)
		if len(params) != len(ops) {
			continue
		}
		score := 0
		matched := true
		for j, op := range ops {
			if params[j].Mode == "OUT" {
				continue
			}
			sc, def := scoreProcedureArg(op, params[j].Type, args)
			if sc == 0 {
				matched = false
				break
			}
			if def {
				anyDeferred = true
			}
			score += sc
		}
		if !matched {
			continue
		}
		if score > bestScore {
			bestIdx = i
			bestScore = score
			tied = false
		} else if score == bestScore {
			tied = true
		}
	}
	if bestIdx < 0 {
		return -1, false, missingProcedure(name)
	}
	if tied {
		if args == nil && anyDeferred {
			return -1, true, nil
		}
		return -1, false, &wasmFuncError{"42725", "procedure " + name + " is not unique"}
	}
	return bestIdx, false, nil
}

func scoreProcedureFloat(typ string) int {
	switch typ {
	case "DOUBLE":
		return 3
	case "REAL":
		return 2
	}
	return 0
}

func unwrapProcedureArg(v any) any {
	switch x := v.(type) {
	case *query.Number:
		if x == nil {
			return nil
		}
		return string(*x)
	case query.Number:
		return string(x)
	case *string:
		if x == nil {
			return nil
		}
		return *x
	case *bool:
		if x == nil {
			return nil
		}
		return *x
	case *int64:
		if x == nil {
			return nil
		}
		return *x
	case *float64:
		if x == nil {
			return nil
		}
		return *x
	case *[]byte:
		if x == nil {
			return nil
		}
		return string(*x)
	case []byte:
		return string(x)
	}
	return v
}

func scoreProcedureArg(op ast.Operand, typ string, args []any) (int, bool) {
	var v any
	switch op.Kind {
	case ast.OperandNull:
		return 1, false
	case ast.OperandBool:
		if typ == "BOOLEAN" {
			return 3, false
		}
		return 0, false
	case ast.OperandString:
		if typ == "TEXT" || typ == "REFCURSOR" {
			return 3, false
		}
		return 0, false
	case ast.OperandNumber:
		if !strings.ContainsAny(op.Text, ".eE") {
			if n, err := strconv.ParseInt(op.Text, 10, 64); err == nil {
				return scoreProcedureInt(n, typ), false
			}
		}
		return scoreProcedureFloat(typ), false
	case ast.OperandParam:
		if args == nil {
			return 1, true
		}
		if uint(op.Ordinal) >= uint(len(args)) {
			return 0, false
		}
		v = args[op.Ordinal]
	default:
		return 0, false
	}
	if v = unwrapProcedureArg(v); v == nil {
		return 1, false
	}
	switch x := v.(type) {
	case bool:
		if typ == "BOOLEAN" {
			return 3, false
		}
	case string:
		if typ == "TEXT" || typ == "REFCURSOR" {
			return 3, false
		}
	case int:
		return scoreProcedureInt(int64(x), typ), false
	case int64:
		return scoreProcedureInt(x, typ), false
	case float64:
		return scoreProcedureFloat(typ), false
	}
	return 0, false
}

func scoreProcedureInt(n int64, typ string) int {
	inInt32 := n >= math.MinInt32 && n <= math.MaxInt32
	switch typ {
	case "INTEGER":
		if inInt32 {
			return 3
		}
	case "BIGINT":
		if inInt32 {
			return 2
		}
		return 3
	case "DOUBLE", "REAL":
		return 1
	}
	return 0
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
	if v = unwrapProcedureArg(v); v == nil {
		return nil, nil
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

func (p *Procedure) exportsCursor() bool {
	return slices.ContainsFunc(p.spec.Params, func(param sqlfunc.ParamSpec) bool {
		return param.Type == "REFCURSOR" && param.Mode != ""
	})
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

// ChangeProcedureOverloads applies one CREATE/DROP PROCEDURE statement to the
// existing overloads sharing a canonical procedure name. It returns the updated
// overload slice (empty when the last overload is dropped) and whether it changed.
func ChangeProcedureOverloads(tree *ast.Statement, existing []sqlfunc.FuncSpec) ([]sqlfunc.FuncSpec, bool, error) {
	name, err := procedureDDLName(tree)
	if err != nil {
		return nil, false, err
	}
	var old *sqlfunc.FuncSpec
	oldIdx := -1
	if tree.Kind == ast.KindCreateProcedure {
		var params []sqlfunc.ParamSpec
		for _, param := range tree.CreateFunction.Params {
			params = append(params, sqlfunc.ParamSpec{Name: param.Name, Type: param.Type, Mode: param.Mode})
		}
		sig := procedureSignature(name, params)
		for i := range existing {
			if procedureSignature(name, existing[i].Params) == sig {
				oldIdx = i
				old = &existing[i]
				break
			}
		}
	} else if tree.DropFunction.HasArity {
		sig := procedureDropSignature(name, tree.DropFunction.Types)
		for i := range existing {
			if procedureSignature(name, existing[i].Params) == sig {
				oldIdx = i
				old = &existing[i]
				break
			}
		}
	} else if len(existing) > 1 {
		return nil, false, &wasmFuncError{"42725", "procedure name " + name + " is not unique"}
	} else if len(existing) == 1 {
		oldIdx = 0
		old = &existing[0]
	}
	def, changed, err := applyProcedureDDL(tree, name, old)
	if err != nil || !changed {
		return existing, false, err
	}
	if def == nil {
		next := make([]sqlfunc.FuncSpec, 0, len(existing)-1)
		next = append(next, existing[:oldIdx]...)
		next = append(next, existing[oldIdx+1:]...)
		return next, true, nil
	}
	next := make([]sqlfunc.FuncSpec, len(existing), max(len(existing), oldIdx+1))
	copy(next, existing)
	if oldIdx >= 0 {
		next[oldIdx] = def.spec
	} else {
		next = append(next, def.spec)
	}
	return next, true, nil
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

// IsBlock reports whether control flow is determined by the PL/pgSQL VM.
func (p *Procedure) IsBlock() bool { return p.block != nil }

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

// Steps returns the number of ordered SQL mutations, zero for scalar blocks.
func (p *Procedure) Steps() int { return len(p.sql) }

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
