package driver

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	ast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibeexpr/sqlfunc"
	"github.com/thesyncim/vibekit/bytemap"
)

// Definitions are immutable. Each prepared CALL owns its connection-bound
// plans, so a replacement never mutates a running invocation.
type procedureStep struct {
	sql   string
	order []int
	into  bool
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

func procedureDDLSignature(tree *ast.Statement, name string) (string, bool) {
	if tree.Kind == ast.KindCreateProcedure {
		var params []sqlfunc.ParamSpec
		for _, param := range tree.CreateFunction.Params {
			params = append(params, sqlfunc.ParamSpec{Name: param.Name, Type: param.Type, Mode: param.Mode})
		}
		return procedureSignature(name, params), true
	}
	if tree.DropFunction.HasArity {
		return procedureDropSignature(name, tree.DropFunction.Types), true
	}
	return "", false
}

func procedureNotUnique(name string) error {
	return &wasmFuncError{"42725", "procedure name " + name + " is not unique"}
}

func (cur *procedureSnap) findForDDL(tree *ast.Statement, name string) (int, *sqlfunc.FuncSpec, error) {
	if cur == nil {
		return -1, nil, nil
	}
	if sig, ok := procedureDDLSignature(tree, name); ok {
		if idx, found := cur.index.GetString(sig); found {
			return int(idx), &cur.procs[idx].spec, nil
		}
		return -1, nil, nil
	}
	matches := cur.overloads(name)
	if len(matches) > 1 {
		return -1, nil, procedureNotUnique(name)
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

func findOverloadForDDL(tree *ast.Statement, name string, existing []sqlfunc.FuncSpec) (int, *sqlfunc.FuncSpec, error) {
	if sig, ok := procedureDDLSignature(tree, name); ok {
		for i := range existing {
			if procedureSignature(name, existing[i].Params) == sig {
				return i, &existing[i], nil
			}
		}
		return -1, nil, nil
	}
	if len(existing) > 1 {
		return -1, nil, procedureNotUnique(name)
	}
	if len(existing) == 1 {
		return 0, &existing[0], nil
	}
	return -1, nil, nil
}

// ChangeProcedureOverloads applies one CREATE/DROP PROCEDURE statement to the
// existing overloads sharing a canonical procedure name. It returns the updated
// overload slice (empty when the last overload is dropped) and whether it changed.
func ChangeProcedureOverloads(tree *ast.Statement, existing []sqlfunc.FuncSpec) ([]sqlfunc.FuncSpec, bool, error) {
	name, err := procedureDDLName(tree)
	if err != nil {
		return nil, false, err
	}
	oldIdx, old, err := findOverloadForDDL(tree, name, existing)
	if err != nil {
		return nil, false, err
	}
	def, changed, err := applyProcedureDDL(tree, name, old)
	if err != nil || !changed {
		return existing, false, err
	}
	if def == nil {
		return slices.Delete(slices.Clone(existing), oldIdx, oldIdx+1), true, nil
	}
	next := slices.Clone(existing)
	if oldIdx >= 0 {
		next[oldIdx] = def.spec
		return next, true, nil
	}
	return append(next, def.spec), true, nil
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
