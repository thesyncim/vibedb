package sqlfunc

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
)

const snapshotFormatVersion = 1

type overloadKey struct {
	schema string
	name   string
	arity  int
}

type nameKey struct {
	schema string
	name   string
}

type registrySnapshot struct {
	Version   int        `json:"version"`
	Functions []FuncSpec `json:"functions"`
}

type sqlfuncRegistrySnap struct {
	exact  map[overloadKey]*CompiledFunc
	byName map[nameKey][]*CompiledFunc
	count  int
}

// Registry stores compiled SQL and PL/pgSQL stored functions indexed by
// (lowercase schema, lowercase name, arity), supports overload resolution,
// atomic JSON snapshot persistence, and wait-free RCU concurrent reads.
type Registry struct {
	mu        sync.Mutex
	exact     map[overloadKey]*CompiledFunc
	byName    map[nameKey][]*CompiledFunc
	snap      atomic.Pointer[sqlfuncRegistrySnap]
	extLookup atomic.Pointer[ExtLookupFunc]
}

// NewRegistry creates an empty, concurrency-safe function Registry.
func NewRegistry() *Registry {
	return &Registry{
		exact:  make(map[overloadKey]*CompiledFunc),
		byName: make(map[nameKey][]*CompiledFunc),
	}
}

func (r *Registry) publishLocked() {
	if len(r.exact) == 0 {
		r.snap.Store(nil)
		return
	}
	exact := make(map[overloadKey]*CompiledFunc, len(r.exact))
	for k, v := range r.exact {
		exact[k] = v
	}
	byName := make(map[nameKey][]*CompiledFunc, len(r.byName))
	for k, list := range r.byName {
		cp := make([]*CompiledFunc, len(list))
		copy(cp, list)
		byName[k] = cp[:len(cp):len(cp)]
	}
	r.snap.Store(&sqlfuncRegistrySnap{
		exact:  exact,
		byName: byName,
		count:  len(exact),
	})
}

// SetExtLookup registers (or clears, if fn == nil) an external scalar function
// callback hook invoked when a compiled function calls a function not found in
// built-ins or the Registry.
func (r *Registry) SetExtLookup(fn ExtLookupFunc) {
	if fn == nil {
		r.extLookup.Store(nil)
		return
	}
	f := fn
	r.extLookup.Store(&f)
}

func (r *Registry) getExtLookup() ExtLookupFunc {
	p := r.extLookup.Load()
	if p == nil {
		return nil
	}
	return *p
}

// Register validates, compiles, and inserts spec into r.
// If an overload with the same (schema, name, arity) already exists and
// spec.OrReplace is false, Register returns ErrFunctionExists.
func (r *Registry) Register(spec FuncSpec) (*CompiledFunc, error) {
	fn, err := Compile(spec)
	if err != nil {
		return nil, err
	}
	attachRegistry(fn, r)

	key := overloadKey{
		schema: fn.spec.Schema,
		name:   fn.spec.Name,
		arity:  fn.maxArgs,
	}
	nk := nameKey{schema: fn.spec.Schema, name: fn.spec.Name}

	r.mu.Lock()
	defer r.mu.Unlock()

	if _, exists := r.exact[key]; exists && !spec.OrReplace {
		return nil, fmt.Errorf("%w: %s(%d args)", ErrFunctionExists, fn.spec.QualifiedName(), key.arity)
	}
	r.exact[key] = fn
	r.upsertByNameLocked(nk, fn)
	r.publishLocked()
	return fn, nil
}

// RegisterDDL parses a PostgreSQL CREATE [OR REPLACE] FUNCTION DDL statement
// and registers the compiled function in r.
func (r *Registry) RegisterDDL(ddl string) (*CompiledFunc, error) {
	spec, err := ParseCreateFunction(ddl)
	if err != nil {
		return nil, err
	}
	return r.Register(spec)
}

func (r *Registry) upsertByNameLocked(nk nameKey, fn *CompiledFunc) {
	list := r.byName[nk]
	replaced := false
	for i, existing := range list {
		if existing.maxArgs == fn.maxArgs {
			list[i] = fn
			replaced = true
			break
		}
	}
	if !replaced {
		list = append(list, fn)
		sort.Slice(list, func(i, j int) bool {
			return list[i].maxArgs < list[j].maxArgs
		})
	}
	r.byName[nk] = list
}

// Drop removes a registered function overload matching (name, arity).
// name may be unqualified ("foo", defaulting to schema "public") or
// schema-qualified ("public.foo"). If arity < 0, all overloads of that name
// in the schema are dropped. Returns ErrFunctionNotFound if none matched.
func (r *Registry) Drop(name string, arity int) error {
	if !r.DropIfExists(name, arity) {
		return fmt.Errorf("%w: %s(%d args)", ErrFunctionNotFound, name, arity)
	}
	return nil
}

// DropIfExists removes a registered function overload (or all overloads when
// arity < 0) and reports whether any function was removed.
func (r *Registry) DropIfExists(name string, arity int) bool {
	schema, fnName := splitNormalizeName(name)
	if fnName == "" {
		return false
	}
	nk := nameKey{schema: schema, name: fnName}

	r.mu.Lock()
	defer r.mu.Unlock()

	if arity < 0 {
		list := r.byName[nk]
		if len(list) == 0 {
			return false
		}
		for _, fn := range list {
			delete(r.exact, overloadKey{schema: schema, name: fnName, arity: fn.maxArgs})
		}
		delete(r.byName, nk)
		r.publishLocked()
		return true
	}

	key := overloadKey{schema: schema, name: fnName, arity: arity}
	if _, ok := r.exact[key]; !ok {
		return false
	}
	delete(r.exact, key)

	list := r.byName[nk]
	for i, fn := range list {
		if fn.maxArgs == arity {
			list = append(list[:i], list[i+1:]...)
			break
		}
	}
	if len(list) == 0 {
		delete(r.byName, nk)
	} else {
		r.byName[nk] = list
	}
	r.publishLocked()
	return true
}

// Lookup resolves a compiled function by name ("foo" or "public.foo") and
// argument arity. Exact arity matches take precedence; if none exists, the
// overload with default parameters covering arity (smallest maxArgs) is returned.
func (r *Registry) Lookup(name string, arity int) (*CompiledFunc, bool) {
	schema, fnName := splitNormalizeName(name)
	if fnName == "" {
		return nil, false
	}
	return r.lookupNormalized(schema, fnName, arity)
}

func (r *Registry) lookupNormalized(schema, name string, arity int) (*CompiledFunc, bool) {
	if schema == "" {
		schema = "public"
	}
	snap := r.snap.Load()
	if snap == nil {
		return nil, false
	}
	if fn, ok := snap.exact[overloadKey{schema: schema, name: name, arity: arity}]; ok {
		return fn, true
	}
	list := snap.byName[nameKey{schema: schema, name: name}]
	for _, cand := range list {
		if arity >= cand.minArgs && arity <= cand.maxArgs {
			return cand, true
		}
	}
	return nil, false
}

// EvalInto looks up (name, len(args)) and executes it using scratch at
// 0 B/op, 0 allocs/op on warm calls when name is already lowercase.
func (r *Registry) EvalInto(name string, args []Value, scratch *EvalScratch) (Value, error) {
	fn, ok := r.Lookup(name, len(args))
	if !ok {
		return NullValue(), fmt.Errorf("%w: %s(%d args)", ErrFunctionNotFound, name, len(args))
	}
	return fn.EvalInto(args, scratch)
}

// List returns a deterministic sorted slice of all registered FuncSpecs,
// suitable for backing pg_catalog.pg_proc queries or catalog inspection.
func (r *Registry) List() []FuncSpec {
	snap := r.snap.Load()
	if snap == nil || len(snap.exact) == 0 {
		return []FuncSpec{}
	}
	specs := make([]FuncSpec, 0, len(snap.exact))
	for _, fn := range snap.exact {
		specs = append(specs, fn.Spec())
	}

	sort.Slice(specs, func(i, j int) bool {
		if specs[i].Schema != specs[j].Schema {
			return specs[i].Schema < specs[j].Schema
		}
		if specs[i].Name != specs[j].Name {
			return specs[i].Name < specs[j].Name
		}
		return len(specs[i].Params) < len(specs[j].Params)
	})
	return specs
}

// Count returns the total number of registered function overloads without locking.
func (r *Registry) Count() int {
	snap := r.snap.Load()
	if snap == nil {
		return 0
	}
	return snap.count
}

// Save atomically persists all registered function specs as a JSON snapshot
// using write -> fsync -> atomic rename -> parent directory sync.
func (r *Registry) Save(path string) error {
	snap := registrySnapshot{
		Version:   snapshotFormatVersion,
		Functions: r.List(),
	}
	data, err := json.MarshalIndent(snap, "", "  ")
	if err != nil {
		return fmt.Errorf("sqlfunc: marshal snapshot: %w", err)
	}
	data = append(data, '\n')

	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("sqlfunc: create snapshot dir: %w", err)
	}

	tmp, err := os.CreateTemp(dir, ".sqlfunc-snapshot-*.tmp")
	if err != nil {
		return fmt.Errorf("sqlfunc: create temp snapshot: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("sqlfunc: write snapshot: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("sqlfunc: fsync snapshot: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("sqlfunc: close snapshot: %w", err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("sqlfunc: rename snapshot: %w", err)
	}
	cleanup = false

	// Best-effort parent directory fsync for rename durability.
	if df, err := os.Open(dir); err == nil {
		_ = df.Sync()
		_ = df.Close()
	}
	return nil
}

// Load reads a JSON snapshot produced by Save, validates and compiles every
// function before atomically replacing the live registry contents. If loading
// or compilation fails, the existing registry remains completely unmodified.
func (r *Registry) Load(path string) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("sqlfunc: read snapshot: %w", err)
	}
	var snap registrySnapshot
	if err := json.Unmarshal(raw, &snap); err != nil {
		return fmt.Errorf("sqlfunc: decode snapshot: %w", err)
	}
	if snap.Version != snapshotFormatVersion {
		return fmt.Errorf("%w: unsupported snapshot version %d", ErrInvalidSpec, snap.Version)
	}

	newExact := make(map[overloadKey]*CompiledFunc, len(snap.Functions))
	newByName := make(map[nameKey][]*CompiledFunc, len(snap.Functions))

	for i, spec := range snap.Functions {
		fn, err := Compile(spec)
		if err != nil {
			return fmt.Errorf("sqlfunc: compile snapshot entry %d (%s): %w", i, spec.Name, err)
		}
		attachRegistry(fn, r)
		key := overloadKey{
			schema: fn.spec.Schema,
			name:   fn.spec.Name,
			arity:  fn.maxArgs,
		}
		if _, dup := newExact[key]; dup {
			return fmt.Errorf("%w: duplicate overload %s(%d args) in snapshot", ErrFunctionExists, fn.spec.QualifiedName(), key.arity)
		}
		newExact[key] = fn
		nk := nameKey{schema: fn.spec.Schema, name: fn.spec.Name}
		newByName[nk] = append(newByName[nk], fn)
	}
	for nk, list := range newByName {
		sort.Slice(list, func(i, j int) bool {
			return list[i].maxArgs < list[j].maxArgs
		})
		newByName[nk] = list
	}

	r.mu.Lock()
	r.exact = newExact
	r.byName = newByName
	r.publishLocked()
	r.mu.Unlock()
	return nil
}

func attachRegistry(fn *CompiledFunc, r *Registry) {
	fn.reg = r
	for _, def := range fn.defaults {
		if def != nil {
			def.reg = r
		}
	}
}

// splitNormalizeName splits "foo" or "public.foo" into lowercase (schema, name).
// Fast path executes with 0 allocations when raw is already lowercase and
// contains no quotes or surrounding whitespace.
func splitNormalizeName(raw string) (schema, name string) {
	needsNorm := false
	dot := -1
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if c == '.' && dot < 0 {
			dot = i
			continue
		}
		if (c >= 'A' && c <= 'Z') || c == '"' || c == ' ' || c == '\t' || c == '\n' || c == '\r' {
			needsNorm = true
			break
		}
	}
	if !needsNorm {
		if dot < 0 {
			return "public", raw
		}
		s := raw[:dot]
		n := raw[dot+1:]
		if s == "" {
			s = "public"
		}
		return s, n
	}

	s := strings.TrimSpace(raw)
	if d := strings.IndexByte(s, '.'); d >= 0 {
		schema = strings.ToLower(unquoteIdent(strings.TrimSpace(s[:d])))
		name = strings.ToLower(unquoteIdent(strings.TrimSpace(s[d+1:])))
		if schema == "" {
			schema = "public"
		}
		return schema, name
	}
	return "public", strings.ToLower(unquoteIdent(s))
}
