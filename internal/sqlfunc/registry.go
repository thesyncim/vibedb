package sqlfunc

import (
	"cmp"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibejson/x/byteview"
)

const snapshotFormatVersion = 1

type registrySnapshot struct {
	Version   int        `json:"version"`
	Functions []FuncSpec `json:"functions"`
}

type funcRange struct {
	start uint32
	end   uint32
}

type sqlfuncGroup struct {
	schema string
	name   string
	fns    []CompiledFunc // sorted by maxArgs
}

type sqlfuncRegistrySnap struct {
	byName bytemap.Table[funcRange]
	funcs  []CompiledFunc
	count  int
}

// Registry stores compiled SQL and PL/pgSQL stored functions indexed by
// (lowercase schema, lowercase name, arity), supports overload resolution,
// atomic JSON snapshot persistence, and wait-free RCU concurrent reads.
type Registry struct {
	mu        sync.Mutex
	index     bytemap.Table[uint32]
	groups    []sqlfuncGroup
	snap      atomic.Pointer[sqlfuncRegistrySnap]
	extLookup atomic.Pointer[ExtLookupFunc]
}

// NewRegistry creates an empty, concurrency-safe function Registry.
func NewRegistry() *Registry {
	return &Registry{}
}

// encodeFuncKey builds an injective byte key for (schema, name) into dst when
// it fits (zero allocations for normal identifiers). Schema is never empty, so
// leading byte 0 is a compact tag for the default "public" schema.
func encodeFuncKey(dst []byte, schema, name string) []byte {
	if schema == "public" {
		need := 1 + len(name)
		var out []byte
		if need <= len(dst) {
			out = dst[:need]
		} else {
			out = make([]byte, need)
		}
		out[0] = 0
		copy(out[1:], name)
		return out
	}
	sLen := len(schema)
	hdr := 1
	if sLen >= 0xFF {
		hdr = 5
	}
	need := hdr + sLen + len(name)
	var out []byte
	if need <= len(dst) {
		out = dst[:need]
	} else {
		out = make([]byte, need)
	}
	if sLen < 0xFF {
		out[0] = byte(sLen)
		copy(out[1:], schema)
		copy(out[1+sLen:], name)
	} else {
		out[0] = 0xFF
		binary.LittleEndian.PutUint32(out[1:5], uint32(sLen))
		copy(out[5:], schema)
		copy(out[5+sLen:], name)
	}
	return out
}

func (r *Registry) publishLocked() {
	total := 0
	for i := range r.groups {
		total += len(r.groups[i].fns)
	}
	if total == 0 {
		r.snap.Store(nil)
		return
	}
	funcs := make([]CompiledFunc, 0, total)
	snap := &sqlfuncRegistrySnap{
		funcs: funcs,
		count: total,
	}
	snap.byName.Reserve(len(r.groups))
	var keyBuf [128]byte
	for i := range r.groups {
		g := &r.groups[i]
		if len(g.fns) == 0 {
			continue
		}
		start := uint32(len(snap.funcs))
		snap.funcs = append(snap.funcs, g.fns...)
		end := uint32(len(snap.funcs))
		snap.byName.Put(encodeFuncKey(keyBuf[:], g.schema, g.name), funcRange{start: start, end: end})
	}
	r.snap.Store(snap)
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
	fn.attachRegistry(r)

	var keyBuf [128]byte
	key := encodeFuncKey(keyBuf[:], fn.spec.Schema, fn.spec.Name)

	r.mu.Lock()
	defer r.mu.Unlock()

	if gIdx, ok := r.index.Get(key); ok {
		g := &r.groups[gIdx]
		for i := range g.fns {
			if g.fns[i].maxArgs == fn.maxArgs {
				if !spec.OrReplace {
					return nil, fmt.Errorf("%w: %s(%d args)", ErrFunctionExists, fn.spec.QualifiedName(), fn.maxArgs)
				}
				g.fns[i] = *fn
				r.publishLocked()
				return fn, nil
			}
		}
		g.fns = append(g.fns, *fn)
		sortFuncsByArity(g.fns)
		r.publishLocked()
		return fn, nil
	}

	gIdx := uint32(len(r.groups))
	r.groups = append(r.groups, sqlfuncGroup{
		schema: fn.spec.Schema,
		name:   fn.spec.Name,
		fns:    []CompiledFunc{*fn},
	})
	r.index.Put(key, gIdx)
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

func (r *Registry) removeGroupLocked(key []byte, gIdx uint32) {
	lastIdx := uint32(len(r.groups) - 1)
	if gIdx != lastIdx {
		moved := r.groups[lastIdx]
		r.groups[gIdx] = moved
		var movedKeyBuf [128]byte
		r.index.Put(encodeFuncKey(movedKeyBuf[:], moved.schema, moved.name), gIdx)
	}
	r.groups[lastIdx] = sqlfuncGroup{}
	r.groups = r.groups[:lastIdx]
	r.index.Delete(key)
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
	var buf [128]byte
	key := lookupFuncKey(buf[:], name)
	if key == nil {
		return false
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	gIdx, ok := r.index.Get(key)
	if !ok {
		return false
	}
	if arity < 0 {
		r.removeGroupLocked(key, gIdx)
		r.publishLocked()
		return true
	}

	g := &r.groups[gIdx]
	found := false
	for i := range g.fns {
		if g.fns[i].maxArgs == arity {
			last := len(g.fns) - 1
			copy(g.fns[i:], g.fns[i+1:])
			g.fns[last] = CompiledFunc{}
			g.fns = g.fns[:last]
			found = true
			break
		}
	}
	if !found {
		return false
	}
	if len(g.fns) == 0 {
		r.removeGroupLocked(key, gIdx)
	}
	r.publishLocked()
	return true
}

// Lookup resolves a compiled function by name ("foo" or "public.foo") and
// argument arity. Exact arity matches take precedence; if none exists, the
// overload with default parameters covering arity (smallest maxArgs) is returned.
func (r *Registry) Lookup(name string, arity int) (*CompiledFunc, bool) {
	var buf [128]byte
	key := lookupFuncKey(buf[:], name)
	if key == nil {
		return nil, false
	}
	return r.lookupKey(key, arity)
}

func (r *Registry) lookupNormalized(schema, name string, arity int) (*CompiledFunc, bool) {
	if schema == "" {
		schema = "public"
	}
	var buf [128]byte
	return r.lookupKey(encodeFuncKey(buf[:], schema, name), arity)
}

func (r *Registry) lookupKey(key []byte, arity int) (*CompiledFunc, bool) {
	snap := r.snap.Load()
	if snap == nil {
		return nil, false
	}
	rng, ok := snap.byName.Get(key)
	if !ok {
		return nil, false
	}
	if rng.end-rng.start == 1 {
		fn := &snap.funcs[rng.start]
		if arity >= fn.minArgs && arity <= fn.maxArgs {
			return fn, true
		}
		return nil, false
	}
	var defMatch *CompiledFunc
	for i := rng.start; i < rng.end; i++ {
		cand := &snap.funcs[i]
		if cand.maxArgs == arity {
			return cand, true
		}
		if defMatch == nil && arity >= cand.minArgs && arity <= cand.maxArgs {
			defMatch = cand
		}
	}
	if defMatch != nil {
		return defMatch, true
	}
	return nil, false
}

// EvalInto looks up (name, len(args)) and executes it using scratch at
// 0 B/op, 0 allocs/op on warm calls for ordinary ASCII identifiers.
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
	if snap == nil || len(snap.funcs) == 0 {
		return []FuncSpec{}
	}
	specs := make([]FuncSpec, 0, len(snap.funcs))
	for i := range snap.funcs {
		specs = append(specs, snap.funcs[i].Spec())
	}

	slices.SortFunc(specs, func(a, b FuncSpec) int {
		if c := cmp.Compare(a.Schema, b.Schema); c != 0 {
			return c
		}
		if c := cmp.Compare(a.Name, b.Name); c != 0 {
			return c
		}
		return cmp.Compare(len(a.Params), len(b.Params))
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

	var newIndex bytemap.Table[uint32]
	newIndex.Reserve(len(snap.Functions))
	newGroups := make([]sqlfuncGroup, 0, len(snap.Functions))
	var keyBuf [128]byte

	for i, spec := range snap.Functions {
		fn, err := Compile(spec)
		if err != nil {
			return fmt.Errorf("sqlfunc: compile snapshot entry %d (%s): %w", i, spec.Name, err)
		}
		fn.attachRegistry(r)
		key := encodeFuncKey(keyBuf[:], fn.spec.Schema, fn.spec.Name)
		if gIdx, ok := newIndex.Get(key); ok {
			g := &newGroups[gIdx]
			for i := range g.fns {
				if g.fns[i].maxArgs == fn.maxArgs {
					return fmt.Errorf("%w: duplicate overload %s(%d args) in snapshot", ErrFunctionExists, fn.spec.QualifiedName(), fn.maxArgs)
				}
			}
			g.fns = append(g.fns, *fn)
		} else {
			gIdx := uint32(len(newGroups))
			newGroups = append(newGroups, sqlfuncGroup{
				schema: fn.spec.Schema,
				name:   fn.spec.Name,
				fns:    []CompiledFunc{*fn},
			})
			newIndex.Put(key, gIdx)
		}
	}
	for i := range newGroups {
		g := &newGroups[i]
		if len(g.fns) > 1 {
			sortFuncsByArity(g.fns)
		}
	}

	r.mu.Lock()
	r.index = newIndex
	r.groups = newGroups
	r.publishLocked()
	r.mu.Unlock()
	return nil
}

func sortFuncsByArity(fns []CompiledFunc) {
	slices.SortFunc(fns, func(a, b CompiledFunc) int {
		return cmp.Compare(a.maxArgs, b.maxArgs)
	})
}

func (fn *CompiledFunc) attachRegistry(r *Registry) {
	fn.reg = r
	for i := range fn.defaults {
		if fn.defaults[i].spec.Name != "" {
			fn.defaults[i].reg = r
		}
	}
}

// lookupFuncKey borrows the folded text only until encodeFuncKey copies
// the two unquoted components to dst.
func lookupFuncKey(dst []byte, raw string) []byte {
	raw = strings.TrimSpace(raw)
	var folded [128]byte
	for i := 0; i < len(raw); i++ {
		if c := raw[i]; c >= 'A' && c <= 'Z' || c >= 0x80 {
			raw = byteview.String(appendLowerUTF8(folded[:0], byteview.Bytes(raw)))
			break
		}
	}
	schema, name, qualified := strings.Cut(raw, ".")
	if qualified {
		schema = unquoteIdent(strings.TrimSpace(schema))
		name = strings.TrimSpace(name)
	} else {
		schema, name = "", raw
	}
	if schema == "" {
		schema = "public"
	}
	if name = unquoteIdent(name); name == "" {
		return nil
	}
	return encodeFuncKey(dst, schema, name)
}
