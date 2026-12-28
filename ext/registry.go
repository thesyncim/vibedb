package ext

import (
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/textscan"
)

type registrySnap struct {
	index bytemap.Table[uint32]
	exts  []Extension
}

// Registry holds compile-time registered Extension descriptors.
// Most callers use [Registry.MustRegister] on [DefaultRegistry], following
// Go's database/sql and Caddy module registration model.
// Reads are wait-free via an immutable RCU snapshot published on Register.
type Registry struct {
	mu   sync.Mutex
	snap atomic.Pointer[registrySnap]
}

// NewRegistry returns an empty isolated Registry.
func NewRegistry() *Registry {
	r := &Registry{}
	r.snap.Store(&registrySnap{})
	return r
}

var (
	defaultRegistry = NewRegistry()
	builtinsOnce    sync.Once
)

// MustRegister adds ext to r and panics on invalid or duplicate registrations.
func (r *Registry) MustRegister(ext *Extension) {
	if err := r.Register(ext); err != nil {
		panic("ext.Register: " + err.Error())
	}
}

func ensureBuiltinsRegistered() {
	builtinsOnce.Do(func() {
		registerCitext()
		registerCompatExtensions()
		registerDaterange()
		registerFuzzystrmatch()
		registerPgTrgm()
		registerPgcrypto()
		registerStatStatements()
		registerToChar()
		registerUnaccent()
		registerUUIDOSSP()
		registerVector()
	})
}

// DefaultRegistry returns the process-wide compile-time extension registry,
// lazily registering built-in extensions on first access.
func DefaultRegistry() *Registry {
	ensureBuiltinsRegistered()
	return defaultRegistry
}

// Register adds ext to r. Extension names, required names, and function names
// are normalized to lowercase ASCII.
func (r *Registry) Register(ext *Extension) error {
	if r == nil {
		return fmt.Errorf("nil extension registry")
	}
	if ext == nil {
		return fmt.Errorf("nil extension descriptor")
	}
	name := normalizeName(ext.Name)
	if name == "" {
		return fmt.Errorf("%w: empty name", ErrInvalidExtensionName)
	}
	version := strings.TrimSpace(ext.Version)
	if version == "" {
		version = "1.0"
	}
	schema := normalizeName(ext.Schema)
	if schema == "" {
		schema = "public"
	}

	cp := *ext
	cp.Name = name
	cp.Version = version
	cp.Schema = schema
	if len(ext.Requires) > 0 {
		cp.Requires = make([]string, len(ext.Requires))
		for i, req := range ext.Requires {
			n := normalizeName(req)
			if n == "" {
				return fmt.Errorf("%w: empty required extension name in %q", ErrInvalidExtensionName, name)
			}
			cp.Requires[i] = n
		}
	}
	if len(ext.ScalarFuncs) > 0 {
		cp.ScalarFuncs = make([]ScalarFuncDef, len(ext.ScalarFuncs))
		for i, fn := range ext.ScalarFuncs {
			fn.Name = normalizeName(fn.Name)
			if fn.Name == "" || fn.Func == nil {
				return fmt.Errorf("invalid scalar function definition in extension %q", name)
			}
			cp.ScalarFuncs[i] = fn
		}
	}
	if len(ext.BatchFuncs) > 0 {
		cp.BatchFuncs = make([]BatchFuncDef, len(ext.BatchFuncs))
		for i, fn := range ext.BatchFuncs {
			fn.Name = normalizeName(fn.Name)
			if fn.Name == "" || fn.Func == nil {
				return fmt.Errorf("invalid batch function definition in extension %q", name)
			}
			cp.BatchFuncs[i] = fn
		}
	}
	if len(ext.TableFuncs) > 0 {
		cp.TableFuncs = make([]TableFuncDef, len(ext.TableFuncs))
		for i, fn := range ext.TableFuncs {
			fn.Name = normalizeName(fn.Name)
			if fn.Name == "" || fn.Func == nil {
				return fmt.Errorf("invalid table function definition in extension %q", name)
			}
			cp.TableFuncs[i] = fn
		}
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	cur := r.loadSnap()
	if cur != nil && cur.index.HasString(name) {
		return fmt.Errorf("duplicate extension %q", name)
	}
	n := 0
	if cur != nil {
		n = len(cur.exts)
	}
	next := &registrySnap{
		exts: make([]Extension, n+1),
	}
	next.index.Reserve(n + 1)
	if cur != nil {
		copy(next.exts, cur.exts)
		for i := range cur.exts {
			next.index.PutString(cur.exts[i].Name, uint32(i))
		}
	}
	next.exts[n] = cp
	next.index.PutString(name, uint32(n))
	r.snap.Store(next)
	return nil
}

func (r *Registry) loadSnap() *registrySnap {
	return r.snap.Load()
}

func (r *Registry) lookupIndex(name string) (*registrySnap, uint32, bool) {
	if r == nil || len(name) == 0 {
		return nil, 0, false
	}
	snap := r.loadSnap()
	if snap == nil || len(snap.exts) == 0 {
		return nil, 0, false
	}
	idx, ok := lookupName(&snap.index, name)
	if !ok {
		return nil, 0, false
	}
	return snap, idx, true
}

// Get looks up a registered extension by name (case-insensitive) without locks.
func (r *Registry) Get(name string) (*Extension, bool) {
	if snap, idx, ok := r.lookupIndex(name); ok {
		return &snap.exts[idx], true
	}
	return nil, false
}

// List returns all registered extensions sorted deterministically by Name.
func (r *Registry) List() []*Extension {
	if r == nil {
		return nil
	}
	snap := r.loadSnap()
	if snap == nil || len(snap.exts) == 0 {
		return nil
	}
	out := make([]*Extension, len(snap.exts))
	for i := range snap.exts {
		out[i] = &snap.exts[i]
	}
	slices.SortFunc(out, func(a, b *Extension) int {
		return strings.Compare(a.Name, b.Name)
	})
	return out
}

// Clone returns a shallow copy of r containing all registered extensions.
// Useful in tests that add custom extensions on top of built-ins without
// mutating DefaultRegistry.
func (r *Registry) Clone() *Registry {
	clone := NewRegistry()
	if r == nil {
		return clone
	}
	cur := r.loadSnap()
	if cur == nil || len(cur.exts) == 0 {
		return clone
	}
	cp := &registrySnap{
		exts: make([]Extension, len(cur.exts)),
	}
	copy(cp.exts, cur.exts)
	cp.index.Reserve(len(cur.exts))
	for i := range cur.exts {
		cp.index.PutString(cur.exts[i].Name, uint32(i))
	}
	clone.snap.Store(cp)
	return clone
}

// normalizeName folds an ASCII extension/function name to lowercase and trims
// surrounding whitespace. Cold path (DDL / registration).
func normalizeName(s string) string {
	return strings.ToLower(strings.TrimSpace(s))
}

// lookupName folds only when necessary. The local buffer covers normal SQL
// identifiers, and the index never retains the lookup bytes.
func lookupName[V any](idx *bytemap.Table[V], name string) (V, bool) {
	if idx.Len() == 0 || name == "" {
		var zero V
		return zero, false
	}
	for i := range len(name) {
		if name[i] >= 'A' && name[i] <= 'Z' {
			var buf [128]byte
			key := append(buf[:0], name[:i]...)
			for ; i < len(name); i++ {
				key = append(key, textscan.Lower(name[i]))
			}
			return idx.Get(key)
		}
	}
	return idx.GetString(name)
}
