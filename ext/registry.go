package ext

import (
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

type registrySnap struct {
	index bytemap.Table[uint32]
	exts  []*Extension
}

// Registry holds compile-time registered Extension descriptors.
// Most callers use the package-level Register and DefaultRegistry, following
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

func mustRegisterBuiltin(ext *Extension) {
	if err := defaultRegistry.Register(ext); err != nil {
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

// Register adds ext to the global compile-time registry.
// It panics on invalid or duplicate registrations, matching database/sql.Register.
func Register(ext *Extension) {
	ensureBuiltinsRegistered()
	mustRegisterBuiltin(ext)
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
		exts: make([]*Extension, n+1),
	}
	next.index.Reserve(n + 1)
	if cur != nil {
		copy(next.exts, cur.exts)
		for i, e := range cur.exts {
			next.index.PutString(e.Name, uint32(i))
		}
	}
	next.exts[n] = &cp
	next.index.PutString(name, uint32(n))
	r.snap.Store(next)
	return nil
}

func (r *Registry) loadSnap() *registrySnap {
	return r.snap.Load()
}

// Get looks up a registered extension by name (case-insensitive) without locks.
func (r *Registry) Get(name string) (*Extension, bool) {
	if r == nil || len(name) == 0 {
		return nil, false
	}
	snap := r.loadSnap()
	if snap == nil || len(snap.exts) == 0 {
		return nil, false
	}
	if isLowerASCII(name) {
		if idx, ok := snap.index.GetString(name); ok {
			return snap.exts[idx], true
		}
		return nil, false
	}
	if len(name) <= 64 {
		var buf [64]byte
		for i := 0; i < len(name); i++ {
			c := name[i]
			if c >= 'A' && c <= 'Z' {
				c += 'a' - 'A'
			}
			buf[i] = c
		}
		if idx, ok := snap.index.Get(buf[:len(name)]); ok {
			return snap.exts[idx], true
		}
		return nil, false
	}
	if idx, ok := snap.index.GetString(strings.ToLower(name)); ok {
		return snap.exts[idx], true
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
	copy(out, snap.exts)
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
		exts: make([]*Extension, len(cur.exts)),
	}
	copy(cp.exts, cur.exts)
	cp.index.Reserve(len(cur.exts))
	for i, e := range cur.exts {
		cp.index.PutString(e.Name, uint32(i))
	}
	clone.snap.Store(cp)
	return clone
}

// normalizeName folds an ASCII extension/function name to lowercase and trims
// surrounding whitespace. Cold path (DDL / registration).
func normalizeName(s string) string {
	return strings.ToLower(strings.TrimSpace(s))
}

// isLowerASCII reports whether s is non-empty and contains no uppercase ASCII
// bytes. Used on zero-alloc hot lookups to avoid copying into a fold buffer.
func isLowerASCII(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			return false
		}
	}
	return true
}

// lookupNormalizedMap performs a zero-allocation case-insensitive lookup in m
// whose keys are lowercase ASCII strings.
func lookupNormalizedMap[V any](m map[string]V, name string) (V, bool) {
	var zero V
	if len(m) == 0 || len(name) == 0 {
		return zero, false
	}
	if isLowerASCII(name) {
		v, ok := m[name]
		return v, ok
	}
	if len(name) <= 64 {
		var buf [64]byte
		for i := 0; i < len(name); i++ {
			c := name[i]
			if c >= 'A' && c <= 'Z' {
				c += 'a' - 'A'
			}
			buf[i] = c
		}
		v, ok := m[string(buf[:len(name)])]
		return v, ok
	}
	v, ok := m[strings.ToLower(name)]
	return v, ok
}
