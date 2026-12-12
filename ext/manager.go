package ext

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/statstatements"
)

const snapshotFormatVersion = 1

type managerSnapshot struct {
	installed   map[string]InstalledExtension
	scalarFuncs map[string]*ScalarFuncDef
	batchFuncs  map[string]*BatchFuncDef
	tableFuncs  map[string]*TableFuncDef
	generation  uint64
}

var emptyManagerSnapshot = &managerSnapshot{}

// Manager maintains per-database / per-cluster enabled extensions and publishes
// immutable copy-on-write lookup tables so hot-path LookupScalar, LookupBatch,
// LookupTable, IsEnabled, and EvalScalar run lock-free with 0 B/op, 0 allocs/op.
type Manager struct {
	registry *Registry
	mu       sync.Mutex // serializes DDL mutations (Create/Drop/Restore)
	snap     atomic.Pointer[managerSnapshot]

	// statRegistry optionally binds a per-database / per-cluster
	// statstatements.Registry for the pg_stat_statements extension.
	statRegistry atomic.Pointer[statstatements.Registry]
}

// NewManager creates a Manager backed by the global DefaultRegistry.
func NewManager() *Manager {
	return NewManagerFromRegistry(DefaultRegistry())
}

// NewManagerFromRegistry creates a Manager backed by reg.
func NewManagerFromRegistry(reg *Registry) *Manager {
	if reg == nil {
		reg = DefaultRegistry()
	}
	m := &Manager{registry: reg}
	m.snap.Store(emptyManagerSnapshot)
	return m
}

// Registry returns the backing compile-time extension registry.
func (m *Manager) Registry() *Registry {
	if m == nil {
		return DefaultRegistry()
	}
	return m.registry
}

// Generation returns a monotonically increasing version incremented on every
// extension install, drop, or restore. Lock-free and 0 allocs/op.
func (m *Manager) Generation() uint64 {
	if m == nil {
		return 0
	}
	return m.snap.Load().generation
}

// SetStatStatementsRegistry binds reg to this Manager so pg_stat_statements
// queries and pg_stat_statements_reset() operate on reg.
func (m *Manager) SetStatStatementsRegistry(reg *statstatements.Registry) {
	if m == nil {
		return
	}
	m.statRegistry.Store(reg)
}

// StatStatementsRegistry returns the bound statstatements.Registry, or nil if
// none was attached.
func (m *Manager) StatStatementsRegistry() *statstatements.Registry {
	if m == nil {
		return nil
	}
	return m.statRegistry.Load()
}

// IsEnabled reports whether extension name is installed in m.
// Lock-free and 0 B/op, 0 allocs/op.
func (m *Manager) IsEnabled(name string) bool {
	if m == nil {
		return false
	}
	snap := m.snap.Load()
	_, ok := lookupNormalizedMap(snap.installed, name)
	return ok
}

// LookupScalar resolves an enabled scalar function by name (case-insensitive).
// Lock-free and 0 B/op, 0 allocs/op.
func (m *Manager) LookupScalar(name string) (*ScalarFuncDef, bool) {
	if m == nil {
		return nil, false
	}
	snap := m.snap.Load()
	return lookupNormalizedMap(snap.scalarFuncs, name)
}

// LookupBatch resolves an enabled vectorized batch function by name.
// Lock-free and 0 B/op, 0 allocs/op.
func (m *Manager) LookupBatch(name string) (*BatchFuncDef, bool) {
	if m == nil {
		return nil, false
	}
	snap := m.snap.Load()
	return lookupNormalizedMap(snap.batchFuncs, name)
}

// LookupTable resolves an enabled table-valued function by name.
// Lock-free and 0 B/op, 0 allocs/op.
func (m *Manager) LookupTable(name string) (*TableFuncDef, bool) {
	if m == nil {
		return nil, false
	}
	snap := m.snap.Load()
	return lookupNormalizedMap(snap.tableFuncs, name)
}

// EvalScalar looks up and invokes an enabled scalar extension function,
// enforcing arity and Strict NULL propagation with 0 B/op, 0 allocs/op.
func (m *Manager) EvalScalar(name string, dst []byte, args []Arg) ([]byte, Kind, bool, error) {
	def, ok := m.LookupScalar(name)
	if !ok {
		return dst, KindNull, false, &Error{
			Code:    SQLStateUndefinedObject,
			Message: fmt.Sprintf("extension function %q is not enabled", name),
			Err:     ErrFunctionNotFound,
		}
	}
	if len(args) < def.MinArgs || (def.MaxArgs >= 0 && len(args) > def.MaxArgs) {
		return dst, KindNull, false, errInvalidArg(fmt.Sprintf(
			"function %s expects %d..%d arguments, got %d",
			def.Name, def.MinArgs, def.MaxArgs, len(args),
		))
	}
	if def.Strict {
		for i := range args {
			if args[i].Kind == KindNull {
				return dst, def.ReturnKind, true, nil
			}
		}
	}
	return def.Func.EvalInto(dst, args)
}

// EvalBatch looks up and invokes an enabled vectorized batch function with
// 0 B/op, 0 allocs/op once out is warm.
func (m *Manager) EvalBatch(name string, rows int, inputs []BatchColumn, out *BatchOutput) error {
	def, ok := m.LookupBatch(name)
	if !ok {
		return &Error{
			Code:    SQLStateUndefinedObject,
			Message: fmt.Sprintf("extension batch function %q is not enabled", name),
			Err:     ErrFunctionNotFound,
		}
	}
	if len(inputs) < def.MinArgs || (def.MaxArgs >= 0 && len(inputs) > def.MaxArgs) {
		return errInvalidArg(fmt.Sprintf(
			"batch function %s expects %d..%d inputs, got %d",
			def.Name, def.MinArgs, def.MaxArgs, len(inputs),
		))
	}
	return def.Func.EvalBatch(rows, inputs, out)
}

// CreateExtension enables extension name (and optionally its transitive
// dependencies when opts.Cascade is true) atomically.
func (m *Manager) CreateExtension(name string, opts CreateOptions) error {
	if m == nil {
		return errInvalidArg("nil extension manager")
	}
	canon := normalizeName(name)
	if canon == "" {
		return &Error{
			Code:    SQLStateInvalidParamValue,
			Message: "extension name must not be empty",
			Err:     ErrInvalidExtensionName,
		}
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	return m.createExtensionLocked(canon, opts)
}

func (m *Manager) createExtensionLocked(canon string, opts CreateOptions) error {
	target, ok := m.registry.Get(canon)
	if !ok {
		return errNotAvailable(canon)
	}
	if opts.Version != "" && opts.Version != target.Version {
		return errInvalidVersion(canon, opts.Version, target.Version)
	}

	cur := m.snap.Load()
	if _, exists := cur.installed[canon]; exists {
		if opts.IfNotExists {
			return nil
		}
		return errAlreadyExists(canon)
	}

	// Build topological install plan.
	var toInstall []*Extension
	visiting := make(map[string]bool)
	planned := make(map[string]bool)

	var resolve func(ext *Extension, isRoot bool) error
	resolve = func(ext *Extension, isRoot bool) error {
		if _, already := cur.installed[ext.Name]; already {
			return nil
		}
		if planned[ext.Name] {
			return nil
		}
		if visiting[ext.Name] {
			return &Error{
				Code:    SQLStateDataException,
				Message: fmt.Sprintf("extension dependency cycle involving %q", ext.Name),
				Err:     ErrDependencyCycle,
			}
		}
		visiting[ext.Name] = true
		for _, reqName := range ext.Requires {
			if _, already := cur.installed[reqName]; already {
				continue
			}
			if !opts.Cascade {
				return errMissingRequired(ext.Name, reqName)
			}
			reqExt, ok := m.registry.Get(reqName)
			if !ok {
				return errNotAvailable(reqName)
			}
			if err := resolve(reqExt, false); err != nil {
				return err
			}
		}
		delete(visiting, ext.Name)
		planned[ext.Name] = true
		toInstall = append(toInstall, ext)
		return nil
	}

	if err := resolve(target, true); err != nil {
		return err
	}

	// Prepare schemas and invoke OnEnable callbacks; roll back cleanly on error.
	targetSchema := normalizeName(opts.Schema)
	installedSchemas := make([]string, len(toInstall))
	enabledCount := 0
	for i, ext := range toInstall {
		schema := ext.Schema
		if i == len(toInstall)-1 && targetSchema != "" {
			schema = targetSchema
		}
		if schema == "" {
			schema = "public"
		}
		installedSchemas[i] = schema
		if ext.OnEnable != nil {
			if err := ext.OnEnable(m, schema); err != nil {
				for j := enabledCount - 1; j >= 0; j-- {
					if toInstall[j].OnDisable != nil {
						_ = toInstall[j].OnDisable(m)
					}
				}
				return err
			}
		}
		enabledCount++
	}

	nextInstalled := make(map[string]InstalledExtension, len(cur.installed)+len(toInstall))
	for k, v := range cur.installed {
		nextInstalled[k] = v
	}
	for i, ext := range toInstall {
		nextInstalled[ext.Name] = InstalledExtension{
			OID:         extensionOID(ext.Name),
			Name:        ext.Name,
			Version:     ext.Version,
			Schema:      installedSchemas[i],
			Relocatable: ext.Relocatable,
			Comment:     ext.Comment,
			Requires:    slices.Clone(ext.Requires),
		}
	}

	m.publishSnapshotLocked(nextInstalled, cur.generation+1)
	return nil
}

// DropExtension disables extension name. If another installed extension depends
// on name and cascade is false, DropExtension refuses with SQLSTATE 2BP01
// (ErrDependentExtensions). If name is not installed, it returns SQLSTATE 42704
// (ErrExtensionNotFound).
func (m *Manager) DropExtension(name string, cascade bool) error {
	return m.dropExtension(name, false, cascade)
}

// DropExtensionIfExists disables extension name, acting as a no-op if name is
// not currently installed.
func (m *Manager) DropExtensionIfExists(name string, cascade bool) error {
	return m.dropExtension(name, true, cascade)
}

func (m *Manager) dropExtension(name string, ifExists bool, cascade bool) error {
	if m == nil {
		return errInvalidArg("nil extension manager")
	}
	canon := normalizeName(name)
	if canon == "" {
		return &Error{
			Code:    SQLStateInvalidParamValue,
			Message: "extension name must not be empty",
			Err:     ErrInvalidExtensionName,
		}
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	cur := m.snap.Load()
	if _, exists := cur.installed[canon]; !exists {
		if ifExists {
			return nil
		}
		return errNotFound(canon)
	}

	// Build reverse dependency map among currently installed extensions.
	revDeps := make(map[string][]string)
	for extName, inst := range cur.installed {
		for _, req := range inst.Requires {
			revDeps[req] = append(revDeps[req], extName)
		}
	}
	for k := range revDeps {
		slices.Sort(revDeps[k])
	}

	directDependents := revDeps[canon]
	if len(directDependents) > 0 && !cascade {
		return errDependentObjects(canon, directDependents)
	}

	// Compute transitive drop order: dependents first, target last.
	toDrop := make([]string, 0, 1+len(directDependents))
	visited := make(map[string]bool)
	var collect func(n string)
	collect = func(n string) {
		if visited[n] {
			return
		}
		visited[n] = true
		for _, dep := range revDeps[n] {
			collect(dep)
		}
		toDrop = append(toDrop, n)
	}
	collect(canon)

	// Invoke OnDisable in reverse dependency order.
	for _, dropName := range toDrop {
		if ext, ok := m.registry.Get(dropName); ok && ext.OnDisable != nil {
			if err := ext.OnDisable(m); err != nil {
				return err
			}
		}
	}

	nextInstalled := make(map[string]InstalledExtension, len(cur.installed)-len(toDrop))
	for k, v := range cur.installed {
		if !visited[k] {
			nextInstalled[k] = v
		}
	}
	m.publishSnapshotLocked(nextInstalled, cur.generation+1)
	return nil
}

// Available returns all extensions in the backing registry sorted by Name,
// annotated with whether each is installed in m.
func (m *Manager) Available() []AvailableExtension {
	if m == nil {
		return nil
	}
	registered := m.registry.List()
	snap := m.snap.Load()
	out := make([]AvailableExtension, len(registered))
	for i, ext := range registered {
		row := AvailableExtension{
			Name:           ext.Name,
			DefaultVersion: ext.Version,
			Comment:        ext.Comment,
			Requires:       slices.Clone(ext.Requires),
		}
		if inst, ok := snap.installed[ext.Name]; ok {
			row.Installed = true
			row.InstalledVersion = inst.Version
		}
		out[i] = row
	}
	return out
}

// Installed returns all currently enabled extensions sorted by Name.
func (m *Manager) Installed() []InstalledExtension {
	if m == nil {
		return nil
	}
	snap := m.snap.Load()
	out := make([]InstalledExtension, 0, len(snap.installed))
	for _, inst := range snap.installed {
		cp := inst
		cp.Requires = slices.Clone(inst.Requires)
		out = append(out, cp)
	}
	slices.SortFunc(out, func(a, b InstalledExtension) int {
		return strings.Compare(a.Name, b.Name)
	})
	return out
}

type persistedSnapshot struct {
	Version    int                  `json:"version"`
	Extensions []persistedExtension `json:"extensions"`
}

type persistedExtension struct {
	Name    string `json:"name"`
	Version string `json:"version"`
	Schema  string `json:"schema,omitempty"`
}

// Snapshot serializes the Manager's currently installed extension state into
// deterministic canonical JSON suitable for durable catalog persistence.
func (m *Manager) Snapshot() ([]byte, error) {
	if m == nil {
		return nil, errInvalidArg("nil extension manager")
	}
	installed := m.Installed()
	doc := persistedSnapshot{
		Version:    snapshotFormatVersion,
		Extensions: make([]persistedExtension, len(installed)),
	}
	for i, inst := range installed {
		doc.Extensions[i] = persistedExtension{
			Name:    inst.Name,
			Version: inst.Version,
			Schema:  inst.Schema,
		}
	}
	return json.Marshal(doc)
}

// Restore replaces m's installed extensions from a JSON Snapshot image.
// All extensions and their dependencies are validated and enabled in
// topological order; on any error, m's previous state remains intact.
func (m *Manager) Restore(data []byte) error {
	if m == nil {
		return errInvalidArg("nil extension manager")
	}
	var doc persistedSnapshot
	if err := json.Unmarshal(data, &doc); err != nil {
		return fmt.Errorf("ext: decode extension snapshot: %w", err)
	}
	if doc.Version != snapshotFormatVersion {
		return fmt.Errorf("ext: unsupported extension snapshot version %d", doc.Version)
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	desired := make(map[string]persistedExtension, len(doc.Extensions))
	for _, rec := range doc.Extensions {
		canon := normalizeName(rec.Name)
		if canon == "" {
			return fmt.Errorf("%w: empty name in snapshot", ErrInvalidExtensionName)
		}
		ext, ok := m.registry.Get(canon)
		if !ok {
			return errNotAvailable(canon)
		}
		if rec.Version != "" && rec.Version != ext.Version {
			return errInvalidVersion(canon, rec.Version, ext.Version)
		}
		desired[canon] = persistedExtension{
			Name:    canon,
			Version: ext.Version,
			Schema:  normalizeName(rec.Schema),
		}
	}

	// Validate dependency closure and compute topological order.
	var ordered []*Extension
	visiting := make(map[string]bool)
	visited := make(map[string]bool)
	var visit func(name string) error
	visit = func(name string) error {
		if visited[name] {
			return nil
		}
		if visiting[name] {
			return &Error{
				Code:    SQLStateDataException,
				Message: fmt.Sprintf("extension dependency cycle involving %q", name),
				Err:     ErrDependencyCycle,
			}
		}
		ext, ok := m.registry.Get(name)
		if !ok {
			return errNotAvailable(name)
		}
		visiting[name] = true
		for _, req := range ext.Requires {
			if _, present := desired[req]; !present {
				return errMissingRequired(name, req)
			}
			if err := visit(req); err != nil {
				return err
			}
		}
		delete(visiting, name)
		visited[name] = true
		ordered = append(ordered, ext)
		return nil
	}

	names := make([]string, 0, len(desired))
	for name := range desired {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		if err := visit(name); err != nil {
			return err
		}
	}

	cur := m.snap.Load()

	// Run OnEnable for newly enabled extensions (if any fails, roll back).
	var newlyEnabled []*Extension
	for _, ext := range ordered {
		if _, wasInstalled := cur.installed[ext.Name]; wasInstalled {
			continue
		}
		schema := desired[ext.Name].Schema
		if schema == "" {
			schema = ext.Schema
		}
		if ext.OnEnable != nil {
			if err := ext.OnEnable(m, schema); err != nil {
				for i := len(newlyEnabled) - 1; i >= 0; i-- {
					if newlyEnabled[i].OnDisable != nil {
						_ = newlyEnabled[i].OnDisable(m)
					}
				}
				return err
			}
		}
		newlyEnabled = append(newlyEnabled, ext)
	}

	// Run OnDisable for extensions no longer present in the restored snapshot.
	for oldName := range cur.installed {
		if _, keep := desired[oldName]; keep {
			continue
		}
		if ext, ok := m.registry.Get(oldName); ok && ext.OnDisable != nil {
			_ = ext.OnDisable(m)
		}
	}

	nextInstalled := make(map[string]InstalledExtension, len(ordered))
	for _, ext := range ordered {
		schema := desired[ext.Name].Schema
		if schema == "" {
			schema = ext.Schema
		}
		nextInstalled[ext.Name] = InstalledExtension{
			OID:         extensionOID(ext.Name),
			Name:        ext.Name,
			Version:     ext.Version,
			Schema:      schema,
			Relocatable: ext.Relocatable,
			Comment:     ext.Comment,
			Requires:    slices.Clone(ext.Requires),
		}
	}
	m.publishSnapshotLocked(nextInstalled, cur.generation+1)
	return nil
}

func (m *Manager) publishSnapshotLocked(installed map[string]InstalledExtension, generation uint64) {
	if len(installed) == 0 {
		m.snap.Store(&managerSnapshot{generation: generation})
		return
	}
	// Deterministic sorted iteration ensures consistent function registration order.
	names := make([]string, 0, len(installed))
	for name := range installed {
		names = append(names, name)
	}
	slices.Sort(names)

	scalarFuncs := make(map[string]*ScalarFuncDef)
	batchFuncs := make(map[string]*BatchFuncDef)
	tableFuncs := make(map[string]*TableFuncDef)

	for _, name := range names {
		ext, ok := m.registry.Get(name)
		if !ok {
			continue
		}
		for i := range ext.ScalarFuncs {
			def := ext.ScalarFuncs[i]
			if ext.BindScalar != nil {
				def = ext.BindScalar(m, def)
			}
			cp := def
			scalarFuncs[cp.Name] = &cp
		}
		for i := range ext.BatchFuncs {
			cp := ext.BatchFuncs[i]
			batchFuncs[cp.Name] = &cp
		}
		for i := range ext.TableFuncs {
			def := ext.TableFuncs[i]
			if ext.BindTable != nil {
				def = ext.BindTable(m, def)
			}
			cp := def
			tableFuncs[cp.Name] = &cp
		}
	}

	m.snap.Store(&managerSnapshot{
		installed:   installed,
		scalarFuncs: scalarFuncs,
		batchFuncs:  batchFuncs,
		tableFuncs:  tableFuncs,
		generation:  generation,
	})
}

// extensionOID computes a deterministic PostgreSQL-style OID in
// [16384, 2147483647] matching sql/driver/pg_catalog.go's OID scheme.
func extensionOID(name string) int64 {
	const (
		minOID = 16384
		span   = 2147483647 - minOID
	)
	h := fnv.New32a()
	_, _ = h.Write([]byte("pg_extension:"))
	_, _ = h.Write([]byte(name))
	return int64(minOID) + int64(h.Sum32())%int64(span)
}

func schemaNamespaceOID(schema string) int64 {
	switch normalizeName(schema) {
	case "pg_catalog":
		return 11
	case "", "public":
		return 2200
	case "information_schema":
		return 13000
	default:
		const (
			minOID = 16384
			span   = 2147483647 - minOID
		)
		h := fnv.New32a()
		_, _ = h.Write([]byte("pg_namespace:"))
		_, _ = h.Write([]byte(normalizeName(schema)))
		return int64(minOID) + int64(h.Sum32())%int64(span)
	}
}
