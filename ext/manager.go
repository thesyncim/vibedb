package ext

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/statstatements"
)

const snapshotFormatVersion = 1

const (
	depStateVisiting uint8 = 1 << iota
	depStatePlanned
)

// managerSlot packs four 1-based indices (installed, scalar, batch, table)
// into a single pointer-free uint64 so each bytemap entry is 16 bytes instead
// of 24 bytes (136 B/group vs 200 B/group).
type managerSlot uint64

const (
	slotShiftInstalled = 0
	slotShiftScalar    = 16
	slotShiftBatch     = 32
	slotShiftTable     = 48
	slotMask16         = 0xFFFF
)

func (s managerSlot) installedIdx() int { return int((s >> slotShiftInstalled) & slotMask16) }
func (s managerSlot) scalarIdx() int    { return int((s >> slotShiftScalar) & slotMask16) }
func (s managerSlot) batchIdx() int     { return int((s >> slotShiftBatch) & slotMask16) }
func (s managerSlot) tableIdx() int     { return int((s >> slotShiftTable) & slotMask16) }

func withSlotField(s managerSlot, shift uint, idx1 int) managerSlot {
	if idx1 > slotMask16 {
		panic("ext: manager snapshot index exceeds uint16 limit")
	}
	return (s &^ (managerSlot(slotMask16) << shift)) | (managerSlot(idx1) << shift)
}

type managerSnapshot struct {
	index       bytemap.Table[managerSlot]
	installed   []InstalledExtension // sorted ascending by Name
	scalarFuncs []ScalarFuncDef
	batchFuncs  []BatchFuncDef
	tableFuncs  []TableFuncDef
	generation  uint64
}

var emptyManagerSnapshot = &managerSnapshot{}

func lookupManagerSlot(idx *bytemap.Table[managerSlot], name string) (managerSlot, bool) {
	if idx.Len() == 0 || len(name) == 0 {
		return 0, false
	}
	if isLowerASCII(name) {
		return idx.GetString(name)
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
		return idx.Get(buf[:len(name)])
	}
	return idx.GetString(strings.ToLower(name))
}

func (s *managerSnapshot) installedIndex(name string) (int, bool) {
	slot, ok := s.index.GetString(name)
	if !ok {
		return 0, false
	}
	idx := slot.installedIdx()
	if idx == 0 {
		return 0, false
	}
	return idx - 1, true
}

func (s *managerSnapshot) isInstalled(name string) bool {
	_, ok := s.installedIndex(name)
	return ok
}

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
	slot, ok := lookupManagerSlot(&snap.index, name)
	return ok && slot.installedIdx() != 0
}

// LookupScalar resolves an enabled scalar function by name (case-insensitive).
// Lock-free and 0 B/op, 0 allocs/op.
func (m *Manager) LookupScalar(name string) (*ScalarFuncDef, bool) {
	if m == nil {
		return nil, false
	}
	snap := m.snap.Load()
	slot, ok := lookupManagerSlot(&snap.index, name)
	if !ok {
		return nil, false
	}
	idx := slot.scalarIdx()
	if idx == 0 {
		return nil, false
	}
	return &snap.scalarFuncs[idx-1], true
}

// LookupBatch resolves an enabled vectorized batch function by name.
// Lock-free and 0 B/op, 0 allocs/op.
func (m *Manager) LookupBatch(name string) (*BatchFuncDef, bool) {
	if m == nil {
		return nil, false
	}
	snap := m.snap.Load()
	slot, ok := lookupManagerSlot(&snap.index, name)
	if !ok {
		return nil, false
	}
	idx := slot.batchIdx()
	if idx == 0 {
		return nil, false
	}
	return &snap.batchFuncs[idx-1], true
}

// LookupTable resolves an enabled table-valued function by name.
// Lock-free and 0 B/op, 0 allocs/op.
func (m *Manager) LookupTable(name string) (*TableFuncDef, bool) {
	if m == nil {
		return nil, false
	}
	snap := m.snap.Load()
	slot, ok := lookupManagerSlot(&snap.index, name)
	if !ok {
		return nil, false
	}
	idx := slot.tableIdx()
	if idx == 0 {
		return nil, false
	}
	return &snap.tableFuncs[idx-1], true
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
	if cur.isInstalled(canon) {
		if opts.IfNotExists {
			return nil
		}
		return errAlreadyExists(canon)
	}

	// Build topological install plan.
	var toInstall []*Extension
	var state bytemap.Table[uint8]

	var resolve func(ext *Extension, isRoot bool) error
	resolve = func(ext *Extension, isRoot bool) error {
		if cur.isInstalled(ext.Name) {
			return nil
		}
		if st, _ := state.GetString(ext.Name); st&depStatePlanned != 0 {
			return nil
		} else if st&depStateVisiting != 0 {
			return &Error{
				Code:    SQLStateDataException,
				Message: fmt.Sprintf("extension dependency cycle involving %q", ext.Name),
				Err:     ErrDependencyCycle,
			}
		}
		state.PutString(ext.Name, depStateVisiting)
		for _, reqName := range ext.Requires {
			if cur.isInstalled(reqName) {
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
		state.PutString(ext.Name, depStatePlanned)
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

	nextInstalled := make([]InstalledExtension, len(cur.installed), len(cur.installed)+len(toInstall))
	copy(nextInstalled, cur.installed)
	for i, ext := range toInstall {
		nextInstalled = append(nextInstalled, InstalledExtension{
			OID:         extensionOID(ext.Name),
			Name:        ext.Name,
			Version:     ext.Version,
			Schema:      installedSchemas[i],
			Relocatable: ext.Relocatable,
			Comment:     ext.Comment,
			Requires:    slices.Clone(ext.Requires),
		})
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
	canonIdx, exists := cur.installedIndex(canon)
	if !exists {
		if ifExists {
			return nil
		}
		return errNotFound(canon)
	}

	// Build reverse dependency adjacency over dense installed indices.
	// cur.installed is sorted ascending by Name, so index order matches name order.
	n := len(cur.installed)
	revDeps := make([][]int, n)
	for i := range cur.installed {
		for _, req := range cur.installed[i].Requires {
			if reqIdx, ok := cur.installedIndex(req); ok {
				revDeps[reqIdx] = append(revDeps[reqIdx], i)
			}
		}
	}

	directDepIndices := revDeps[canonIdx]
	if len(directDepIndices) > 0 && !cascade {
		directDependents := make([]string, len(directDepIndices))
		for i, idx := range directDepIndices {
			directDependents[i] = cur.installed[idx].Name
		}
		return errDependentObjects(canon, directDependents)
	}

	// Compute transitive drop order: dependents first, target last.
	toDrop := make([]int, 0, 1+len(directDepIndices))
	visited := make([]bool, n)
	var collect func(idx int)
	collect = func(idx int) {
		if visited[idx] {
			return
		}
		visited[idx] = true
		for _, depIdx := range revDeps[idx] {
			collect(depIdx)
		}
		toDrop = append(toDrop, idx)
	}
	collect(canonIdx)

	// Invoke OnDisable in reverse dependency order.
	for _, idx := range toDrop {
		dropName := cur.installed[idx].Name
		if ext, ok := m.registry.Get(dropName); ok && ext.OnDisable != nil {
			if err := ext.OnDisable(m); err != nil {
				return err
			}
		}
	}

	nextInstalled := make([]InstalledExtension, 0, n-len(toDrop))
	for i := range cur.installed {
		if !visited[i] {
			nextInstalled = append(nextInstalled, cur.installed[i])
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
		if idx, ok := snap.installedIndex(ext.Name); ok {
			row.Installed = true
			row.InstalledVersion = snap.installed[idx].Version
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
	out := make([]InstalledExtension, len(snap.installed))
	for i := range snap.installed {
		cp := snap.installed[i]
		cp.Requires = slices.Clone(cp.Requires)
		out[i] = cp
	}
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

	desired := make([]persistedExtension, 0, len(doc.Extensions))
	var desiredIdx bytemap.Table[uint32]
	if len(doc.Extensions) > 0 {
		desiredIdx.Reserve(len(doc.Extensions))
	}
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
		entry := persistedExtension{
			Name:    canon,
			Version: ext.Version,
			Schema:  normalizeName(rec.Schema),
		}
		if idx, exists := desiredIdx.GetString(canon); exists {
			desired[idx] = entry
		} else {
			desiredIdx.PutString(canon, uint32(len(desired)))
			desired = append(desired, entry)
		}
	}

	slices.SortFunc(desired, func(a, b persistedExtension) int {
		return strings.Compare(a.Name, b.Name)
	})
	if len(desired) > 0 {
		desiredIdx.Reset()
		for i := range desired {
			desiredIdx.PutString(desired[i].Name, uint32(i))
		}
	}

	// Validate dependency closure and compute topological order.
	var ordered []*Extension
	var orderedSchema []string
	state := make([]uint8, len(desired))
	var visit func(idx int) error
	visit = func(idx int) error {
		if state[idx]&depStatePlanned != 0 {
			return nil
		}
		name := desired[idx].Name
		if state[idx]&depStateVisiting != 0 {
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
		state[idx] = depStateVisiting
		for _, req := range ext.Requires {
			reqIdx, present := desiredIdx.GetString(req)
			if !present {
				return errMissingRequired(name, req)
			}
			if err := visit(int(reqIdx)); err != nil {
				return err
			}
		}
		state[idx] = depStatePlanned
		ordered = append(ordered, ext)
		schema := desired[idx].Schema
		if schema == "" {
			schema = ext.Schema
		}
		orderedSchema = append(orderedSchema, schema)
		return nil
	}

	for i := range desired {
		if err := visit(i); err != nil {
			return err
		}
	}

	cur := m.snap.Load()

	// Run OnEnable for newly enabled extensions (if any fails, roll back).
	var newlyEnabled []*Extension
	for i, ext := range ordered {
		if cur.isInstalled(ext.Name) {
			continue
		}
		if ext.OnEnable != nil {
			if err := ext.OnEnable(m, orderedSchema[i]); err != nil {
				for j := len(newlyEnabled) - 1; j >= 0; j-- {
					if newlyEnabled[j].OnDisable != nil {
						_ = newlyEnabled[j].OnDisable(m)
					}
				}
				return err
			}
		}
		newlyEnabled = append(newlyEnabled, ext)
	}

	// Run OnDisable for extensions no longer present in the restored snapshot.
	for i := range cur.installed {
		oldName := cur.installed[i].Name
		if desiredIdx.HasString(oldName) {
			continue
		}
		if ext, ok := m.registry.Get(oldName); ok && ext.OnDisable != nil {
			_ = ext.OnDisable(m)
		}
	}

	nextInstalled := make([]InstalledExtension, len(ordered))
	for i, ext := range ordered {
		nextInstalled[i] = InstalledExtension{
			OID:         extensionOID(ext.Name),
			Name:        ext.Name,
			Version:     ext.Version,
			Schema:      orderedSchema[i],
			Relocatable: ext.Relocatable,
			Comment:     ext.Comment,
			Requires:    slices.Clone(ext.Requires),
		}
	}
	m.publishSnapshotLocked(nextInstalled, cur.generation+1)
	return nil
}

func (m *Manager) publishSnapshotLocked(installed []InstalledExtension, generation uint64) {
	if len(installed) == 0 {
		m.snap.Store(&managerSnapshot{generation: generation})
		return
	}
	// Deterministic sorted iteration ensures consistent function registration
	// order and guarantees dense installed indices match Name sort order.
	if !slices.IsSortedFunc(installed, func(a, b InstalledExtension) int {
		return strings.Compare(a.Name, b.Name)
	}) {
		slices.SortFunc(installed, func(a, b InstalledExtension) int {
			return strings.Compare(a.Name, b.Name)
		})
	}

	var nScalar, nBatch, nTable int
	exts := make([]*Extension, len(installed))
	for i := range installed {
		ext, ok := m.registry.Get(installed[i].Name)
		if !ok {
			continue
		}
		exts[i] = ext
		nScalar += len(ext.ScalarFuncs)
		nBatch += len(ext.BatchFuncs)
		nTable += len(ext.TableFuncs)
	}

	snap := &managerSnapshot{
		installed:   installed,
		scalarFuncs: make([]ScalarFuncDef, 0, nScalar),
		batchFuncs:  make([]BatchFuncDef, 0, nBatch),
		tableFuncs:  make([]TableFuncDef, 0, nTable),
		generation:  generation,
	}
	snap.index.Reserve(len(installed) + nScalar + nBatch + nTable)

	for i := range installed {
		name := installed[i].Name
		if sp, ok := snap.index.GetPtrString(name); ok {
			*sp = withSlotField(*sp, slotShiftInstalled, i+1)
		} else {
			snap.index.PutString(name, withSlotField(0, slotShiftInstalled, i+1))
		}
	}

	for _, ext := range exts {
		if ext == nil {
			continue
		}
		for i := range ext.ScalarFuncs {
			def := ext.ScalarFuncs[i]
			if ext.BindScalar != nil {
				def = ext.BindScalar(m, def)
			}
			if sp, ok := snap.index.GetPtrString(def.Name); ok {
				if idx := sp.scalarIdx(); idx != 0 {
					snap.scalarFuncs[idx-1] = def
				} else {
					snap.scalarFuncs = append(snap.scalarFuncs, def)
					*sp = withSlotField(*sp, slotShiftScalar, len(snap.scalarFuncs))
				}
			} else {
				snap.scalarFuncs = append(snap.scalarFuncs, def)
				snap.index.PutString(def.Name, withSlotField(0, slotShiftScalar, len(snap.scalarFuncs)))
			}
		}
		for i := range ext.BatchFuncs {
			def := ext.BatchFuncs[i]
			if sp, ok := snap.index.GetPtrString(def.Name); ok {
				if idx := sp.batchIdx(); idx != 0 {
					snap.batchFuncs[idx-1] = def
				} else {
					snap.batchFuncs = append(snap.batchFuncs, def)
					*sp = withSlotField(*sp, slotShiftBatch, len(snap.batchFuncs))
				}
			} else {
				snap.batchFuncs = append(snap.batchFuncs, def)
				snap.index.PutString(def.Name, withSlotField(0, slotShiftBatch, len(snap.batchFuncs)))
			}
		}
		for i := range ext.TableFuncs {
			def := ext.TableFuncs[i]
			if ext.BindTable != nil {
				def = ext.BindTable(m, def)
			}
			if sp, ok := snap.index.GetPtrString(def.Name); ok {
				if idx := sp.tableIdx(); idx != 0 {
					snap.tableFuncs[idx-1] = def
				} else {
					snap.tableFuncs = append(snap.tableFuncs, def)
					*sp = withSlotField(*sp, slotShiftTable, len(snap.tableFuncs))
				}
			} else {
				snap.tableFuncs = append(snap.tableFuncs, def)
				snap.index.PutString(def.Name, withSlotField(0, slotShiftTable, len(snap.tableFuncs)))
			}
		}
	}

	m.snap.Store(snap)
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
