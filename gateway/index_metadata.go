package gateway

import (
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
	"unsafe"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/bytemap"
	vibejson "github.com/thesyncim/vibejson"
)

// IndexFlags describe the physical and access-path properties certified by an
// authoritative catalog generation. IndexCovering only certifies that the
// ordered key paths can serve index-only reads when they cover a projection;
// this first descriptor does not model or certify a separate INCLUDE payload.
type IndexFlags uint8

const (
	IndexLocal IndexFlags = 1 << iota
	IndexGlobal
	IndexUnique
	IndexCovering
	IndexOrdered
	IndexTin
)

const allIndexFlags = IndexLocal | IndexGlobal | IndexUnique | IndexCovering | IndexOrdered | IndexTin

// IndexLifecycle is the catalog-controlled publication state of an index
// incarnation. Only Ready is eligible for ordinary planning; the other states
// let build and retirement protocols publish their progress without making a
// partially built or draining structure look usable.
type IndexLifecycle uint8

const (
	IndexBuilding IndexLifecycle = iota + 1
	IndexCatchingUp
	IndexReady
	IndexDraining
)

func (l IndexLifecycle) valid() bool {
	return l >= IndexBuilding && l <= IndexDraining
}

// IndexDescriptor is the cold-path catalog input for one distributed index.
// IndexID is globally unique for the cluster lifetime and is never reused,
// including after the descriptor disappears. It is stable across lifecycle
// changes. Incarnation strictly increases whenever the physical index is
// replaced, fencing plans prepared against retired storage. Paths are ordered
// RFC 6901 JSON pointers and contain between one and four entries.
type IndexDescriptor struct {
	IndexID     uint64
	Incarnation uint64
	Table       string
	Name        string
	// Relation names the independently placed hidden relation that stores a
	// global index. Local indexes leave it empty and live with Table.
	Relation string
	Paths    []string
	// LocatorPaths identify the base row carried by a global entry. They must
	// include every base placement path so locators can be grouped by owner and
	// PrimaryPaths so the owner can use its native primary-key point lane.
	LocatorPaths []string
	PrimaryPaths []string
	Flags        IndexFlags
	Lifecycle    IndexLifecycle
}

// IndexMetadata is the allocation-free public view of one compact descriptor.
// Only the first PathCount entries of Paths are populated. The strings are
// immutable views into the snapshot's single index string arena.
type IndexMetadata struct {
	IndexID      uint64
	Incarnation  uint64
	Table        string
	Name         string
	Relation     string
	Paths        [4]string
	PathCount    uint8
	LocatorPaths [distribution.KeyspaceWidth]string
	LocatorCount uint8
	Flags        IndexFlags
	Lifecycle    IndexLifecycle
}

// Ready reports whether this exact incarnation is eligible for planning.
func (m IndexMetadata) Ready() bool { return m.Lifecycle == IndexReady }

// Global reports whether the index is stored in its independently sharded
// Relation rather than inside each base-table shard.
func (m IndexMetadata) Global() bool { return m.Flags&IndexGlobal != 0 }

type plannerStringRef struct {
	offset uint32
	length uint32
}

const plannerStringRefBytes = unsafe.Sizeof(plannerStringRef{})

var (
	_ [8 - plannerStringRefBytes]byte
	_ [plannerStringRefBytes - 8]byte
)

// plannerIndex is deliberately 32 bytes. The owning placement ordinal is
// retained in the record so the ID-sorted transition directory needs only one
// uint32 ordinal per active index. Name length and the remaining small
// properties are packed beside its arena offset without narrowing their
// validated domains.
type plannerIndexNameRef struct {
	offset           uint32
	lengthProperties uint32
}

type plannerIndex struct {
	indexID     uint64
	incarnation uint64
	name        plannerIndexNameRef
	pathBase    uint32
	placement   uint32
}

const (
	plannerIndexFlagsMask         = uint16((1 << 6) - 1)
	plannerIndexLifecycleShift    = 6
	plannerIndexLifecycleMask     = uint16((1<<3)-1) << plannerIndexLifecycleShift
	plannerIndexPathCountShift    = 9
	plannerIndexPathCountMask     = uint16((1<<3)-1) << plannerIndexPathCountShift
	plannerIndexLocatorCountShift = 12
	plannerIndexLocatorCountMask  = uint16((1<<4)-1) << plannerIndexLocatorCountShift
)

func newPlannerIndex(
	indexID, incarnation uint64,
	name plannerStringRef,
	pathBase, placement uint32,
	flags IndexFlags,
	lifecycle IndexLifecycle,
	pathCount, locatorCount uint8,
) plannerIndex {
	properties := uint16(flags) |
		uint16(lifecycle)<<plannerIndexLifecycleShift |
		uint16(pathCount)<<plannerIndexPathCountShift |
		uint16(locatorCount)<<plannerIndexLocatorCountShift
	return plannerIndex{
		indexID: indexID, incarnation: incarnation,
		name: plannerIndexNameRef{
			offset: name.offset,
			lengthProperties: name.length |
				uint32(properties)<<16,
		},
		pathBase: pathBase, placement: placement,
	}
}

func (p plannerIndex) properties() uint16 {
	return uint16(p.name.lengthProperties >> 16)
}

func (p plannerIndex) flags() IndexFlags {
	return IndexFlags(p.properties() & plannerIndexFlagsMask)
}

func (p plannerIndex) lifecycle() IndexLifecycle {
	return IndexLifecycle((p.properties() & plannerIndexLifecycleMask) >> plannerIndexLifecycleShift)
}

func (p plannerIndex) pathCount() uint8 {
	return uint8((p.properties() & plannerIndexPathCountMask) >> plannerIndexPathCountShift)
}

func (p plannerIndex) locatorCount() uint8 {
	return uint8((p.properties() & plannerIndexLocatorCountMask) >> plannerIndexLocatorCountShift)
}

const plannerIndexBytes = unsafe.Sizeof(plannerIndex{})

var (
	_ [32 - plannerIndexBytes]byte
	_ [plannerIndexBytes - 32]byte
)

type plannerIndexSpan struct {
	first uint32
	count uint32
}

// IndexSet is an immutable, allocation-free view of one table's index run.
// It is valid for as long as its Snapshot is reachable.
type IndexSet struct {
	snapshot *Snapshot
	span     plannerIndexSpan
	table    string
}

// Len returns the number of indexes in the table's name-sorted run.
func (s IndexSet) Len() int { return int(s.span.count) }

// At returns the index at ordinal in name order.
func (s IndexSet) At(ordinal int) (IndexMetadata, bool) {
	if s.snapshot == nil || ordinal < 0 || ordinal >= int(s.span.count) {
		return IndexMetadata{}, false
	}
	return s.snapshot.indexMetadata(s.table, s.span.first+uint32(ordinal)), true
}

// Lookup finds name in this table run with a binary search.
func (s IndexSet) Lookup(name string) (IndexMetadata, bool) {
	if s.snapshot == nil {
		return IndexMetadata{}, false
	}
	lo, hi := uint32(0), s.span.count
	for lo < hi {
		mid := lo + (hi-lo)/2
		candidate := s.snapshot.indexName(s.snapshot.plannerIndexes[s.span.first+mid].name)
		if candidate < name {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo == s.span.count {
		return IndexMetadata{}, false
	}
	entry := s.snapshot.plannerIndexes[s.span.first+lo]
	if s.snapshot.indexName(entry.name) != name {
		return IndexMetadata{}, false
	}
	return s.snapshot.indexMetadata(s.table, s.span.first+lo), true
}

// LookupIncarnation is a storage-identity fence: it returns metadata only when
// the logical name still denotes the exact ID and incarnation the caller
// pinned. A dropped/recreated index therefore cannot satisfy a stale plan.
func (s IndexSet) LookupIncarnation(name string, indexID, incarnation uint64) (IndexMetadata, bool) {
	metadata, ok := s.Lookup(name)
	if !ok || metadata.IndexID != indexID || metadata.Incarnation != incarnation {
		return IndexMetadata{}, false
	}
	return metadata, true
}

// Indexes returns the name-sorted immutable index run for table. Missing and
// index-free tables return an empty set. The operation allocates nothing.
func (s *Snapshot) Indexes(table string) IndexSet {
	if s == nil || len(s.plannerIndexSpans) == 0 {
		return IndexSet{}
	}
	ordinal, ok := s.plannerTableOrdinal(table)
	if !ok {
		return IndexSet{}
	}
	canonical := s.config.Placements[s.planner[ordinal].placement].Table
	return IndexSet{snapshot: s, span: s.plannerIndexSpans[ordinal], table: canonical}
}

// Index resolves one index by table and name without allocation.
func (s *Snapshot) Index(table, name string) (IndexMetadata, bool) {
	return s.Indexes(table).Lookup(name)
}

// IndexIncarnation resolves an index only if its complete physical identity
// matches, fencing stale plans across drop/recreate and rebuild publication.
func (s *Snapshot) IndexIncarnation(table, name string, indexID, incarnation uint64) (IndexMetadata, bool) {
	return s.Indexes(table).LookupIncarnation(name, indexID, incarnation)
}

// PlannerIndexMetadataBytes reports every retained byte owned exclusively by
// the compact planner index directory: 32 bytes per index, 8 bytes per path
// reference, 8 bytes per aligned table span, and the exact interned string-arena
// length. The separate cold catalog-transition directory is reported by
// CatalogTransitionMetadataBytes.
func (s *Snapshot) PlannerIndexMetadataBytes() uint64 {
	if s == nil {
		return 0
	}
	return uint64(cap(s.plannerIndexes))*uint64(unsafe.Sizeof(plannerIndex{})) +
		uint64(cap(s.plannerIndexPaths))*uint64(unsafe.Sizeof(plannerStringRef{})) +
		uint64(cap(s.plannerIndexRelations))*uint64(unsafe.Sizeof(uint32(0))) +
		uint64(cap(s.plannerGlobalIndexPrograms))*uint64(unsafe.Sizeof(plannerGlobalIndexProgram{})) +
		uint64(cap(s.plannerGlobalIndexPointers))*uint64(unsafe.Sizeof(vibejson.CompiledPointer{})) +
		s.plannerGlobalPointerExtraBytes +
		uint64(cap(s.plannerIndexSpans))*uint64(unsafe.Sizeof(plannerIndexSpan{})) +
		uint64(len(s.plannerIndexStrings))
}

func (s *Snapshot) plannerTableOrdinal(table string) (uint32, bool) {
	lo, hi := 0, len(s.planner)
	for lo < hi {
		mid := lo + (hi-lo)/2
		candidate := s.config.Placements[s.planner[mid].placement].Table
		if candidate < table {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo == len(s.planner) || s.config.Placements[s.planner[lo].placement].Table != table {
		return 0, false
	}
	return uint32(lo), true
}

func (s *Snapshot) indexString(ref plannerStringRef) string {
	return s.plannerIndexStrings[ref.offset : ref.offset+ref.length]
}

func (s *Snapshot) indexName(ref plannerIndexNameRef) string {
	length := ref.lengthProperties & uint32(math.MaxUint16)
	return s.plannerIndexStrings[ref.offset : ref.offset+length]
}

func (s *Snapshot) indexMetadata(table string, ordinal uint32) IndexMetadata {
	entry := s.plannerIndexes[ordinal]
	return s.indexMetadataFromEntry(table, ordinal, entry)
}

func (s *Snapshot) indexMetadataFromEntry(table string, ordinal uint32, entry plannerIndex) IndexMetadata {
	pathCount := entry.pathCount()
	locatorCount := entry.locatorCount()
	metadata := IndexMetadata{
		IndexID: entry.indexID, Incarnation: entry.incarnation,
		Table: table, Name: s.indexName(entry.name),
		Relation:  s.indexRelation(table, ordinal, entry),
		PathCount: pathCount, LocatorCount: locatorCount,
		Flags: entry.flags(), Lifecycle: entry.lifecycle(),
	}
	for i := uint8(0); i < pathCount; i++ {
		metadata.Paths[i] = s.indexString(s.plannerIndexPaths[entry.pathBase+uint32(i)])
	}
	locatorBase := entry.pathBase + uint32(pathCount)
	for i := uint8(0); i < locatorCount; i++ {
		metadata.LocatorPaths[i] = s.indexString(s.plannerIndexPaths[locatorBase+uint32(i)])
	}
	return metadata
}

func (s *Snapshot) indexRelation(table string, ordinal uint32, entry plannerIndex) string {
	if entry.flags()&IndexGlobal == 0 {
		return table
	}
	return s.config.Placements[s.plannerIndexRelations[ordinal]].Table
}

type plannerIndexBuild struct {
	indexes                 []plannerIndex
	paths                   []plannerStringRef
	relations               []uint32
	globalPrograms          []plannerGlobalIndexProgram
	globalPointers          []vibejson.CompiledPointer
	globalPointerExtraBytes uint64
	globalPointerRefs       []plannerStringRef
	spans                   []plannerIndexSpan
	arena                   string
}

type plannerGlobalIndexProgram struct {
	ordinal       uint32
	pointerBase   uint32
	keyCount      uint8
	locatorCount  uint8
	primaryPacked uint16
}

func packGlobalIndexPrimaryOrdinals(ordinals []uint8) uint16 {
	packed := uint16(len(ordinals) - 1)
	for i, ord := range ordinals {
		packed |= uint16(ord&0x7) << (2 + 3*i)
	}
	return packed
}

func (p plannerGlobalIndexProgram) primaryCount() uint8 {
	return uint8(p.primaryPacked&0x3) + 1
}

func (p plannerGlobalIndexProgram) primaryOrdinal(i uint8) uint8 {
	return uint8((p.primaryPacked >> (2 + 3*i)) & 0x7)
}

func (p plannerGlobalIndexProgram) primaryPaths(locators []string) []string {
	n := p.primaryCount()
	out := make([]string, n)
	for i := uint8(0); i < n; i++ {
		out[i] = locators[p.primaryOrdinal(i)]
	}
	return out
}

const plannerGlobalIndexProgramBytes = unsafe.Sizeof(plannerGlobalIndexProgram{})

var (
	_ [12 - plannerGlobalIndexProgramBytes]byte
	_ [plannerGlobalIndexProgramBytes - 12]byte
)

func validateCompactPlannerDimensions(config distribution.ClusterConfig) error {
	if err := validateCompactPlannerCount("distribution", uint64(len(config.Distributions))); err != nil {
		return err
	}
	if err := validateCompactPlannerCount("placement", uint64(len(config.Placements))); err != nil {
		return err
	}
	return validateCompactPlannerCount("manifest", uint64(len(config.Manifests)))
}

func validateCompactPlannerCount(kind string, count uint64) error {
	if count > uint64(math.MaxUint32) {
		return &CatalogError{Reason: kind + " count exceeds compact planner capacity"}
	}
	return nil
}

func buildPlannerIndexes(config distribution.ClusterConfig, planner []plannerTable, descriptors []IndexDescriptor) (plannerIndexBuild, error) {
	if len(descriptors) == 0 {
		return plannerIndexBuild{}, nil
	}
	if uint64(len(descriptors)) > uint64(math.MaxUint32) {
		return plannerIndexBuild{}, &CatalogError{Reason: "index count exceeds compact catalog capacity"}
	}

	var placementOrdinals bytemap.Table[uint32]
	placementOrdinals.Reserve(len(config.Placements))
	for i := range config.Placements {
		placementOrdinals.PutString(config.Placements[i].Table, uint32(i))
	}
	var specs bytemap.Table[int]
	specs.Reserve(len(config.Distributions))
	for i := range config.Distributions {
		specs.PutString(string(config.Distributions[i].Name), i)
	}
	var ids bytemap.Table[uint32]
	ids.Reserve(len(descriptors))
	var names bytemap.Set
	names.Reserve(len(descriptors))
	var globalRelations bytemap.Table[uint32]
	var nameKeyBuf [128]byte
	var idBuf [8]byte
	pathCount := uint64(0)
	for i := range descriptors {
		d := &descriptors[i]
		if err := validateIndexCatalogName("table", d.Table); err != nil {
			return plannerIndexBuild{}, d.catalogError(err.Error())
		}
		placementOrd, ok := placementOrdinals.GetString(d.Table)
		if !ok {
			return plannerIndexBuild{}, d.catalogError("table has no placement")
		}
		placement := config.Placements[placementOrd]
		if d.IndexID == 0 {
			return plannerIndexBuild{}, d.catalogError("index id is zero")
		}
		binary.LittleEndian.PutUint64(idBuf[:], d.IndexID)
		if prevIdx, duplicate := ids.Get(idBuf[:]); duplicate {
			prev := &descriptors[prevIdx]
			return plannerIndexBuild{}, d.catalogError("index id " + strconv.FormatUint(d.IndexID, 10) + " is also used by " + prev.Table + "." + prev.Name)
		}
		ids.Put(idBuf[:], uint32(i))
		if d.Incarnation == 0 {
			return plannerIndexBuild{}, d.catalogError("incarnation is zero")
		}
		if err := validateIndexCatalogName("name", d.Name); err != nil {
			return plannerIndexBuild{}, d.catalogError(err.Error())
		}
		nameKey := append(nameKeyBuf[:0], d.Table...)
		nameKey = append(nameKey, 0)
		nameKey = append(nameKey, d.Name...)
		if !names.Add(nameKey) {
			return plannerIndexBuild{}, d.catalogError("duplicate index name on table")
		}
		if d.Flags&^allIndexFlags != 0 {
			return plannerIndexBuild{}, d.catalogError("unknown flags 0x" + strconv.FormatUint(uint64(d.Flags&^allIndexFlags), 16))
		}
		locality := d.Flags & (IndexLocal | IndexGlobal)
		if locality != IndexLocal && locality != IndexGlobal {
			return plannerIndexBuild{}, d.catalogError(
				"exactly one of local or global must be set")
		}
		if d.Flags&IndexTin != 0 && (d.Flags != IndexLocal|IndexTin || len(d.Paths) != 1) {
			return plannerIndexBuild{}, d.catalogError("tin requires a single local path")
		}
		if !d.Lifecycle.valid() {
			return plannerIndexBuild{}, d.catalogError("invalid lifecycle " + strconv.FormatUint(uint64(d.Lifecycle), 10))
		}
		if len(d.Paths) < 1 || len(d.Paths) > 4 {
			return plannerIndexBuild{}, d.catalogError("path count must be in [1,4]")
		}
		if locality == IndexLocal {
			if d.Relation != "" {
				return plannerIndexBuild{}, d.catalogError(
					"local index must not name a separate relation")
			}
			if len(d.LocatorPaths) != 0 {
				return plannerIndexBuild{}, d.catalogError(
					"local index must not carry base locator paths")
			}
			if len(d.PrimaryPaths) != 0 {
				return plannerIndexBuild{}, d.catalogError(
					"local index must not name base primary-key paths")
			}
		} else {
			if err := validateIndexCatalogName("relation", d.Relation); err != nil {
				return plannerIndexBuild{}, d.catalogError(err.Error())
			}
			relationOrd, exists := placementOrdinals.GetString(d.Relation)
			if !exists {
				return plannerIndexBuild{}, d.catalogError(
					"global index relation has no placement")
			}
			relationPlacement := config.Placements[relationOrd]
			if d.Relation == d.Table {
				return plannerIndexBuild{}, d.catalogError(
					"global index relation aliases its base table")
			}
			if ownerIdx, exists := globalRelations.GetString(d.Relation); exists {
				owner := &descriptors[ownerIdx]
				return plannerIndexBuild{}, d.catalogError(
					"global index relation is already owned by " + owner.Table + "." + owner.Name)
			}
			globalRelations.PutString(d.Relation, uint32(i))
			specIdx, _ := specs.GetString(string(relationPlacement.Distribution))
			relationSpec := config.Distributions[specIdx]
			// Colocated global index relations share the base table's arity-1
			// distribution while routing their full 1..4-column canonical tuple
			// by KeyArity. Only independently distributed global index relations
			// must match their own distribution spec arity.
			if relationPlacement.Distribution != placement.Distribution && relationSpec.Arity != len(d.Paths) {
				return plannerIndexBuild{}, d.catalogError(
					"global relation placement arity " + strconv.Itoa(relationSpec.Arity) +
						" does not match index key arity " + strconv.Itoa(len(d.Paths)))
			}
			if len(d.LocatorPaths) < 1 || len(d.LocatorPaths) > distribution.KeyspaceWidth {
				return plannerIndexBuild{}, d.catalogError(
					"global locator path count must be in [1,8]")
			}
			for _, shardPath := range placement.Columns {
				if !slices.Contains(d.LocatorPaths, shardPath) {
					return plannerIndexBuild{}, d.catalogError(
						"global locator does not contain base shard-key path " + strconv.Quote(shardPath))
				}
			}
			if len(d.PrimaryPaths) < 1 || len(d.PrimaryPaths) > distribution.KeyspaceWidth {
				return plannerIndexBuild{}, d.catalogError(
					"global locator must carry 1 to 4 primary-key paths")
			}
			for pi, primaryPath := range d.PrimaryPaths {
				if primaryPath == "" || !slices.Contains(d.LocatorPaths, primaryPath) {
					return plannerIndexBuild{}, d.catalogError(
						"global locator does not contain its primary-key path")
				}
				for prev := 0; prev < pi; prev++ {
					if d.PrimaryPaths[prev] == primaryPath {
						return plannerIndexBuild{}, d.catalogError(
							"global primary-key paths must be unique")
					}
				}
			}
		}
		pathCount += uint64(len(d.Paths) + len(d.LocatorPaths))
		if pathCount > uint64(math.MaxUint32) {
			return plannerIndexBuild{}, d.catalogError("path count exceeds compact catalog capacity")
		}
		for pathIndex, path := range d.Paths {
			if !utf8.ValidString(path) {
				return plannerIndexBuild{}, d.catalogError("path " + strconv.Itoa(pathIndex) + " is not valid UTF-8")
			}
			if _, err := vibejson.CompilePointer(path); err != nil {
				return plannerIndexBuild{}, d.catalogError(fmt.Sprintf("path %d %q is invalid: %v", pathIndex, path, err))
			}
			for prior := range pathIndex {
				if d.Paths[prior] == path {
					return plannerIndexBuild{}, d.catalogError("path " + strconv.Quote(path) + " is repeated")
				}
			}
		}
		for pathIndex, path := range d.LocatorPaths {
			if !utf8.ValidString(path) {
				return plannerIndexBuild{}, d.catalogError("locator path " + strconv.Itoa(pathIndex) + " is not valid UTF-8")
			}
			if _, err := vibejson.CompilePointer(path); err != nil {
				return plannerIndexBuild{}, d.catalogError(fmt.Sprintf("locator path %d %q is invalid: %v", pathIndex, path, err))
			}
			for prior := range pathIndex {
				if d.LocatorPaths[prior] == path {
					return plannerIndexBuild{}, d.catalogError("locator path " + strconv.Quote(path) + " is repeated")
				}
			}
		}
		if d.Flags&(IndexLocal|IndexUnique) == IndexLocal|IndexUnique {
			for _, shardPath := range placement.Columns {
				if !slices.Contains(d.Paths, shardPath) {
					return plannerIndexBuild{}, d.catalogError(
						"local unique index does not contain shard-key path " + strconv.Quote(shardPath))
				}
			}
		}
	}
	maxInt := int(^uint(0) >> 1)
	if pathCount > uint64(maxInt) || int(pathCount) > maxInt-len(descriptors) {
		return plannerIndexBuild{}, &CatalogError{Reason: "index metadata exceeds platform allocation capacity"}
	}
	pathCountInt := int(pathCount)
	arenaLimit := uint64(math.MaxUint32)
	if uint64(maxInt) < arenaLimit {
		arenaLimit = uint64(maxInt)
	}

	ordered := slices.Clone(descriptors)
	slices.SortFunc(ordered, func(a, b IndexDescriptor) int {
		if byTable := strings.Compare(a.Table, b.Table); byTable != 0 {
			return byTable
		}
		return strings.Compare(a.Name, b.Name)
	})

	// Interning exists only while the snapshot is built. The retained form is
	// one exact-size string plus fixed-width references, never one map per table
	// or index.
	var refs bytemap.Table[plannerStringRef]
	refs.Reserve(len(descriptors) + pathCountInt)
	arenaBytes := make([]byte, 0)
	intern := func(value string) (plannerStringRef, error) {
		if ref, ok := refs.GetString(value); ok {
			return ref, nil
		}
		if uint64(len(arenaBytes))+uint64(len(value)) > arenaLimit {
			return plannerStringRef{}, &CatalogError{Reason: "index string arena exceeds compact catalog capacity"}
		}
		ref := plannerStringRef{offset: uint32(len(arenaBytes)), length: uint32(len(value))}
		arenaBytes = append(arenaBytes, value...)
		refs.PutString(value, ref)
		return ref, nil
	}

	build := plannerIndexBuild{
		indexes: make([]plannerIndex, len(ordered)),
		paths:   make([]plannerStringRef, pathCountInt),
		spans:   make([]plannerIndexSpan, len(planner)),
	}
	if globalRelations.Len() != 0 {
		build.relations = make([]uint32, len(ordered))
	}
	var tableOrdinals bytemap.Table[uint32]
	tableOrdinals.Reserve(len(planner))
	for i := range planner {
		tableOrdinals.PutString(config.Placements[planner[i].placement].Table, uint32(i))
	}
	pathBase := uint32(0)
	for i := range ordered {
		d := &ordered[i]
		name, err := intern(d.Name)
		if err != nil {
			return plannerIndexBuild{}, err
		}
		tableOrdinal, _ := tableOrdinals.GetString(d.Table)
		entry := newPlannerIndex(
			d.IndexID, d.Incarnation, name, pathBase,
			planner[tableOrdinal].placement,
			d.Flags, d.Lifecycle, uint8(len(d.Paths)), uint8(len(d.LocatorPaths)),
		)
		for _, path := range d.Paths {
			ref, err := intern(path)
			if err != nil {
				return plannerIndexBuild{}, err
			}
			build.paths[pathBase] = ref
			pathBase++
		}
		for _, path := range d.LocatorPaths {
			ref, err := intern(path)
			if err != nil {
				return plannerIndexBuild{}, err
			}
			build.paths[pathBase] = ref
			pathBase++
		}
		build.indexes[i] = entry
		if d.Flags&IndexGlobal != 0 {
			var primaryOrds [distribution.KeyspaceWidth]uint8
			for pi, pp := range d.PrimaryPaths {
				primaryOrds[pi] = uint8(slices.Index(d.LocatorPaths, pp))
			}
			build.relations[i], _ = placementOrdinals.GetString(d.Relation)
			build.globalPrograms = append(build.globalPrograms, plannerGlobalIndexProgram{
				ordinal: uint32(i), pointerBase: uint32(len(build.globalPointerRefs)),
				keyCount: uint8(len(d.Paths)), locatorCount: uint8(len(d.LocatorPaths)),
				primaryPacked: packGlobalIndexPrimaryOrdinals(primaryOrds[:len(d.PrimaryPaths)]),
			})
			build.globalPointerRefs = append(
				build.globalPointerRefs, build.paths[entry.pathBase:pathBase]...,
			)
		}
		span := &build.spans[tableOrdinal]
		if span.count == 0 {
			span.first = uint32(i)
		}
		span.count++
	}
	build.arena = string(arenaBytes)
	build.globalPointers = make([]vibejson.CompiledPointer, len(build.globalPointerRefs))
	for i := range build.globalPointerRefs {
		ref := build.globalPointerRefs[i]
		path := build.arena[ref.offset : ref.offset+ref.length]
		compiled, err := vibejson.CompilePointer(path)
		if err != nil {
			return plannerIndexBuild{}, &CatalogError{Reason: "compile retained index path: " + err.Error()}
		}
		build.globalPointers[i] = compiled
		build.globalPointerExtraBytes += uint64(cap(compiled.Tokens)) *
			uint64(unsafe.Sizeof(vibejson.CompiledPointerToken{}))
		build.globalPointerExtraBytes += compiledPointerOwnedTextBytes(path, compiled)
	}
	build.globalPointerRefs = nil
	return build, nil
}

func compiledPointerOwnedTextBytes(path string, compiled vibejson.CompiledPointer) uint64 {
	if !strings.Contains(path, "~") {
		return 0
	}
	var bytes uint64
	start := 1
	for i := range compiled.Tokens {
		end := start
		for end < len(path) && path[end] != '/' {
			end++
		}
		if strings.Contains(path[start:end], "~") {
			bytes += uint64(len(compiled.Tokens[i].Text))
		}
		start = end + 1
	}
	return bytes
}

func validateIndexCatalogName(kind, name string) error {
	switch {
	case name == "":
		return fmt.Errorf("index %s is empty", kind)
	case !utf8.ValidString(name):
		return fmt.Errorf("index %s is not valid UTF-8", kind)
	case len(name) > math.MaxUint16:
		return fmt.Errorf("index %s is %d bytes, maximum is %d", kind, len(name), math.MaxUint16)
	case strings.IndexByte(name, 0) >= 0:
		return fmt.Errorf("index %s contains NUL", kind)
	default:
		return nil
	}
}

func (d *IndexDescriptor) catalogError(reason string) error {
	identity := d.Table + "." + d.Name
	if d.Table == "" && d.Name == "" {
		identity = "descriptor"
	}
	return &CatalogError{Reason: "index " + identity + ": " + reason}
}
