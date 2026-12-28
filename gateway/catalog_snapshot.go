package gateway

import (
	"encoding/binary"
	"fmt"
	"hash/maphash"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/bytemap"
	queryplanner "github.com/thesyncim/vibedb/planner"
)

// NewSnapshot validates config and endpoints and returns an immutable snapshot
// pinned to generation. Validation reuses ClusterConfig.Validate and additionally
// requires every shard leader endpoint to resolve to an address, so a routed
// target always has a transport destination in the generation that routed it.
// Inputs are defensively copied.
func NewSnapshot(config distribution.ClusterConfig, endpoints map[distribution.EndpointID]string, generation uint64) (*Snapshot, error) {
	return NewSnapshotWithPlannerMetadata(config, endpoints, generation, nil, nil)
}

// NewSnapshotWithIndexes validates and defensively compacts routing, endpoint,
// and distributed index metadata into one immutable catalog generation.
func NewSnapshotWithIndexes(config distribution.ClusterConfig, endpoints map[distribution.EndpointID]string, generation uint64, indexes []IndexDescriptor) (*Snapshot, error) {
	return NewSnapshotWithPlannerMetadata(config, endpoints, generation, indexes, nil)
}

// NewSnapshotWithPlannerMetadata validates and defensively compacts routing,
// index, and statistics metadata into one immutable generation. Statistics are
// advisory for cost only: every entry must name a placed table, but missing
// statistics remain legal and can never weaken routing or semantic checks.
func NewSnapshotWithPlannerMetadata(
	config distribution.ClusterConfig,
	endpoints map[distribution.EndpointID]string,
	generation uint64,
	indexes []IndexDescriptor,
	statistics []queryplanner.TableStatistics,
) (*Snapshot, error) {
	if err := config.Validate(); err != nil {
		return nil, err
	}
	if err := validateCompactPlannerDimensions(config); err != nil {
		return nil, err
	}
	for _, spec := range config.Distributions {
		if spec.MapperVersion != distribution.NativeMapperVersion {
			return nil, &CatalogError{Reason: fmt.Sprintf(
				"distribution %q mapper version %d is unsupported",
				spec.Name, spec.MapperVersion)}
		}
	}
	for _, m := range config.Manifests {
		for i := 0; i < m.ShardCount(); i++ {
			shard, _ := m.ShardMetadataAt(i)
			for li := 0; li < shard.LeaderCount; li++ {
				ep, ok := m.ShardLeaderAt(i, li)
				if !ok {
					continue
				}
				if _, ok := endpoints[ep]; !ok {
					return nil, &CatalogError{Reason: fmt.Sprintf(
						"distribution %q shard %q leader endpoint %q resolves to no address",
						m.Distribution(), shard.ID, ep)}
				}
			}
		}
	}
	cloned := cloneConfig(config)
	planner := buildPlannerTables(cloned)
	var distManifestIdx bytemap.Table[uint32]
	var activePartitions bytemap.Set
	var partKeyBuf [128]byte
	if len(statistics) != 0 {
		distManifestIdx.Reserve(len(cloned.Manifests))
		totalShards := 0
		for _, manifest := range cloned.Manifests {
			totalShards += manifest.ShardCount()
		}
		activePartitions.Reserve(totalShards)
		for mIdx, manifest := range cloned.Manifests {
			distManifestIdx.PutString(string(manifest.Distribution()), uint32(mIdx))
			for shardIndex := 0; shardIndex < manifest.ShardCount(); shardIndex++ {
				metadata, _ := manifest.ShardMetadataAt(shardIndex)
				kb := binary.LittleEndian.AppendUint32(partKeyBuf[:0], uint32(mIdx))
				kb = append(kb, metadata.ID...)
				activePartitions.Add(kb)
			}
		}
	}
	for i := range statistics {
		placement, ok := lookupPlannerPlacement(cloned.Placements, planner, statistics[i].Table)
		if !ok {
			return nil, &CatalogError{Reason: fmt.Sprintf(
				"statistics table %q has no placement", statistics[i].Table)}
		}
		mIdx, ok := distManifestIdx.GetString(string(placement.Distribution))
		if !ok {
			return nil, &CatalogError{Reason: fmt.Sprintf(
				"statistics table %q has no routing manifest", statistics[i].Table)}
		}
		for _, partition := range statistics[i].Partitions {
			kb := binary.LittleEndian.AppendUint32(partKeyBuf[:0], mIdx)
			kb = append(kb, partition.Partition...)
			if !activePartitions.Has(kb) {
				return nil, &CatalogError{Reason: fmt.Sprintf(
					"statistics table %q partition %q is not active in distribution %q",
					statistics[i].Table, partition.Partition, placement.Distribution)}
			}
		}
	}
	statisticsCatalog, err := queryplanner.NewStatisticsCatalog(generation, statistics)
	if err != nil {
		return nil, &CatalogError{Reason: err.Error()}
	}
	indexBuild, err := buildPlannerIndexes(cloned, planner, indexes)
	if err != nil {
		return nil, err
	}
	indexLineage := buildPlannerIndexLineage(indexBuild.indexes)
	shardLineage, err := buildPlannerShardLineage(cloned)
	if err != nil {
		return nil, err
	}
	snapshot := &Snapshot{
		config:                         cloned,
		endpoints:                      cloneEndpoints(endpoints),
		generation:                     generation,
		planner:                        planner,
		plannerIndexes:                 indexBuild.indexes,
		plannerIndexPaths:              indexBuild.paths,
		plannerIndexRelations:          indexBuild.relations,
		plannerGlobalIndexPrograms:     indexBuild.globalPrograms,
		plannerGlobalIndexPointers:     indexBuild.globalPointers,
		plannerGlobalPointerExtraBytes: indexBuild.globalPointerExtraBytes,
		plannerIndexSpans:              indexBuild.spans,
		plannerIndexStrings:            indexBuild.arena,
		statistics:                     statisticsCatalog,
		indexLineage:                   indexLineage,
		shardLineage:                   shardLineage,
		planSeed:                       maphash.MakeSeed(),
	}
	return snapshot, nil
}

// lookupPlannerPlacement resolves table using the sorted planner directory in
// O(log N) time with zero allocations.
func lookupPlannerPlacement(placements []distribution.TablePlacement, planner []plannerTable, table string) (distribution.TablePlacement, bool) {
	lo, hi := 0, len(planner)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		entry := &placements[planner[mid].placement]
		if entry.Table < table {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo < len(planner) {
		entry := &placements[planner[lo].placement]
		if entry.Table == table {
			return *entry, true
		}
	}
	return distribution.TablePlacement{}, false
}

// Generation reports this snapshot's monotonic publication generation.
func (s *Snapshot) Generation() uint64 { return s.generation }

// DistributionCount reports the number of logical keyspaces in the snapshot.
func (s *Snapshot) DistributionCount() int {
	if s == nil {
		return 0
	}
	return len(s.config.Distributions)
}

// DistributionAt returns distribution i by value.
func (s *Snapshot) DistributionAt(i int) (distribution.DistributionSpec, bool) {
	if s == nil || i < 0 || i >= len(s.config.Distributions) {
		return distribution.DistributionSpec{}, false
	}
	return s.config.Distributions[i], true
}

// PlacementCount reports the number of placed logical tables.
func (s *Snapshot) PlacementCount() int {
	if s == nil {
		return 0
	}
	return len(s.config.Placements)
}

// PlacementAt returns placement i with an independently owned Columns slice.
func (s *Snapshot) PlacementAt(i int) (distribution.TablePlacement, bool) {
	if s == nil || i < 0 || i >= len(s.config.Placements) {
		return distribution.TablePlacement{}, false
	}
	placement := s.config.Placements[i]
	placement.Columns = slices.Clone(placement.Columns)
	return placement, true
}

// ManifestCount reports the number of immutable routing manifests.
func (s *Snapshot) ManifestCount() int {
	if s == nil {
		return 0
	}
	return len(s.config.Manifests)
}

// ManifestAt returns immutable manifest i.
func (s *Snapshot) ManifestAt(i int) (*distribution.Manifest, bool) {
	if s == nil || i < 0 || i >= len(s.config.Manifests) {
		return nil, false
	}
	return s.config.Manifests[i], true
}

// Spec resolves a distribution by name.
func (s *Snapshot) Spec(name distribution.DistributionName) (distribution.DistributionSpec, bool) {
	if s == nil {
		return distribution.DistributionSpec{}, false
	}
	return s.config.Spec(name)
}

// Placement resolves a table and returns an independently owned Columns slice.
func (s *Snapshot) Placement(table string) (distribution.TablePlacement, bool) {
	if s == nil {
		return distribution.TablePlacement{}, false
	}
	placement, ok := lookupPlannerPlacement(s.config.Placements, s.planner, table)
	if !ok {
		return distribution.TablePlacement{}, false
	}
	placement.Columns = slices.Clone(placement.Columns)
	return placement, true
}

// Manifest resolves an immutable routing manifest by distribution name.
func (s *Snapshot) Manifest(name distribution.DistributionName) (*distribution.Manifest, bool) {
	if s == nil {
		return nil, false
	}
	return s.config.Manifest(name)
}

// Validate rechecks the snapshot's private routing configuration.
func (s *Snapshot) Validate() error {
	if s == nil {
		return &CatalogError{Reason: "snapshot is nil"}
	}
	if err := s.config.Validate(); err != nil {
		return err
	}
	return s.validateDurableRequestLedgerCatalogPresence()
}

// plannerTableFor resolves a logical table to its placement, distribution spec,
// and manifest with one binary search and no allocation.
func (s *Snapshot) plannerTableFor(table string) (
	distribution.TablePlacement,
	distribution.DistributionSpec,
	*distribution.Manifest,
	bool,
) {
	ordinal, ok := s.plannerTableOrdinal(table)
	if !ok {
		return distribution.TablePlacement{}, distribution.DistributionSpec{}, nil, false
	}
	entry := s.planner[ordinal]
	return s.config.Placements[entry.placement],
		s.config.Distributions[entry.spec],
		s.config.Manifests[entry.manifest],
		true
}

func buildPlannerTables(config distribution.ClusterConfig) []plannerTable {
	if len(config.Placements) == 0 {
		return nil
	}
	var specIdx bytemap.Table[uint32]
	if len(config.Distributions) > 8 {
		specIdx.Reserve(len(config.Distributions))
		for i := range config.Distributions {
			specIdx.PutString(string(config.Distributions[i].Name), uint32(i))
		}
	}
	var manifestIdx bytemap.Table[uint32]
	if len(config.Manifests) > 8 {
		manifestIdx.Reserve(len(config.Manifests))
		for i := range config.Manifests {
			manifestIdx.PutString(string(config.Manifests[i].Distribution()), uint32(i))
		}
	}
	lookupSpec := func(name distribution.DistributionName) uint32 {
		if len(config.Distributions) > 8 {
			idx, _ := specIdx.GetString(string(name))
			return idx
		}
		for i := len(config.Distributions) - 1; i >= 0; i-- {
			if config.Distributions[i].Name == name {
				return uint32(i)
			}
		}
		return 0
	}
	lookupManifest := func(name distribution.DistributionName) uint32 {
		if len(config.Manifests) > 8 {
			idx, _ := manifestIdx.GetString(string(name))
			return idx
		}
		for i := len(config.Manifests) - 1; i >= 0; i-- {
			if config.Manifests[i].Distribution() == name {
				return uint32(i)
			}
		}
		return 0
	}
	entries := make([]plannerTable, len(config.Placements))
	for i := range config.Placements {
		placement := &config.Placements[i]
		entries[i] = plannerTable{
			placement: uint32(i),
			spec:      lookupSpec(placement.Distribution),
			manifest:  lookupManifest(placement.Distribution),
		}
	}
	slices.SortFunc(entries, func(a, b plannerTable) int {
		at := config.Placements[a.placement].Table
		bt := config.Placements[b.placement].Table
		switch {
		case at < bt:
			return -1
		case at > bt:
			return 1
		default:
			return 0
		}
	})
	return entries
}

func (s *Snapshot) shardMetadata(dist distribution.DistributionName, shard distribution.ShardID) (distribution.ShardMetadata, bool) {
	m, ok := s.Manifest(dist)
	if !ok {
		return distribution.ShardMetadata{}, false
	}
	for i := 0; i < m.ShardCount(); i++ {
		info, _ := m.ShardMetadataAt(i)
		if info.ID == shard {
			return info, true
		}
	}
	return distribution.ShardMetadata{}, false
}

// OwnershipEpoch returns the fencing epoch the named shard is served under in
// this generation, read from the distribution's manifest — the single source of
// truth for per-shard ownership. ok is false when the distribution or shard is
// absent.
func (s *Snapshot) OwnershipEpoch(dist distribution.DistributionName, shard distribution.ShardID) (distribution.OwnershipEpoch, bool) {
	info, ok := s.shardMetadata(dist, shard)
	if !ok {
		return 0, false
	}
	return info.Epoch, true
}

// ShardAllocationGeneration returns the topology allocation identity of the
// named shard. Unlike OwnershipEpoch, it never changes for ordinary elections
// or membership updates and is comparable through the distribution's
// allocation high-water.
func (s *Snapshot) ShardAllocationGeneration(
	dist distribution.DistributionName,
	shard distribution.ShardID,
) (distribution.ShardAllocationGeneration, bool) {
	info, ok := s.shardMetadata(dist, shard)
	if !ok {
		return 0, false
	}
	return info.AllocationGeneration, true
}

// NextShardAllocationGeneration returns the next topology allocation identity
// available in dist's lifetime namespace. The catalog publisher still provides
// the serialization point: concurrent authorities may propose the same value,
// but only one can publish against the pinned generation and the loser must
// reload before retrying. ok is false for an unknown distribution or when the
// uint64 namespace is exhausted; allocation never falls back to wall time.
func (s *Snapshot) NextShardAllocationGeneration(
	dist distribution.DistributionName,
) (next distribution.ShardAllocationGeneration, ok bool) {
	if s == nil {
		return 0, false
	}
	ordinal := -1
	for i := range s.config.Distributions {
		if s.config.Distributions[i].Name == dist {
			ordinal = i
			break
		}
	}
	if ordinal < 0 {
		return 0, false
	}

	var highWater distribution.ShardAllocationGeneration
	if s.catalogLineagePresent {
		if len(s.shardGenerationHighWaters) != len(s.config.Distributions) {
			return 0, false
		}
		highWater = s.shardGenerationHighWaters[ordinal]
	} else if manifest, exists := s.Manifest(dist); exists {
		for i := 0; i < manifest.ShardCount(); i++ {
			metadata, _ := manifest.ShardMetadataAt(i)
			highWater = max(highWater, metadata.AllocationGeneration)
		}
	}
	if highWater == ^distribution.ShardAllocationGeneration(0) {
		return 0, false
	}
	return highWater + 1, true
}

// NextIndexID returns the next cluster-lifetime index identity. Like shard
// allocation, the returned proposal becomes authoritative only through a
// successful monotonic catalog publication. ok is false after uint64 exhaustion.
func (s *Snapshot) NextIndexID() (next uint64, ok bool) {
	if s == nil {
		return 0, false
	}
	highWater := s.indexIDHighWater
	if !s.catalogLineagePresent {
		for i := range s.plannerIndexes {
			highWater = max(highWater, s.plannerIndexes[i].indexID)
		}
	}
	if highWater == ^uint64(0) {
		return 0, false
	}
	return highWater + 1, true
}

// cloneConfig returns a defensive copy of c. The manifests are already
// immutable, so only the pointer slice and the mutable placement columns are
// cloned.
func cloneConfig(c distribution.ClusterConfig) distribution.ClusterConfig {
	// Placement columns are numerous and tiny. Store every placement's slice in
	// one flat backing array and intern repeated distribution/column spellings
	// into a single contiguous string pool indexed by a pointer-free bytemap,
	// avoiding both a retained hash map and O(unique) small string allocations.
	columnCount := 0
	for i := range c.Placements {
		columnCount += len(c.Placements[i].Columns)
	}
	type internSpan struct {
		off uint32
		len uint32
	}
	const emptyInternID = ^uint32(0)
	internHint := len(c.Distributions) + len(c.Placements) + columnCount
	var internIdx bytemap.Table[uint32]
	var internSpans []internSpan
	var internBuf strings.Builder
	if internHint > 0 {
		internIdx.Reserve(internHint)
		internSpans = make([]internSpan, 0, internHint)
		internBuf.Grow(internHint * 12)
	}
	internID := func(value string) uint32 {
		if value == "" {
			return emptyInternID
		}
		if id, ok := internIdx.GetString(value); ok {
			return id
		}
		off := uint32(internBuf.Len())
		internBuf.WriteString(value)
		id := uint32(len(internSpans))
		internSpans = append(internSpans, internSpan{off: off, len: uint32(len(value))})
		internIdx.PutString(value, id)
		return id
	}

	out := distribution.ClusterConfig{
		Distributions: slices.Clone(c.Distributions),
		Manifests:     slices.Clone(c.Manifests),
	}
	var distIDs []uint32
	if len(out.Distributions) > 0 {
		distIDs = make([]uint32, len(out.Distributions))
		for i := range out.Distributions {
			distIDs[i] = internID(string(out.Distributions[i].Name))
		}
	}
	type placementIDs struct {
		table    uint32
		dist     uint32
		tenant   uint32
		affinity uint32
	}
	var pIDs []placementIDs
	var colIDs []uint32
	if c.Placements != nil {
		out.Placements = make([]distribution.TablePlacement, len(c.Placements))
		pIDs = make([]placementIDs, len(c.Placements))
		colIDs = make([]uint32, columnCount)
		columnOffset := 0
		for i, p := range c.Placements {
			pIDs[i] = placementIDs{
				table:    internID(p.Table),
				dist:     internID(string(p.Distribution)),
				tenant:   internID(p.TenantPath),
				affinity: internID(p.AffinityGroup),
			}
			for _, column := range p.Columns {
				colIDs[columnOffset] = internID(column)
				columnOffset++
			}
		}
	}
	pool := internBuf.String()
	resolve := func(id uint32) string {
		if id == emptyInternID {
			return ""
		}
		s := internSpans[id]
		return pool[s.off : s.off+s.len]
	}
	for i, id := range distIDs {
		out.Distributions[i].Name = distribution.DistributionName(resolve(id))
	}
	if c.Placements != nil {
		columnArena := make([]string, columnCount)
		for i, id := range colIDs {
			columnArena[i] = resolve(id)
		}
		columnOffset := 0
		for i, p := range c.Placements {
			ids := pIDs[i]
			p.Table = resolve(ids.table)
			p.Distribution = distribution.DistributionName(resolve(ids.dist))
			p.TenantPath = resolve(ids.tenant)
			p.AffinityGroup = resolve(ids.affinity)
			start := columnOffset
			columnOffset += len(p.Columns)
			p.Columns = columnArena[start:columnOffset:columnOffset]
			out.Placements[i] = p
		}
	}
	return out
}

func cloneEndpoints(endpoints map[distribution.EndpointID]string) map[distribution.EndpointID]string {
	if endpoints == nil {
		return nil
	}
	out := make(map[distribution.EndpointID]string, len(endpoints))
	for id, address := range endpoints {
		ownedID := distribution.EndpointID(strings.Clone(string(id)))
		out[ownedID] = strings.Clone(address)
	}
	return out
}
