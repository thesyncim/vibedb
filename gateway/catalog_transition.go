package gateway

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/membershipgrant"
	"github.com/thesyncim/vibedb/internal/raftservice"
)

// BuildManifestTransition constructs an unpublished catalog generation by
// replacing exactly one distribution manifest while preserving the current
// placements, endpoint directory, indexes, and statistics. Publication still
// requires PublishAfter or SaveSnapshotAfter: constructing this value grants
// no topology authority.
//
// This is deliberately a cold control-plane operation. The returned snapshot
// is independently owned and fully revalidated; routed requests continue to
// use the compact immutable metadata already published in current.
func BuildManifestTransition(
	current *Snapshot,
	nextManifest *distribution.Manifest,
	nextGeneration uint64,
) (*Snapshot, error) {
	if nextManifest == nil {
		return nil, &CatalogError{Reason: "manifest transition requires current and next snapshots"}
	}
	return BuildManifestTransitions(
		current, []*distribution.Manifest{nextManifest}, nextGeneration,
	)
}

// BuildManifestTransitions constructs one unpublished generation by replacing
// multiple distinct distribution manifests in one catalog clone. Publication
// still requires PublishAfter or SaveSnapshotAfter.
func BuildManifestTransitions(
	current *Snapshot,
	nextManifests []*distribution.Manifest,
	nextGeneration uint64,
) (*Snapshot, error) {
	if current == nil {
		return nil, &CatalogError{Reason: "manifest transition requires current and next snapshots"}
	}
	return current.buildManifestTransitions(nextManifests, nextGeneration, current.replicatedDescriptors())
}

// BuildManifestTransitionsWithReplicatedMetadata is the cold publication
// boundary for a control plane that has already installed exact serving fences
// on every affected RF3 Runtime. It grants no membership authority: the cross-
// generation validator still freezes rosters until a learner/joint-consensus
// executor exists.
func BuildManifestTransitionsWithReplicatedMetadata(
	current *Snapshot,
	nextManifests []*distribution.Manifest,
	nextGeneration uint64,
	replicated []ReplicatedShardDescriptor,
) (*Snapshot, error) {
	return current.buildManifestTransitions(nextManifests, nextGeneration, replicated)
}

// BuildReplicaReplacementTransition constructs the sole catalog cut accepted
// after one certified membership lifecycle has returned to RF3. The target
// replaces exactly the grant's source member at the same ordered routing
// position; every unrelated replica and serving fence remains byte-identical.
// Construction grants no authority and does not revoke the grant. The
// replicated catalog authority must publish this cut together with exact grant
// deletion by calling PublishReplicaReplacement.
func BuildReplicaReplacementTransition(
	current *Snapshot,
	nextManifest *distribution.Manifest,
	nextGeneration uint64,
	grant membershipgrant.Grant,
	target ReplicatedReplicaDescriptor,
	nextCommand raftservice.CommandFence,
) (*Snapshot, error) {
	if current == nil || nextManifest == nil || !grant.Valid() ||
		grant.CatalogGeneration != current.Generation() ||
		nextGeneration != current.Generation()+1 || target.Member != grant.TargetMember ||
		[16]byte(target.Node) != grant.TargetNode {
		return nil, &CatalogError{Reason: "replica replacement requires one exact certified successor"}
	}
	descriptors := current.replicatedDescriptors()
	changed := false
	for descriptorIndex := range descriptors {
		descriptor := &descriptors[descriptorIndex]
		if descriptor.Group != grant.Group {
			continue
		}
		if changed {
			return nil, &CatalogError{Reason: "replica replacement repeats one Raft group"}
		}
		for replicaIndex := range descriptor.Replicas {
			if descriptor.Replicas[replicaIndex].Member != grant.SourceMember {
				continue
			}
			displaced := descriptor.Replicas[replicaIndex]
			descriptor.Replicas[replicaIndex] = target
			// The cold enrollment is consumed by this certified cut. Keep the
			// exact displaced voter in the bounded transition slot until G+2: it
			// may still be the leader while Raft applies source removal.
			descriptor.EnrolledTarget = nil
			descriptor.RetiringSource = &displaced
			descriptor.Command = nextCommand
			changed = true
			break
		}
	}
	if !changed {
		return nil, &CatalogError{Reason: "replica replacement source is absent"}
	}
	config := cloneConfig(current.config)
	replaced := false
	for index := range config.Manifests {
		if config.Manifests[index].Distribution() == nextManifest.Distribution() {
			config.Manifests[index] = nextManifest
			replaced = true
			break
		}
	}
	if !replaced {
		return nil, &CatalogError{Reason: "replica replacement manifest is absent"}
	}
	next, err := NewSnapshotWithReplicatedTableMetadata(
		config, current.endpoints, nextGeneration, current.indexDescriptors(),
		current.statistics.Descriptors(), descriptors, current.replicatedTableProfiles(),
		current.ReplicatedTableDeclarations(),
	)
	if err != nil {
		return nil, err
	}
	state, err := current.initialCatalogState()
	if err != nil {
		return nil, err
	}
	return state.advanceCatalogStateReplicaReplacement(next, grant)
}

func (current *Snapshot) buildManifestTransitions(
	nextManifests []*distribution.Manifest,
	nextGeneration uint64,
	replicated []ReplicatedShardDescriptor,
) (*Snapshot, error) {
	if current == nil || len(nextManifests) == 0 ||
		len(nextManifests) > len(current.config.Manifests) {
		return nil, &CatalogError{Reason: "manifest transition requires current and next snapshots"}
	}
	if nextGeneration <= current.generation {
		return nil, fmt.Errorf(
			"%w: proposed=%d current=%d",
			ErrCatalogGenerationNotNewer, nextGeneration, current.generation,
		)
	}
	config := cloneConfig(current.config)
	for transition := range nextManifests {
		nextManifest := nextManifests[transition]
		if nextManifest == nil {
			return nil, &CatalogError{Reason: "manifest transition requires current and next snapshots"}
		}
		for prior := 0; prior < transition; prior++ {
			if nextManifests[prior].Distribution() == nextManifest.Distribution() {
				return nil, &CatalogError{Reason: fmt.Sprintf(
					"manifest transition repeats distribution %q",
					nextManifest.Distribution(),
				)}
			}
		}
		found := false
		for i := range config.Manifests {
			if config.Manifests[i].Distribution() != nextManifest.Distribution() {
				continue
			}
			config.Manifests[i] = nextManifest
			found = true
			break
		}
		if !found {
			return nil, &CatalogError{Reason: fmt.Sprintf(
				"manifest transition references unknown distribution %q",
				nextManifest.Distribution(),
			)}
		}
	}
	indexes := current.indexDescriptors()
	statistics := current.statistics.Descriptors()
	next, err := NewSnapshotWithReplicatedTableMetadata(
		config, current.endpoints, nextGeneration, indexes, statistics,
		replicated, current.replicatedTableProfiles(),
		current.ReplicatedTableDeclarations(),
	)
	if err != nil {
		return nil, err
	}
	currentState, err := current.initialCatalogState()
	if err != nil {
		return nil, err
	}
	if _, err := currentState.advanceCatalogState(next); err != nil {
		return nil, err
	}
	return next, nil
}

func (s *Snapshot) indexDescriptors() []IndexDescriptor {
	if s == nil || len(s.plannerIndexes) == 0 {
		return nil
	}
	descriptors := make([]IndexDescriptor, 0, len(s.plannerIndexes))
	for tableOrdinal := range s.plannerIndexSpans {
		table := s.config.Placements[s.planner[tableOrdinal].placement].Table
		span := s.plannerIndexSpans[tableOrdinal]
		for i := uint32(0); i < span.count; i++ {
			ordinal := span.first + i
			metadata := s.indexMetadata(table, ordinal)
			descriptor := IndexDescriptor{
				IndexID: metadata.IndexID, Incarnation: metadata.Incarnation,
				Table: metadata.Table, Name: metadata.Name,
				Paths:        make([]string, metadata.PathCount),
				LocatorPaths: make([]string, metadata.LocatorCount),
				Flags:        metadata.Flags, Lifecycle: metadata.Lifecycle,
			}
			copy(descriptor.Paths, metadata.Paths[:metadata.PathCount])
			copy(descriptor.LocatorPaths, metadata.LocatorPaths[:metadata.LocatorCount])
			if metadata.Global() {
				descriptor.Relation = metadata.Relation
				program, _ := s.globalIndexPointerProgram(ordinal)
				descriptor.PrimaryPaths = program.primaryPaths(metadata.LocatorPaths[:metadata.LocatorCount])
			}
			descriptors = append(descriptors, descriptor)
		}
	}
	return descriptors
}

// These compact active-record directories turn cross-generation validation
// into merge walks. They are planner metadata, not lifetime tombstones: the
// high-waters remain constant-size under churn. Each index reference is one
// four-byte ordinal; plannerIndex already carries its owning placement ordinal.
// Each shard reference is eight bytes and points into its immutable manifest.
type plannerIndexLineageRef uint32

type plannerShardLineageRef struct {
	manifest uint32
	shard    uint32
}

func buildPlannerIndexLineage(
	indexes []plannerIndex,
) []plannerIndexLineageRef {
	if len(indexes) == 0 {
		return nil
	}
	refs := make([]plannerIndexLineageRef, len(indexes))
	for i := range indexes {
		refs[i] = plannerIndexLineageRef(i)
	}
	slices.SortFunc(refs, func(a, b plannerIndexLineageRef) int {
		return cmpUint64(indexes[a].indexID, indexes[b].indexID)
	})
	return refs
}

func buildPlannerShardLineage(config distribution.ClusterConfig) ([]plannerShardLineageRef, error) {
	limit := uint64(^uint32(0))
	if platformLimit := uint64(^uint(0) >> 1); platformLimit < limit {
		limit = platformLimit
	}
	total := uint64(0)
	for _, manifest := range config.Manifests {
		count := uint64(manifest.ShardCount())
		if count > limit || total > limit-count {
			return nil, &CatalogError{Reason: "shard count exceeds compact catalog capacity"}
		}
		total += count
	}
	if total == 0 {
		return nil, nil
	}
	refs := make([]plannerShardLineageRef, 0, int(total))
	for manifestOrdinal, manifest := range config.Manifests {
		for shardOrdinal := 0; shardOrdinal < manifest.ShardCount(); shardOrdinal++ {
			refs = append(refs, plannerShardLineageRef{
				manifest: uint32(manifestOrdinal), shard: uint32(shardOrdinal),
			})
		}
	}
	slices.SortFunc(refs, func(a, b plannerShardLineageRef) int {
		return compareShardLineageRefsInConfig(config, a, config, b)
	})
	return refs, nil
}

func cmpUint64(a, b uint64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	default:
		return 0
	}
}

func (s *Snapshot) indexMetadataForLineage(ref plannerIndexLineageRef) IndexMetadata {
	return s.indexMetadataForOrdinal(uint32(ref))
}

func (s *Snapshot) indexMetadataForOrdinal(ordinal uint32) IndexMetadata {
	entry := s.plannerIndexes[ordinal]
	table := s.config.Placements[entry.placement].Table
	return s.indexMetadata(table, ordinal)
}

const plannerIndexDefinitionMask = plannerIndexFlagsMask | plannerIndexPathCountMask | plannerIndexLocatorCountMask

func (aSnapshot *Snapshot) sameIndexIdentityWithRename(
	a plannerIndex,
	bSnapshot *Snapshot,
	b plannerIndex,
	renameOld, renameNew string,
) bool {
	aTable := aSnapshot.config.Placements[a.placement].Table
	bTable := bSnapshot.config.Placements[b.placement].Table
	sameTable := aTable == bTable || (renameOld != "" && aTable == renameOld && bTable == renameNew)
	return sameTable && aSnapshot.indexName(a.name) == bSnapshot.indexName(b.name)
}

func (aSnapshot *Snapshot) sameIndexDefinitionWithRename(
	aOrdinal uint32,
	a plannerIndex,
	bSnapshot *Snapshot, bOrdinal uint32,
	b plannerIndex,
	renameOld, renameNew string,
) bool {
	aTable := aSnapshot.config.Placements[a.placement].Table
	bTable := bSnapshot.config.Placements[b.placement].Table
	aRel := aSnapshot.indexRelation(aTable, aOrdinal, a)
	bRel := bSnapshot.indexRelation(bTable, bOrdinal, b)
	sameRel := aRel == bRel ||
		(a.flags()&IndexGlobal == 0 && renameOld != "" && aRel == renameOld && bRel == renameNew)
	if a.properties()&plannerIndexDefinitionMask !=
		b.properties()&plannerIndexDefinitionMask ||
		!aSnapshot.sameIndexIdentityWithRename(a, bSnapshot, b, renameOld, renameNew) ||
		!sameRel {
		return false
	}
	pathCount := a.pathCount() + a.locatorCount()
	for i := uint8(0); i < pathCount; i++ {
		if aSnapshot.indexString(aSnapshot.plannerIndexPaths[a.pathBase+uint32(i)]) !=
			bSnapshot.indexString(bSnapshot.plannerIndexPaths[b.pathBase+uint32(i)]) {
			return false
		}
	}
	if a.flags()&IndexGlobal != 0 {
		aProgram, aOK := aSnapshot.globalIndexPointerProgram(aOrdinal)
		bProgram, bOK := bSnapshot.globalIndexPointerProgram(bOrdinal)
		if !aOK || !bOK || aProgram.primaryPacked != bProgram.primaryPacked {
			return false
		}
	}
	return true
}

func compareShardLineageRefsInConfig(
	aConfig distribution.ClusterConfig,
	a plannerShardLineageRef,
	bConfig distribution.ClusterConfig,
	b plannerShardLineageRef,
) int {
	aManifest := aConfig.Manifests[a.manifest]
	bManifest := bConfig.Manifests[b.manifest]
	if byDistribution := strings.Compare(
		string(aManifest.Distribution()), string(bManifest.Distribution()),
	); byDistribution != 0 {
		return byDistribution
	}
	aMetadata, _ := aManifest.ShardMetadataAt(int(a.shard))
	bMetadata, _ := bManifest.ShardMetadataAt(int(b.shard))
	return strings.Compare(string(aMetadata.ID), string(bMetadata.ID))
}

// Catalog lineage is deliberately constant-size with respect to topology and
// index churn. Index IDs come from one strictly increasing, never-reused
// cluster namespace. Shard IDs are fenced by a per-distribution allocation
// generation high-water: an identity absent from the immediately preceding
// generation is new (or reintroduced) only when its topology allocation is
// above that distribution's lifetime maximum. Raft-derived ownership epochs
// remain comparable only inside one exact shard allocation.

// initialCatalogState validates or synthesizes the lineage carried by one
// independently loaded snapshot. New in-memory snapshots have no lineage yet;
// their active records establish the initial high-waters. Persisted snapshots
// carry explicit lineage and must not contradict their active records.
func (snapshot *Snapshot) initialCatalogState() (*Snapshot, error) {
	if snapshot == nil {
		return nil, nil
	}
	indexHighWater, shardHighWaters, err := snapshot.normalizeCatalogLineage()
	if err != nil {
		return nil, err
	}
	return snapshot.withCatalogLineage(indexHighWater, shardHighWaters), nil
}

// advanceCatalogState validates every cross-generation routing, index, and
// ownership fence and returns the immutable snapshot to publish. Lineage is
// inherited even when the caller skipped intermediate catalog generations.
func (current *Snapshot) advanceCatalogState(next *Snapshot) (*Snapshot, error) {
	state, err := current.advanceCatalogRouting(next)
	if err != nil {
		return nil, err
	}
	return current.inheritCatalogDocuments(state), nil
}

func (current *Snapshot) advanceCatalogRouting(next *Snapshot) (*Snapshot, error) {
	if next == nil {
		return nil, &CatalogError{Reason: "next catalog snapshot is nil"}
	}
	if current == nil {
		return next.initialCatalogState()
	}
	if next.tableRetirement != nil {
		return current.advanceCatalogStateTableRetirement(next)
	}
	if current.tableRetirement != nil {
		return current.advanceCatalogStateTableRetirementCleanup(next)
	}
	if err := current.validateRoutingTransition(next); err != nil {
		return nil, err
	}
	if err := current.validateReplicatedCatalogTransition(next); err != nil {
		return nil, err
	}
	return current.advanceCatalogLineage(next)
}

// advanceCatalogLineage applies both high-water checks after the caller
// has validated the transition specific to its publication path.
func (current *Snapshot) advanceCatalogLineage(next *Snapshot) (*Snapshot, error) {
	indexHighWater, err := current.advanceIndexIDHighWater(next)
	if err != nil {
		return nil, err
	}
	shardHighWaters, err := current.advanceShardGenerationHighWaters(next)
	if err != nil {
		return nil, err
	}
	return next.withCatalogLineage(indexHighWater, shardHighWaters), nil
}

func (current *Snapshot) finishCatalogTransition(next *Snapshot) (*Snapshot, error) {
	state, err := current.advanceCatalogLineage(next)
	if err != nil {
		return nil, err
	}
	return current.inheritCatalogDocuments(state), nil
}

// withCatalogLineage copies immutable headers without copying the
// atomic plan-cache field. Active routing/index arrays remain shared and
// immutable. The only lineage allocation is one uint64-equivalent epoch per
// distribution, independent of index/shard churn.
func (snapshot *Snapshot) withCatalogLineage(
	indexHighWater uint64,
	shardHighWaters []distribution.ShardAllocationGeneration,
) *Snapshot {
	out := &Snapshot{
		config:                         snapshot.config,
		endpoints:                      snapshot.endpoints,
		generation:                     snapshot.generation,
		planner:                        snapshot.planner,
		plannerIndexes:                 snapshot.plannerIndexes,
		plannerIndexPaths:              snapshot.plannerIndexPaths,
		plannerIndexRelations:          snapshot.plannerIndexRelations,
		plannerGlobalIndexPrograms:     snapshot.plannerGlobalIndexPrograms,
		plannerGlobalIndexPointers:     snapshot.plannerGlobalIndexPointers,
		plannerGlobalPointerExtraBytes: snapshot.plannerGlobalPointerExtraBytes,
		plannerIndexSpans:              snapshot.plannerIndexSpans,
		plannerIndexStrings:            snapshot.plannerIndexStrings,
		statistics:                     snapshot.statistics,
		replicatedShards:               snapshot.replicatedShards,
		replicatedReplicas:             snapshot.replicatedReplicas,
		replicatedTables:               snapshot.replicatedTables,
		replicatedTableDeclarations:    snapshot.replicatedTableDeclarations,
		tableRetirement:                snapshot.tableRetirement,
		durableRequestLedgerTopology:   snapshot.durableRequestLedgerTopology,
		indexLineage:                   snapshot.indexLineage,
		shardLineage:                   snapshot.shardLineage,
		indexIDHighWater:               indexHighWater,
		shardGenerationHighWaters:      slices.Clone(shardHighWaters),
		catalogLineagePresent:          true,
		planSeed:                       snapshot.planSeed,
		extensions:                     snapshot.extensions,
		rbac:                           snapshot.rbac,
		propertyGraphs:                 snapshot.propertyGraphs,
		objects:                        snapshot.objects,
	}
	out.planCache.Store(snapshot.planCache.Load())
	out.graphPlans.Store(snapshot.graphPlans.Load())
	return out
}

func (snapshot *Snapshot) normalizeCatalogLineage() (uint64, []distribution.ShardAllocationGeneration, error) {
	activeIndexHighWater := uint64(0)
	for i := range snapshot.plannerIndexes {
		activeIndexHighWater = max(activeIndexHighWater, snapshot.plannerIndexes[i].indexID)
	}

	var distributionOrdinals bytemap.Table[int]
	distributionOrdinals.Reserve(len(snapshot.config.Distributions))
	for i := range snapshot.config.Distributions {
		distributionOrdinals.PutString(string(snapshot.config.Distributions[i].Name), i)
	}
	activeShardHighWaters := make([]distribution.ShardAllocationGeneration, len(snapshot.config.Distributions))
	for _, manifest := range snapshot.config.Manifests {
		ordinal, ok := distributionOrdinals.GetString(string(manifest.Distribution()))
		if !ok {
			return 0, nil, &CatalogError{Reason: "manifest references unknown distribution " + strconv.Quote(string(manifest.Distribution()))}
		}
		for i := 0; i < manifest.ShardCount(); i++ {
			metadata, _ := manifest.ShardMetadataAt(i)
			activeShardHighWaters[ordinal] = max(
				activeShardHighWaters[ordinal], metadata.AllocationGeneration,
			)
		}
	}

	if !snapshot.catalogLineagePresent {
		return activeIndexHighWater, activeShardHighWaters, nil
	}
	if snapshot.indexIDHighWater < activeIndexHighWater {
		return 0, nil, &CatalogError{Reason: "index id high-water is below an active index id"}
	}
	if len(snapshot.shardGenerationHighWaters) != len(snapshot.config.Distributions) {
		return 0, nil, &CatalogError{Reason: "shard allocation high-water directory has the wrong length"}
	}
	for i := range activeShardHighWaters {
		if snapshot.shardGenerationHighWaters[i] < activeShardHighWaters[i] {
			return 0, nil, &CatalogError{Reason: "distribution " + strconv.Quote(string(snapshot.config.Distributions[i].Name)) + " shard allocation high-water is below an active generation"}
		}
	}
	return snapshot.indexIDHighWater, slices.Clone(snapshot.shardGenerationHighWaters), nil
}

func (current *Snapshot) advanceIndexIDHighWater(next *Snapshot) (uint64, error) {
	if next.catalogLineagePresent && next.indexIDHighWater < current.indexIDHighWater {
		return 0, &CatalogError{Reason: "index id high-water regressed"}
	}
	renameOld, renameNew, _ := current.detectReplicatedTableRename(next)
	highWater := current.indexIDHighWater
	if next.catalogLineagePresent {
		highWater = max(highWater, next.indexIDHighWater)
	}

	currentOrdinal := 0
	for _, nextRef := range next.indexLineage {
		nextEntry := next.plannerIndexes[nextRef]
		for currentOrdinal < len(current.indexLineage) &&
			current.plannerIndexes[current.indexLineage[currentOrdinal]].indexID < nextEntry.indexID {
			currentOrdinal++
		}
		active := currentOrdinal < len(current.indexLineage) &&
			current.plannerIndexes[current.indexLineage[currentOrdinal]].indexID == nextEntry.indexID
		var oldEntry plannerIndex
		if active {
			oldEntry = current.plannerIndexes[current.indexLineage[currentOrdinal]]
		}
		switch {
		case active && nextEntry.incarnation == oldEntry.incarnation:
			if !current.sameIndexDefinitionWithRename(uint32(current.indexLineage[currentOrdinal]), oldEntry,
				next, uint32(nextRef), nextEntry,
				renameOld, renameNew,
			) ||
				nextEntry.lifecycle() < oldEntry.lifecycle() {
				return 0, &CatalogError{Reason: fmt.Sprintf(
					"index %d changed definition or regressed lifecycle within one incarnation",
					nextEntry.indexID)}
			}
		case active && nextEntry.incarnation > oldEntry.incarnation:
			if !current.sameIndexIdentityWithRename(oldEntry, next, nextEntry, renameOld, renameNew) {
				return 0, &CatalogError{Reason: fmt.Sprintf(
					"index %d replacement changed logical identity", nextEntry.indexID)}
			}
		case active:
			return 0, &CatalogError{Reason: fmt.Sprintf(
				"index %d incarnation regressed", nextEntry.indexID)}
		case nextEntry.indexID <= current.indexIDHighWater:
			return 0, &CatalogError{Reason: fmt.Sprintf(
				"index id %d was reused below the lifetime high-water %d",
				nextEntry.indexID, current.indexIDHighWater)}
		}
		highWater = max(highWater, nextEntry.indexID)
	}
	return highWater, nil
}

func (current *Snapshot) advanceShardGenerationHighWaters(
	next *Snapshot,
) ([]distribution.ShardAllocationGeneration, error) {
	if next.catalogLineagePresent && len(next.shardGenerationHighWaters) != len(next.config.Distributions) {
		return nil, &CatalogError{Reason: "shard allocation high-water directory has the wrong length"}
	}

	var currentDistributionOrdinals bytemap.Table[int]
	currentDistributionOrdinals.Reserve(len(current.config.Distributions))
	for i := range current.config.Distributions {
		currentDistributionOrdinals.PutString(string(current.config.Distributions[i].Name), i)
	}
	var nextDistributionOrdinals bytemap.Table[int]
	nextDistributionOrdinals.Reserve(len(next.config.Distributions))
	for i := range next.config.Distributions {
		nextDistributionOrdinals.PutString(string(next.config.Distributions[i].Name), i)
	}

	highWaters := make([]distribution.ShardAllocationGeneration, len(next.config.Distributions))
	for i := range next.config.Distributions {
		name := next.config.Distributions[i].Name
		if currentOrdinal, exists := currentDistributionOrdinals.GetString(string(name)); exists {
			highWaters[i] = current.shardGenerationHighWaters[currentOrdinal]
			if next.catalogLineagePresent && next.shardGenerationHighWaters[i] < highWaters[i] {
				return nil, &CatalogError{Reason: "distribution " + strconv.Quote(string(name)) + " shard allocation high-water regressed"}
			}
		}
		if next.catalogLineagePresent {
			highWaters[i] = max(highWaters[i], next.shardGenerationHighWaters[i])
		}
	}

	currentShardOrdinal := 0
	for _, nextRef := range next.shardLineage {
		manifest := next.config.Manifests[nextRef.manifest]
		distributionName := manifest.Distribution()
		nextDistributionOrdinal, ok := nextDistributionOrdinals.GetString(string(distributionName))
		if !ok {
			return nil, &CatalogError{Reason: "manifest references unknown distribution " + strconv.Quote(string(distributionName))}
		}
		currentDistributionOrdinal, distributionExisted := currentDistributionOrdinals.GetString(string(distributionName))
		var priorHighWater distribution.ShardAllocationGeneration
		if distributionExisted {
			priorHighWater = current.shardGenerationHighWaters[currentDistributionOrdinal]
		}
		metadata, _ := manifest.ShardMetadataAt(int(nextRef.shard))
		for currentShardOrdinal < len(current.shardLineage) &&
			compareShardLineageRefsInConfig(
				current.config, current.shardLineage[currentShardOrdinal], next.config, nextRef,
			) < 0 {
			currentShardOrdinal++
		}
		active := currentShardOrdinal < len(current.shardLineage) &&
			compareShardLineageRefsInConfig(
				current.config, current.shardLineage[currentShardOrdinal], next.config, nextRef,
			) == 0
		var oldManifest *distribution.Manifest
		var oldMetadata distribution.ShardMetadata
		var oldRef plannerShardLineageRef
		if active {
			oldRef = current.shardLineage[currentShardOrdinal]
			oldManifest = current.config.Manifests[oldRef.manifest]
			oldMetadata, _ = oldManifest.ShardMetadataAt(int(oldRef.shard))
		}
		switch {
		case active && metadata.AllocationGeneration != oldMetadata.AllocationGeneration:
			return nil, &CatalogError{Reason: fmt.Sprintf(
				"shard %q/%q changed allocation generation without a lifecycle transition",
				distributionName, metadata.ID)}
		case active && metadata.Epoch < oldMetadata.Epoch:
			return nil, &CatalogError{Reason: fmt.Sprintf(
				"shard %q/%q ownership epoch regressed", distributionName, metadata.ID)}
		case active && (metadata.Range != oldMetadata.Range ||
			!oldManifest.SameShardLeaders(int(oldRef.shard), manifest, int(nextRef.shard))) &&
			metadata.Epoch <= oldMetadata.Epoch:
			return nil, &CatalogError{Reason: fmt.Sprintf(
				"shard %q/%q changed ownership without a higher epoch",
				distributionName, metadata.ID)}
		case !active && distributionExisted && metadata.AllocationGeneration <= priorHighWater:
			return nil, &CatalogError{Reason: fmt.Sprintf(
				"new or reintroduced shard %q/%q allocation generation %d is not above lifetime high-water %d",
				distributionName, metadata.ID, metadata.AllocationGeneration, priorHighWater)}
		}
		if next.catalogLineagePresent &&
			next.shardGenerationHighWaters[nextDistributionOrdinal] < metadata.AllocationGeneration {
			return nil, &CatalogError{Reason: fmt.Sprintf(
				"distribution %q shard allocation high-water is below an active generation",
				distributionName)}
		}
		highWaters[nextDistributionOrdinal] = max(
			highWaters[nextDistributionOrdinal], metadata.AllocationGeneration,
		)
	}
	return highWaters, nil
}

// validateRoutingTransition is O(distributions + placements + manifests).
// Planner tables are already sorted by table, so surviving placements are
// compared with a merge walk rather than repeated linear catalog lookups.
func (current *Snapshot) validateRoutingTransition(next *Snapshot) error {
	var nextSpecs bytemap.Table[int]
	nextSpecs.Reserve(len(next.config.Distributions))
	for i := range next.config.Distributions {
		nextSpecs.PutString(string(next.config.Distributions[i].Name), i)
	}
	for i := range current.config.Distributions {
		old := current.config.Distributions[i]
		specIdx, exists := nextSpecs.GetString(string(old.Name))
		if !exists {
			return &CatalogError{Reason: "distribution " + strconv.Quote(string(old.Name)) + " was removed without an incarnation protocol"}
		}
		candidate := next.config.Distributions[specIdx]
		if candidate.Name != old.Name || candidate.Arity != old.Arity ||
			candidate.MapperVersion != old.MapperVersion ||
			candidate.EffectiveBucketBits() != old.EffectiveBucketBits() {
			return &CatalogError{Reason: "distribution " + strconv.Quote(string(old.Name)) + " changed immutable mapper identity"}
		}
	}

	renameOld, _, hasRename := current.detectReplicatedTableRename(next)
	nextOrdinal := 0
	for _, oldEntry := range current.planner {
		old := current.config.Placements[oldEntry.placement]
		for nextOrdinal < len(next.planner) {
			candidate := next.config.Placements[next.planner[nextOrdinal].placement]
			if candidate.Table >= old.Table {
				break
			}
			nextOrdinal++
		}
		if nextOrdinal == len(next.planner) {
			if current.isDroppedGlobalIndexRelation(next, old.Table) ||
				(hasRename && old.Table == renameOld) {
				continue
			}
			return &CatalogError{Reason: fmt.Sprintf(
				"placement for table %q was removed without an incarnation protocol", old.Table)}
		}
		candidate := next.config.Placements[next.planner[nextOrdinal].placement]
		if candidate.Table != old.Table {
			if current.isDroppedGlobalIndexRelation(next, old.Table) ||
				(hasRename && old.Table == renameOld) {
				continue
			}
			return &CatalogError{Reason: fmt.Sprintf(
				"placement for table %q was removed without an incarnation protocol", old.Table)}
		}
		if candidate.Distribution != old.Distribution ||
			candidate.TenantPath != old.TenantPath ||
			candidate.AffinityGroup != old.AffinityGroup ||
			!slices.Equal(candidate.Columns, old.Columns) {
			return &CatalogError{Reason: fmt.Sprintf(
				"placement for table %q changed immutable routing identity", old.Table)}
		}
		nextOrdinal++
	}

	var nextManifests bytemap.Table[int]
	nextManifests.Reserve(len(next.config.Manifests))
	for i, manifest := range next.config.Manifests {
		nextManifests.PutString(string(manifest.Distribution()), i)
	}
	for _, old := range current.config.Manifests {
		mIdx, exists := nextManifests.GetString(string(old.Distribution()))
		if !exists {
			return &CatalogError{Reason: "manifest for distribution " + strconv.Quote(string(old.Distribution())) + " was removed"}
		}
		candidate := next.config.Manifests[mIdx]
		if candidate.Version() < old.Version() {
			return &CatalogError{Reason: "manifest for distribution " + strconv.Quote(string(old.Distribution())) + " regressed routing version"}
		}
		if candidate.Version() == old.Version() && !old.Equal(candidate) {
			return &CatalogError{Reason: "manifest for distribution " + strconv.Quote(string(old.Distribution())) + " changed within one routing version"}
		}
	}
	return nil
}

// isDroppedGlobalIndexRelation reports whether table is a hidden global-index
// relation owned exclusively by a global IndexDescriptor present in current
// and removed in next. Base user tables are never matched.
func (current *Snapshot) isDroppedGlobalIndexRelation(next *Snapshot, table string) bool {
	if current == nil || next == nil || table == "" {
		return false
	}
	for _, decl := range current.replicatedTableDeclarations {
		if decl.declaration.Table == table {
			return false
		}
	}
	foundDropped := false
	nextIndexes := next.indexDescriptors()
	for _, idx := range current.indexDescriptors() {
		if idx.Flags&IndexGlobal == 0 || idx.Relation != table {
			continue
		}
		for _, nextIdx := range nextIndexes {
			if nextIdx.IndexID == idx.IndexID || (nextIdx.Flags&IndexGlobal != 0 && nextIdx.Relation == table) {
				return false
			}
		}
		foundDropped = true
	}
	return foundDropped
}

// detectReplicatedTableRename reports whether (current, next) performs one
// atomic base-table rename (ALTER TABLE old RENAME TO new) within the exact
// same distribution and routing contract while advancing SchemaGeneration by 1.
func (current *Snapshot) detectReplicatedTableRename(next *Snapshot) (string, string, bool) {
	if current == nil || next == nil ||
		len(current.replicatedTables) == 0 || len(next.replicatedTables) == 0 {
		return "", "", false
	}
	collectBase := func(snap *Snapshot, idx *bytemap.Table[uint32]) ([]ReplicatedTableProfile, bool) {
		idx.Reserve(len(snap.replicatedTables))
		profs := make([]ReplicatedTableProfile, 0, len(snap.replicatedTables))
		for _, entry := range snap.replicatedTables {
			prof, ok := snap.replicatedTableProfileAt(entry)
			if !ok {
				return nil, false
			}
			if prof.Relation != 1 {
				continue
			}
			if pos, exists := idx.GetString(prof.Table); exists {
				profs[pos] = prof
			} else {
				idx.PutString(prof.Table, uint32(len(profs)))
				profs = append(profs, prof)
			}
		}
		return profs, true
	}
	var oldIdx, newIdx bytemap.Table[uint32]
	oldProfs, ok := collectBase(current, &oldIdx)
	if !ok {
		return "", "", false
	}
	newProfs, ok := collectBase(next, &newIdx)
	if !ok {
		return "", "", false
	}
	var removed, added []ReplicatedTableProfile
	for i := range oldProfs {
		if !newIdx.HasString(oldProfs[i].Table) {
			removed = append(removed, oldProfs[i])
			if len(removed) > 1 {
				return "", "", false
			}
		}
	}
	for i := range newProfs {
		if !oldIdx.HasString(newProfs[i].Table) {
			added = append(added, newProfs[i])
			if len(added) > 1 {
				return "", "", false
			}
		}
	}
	if len(removed) != 1 || len(added) != 1 {
		return "", "", false
	}
	oldProf, newProf := removed[0], added[0]
	if oldProf.Table == "" || newProf.Table == "" ||
		oldProf.Table == newProf.Table ||
		oldProf.Table == ReplicatedCatalogTable ||
		newProf.Table == ReplicatedCatalogTable ||
		oldProf.Relation != 1 || newProf.Relation != 1 ||
		!slices.Equal(oldProf.PrimaryKeys, newProf.PrimaryKeys) ||
		oldProf.MaxKeyBytes != newProf.MaxKeyBytes ||
		oldProf.MaxDocumentBytes != newProf.MaxDocumentBytes ||
		newProf.SchemaGeneration != oldProf.SchemaGeneration+1 ||
		newProf.LogicalSchemaDigest == oldProf.LogicalSchemaDigest {
		return "", "", false
	}
	oldPlace, oldOK := current.Placement(oldProf.Table)
	newPlace, newOK := next.Placement(newProf.Table)
	if !oldOK || !newOK ||
		oldPlace.Distribution != newPlace.Distribution ||
		oldPlace.TenantPath != newPlace.TenantPath ||
		oldPlace.AffinityGroup != newPlace.AffinityGroup ||
		!slices.Equal(oldPlace.Columns, newPlace.Columns) {
		return "", "", false
	}
	if _, stillExists := next.Placement(oldProf.Table); stillExists {
		return "", "", false
	}
	if _, alreadyExisted := current.Placement(newProf.Table); alreadyExisted {
		return "", "", false
	}
	return oldProf.Table, newProf.Table, true
}
