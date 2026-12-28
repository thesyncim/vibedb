package gateway

import (
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replication"
	queryplanner "github.com/thesyncim/vibedb/planner"
)

// ServingReplicaCount is the only public data topology served by this native
// vertical. One authenticated transition endpoint may be retained separately
// and never widens the serving route.
const ServingReplicaCount = 3

// ReplicatedReplicaDescriptor binds one Raft member ID to the endpoint whose
// address is already authenticated by the catalog endpoint directory.
type ReplicatedReplicaDescriptor struct {
	Member          uint64
	Node            rafttransport.NodeID
	StoreID         [16]byte
	NodeIncarnation uint64
	Endpoint        distribution.EndpointID
	NativeEndpoint  distribution.EndpointID
	ControlEndpoint distribution.EndpointID
}

// ReplicatedShardDescriptor is the cold control-plane identity for one RF3
// allocation. Distribution and Shard are used only while constructing or
// persisting the catalog; serving resolves them to compact manifest ordinals.
type ReplicatedShardDescriptor struct {
	Distribution         distribution.DistributionName
	Shard                distribution.ShardID
	Group                raftmember.GroupKey
	AllocationGeneration distribution.ShardAllocationGeneration
	Command              raftservice.CommandFence
	// LogicalSchemaDigest binds the portable relation schema independently of
	// Command.RelationManifestDigest, which includes this shard's validation
	// profile. Authenticated producers derive both from the exact SQL schema.
	LogicalSchemaDigest replication.Digest
	// RangeIdentity is the immutable logical range named by durable requests.
	// LineageDigest and ForwardingRuleDigest authenticate how that logical
	// range may be resolved after split or movement without allowing a retry to
	// substitute an unrelated allocation.
	RangeIdentity        replication.Digest
	LineageDigest        replication.Digest
	ForwardingRuleDigest replication.Digest
	// RequestLedgerRanges explicitly assigns authenticated request-home ranges
	// to this shard. Empty means this shard carries no ledger range; identities
	// and boundaries are provisioned control-plane input, never synthesized.
	RequestLedgerRanges []DurableRequestLedgerRangeDescriptor
	Replicas            []ReplicatedReplicaDescriptor
	// EnrolledTarget is the one authenticated replacement endpoint that may
	// participate in membership control. It is never included in the public
	// data route until a later catalog cut makes it one of Replicas.
	EnrolledTarget *ReplicatedReplicaDescriptor
	// RetiringSource is the exact displaced voter retained by the certified
	// G+1 replacement cut. It remains discoverable while Raft may still elect
	// it, but is never part of the public RF3 serving roster. G+2 clears it.
	RetiringSource *ReplicatedReplicaDescriptor
	SplitOrigin    *ReplicatedSplitOrigin
}

type replicatedCatalogShard struct {
	group             raftmember.GroupKey
	allocation        distribution.ShardAllocationGeneration
	command           raftservice.CommandFence
	logicalSchema     replication.Digest
	rangeIdentity     replication.Digest
	lineageDigest     replication.Digest
	forwardingDigest  replication.Digest
	replicaBase       uint32
	manifest          uint32
	shard             uint32
	replicaCount      uint8
	hasEnrolledTarget bool
	hasRetiringSource bool
	splitOrigin       *ReplicatedSplitOrigin
}

type unresolvedReplicatedCatalogShard struct {
	descriptor ReplicatedShardDescriptor
	manifest   uint32
	shard      uint32
}

// NewSnapshotWithReplicatedMetadata constructs one immutable generation with
// optional RF3 serving coordinates. It uses the same current catalog format;
// replicated_shards is an optional field, not a second protocol generation.
func NewSnapshotWithReplicatedMetadata(
	config distribution.ClusterConfig,
	endpoints map[distribution.EndpointID]string,
	generation uint64,
	indexes []IndexDescriptor,
	statistics []queryplanner.TableStatistics,
	replicated []ReplicatedShardDescriptor,
) (*Snapshot, error) {
	return NewSnapshotWithReplicatedTableMetadata(
		config, endpoints, generation, indexes, statistics, replicated, nil,
	)
}

// NewSnapshotWithReplicatedTableMetadata constructs one immutable catalog
// generation with exact RF3 coordinates and optional base-table profiles.
// There is one current grammar: replicated_tables is an optional field in the
// same catalog document, not a parallel format or compatibility mode.
func NewSnapshotWithReplicatedTableMetadata(
	config distribution.ClusterConfig,
	endpoints map[distribution.EndpointID]string,
	generation uint64,
	indexes []IndexDescriptor,
	statistics []queryplanner.TableStatistics,
	replicated []ReplicatedShardDescriptor,
	tables []ReplicatedTableProfile,
	declarations ...[]ReplicatedTableDeclaration,
) (*Snapshot, error) {
	snapshot, err := NewSnapshotWithPlannerMetadata(
		config, endpoints, generation, indexes, statistics,
	)
	if err != nil {
		return nil, err
	}
	if err := snapshot.attachReplicatedMetadata(replicated); err != nil {
		return nil, err
	}
	if err := snapshot.attachReplicatedTableProfiles(tables); err != nil {
		return nil, err
	}
	if len(declarations) > 1 {
		return nil, &CatalogError{Reason: "multiple table declaration sets"}
	}
	if len(declarations) == 1 {
		if err := snapshot.attachReplicatedTableDeclarations(declarations[0]); err != nil {
			return nil, err
		}
	}
	if err := snapshot.attachDurableRequestLedgerRangesFromDescriptors(replicated); err != nil {
		return nil, err
	}
	return snapshot, nil
}

func (snapshot *Snapshot) attachReplicatedMetadata(
	descriptors []ReplicatedShardDescriptor,
) error {
	if snapshot == nil || uint64(len(descriptors)) > uint64(^uint32(0)) ||
		len(descriptors) > maxCatalogBytes/(ServingReplicaCount+1) {
		return &CatalogError{Reason: "replicated shard directory exceeds its bound"}
	}
	if len(descriptors) == 0 {
		return nil
	}
	unresolved := make([]unresolvedReplicatedCatalogShard, len(descriptors))
	groups := make(map[raftmember.GroupKey]struct{}, len(descriptors))
	positions := make(map[replicatedCatalogPosition]struct{}, len(descriptors))
	for ordinal := range descriptors {
		descriptor := descriptors[ordinal]
		if !validReplicatedCatalogGroup(descriptor.Group) ||
			descriptor.Distribution == "" || descriptor.Shard == "" ||
			descriptor.AllocationGeneration == 0 || !descriptor.Command.Valid() ||
			descriptor.RangeIdentity == (replication.Digest{}) ||
			descriptor.LineageDigest == (replication.Digest{}) ||
			descriptor.ForwardingRuleDigest == (replication.Digest{}) ||
			len(descriptor.Replicas) != ServingReplicaCount || !descriptor.SplitOrigin.valid(descriptor) {
			return &CatalogError{Reason: "replicated shard has an invalid RF3 identity"}
		}
		manifestOrdinal, manifest := snapshot.manifestOrdinal(descriptor.Distribution)
		if manifest == nil {
			return &CatalogError{Reason: fmt.Sprintf(
				"replicated shard references unknown distribution %q", descriptor.Distribution,
			)}
		}
		shardOrdinal, metadata := manifestShardOrdinal(manifest, descriptor.Shard)
		// A routing manifest can advance for a different shard. Keep this
		// allocation's actually applied command fence; never fabricate a
		// cluster-wide Raft transition from a catalog version increment.
		if shardOrdinal < 0 || metadata.AllocationGeneration != descriptor.AllocationGeneration ||
			metadata.LeaderCount != ServingReplicaCount ||
			descriptor.Command.OwnershipEpoch != uint64(metadata.Epoch) ||
			descriptor.Command.RoutingVersion > uint64(manifest.Version()) {
			return &CatalogError{Reason: fmt.Sprintf(
				"replicated shard %q/%q does not match one RF3 manifest allocation",
				descriptor.Distribution, descriptor.Shard,
			)}
		}
		position := replicatedCatalogPosition{
			distribution: descriptor.Distribution, shard: descriptor.Shard,
		}
		if _, duplicate := positions[position]; duplicate {
			return &CatalogError{Reason: "duplicate replicated shard position"}
		}
		positions[position] = struct{}{}
		if _, duplicate := groups[descriptor.Group]; duplicate {
			return &CatalogError{Reason: "duplicate replicated Raft group identity"}
		}
		groups[descriptor.Group] = struct{}{}
		for replicaOrdinal, replica := range descriptor.Replicas {
			manifestEndpoint, _ := manifest.ShardLeaderAt(shardOrdinal, replicaOrdinal)
			address, endpointExists := snapshot.endpoints[replica.Endpoint]
			nativeAddress, nativeExists := snapshot.endpoints[replica.NativeEndpoint]
			controlAddress, controlExists := snapshot.endpoints[replica.ControlEndpoint]
			// The manifest leader at this ordinal must name this exact replica
			// by one of its manifest aliases (manifestEndpointNamesReplica);
			// its transport roles remain stored separately.
			if replica.Member == 0 || replica.Node == (rafttransport.NodeID{}) ||
				replica.StoreID == ([16]byte{}) || replica.NodeIncarnation == 0 ||
				replica.Endpoint == "" || replica.NativeEndpoint == "" || replica.ControlEndpoint == "" ||
				replica.NativeEndpoint == replica.Endpoint || replica.ControlEndpoint == replica.Endpoint ||
				replica.ControlEndpoint == replica.NativeEndpoint || !endpointExists || !nativeExists ||
				!controlExists || address == "" || nativeAddress == "" || controlAddress == "" ||
				address == nativeAddress || address == controlAddress || nativeAddress == controlAddress ||
				!replica.NamedByManifestEndpoint(manifestEndpoint) {
				return &CatalogError{Reason: fmt.Sprintf(
					"replicated shard %q/%q replica %d does not match its manifest endpoint",
					descriptor.Distribution, descriptor.Shard, replicaOrdinal,
				)}
			}
			for prior := 0; prior < replicaOrdinal; prior++ {
				if descriptor.Replicas[prior].Member == replica.Member ||
					descriptor.Replicas[prior].Endpoint == replica.Endpoint ||
					descriptor.Replicas[prior].NativeEndpoint == replica.NativeEndpoint ||
					descriptor.Replicas[prior].ControlEndpoint == replica.ControlEndpoint {
					return &CatalogError{Reason: "replicated shard repeats a member or endpoint"}
				}
			}
		}
		if target := descriptor.EnrolledTarget; target != nil {
			address, endpointExists := snapshot.endpoints[target.Endpoint]
			nativeAddress, nativeExists := snapshot.endpoints[target.NativeEndpoint]
			controlAddress, controlExists := snapshot.endpoints[target.ControlEndpoint]
			if target.Member == 0 || target.Node == (rafttransport.NodeID{}) ||
				target.StoreID == ([16]byte{}) || target.NodeIncarnation == 0 ||
				target.Endpoint == "" || target.NativeEndpoint == "" || target.ControlEndpoint == "" ||
				target.NativeEndpoint == target.Endpoint || target.ControlEndpoint == target.Endpoint ||
				target.ControlEndpoint == target.NativeEndpoint || !endpointExists || !nativeExists ||
				!controlExists || address == "" || nativeAddress == "" || controlAddress == "" ||
				address == nativeAddress || address == controlAddress || nativeAddress == controlAddress {
				return &CatalogError{Reason: fmt.Sprintf(
					"replicated shard %q/%q has an invalid enrolled membership target",
					descriptor.Distribution, descriptor.Shard,
				)}
			}
			for _, replica := range descriptor.Replicas {
				if replica.Member == target.Member || replica.Node == target.Node ||
					replica.StoreID == target.StoreID || replica.Endpoint == target.Endpoint ||
					replica.NativeEndpoint == target.NativeEndpoint ||
					replica.ControlEndpoint == target.ControlEndpoint {
					return &CatalogError{Reason: "enrolled membership target repeats a serving identity or endpoint"}
				}
			}
		}
		if source := descriptor.RetiringSource; source != nil {
			if descriptor.EnrolledTarget != nil {
				return &CatalogError{Reason: "replicated shard cannot retain both an enrolled target and retiring source"}
			}
			address, endpointExists := snapshot.endpoints[source.Endpoint]
			nativeAddress, nativeExists := snapshot.endpoints[source.NativeEndpoint]
			controlAddress, controlExists := snapshot.endpoints[source.ControlEndpoint]
			if source.Member == 0 || source.Node == (rafttransport.NodeID{}) ||
				source.StoreID == ([16]byte{}) || source.NodeIncarnation == 0 ||
				source.Endpoint == "" || source.NativeEndpoint == "" || source.ControlEndpoint == "" ||
				source.NativeEndpoint == source.Endpoint || source.ControlEndpoint == source.Endpoint ||
				source.ControlEndpoint == source.NativeEndpoint || !endpointExists || !nativeExists ||
				!controlExists || address == "" || nativeAddress == "" || controlAddress == "" ||
				address == nativeAddress || address == controlAddress || nativeAddress == controlAddress {
				return &CatalogError{Reason: "replicated shard has an invalid retiring source"}
			}
			for _, replica := range descriptor.Replicas {
				if replica.Member == source.Member || replica.Node == source.Node ||
					replica.StoreID == source.StoreID || replica.Endpoint == source.Endpoint ||
					replica.NativeEndpoint == source.NativeEndpoint ||
					replica.ControlEndpoint == source.ControlEndpoint {
					return &CatalogError{Reason: "retiring source repeats a serving identity or endpoint"}
				}
			}
		}
		unresolved[ordinal] = unresolvedReplicatedCatalogShard{
			descriptor: descriptor, manifest: uint32(manifestOrdinal), shard: uint32(shardOrdinal),
		}
	}
	slices.SortFunc(unresolved, func(left, right unresolvedReplicatedCatalogShard) int {
		if left.manifest != right.manifest {
			return int(left.manifest) - int(right.manifest)
		}
		return int(left.shard) - int(right.shard)
	})
	replicas := make([]ReplicatedEndpoint, 0, len(unresolved)*(ServingReplicaCount+1))
	shards := make([]replicatedCatalogShard, len(unresolved))
	for ordinal := range unresolved {
		entry := &unresolved[ordinal]
		base := len(replicas)
		for _, replica := range entry.descriptor.Replicas {
			replicas = append(replicas, ReplicatedEndpoint{
				Member: replica.Member, Node: replica.Node, StoreID: replica.StoreID,
				NodeIncarnation: replica.NodeIncarnation,
				Endpoint:        string(replica.Endpoint),
				DataAddress:     snapshot.endpoints[replica.Endpoint],
				NativeEndpoint:  string(replica.NativeEndpoint),
				Address:         snapshot.endpoints[replica.NativeEndpoint],
				ControlEndpoint: string(replica.ControlEndpoint),
				ControlAddress:  snapshot.endpoints[replica.ControlEndpoint],
			})
		}
		if target := entry.descriptor.EnrolledTarget; target != nil {
			replicas = append(replicas, ReplicatedEndpoint{
				Member: target.Member, Node: target.Node, StoreID: target.StoreID,
				NodeIncarnation: target.NodeIncarnation,
				Endpoint:        string(target.Endpoint),
				DataAddress:     snapshot.endpoints[target.Endpoint],
				NativeEndpoint:  string(target.NativeEndpoint),
				Address:         snapshot.endpoints[target.NativeEndpoint],
				ControlEndpoint: string(target.ControlEndpoint),
				ControlAddress:  snapshot.endpoints[target.ControlEndpoint],
			})
		} else if source := entry.descriptor.RetiringSource; source != nil {
			replicas = append(replicas, ReplicatedEndpoint{
				Member: source.Member, Node: source.Node, StoreID: source.StoreID,
				NodeIncarnation: source.NodeIncarnation,
				Endpoint:        string(source.Endpoint),
				DataAddress:     snapshot.endpoints[source.Endpoint],
				NativeEndpoint:  string(source.NativeEndpoint),
				Address:         snapshot.endpoints[source.NativeEndpoint],
				ControlEndpoint: string(source.ControlEndpoint),
				ControlAddress:  snapshot.endpoints[source.ControlEndpoint],
			})
		}
		shards[ordinal] = replicatedCatalogShard{
			group: entry.descriptor.Group, allocation: entry.descriptor.AllocationGeneration,
			command:          entry.descriptor.Command,
			logicalSchema:    entry.descriptor.LogicalSchemaDigest,
			rangeIdentity:    entry.descriptor.RangeIdentity,
			lineageDigest:    entry.descriptor.LineageDigest,
			forwardingDigest: entry.descriptor.ForwardingRuleDigest,
			replicaBase:      uint32(base), manifest: entry.manifest, shard: entry.shard,
			replicaCount:      uint8(len(entry.descriptor.Replicas)),
			hasEnrolledTarget: entry.descriptor.EnrolledTarget != nil,
			hasRetiringSource: entry.descriptor.RetiringSource != nil,
			splitOrigin:       entry.descriptor.SplitOrigin.clone(),
		}
	}
	snapshot.replicatedShards = shards
	snapshot.replicatedReplicas = replicas
	return nil
}

type replicatedCatalogPosition struct {
	distribution distribution.DistributionName
	shard        distribution.ShardID
}

func validReplicatedCatalogGroup(group raftmember.GroupKey) bool {
	return group.ClusterID != ([16]byte{}) && group.ClusterIncarnation != ([16]byte{}) &&
		group.TopologyRecoveryEpoch != 0 && group.ShardIncarnation != ([16]byte{}) &&
		group.GroupID != ([16]byte{})
}

func (snapshot *Snapshot) manifestOrdinal(
	distributionName distribution.DistributionName,
) (int, *distribution.Manifest) {
	if snapshot == nil {
		return -1, nil
	}
	for ordinal, manifest := range snapshot.config.Manifests {
		if manifest.Distribution() == distributionName {
			return ordinal, manifest
		}
	}
	return -1, nil
}

func manifestShardOrdinal(
	manifest *distribution.Manifest,
	shard distribution.ShardID,
) (int, distribution.ShardMetadata) {
	if manifest == nil {
		return -1, distribution.ShardMetadata{}
	}
	for ordinal := 0; ordinal < manifest.ShardCount(); ordinal++ {
		metadata, _ := manifest.ShardMetadataAt(ordinal)
		if metadata.ID == shard {
			return ordinal, metadata
		}
	}
	return -1, distribution.ShardMetadata{}
}

func (snapshot *Snapshot) replicatedShardAt(
	distributionName distribution.DistributionName,
	shardID distribution.ShardID,
) (replicatedCatalogShard, bool) {
	manifestOrdinal, manifest := snapshot.manifestOrdinal(distributionName)
	shardOrdinal, _ := manifestShardOrdinal(manifest, shardID)
	if manifestOrdinal < 0 || shardOrdinal < 0 {
		return replicatedCatalogShard{}, false
	}
	targetManifest, targetShard := uint32(manifestOrdinal), uint32(shardOrdinal)
	ordinal, found := slices.BinarySearchFunc(
		snapshot.replicatedShards,
		replicatedCatalogShard{manifest: targetManifest, shard: targetShard},
		func(left, right replicatedCatalogShard) int {
			if left.manifest != right.manifest {
				return int(left.manifest) - int(right.manifest)
			}
			return int(left.shard) - int(right.shard)
		},
	)
	if !found {
		return replicatedCatalogShard{}, false
	}
	return snapshot.replicatedShards[ordinal], true
}

// ResolveReplicatedRoute resolves one RF3 shard into caller-owned workspace.
// Supplying capacity for ServingReplicaCount makes the lookup allocation-free.
func (snapshot *Snapshot) ResolveReplicatedRoute(
	distributionName distribution.DistributionName,
	shardID distribution.ShardID,
	dst []ReplicatedEndpoint,
) (ReplicatedRoute, bool) {
	entry, ok := snapshot.replicatedShardAt(distributionName, shardID)
	if !ok || int(entry.replicaCount) != ServingReplicaCount ||
		int(entry.replicaBase)+int(entry.replicaCount) > len(snapshot.replicatedReplicas) {
		return ReplicatedRoute{}, false
	}
	dst = append(dst[:0], snapshot.replicatedReplicas[int(entry.replicaBase):int(entry.replicaBase)+int(entry.replicaCount)]...)
	dst = dst[:len(dst):len(dst)]
	route := ReplicatedRoute{
		Distribution: distributionName, Shard: shardID,
		Group: entry.group, AllocationGeneration: uint64(entry.allocation),
		Command: entry.command, LogicalSchemaDigest: entry.logicalSchema, RangeIdentity: entry.rangeIdentity,
		LineageDigest: entry.lineageDigest, ForwardingRuleDigest: entry.forwardingDigest,
		Replicas: dst,
	}
	route = snapshot.withTransitionDiscovery(route, entry)
	return route, true
}

// withTransitionDiscovery keeps the one catalog-certified transition member
// reachable for leader discovery without adding it to the serving RF3.
func (snapshot *Snapshot) withTransitionDiscovery(route ReplicatedRoute, entry replicatedCatalogShard) ReplicatedRoute {
	if snapshot == nil || (!entry.hasEnrolledTarget && !entry.hasRetiringSource) ||
		entry.hasEnrolledTarget && entry.hasRetiringSource {
		return route
	}
	index := int(entry.replicaBase) + int(entry.replicaCount)
	if index >= len(snapshot.replicatedReplicas) {
		return route
	}
	route.discoveryReplica = snapshot.replicatedReplicas[index]
	route.hasDiscoveryReplica = true
	return route
}

// ReplicatedRouteCount reports the complete catalog RF3 inventory, including
// reserved control relations that need not appear in a user routing manifest.
func (snapshot *Snapshot) ReplicatedRouteCount() int {
	if snapshot == nil {
		return 0
	}
	return len(snapshot.replicatedShards)
}

// ReplicatedRouteAt returns route i into caller-owned replica workspace. It is
// the bounded inventory seam used by cluster backup; callers must consume
// every ordinal rather than selecting user-visible tables.
func (snapshot *Snapshot) ReplicatedRouteAt(index int, dst []ReplicatedEndpoint) (ReplicatedRoute, bool) {
	if snapshot == nil || index < 0 || index >= len(snapshot.replicatedShards) {
		return ReplicatedRoute{}, false
	}
	return snapshot.replicatedRouteFromEntry(snapshot.replicatedShards[index], dst)
}

// Use catalog-owned names so routes survive a streamed recipe page turn.
func (snapshot *Snapshot) replicatedRouteFromEntry(entry replicatedCatalogShard, dst []ReplicatedEndpoint) (ReplicatedRoute, bool) {
	if int(entry.manifest) >= len(snapshot.config.Manifests) ||
		int(entry.replicaCount) != ServingReplicaCount ||
		int(entry.replicaBase)+int(entry.replicaCount) > len(snapshot.replicatedReplicas) {
		return ReplicatedRoute{}, false
	}
	manifest := snapshot.config.Manifests[entry.manifest]
	metadata, ok := manifest.ShardMetadataAt(int(entry.shard))
	if !ok {
		return ReplicatedRoute{}, false
	}
	dst = append(dst[:0], snapshot.replicatedReplicas[int(entry.replicaBase):int(entry.replicaBase)+int(entry.replicaCount)]...)
	dst = dst[:len(dst):len(dst)]
	route := ReplicatedRoute{Distribution: manifest.Distribution(), Shard: metadata.ID, Group: entry.group,
		AllocationGeneration: uint64(entry.allocation), Command: entry.command, LogicalSchemaDigest: entry.logicalSchema,
		RangeIdentity: entry.rangeIdentity, LineageDigest: entry.lineageDigest,
		ForwardingRuleDigest: entry.forwardingDigest, Replicas: dst}
	return snapshot.withTransitionDiscovery(route, entry), true
}

// ResolveReplicatedMembershipRoute resolves the active serving RF3 together
// with its optional control-only transition replica. An enrolled replacement
// or retiring source stays outside the serving slice, so data operations
// cannot select it. Supplying capacity for ServingReplicaCount keeps the
// lookup allocation-free; the optional endpoint is returned by value.
func (snapshot *Snapshot) ResolveReplicatedMembershipRoute(
	distributionName distribution.DistributionName,
	shardID distribution.ShardID,
	dst []ReplicatedEndpoint,
) (ReplicatedMembershipRoute, bool) {
	entry, ok := snapshot.replicatedShardAt(distributionName, shardID)
	if !ok || int(entry.replicaCount) != ServingReplicaCount {
		return ReplicatedMembershipRoute{}, false
	}
	end := int(entry.replicaBase) + int(entry.replicaCount)
	if entry.hasEnrolledTarget && entry.hasRetiringSource {
		return ReplicatedMembershipRoute{}, false
	}
	if (entry.hasEnrolledTarget || entry.hasRetiringSource) && end >= len(snapshot.replicatedReplicas) {
		return ReplicatedMembershipRoute{}, false
	}
	dst = append(dst[:0], snapshot.replicatedReplicas[int(entry.replicaBase):end]...)
	dst = dst[:len(dst):len(dst)]
	result := ReplicatedMembershipRoute{Serving: ReplicatedRoute{
		Distribution: distributionName, Shard: shardID,
		Group: entry.group, AllocationGeneration: uint64(entry.allocation),
		Command: entry.command, LogicalSchemaDigest: entry.logicalSchema, RangeIdentity: entry.rangeIdentity,
		LineageDigest: entry.lineageDigest, ForwardingRuleDigest: entry.forwardingDigest,
		Replicas: dst,
	}}
	if entry.hasEnrolledTarget {
		result.EnrolledTarget = snapshot.replicatedReplicas[end]
		result.HasEnrolledTarget = true
	} else if entry.hasRetiringSource {
		result.RetiringSource = snapshot.replicatedReplicas[end]
	}
	if !validReplicatedMembershipRoute(result) {
		return ReplicatedMembershipRoute{}, false
	}
	return result, true
}

// ReplicatedMetadataBytes reports the retained compact RF3 directory and
// endpoint arena. Endpoint string bytes are owned by Snapshot.endpoints and
// are therefore not counted twice.
func (snapshot *Snapshot) ReplicatedMetadataBytes() uint64 {
	if snapshot == nil {
		return 0
	}
	return retainedReplicatedMetadataBytes(
		snapshot.replicatedShards,
		snapshot.replicatedReplicas,
		snapshot.replicatedTables,
	)
}

func (snapshot *Snapshot) replicatedDescriptors() []ReplicatedShardDescriptor {
	if snapshot == nil || len(snapshot.replicatedShards) == 0 {
		return nil
	}
	descriptors := make([]ReplicatedShardDescriptor, len(snapshot.replicatedShards))
	for ordinal, entry := range snapshot.replicatedShards {
		manifest := snapshot.config.Manifests[entry.manifest]
		metadata, _ := manifest.ShardMetadataAt(int(entry.shard))
		descriptor := ReplicatedShardDescriptor{
			Distribution: manifest.Distribution(), Shard: metadata.ID,
			Group: entry.group, AllocationGeneration: entry.allocation,
			Command: entry.command, LogicalSchemaDigest: entry.logicalSchema, RangeIdentity: entry.rangeIdentity,
			LineageDigest: entry.lineageDigest, ForwardingRuleDigest: entry.forwardingDigest,
			Replicas:    make([]ReplicatedReplicaDescriptor, entry.replicaCount),
			SplitOrigin: entry.splitOrigin.clone(),
		}
		for replicaOrdinal := range descriptor.Replicas {
			descriptor.Replicas[replicaOrdinal] = ReplicatedReplicaDescriptor{
				Member:          snapshot.replicatedReplicas[int(entry.replicaBase)+replicaOrdinal].Member,
				Node:            snapshot.replicatedReplicas[int(entry.replicaBase)+replicaOrdinal].Node,
				StoreID:         snapshot.replicatedReplicas[int(entry.replicaBase)+replicaOrdinal].StoreID,
				NodeIncarnation: snapshot.replicatedReplicas[int(entry.replicaBase)+replicaOrdinal].NodeIncarnation,
				Endpoint:        distribution.EndpointID(snapshot.replicatedReplicas[int(entry.replicaBase)+replicaOrdinal].Endpoint),
				NativeEndpoint: distribution.EndpointID(
					snapshot.replicatedReplicas[int(entry.replicaBase)+replicaOrdinal].NativeEndpoint,
				),
				ControlEndpoint: distribution.EndpointID(
					snapshot.replicatedReplicas[int(entry.replicaBase)+replicaOrdinal].ControlEndpoint,
				),
			}
		}
		if entry.hasEnrolledTarget {
			targetOrdinal := int(entry.replicaBase) + int(entry.replicaCount)
			if targetOrdinal >= len(snapshot.replicatedReplicas) {
				return nil
			}
			target := snapshot.replicatedReplicas[targetOrdinal]
			descriptor.EnrolledTarget = &ReplicatedReplicaDescriptor{
				Member: target.Member, Node: target.Node, StoreID: target.StoreID,
				NodeIncarnation: target.NodeIncarnation,
				Endpoint:        distribution.EndpointID(target.Endpoint),
				NativeEndpoint:  distribution.EndpointID(target.NativeEndpoint),
				ControlEndpoint: distribution.EndpointID(target.ControlEndpoint),
			}
		} else if entry.hasRetiringSource {
			sourceOrdinal := int(entry.replicaBase) + int(entry.replicaCount)
			if sourceOrdinal >= len(snapshot.replicatedReplicas) {
				return nil
			}
			source := snapshot.replicatedReplicas[sourceOrdinal]
			descriptor.RetiringSource = &ReplicatedReplicaDescriptor{
				Member: source.Member, Node: source.Node, StoreID: source.StoreID,
				NodeIncarnation: source.NodeIncarnation,
				Endpoint:        distribution.EndpointID(source.Endpoint),
				NativeEndpoint:  distribution.EndpointID(source.NativeEndpoint),
				ControlEndpoint: distribution.EndpointID(source.ControlEndpoint),
			}
		}
		descriptors[ordinal] = descriptor
	}
	if snapshot.durableRequestLedgerTopology != nil {
		for _, value := range snapshot.durableRequestLedgerTopology.Ranges {
			for ordinal := range descriptors {
				if descriptors[ordinal].Distribution == value.Route.Distribution &&
					descriptors[ordinal].Shard == value.Route.Shard {
					descriptors[ordinal].RequestLedgerRanges = append(
						descriptors[ordinal].RequestLedgerRanges,
						DurableRequestLedgerRangeDescriptor{
							Start: value.Start, End: value.End, Identity: value.Identity,
						},
					)
					break
				}
			}
		}
	}
	return descriptors
}

// ReplicatedShardDescriptors returns a detached cold control-plane directory.
// It is intended for startup/configuration certification, never hot routing.
func (snapshot *Snapshot) ReplicatedShardDescriptors() []ReplicatedShardDescriptor {
	if snapshot == nil {
		return nil
	}
	return snapshot.replicatedDescriptors()
}
