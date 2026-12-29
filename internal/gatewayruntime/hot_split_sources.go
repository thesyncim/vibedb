package gatewayruntime

import (
	"bytes"
	"fmt"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/hotshard"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibekit/bytemap"
)

// This is a startup inventory bound, not a per-request target limit.
// The canonical manifest also has an independent four MiB byte bound.
const maxGatewaySplitSources = 4096

type persistedGatewaySplitSource struct {
	ClusterID              [16]byte                                   `json:"cluster_id"`
	ClusterIncarnation     [16]byte                                   `json:"cluster_incarnation"`
	TopologyRecoveryEpoch  uint64                                     `json:"topology_recovery_epoch"`
	ShardIncarnation       [16]byte                                   `json:"shard_incarnation"`
	GroupID                [16]byte                                   `json:"group_id"`
	SchemaGeneration       uint64                                     `json:"schema_generation"`
	RelationManifestDigest [32]byte                                   `json:"relation_manifest_digest"`
	Table                  string                                     `json:"table"`
	SQL                    clusterdriver.ReplicatedShardStoreIdentity `json:"sql"`
	Placement              persistedGatewaySplitPlacement             `json:"placement"`
	LocalIndexes           []persistedGatewaySplitIndex               `json:"local_indexes,omitempty"`
	Template               persistedGatewaySplitTemplate              `json:"template"`
	Replicas               []persistedGatewaySplitReplica             `json:"replicas"`
	// DescendantRoots opts a root source into catalog-derived descendant
	// sources whose per-node child roots nest beneath this entry's child
	// roots. Only an operator knows that every replica node runs the shared
	// node-log lane the shard requires for dynamic children; absent refuses.
	DescendantRoots string `json:"descendant_roots,omitempty"`
}

// gatewaySplitDescendantRootsNested is the only DescendantRoots value.
const gatewaySplitDescendantRootsNested = "nested"

type persistedGatewaySplitPlacement struct {
	Format        uint16   `json:"format"`
	ShardKeys     []string `json:"shard_keys"`
	TupleVersion  uint16   `json:"tuple_version"`
	MapperVersion uint16   `json:"mapper_version"`
	RangeStart    [8]byte  `json:"range_start"`
	RangeEnd      [8]byte  `json:"range_end"`
	RangeEndMax   bool     `json:"range_end_max"`
}

func (p persistedGatewaySplitPlacement) open() clusterdriver.ReplicatedPlacementProfile {
	return clusterdriver.ReplicatedPlacementProfile{Format: p.Format, ShardKeys: slices.Clone(p.ShardKeys), TupleVersion: distribution.TupleVersion(p.TupleVersion), MapperVersion: distribution.MapperVersion(p.MapperVersion),
		Range: distribution.KeyRange{Start: p.RangeStart, End: distribution.KeyspaceEnd{Point: p.RangeEnd, Max: p.RangeEndMax}}}
}

type persistedGatewaySplitIndex struct {
	Name  string   `json:"name"`
	Paths []string `json:"paths"`
}

type persistedGatewaySplitReplica struct {
	Node      string `json:"node"`
	ChildRoot string `json:"child_root"`
}

type gatewaySplitSource struct {
	Group                  raftmember.GroupKey
	SchemaGeneration       uint64
	RelationManifestDigest [32]byte
	LogicalSchemaDigest    replication.Digest
	Table                  string
	SQL                    clusterdriver.ReplicatedShardStoreIdentity
	LocalIndexes           []store.IndexDefinition
	Placement              clusterdriver.ReplicatedPlacementProfile
	Template               persistedGatewaySplitTemplate
	Replicas               [gateway.ServingReplicaCount]gatewaySplitReplica
	NestedDescendants      bool
}

// Registrations for an existing version must match every provisioning
// field, including replica order and the presence of optional lists.
func (s *gatewaySplitSource) equal(other gatewaySplitSource) bool {
	return s.Group == other.Group && s.SchemaGeneration == other.SchemaGeneration &&
		s.RelationManifestDigest == other.RelationManifestDigest && s.LogicalSchemaDigest == other.LogicalSchemaDigest &&
		s.Table == other.Table && s.Replicas == other.Replicas && s.NestedDescendants == other.NestedDescendants &&
		s.SQL.Equal(other.SQL) && (s.SQL.UserPrimaryKeys == nil) == (other.SQL.UserPrimaryKeys == nil) &&
		(s.SQL.Relations == nil) == (other.SQL.Relations == nil) && s.Placement.Equal(other.Placement) &&
		(s.Placement.ShardKeys == nil) == (other.Placement.ShardKeys == nil) &&
		s.Template.equal(other.Template) && (s.LocalIndexes == nil) == (other.LocalIndexes == nil) &&
		slices.EqualFunc(s.LocalIndexes, other.LocalIndexes, func(a, b store.IndexDefinition) bool {
			return a.Name == b.Name && a.Unique == b.Unique && a.Kind == b.Kind && equalPresentSlice(a.Paths, b.Paths)
		})
}

func (t persistedGatewaySplitTemplate) equal(other persistedGatewaySplitTemplate) bool {
	return t.MaxSessions == other.MaxSessions && t.RetryWindow == other.RetryWindow && t.TxnLimits == other.TxnLimits &&
		t.Format == other.Format && equalPresentSlice(t.ShardKeys, other.ShardKeys) &&
		t.MaxBatchDocuments == other.MaxBatchDocuments && t.MaxBatchBytes == other.MaxBatchBytes &&
		t.TupleVersion == other.TupleVersion && t.MapperVersion == other.MapperVersion
}

type gatewaySplitReplica struct {
	Node     rafttransport.NodeID
	Root     string
	Snapshot string
}

func openGatewaySplitSources(encoded []persistedGatewaySplitSource, endpoints []gateway.ReplicatedEndpoint) ([]gatewaySplitSource, error) {
	if len(encoded) > maxGatewaySplitSources {
		return nil, errGatewayReplicaControlManifest
	}
	sources := make([]gatewaySplitSource, len(encoded))
	seen := newGroupKeyTable[struct{}](len(encoded))
	for i, entry := range encoded {
		source := gatewaySplitSource{Group: raftmember.GroupKey{
			ClusterID: entry.ClusterID, ClusterIncarnation: entry.ClusterIncarnation,
			TopologyRecoveryEpoch: entry.TopologyRecoveryEpoch, ShardIncarnation: entry.ShardIncarnation, GroupID: entry.GroupID},
			SchemaGeneration: entry.SchemaGeneration, RelationManifestDigest: entry.RelationManifestDigest,
			Table: entry.Table, Template: entry.Template, SQL: entry.SQL, Placement: entry.Placement.open(),
			NestedDescendants: entry.DescendantRoots == gatewaySplitDescendantRootsNested}
		if entry.DescendantRoots != "" && !source.NestedDescendants || entry.ClusterID == ([16]byte{}) || entry.ClusterIncarnation == ([16]byte{}) ||
			entry.TopologyRecoveryEpoch == 0 || entry.ShardIncarnation == ([16]byte{}) || entry.GroupID == ([16]byte{}) ||
			entry.SchemaGeneration == 0 || entry.RelationManifestDigest == ([32]byte{}) || entry.Table == "" ||
			!validGatewaySplitTemplate(entry.Template) || len(entry.Replicas) != gateway.ServingReplicaCount {
			return nil, errGatewayReplicaControlManifest
		}
		if len(entry.LocalIndexes) > 4096 || !gatewaySplitSourceSQLIdentityMatches(source) {
			return nil, errGatewayReplicaControlManifest
		}
		source.SQL = source.SQL.Clone()
		logical, err := clusterdriver.ReplicatedRelationManifestDigest(source.SQL)
		if err != nil {
			return nil, errGatewayReplicaControlManifest
		}
		source.LogicalSchemaDigest = replication.Digest(logical)
		source.LocalIndexes = make([]store.IndexDefinition, len(entry.LocalIndexes))
		for j, index := range entry.LocalIndexes {
			source.LocalIndexes[j] = store.IndexDefinition{Name: strings.Clone(index.Name), Paths: slices.Clone(index.Paths)}
			if _, err := store.CompileExactIndex(source.LocalIndexes[j]); err != nil {
				return nil, errGatewayReplicaControlManifest
			}
		}
		if !gatewaySplitSourcePlacementMatches(source) {
			return nil, errGatewayReplicaControlManifest
		}
		machine, err := clusterdriver.ReplicatedSchemaManifest(source.SQL, source.Placement, source.LocalIndexes)
		if err != nil || machine != source.RelationManifestDigest {
			return nil, errGatewayReplicaControlManifest
		}
		if _, duplicate := seen.get(source.Group); duplicate {
			return nil, errGatewayReplicaControlManifest
		}
		seen.put(source.Group, struct{}{})
		for j, replica := range entry.Replicas {
			node, err := parseGatewayReplicaNode(replica.Node)
			if err != nil || !validGatewaySplitRoot(replica.ChildRoot) ||
				j > 0 && bytes.Compare(source.Replicas[j-1].Node[:], node[:]) >= 0 {
				return nil, errGatewayReplicaControlManifest
			}
			_, found := slices.BinarySearchFunc(endpoints, node, func(endpoint gateway.ReplicatedEndpoint, node rafttransport.NodeID) int {
				return bytes.Compare(endpoint.Node[:], node[:])
			})
			if !found {
				return nil, errGatewayReplicaControlManifest
			}
			source.Replicas[j] = gatewaySplitReplica{Node: node, Root: replica.ChildRoot}
		}
		sources[i] = source
	}
	return sources, nil
}

type distTableProfiles struct {
	dist     distribution.DistributionName
	profiles []gateway.ReplicatedTableProfile
}

// Explicit inventories select exact group/schema authorities. No
// first-request learning, local authority synthesis, or fallback is permitted.
func gatewayHotSplitSources(manifest gatewayReplicaControlManifest, catalog *gateway.Snapshot) (groupKeyTable[gatewaySplitSource], error) {
	if catalog == nil || len(manifest.Shards) == 0 || len(manifest.Shards) != len(manifest.SplitSnapshots) ||
		len(manifest.SplitSources) > maxGatewaySplitSources {
		return groupKeyTable[gatewaySplitSource]{}, hotshard.ErrInvalidPressureCut
	}
	endpoints := newNodeIDTable[gatewaySplitReplica](len(manifest.Shards))
	for i, endpoint := range manifest.Shards {
		if _, duplicate := endpoints.get(endpoint.Node); duplicate {
			return groupKeyTable[gatewaySplitSource]{}, hotshard.ErrInvalidPressureCut
		}
		replica := gatewaySplitReplica{Node: endpoint.Node, Snapshot: manifest.SplitSnapshots[i]}
		endpoints.put(endpoint.Node, replica)
	}
	sources := manifest.SplitSources
	descriptors := catalog.ReplicatedShardDescriptors()
	profiles := catalog.ReplicatedTableProfiles()
	byGroup := newGroupKeyTable[gateway.ReplicatedShardDescriptor](len(descriptors))
	for _, descriptor := range descriptors {
		byGroup.put(descriptor.Group, descriptor)
	}
	byTable := bytemap.NewTable[gateway.ReplicatedTableProfile](len(profiles))
	var byDistribution []distTableProfiles
	for _, profile := range profiles {
		byTable.PutString(profile.Table, profile)
		placement, ok := catalog.Placement(profile.Table)
		if !ok {
			return groupKeyTable[gatewaySplitSource]{}, hotshard.ErrInvalidPressureCut
		}
		idx := -1
		for i := range byDistribution {
			if byDistribution[i].dist == placement.Distribution {
				idx = i
				break
			}
		}
		if idx >= 0 {
			byDistribution[idx].profiles = append(byDistribution[idx].profiles, profile)
		} else {
			byDistribution = append(byDistribution, distTableProfiles{
				dist:     placement.Distribution,
				profiles: []gateway.ReplicatedTableProfile{profile},
			})
		}
	}
	lookupProfiles := func(dist distribution.DistributionName) []gateway.ReplicatedTableProfile {
		for i := range byDistribution {
			if byDistribution[i].dist == dist {
				return byDistribution[i].profiles
			}
		}
		return nil
	}
	result := newGroupKeyTable[gatewaySplitSource](len(sources))
	// A node-local root cannot authorize two independent source groups.
	roots := make([]gatewaySplitReplica, 0, len(sources)*gateway.ServingReplicaCount)
	for _, source := range sources {
		logical, err := clusterdriver.ReplicatedRelationManifestDigest(source.SQL)
		if err != nil {
			return groupKeyTable[gatewaySplitSource]{}, fmt.Errorf("%w: source %x SQL schema: %v", hotshard.ErrInvalidPressureCut, source.Group.GroupID, err)
		}
		source.LogicalSchemaDigest = replication.Digest(logical)
		descriptor, found := byGroup.get(source.Group)
		profile, tableFound := byTable.GetString(source.Table)
		placement, placed := catalog.Placement(source.Table)
		if !found || !tableFound || !placed || placement.Distribution != descriptor.Distribution ||
			len(placement.Columns) < 1 || len(placement.Columns) > distribution.KeyspaceWidth ||
			!slices.Equal(placement.Columns, source.Template.ShardKeys) ||
			!gatewaySplitSourceMatches(source, descriptor, profile) || !validGatewaySplitTemplate(source.Template) ||
			len(descriptor.Replicas) != gateway.ServingReplicaCount {
			return groupKeyTable[gatewaySplitSource]{}, fmt.Errorf("%w: source %x catalog %d group/schema placement", hotshard.ErrInvalidPressureCut, source.Group.GroupID, catalog.Generation())
		}
		if !gatewaySplitSourceSQLIdentityMatches(source) || !gatewaySplitSourceProfilesMatch(source, lookupProfiles(descriptor.Distribution)) || source.SQL.Binding.Distribution != string(descriptor.Distribution) ||
			source.SQL.Binding.Shard != string(descriptor.Shard) || source.SQL.Binding.AllocationGeneration != uint64(descriptor.AllocationGeneration) ||
			!slices.Equal(source.SQL.UserPrimaryKeys, profile.PrimaryKeys) || source.SQL.UserLimits.MaxKeyBytes != int(profile.MaxKeyBytes) ||
			source.SQL.UserLimits.MaxDocumentBytes != int(profile.MaxDocumentBytes) ||
			source.SQL.UserLimits.MaxBatchDocuments != source.Template.MaxBatchDocuments || source.SQL.UserLimits.MaxBatchBytes != source.Template.MaxBatchBytes {
			return groupKeyTable[gatewaySplitSource]{}, fmt.Errorf("%w: source %x SQL identity/profile", hotshard.ErrInvalidPressureCut, source.Group.GroupID)
		}
		manifest, manifestFound := catalog.Manifest(descriptor.Distribution)
		var sourceRange distribution.KeyRange
		matchedRange := false
		if manifestFound {
			for i := 0; i < manifest.ShardCount(); i++ {
				shard, _ := manifest.ShardMetadataAt(i)
				if shard.ID == descriptor.Shard && shard.AllocationGeneration == descriptor.AllocationGeneration {
					sourceRange, matchedRange = shard.Range, true
					break
				}
			}
		}
		if !matchedRange || !gatewaySplitSourceRetainedRangeMatches(source, descriptor, sourceRange) {
			return groupKeyTable[gatewaySplitSource]{}, fmt.Errorf("%w: source %x catalog %d retained range", hotshard.ErrInvalidPressureCut, source.Group.GroupID, catalog.Generation())
		}
		digest, err := clusterdriver.ReplicatedSchemaManifest(source.SQL, source.Placement, source.LocalIndexes)
		if err != nil || digest != source.RelationManifestDigest {
			return groupKeyTable[gatewaySplitSource]{}, fmt.Errorf("%w: source %x immutable schema digest: %v", hotshard.ErrInvalidPressureCut, source.Group.GroupID, err)
		}
		source.SQL = source.SQL.Clone()
		source.LocalIndexes = cloneGatewaySplitIndexes(source.LocalIndexes)
		if _, duplicate := result.get(source.Group); duplicate {
			return groupKeyTable[gatewaySplitSource]{}, hotshard.ErrInvalidPressureCut
		}
		for i, replica := range source.Replicas {
			for j := 0; j < i; j++ {
				if source.Replicas[j].Node == replica.Node {
					return groupKeyTable[gatewaySplitSource]{}, hotshard.ErrInvalidPressureCut
				}
			}
			endpoint, enrolled := endpoints.get(replica.Node)
			if !enrolled || !validGatewaySplitRoot(replica.Root) || !validGatewayReplicaAddress(endpoint.Snapshot) {
				return groupKeyTable[gatewaySplitSource]{}, hotshard.ErrInvalidPressureCut
			}
			// This catalog proves the immutable source schema, not current
			// placement. An operator may enroll child roots after a replica
			// move. buildChildTarget selects only the current catalog's exact
			// members; historical or unrelated enrolled roots grant no role.
			key := gatewaySplitReplica{Node: replica.Node, Root: replica.Root}
			if slices.Contains(roots, key) {
				return groupKeyTable[gatewaySplitSource]{}, hotshard.ErrInvalidPressureCut
			}
			roots = append(roots, key)
			source.Replicas[i].Snapshot = endpoint.Snapshot
		}
		result.put(source.Group, source)
	}
	return result, nil
}

func gatewaySplitSourcePlacementMatches(source gatewaySplitSource) bool {
	p, t := source.Placement, source.Template
	return p.Format == t.Format && slices.Equal(p.ShardKeys, t.ShardKeys) && uint16(p.TupleVersion) == t.TupleVersion && uint16(p.MapperVersion) == t.MapperVersion
}

func gatewaySplitSourceRetainedRangeMatches(source gatewaySplitSource, descriptor gateway.ReplicatedShardDescriptor, current distribution.KeyRange) bool {
	initial := source.Placement.Range
	if !gatewaySplitSourcePlacementMatches(source) || !initial.Contains(current.Start) ||
		!initial.End.Max && (current.End.Max || bytes.Compare(initial.End.Point[:], current.End.Point[:]) < 0) {
		return false
	}
	// The portable SQL schema may come from any valid physical replica of
	// this exact group. Its member and routing fields do not authorize a
	// child: the current catalog supplies every new child binding.
	if current == initial {
		return true
	}
	old, applied := source.SQL.Binding.Authority, descriptor.Command
	if applied.OwnershipEpoch < old.OwnershipEpoch || applied.RoutingVersion < old.RoutingVersion || applied.RouteGeneration < old.RouteGeneration ||
		applied.ActivePolicyGeneration < old.ActivePolicyGeneration || applied.ProtectionEpoch < old.ProtectionEpoch {
		return false
	}
	// A narrower live range is accepted only behind a later catalog-certified
	// ownership cut of this exact group. Its immutable validation range remains
	// untouched, so restart recomputes the same source machine schema.
	return applied.OwnershipEpoch > old.OwnershipEpoch && applied.RoutingVersion > old.RoutingVersion && applied.RouteGeneration > old.RouteGeneration
}

func cloneGatewaySplitIndexes(indexes []store.IndexDefinition) []store.IndexDefinition {
	owned := slices.Clone(indexes)
	for i := range owned {
		owned[i].Paths = slices.Clone(owned[i].Paths)
	}
	return owned
}

func gatewaySplitSourceSQLIdentityMatches(source gatewaySplitSource) bool {
	if _, err := clusterdriver.ReplicatedRelationManifestDigest(source.SQL); err != nil {
		return false
	}
	binding := source.SQL.Binding
	return source.Group == (raftmember.GroupKey{ClusterID: binding.ClusterID, ClusterIncarnation: binding.ClusterIncarnation,
		TopologyRecoveryEpoch: binding.TopologyRecoveryEpoch, ShardIncarnation: binding.ShardIncarnation, GroupID: binding.GroupID}) &&
		source.SQL.UserTable == source.Table && source.SQL.RelationSchemaGeneration == source.SchemaGeneration
}

func gatewaySplitSourceMatches(source gatewaySplitSource, descriptor gateway.ReplicatedShardDescriptor, profile gateway.ReplicatedTableProfile) bool {
	return source.Group == descriptor.Group && source.SchemaGeneration == descriptor.Command.SchemaGeneration &&
		source.SchemaGeneration == profile.SchemaGeneration && source.RelationManifestDigest == descriptor.Command.RelationManifestDigest &&
		source.LogicalSchemaDigest == descriptor.LogicalSchemaDigest && source.LogicalSchemaDigest == profile.LogicalSchemaDigest &&
		source.Table == profile.Table && profile.Relation == 1
}

// Public colocated index profiles do not create a second base table. Every
// advertised relation must still belong to the authenticated full SQL bundle;
// indexing by its canonical relation slot bounds startup work by bundle size.
func gatewaySplitSourceProfilesMatch(source gatewaySplitSource, profiles []gateway.ReplicatedTableProfile) bool {
	if len(profiles) == 0 || len(profiles) > len(source.SQL.Relations) {
		return false
	}
	base := 0
	for _, profile := range profiles {
		if profile.Relation == 0 || int(profile.Relation) > len(source.SQL.Relations) {
			return false
		}
		relation := source.SQL.Relations[int(profile.Relation)-1]
		if relation.Relation != uint16(profile.Relation) || relation.Table != profile.Table ||
			profile.SchemaGeneration != source.SchemaGeneration || profile.LogicalSchemaDigest != source.LogicalSchemaDigest ||
			relation.Limits.MaxKeyBytes != int(profile.MaxKeyBytes) || relation.Limits.MaxDocumentBytes != int(profile.MaxDocumentBytes) {
			return false
		}
		if profile.Relation == 1 {
			if relation.Kind != clusterdriver.ReplicatedShardRelationJSON || !slices.Equal(profile.PrimaryKeys, source.SQL.UserPrimaryKeys) {
				return false
			}
			base++
		} else if relation.Kind != clusterdriver.ReplicatedShardRelationGlobalIndex {
			return false
		}
	}
	return base == 1
}
