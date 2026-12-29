package splitcontroller

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash"
	"math"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/autosplit"
	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store"
)

// Plan binds one source catalog generation, exact split geometry, and every
// non-retained child to its final SQL/Raft identity. It is immutable after
// construction.
type Plan struct {
	partitioner     *rangesplit.Partitioner
	sourceManifest  *distribution.Manifest
	targetManifest  *distribution.Manifest
	source          autosplit.SourceIdentity
	children        [autosplit.MaxSplitChildren]autosplit.SplitChildIdentity
	leaderCounts    [autosplit.MaxSplitChildren]uint16
	childCount      uint8
	retained        uint8
	current         uint64
	next            uint64
	originCurrent   uint64
	originNext      uint64
	targets         [autosplit.MaxSplitChildren]ChildTarget
	indexRelations  []clusterdriver.ReplicatedShardRelationIdentity
	relationDigest  [sha256.Size]byte
	operation       OperationID
	sourceAuthority *PlanSourceAuthority
}

// PlanSourceAuthority separates the source's applied Raft fence from the
// catalog CAS generation. Schema retains the original immutable validation
// profile; later applied ownership fences do not rewrite that profile.
type PlanSourceAuthority struct {
	Group               raftmember.GroupKey      `json:"group"`
	Command             raftservice.CommandFence `json:"command"`
	LogicalSchemaDigest replication.Digest       `json:"logical_schema_digest"`
	Schema              PlanSourceSchema         `json:"schema"`
}

type PlanSourceSchema struct {
	SQL          clusterdriver.ReplicatedShardStoreIdentity
	Placement    clusterdriver.ReplicatedPlacementProfile
	LocalIndexes []store.IndexDefinition
}

// OperationID is the fixed byte-native idempotency identity of one exact split
// geometry and catalog CAS. The immutable plan digest separately binds the
// prepared runtime set, preventing a retry from changing those coordinates.
type OperationID [sha256.Size]byte

// NewPlan validates the complete cold control-plane intent before any source
// capture or destination work begins.
func NewPlan(
	current *gateway.Snapshot,
	split *autosplit.SplitPlan,
	partitioner *rangesplit.Partitioner,
	targets []ChildTarget,
	sourceSchema ...PlanSourceSchema,
) (*Plan, error) {
	if current == nil || split == nil {
		return nil, ErrInvalidPlan
	}
	sourceManifest, ok := current.Manifest(split.Source.Distribution)
	if !ok {
		return nil, ErrInvalidPlan
	}
	var authority *PlanSourceAuthority
	var endpoints [gateway.ServingReplicaCount]gateway.ReplicatedEndpoint
	if sourceRoute, replicated := current.ResolveReplicatedRoute(
		split.Source.Distribution, split.Source.Shard, endpoints[:0],
	); replicated {
		if len(sourceRoute.Replicas) != gateway.ServingReplicaCount || len(sourceSchema) != 1 {
			return nil, ErrInvalidPlan
		}
		// newPlan takes the detached copy for both admission and recovery.
		authority = &PlanSourceAuthority{
			Group: sourceRoute.Group, Command: sourceRoute.Command,
			LogicalSchemaDigest: sourceRoute.LogicalSchemaDigest, Schema: sourceSchema[0],
		}
		for index := range targets {
			target := &targets[index]
			if target.Authority.ActivePolicyGeneration != sourceRoute.Command.ActivePolicyGeneration ||
				target.Authority.ProtectionEpoch != sourceRoute.Command.ProtectionEpoch ||
				target.Authority.SchemaGeneration != sourceRoute.Command.SchemaGeneration {
				return nil, ErrInvalidPlan
			}
		}
	} else if len(sourceSchema) != 0 {
		return nil, ErrInvalidPlan
	}
	return newPlan(
		sourceManifest, current.Generation(), split, partitioner, targets, authority,
	)
}

// RecoverPlan reconstructs the immutable plan against either the exact source
// catalog generation or its already-published successor. After publication it
// collapses the authenticated child sequence back into the one original source
// descriptor, then re-runs the normal manifest and target-identity validation.
// The caller still retains split and targets. No old catalog snapshot is needed.
func RecoverPlan(
	current *gateway.Snapshot,
	sourceGeneration uint64,
	split *autosplit.SplitPlan,
	partitioner *rangesplit.Partitioner,
	targets []ChildTarget,
	retainedAuthority ...PlanSourceAuthority,
) (*Plan, error) {
	if current == nil || split == nil || sourceGeneration == math.MaxUint64 {
		return nil, ErrInvalidPlan
	}
	switch current.Generation() {
	case sourceGeneration:
		var schema []PlanSourceSchema
		if len(retainedAuthority) == 1 {
			schema = []PlanSourceSchema{retainedAuthority[0].Schema}
		}
		plan, err := NewPlan(current, split, partitioner, targets, schema...)
		if err != nil {
			return nil, err
		}
		if len(retainedAuthority) > 1 || len(retainedAuthority) == 1 && (plan.sourceAuthority == nil || !samePlanSourceAuthority(*plan.sourceAuthority, retainedAuthority[0])) {
			return nil, ErrTopologyConflict
		}
		return plan, nil
	case sourceGeneration + 1:
		target, ok := current.Manifest(split.Source.Distribution)
		if !ok || split.Manifest() == nil {
			return nil, ErrTopologyConflict
		}
		source, err := reconstructSourceManifest(split)
		if err != nil {
			return nil, err
		}
		if partitioner == nil ||
			partitioner.ValidatePublishedManifestTransition(source, target) != nil {
			return nil, ErrTopologyConflict
		}
		var authority *PlanSourceAuthority
		if len(retainedAuthority) > 1 {
			return nil, ErrInvalidPlan
		}
		if len(retainedAuthority) == 1 {
			value := retainedAuthority[0]
			authority = &value
		}
		var endpoints [gateway.ServingReplicaCount]gateway.ReplicatedEndpoint
		retained, retainedOK := split.ChildIdentity(int(split.RetainedChild))
		if route, replicated := current.ResolveReplicatedRoute(split.Source.Distribution, split.Source.Shard, endpoints[:0]); replicated {
			if !retainedOK || !authority.matchesPublishedRoute(
				&route, uint64(retained.OwnershipEpoch), uint64(split.Manifest().Version()), sourceGeneration+1,
			) {
				return nil, ErrTopologyConflict
			}
		} else if authority != nil {
			return nil, ErrTopologyConflict
		}
		return newPlan(source, sourceGeneration, split, partitioner, targets, authority)
	default:
		return nil, ErrTopologyConflict
	}
}

// Publication advances just the ownership and routing coordinates. All
// other command fields must match the admitted source fence exactly.
func (a *PlanSourceAuthority) matchesPublishedRoute(
	route *gateway.ReplicatedRoute, ownership, routing, generation uint64,
) bool {
	if a == nil || route.Group != a.Group || route.LogicalSchemaDigest != a.LogicalSchemaDigest {
		return false
	}
	expected := a.Command
	expected.OwnershipEpoch = ownership
	expected.RoutingVersion = routing
	expected.RouteGeneration = generation
	return route.Command == expected
}

func newPlan(
	sourceManifest *distribution.Manifest,
	sourceGeneration uint64,
	split *autosplit.SplitPlan,
	partitioner *rangesplit.Partitioner,
	targets []ChildTarget,
	authority *PlanSourceAuthority,
) (*Plan, error) {
	if sourceManifest == nil || split == nil || split.Manifest() == nil || partitioner == nil ||
		sourceGeneration == math.MaxUint64 || split.ChildCount < 2 ||
		split.ChildCount > autosplit.MaxSplitChildren ||
		split.RetainedChild >= split.ChildCount ||
		len(targets) != int(split.ChildCount)-1 {
		return nil, ErrInvalidPlan
	}
	if sourceManifest.Version() == ^distribution.RoutingVersion(0) ||
		split.Manifest().Version() != sourceManifest.Version()+1 ||
		partitioner.Digest() == ([32]byte{}) {
		return nil, ErrInvalidPlan
	}
	digest, err := rangesplit.SplitPlanDigest(split)
	if err != nil || digest != partitioner.GeometryDigest() ||
		partitioner.ValidateManifestTransition(sourceManifest, split.Manifest()) != nil {
		return nil, errors.Join(ErrInvalidPlan, err)
	}
	if authority != nil {
		partitioner, err = partitioner.BindSourceFence(rangesplit.TailSourceCoordinates{
			OwnershipEpoch:  authority.Command.OwnershipEpoch,
			RoutingVersion:  authority.Command.RoutingVersion,
			RouteGeneration: authority.Command.RouteGeneration,
		}, sourceGeneration+1)
		if err != nil {
			return nil, errors.Join(ErrInvalidPlan, err)
		}
	}

	plan := &Plan{
		partitioner:    partitioner,
		sourceManifest: sourceManifest, targetManifest: split.Manifest(),
		source:     cloneSourceIdentity(split.Source),
		childCount: split.ChildCount, retained: split.RetainedChild,
		current: sourceGeneration, next: sourceGeneration + 1,
		originCurrent: sourceGeneration, originNext: sourceGeneration + 1,
	}
	if authority != nil {
		copy := *authority
		copy.Schema = clonePlanSourceSchema(authority.Schema)
		plan.sourceAuthority = &copy
	}
	for child := 0; child < int(split.ChildCount); child++ {
		identity, identityOK := split.ChildIdentity(child)
		descriptor, descriptorOK := split.Child(child)
		if !identityOK || !descriptorOK || len(descriptor.Leaders) == 0 ||
			len(descriptor.Leaders) > math.MaxUint16 {
			return nil, ErrInvalidPlan
		}
		identity.Shard = distribution.ShardID(strings.Clone(string(identity.Shard)))
		plan.children[child] = identity
		plan.leaderCounts[child] = uint16(len(descriptor.Leaders))
	}
	var seen [autosplit.MaxSplitChildren]bool
	var relationTemplate []clusterdriver.ReplicatedShardRelationIdentity
	for index := range targets {
		target := cloneChildTarget(targets[index])
		child := int(target.Child)
		descriptor, childOK := split.ChildIdentity(child)
		leader, leaderOK := split.ChildLeader(child, 0)
		if !childOK || descriptor.Retained || seen[child] || target.ReplicaSetVersion == 0 ||
			target.RelationManifestDigest == ([sha256.Size]byte{}) ||
			!leaderOK || target.Endpoint != leader ||
			!validChildReplicaTargets(split, child, target) ||
			target.WAL.Distribution != string(split.Source.Distribution) ||
			target.WAL.Shard != string(descriptor.Shard) ||
			target.WAL.AllocationGeneration != uint64(descriptor.AllocationGeneration) ||
			target.SQL.LogID == ([16]byte{}) ||
			target.SQL.UserTable != partitioner.TableName() {
			return nil, ErrInvalidPlan
		}
		planned, bindingErr := raftmember.BindingForNewWAL(
			target.WAL, target.TopologyRecoveryEpoch, target.Authority,
		)
		if bindingErr != nil || planned != target.SQL.Binding ||
			!validPreparedChildReplicas(descriptor, partitioner.TableName(), target) ||
			target.Authority.OwnershipEpoch != uint64(descriptor.OwnershipEpoch) ||
			target.Authority.RoutingVersion != uint64(split.Manifest().Version()) ||
			target.Authority.RouteGeneration != plan.next {
			return nil, errors.Join(ErrInvalidPlan, bindingErr)
		}
		if len(target.SQL.Relations) != 0 {
			if relationTemplate == nil {
				// cloneChildTarget already detached the SQL relation slice.
				relationTemplate = target.SQL.Relations
			} else if !sameSplitRelationPlacement(relationTemplate, target.SQL.Relations) {
				return nil, ErrInvalidPlan
			}
		} else if relationTemplate != nil {
			return nil, ErrInvalidPlan
		}
		seen[child] = true
		plan.targets[child] = target
	}
	for child := range plan.childCount {
		if plan.children[child].Retained == seen[child] {
			return nil, ErrInvalidPlan
		}
		if child == plan.retained || authority != nil {
			continue
		}
		digest := plan.targets[child].RelationManifestDigest
		if plan.relationDigest != ([sha256.Size]byte{}) && digest != plan.relationDigest {
			return nil, ErrInvalidPlan
		}
		plan.relationDigest = digest
	}
	if authority != nil {
		if !authority.Command.Valid() ||
			authority.Command.OwnershipEpoch != uint64(split.Source.OwnershipEpoch) || authority.Command.RoutingVersion > uint64(split.Source.RoutingVersion) {
			return nil, ErrInvalidPlan
		}
		plan.relationDigest = authority.Command.RelationManifestDigest
		if err := plan.validateReplicatedSourceSchema(); err != nil {
			return nil, err
		}
		for child := uint8(0); child < plan.childCount; child++ {
			if child != plan.retained {
				if err := plan.validateReplicatedChildSchema(plan.targets[child]); err != nil {
					return nil, err
				}
			}
		}
	}
	if err := plan.bindRelationBundle(relationTemplate); err != nil {
		return nil, err
	}
	plan.operation = plan.computeOperationID()
	return plan, nil
}

// OperationID returns the exact stable identity reconstructed on controller
// restart. It contains no process-local pointer or text-key identity.
func (p *Plan) OperationID() OperationID {
	if p == nil {
		return OperationID{}
	}
	return p.operation
}

func (plan *Plan) computeOperationID() OperationID {
	digestWriter := sha256.New()
	_, _ = digestWriter.Write([]byte("vibedb/splitcontroller/operation\x00"))
	digest := plan.partitioner.GeometryDigest()
	_, _ = digestWriter.Write(digest[:])
	writeSplitOperationUint64(digestWriter, plan.planSourceGeneration())
	writeSplitOperationUint64(digestWriter, plan.planTargetRouteGeneration())
	_, _ = digestWriter.Write([]byte{plan.childCount, plan.retained})
	var result OperationID
	copy(result[:], digestWriter.Sum(nil))
	return result
}

// OperationIDForSplit fixes the operation namespace before preparing child
// paths, WAL identities or SQL stores. It cannot depend on those derived
// coordinates without introducing a hash/path cycle. Admission binds their
// full immutable plan digest before any split action is executed.
func OperationIDForSplit(sourceGeneration uint64, split *autosplit.SplitPlan, partitioner *rangesplit.Partitioner) (OperationID, error) {
	if sourceGeneration == 0 || sourceGeneration == math.MaxUint64 || split == nil || partitioner == nil ||
		split.ChildCount < 2 || split.ChildCount > autosplit.MaxSplitChildren || split.RetainedChild >= split.ChildCount {
		return OperationID{}, ErrInvalidPlan
	}
	digest, err := rangesplit.SplitPlanDigest(split)
	if err != nil || digest != partitioner.GeometryDigest() {
		return OperationID{}, errors.Join(err, ErrInvalidPlan)
	}
	return (&Plan{partitioner: partitioner, current: sourceGeneration, next: sourceGeneration + 1,
		childCount: split.ChildCount, retained: split.RetainedChild}).computeOperationID(), nil
}

func writeSplitOperationUint64(target hash.Hash, value uint64) {
	var raw [8]byte
	binary.LittleEndian.PutUint64(raw[:], value)
	_, _ = target.Write(raw[:])
}

func reconstructSourceManifest(split *autosplit.SplitPlan) (*distribution.Manifest, error) {
	if split == nil || split.Manifest() == nil || split.ChildCount < 2 ||
		split.ChildCount > autosplit.MaxSplitChildren || split.RetainedChild >= split.ChildCount ||
		split.Source.RoutingVersion == ^distribution.RoutingVersion(0) ||
		split.Manifest().Version() != split.Source.RoutingVersion+1 {
		return nil, ErrInvalidPlan
	}
	target := split.Manifest()
	var children [autosplit.MaxSplitChildren]autosplit.SplitChild
	for i := 0; i < int(split.ChildCount); i++ {
		child, ok := split.Child(i)
		if !ok {
			return nil, ErrTopologyConflict
		}
		children[i] = child
	}
	return buildSourceManifestFromChildren(target, split.Source, children[:split.ChildCount], ErrTopologyConflict)
}

func buildSourceManifestFromChildren(
	target *distribution.Manifest,
	source autosplit.SourceIdentity,
	children []autosplit.SplitChild,
	errSentinel error,
) (*distribution.Manifest, error) {
	start := findShardStartOrdinal(target, source.Range.Start)
	if start < 0 || start+len(children) > target.ShardCount() {
		return nil, errSentinel
	}
	var retainedLeaders []distribution.EndpointID
	for index, child := range children {
		shard, ok := target.ShardInfo(start + index)
		if !ok || shard.ID != child.Shard ||
			shard.AllocationGeneration != child.AllocationGeneration ||
			shard.Range != child.Range || shard.Epoch != child.OwnershipEpoch ||
			!slices.Equal(shard.Leaders, child.Leaders) {
			return nil, errSentinel
		}
		if child.Retained {
			retainedLeaders = child.Leaders
		}
	}
	if len(retainedLeaders) == 0 {
		return nil, errSentinel
	}
	shards := make([]distribution.Shard, 0, target.ShardCount()-len(children)+1)
	for ordinal := 0; ordinal < start; ordinal++ {
		shard, _ := target.ShardInfo(ordinal)
		shards = append(shards, shard)
	}
	shards = append(shards, distribution.Shard{
		ID: source.Shard, AllocationGeneration: source.AllocationGeneration,
		Range: source.Range, Leaders: retainedLeaders, Epoch: source.OwnershipEpoch,
	})
	for ordinal := start + len(children); ordinal < target.ShardCount(); ordinal++ {
		shard, _ := target.ShardInfo(ordinal)
		shards = append(shards, shard)
	}
	manifest, err := distribution.NewManifest(source.Distribution, source.RoutingVersion, shards)
	if err != nil {
		return nil, errors.Join(errSentinel, err)
	}
	return manifest, nil
}

// findShardStartOrdinal locates the shard starting at startPoint using O(log N)
// binary search over the manifest's sorted non-overlapping ranges.
func findShardStartOrdinal(manifest *distribution.Manifest, startPoint distribution.KeyspacePoint) int {
	lo, hi := 0, manifest.ShardCount()
	for lo < hi {
		mid := lo + (hi-lo)/2
		metadata, ok := manifest.ShardMetadataAt(mid)
		if !ok {
			return -1
		}
		cmp := distribution.ComparePoints(metadata.Range.Start, startPoint)
		switch {
		case cmp == 0:
			return mid
		case cmp < 0:
			lo = mid + 1
		default:
			hi = mid
		}
	}
	return -1
}

// CatalogGeneration returns the exact source generation and its only valid
// successor for this operation.
func (p *Plan) CatalogGeneration() (current, next uint64) {
	if p == nil {
		return 0, 0
	}
	return p.current, p.next
}

func (p *Plan) planSourceGeneration() uint64 {
	if p == nil {
		return 0
	}
	if p.originCurrent != 0 {
		return p.originCurrent
	}
	return p.current
}

func (p *Plan) planTargetRouteGeneration() uint64 {
	if p == nil {
		return 0
	}
	if p.originNext != 0 {
		return p.originNext
	}
	return p.next
}

func (p *Plan) sourceRouteGeneration() uint64 {
	if p == nil {
		return 0
	}
	if p.sourceAuthority != nil {
		return p.sourceAuthority.Command.RouteGeneration
	}
	return p.planSourceGeneration()
}

func cloneSourceIdentity(source autosplit.SourceIdentity) autosplit.SourceIdentity {
	source.Distribution = distribution.DistributionName(
		strings.Clone(string(source.Distribution)),
	)
	source.Shard = distribution.ShardID(strings.Clone(string(source.Shard)))
	return source
}
