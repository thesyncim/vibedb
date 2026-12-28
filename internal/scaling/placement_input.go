package scaling

import (
	"bytes"
	"cmp"
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/autosplit"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
)

type demandKey struct {
	group   raftmember.GroupKey
	ordinal uint8
}

type nodeIdentity struct {
	node        rafttransport.NodeID
	incarnation uint64
}

func validatePlacementInput(input PlacementInput) error {
	if input.Snapshot == nil || !input.Request.Valid() || len(input.Nodes) == 0 ||
		len(input.Nodes) > gateway.MaxScalingNodes || len(input.Demands) > MaxPlacementCandidates ||
		len(input.InFlight) > gateway.MaxScalingMovesPerIntent {
		return ErrInvalidPlacementInput
	}
	// DesiredNodeCount is resolved to an immutable target set by the
	// controller before this stateless planner runs. Accepting it without
	// targets would make a valid-looking request silently depend on an
	// unbounded directory scan and could choose a different node on retry.
	if input.Request.Kind == gateway.ScalingScaleOut && len(input.Request.Targets) == 0 {
		return ErrInvalidPlacementInput
	}
	if input.Snapshot.Generation() == 0 {
		return ErrInvalidPlacementInput
	}
	if input.Request.MaxMoves == 0 || input.Request.MaxMoves > gateway.MaxScalingMovesPerIntent {
		return ErrInvalidPlacementInput
	}
	if input.Policy.MaxProjectedPressurePPM > 1_000_000 || input.Policy.MinImprovementPPM > 1_000_000 {
		return ErrInvalidPlacementInput
	}
	return nil
}

func prepareNodes(input []gateway.NodeRecord) ([]gateway.NodeRecord, map[nodeIdentity]int, map[rafttransport.NodeID]struct{}, []int, error) {
	nodes := slices.Clone(input)
	byIdentity := make(map[nodeIdentity]int, len(nodes))
	nodeIDs := make(map[rafttransport.NodeID]struct{}, len(nodes))
	order := make([]int, len(nodes))
	for index := range nodes {
		if !nodes[index].Valid() {
			return nil, nil, nil, nil, fmt.Errorf("%w: node %d is invalid", ErrInvalidPlacementInput, index)
		}
		key := nodeIdentity{node: nodes[index].NodeID, incarnation: nodes[index].Incarnation}
		if _, duplicate := byIdentity[key]; duplicate {
			return nil, nil, nil, nil, fmt.Errorf("%w: duplicate node identity", ErrInvalidPlacementInput)
		}
		byIdentity[key] = index
		nodeIDs[nodes[index].NodeID] = struct{}{}
		order[index] = index
	}
	slices.SortFunc(order, func(left, right int) int {
		if result := bytes.Compare(nodes[left].NodeID[:], nodes[right].NodeID[:]); result != 0 {
			return result
		}
		return cmp.Compare(nodes[left].Incarnation, nodes[right].Incarnation)
	})
	return nodes, byIdentity, nodeIDs, order, nil
}

func prepareDemands(input []ReplicaDemand, generation uint64) (map[demandKey]ReplicaDemand, error) {
	if len(input) == 0 {
		return nil, nil
	}
	result := make(map[demandKey]ReplicaDemand, len(input))
	for _, demand := range input {
		if !validGroup(demand.Group) || demand.ReplicaOrdinal >= gateway.ServingReplicaCount ||
			demand.CatalogGeneration != generation || demand.KnownEmpty &&
			(!zeroCapacityVector(demand.Demand) || demand.MigrationBytes != 0) {
			return nil, fmt.Errorf("%w: invalid replica demand key", ErrInvalidPlacementInput)
		}
		if !demand.KnownEmpty && (demand.Demand[autosplit.ResourceLiveBytes] == 0 || demand.MigrationBytes == 0) {
			return nil, fmt.Errorf("%w: replica demand lacks measured storage or migration bytes", ErrInvalidPlacementInput)
		}
		key := demandKey{group: demand.Group, ordinal: demand.ReplicaOrdinal}
		if _, duplicate := result[key]; duplicate {
			return nil, fmt.Errorf("%w: duplicate replica demand", ErrInvalidPlacementInput)
		}
		result[key] = demand
	}
	return result, nil
}

func prepareIntents(input []gateway.GroupEnrollmentIntent) (map[raftmember.GroupKey]gateway.GroupEnrollmentIntent, error) {
	result := make(map[raftmember.GroupKey]gateway.GroupEnrollmentIntent, len(input))
	for _, intent := range input {
		if !intent.Valid() {
			return nil, fmt.Errorf("%w: invalid enrollment intent", ErrInvalidPlacementInput)
		}
		// Terminal rows are durable history, not active reservations. A
		// directory can retain more than one completed or cancelled row for a group;
		// only the active state participates in admission and uniqueness.
		if intent.State == gateway.EnrollmentComplete || intent.State == gateway.EnrollmentCancelled {
			continue
		}
		if _, duplicate := result[intent.Group]; duplicate {
			return nil, fmt.Errorf("%w: duplicate in-flight group", ErrInvalidPlacementInput)
		}
		result[intent.Group] = intent
	}
	return result, nil
}

func inFlightMatchesSnapshot(intent gateway.GroupEnrollmentIntent, snapshot *gateway.Snapshot) bool {
	if intent.CatalogGeneration > snapshot.Generation() {
		return false
	}
	var replicas [gateway.ServingReplicaCount]gateway.ReplicatedEndpoint
	route, ok := snapshot.ResolveReplicatedMembershipRoute(intent.Distribution, intent.Shard, replicas[:0])
	if !ok || route.Serving.Group != intent.Group ||
		route.Serving.AllocationGeneration != uint64(intent.AllocationGeneration) ||
		int(intent.ReplicaOrdinal) >= len(route.Serving.Replicas) ||
		!enrollmentFenceCompatible(intent, route.Serving.Command) {
		return false
	}
	source := route.Serving.Replicas[intent.ReplicaOrdinal]
	if enrollmentEndpointMatches(source, intent.Source) {
		for _, replica := range route.Serving.Replicas {
			if replica.Member == intent.Target.Member || replica.Node == intent.Target.Node || replica.StoreID == intent.Target.StoreID {
				return false
			}
		}
		if intent.State == gateway.EnrollmentEnrolled || intent.State == gateway.EnrollmentMoving {
			// Enrollment itself advances the global head. Its certified descriptor
			// remains usable through unrelated publications. Once the move changes
			// this group, keep its target unavailable until terminal reconciliation
			// rather than charge the old source demand to a changed serving roster.
			return gateway.EnrollmentReceiptMatchesSnapshot(intent, snapshot)
		}
		if route.HasEnrolledTarget {
			return false
		}
		roster, descriptor, digestOK := gateway.ReplicatedInitialMembershipDigests(snapshot, intent.Group)
		return digestOK && roster == intent.ExpectedRosterDigest && descriptor == intent.ExpectedDescriptorDigest
	}
	// ReplicaSetVersion is the Raft configuration index, so it leaves the
	// value captured at reservation as soon as the first configuration
	// commits. A published removal then advances ownership, routing, and
	// route generation by one and serves the target in the source ordinal.
	return intent.State == gateway.EnrollmentMoving && !route.HasEnrolledTarget &&
		enrollmentEndpointMatches(source, intent.Target) &&
		!routeContainsIdentity(route, intent.Source) &&
		postRemoveCommand(intent.ExpectedCommand, route.Serving.Command)
}

func enrollmentEndpointMatches(replica gateway.ReplicatedEndpoint, identity gateway.ReplicaIdentity) bool {
	return replica.Member == identity.Member && replica.Node == identity.Node &&
		replica.NodeIncarnation == identity.NodeIncarnation && replica.StoreID == identity.StoreID &&
		replica.Endpoint == string(identity.Endpoint) && replica.NativeEndpoint == string(identity.NativeEndpoint) &&
		replica.ControlEndpoint == string(identity.ControlEndpoint)
}

func routeContainsIdentity(route gateway.ReplicatedMembershipRoute, identity gateway.ReplicaIdentity) bool {
	for _, replica := range route.Serving.Replicas {
		if replica.Member == identity.Member || replica.Node == identity.Node || replica.StoreID == identity.StoreID {
			return true
		}
	}
	return false
}

func enrollmentFenceCompatible(intent gateway.GroupEnrollmentIntent, command raftservice.CommandFence) bool {
	expected := intent.ExpectedCommand
	if command == expected {
		return true
	}
	if intent.State != gateway.EnrollmentEnrolled && intent.State != gateway.EnrollmentMoving {
		return false
	}
	if command.ActivePolicyGeneration != expected.ActivePolicyGeneration ||
		command.ProtectionEpoch != expected.ProtectionEpoch ||
		command.SchemaGeneration != expected.SchemaGeneration ||
		command.RelationManifestDigest != expected.RelationManifestDigest ||
		command.ReplicaSetVersion < expected.ReplicaSetVersion {
		return false
	}
	epochsHeld := command.OwnershipEpoch == expected.OwnershipEpoch &&
		command.RoutingVersion == expected.RoutingVersion &&
		command.RouteGeneration == expected.RouteGeneration
	return epochsHeld || postRemoveCommand(expected, command)
}

func postRemoveCommand(expected, command raftservice.CommandFence) bool {
	return command.ReplicaSetVersion > expected.ReplicaSetVersion &&
		command.ActivePolicyGeneration == expected.ActivePolicyGeneration &&
		command.ProtectionEpoch == expected.ProtectionEpoch &&
		command.SchemaGeneration == expected.SchemaGeneration &&
		command.RelationManifestDigest == expected.RelationManifestDigest &&
		expected.OwnershipEpoch != ^uint64(0) && expected.RoutingVersion != ^uint64(0) &&
		expected.RouteGeneration != ^uint64(0) &&
		command.OwnershipEpoch == expected.OwnershipEpoch+1 &&
		command.RoutingVersion == expected.RoutingVersion+1 &&
		command.RouteGeneration == expected.RouteGeneration+1
}

// staleEnrollmentDetail keeps the planner's durable identity and the current
// route fence together in one bounded diagnostic.  A stale enrollment must
// remain a hard blocker; this context only records which exact values failed
// the authenticated comparison so a caller can reconcile the retained row or
// receipt instead of guessing from an aggregate blocker.
func staleEnrollmentDetail(intent gateway.GroupEnrollmentIntent, snapshot *gateway.Snapshot) string {
	detail := fmt.Sprintf("in-flight enrollment has no matching group fence in the current catalog cut: intent=%x state=%d move=%x expected_catalog_generation=%d current_catalog_generation=%d expected_allocation=%d",
		intent.IntentID, intent.State, intent.MoveOperationID, intent.CatalogGeneration,
		snapshotGeneration(snapshot), intent.AllocationGeneration)
	if snapshot == nil {
		return detail + " route=unavailable"
	}
	route, ok := snapshot.ResolveReplicatedMembershipRoute(intent.Distribution, intent.Shard, nil)
	if !ok {
		return detail + " route=unavailable"
	}
	command := route.Serving.Command
	detail += fmt.Sprintf(" route_group=%v route_allocation=%d route_command_digest=%x expected_command_digest=%x route_command=(replica_set=%d policy=%d protection=%d ownership=%d schema=%d routing=%d generation=%d) expected_command=(replica_set=%d policy=%d protection=%d ownership=%d schema=%d routing=%d generation=%d) enrolled_target=%t",
		route.Serving.Group, route.Serving.AllocationGeneration,
		gateway.DigestCommandFence(command), gateway.DigestCommandFence(intent.ExpectedCommand),
		command.ReplicaSetVersion, command.ActivePolicyGeneration, command.ProtectionEpoch,
		command.OwnershipEpoch, command.SchemaGeneration, command.RoutingVersion, command.RouteGeneration,
		intent.ExpectedCommand.ReplicaSetVersion, intent.ExpectedCommand.ActivePolicyGeneration,
		intent.ExpectedCommand.ProtectionEpoch, intent.ExpectedCommand.OwnershipEpoch,
		intent.ExpectedCommand.SchemaGeneration, intent.ExpectedCommand.RoutingVersion, intent.ExpectedCommand.RouteGeneration,
		route.HasEnrolledTarget)
	if int(intent.ReplicaOrdinal) >= len(route.Serving.Replicas) {
		return detail + fmt.Sprintf(" source_ordinal=%d current_source=unavailable", intent.ReplicaOrdinal)
	}
	source := route.Serving.Replicas[int(intent.ReplicaOrdinal)]
	detail += fmt.Sprintf(" source_ordinal=%d expected_source=%d/%x/%d/%x current_source=%d/%x/%d/%x target=%d/%x/%d/%x",
		intent.ReplicaOrdinal, intent.Source.Member, intent.Source.Node, intent.Source.NodeIncarnation, intent.Source.StoreID,
		source.Member, source.Node, source.NodeIncarnation, source.StoreID,
		intent.Target.Member, intent.Target.Node, intent.Target.NodeIncarnation, intent.Target.StoreID)
	return detail
}

func snapshotGeneration(snapshot *gateway.Snapshot) uint64 {
	if snapshot == nil {
		return 0
	}
	return snapshot.Generation()
}

func prepareDrain(
	drain gateway.NodeReference,
	nodes []gateway.NodeRecord,
	byIdentity map[nodeIdentity]int,
	nodeIDs map[rafttransport.NodeID]struct{},
	generation uint64,
	plan *PlacementPlan,
) bool {
	index, found := byIdentity[nodeIdentity{node: drain.NodeID, incarnation: drain.Incarnation}]
	if !found {
		code := BlockerMissingNode
		detail := "requested drain node is absent from the directory"
		if _, hasNode := nodeIDs[drain.NodeID]; hasNode {
			code = BlockerStaleIncarnation
			detail = "requested drain incarnation differs from the directory"
		}
		plan.addBlocker(PlacementBlocker{Code: code, Detail: detail, Node: drain.NodeID, Revision: latestNodeRevision(nodes, drain.NodeID)})
		return false
	}
	node := nodes[index]
	if node.CatalogGeneration != generation {
		plan.addBlocker(PlacementBlocker{Code: BlockerStaleGeneration, Detail: "drain node evidence is from another catalog generation", Node: drain.NodeID, Revision: node.Revision})
		return false
	}
	if node.Lifecycle != gateway.NodeDraining {
		plan.addBlocker(PlacementBlocker{Code: BlockerInvalidLifecycle, Detail: "evacuation requires the node to be durably Draining", Node: drain.NodeID, Revision: node.Revision})
		return false
	}
	return true
}

func validGroup(group raftmember.GroupKey) bool {
	return group.ClusterID != ([16]byte{}) && group.ClusterIncarnation != ([16]byte{}) &&
		group.TopologyRecoveryEpoch != 0 && group.ShardIncarnation != ([16]byte{}) &&
		group.GroupID != ([16]byte{})
}

func zeroCapacityVector(vector autosplit.CapacityVector) bool {
	for resource := range autosplit.ResourceCount {
		if vector[resource] != 0 {
			return false
		}
	}
	return true
}
