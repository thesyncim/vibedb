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

type nodeIdentityEntry struct {
	key   nodeIdentity
	index int
}

type nodeLookup struct {
	nodes []gateway.NodeRecord
	stack [16]nodeIdentityEntry
	count int
	extra []nodeIdentityEntry
}

func (n *nodeLookup) lookup(node rafttransport.NodeID, incarnation uint64) (int, bool) {
	key := nodeIdentity{node: node, incarnation: incarnation}
	if n.extra != nil {
		lo, hi := 0, len(n.extra)
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			c := bytes.Compare(n.extra[mid].key.node[:], node[:])
			if c < 0 || (c == 0 && n.extra[mid].key.incarnation < incarnation) {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		if lo < len(n.extra) && n.extra[lo].key == key {
			return n.extra[lo].index, true
		}
		return 0, false
	}
	for i := 0; i < n.count; i++ {
		if n.stack[i].key == key {
			return n.stack[i].index, true
		}
	}
	return 0, false
}

func (n *nodeLookup) hasNode(node rafttransport.NodeID) bool {
	if n.extra != nil {
		lo, hi := 0, len(n.extra)
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			if bytes.Compare(n.extra[mid].key.node[:], node[:]) < 0 {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		return lo < len(n.extra) && n.extra[lo].key.node == node
	}
	for i := 0; i < n.count; i++ {
		if n.stack[i].key.node == node {
			return true
		}
	}
	return false
}

func hashDemandKey(group raftmember.GroupKey, ordinal uint8) uint64 {
	var h uint64 = 14695981039346656037
	const prime = 1099511628211
	for _, b := range group.GroupID {
		h ^= uint64(b)
		h *= prime
	}
	for _, b := range group.ShardIncarnation {
		h ^= uint64(b)
		h *= prime
	}
	h ^= group.TopologyRecoveryEpoch
	h *= prime
	h ^= uint64(ordinal)
	h *= prime
	return h ^ (h >> 33)
}

type demandTable struct {
	stack [128]int32 // index+1 into demands, 0 = empty
	slots []int32
}

func (t *demandTable) activeSlots() []int32 {
	if t.slots != nil {
		return t.slots
	}
	return t.stack[:]
}

func (t *demandTable) lookup(demands []ReplicaDemand, group raftmember.GroupKey, ordinal uint8) (ReplicaDemand, bool) {
	if len(demands) == 0 {
		return ReplicaDemand{}, false
	}
	slots := t.activeSlots()
	mask := uint64(len(slots) - 1)
	slot := hashDemandKey(group, ordinal) & mask
	for {
		entry := slots[slot]
		if entry == 0 {
			return ReplicaDemand{}, false
		}
		d := demands[entry-1]
		if d.Group == group && d.ReplicaOrdinal == ordinal {
			return d, true
		}
		slot = (slot + 1) & mask
	}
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

func prepareNodes(input []gateway.NodeRecord) ([]gateway.NodeRecord, nodeLookup, []int, error) {
	nodes := input
	var lookup nodeLookup
	lookup.nodes = nodes
	var order []int
	if len(nodes) <= len(lookup.stack) {
		var orderStack [16]int
		order = orderStack[:len(nodes)]
	} else {
		order = make([]int, len(nodes))
	}
	if len(nodes) > len(lookup.stack) {
		lookup.extra = make([]nodeIdentityEntry, len(nodes))
	}
	for index := range nodes {
		if !nodes[index].Valid() {
			return nil, nodeLookup{}, nil, fmt.Errorf("%w: node %d is invalid", ErrInvalidPlacementInput, index)
		}
		key := nodeIdentity{node: nodes[index].NodeID, incarnation: nodes[index].Incarnation}
		if lookup.extra != nil {
			lookup.extra[index] = nodeIdentityEntry{key: key, index: index}
		} else {
			for prior := 0; prior < lookup.count; prior++ {
				if lookup.stack[prior].key == key {
					return nil, nodeLookup{}, nil, fmt.Errorf("%w: duplicate node identity", ErrInvalidPlacementInput)
				}
			}
			lookup.stack[lookup.count] = nodeIdentityEntry{key: key, index: index}
			lookup.count++
		}
		order[index] = index
	}
	if lookup.extra != nil {
		slices.SortFunc(lookup.extra, func(a, b nodeIdentityEntry) int {
			if c := bytes.Compare(a.key.node[:], b.key.node[:]); c != 0 {
				return c
			}
			return cmp.Compare(a.key.incarnation, b.key.incarnation)
		})
		for i := 1; i < len(lookup.extra); i++ {
			if lookup.extra[i].key == lookup.extra[i-1].key {
				return nil, nodeLookup{}, nil, fmt.Errorf("%w: duplicate node identity", ErrInvalidPlacementInput)
			}
		}
		for i := range lookup.extra {
			order[i] = lookup.extra[i].index
		}
		return nodes, lookup, order, nil
	}
	slices.SortFunc(order, func(left, right int) int {
		if result := bytes.Compare(nodes[left].NodeID[:], nodes[right].NodeID[:]); result != 0 {
			return result
		}
		return cmp.Compare(nodes[left].Incarnation, nodes[right].Incarnation)
	})
	return nodes, lookup, order, nil
}

func prepareDemands(input []ReplicaDemand, generation uint64) (demandTable, error) {
	var table demandTable
	if len(input) == 0 {
		return table, nil
	}
	need := len(input) * 2
	if need > len(table.stack) {
		capSize := 256
		for capSize < need {
			capSize <<= 1
		}
		table.slots = make([]int32, capSize)
	}
	slots := table.activeSlots()
	mask := uint64(len(slots) - 1)
	for i, demand := range input {
		if !validGroup(demand.Group) || demand.ReplicaOrdinal >= gateway.ServingReplicaCount ||
			demand.CatalogGeneration != generation || demand.KnownEmpty &&
			(!zeroCapacityVector(demand.Demand) || demand.MigrationBytes != 0) {
			return demandTable{}, fmt.Errorf("%w: invalid replica demand key", ErrInvalidPlacementInput)
		}
		if !demand.KnownEmpty && (demand.Demand[autosplit.ResourceLiveBytes] == 0 || demand.MigrationBytes == 0) {
			return demandTable{}, fmt.Errorf("%w: replica demand lacks measured storage or migration bytes", ErrInvalidPlacementInput)
		}
		slot := hashDemandKey(demand.Group, demand.ReplicaOrdinal) & mask
		for {
			entry := slots[slot]
			if entry == 0 {
				slots[slot] = int32(i + 1)
				break
			}
			existing := input[entry-1]
			if existing.Group == demand.Group && existing.ReplicaOrdinal == demand.ReplicaOrdinal {
				return demandTable{}, fmt.Errorf("%w: duplicate replica demand", ErrInvalidPlacementInput)
			}
			slot = (slot + 1) & mask
		}
	}
	return table, nil
}

func prepareIntents(input []gateway.GroupEnrollmentIntent) ([]gateway.GroupEnrollmentIntent, error) {
	if len(input) == 0 {
		return nil, nil
	}
	active := make([]gateway.GroupEnrollmentIntent, 0, len(input))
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
		active = append(active, intent)
	}
	if len(active) <= 1 {
		return active, nil
	}
	slices.SortStableFunc(active, func(left, right gateway.GroupEnrollmentIntent) int {
		if order := compareGroups(left.Group, right.Group); order != 0 {
			return order
		}
		if order := cmp.Compare(left.ReplicaOrdinal, right.ReplicaOrdinal); order != 0 {
			return order
		}
		if order := bytes.Compare(left.Target.Node[:], right.Target.Node[:]); order != 0 {
			return order
		}
		if order := cmp.Compare(left.Target.NodeIncarnation, right.Target.NodeIncarnation); order != 0 {
			return order
		}
		return bytes.Compare(left.IntentID[:], right.IntentID[:])
	})
	for i := 1; i < len(active); i++ {
		if active[i].Group == active[i-1].Group {
			return nil, fmt.Errorf("%w: duplicate in-flight group", ErrInvalidPlacementInput)
		}
	}
	return active, nil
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
	byIdentity nodeLookup,
	generation uint64,
	plan *PlacementPlan,
) bool {
	index, found := byIdentity.lookup(drain.NodeID, drain.Incarnation)
	if !found {
		code := BlockerMissingNode
		detail := "requested drain node is absent from the directory"
		if byIdentity.hasNode(drain.NodeID) {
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
