package scaling

import (
	"bytes"
	"cmp"
	"math"

	"github.com/thesyncim/vibedb/autosplit"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
)

type placementCandidate struct {
	route           gateway.ReplicatedRoute
	replica         gateway.ReplicatedEndpoint
	ordinal         uint8
	demand          autosplit.CapacityVector
	migrationBytes  uint64
	demandOK        bool
	stuck           bool
	sourceNode      int
	sourceOK        bool
	initialPressure uint64
	initialRelief   uint64
}

func targetOrdinals(
	request gateway.ScalingIntentRequest,
	nodes []gateway.NodeRecord,
	byIdentity map[nodeIdentity]int,
	nodeIDs map[rafttransport.NodeID]struct{},
	order []int,
	generation uint64,
	residents map[rafttransport.NodeID]uint32,
	plan *PlacementPlan,
) []int {
	requested := make(map[rafttransport.NodeID]gateway.NodeReference, len(request.Targets))
	for _, target := range request.Targets {
		requested[target.NodeID] = target
	}
	for _, target := range request.Targets {
		if _, ok := nodeIDs[target.NodeID]; !ok {
			plan.addBlocker(PlacementBlocker{
				Code: BlockerMissingNode, Detail: "requested target is absent from the directory",
				Node: target.NodeID,
			})
		} else if _, ok := byIdentity[nodeIdentity{node: target.NodeID, incarnation: target.Incarnation}]; !ok {
			plan.addBlocker(PlacementBlocker{
				Code: BlockerStaleIncarnation, Detail: "requested target incarnation differs from the directory",
				Node: target.NodeID, Revision: latestNodeRevision(nodes, target.NodeID),
			})
		}
	}
	result := make([]int, 0, len(nodes))
	for _, index := range order {
		node := nodes[index]
		if len(requested) != 0 {
			target, ok := requested[node.NodeID]
			if !ok {
				continue
			}
			if target.Incarnation != node.Incarnation {
				continue
			}
		}
		if node.CatalogGeneration != generation {
			plan.addBlocker(PlacementBlocker{Code: BlockerStaleGeneration, Detail: "target evidence is from another catalog generation", Node: node.NodeID, Revision: node.Revision})
			continue
		}
		if node.Roles&gateway.NodeRoleStorage == 0 || node.Lifecycle == gateway.NodeDraining || node.Lifecycle == gateway.NodeDecommissioned {
			if len(requested) != 0 {
				plan.addBlocker(PlacementBlocker{Code: BlockerInvalidLifecycle, Detail: "target is not a live storage node", Node: node.NodeID, Revision: node.Revision})
			}
			continue
		}
		if len(requested) != 0 && node.Lifecycle != gateway.NodeActive {
			plan.addBlocker(PlacementBlocker{Code: BlockerInvalidLifecycle, Detail: "target must be Active before enrollment reservation", Node: node.NodeID, Revision: node.Revision})
			continue
		}
		switch request.Kind {
		case gateway.ScalingScaleOut:
			// The provisioner owns Joining readiness and endpoint
			// certification. Placement only sees the post-registration Active
			// record, which is deliberately empty until this first wave.
			if node.Lifecycle != gateway.NodeActive {
				continue
			}
			// A fresh target must be empty. An explicitly named target may be
			// non-empty after an earlier wave of the same durable intent; its
			// identity and revision are still checked above and hard capacity
			// admission below applies to every subsequent copy.
			freshPhysical := residents[node.NodeID] == 0 && zeroCapacityVector(node.Used)
			if freshPhysical && (node.ActiveReceives != 0 || node.MigrationUsed != 0) {
				plan.addBlocker(PlacementBlocker{Code: BlockerTargetNotEmpty, Detail: "scale-out target has active work before first enrollment", Node: node.NodeID, Revision: node.Revision})
				continue
			}
			if len(requested) == 0 && !freshPhysical {
				plan.addBlocker(PlacementBlocker{Code: BlockerTargetNotEmpty, Detail: "scale-out target must be an empty active storage node", Node: node.NodeID, Revision: node.Revision})
				continue
			}
		case gateway.ScalingScaleIn, gateway.ScalingDecommission, gateway.ScalingRebalance:
			if node.Lifecycle != gateway.NodeActive {
				continue
			}
		}
		if _, ok := byIdentity[nodeIdentity{node: node.NodeID, incarnation: node.Incarnation}]; ok {
			result = append(result, index)
		}
	}
	return result
}

func latestNodeRevision(nodes []gateway.NodeRecord, nodeID rafttransport.NodeID) uint64 {
	var revision uint64
	for _, node := range nodes {
		if node.NodeID == nodeID && node.Revision > revision {
			revision = node.Revision
		}
	}
	return revision
}

func (candidate *placementCandidate) resolveSourceNode(
	nodes []gateway.NodeRecord,
	byIdentity map[nodeIdentity]int,
	nodeIDs map[rafttransport.NodeID]struct{},
	generation uint64,
	request gateway.ScalingIntentRequest,
	plan *PlacementPlan,
) (int, bool) {
	index, found := byIdentity[nodeIdentity{node: candidate.replica.Node, incarnation: candidate.replica.NodeIncarnation}]
	if !found {
		code := BlockerMissingNode
		detail := "route replica has no physical node record"
		if _, hasNode := nodeIDs[candidate.replica.Node]; hasNode {
			code = BlockerStaleIncarnation
			detail = "route replica incarnation differs from source node record"
		}
		plan.addCandidateBlocker(candidate, PlacementBlocker{Code: code, Detail: detail, Node: candidate.replica.Node, Revision: latestNodeRevision(nodes, candidate.replica.Node), SourceNode: candidate.replica.Node})
		return 0, false
	}
	node := nodes[index]
	if node.CatalogGeneration != generation {
		plan.addCandidateBlocker(candidate, PlacementBlocker{Code: BlockerStaleGeneration, Detail: "source node evidence is from another catalog generation", Node: node.NodeID, Revision: node.Revision, SourceNode: node.NodeID})
		return 0, false
	}
	if node.Roles&gateway.NodeRoleStorage == 0 {
		plan.addCandidateBlocker(candidate, PlacementBlocker{Code: BlockerInvalidLifecycle, Detail: "route replica source is not a storage node", Node: node.NodeID, Revision: node.Revision, SourceNode: node.NodeID})
		return 0, false
	}
	if node.Lifecycle != gateway.NodeActive {
		// A scale-in source is handled separately and may be overloaded. No
		// other mode may use a non-Active node as a source or refill it.
		if !(node.Lifecycle == gateway.NodeDraining &&
			(request.Kind == gateway.ScalingScaleIn || request.Kind == gateway.ScalingDecommission)) {
			plan.addCandidateBlocker(candidate, PlacementBlocker{Code: BlockerInvalidLifecycle, Detail: "source node is not Active or the requested Draining source", Node: node.NodeID, Revision: node.Revision, SourceNode: node.NodeID})
			return 0, false
		}
	}
	return index, true
}

func (candidate *placementCandidate) initialSourcePressure(node gateway.NodeRecord) (uint64, uint64) {
	used := node.Used
	for resource := range autosplit.ResourceCount {
		if candidate.demand[resource] > used[resource] {
			return pressure(node.Capacity, used), 0
		}
		used[resource] -= candidate.demand[resource]
	}
	before := pressure(node.Capacity, node.Used)
	return before, before - pressure(node.Capacity, used)
}

func compareCandidates(left, right placementCandidate, kind gateway.ScalingKind) int {
	if left.stuck != right.stuck {
		if left.stuck {
			return -1
		}
		return 1
	}
	if kind == gateway.ScalingRebalance {
		if order := cmp.Compare(right.initialRelief, left.initialRelief); order != 0 {
			return order
		}
		if order := cmp.Compare(right.initialPressure, left.initialPressure); order != 0 {
			return order
		}
	}
	if order := cmp.Compare(left.route.Distribution, right.route.Distribution); order != 0 {
		return order
	}
	if order := cmp.Compare(left.route.Shard, right.route.Shard); order != 0 {
		return order
	}
	if order := compareGroups(left.route.Group, right.route.Group); order != 0 {
		return order
	}
	if order := cmp.Compare(left.ordinal, right.ordinal); order != 0 {
		return order
	}
	if order := bytes.Compare(left.replica.Node[:], right.replica.Node[:]); order != 0 {
		return order
	}
	return cmp.Compare(left.replica.Member, right.replica.Member)
}

// chooseTarget returns the best admissible target, or the blocker that
// explains why none was admitted. settled is set only when no target was
// admitted and every refused target is one that can never legally receive
// this replica (it already hosts the group, or shares a failure domain with
// another replica of it), or was refused by the no-improvement objective. It
// names the first such constraint. Any other refusal (capacity, pressure,
// stale or invalid target evidence, or a busy target the constraints would
// otherwise admit) leaves settled empty, so a refusal that may clear later is
// never mistaken for a settled placement. blocker is unchanged by this
// classification.
func (candidate *placementCandidate) chooseTarget(
	targets []int,
	nodes []gateway.NodeRecord,
	state *placementState,
	request gateway.ScalingIntentRequest,
	policy PlacementPolicy,
) (selected int, blocker PlacementBlocker, settled PlacementBlocker) {
	best := -1
	var firstConstraint PlacementBlocker
	sawOther := false
	noteTargetBlocker := func(code, detail string, node *gateway.NodeRecord) PlacementBlocker {
		return PlacementBlocker{Code: code, Detail: detail, Node: node.NodeID, Revision: node.Revision, TargetNode: node.NodeID}
	}
	noteConstraint := func(code, detail string, node *gateway.NodeRecord) {
		if firstConstraint.Code == "" {
			firstConstraint = noteTargetBlocker(code, detail, node)
		}
	}
	// noteRefusal classifies a target refused before the constraint checks.
	// A target that could never legally receive this replica is a constraint
	// refusal however busy or stale it is; anything else may clear later.
	noteRefusal := func(target int) {
		node := &nodes[target]
		if memberOnRoute(candidate.route, node.NodeID) {
			noteConstraint(BlockerExistingMember, "target physical node already hosts this group", node)
			return
		}
		if policy.DistinctFailureDomains {
			if ok, stale := candidate.targetDomainAvailable(node, nodes); !ok && !stale {
				noteConstraint(BlockerFailureDomain, "target failure domain is already used by another replica", node)
				return
			}
		}
		sawOther = true
	}
	bestObjective := uint64(math.MaxUint64)
	bestPressure := uint64(math.MaxUint64)
	bestReceives := uint32(math.MaxUint32)
	var firstBlocker PlacementBlocker
	var firstHardBlocker PlacementBlocker
	var firstNoImprovement PlacementBlocker
	noteHard := func(code, detail string, node *gateway.NodeRecord) {
		b := noteTargetBlocker(code, detail, node)
		if firstHardBlocker.Code == "" {
			firstHardBlocker = b
		}
		if firstBlocker.Code == "" {
			firstBlocker = b
		}
	}
	noteFirst := func(b PlacementBlocker) {
		if firstBlocker.Code == "" {
			firstBlocker = b
		}
	}
	sourceNode := candidate.sourceNode
	sourceCurrent, sourceAfter, sourceOK := candidate.projectedSource(nodes[sourceNode], &state.budgets[sourceNode])
	if !sourceOK {
		return -1, PlacementBlocker{Code: BlockerSourceCapacity, Detail: "measured source demand exceeds the source's resident usage"}, PlacementBlocker{}
	}
	if policy.MaxMovesPerSource != 0 && state.budgets[sourceNode].sourceMoves >= uint32(policy.MaxMovesPerSource) {
		return -1, PlacementBlocker{
			Code: BlockerConcurrency, Detail: "source move concurrency limit reached",
			Node: nodes[sourceNode].NodeID, Revision: nodes[sourceNode].Revision,
			SourceNode: nodes[sourceNode].NodeID,
		}, PlacementBlocker{}
	}
	for _, target := range targets {
		node := &nodes[target]
		if target == sourceNode {
			continue
		}
		if state.budgets[target].invalidTarget {
			blocker := state.invalidTargets[target]
			noteRefusal(target)
			blocker.TargetNode = node.NodeID
			noteFirst(blocker)
			continue
		}
		if _, duplicate := state.groupTargets[groupNodeKey{group: candidate.route.Group, node: target}]; duplicate {
			noteRefusal(target)
			noteFirst(PlacementBlocker{Code: BlockerConcurrentGroup, Detail: "target already selected for this group"})
			continue
		}
		if policy.MaxMovesPerTarget != 0 && state.budgets[target].targetMoves >= uint32(policy.MaxMovesPerTarget) {
			noteRefusal(target)
			noteFirst(noteTargetBlocker(BlockerConcurrency, "target move concurrency limit reached", node))
			continue
		}
		if node.ActiveReceives > node.MaxReceives || uint64(node.ActiveReceives)+uint64(state.budgets[target].targetMoves) >= uint64(node.MaxReceives) {
			noteRefusal(target)
			noteFirst(noteTargetBlocker(BlockerConcurrency, "target receive slots are exhausted", node))
			continue
		}
		if memberOnRoute(candidate.route, node.NodeID) {
			noteConstraint(BlockerExistingMember, "target physical node already hosts this group", node)
			noteFirst(noteTargetBlocker(BlockerExistingMember, "target physical node already hosts this group", node))
			continue
		}
		if policy.DistinctFailureDomains {
			ok, stale := candidate.targetDomainAvailable(node, nodes)
			if !ok {
				if stale {
					sawOther = true
				} else {
					noteConstraint(BlockerFailureDomain, "target failure domain is already used by another replica", node)
				}
				code := BlockerFailureDomain
				detail := "target failure domain is already used by another replica"
				if stale {
					code, detail = BlockerStaleIncarnation, "another route replica has no matching current node identity"
				}
				noteFirst(noteTargetBlocker(code, detail, node))
				continue
			}
		}
		targetPressure, ok, reason := candidate.projectedTarget(*node, &state.budgets[target])
		if !ok {
			sawOther = true
			noteHard(reason, "target projected usage violates a hard capacity or migration bound", node)
			continue
		}
		objective := max(sourceAfter, targetPressure)
		before := max(sourceCurrent, state.budgets[target].pressureWithReservation(*node))
		freshScaleOut := request.Kind == gateway.ScalingScaleOut && state.budgets[target].freshScaleOut
		if !candidate.stuck && (request.Kind == gateway.ScalingRebalance || request.Kind == gateway.ScalingScaleOut && !freshScaleOut) {
			threshold := max(request.HysteresisPPM, policy.MinImprovementPPM)
			if !strictImprovement(before, objective, threshold) {
				if firstNoImprovement.Code == "" {
					firstNoImprovement = noteTargetBlocker(BlockerNoImprovement, "normalized capacity objective does not improve beyond hysteresis", node)
				}
				continue
			}
		}
		// Drain and empty-node bootstrap bypass the improving-objective
		// requirement, but every admission obeys the configured target bound.
		if policy.MaxProjectedPressurePPM != 0 && targetPressure > policy.MaxProjectedPressurePPM {
			sawOther = true
			noteHard(BlockerTargetPressure, "projected target pressure exceeds policy", node)
			continue
		}
		if best < 0 || objective < bestObjective || objective == bestObjective &&
			(targetPressure < bestPressure || targetPressure == bestPressure &&
				(state.budgets[target].targetMoves < bestReceives || state.budgets[target].targetMoves == bestReceives && bytes.Compare(node.NodeID[:], nodes[best].NodeID[:]) < 0)) {
			best, bestObjective, bestPressure, bestReceives = target, objective, targetPressure, state.budgets[target].targetMoves
		}
	}
	if best >= 0 {
		return best, PlacementBlocker{}, PlacementBlocker{}
	}
	if !sawOther {
		settled = firstConstraint
	}
	if firstHardBlocker.Code != "" {
		return -1, firstHardBlocker, PlacementBlocker{}
	}
	if firstNoImprovement.Code != "" {
		return -1, firstNoImprovement, settled
	}
	return -1, firstBlocker, settled
}

func (candidate *placementCandidate) targetDomainAvailable(target *gateway.NodeRecord, nodes []gateway.NodeRecord) (bool, bool) {
	for index, replica := range candidate.route.Replicas {
		if uint8(index) == candidate.ordinal {
			continue
		}
		nodeIndex := -1
		for candidateIndex := range nodes {
			if nodes[candidateIndex].NodeID == replica.Node && nodes[candidateIndex].Incarnation == replica.NodeIncarnation {
				nodeIndex = candidateIndex
				break
			}
		}
		if nodeIndex < 0 {
			return false, true
		}
		if nodes[nodeIndex].FailureDomain == target.FailureDomain {
			return false, false
		}
	}
	return true, false
}

func makeReplicaMove(candidate placementCandidate, source, target gateway.NodeRecord, generation uint64) ReplicaMove {
	return ReplicaMove{
		Group: candidate.route.Group, Distribution: candidate.route.Distribution,
		Shard: candidate.route.Shard, AllocationGeneration: distribution.ShardAllocationGeneration(candidate.route.AllocationGeneration),
		ReplicaOrdinal: candidate.ordinal,
		Source: gateway.ReplicatedReplicaDescriptor{
			Member: candidate.replica.Member, Node: candidate.replica.Node,
			StoreID: candidate.replica.StoreID, NodeIncarnation: candidate.replica.NodeIncarnation,
			Endpoint:        distribution.EndpointID(candidate.replica.Endpoint),
			NativeEndpoint:  distribution.EndpointID(candidate.replica.NativeEndpoint),
			ControlEndpoint: distribution.EndpointID(candidate.replica.ControlEndpoint),
		},
		SourceNode: gateway.NodeReference{NodeID: source.NodeID, Incarnation: source.Incarnation},
		TargetNode: gateway.NodeReference{NodeID: target.NodeID, Incarnation: target.Incarnation},
		Target:     target, ExpectedCatalogGeneration: generation,
		SourceNodeRevision: source.Revision, TargetNodeRevision: target.Revision,
		Demand: candidate.demand, MigrationBytes: candidate.migrationBytes,
	}
}

func memberOnRoute(route gateway.ReplicatedRoute, node rafttransport.NodeID) bool {
	for _, replica := range route.Replicas {
		if replica.Node == node {
			return true
		}
	}
	return false
}

func scaleOutTargetsSatisfied(route gateway.ReplicatedRoute, targets []gateway.NodeReference) bool {
	if len(targets) == 0 {
		return false
	}
	for _, target := range targets {
		found := false
		for _, replica := range route.Replicas {
			if replica.Node == target.NodeID && replica.NodeIncarnation == target.Incarnation {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

func strictImprovement(before, after, threshold uint64) bool {
	if after >= before {
		return false
	}
	return before-after >= threshold+1 || threshold == 0
}

func compareGroups(left, right raftmember.GroupKey) int {
	if order := bytes.Compare(left.ClusterID[:], right.ClusterID[:]); order != 0 {
		return order
	}
	if order := bytes.Compare(left.ClusterIncarnation[:], right.ClusterIncarnation[:]); order != 0 {
		return order
	}
	if order := cmp.Compare(left.TopologyRecoveryEpoch, right.TopologyRecoveryEpoch); order != 0 {
		return order
	}
	if order := bytes.Compare(left.ShardIncarnation[:], right.ShardIncarnation[:]); order != 0 {
		return order
	}
	return bytes.Compare(left.GroupID[:], right.GroupID[:])
}
