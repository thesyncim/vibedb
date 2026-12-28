// Package scaling contains the pure scaling admission planners.  The package
// reads a catalog cut and node directory, then returns advisory moves.  It
// does not publish a catalog, assign a Raft member, or grant authority.
package scaling

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/autosplit"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
)

const (
	// MaxPlacementGroups is the complete bounded inventory this planner will
	// inspect in one catalog cut.  A larger inventory is an explicit bound
	// failure; silently truncating it would make safe-to-stop claims unsound.
	MaxPlacementGroups = gateway.MaxScalingMovesPerIntent
	// MaxPlacementCandidates accounts for every serving replica in every
	// inspected group.  It is deliberately separate from MaxMoves: a batch may
	// reject early candidates and must continue scanning later groups.
	MaxPlacementCandidates = MaxPlacementGroups * gateway.ServingReplicaCount
)

var (
	// ErrInvalidPlacementInput reports malformed request, catalog, node, or
	// demand evidence.  A caller should repair the directory rather than retry
	// the same input.
	ErrInvalidPlacementInput = errors.New("scaling: invalid placement input")
	// ErrPlacementBound reports an inventory or output beyond the planner's
	// fixed bound.  No partial result is returned for an incomplete cut.
	ErrPlacementBound = errors.New("scaling: placement inventory bound exceeded")
)

// PlacementState classifies a valid planner result.  Blocked retains a
// concrete bounded reason for every blocked prefix that fits the diagnostic
// bound; NoWork means that the request is valid and no replica requires a
// move in this catalog generation.
type PlacementState uint8

const (
	PlacementNoWork PlacementState = iota + 1
	PlacementMoves
	PlacementBlocked
)

func (state PlacementState) Valid() bool {
	return state >= PlacementNoWork && state <= PlacementBlocked
}

// PlacementPolicy controls only hard admission and rebalance hysteresis. A
// zero per-node limit means that the node's durable MaxReceives is the only
// concurrency bound. A zero pressure bound leaves normalized pressure
// unconstrained; capacity itself is always enforced.
type PlacementPolicy struct {
	MaxMovesPerSource       uint16
	MaxMovesPerTarget       uint16
	MaxProjectedPressurePPM uint64
	MinImprovementPPM       uint64
	DistinctFailureDomains  bool
}

// DefaultPlacementPolicy uses failure-domain diversity and a small pressure
// hysteresis.  The request's HysteresisPPM is always applied in addition to
// this floor, so repeated plans cannot bounce a nearly equal allocation.
func DefaultPlacementPolicy() PlacementPolicy {
	return PlacementPolicy{
		MaxProjectedPressurePPM: 850_000,
		MinImprovementPPM:       10_000,
		DistinctFailureDomains:  true,
	}
}

// ReplicaDemand is an exact, generation-fenced demand measurement for one
// serving replica. The LiveBytes component represents the measured physical
// resident allocation used for placement admission; it is required for every
// non-empty replica, including a cold replica with no request traffic. A
// KnownEmpty record is the only valid zero-size allocation. MigrationBytes is
// the measured transfer bound for the same allocation.
type ReplicaDemand struct {
	// CatalogGeneration fences this measurement to the same immutable cut as
	// PlacementInput.Snapshot. A zero generation is never treated as current.
	CatalogGeneration uint64
	Group             raftmember.GroupKey
	ReplicaOrdinal    uint8
	Demand            autosplit.CapacityVector
	MigrationBytes    uint64
	// KnownEmpty is an authenticated measurement for an allocation that has
	// zero resident bytes and therefore legitimately has zero demand. It is
	// different from a missing observation: a cold, non-empty allocation must
	// carry its measured storage and migration bytes.
	KnownEmpty bool
	// Stuck reports that the group's leader no longer holds the log this
	// replica needs. Replacing it repairs the group, so it moves before any
	// other replica and needs no capacity improvement.
	Stuck bool
}

// PlacementInput is one immutable planning cut. Nodes may include durable
// decommissioned incarnation tombstones; identity matching always uses the
// node ID and incarnation pair. InFlight contains durable reservations whose
// measured demand must also be present in Demands. ActiveReceives in a node
// record is the observed receive count; callers must provide a cut where
// those observations and durable InFlight reservations are disjoint. Snapshot
// is the sole routing authority.
type PlacementInput struct {
	Snapshot *gateway.Snapshot
	Nodes    []gateway.NodeRecord
	Request  gateway.ScalingIntentRequest
	Demands  []ReplicaDemand
	InFlight []gateway.GroupEnrollmentIntent
	Policy   PlacementPolicy
}

// ReplicaMove is an advisory exact source/target selection. Source is copied
// from the catalog route. Target contains the complete node record observed at
// TargetNodeRevision; it remains advisory until the controller reserves a
// certified enrollment and rechecks both revisions.
type ReplicaMove struct {
	Group                raftmember.GroupKey
	Distribution         distribution.DistributionName
	Shard                distribution.ShardID
	AllocationGeneration distribution.ShardAllocationGeneration
	ReplicaOrdinal       uint8

	Source     gateway.ReplicatedReplicaDescriptor
	SourceNode gateway.NodeReference
	TargetNode gateway.NodeReference
	Target     gateway.NodeRecord

	ExpectedCatalogGeneration uint64
	SourceNodeRevision        uint64
	TargetNodeRevision        uint64
	Demand                    autosplit.CapacityVector
	MigrationBytes            uint64
	SourcePressurePPM         uint64
	TargetPressurePPM         uint64
	ImprovementPPM            uint64
}

// PlacementBlocker is a bounded, concrete explanation for work that could
// not be selected. Code values are stable enough for operator diagnostics;
// Detail carries the exact node/group fence that caused the refusal.
type PlacementBlocker struct {
	Code string
	// Advisory marks a reason that does not hold the operation open: the
	// no-improvement objective, or (for scale-out and rebalance only) a
	// placement constraint that leaves the replica legally where it is.
	Advisory       bool
	Detail         string
	Group          raftmember.GroupKey
	Distribution   distribution.DistributionName
	Shard          distribution.ShardID
	ReplicaOrdinal uint8
	Node           rafttransport.NodeID
	Revision       uint64
	SourceNode     rafttransport.NodeID
	TargetNode     rafttransport.NodeID
}

// PlacementPlan is a detached advisory result for one catalog generation.
// Moves are ordered canonically and can be applied in waves: after a move is
// certified and published, a fresh plan removes that group from the cut.
type PlacementPlan struct {
	State                     PlacementState
	ExpectedCatalogGeneration uint64
	Moves                     []ReplicaMove
	Blockers                  []PlacementBlocker
	ConsideredReplicas        uint32
	RemainingReplicas         uint32
	// Unplaced counts, per constraint code, the replicas a scale-out or
	// rebalance leaves where they are because every target that could receive
	// them violates that placement constraint. The counts are exact, unlike
	// the bounded Blockers list, and are ordered by code.
	Unplaced []PlacementAdvisory
}

// PlacementAdvisory is a settled, non-blocking placement outcome.
type PlacementAdvisory struct {
	Code     string
	Replicas uint32
}

func (plan PlacementPlan) HasMoves() bool { return len(plan.Moves) != 0 }

// Plan computes deterministic scale-in, scale-out, and rebalance moves. It
// enumerates the complete ReplicatedRouteAt inventory, including internal and
// request-ledger groups, and every serving replica ordinal. A valid blocked
// result has nil error and at least one concrete blocker.
func Plan(input PlacementInput) (PlacementPlan, error) {
	if err := validatePlacementInput(input); err != nil {
		return PlacementPlan{}, err
	}
	snapshot := input.Snapshot
	generation := snapshot.Generation()
	policy := input.Policy
	if policy == (PlacementPolicy{}) {
		policy = DefaultPlacementPolicy()
	}

	nodes, nodeByIdentity, nodeIDs, nodeOrder, err := prepareNodes(input.Nodes)
	if err != nil {
		return PlacementPlan{}, err
	}
	demandByKey, err := prepareDemands(input.Demands, generation)
	if err != nil {
		return PlacementPlan{}, err
	}
	intents, err := prepareIntents(input.InFlight)
	if err != nil {
		return PlacementPlan{}, err
	}

	plan := PlacementPlan{
		State:                     PlacementNoWork,
		ExpectedCatalogGeneration: generation,
	}
	if input.Request.Kind == gateway.ScalingScaleIn || input.Request.Kind == gateway.ScalingDecommission {
		if !prepareDrain(input.Request.Drain, nodes, nodeByIdentity, nodeIDs, generation, &plan) {
			plan.State = PlacementBlocked
			return plan, nil
		}
	}

	// Build the complete route inventory through the allocation-free route
	// seam. ReplicatedShardDescriptors would duplicate all replica strings and
	// make the bound less meaningful for a controller scan.
	routeCount := snapshot.ReplicatedRouteCount()
	if routeCount > MaxPlacementGroups {
		return PlacementPlan{}, ErrPlacementBound
	}
	candidates := make([]placementCandidate, 0, min(routeCount, MaxPlacementGroups))
	residents := make(map[rafttransport.NodeID]uint32, len(nodes))
	var replicas [gateway.ServingReplicaCount]gateway.ReplicatedEndpoint
	for routeIndex := 0; routeIndex < routeCount; routeIndex++ {
		route, ok := snapshot.ReplicatedRouteAt(routeIndex, replicas[:0])
		if !ok || route.Group == (raftmember.GroupKey{}) || route.Distribution == "" ||
			route.Shard == "" || len(route.Replicas) != gateway.ServingReplicaCount {
			return PlacementPlan{}, fmt.Errorf("%w: invalid route at ordinal %d", ErrInvalidPlacementInput, routeIndex)
		}
		// ReplicatedRouteAt borrows the caller-provided replica workspace. A
		// candidate retains its route until all waves and target checks finish,
		// so detach this fixed three-element slice before the next route call.
		route.Replicas = slices.Clone(route.Replicas)
		for ordinal, replica := range route.Replicas {
			if replica.Member == 0 || replica.Node == (rafttransport.NodeID{}) ||
				replica.NodeIncarnation == 0 || replica.StoreID == ([16]byte{}) ||
				replica.Endpoint == "" || replica.NativeEndpoint == "" || replica.ControlEndpoint == "" ||
				replica.Endpoint == replica.NativeEndpoint || replica.Endpoint == replica.ControlEndpoint ||
				replica.NativeEndpoint == replica.ControlEndpoint {
				return PlacementPlan{}, fmt.Errorf("%w: invalid replica %d in route %d", ErrInvalidPlacementInput, ordinal, routeIndex)
			}
			for prior := 0; prior < ordinal; prior++ {
				if route.Replicas[prior].Node == replica.Node {
					return PlacementPlan{}, fmt.Errorf("%w: route %d repeats a physical node", ErrInvalidPlacementInput, routeIndex)
				}
			}
			residents[replica.Node]++
			if input.Request.Kind == gateway.ScalingScaleIn || input.Request.Kind == gateway.ScalingDecommission {
				if replica.Node != input.Request.Drain.NodeID {
					continue
				}
				if replica.NodeIncarnation != input.Request.Drain.Incarnation {
					plan.addBlocker(PlacementBlocker{
						Code: BlockerStaleIncarnation, Detail: "route replica incarnation differs from requested drain",
						Group: route.Group, Distribution: route.Distribution, Shard: route.Shard,
						ReplicaOrdinal: uint8(ordinal), Node: replica.Node,
						Revision:   latestNodeRevision(input.Nodes, replica.Node),
						SourceNode: replica.Node,
					})
					continue
				}
			}
			demand, evidenceOK := demandByKey[demandKey{group: route.Group, ordinal: uint8(ordinal)}]
			candidates = append(candidates, placementCandidate{
				route: route, replica: replica, ordinal: uint8(ordinal),
				demand: demand.Demand, migrationBytes: demand.MigrationBytes, demandOK: evidenceOK,
				stuck: demand.Stuck,
			})
		}
	}
	if len(candidates) > MaxPlacementCandidates {
		return PlacementPlan{}, ErrPlacementBound
	}
	plan.ConsideredReplicas = uint32(len(candidates))

	// The route inventory is authoritative; node records are only eligibility
	// and capacity evidence. Prepare an ordered target list once so every
	// candidate sees exactly the same deterministic target order.
	targets := targetOrdinals(input.Request, nodes, nodeByIdentity, nodeIDs, nodeOrder, generation, residents, &plan)
	if len(targets) == 0 {
		plan.addBlocker(PlacementBlocker{
			Code: BlockerNoTarget, Detail: "no current-generation storage node is eligible for this scaling mode",
		})
	}
	var budgetStack [16]placementNodeBudget
	var budgets []placementNodeBudget
	if len(nodes) <= len(budgetStack) {
		budgets = budgetStack[:len(nodes)]
	} else {
		budgets = make([]placementNodeBudget, len(nodes))
	}
	if input.Request.Kind == gateway.ScalingScaleOut {
		for _, target := range targets {
			budgets[target].freshScaleOut = residents[nodes[target].NodeID] == 0 &&
				zeroCapacityVector(nodes[target].Used) && nodes[target].ActiveReceives == 0 &&
				nodes[target].MigrationUsed == 0
		}
	}

	for index := range candidates {
		candidate := &candidates[index]
		candidate.sourceNode, candidate.sourceOK = candidate.resolveSourceNode(
			nodes, nodeByIdentity, nodeIDs, generation, input.Request, &plan,
		)
		if candidate.sourceOK {
			candidate.initialPressure, candidate.initialRelief = candidate.initialSourcePressure(nodes[candidate.sourceNode])
		}
	}
	slices.SortStableFunc(candidates, func(left, right placementCandidate) int {
		return compareCandidates(left, right, input.Request.Kind)
	})

	state := placementState{
		budgets:      budgets,
		groups:       make(map[raftmember.GroupKey]struct{}, len(input.InFlight)),
		groupTargets: make(map[groupNodeKey]struct{}, len(input.InFlight)),
	}
	activeIntents := make([]gateway.GroupEnrollmentIntent, 0, len(intents))
	for _, intent := range intents {
		activeIntents = append(activeIntents, intent)
	}
	slices.SortStableFunc(activeIntents, func(left, right gateway.GroupEnrollmentIntent) int {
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
	for _, intent := range activeIntents {
		group := intent.Group
		state.groups[group] = struct{}{}
		// A durable enrollment occupies its source slot even when its target
		// fence is stale or missing. Invalid target evidence prevents another
		// receive there; it does not cancel the enrollment's source work.
		sourceIndex, sourceFound := nodeByIdentity[nodeIdentity{node: intent.Source.Node, incarnation: intent.Source.NodeIncarnation}]
		if sourceFound {
			state.budgets[sourceIndex].sourceMoves++
		}
		targetIndex, ok := nodeByIdentity[nodeIdentity{node: intent.Target.Node, incarnation: intent.Target.NodeIncarnation}]
		if !ok {
			code := BlockerMissingNode
			if _, hasNode := nodeIDs[intent.Target.Node]; hasNode {
				code = BlockerStaleIncarnation
			}
			plan.addBlocker(PlacementBlocker{
				Code: code, Detail: "in-flight target identity is absent from the directory",
				Group: intent.Group, Distribution: intent.Distribution, Shard: intent.Shard,
				ReplicaOrdinal: intent.ReplicaOrdinal, Node: intent.Target.Node,
				Revision: intent.TargetNodeRevision, TargetNode: intent.Target.Node,
			})
			continue
		}
		targetNode := nodes[targetIndex]
		// A reserved copy has already consumed the one-copy empty-node
		// bootstrap exception, including before physical receive counters rise.
		state.budgets[targetIndex].freshScaleOut = false
		invalidateTarget := func(blocker PlacementBlocker) {
			plan.addBlocker(blocker)
			if state.invalidTargets == nil {
				state.invalidTargets = make([]PlacementBlocker, len(nodes))
			}
			state.invalidTargets[targetIndex] = blocker
			state.budgets[targetIndex].invalidTarget = true
		}
		if targetNode.CatalogGeneration != generation || !inFlightMatchesSnapshot(intent, snapshot) {
			invalidateTarget(PlacementBlocker{
				Code: BlockerStaleGeneration, Detail: staleEnrollmentDetail(intent, snapshot),
				Group: intent.Group, Distribution: intent.Distribution, Shard: intent.Shard,
				ReplicaOrdinal: intent.ReplicaOrdinal, Node: targetNode.NodeID,
				Revision: targetNode.Revision, TargetNode: targetNode.NodeID,
			})
			continue
		}
		if targetNode.Revision != intent.TargetNodeRevision || targetNode.Incarnation != intent.Target.NodeIncarnation {
			invalidateTarget(PlacementBlocker{
				Code: BlockerStaleRevision, Detail: "in-flight target revision or incarnation changed",
				Group: intent.Group, Distribution: intent.Distribution, Shard: intent.Shard,
				ReplicaOrdinal: intent.ReplicaOrdinal, Node: targetNode.NodeID,
				Revision: targetNode.Revision, TargetNode: targetNode.NodeID,
			})
			continue
		}
		if targetNode.Roles&gateway.NodeRoleStorage == 0 || targetNode.Lifecycle != gateway.NodeActive {
			invalidateTarget(PlacementBlocker{
				Code: BlockerInvalidLifecycle, Detail: "in-flight enrollment target is not an Active storage node",
				Group: intent.Group, Distribution: intent.Distribution, Shard: intent.Shard,
				ReplicaOrdinal: intent.ReplicaOrdinal, Node: targetNode.NodeID,
				Revision: targetNode.Revision, TargetNode: targetNode.NodeID,
			})
			continue
		}
		if !sourceFound {
			code := BlockerMissingNode
			if _, hasNode := nodeIDs[intent.Source.Node]; hasNode {
				code = BlockerStaleIncarnation
			}
			invalidateTarget(PlacementBlocker{
				Code: code, Detail: "in-flight source identity is absent from the directory",
				Group: intent.Group, Distribution: intent.Distribution, Shard: intent.Shard,
				ReplicaOrdinal: intent.ReplicaOrdinal, Node: intent.Source.Node,
				Revision: targetNode.Revision, SourceNode: intent.Source.Node,
			})
			continue
		}
		demand, demandOK := demandByKey[demandKey{group: intent.Group, ordinal: intent.ReplicaOrdinal}]
		if !demandOK {
			invalidateTarget(PlacementBlocker{
				Code: BlockerCapacityEvidence, Detail: "in-flight enrollment has no generation-fenced storage and migration measurement",
				Group: intent.Group, Distribution: intent.Distribution, Shard: intent.Shard,
				ReplicaOrdinal: intent.ReplicaOrdinal, Node: targetNode.NodeID,
				Revision: targetNode.Revision, TargetNode: targetNode.NodeID,
			})
			continue
		}
		state.budgets[targetIndex].targetMoves++
		state.groupTargets[groupNodeKey{group: intent.Group, node: targetIndex}] = struct{}{}
		if ok, reason := state.reserveInFlight(targetIndex, targetNode, demand.Demand, demand.MigrationBytes); !ok {
			invalidateTarget(PlacementBlocker{
				Code: reason, Detail: "in-flight reservation exceeds a hard target bound",
				Group: intent.Group, Distribution: intent.Distribution, Shard: intent.Shard,
				ReplicaOrdinal: intent.ReplicaOrdinal, Node: targetNode.NodeID,
				Revision: targetNode.Revision, TargetNode: targetNode.NodeID,
			})
		}
	}

	maxMoves := int(input.Request.MaxMoves)
	if maxMoves > len(plan.Moves) {
		// This is only a capacity hint. The output is grown to the exact bounded
		// request below and cannot exceed MaxScalingMovesPerIntent.
		plan.Moves = make([]ReplicaMove, 0, min(maxMoves, gateway.MaxScalingMovesPerIntent))
	}
	for index := range candidates {
		candidate := &candidates[index]
		if len(plan.Moves) >= maxMoves {
			plan.RemainingReplicas++
			continue
		}
		if !candidate.sourceOK {
			plan.RemainingReplicas++
			continue
		}
		if !candidate.demandOK {
			plan.addCandidateBlocker(candidate, PlacementBlocker{
				Code: BlockerCapacityEvidence, Detail: "replica has no generation-fenced storage and migration measurement",
			})
			plan.RemainingReplicas++
			continue
		}
		// Scale-out adds one serving copy for every requested target. Once the
		// current route already serves every requested target, this group's
		// durable move is complete. Do not feed its old source replicas back
		// through chooseTarget: memberOnRoute would report the completed target
		// as a hard blocker and an exhausted-budget intent could never reach its
		// terminal completion proof.
		if input.Request.Kind == gateway.ScalingScaleOut &&
			scaleOutTargetsSatisfied(candidate.route, input.Request.Targets) {
			continue
		}
		if _, found := state.groups[candidate.route.Group]; found {
			plan.addCandidateBlocker(candidate, PlacementBlocker{
				Code: BlockerConcurrentGroup, Detail: "group already has an in-flight or selected enrollment",
			})
			plan.RemainingReplicas++
			continue
		}
		if input.Request.Kind == gateway.ScalingScaleIn || input.Request.Kind == gateway.ScalingDecommission {
			if candidate.replica.Node != input.Request.Drain.NodeID ||
				candidate.replica.NodeIncarnation != input.Request.Drain.Incarnation {
				continue
			}
		}
		selected, blocker, settled := candidate.chooseTarget(targets, nodes, &state, input.Request, policy)
		if blocker.Code != "" {
			if blocker.Code != BlockerNoImprovement && settled.Code != "" &&
				settledByConstraint(input.Request.Kind, settled.Code) {
				// The replica may legally stay where it is and every target
				// that could receive it would violate a placement constraint.
				// Report it, count it for the terminal status, and keep the
				// plan terminal-capable.
				blocker = settled
				blocker.Advisory = true
				plan.addAdvisory(blocker.Code)
			}
			plan.addCandidateBlocker(candidate, blocker)
			plan.RemainingReplicas++
			continue
		}
		if selected < 0 {
			plan.addCandidateBlocker(candidate, PlacementBlocker{
				Code: BlockerNoSafeTarget, Detail: "all eligible targets violate a hard placement constraint",
			})
			plan.RemainingReplicas++
			continue
		}
		// Admission limits apply to actual moves. A balanced replica needs no
		// transfer, even when its image exceeds this operation's byte budget.
		if input.Request.MaxMigrationBytes != 0 &&
			(candidate.migrationBytes > input.Request.MaxMigrationBytes ||
				state.plannedMigration > input.Request.MaxMigrationBytes-candidate.migrationBytes) {
			plan.addCandidateBlocker(candidate, PlacementBlocker{
				Code: BlockerMigrationBudget, Detail: fmt.Sprintf("migration requires %d bytes; wave limit=%d reserved=%d",
					candidate.migrationBytes, input.Request.MaxMigrationBytes, state.plannedMigration),
			})
			plan.RemainingReplicas++
			continue
		}
		if state.totalMigration > math.MaxUint64-candidate.migrationBytes {
			plan.addCandidateBlocker(candidate, PlacementBlocker{
				Code: BlockerOverflow, Detail: "migration total would overflow the bounded cut",
			})
			plan.RemainingReplicas++
			continue
		}
		move := makeReplicaMove(*candidate, nodes[candidate.sourceNode], nodes[selected], generation)
		if sourceBefore, sourceAfter, ok := candidate.projectedSource(nodes[candidate.sourceNode], &state.budgets[candidate.sourceNode]); ok {
			if targetPressure, targetOK, _ := candidate.projectedTarget(nodes[selected], &state.budgets[selected]); targetOK {
				move.SourcePressurePPM = sourceBefore
				move.TargetPressurePPM = targetPressure
				objective := max(sourceAfter, targetPressure)
				if sourceBefore > objective {
					move.ImprovementPPM = sourceBefore - objective
				}
			}
		}
		plan.Moves = append(plan.Moves, move)
		state.reserveMove(candidate.sourceNode, selected, nodes[candidate.sourceNode], move)
		if input.Request.Kind == gateway.ScalingScaleOut {
			// Empty-node bootstrap is a one-copy admission exception. Once a
			// measured replica is reserved, subsequent copies in this wave use
			// the same improving objective as an activated target.
			state.budgets[selected].freshScaleOut = false
		}
		state.groups[candidate.route.Group] = struct{}{}
		state.groupTargets[groupNodeKey{group: candidate.route.Group, node: selected}] = struct{}{}
	}
	if len(plan.Moves) != 0 {
		plan.State = PlacementMoves
	} else if plan.State != PlacementBlocked {
		// addBlocker records hard failures independently of the diagnostic
		// output bound. A truncated prefix of no-improvement diagnostics must
		// never turn incomplete work into a completed scaling operation.
		plan.State = PlacementNoWork
		plan.RemainingReplicas = 0
	}
	return plan, nil
}

const (
	BlockerStaleGeneration   = "stale-generation"
	BlockerStaleIncarnation  = "stale-incarnation"
	BlockerStaleRevision     = "stale-revision"
	BlockerMissingNode       = "missing-node"
	BlockerInvalidLifecycle  = "invalid-lifecycle"
	BlockerNoTarget          = "no-target"
	BlockerNoSafeTarget      = "no-safe-target"
	BlockerTargetCapacity    = "target-capacity"
	BlockerTargetPressure    = "target-pressure"
	BlockerFailureDomain     = "failure-domain"
	BlockerExistingMember    = "existing-member"
	BlockerMigrationCapacity = "migration-capacity"
	BlockerMigrationBudget   = "migration-budget"
	BlockerConcurrency       = "concurrency"
	BlockerConcurrentGroup   = "concurrent-group"
	BlockerNoImprovement     = "no-improvement"
	BlockerOverflow          = "arithmetic-overflow"
	BlockerTargetNotEmpty    = "target-not-empty"
	BlockerCapacityEvidence  = "awaiting-capacity-evidence"
	BlockerSourceCapacity    = "source-capacity"
)

func (plan *PlacementPlan) addCandidateBlocker(candidate *placementCandidate, blocker PlacementBlocker) {
	blocker.Group = candidate.route.Group
	blocker.Distribution = candidate.route.Distribution
	blocker.Shard = candidate.route.Shard
	blocker.ReplicaOrdinal = candidate.ordinal
	if blocker.SourceNode == (rafttransport.NodeID{}) {
		blocker.SourceNode = candidate.replica.Node
	}
	plan.addBlocker(blocker)
}

// settledByConstraint reports whether a placement-constraint refusal leaves
// the replica legally where it is. Scale-out and rebalance never oblige a
// source to give up its replica, so a group whose every remaining target
// would duplicate a member or a failure domain is settled. Scale-in and
// decommission must evacuate the source, so the same refusal stays hard.
func settledByConstraint(kind gateway.ScalingKind, code string) bool {
	if kind != gateway.ScalingScaleOut && kind != gateway.ScalingRebalance {
		return false
	}
	return code == BlockerFailureDomain || code == BlockerExistingMember
}

func (plan *PlacementPlan) addAdvisory(code string) {
	for index := range plan.Unplaced {
		if plan.Unplaced[index].Code == code {
			plan.Unplaced[index].Replicas++
			return
		}
	}
	plan.Unplaced = append(plan.Unplaced, PlacementAdvisory{Code: code, Replicas: 1})
	slices.SortFunc(plan.Unplaced, func(left, right PlacementAdvisory) int {
		return cmp.Compare(left.Code, right.Code)
	})
}

func (plan *PlacementPlan) addBlocker(blocker PlacementBlocker) {
	if blocker.Code == "" {
		return
	}
	if blocker.Code == BlockerNoImprovement {
		blocker.Advisory = true
	}
	if !blocker.Advisory {
		plan.State = PlacementBlocked
	}
	for _, existing := range plan.Blockers {
		if existing.Code == blocker.Code && existing.Group == blocker.Group &&
			existing.ReplicaOrdinal == blocker.ReplicaOrdinal && existing.Node == blocker.Node &&
			existing.TargetNode == blocker.TargetNode {
			return
		}
	}
	if len(plan.Blockers) >= gateway.MaxScalingBlockers {
		if !blocker.Advisory {
			// Retain an actionable reason when advisory diagnostics have
			// filled the bounded output before a hard failure is found.
			for index := len(plan.Blockers) - 1; index >= 0; index-- {
				if plan.Blockers[index].Advisory {
					plan.Blockers[index] = blocker
					break
				}
			}
		}
		return
	}
	plan.Blockers = append(plan.Blockers, blocker)
}
