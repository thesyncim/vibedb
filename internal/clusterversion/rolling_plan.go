package clusterversion

import (
	"fmt"
	"sort"
)

// RaftGroupTopology describes the voting replica placement and current leader
// of one Raft group for safe rolling-upgrade drain ordering.
type RaftGroupTopology struct {
	GroupID    string   `json:"group_id"`
	LeaderNode string   `json:"leader_node"`
	Replicas   []string `json:"replicas"`
}

// RollingPlanInput specifies the current cluster version, desired target
// version, live node reports, and optional per-group Raft leadership topology.
type RollingPlanInput struct {
	ActiveVersion Version                      `json:"active_version"`
	TargetVersion Version                      `json:"target_version"`
	Nodes         map[string]NodeVersionReport `json:"nodes"`
	Groups        []RaftGroupTopology          `json:"groups,omitempty"`
}

// UpgradeStepAction identifies one ordered step in a RollingUpgradePlan.
type UpgradeStepAction string

const (
	StepActionTransferLeader UpgradeStepAction = "transfer_leader"
	StepActionDrainNode      UpgradeStepAction = "drain_node"
	StepActionUpgradeNode    UpgradeStepAction = "upgrade_node"
	StepActionVerifyNode     UpgradeStepAction = "verify_node"
	StepActionFinalize       UpgradeStepAction = "finalize"
)

// RollingUpgradeStep is one deterministic, quorum-verified action in a rolling
// cluster upgrade plan.
type RollingUpgradeStep struct {
	Order              int               `json:"order"`
	NodeID             string            `json:"node_id,omitempty"`
	Action             UpgradeStepAction `json:"action"`
	GroupID            string            `json:"group_id,omitempty"`
	TransferTargetNode string            `json:"transfer_target_node,omitempty"`
	TargetVersion      *Version          `json:"target_version,omitempty"`
	Reason             string            `json:"reason,omitempty"`
	QuorumBefore       int               `json:"quorum_before,omitempty"`
	HealthyDuring      int               `json:"healthy_during,omitempty"`
	QuorumRequired     int               `json:"quorum_required,omitempty"`
}

// RollingUpgradePlan is a complete, one-node-at-a-time rolling upgrade sequence
// proven to preserve Raft quorum >= floor(RF/2)+1 at every drain step.
type RollingUpgradePlan struct {
	ActiveVersion        Version              `json:"active_version"`
	TargetVersion        Version              `json:"target_version"`
	Safe                 bool                 `json:"safe"`
	NodesAlreadyAtTarget []string             `json:"nodes_already_at_target,omitempty"`
	NodeOrder            []string             `json:"node_order"`
	Steps                []RollingUpgradeStep `json:"steps"`
	Warnings             []string             `json:"warnings,omitempty"`
}

// BuildRollingUpgradePlan computes a safe, deterministic one-node-at-a-time
// upgrade order given current Raft group leaders/replicas and peer versions:
//   - Validates version monotonicity (no downgrade) and adjacent N -> N+1 step.
//   - Validates every reachable peer supports ActiveVersion and no peer is
//     marked incompatible.
//   - Verifies that removing each node to be upgraded preserves quorum
//     (healthy - 1 >= floor(RF/2) + 1) across every affected Raft group (or the
//     cluster as a whole when Groups is omitted), aborting with
//     ErrQuorumDegraded if quorum health is degraded.
//   - Orders non-leaders (fewest led Raft groups) before leaders, emitting
//     explicit transfer_leader steps before draining any node leading a group.
func BuildRollingUpgradePlan(in RollingPlanInput) (RollingUpgradePlan, error) {
	if !in.ActiveVersion.Valid() || !in.TargetVersion.Valid() {
		return RollingUpgradePlan{}, fmt.Errorf("%w: active and target versions are required", ErrInvalidVersion)
	}
	if in.TargetVersion.Compare(in.ActiveVersion) < 0 {
		return RollingUpgradePlan{}, fmt.Errorf("%w: target %s < active %s",
			ErrVersionDowngrade, in.TargetVersion, in.ActiveVersion)
	}
	if !IsAdjacentUpgradeStep(in.ActiveVersion, in.TargetVersion) {
		return RollingUpgradePlan{}, fmt.Errorf("%w: %s -> %s",
			ErrVersionSkip, in.ActiveVersion, in.TargetVersion)
	}
	if len(in.Nodes) == 0 {
		return RollingUpgradePlan{}, fmt.Errorf("%w: empty node set", ErrQuorumDegraded)
	}

	// Normalize nodes and check version-window compatibility for every reachable node.
	nodeIDs := make([]string, 0, len(in.Nodes))
	nodes := make(map[string]NodeVersionReport, len(in.Nodes))
	for id, rep := range in.Nodes {
		cp := rep.Clone()
		if cp.NodeID == "" {
			cp.NodeID = id
		}
		if cp.NodeID != id || !cp.Valid() {
			return RollingUpgradePlan{}, fmt.Errorf("%w: invalid node report for %q", ErrInvalidVersion, id)
		}
		nodes[id] = cp
		nodeIDs = append(nodeIDs, id)
	}
	sort.Strings(nodeIDs)

	var reachable []NodeVersionReport
	var unhealthyIDs []string
	for _, id := range nodeIDs {
		rep := nodes[id]
		if rep.State == NodeStateIncompatible {
			return RollingUpgradePlan{}, fmt.Errorf("%w: node %q is incompatible", ErrPeerOutOfWindow, id)
		}
		if rep.State == NodeStateUnreachable {
			unhealthyIDs = append(unhealthyIDs, id)
			continue
		}
		reachable = append(reachable, rep)
	}
	if len(reachable) == 0 {
		return RollingUpgradePlan{}, fmt.Errorf("%w: no reachable nodes", ErrQuorumDegraded)
	}
	if _, err := ValidateMixedVersionCluster(in.ActiveVersion, reachable); err != nil {
		return RollingUpgradePlan{}, err
	}

	// Build normalized copy of Raft groups (if supplied) or synthesize a single
	// cluster-wide quorum group covering all known nodes.
	groups := make([]RaftGroupTopology, 0, max(1, len(in.Groups)))
	if len(in.Groups) == 0 {
		groups = append(groups, RaftGroupTopology{
			GroupID:  "cluster-quorum",
			Replicas: append([]string(nil), nodeIDs...),
		})
	} else {
		for _, g := range in.Groups {
			if g.GroupID == "" || len(g.Replicas) == 0 {
				return RollingUpgradePlan{}, fmt.Errorf("%w: invalid raft group topology %q", ErrInvalidVersion, g.GroupID)
			}
			reps := make([]string, 0, len(g.Replicas))
			seen := make(map[string]struct{}, len(g.Replicas))
			for _, r := range g.Replicas {
				if _, ok := nodes[r]; !ok {
					return RollingUpgradePlan{}, fmt.Errorf("%w: group %q references unknown node %q", ErrQuorumDegraded, g.GroupID, r)
				}
				if _, dup := seen[r]; dup {
					continue
				}
				seen[r] = struct{}{}
				reps = append(reps, r)
			}
			sort.Strings(reps)
			groups = append(groups, RaftGroupTopology{
				GroupID:    g.GroupID,
				LeaderNode: g.LeaderNode,
				Replicas:   reps,
			})
		}
		sort.Slice(groups, func(i, j int) bool {
			return groups[i].GroupID < groups[j].GroupID
		})
	}

	// Partition nodes into already-upgraded vs needing binary upgrade.
	alreadyAtTarget := make(map[string]bool, len(nodeIDs))
	var alreadyList []string
	var pendingNodes []string
	for _, id := range nodeIDs {
		rep := nodes[id]
		if rep.State == NodeStateUnreachable {
			return RollingUpgradePlan{}, fmt.Errorf(
				"%w: node %q is unreachable; restore node health before starting rolling upgrade",
				ErrQuorumDegraded, id,
			)
		}
		if rep.State == NodeStateDraining {
			return RollingUpgradePlan{}, fmt.Errorf(
				"%w: node %q is already draining; wait for drain to settle before planning",
				ErrQuorumDegraded, id,
			)
		}
		if rep.Supports(in.TargetVersion) && rep.NodeVersion().BinaryVersion.Compare(in.TargetVersion) >= 0 {
			alreadyAtTarget[id] = true
			alreadyList = append(alreadyList, id)
		} else {
			pendingNodes = append(pendingNodes, id)
		}
	}

	// Validate per-group quorum safety before draining any pending node.
	// Every group must retain at least floor(RF/2)+1 healthy replicas while any
	// pending replica is drained.
	for _, g := range groups {
		rf := len(g.Replicas)
		quorum := rf/2 + 1
		healthyCount := 0
		replicaNeedsUpgrade := false
		for _, r := range g.Replicas {
			if nodes[r].State.Healthy() {
				healthyCount++
			}
			if !alreadyAtTarget[r] {
				replicaNeedsUpgrade = true
			}
		}
		if healthyCount < quorum {
			return RollingUpgradePlan{}, fmt.Errorf(
				"%w: group %q has only %d/%d healthy replicas (quorum requires %d)",
				ErrQuorumDegraded, g.GroupID, healthyCount, rf, quorum,
			)
		}
		if replicaNeedsUpgrade && healthyCount-1 < quorum {
			return RollingUpgradePlan{}, fmt.Errorf(
				"%w: group %q (RF=%d, healthy=%d, quorum=%d) cannot tolerate draining a node without losing quorum",
				ErrQuorumDegraded, g.GroupID, rf, healthyCount, quorum,
			)
		}
	}

	// Order pending nodes: non-leaders first (ascending led-group count),
	// deterministic NodeID tie-break.
	ledCount := make(map[string]int, len(nodeIDs))
	for _, g := range groups {
		if g.LeaderNode != "" {
			ledCount[g.LeaderNode]++
		}
	}
	sort.Slice(pendingNodes, func(i, j int) bool {
		li, lj := ledCount[pendingNodes[i]], ledCount[pendingNodes[j]]
		if li != lj {
			return li < lj
		}
		return pendingNodes[i] < pendingNodes[j]
	})

	// Build simulated leadership map so leader transfers prefer already-upgraded
	// replicas and reflect prior transfers across subsequent drain steps.
	simLeader := make(map[string]string, len(groups))
	for _, g := range groups {
		simLeader[g.GroupID] = g.LeaderNode
	}
	simUpgraded := make(map[string]bool, len(nodeIDs))
	for id := range alreadyAtTarget {
		simUpgraded[id] = true
	}

	var steps []RollingUpgradeStep
	order := 1
	targetCopy := func() *Version {
		v := in.TargetVersion
		return &v
	}

	for _, nodeID := range pendingNodes {
		// 1. Transfer Raft leadership off nodeID for every group it currently leads.
		for _, g := range groups {
			if simLeader[g.GroupID] != nodeID {
				continue
			}
			transferTarget, ok := selectLeaderTransferTarget(g.Replicas, nodeID, nodes, simUpgraded)
			if !ok {
				return RollingUpgradePlan{}, fmt.Errorf(
					"%w: group %q has no healthy replica to take leadership from %q",
					ErrQuorumDegraded, g.GroupID, nodeID,
				)
			}
			steps = append(steps, RollingUpgradeStep{
				Order:              order,
				NodeID:             nodeID,
				Action:             StepActionTransferLeader,
				GroupID:            g.GroupID,
				TransferTargetNode: transferTarget,
				Reason:             fmt.Sprintf("transfer leader of group %s off %s to %s before drain", g.GroupID, nodeID, transferTarget),
			})
			order++
			simLeader[g.GroupID] = transferTarget
		}

		// Compute worst-case quorum margin across all groups containing nodeID.
		minHealthyBefore, minHealthyDuring, maxQuorumReq := computeDrainQuorumMargin(nodeID, groups, nodes)

		// 2. Drain nodeID.
		steps = append(steps, RollingUpgradeStep{
			Order:          order,
			NodeID:         nodeID,
			Action:         StepActionDrainNode,
			Reason:         fmt.Sprintf("drain traffic and Raft participation on %s while preserving quorum (%d >= %d)", nodeID, minHealthyDuring, maxQuorumReq),
			QuorumBefore:   minHealthyBefore,
			HealthyDuring:  minHealthyDuring,
			QuorumRequired: maxQuorumReq,
		})
		order++

		// 3. Upgrade nodeID binary to TargetVersion.
		steps = append(steps, RollingUpgradeStep{
			Order:         order,
			NodeID:        nodeID,
			Action:        StepActionUpgradeNode,
			TargetVersion: targetCopy(),
			Reason:        fmt.Sprintf("replace binary on %s with version supporting %s (active remains %s)", nodeID, in.TargetVersion, in.ActiveVersion),
		})
		order++

		// 4. Verify nodeID rejoins healthy with [ActiveVersion, TargetVersion] support.
		steps = append(steps, RollingUpgradeStep{
			Order:         order,
			NodeID:        nodeID,
			Action:        StepActionVerifyNode,
			TargetVersion: targetCopy(),
			Reason:        fmt.Sprintf("verify %s rejoined healthy supporting [%s, %s]", nodeID, in.ActiveVersion, in.TargetVersion),
		})
		order++
		simUpgraded[nodeID] = true
	}

	// 5. Finalize cluster ActiveVersion -> TargetVersion once all nodes are upgraded.
	if in.TargetVersion.Compare(in.ActiveVersion) > 0 {
		steps = append(steps, RollingUpgradeStep{
			Order:         order,
			Action:        StepActionFinalize,
			TargetVersion: targetCopy(),
			Reason:        fmt.Sprintf("atomically advance cluster active_version %s -> %s and enable %s features", in.ActiveVersion, in.TargetVersion, in.TargetVersion),
		})
	}

	plan := RollingUpgradePlan{
		ActiveVersion:        in.ActiveVersion,
		TargetVersion:        in.TargetVersion,
		Safe:                 true,
		NodesAlreadyAtTarget: alreadyList,
		NodeOrder:            pendingNodes,
		Steps:                steps,
	}
	if len(unhealthyIDs) > 0 {
		plan.Warnings = append(plan.Warnings, fmt.Sprintf("unhealthy nodes excluded: %v", unhealthyIDs))
	}
	return plan, nil
}

func selectLeaderTransferTarget(
	replicas []string,
	currentLeader string,
	nodes map[string]NodeVersionReport,
	upgraded map[string]bool,
) (string, bool) {
	// Prefer an already-upgraded healthy replica so leadership converges onto
	// new binaries as the rolling upgrade progresses.
	for _, r := range replicas {
		if r == currentLeader {
			continue
		}
		if nodes[r].State.Healthy() && upgraded[r] {
			return r, true
		}
	}
	for _, r := range replicas {
		if r == currentLeader {
			continue
		}
		if nodes[r].State.Healthy() {
			return r, true
		}
	}
	return "", false
}

func computeDrainQuorumMargin(
	nodeID string,
	groups []RaftGroupTopology,
	nodes map[string]NodeVersionReport,
) (healthyBefore, healthyDuring, quorumReq int) {
	first := true
	for _, g := range groups {
		member := false
		healthy := 0
		for _, r := range g.Replicas {
			if r == nodeID {
				member = true
			}
			if nodes[r].State.Healthy() {
				healthy++
			}
		}
		if !member {
			continue
		}
		req := len(g.Replicas)/2 + 1
		during := healthy - 1
		if first || (during-req) < (healthyDuring-quorumReq) {
			first = false
			healthyBefore = healthy
			healthyDuring = during
			quorumReq = req
		}
	}
	return healthyBefore, healthyDuring, quorumReq
}
