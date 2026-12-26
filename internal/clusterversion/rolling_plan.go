package clusterversion

import (
	"fmt"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

const (
	rollingNodeHealthy uint8 = 1 << iota
	rollingNodeAlreadyAtTarget
	rollingNodeSimUpgraded
)

type rollingNodeEntry struct {
	id       string
	rep      NodeVersionReport
	ledCount uint32
	flags    uint8
}

type rollingGroupEntry struct {
	groupID   string
	leader    int32
	simLeader int32
	replicas  []uint32
}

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
	ActiveVersion Version             `json:"active_version"`
	TargetVersion Version             `json:"target_version"`
	Nodes         []NodeVersionReport `json:"nodes"`
	Groups        []RaftGroupTopology `json:"groups,omitempty"`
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

	// Normalize nodes into a single sorted contiguous slice indexed by one
	// lazy bytemap.Table[uint32] (zero internal Go maps).
	nNodes := len(in.Nodes)
	nodeEntries := make([]rollingNodeEntry, 0, nNodes)
	for i := range in.Nodes {
		cp := in.Nodes[i].Clone()
		if !cp.Valid() {
			return RollingUpgradePlan{}, fmt.Errorf("%w: invalid node report for %q", ErrInvalidVersion, cp.NodeID)
		}
		var flags uint8
		if cp.State.Healthy() {
			flags |= rollingNodeHealthy
		}
		nodeEntries = append(nodeEntries, rollingNodeEntry{
			id:    cp.NodeID,
			rep:   cp,
			flags: flags,
		})
	}
	slices.SortFunc(nodeEntries, func(a, b rollingNodeEntry) int {
		return strings.Compare(a.id, b.id)
	})
	for i := 1; i < len(nodeEntries); i++ {
		if nodeEntries[i].id == nodeEntries[i-1].id {
			return RollingUpgradePlan{}, fmt.Errorf("%w: duplicate node report for %q", ErrInvalidVersion, nodeEntries[i].id)
		}
	}
	var nodeIdx bytemap.Table[uint32]
	nodeIdx.Reserve(nNodes)
	for i := range nodeEntries {
		nodeIdx.PutString(nodeEntries[i].id, uint32(i))
	}

	var reachBuf [8]NodeVersionReport
	var reachable []NodeVersionReport
	if nNodes <= len(reachBuf) {
		reachable = reachBuf[:0]
	} else {
		reachable = make([]NodeVersionReport, 0, nNodes)
	}
	var unhealthyIDs []string
	for i := range nodeEntries {
		rep := nodeEntries[i].rep
		if rep.State == NodeStateIncompatible {
			return RollingUpgradePlan{}, fmt.Errorf("%w: node %q is incompatible", ErrPeerOutOfWindow, rep.NodeID)
		}
		if rep.State == NodeStateUnreachable {
			unhealthyIDs = append(unhealthyIDs, rep.NodeID)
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

	// Build normalized copy of Raft groups backed by one flat replica slab and
	// a generation-stamped dedup slice (zero per-group maps or slices).
	var groups []rollingGroupEntry
	if len(in.Groups) == 0 {
		reps := make([]uint32, nNodes)
		for i := range nNodes {
			reps[i] = uint32(i)
		}
		groups = []rollingGroupEntry{{
			groupID:   "cluster-quorum",
			leader:    -1,
			simLeader: -1,
			replicas:  reps,
		}}
	} else {
		totalReplicas := 0
		for _, g := range in.Groups {
			totalReplicas += len(g.Replicas)
		}
		replicaSlab := make([]uint32, 0, totalReplicas)
		seenGen := make([]uint32, nNodes)
		var gen uint32
		groups = make([]rollingGroupEntry, 0, len(in.Groups))
		for _, g := range in.Groups {
			if g.GroupID == "" || len(g.Replicas) == 0 {
				return RollingUpgradePlan{}, fmt.Errorf("%w: invalid raft group topology %q", ErrInvalidVersion, g.GroupID)
			}
			gen++
			start := len(replicaSlab)
			for _, r := range g.Replicas {
				idx, ok := nodeIdx.GetString(r)
				if !ok {
					return RollingUpgradePlan{}, fmt.Errorf("%w: group %q references unknown node %q", ErrQuorumDegraded, g.GroupID, r)
				}
				if seenGen[idx] == gen {
					continue
				}
				seenGen[idx] = gen
				replicaSlab = append(replicaSlab, idx)
			}
			reps := replicaSlab[start:len(replicaSlab):len(replicaSlab)]
			slices.Sort(reps)
			leader := int32(-1)
			if g.LeaderNode != "" {
				if lidx, ok := nodeIdx.GetString(g.LeaderNode); ok {
					leader = int32(lidx)
				}
			}
			groups = append(groups, rollingGroupEntry{
				groupID:   g.GroupID,
				leader:    leader,
				simLeader: leader,
				replicas:  reps,
			})
		}
		slices.SortFunc(groups, func(a, b rollingGroupEntry) int {
			return strings.Compare(a.groupID, b.groupID)
		})
	}

	// Partition nodes into already-upgraded vs needing binary upgrade using bitflags.
	var alreadyList []string
	pendingIdx := make([]uint32, 0, nNodes)
	for i := range nodeEntries {
		rep := nodeEntries[i].rep
		if rep.State == NodeStateUnreachable {
			return RollingUpgradePlan{}, fmt.Errorf(
				"%w: node %q is unreachable; restore node health before starting rolling upgrade",
				ErrQuorumDegraded, rep.NodeID,
			)
		}
		if rep.State == NodeStateDraining {
			return RollingUpgradePlan{}, fmt.Errorf(
				"%w: node %q is already draining; wait for drain to settle before planning",
				ErrQuorumDegraded, rep.NodeID,
			)
		}
		if rep.Supports(in.TargetVersion) && rep.NodeVersion().BinaryVersion.Compare(in.TargetVersion) >= 0 {
			nodeEntries[i].flags |= rollingNodeAlreadyAtTarget | rollingNodeSimUpgraded
			alreadyList = append(alreadyList, rep.NodeID)
		} else {
			pendingIdx = append(pendingIdx, uint32(i))
		}
	}

	// Validate per-group quorum safety before draining any pending node.
	// Every group must retain at least floor(RF/2)+1 healthy replicas while any
	// pending replica is drained.
	for i := range groups {
		g := &groups[i]
		rf := len(g.replicas)
		quorum := rf/2 + 1
		healthyCount := 0
		replicaNeedsUpgrade := false
		for _, r := range g.replicas {
			f := nodeEntries[r].flags
			if f&rollingNodeHealthy != 0 {
				healthyCount++
			}
			if f&rollingNodeAlreadyAtTarget == 0 {
				replicaNeedsUpgrade = true
			}
		}
		if healthyCount < quorum {
			return RollingUpgradePlan{}, fmt.Errorf(
				"%w: group %q has only %d/%d healthy replicas (quorum requires %d)",
				ErrQuorumDegraded, g.groupID, healthyCount, rf, quorum,
			)
		}
		if replicaNeedsUpgrade && healthyCount-1 < quorum {
			return RollingUpgradePlan{}, fmt.Errorf(
				"%w: group %q (RF=%d, healthy=%d, quorum=%d) cannot tolerate draining a node without losing quorum",
				ErrQuorumDegraded, g.groupID, rf, healthyCount, quorum,
			)
		}
	}

	// Order pending nodes: non-leaders first (ascending led-group count),
	// deterministic index tie-break (indices are ordered by NodeID).
	for i := range groups {
		if l := groups[i].leader; l >= 0 {
			nodeEntries[l].ledCount++
		}
	}
	slices.SortFunc(pendingIdx, func(a, b uint32) int {
		la, lb := nodeEntries[a].ledCount, nodeEntries[b].ledCount
		if la != lb {
			if la < lb {
				return -1
			}
			return 1
		}
		if a < b {
			return -1
		}
		if a > b {
			return 1
		}
		return 0
	})

	pendingNodes := make([]string, len(pendingIdx))
	for i, idx := range pendingIdx {
		pendingNodes[i] = nodeEntries[idx].id
	}

	// Allocate per-step TargetVersion values from one contiguous slice.
	nTargets := len(pendingIdx) * 2
	if in.TargetVersion.Compare(in.ActiveVersion) > 0 {
		nTargets++
	}
	targetSlab := make([]Version, nTargets)
	for i := range targetSlab {
		targetSlab[i] = in.TargetVersion
	}
	targetCursor := 0
	targetCopy := func() *Version {
		p := &targetSlab[targetCursor]
		targetCursor++
		return p
	}

	steps := make([]RollingUpgradeStep, 0, len(pendingIdx)*3+1)
	order := 1

	for _, nIdx := range pendingIdx {
		nodeID := nodeEntries[nIdx].id
		// 1. Transfer Raft leadership off nodeID for every group it currently leads.
		for i := range groups {
			g := &groups[i]
			if g.simLeader != int32(nIdx) {
				continue
			}
			transferIdx, ok := selectLeaderTransferTargetIdx(g.replicas, nIdx, nodeEntries)
			if !ok {
				return RollingUpgradePlan{}, fmt.Errorf(
					"%w: group %q has no healthy replica to take leadership from %q",
					ErrQuorumDegraded, g.groupID, nodeID,
				)
			}
			transferTarget := nodeEntries[transferIdx].id
			steps = append(steps, RollingUpgradeStep{
				Order:              order,
				NodeID:             nodeID,
				Action:             StepActionTransferLeader,
				GroupID:            g.groupID,
				TransferTargetNode: transferTarget,
				Reason:             fmt.Sprintf("transfer leader of group %s off %s to %s before drain", g.groupID, nodeID, transferTarget),
			})
			order++
			g.simLeader = int32(transferIdx)
		}

		// Compute worst-case quorum margin across all groups containing nodeID.
		minHealthyBefore, minHealthyDuring, maxQuorumReq := computeDrainQuorumMarginIdx(nIdx, groups, nodeEntries)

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
		nodeEntries[nIdx].flags |= rollingNodeSimUpgraded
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

func selectLeaderTransferTargetIdx(
	replicas []uint32,
	currentLeader uint32,
	nodes []rollingNodeEntry,
) (uint32, bool) {
	// Prefer an already-upgraded healthy replica so leadership converges onto
	// new binaries as the rolling upgrade progresses.
	for _, r := range replicas {
		if r == currentLeader {
			continue
		}
		if nodes[r].flags&(rollingNodeHealthy|rollingNodeSimUpgraded) == (rollingNodeHealthy | rollingNodeSimUpgraded) {
			return r, true
		}
	}
	for _, r := range replicas {
		if r == currentLeader {
			continue
		}
		if nodes[r].flags&rollingNodeHealthy != 0 {
			return r, true
		}
	}
	return 0, false
}

func computeDrainQuorumMarginIdx(
	nodeIdx uint32,
	groups []rollingGroupEntry,
	nodes []rollingNodeEntry,
) (healthyBefore, healthyDuring, quorumReq int) {
	first := true
	for i := range groups {
		g := &groups[i]
		member := false
		healthy := 0
		for _, r := range g.replicas {
			if r == nodeIdx {
				member = true
			}
			if nodes[r].flags&rollingNodeHealthy != 0 {
				healthy++
			}
		}
		if !member {
			continue
		}
		req := len(g.replicas)/2 + 1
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
