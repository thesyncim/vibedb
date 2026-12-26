package clusterversion

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

const (
	qualNodeDraining uint8 = 1 << iota
	qualNodeUpgraded
	qualNodeVerified
)

type qualGroupState struct {
	id       string
	leader   int32
	replicas []uint32
}

// NodeGateVersion pairs a node ID with its runtime FeatureGate active version.
type NodeGateVersion struct {
	NodeID  string  `json:"node_id"`
	Version Version `json:"version"`
}

var (
	// ErrQualificationInvariant is returned when a rolling-upgrade safety,
	// quorum, feature-gate, ordering, or downgrade-fencing invariant is violated.
	ErrQualificationInvariant = errors.New("clusterversion: rolling upgrade qualification invariant violated")
)

// TargetVersionFromImage extracts the canonical (Major, Minor) cluster version
// from a container image reference tag such as "ghcr.io/thesyncim/vibedb:v1.1.0"
// or "vibedb:1.1@sha256:...". Non-semver tags return (Version{}, false).
func TargetVersionFromImage(image string) (Version, bool) {
	image = strings.TrimSpace(image)
	if image == "" {
		return Version{}, false
	}
	if at := strings.IndexByte(image, '@'); at >= 0 {
		image = image[:at]
	}
	slash := strings.LastIndexByte(image, '/')
	colon := strings.LastIndexByte(image, ':')
	if colon < 0 || colon < slash || colon == len(image)-1 {
		return Version{}, false
	}
	tag := image[colon+1:]
	tag = strings.TrimPrefix(tag, "v")
	tag = strings.TrimPrefix(tag, "V")
	if cut := strings.IndexAny(tag, "-+"); cut >= 0 {
		tag = tag[:cut]
	}
	parts := strings.Split(tag, ".")
	if len(parts) < 2 || len(parts) > 3 {
		return Version{}, false
	}
	maj, err := strconv.ParseUint(parts[0], 10, 16)
	if err != nil {
		return Version{}, false
	}
	min, err := strconv.ParseUint(parts[1], 10, 16)
	if err != nil {
		return Version{}, false
	}
	if len(parts) == 3 {
		if _, err := strconv.ParseUint(parts[2], 10, 32); err != nil {
			return Version{}, false
		}
	}
	v := Version{Major: uint16(maj), Minor: uint16(min)}
	if !v.Valid() {
		return Version{}, false
	}
	return v, true
}

// PlanExecutionEvent records one executed step during a rolling upgrade for
// post-hoc verification against a RollingUpgradePlan.
type PlanExecutionEvent struct {
	Action             UpgradeStepAction `json:"action"`
	NodeID             string            `json:"node_id,omitempty"`
	GroupID            string            `json:"group_id,omitempty"`
	TransferTargetNode string            `json:"transfer_target_node,omitempty"`
	TargetVersion      *Version          `json:"target_version,omitempty"`
}

// VerifyMixedVersionInvariants checks that a live cluster snapshot preserves:
//   - structural ClusterUpgradeState validity,
//   - strict mixed-version N <-> N+1 window compatibility across all reachable nodes,
//   - exact synchronization of every node's FeatureGate to state.ActiveVersion,
//   - N+1 features staying strictly gated OFF on EVERY node while any node still
//     lacks TargetVersion support,
//   - Raft majority quorum (>= floor(RF/2)+1 healthy replicas) and healthy
//     leadership across every supplied RaftGroupTopology.
func VerifyMixedVersionInvariants(
	state ClusterUpgradeState,
	observedNodes []NodeVersionReport,
	groups []RaftGroupTopology,
	gateVersions []NodeGateVersion,
	nPlusOneFeatures []Feature,
) error {
	if err := state.Valid(); err != nil {
		return fmt.Errorf("%w: invalid upgrade state: %v", ErrQualificationInvariant, err)
	}
	if len(observedNodes) == 0 {
		return fmt.Errorf("%w: empty observed node slice", ErrQualificationInvariant)
	}

	var sortedBuf [8]NodeVersionReport
	var sortedNodes []NodeVersionReport
	if len(observedNodes) <= len(sortedBuf) {
		sortedNodes = sortedBuf[:0]
	} else {
		sortedNodes = make([]NodeVersionReport, 0, len(observedNodes))
	}
	for i := range observedNodes {
		rep := observedNodes[i]
		if !rep.Valid() {
			return fmt.Errorf("%w: invalid report for node %q", ErrQualificationInvariant, rep.NodeID)
		}
		sortedNodes = append(sortedNodes, rep)
	}
	slices.SortFunc(sortedNodes, func(a, b NodeVersionReport) int {
		return strings.Compare(a.NodeID, b.NodeID)
	})
	for i := 1; i < len(sortedNodes); i++ {
		if sortedNodes[i].NodeID == sortedNodes[i-1].NodeID {
			return fmt.Errorf("%w: duplicate report for node %q", ErrQualificationInvariant, sortedNodes[i].NodeID)
		}
	}

	var reachBuf [8]NodeVersionReport
	var reachable []NodeVersionReport
	if len(sortedNodes) <= len(reachBuf) {
		reachable = reachBuf[:0]
	} else {
		reachable = make([]NodeVersionReport, 0, len(sortedNodes))
	}
	allSupportTarget := state.TargetVersion != nil
	for _, rep := range sortedNodes {
		if rep.State != NodeStateUnreachable {
			reachable = append(reachable, rep)
		}
		if state.TargetVersion != nil && !rep.Supports(*state.TargetVersion) {
			allSupportTarget = false
		}
	}
	if _, err := ValidateMixedVersionCluster(state.ActiveVersion, reachable); err != nil {
		return fmt.Errorf("%w: mixed-version validation failed: %v", ErrQualificationInvariant, err)
	}

	// Verify every node's runtime FeatureGate matches state.ActiveVersion and
	// keeps N+1 features gated OFF whenever the cluster is still mixed.
	var gateBuf [8]NodeGateVersion
	var gates []NodeGateVersion
	if len(gateVersions) <= len(gateBuf) {
		gates = gateBuf[:0]
	} else {
		gates = make([]NodeGateVersion, 0, len(gateVersions))
	}
	gates = append(gates, gateVersions...)
	slices.SortFunc(gates, func(a, b NodeGateVersion) int {
		return strings.Compare(a.NodeID, b.NodeID)
	})
	mixedCluster := state.TargetVersion != nil && !allSupportTarget
	if mixedCluster && state.ActiveVersion.Compare(*state.TargetVersion) >= 0 {
		return fmt.Errorf("%w: active_version %s advanced to target %s while cluster is still mixed",
			ErrQualificationInvariant, state.ActiveVersion, *state.TargetVersion)
	}
	for _, g := range gates {
		if g.Version != state.ActiveVersion {
			return fmt.Errorf("%w: node %q feature gate active=%s disagrees with cluster active=%s",
				ErrQualificationInvariant, g.NodeID, g.Version, state.ActiveVersion)
		}
		if mixedCluster {
			for _, f := range nPlusOneFeatures {
				if f.Enabled(g.Version) {
					return fmt.Errorf("%w: N+1 feature %q enabled on node %q while cluster is mixed (active=%s target=%s)",
						ErrQualificationInvariant, FeatureName(f), g.NodeID, g.Version, *state.TargetVersion)
				}
			}
		}
	}

	// Verify Raft quorum health and leader liveness across all groups.
	for _, g := range groups {
		rf := len(g.Replicas)
		if rf == 0 {
			return fmt.Errorf("%w: group %q has no replicas", ErrQualificationInvariant, g.GroupID)
		}
		quorum := rf/2 + 1
		healthy := 0
		for _, r := range g.Replicas {
			idx, ok := findNodeReportIndex(sortedNodes, r)
			if !ok {
				return fmt.Errorf("%w: group %q replica %q missing from observed nodes", ErrQualificationInvariant, g.GroupID, r)
			}
			if sortedNodes[idx].State.Healthy() {
				healthy++
			}
		}
		if healthy < quorum {
			return fmt.Errorf("%w: group %q quorum degraded (%d/%d healthy, need %d)",
				ErrQualificationInvariant, g.GroupID, healthy, rf, quorum)
		}
		if g.LeaderNode != "" {
			idx, ok := findNodeReportIndex(sortedNodes, g.LeaderNode)
			if !ok {
				return fmt.Errorf("%w: group %q leader %q is not healthy (state=%q)",
					ErrQualificationInvariant, g.GroupID, g.LeaderNode, "")
			}
			if !sortedNodes[idx].State.Healthy() {
				return fmt.Errorf("%w: group %q leader %q is not healthy (state=%q)",
					ErrQualificationInvariant, g.GroupID, g.LeaderNode, sortedNodes[idx].State)
			}
		}
	}
	return nil
}

// VerifyPlanExecutionOrder validates a recorded trace of executed rolling
// upgrade actions against plan and initialGroups:
//   - Every node in plan.NodeOrder is drained, upgraded, and verified in order.
//   - No node leading any Raft group is drained before leadership is transferred
//     to another healthy replica in that group.
//   - Every Raft group maintains healthy replicas >= floor(RF/2)+1 during every
//     drain window.
//   - Finalize occurs strictly after every node in plan.NodeOrder is verified.
func VerifyPlanExecutionOrder(
	plan RollingUpgradePlan,
	initialGroups []RaftGroupTopology,
	events []PlanExecutionEvent,
) error {
	if !plan.Safe {
		return fmt.Errorf("%w: plan is not marked safe", ErrQualificationInvariant)
	}

	var nodeIdx bytemap.Table[uint32]
	var nodeFlags []uint8
	internNode := func(id string) uint32 {
		if idx, ok := nodeIdx.GetString(id); ok {
			return idx
		}
		idx := uint32(len(nodeFlags))
		nodeIdx.PutString(id, idx)
		nodeFlags = append(nodeFlags, 0)
		return idx
	}

	var groupIdx bytemap.Table[uint32]
	groups := make([]qualGroupState, 0, len(initialGroups))
	totalReplicas := 0
	for _, g := range initialGroups {
		totalReplicas += len(g.Replicas)
	}
	replicaSlab := make([]uint32, 0, totalReplicas)

	for _, id := range plan.NodesAlreadyAtTarget {
		idx := internNode(id)
		nodeFlags[idx] |= qualNodeUpgraded | qualNodeVerified
	}
	for _, g := range initialGroups {
		leader := int32(-1)
		if g.LeaderNode != "" {
			leader = int32(internNode(g.LeaderNode))
		}
		start := len(replicaSlab)
		for _, r := range g.Replicas {
			replicaSlab = append(replicaSlab, internNode(r))
		}
		reps := replicaSlab[start:len(replicaSlab):len(replicaSlab)]
		if gi, ok := groupIdx.GetString(g.GroupID); ok {
			groups[gi] = qualGroupState{id: g.GroupID, leader: leader, replicas: reps}
		} else {
			groupIdx.PutString(g.GroupID, uint32(len(groups)))
			groups = append(groups, qualGroupState{id: g.GroupID, leader: leader, replicas: reps})
		}
	}

	drainOrder := make([]uint32, 0, len(plan.NodeOrder))
	finalized := false

	for i, ev := range events {
		if finalized {
			return fmt.Errorf("%w: event %d (%s) occurred after finalize", ErrQualificationInvariant, i, ev.Action)
		}
		switch ev.Action {
		case StepActionTransferLeader:
			if ev.GroupID == "" || ev.NodeID == "" || ev.TransferTargetNode == "" {
				return fmt.Errorf("%w: event %d transfer_leader missing group/node/target", ErrQualificationInvariant, i)
			}
			if ev.NodeID == ev.TransferTargetNode {
				return fmt.Errorf("%w: event %d transfer_leader self-transfer on %q", ErrQualificationInvariant, i, ev.NodeID)
			}
			srcIdx := internNode(ev.NodeID)
			dstIdx := internNode(ev.TransferTargetNode)
			if gi, ok := groupIdx.GetString(ev.GroupID); ok {
				g := &groups[gi]
				if g.leader >= 0 && g.leader != int32(srcIdx) {
					return fmt.Errorf("%w: event %d transfer_leader from %q but current leader of %q is not %q",
						ErrQualificationInvariant, i, ev.NodeID, ev.GroupID, ev.NodeID)
				}
				if g.replicas != nil && !slices.Contains(g.replicas, dstIdx) {
					return fmt.Errorf("%w: event %d transfer target %q is not a replica of %q",
						ErrQualificationInvariant, i, ev.TransferTargetNode, ev.GroupID)
				}
				if nodeFlags[dstIdx]&qualNodeDraining != 0 {
					return fmt.Errorf("%w: event %d transfer target %q is currently draining",
						ErrQualificationInvariant, i, ev.TransferTargetNode)
				}
				g.leader = int32(dstIdx)
			} else {
				if nodeFlags[dstIdx]&qualNodeDraining != 0 {
					return fmt.Errorf("%w: event %d transfer target %q is currently draining",
						ErrQualificationInvariant, i, ev.TransferTargetNode)
				}
				groupIdx.PutString(ev.GroupID, uint32(len(groups)))
				groups = append(groups, qualGroupState{id: ev.GroupID, leader: int32(dstIdx)})
			}

		case StepActionDrainNode:
			if ev.NodeID == "" {
				return fmt.Errorf("%w: event %d drain_node missing node_id", ErrQualificationInvariant, i)
			}
			nIdx := internNode(ev.NodeID)
			for gi := range groups {
				if groups[gi].leader == int32(nIdx) {
					return fmt.Errorf("%w: event %d drained leader %q of group %q without prior transfer_leader",
						ErrQualificationInvariant, i, ev.NodeID, groups[gi].id)
				}
			}
			nodeFlags[nIdx] |= qualNodeDraining
			for gi := range groups {
				g := &groups[gi]
				if !slices.Contains(g.replicas, nIdx) {
					continue
				}
				quorum := len(g.replicas)/2 + 1
				healthy := 0
				for _, r := range g.replicas {
					if nodeFlags[r]&qualNodeDraining == 0 {
						healthy++
					}
				}
				if healthy < quorum {
					return fmt.Errorf("%w: event %d draining %q dropped group %q healthy count to %d < quorum %d",
						ErrQualificationInvariant, i, ev.NodeID, g.id, healthy, quorum)
				}
			}
			drainOrder = append(drainOrder, nIdx)

		case StepActionUpgradeNode:
			nIdx := internNode(ev.NodeID)
			if nodeFlags[nIdx]&qualNodeDraining == 0 {
				return fmt.Errorf("%w: event %d upgrade_node %q without prior drain_node", ErrQualificationInvariant, i, ev.NodeID)
			}
			nodeFlags[nIdx] |= qualNodeUpgraded

		case StepActionVerifyNode:
			nIdx := internNode(ev.NodeID)
			if nodeFlags[nIdx]&qualNodeUpgraded == 0 {
				return fmt.Errorf("%w: event %d verify_node %q without prior upgrade_node", ErrQualificationInvariant, i, ev.NodeID)
			}
			nodeFlags[nIdx] &^= qualNodeDraining
			nodeFlags[nIdx] |= qualNodeVerified

		case StepActionFinalize:
			for _, nodeID := range plan.NodeOrder {
				nIdx, ok := nodeIdx.GetString(nodeID)
				if !ok || nodeFlags[nIdx]&qualNodeVerified == 0 {
					return fmt.Errorf("%w: event %d finalize attempted before node %q verified",
						ErrQualificationInvariant, i, nodeID)
				}
			}
			finalized = true

		default:
			return fmt.Errorf("%w: event %d unknown action %q", ErrQualificationInvariant, i, ev.Action)
		}
	}

	if len(drainOrder) != len(plan.NodeOrder) {
		return fmt.Errorf("%w: executed drain order length %d does not match planned order %v",
			ErrQualificationInvariant, len(drainOrder), plan.NodeOrder)
	}
	for i, wantID := range plan.NodeOrder {
		wantIdx, ok := nodeIdx.GetString(wantID)
		if !ok || drainOrder[i] != wantIdx {
			return fmt.Errorf("%w: executed drain order does not match planned order %v",
				ErrQualificationInvariant, plan.NodeOrder)
		}
	}
	if plan.TargetVersion.Compare(plan.ActiveVersion) > 0 && !finalized {
		return fmt.Errorf("%w: rolling upgrade trace never finalized target %s", ErrQualificationInvariant, plan.TargetVersion)
	}
	return nil
}

// VerifyDowngradeFencing proves that a finalized cluster state deterministically
// rejects a stale older binary across peer admission, mixed-minor preface
// negotiation, and downgrade Prepare attempts.
func VerifyDowngradeFencing(
	finalized ClusterUpgradeState,
	stalePeer NodeVersionReport,
	localEndpoint PeerPrefaceEndpoint,
	staleEndpoint PeerPrefaceEndpoint,
) error {
	if err := finalized.Valid(); err != nil {
		return fmt.Errorf("%w: finalized state invalid: %v", ErrQualificationInvariant, err)
	}
	if stalePeer.MaxVersion.Compare(finalized.ActiveVersion) >= 0 {
		return fmt.Errorf("%w: stalePeer max %s is not below active %s",
			ErrQualificationInvariant, stalePeer.MaxVersion, finalized.ActiveVersion)
	}

	if err := ValidateJoiningPeer(finalized, stalePeer); !errors.Is(err, ErrVersionDowngrade) || !errors.Is(err, ErrPeerOutOfWindow) {
		return fmt.Errorf("%w: ValidateJoiningPeer(stale) = %v, want ErrVersionDowngrade+ErrPeerOutOfWindow",
			ErrQualificationInvariant, err)
	}

	if _, err := NegotiatePreface(localEndpoint, staleEndpoint, finalized.ActiveVersion, true); !errors.Is(err, ErrVersionDowngrade) {
		return fmt.Errorf("%w: NegotiatePreface(stale, allowMixedMinor=true) = %v, want ErrVersionDowngrade",
			ErrQualificationInvariant, err)
	}

	localReport := NodeVersionReport{
		NodeID:        localEndpoint.NodeID,
		MinVersion:    localEndpoint.Version.MinSupported,
		MaxVersion:    localEndpoint.Version.MaxSupported,
		BinaryVersion: localEndpoint.Version.BinaryVersion,
		State:         NodeStateReady,
	}
	if localReport.NodeID == "" {
		localReport.NodeID = "local"
	}
	if _, err := finalized.Prepare(
		stalePeer.NodeVersion().BinaryVersion,
		"downgrade-fence-check",
		[]NodeVersionReport{localReport},
		time.Now().UTC(),
	); !errors.Is(err, ErrVersionDowngrade) {
		return fmt.Errorf("%w: Prepare(downgrade %s -> %s) = %v, want ErrVersionDowngrade",
			ErrQualificationInvariant, finalized.ActiveVersion, stalePeer.NodeVersion().BinaryVersion, err)
	}
	return nil
}
