package clusterversion

import (
	"errors"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
)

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
	observedNodes map[string]NodeVersionReport,
	groups []RaftGroupTopology,
	gateVersions map[string]Version,
	nPlusOneFeatures []Feature,
) error {
	if err := state.Valid(); err != nil {
		return fmt.Errorf("%w: invalid upgrade state: %v", ErrQualificationInvariant, err)
	}
	if len(observedNodes) == 0 {
		return fmt.Errorf("%w: empty observed node map", ErrQualificationInvariant)
	}

	nodeIDs := make([]string, 0, len(observedNodes))
	for id := range observedNodes {
		nodeIDs = append(nodeIDs, id)
	}
	sort.Strings(nodeIDs)

	var reachable []NodeVersionReport
	allSupportTarget := state.TargetVersion != nil
	for _, id := range nodeIDs {
		rep := observedNodes[id]
		if rep.NodeID == "" {
			rep.NodeID = id
		}
		if rep.NodeID != id || !rep.Valid() {
			return fmt.Errorf("%w: invalid report for node %q", ErrQualificationInvariant, id)
		}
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
	gateIDs := make([]string, 0, len(gateVersions))
	for id := range gateVersions {
		gateIDs = append(gateIDs, id)
	}
	sort.Strings(gateIDs)
	mixedCluster := state.TargetVersion != nil && !allSupportTarget
	if mixedCluster && state.ActiveVersion.Compare(*state.TargetVersion) >= 0 {
		return fmt.Errorf("%w: active_version %s advanced to target %s while cluster is still mixed",
			ErrQualificationInvariant, state.ActiveVersion, *state.TargetVersion)
	}
	for _, id := range gateIDs {
		gv := gateVersions[id]
		if gv != state.ActiveVersion {
			return fmt.Errorf("%w: node %q feature gate active=%s disagrees with cluster active=%s",
				ErrQualificationInvariant, id, gv, state.ActiveVersion)
		}
		if mixedCluster {
			for _, f := range nPlusOneFeatures {
				if f.Enabled(gv) {
					return fmt.Errorf("%w: N+1 feature %q enabled on node %q while cluster is mixed (active=%s target=%s)",
						ErrQualificationInvariant, FeatureName(f), id, gv, *state.TargetVersion)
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
			rep, ok := observedNodes[r]
			if !ok {
				return fmt.Errorf("%w: group %q replica %q missing from observed nodes", ErrQualificationInvariant, g.GroupID, r)
			}
			if rep.State.Healthy() {
				healthy++
			}
		}
		if healthy < quorum {
			return fmt.Errorf("%w: group %q quorum degraded (%d/%d healthy, need %d)",
				ErrQualificationInvariant, g.GroupID, healthy, rf, quorum)
		}
		if g.LeaderNode != "" {
			leaderRep, ok := observedNodes[g.LeaderNode]
			if !ok || !leaderRep.State.Healthy() {
				return fmt.Errorf("%w: group %q leader %q is not healthy (state=%q)",
					ErrQualificationInvariant, g.GroupID, g.LeaderNode, leaderRep.State)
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

	leaders := make(map[string]string, len(initialGroups))
	groupReplicas := make(map[string][]string, len(initialGroups))
	draining := make(map[string]bool)
	upgraded := make(map[string]bool)
	verified := make(map[string]bool)
	for _, id := range plan.NodesAlreadyAtTarget {
		upgraded[id] = true
		verified[id] = true
	}
	for _, g := range initialGroups {
		leaders[g.GroupID] = g.LeaderNode
		groupReplicas[g.GroupID] = append([]string(nil), g.Replicas...)
	}

	var drainOrder []string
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
			if cur, ok := leaders[ev.GroupID]; ok && cur != "" && cur != ev.NodeID {
				return fmt.Errorf("%w: event %d transfer_leader from %q but current leader of %q is %q",
					ErrQualificationInvariant, i, ev.NodeID, ev.GroupID, cur)
			}
			if reps, ok := groupReplicas[ev.GroupID]; ok && !slices.Contains(reps, ev.TransferTargetNode) {
				return fmt.Errorf("%w: event %d transfer target %q is not a replica of %q",
					ErrQualificationInvariant, i, ev.TransferTargetNode, ev.GroupID)
			}
			if draining[ev.TransferTargetNode] {
				return fmt.Errorf("%w: event %d transfer target %q is currently draining",
					ErrQualificationInvariant, i, ev.TransferTargetNode)
			}
			leaders[ev.GroupID] = ev.TransferTargetNode

		case StepActionDrainNode:
			if ev.NodeID == "" {
				return fmt.Errorf("%w: event %d drain_node missing node_id", ErrQualificationInvariant, i)
			}
			for gID, leader := range leaders {
				if leader == ev.NodeID {
					return fmt.Errorf("%w: event %d drained leader %q of group %q without prior transfer_leader",
						ErrQualificationInvariant, i, ev.NodeID, gID)
				}
			}
			draining[ev.NodeID] = true
			for gID, reps := range groupReplicas {
				if !slices.Contains(reps, ev.NodeID) {
					continue
				}
				quorum := len(reps)/2 + 1
				healthy := 0
				for _, r := range reps {
					if !draining[r] {
						healthy++
					}
				}
				if healthy < quorum {
					return fmt.Errorf("%w: event %d draining %q dropped group %q healthy count to %d < quorum %d",
						ErrQualificationInvariant, i, ev.NodeID, gID, healthy, quorum)
				}
			}
			drainOrder = append(drainOrder, ev.NodeID)

		case StepActionUpgradeNode:
			if !draining[ev.NodeID] {
				return fmt.Errorf("%w: event %d upgrade_node %q without prior drain_node", ErrQualificationInvariant, i, ev.NodeID)
			}
			upgraded[ev.NodeID] = true

		case StepActionVerifyNode:
			if !upgraded[ev.NodeID] {
				return fmt.Errorf("%w: event %d verify_node %q without prior upgrade_node", ErrQualificationInvariant, i, ev.NodeID)
			}
			delete(draining, ev.NodeID)
			verified[ev.NodeID] = true

		case StepActionFinalize:
			for _, nodeID := range plan.NodeOrder {
				if !verified[nodeID] {
					return fmt.Errorf("%w: event %d finalize attempted before node %q verified",
						ErrQualificationInvariant, i, nodeID)
				}
			}
			finalized = true

		default:
			return fmt.Errorf("%w: event %d unknown action %q", ErrQualificationInvariant, i, ev.Action)
		}
	}

	if !slices.Equal(drainOrder, plan.NodeOrder) {
		return fmt.Errorf("%w: executed drain order %v does not match planned order %v",
			ErrQualificationInvariant, drainOrder, plan.NodeOrder)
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
		map[string]NodeVersionReport{localReport.NodeID: localReport},
		time.Now().UTC(),
	); !errors.Is(err, ErrVersionDowngrade) {
		return fmt.Errorf("%w: Prepare(downgrade %s -> %s) = %v, want ErrVersionDowngrade",
			ErrQualificationInvariant, finalized.ActiveVersion, stalePeer.NodeVersion().BinaryVersion, err)
	}
	return nil
}
