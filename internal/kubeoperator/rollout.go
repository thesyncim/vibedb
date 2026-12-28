package kubeoperator

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/clusterversion"
	"github.com/thesyncim/vibedb/internal/memlife"
)

const (
	shardMemberFlagLeader uint8 = 1 << iota
	shardMemberFlagHealthy
	shardMemberFlagCaughtUp
)

type shardMemberEntry struct {
	health ShardMemberHealth
	flags  uint8
}

type shardMemberIndex struct {
	byPod   bytemap.Table[uint32]
	entries []shardMemberEntry
}

func (idx *shardMemberIndex) build(members []ShardMemberHealth) {
	idx.byPod.Reserve(len(members))
	if cap(idx.entries) < len(members) {
		idx.entries = make([]shardMemberEntry, 0, len(members))
	}
	for _, m := range members {
		var flags uint8
		if m.Role == ShardRoleLeader {
			flags |= shardMemberFlagLeader
		}
		if m.Healthy {
			flags |= shardMemberFlagHealthy
		}
		if m.CaughtUp {
			flags |= shardMemberFlagCaughtUp
		}
		slot := uint32(len(idx.entries))
		idx.entries = append(idx.entries, shardMemberEntry{health: m, flags: flags})
		idx.byPod.PutString(m.PodName, slot)
	}
}

func (idx *shardMemberIndex) has(podName string) bool {
	if idx == nil {
		return false
	}
	return idx.byPod.HasString(podName)
}

func (idx *shardMemberIndex) lookup(podName string) (ShardMemberHealth, uint8, bool) {
	if idx == nil {
		return ShardMemberHealth{}, 0, false
	}
	slot, ok := idx.byPod.GetString(podName)
	if !ok {
		return ShardMemberHealth{}, 0, false
	}
	e := idx.entries[slot]
	return e.health, e.flags, true
}

func (idx *shardMemberIndex) isLeader(podName string) bool {
	if idx == nil {
		return false
	}
	slot, ok := idx.byPod.GetString(podName)
	return ok && idx.entries[slot].flags&shardMemberFlagLeader != 0
}

const (
	maxPooledMembers  = 1024
	maxPooledPodBytes = 64 << 10
)

var memberIndexPool = memlife.NewPool(nil, (*shardMemberIndex).release)

func acquireMemberIndex(members []ShardMemberHealth) *shardMemberIndex {
	if len(members) == 0 {
		return nil
	}
	idx := memberIndexPool.Get()
	idx.build(members)
	return idx
}

func (idx *shardMemberIndex) release() bool {
	// Check the copied names before Reset truncates the byte arena.
	keep := cap(idx.entries) <= maxPooledMembers && idx.byPod.ArenaBytes() <= maxPooledPodBytes
	idx.entries = memlife.ResetSlice(idx.entries, maxPooledMembers)
	idx.byPod.Reset()
	return keep
}

func (r *Reconciler) markRolloutWait(key NamespacedName, now time.Time) time.Time {
	r.waitMu.Lock()
	defer r.waitMu.Unlock()
	if r.rolloutWaitSince == nil {
		r.rolloutWaitSince = make(map[NamespacedName]time.Time)
	}
	if start, ok := r.rolloutWaitSince[key]; ok {
		return start
	}
	r.rolloutWaitSince[key] = now
	return now
}

func (r *Reconciler) resetRolloutWait(key NamespacedName) {
	r.waitMu.Lock()
	delete(r.rolloutWaitSince, key)
	r.waitMu.Unlock()
}

func (r *Reconciler) setRolloutWait(key NamespacedName, t time.Time) {
	r.waitMu.Lock()
	if r.rolloutWaitSince == nil {
		r.rolloutWaitSince = make(map[NamespacedName]time.Time)
	}
	r.rolloutWaitSince[key] = t
	r.waitMu.Unlock()
}

func (r *Reconciler) hasRolloutWait(key NamespacedName) bool {
	r.waitMu.Lock()
	defer r.waitMu.Unlock()
	_, ok := r.rolloutWaitSince[key]
	return ok
}

func (r *Reconciler) reconcileRollingUpgrade(
	ctx context.Context,
	key NamespacedName,
	cluster *VibeDBCluster,
	desired *VibeDBCluster,
	status *VibeDBClusterStatus,
	allShardPods []Pod,
	plan rolloutPlan,
	quorumHealthy bool,
	memberByPod *shardMemberIndex,
) (ReconcileResult, bool, error) {
	now := r.now()

	// Gate 1: Never roll any pod when Raft quorum is unhealthy.
	if desired.VerifyQuorumBeforeRoll() && !quorumHealthy {
		status.Phase = PhaseDegraded
		status.setUpgradeConditions(cluster.Metadata.Generation, ConditionTrue,
			"WaitingForQuorum", "rolling upgrade paused: Raft quorum is unhealthy",
			"QuorumUnhealthy", "rolling upgrade paused until Raft quorum recovers", now)
		if err := r.updateStatus(ctx, cluster, *status); err != nil {
			return ReconcileResult{}, false, err
		}
		return ReconcileResult{Requeue: true, RequeueAfter: r.requeueDelay()}, false, nil
	}

	// Gate 2: Require all desired shard pods to exist, be Ready, and report Raft replica catch-up
	// before rolling the next pod or completing the upgrade.
	waitingReason := ""
	if int32(len(allShardPods)) < desired.Spec.Shards.Replicas {
		waitingReason = fmt.Sprintf("waiting for replacement shard pod (%d/%d present)", len(allShardPods), desired.Spec.Shards.Replicas)
	} else {
		for _, pod := range allShardPods {
			if !isPodReady(pod) {
				waitingReason = fmt.Sprintf("waiting for shard pod %s to become ready", pod.Metadata.Name)
				break
			}
			if r.Admin != nil {
				member, flags, ok := memberByPod.lookup(pod.Metadata.Name)
				if !ok {
					var hErr error
					member, hErr = r.Admin.GetPodHealth(ctx, desired, pod.Metadata.Name)
					if hErr != nil {
						waitingReason = fmt.Sprintf("waiting for shard pod %s health: %v", pod.Metadata.Name, hErr)
						break
					}
					if member.Healthy {
						flags |= shardMemberFlagHealthy
					}
					if member.CaughtUp {
						flags |= shardMemberFlagCaughtUp
					}
				}
				if flags&(shardMemberFlagHealthy|shardMemberFlagCaughtUp) != (shardMemberFlagHealthy | shardMemberFlagCaughtUp) {
					waitingReason = fmt.Sprintf("waiting for shard pod %s Raft replica catch-up (healthy=%t caughtUp=%t lag=%d)",
						pod.Metadata.Name, member.Healthy, member.CaughtUp, member.LagEntries)
					break
				}
			}
		}
	}

	if waitingReason != "" {
		waitSince := r.markRolloutWait(key, now)
		if now.Sub(waitSince) >= desired.ReadinessTimeout() {
			status.Phase = PhaseDegraded
			status.setUpgradeConditions(cluster.Metadata.Generation, ConditionFalse,
				"UpgradeReadinessTimeout", fmt.Sprintf("rolling upgrade timed out after %s: %s", desired.ReadinessTimeout(), waitingReason),
				"UpgradeReadinessTimeout", waitingReason, now)
		} else {
			status.Phase = PhaseUpgrading
			status.setUpgradeConditions(cluster.Metadata.Generation, ConditionTrue,
				"WaitingForPodCatchUp", waitingReason,
				"Upgrading", waitingReason, now)
		}
		if err := r.updateStatus(ctx, cluster, *status); err != nil {
			return ReconcileResult{}, false, err
		}
		return ReconcileResult{Requeue: true, RequeueAfter: r.requeueDelay()}, false, nil
	}

	// All pods are ready and caught up; clear wait timer.
	r.resetRolloutWait(key)
	targetVer, hasTargetVer := clusterversion.TargetVersionFromImage(desired.Spec.Image)
	if plan.shards == 0 {
		if r.UpgradeControl != nil {
			if status.ReadyGateways < desired.Spec.Gateways.Replicas || plan.gateways > 0 {
				status.Phase = PhaseUpgrading
				status.setUpgradeConditions(cluster.Metadata.Generation, ConditionTrue,
					"WaitingForGateways", fmt.Sprintf("waiting for gateway pods to finish rolling to %s (%d/%d ready, %d outdated)", desired.Spec.Image, status.ReadyGateways, desired.Spec.Gateways.Replicas, plan.gateways),
					"Upgrading", "waiting for all gateway pods to roll before finalizing active version", now)
				if err := r.updateStatus(ctx, cluster, *status); err != nil {
					return ReconcileResult{}, false, err
				}
				return ReconcileResult{Requeue: true, RequeueAfter: r.requeueDelay()}, false, nil
			}
			if hasTargetVer {
				finalState, finErr := r.UpgradeControl.Finalize(ctx, desired, targetVer)
				if finErr != nil {
					status.Phase = PhaseDegraded
					status.setUpgradeConditions(cluster.Metadata.Generation, ConditionFalse,
						"UpgradeFinalizeFailed", finErr.Error(), "UpgradeFinalizeFailed", finErr.Error(), now)
					_ = r.updateStatus(ctx, cluster, *status)
					return ReconcileResult{}, false, finErr
				}
				if finalState.ActiveVersion.Valid() {
					status.ActiveVersion = finalState.ActiveVersion.String()
				}
			}
		}
		// Upgrade rollout, final pod catch-up, and active-version finalization are complete.
		return ReconcileResult{}, true, nil
	}

	// Ensure cluster upgrade coordinator has locked TargetVersion in CAS (PhaseRolling)
	// before evicting any shard pod.
	if r.UpgradeControl != nil && hasTargetVer {
		upState, prepErr := r.UpgradeControl.EnsureRolling(ctx, desired, targetVer)
		if prepErr != nil {
			status.Phase = PhaseDegraded
			status.setUpgradeConditions(cluster.Metadata.Generation, ConditionFalse,
				"UpgradePrepareFailed", prepErr.Error(), "UpgradePrepareFailed", prepErr.Error(), now)
			_ = r.updateStatus(ctx, cluster, *status)
			return ReconcileResult{}, false, prepErr
		}
		if upState.ActiveVersion.Valid() {
			status.ActiveVersion = upState.ActiveVersion.String()
		}
	}

	victim := allShardPods[plan.next].Metadata.Name
	// Before deleting a Raft leader pod, transfer leadership and drain gracefully.
	if plan.leader && r.Admin != nil {
		if drainErr := r.Admin.TransferLeadershipAndDrain(ctx, desired, victim, desired.DrainTimeout()); drainErr != nil {
			status.Phase = PhaseDegraded
			status.setUpgradeConditions(cluster.Metadata.Generation, ConditionFalse,
				"LeaderDrainFailed", drainErr.Error(), "LeaderDrainFailed", drainErr.Error(), now)
			_ = r.updateStatus(ctx, cluster, *status)
			return ReconcileResult{}, false, drainErr
		}
	}

	// Delete the chosen pod; StatefulSet (OnDelete) will recreate it with the new template.
	if err := r.Client.DeletePod(ctx, cluster.Metadata.Namespace, victim, int64Ptr(defaultPodGracePeriod)); err != nil {
		return ReconcileResult{}, false, err
	}
	r.setRolloutWait(key, now)

	status.Phase = PhaseUpgrading
	status.setUpgradeConditions(cluster.Metadata.Generation, ConditionTrue,
		"RollingPod", fmt.Sprintf("rolling shard pod %s to %s (%d remaining)", victim, desired.Spec.Image, plan.shards-1),
		"Upgrading", fmt.Sprintf("rolling shard pod %s", victim), now)
	if err := r.updateStatus(ctx, cluster, *status); err != nil {
		return ReconcileResult{}, false, err
	}
	return ReconcileResult{Requeue: true, RequeueAfter: r.requeueDelay()}, false, nil
}

func (r *Reconciler) listComponentPods(ctx context.Context, namespace, clusterName, component string) ([]Pod, error) {
	selector := fmt.Sprintf("%s=%s,%s=%s", LabelCluster, clusterName, LabelComponent, component)
	list, err := r.Client.ListPods(ctx, namespace, selector)
	if err != nil {
		return nil, err
	}
	if list == nil {
		return nil, nil
	}
	return list.Items, nil
}

func isPodReady(pod Pod) bool {
	if pod.Metadata.DeletionTimestamp != nil {
		return false
	}
	if pod.Status.Phase != "Running" {
		return false
	}
	for _, cond := range pod.Status.Conditions {
		if cond.Type == "Ready" {
			return cond.Status == ConditionTrue
		}
	}
	return false
}

func countReadyPods(pods []Pod) int32 {
	var count int32
	for _, p := range pods {
		if isPodReady(p) {
			count++
		}
	}
	return count
}

func (status *VibeDBClusterStatus) setUpgradeConditions(
	generation int64,
	upgradingStatus ConditionStatus,
	upgradingReason, upgradingMessage string,
	readyReason, readyMessage string,
	now time.Time,
) {
	status.SetCondition(Condition{
		Type:               ConditionUpgrading,
		Status:             upgradingStatus,
		ObservedGeneration: generation,
		Reason:             upgradingReason,
		Message:            upgradingMessage,
	}, now)
	status.SetCondition(Condition{
		Type:               ConditionReady,
		Status:             ConditionFalse,
		ObservedGeneration: generation,
		Reason:             readyReason,
		Message:            readyMessage,
	}, now)
}

func (pod *Pod) containerImage(name string) string {
	for i := range pod.Spec.Containers {
		if pod.Spec.Containers[i].Name == name {
			return pod.Spec.Containers[i].Image
		}
	}
	if len(pod.Spec.Containers) > 0 {
		return pod.Spec.Containers[0].Image
	}
	return ""
}

func (pod *Pod) outdated(container, image, tlsHash string) bool {
	return pod.containerImage(container) != image ||
		tlsHash != "" && pod.Metadata.Annotations[AnnotationTLSHash] != tlsHash
}

// next indexes the observed shard pods and is valid only when shards > 0.
type rolloutPlan struct {
	shards, gateways int
	next             int
	leader           bool
}

// Select a single replacement without copying or sorting pod objects. Roll
// followers first, then leaders, highest ordinal and then highest name first.
func (members *shardMemberIndex) planRollout(shards, gateways []Pod, image, tlsHash, leaderName string) rolloutPlan {
	var plan rolloutPlan
	var bestOrdinal int
	for i := range shards {
		if !shards[i].outdated("shard", image, tlsHash) {
			continue
		}
		name := shards[i].Metadata.Name
		leader := leaderName != "" && name == leaderName || members.isLeader(name)
		ordinal := extractOrdinal(name)
		if plan.shards == 0 || (plan.leader && !leader) ||
			(leader == plan.leader && (ordinal > bestOrdinal ||
				ordinal == bestOrdinal && name > shards[plan.next].Metadata.Name)) {
			plan.next, plan.leader, bestOrdinal = i, leader, ordinal
		}
		plan.shards++
	}
	for i := range gateways {
		if gateways[i].outdated("gateway", image, tlsHash) {
			plan.gateways++
		}
	}
	return plan
}

func extractOrdinal(podName string) int {
	cut := strings.LastIndexByte(podName, '-')
	if cut < 0 || cut == len(podName)-1 {
		return -1
	}
	n, err := strconv.Atoi(podName[cut+1:])
	if err != nil {
		return -1
	}
	return n
}

// Only ready pods missing from the membership snapshot need a join RPC.
func (members *shardMemberIndex) appendJoinCandidates(dst []string, pods []Pod) []string {
	start := len(dst)
	for i := range pods {
		name := pods[i].Metadata.Name
		if isPodReady(pods[i]) && !members.has(name) {
			dst = append(dst, name)
		}
	}
	slices.SortFunc(dst[start:], comparePodNames)
	return dst
}

func comparePodNames(a, b string) int {
	oi, oj := extractOrdinal(a), extractOrdinal(b)
	if oi < oj {
		return -1
	}
	if oi > oj {
		return 1
	}
	return strings.Compare(a, b)
}

func extractImageTag(image string) string {
	if idx := strings.LastIndexByte(image, '@'); idx >= 0 {
		return image[idx+1:]
	}
	if idx := strings.LastIndexByte(image, ':'); idx >= 0 {
		tag := image[idx+1:]
		if !strings.Contains(tag, "/") {
			return tag
		}
	}
	return image
}
