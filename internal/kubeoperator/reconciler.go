package kubeoperator

import (
	"context"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/clusterrestore"
	"github.com/thesyncim/vibedb/internal/clusterversion"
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

func (idx *shardMemberIndex) reset(members []ShardMemberHealth) {
	idx.byPod.Reset()
	idx.entries = idx.entries[:0]
	if len(members) == 0 {
		return
	}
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
	defaultRequeueDelay     = 5 * time.Second
	defaultPodGracePeriod   = int64(60)
	maxRestoreOpFileBytes   = 64 << 20
	defaultCertWarningAhead = 24 * time.Hour
)

// ReconcileResult directs the controller whether to re-enqueue a cluster key.
type ReconcileResult struct {
	Requeue      bool
	RequeueAfter time.Duration
}

// Reconciler implements idempotent convergence for VibeDBCluster custom resources.
type Reconciler struct {
	Client         KubeClient
	Admin          ClusterAdminClient
	UpgradeControl UpgradeControlClient
	Metrics        *OperatorMetrics
	Now            func() time.Time
	RequeueDelay   time.Duration
	RestoreRunner  func(ctx context.Context, cluster *VibeDBCluster) error

	waitMu           sync.Mutex
	rolloutWaitSince map[NamespacedName]time.Time
	memberIndexPool  sync.Pool
}

func (r *Reconciler) acquireMemberIndex(members []ShardMemberHealth) *shardMemberIndex {
	if len(members) == 0 {
		return nil
	}
	var idx *shardMemberIndex
	if v := r.memberIndexPool.Get(); v != nil {
		idx = v.(*shardMemberIndex)
	} else {
		idx = &shardMemberIndex{}
	}
	idx.reset(members)
	return idx
}

func (r *Reconciler) releaseMemberIndex(idx *shardMemberIndex) {
	if idx == nil {
		return
	}
	idx.byPod.Reset()
	clear(idx.entries)
	idx.entries = idx.entries[:0]
	r.memberIndexPool.Put(idx)
}

// NewReconciler constructs a Reconciler with safe defaults.
func NewReconciler(client KubeClient, admin ClusterAdminClient, metrics *OperatorMetrics) *Reconciler {
	return &Reconciler{
		Client:           client,
		Admin:            admin,
		Metrics:          metrics,
		RequeueDelay:     defaultRequeueDelay,
		rolloutWaitSince: make(map[NamespacedName]time.Time),
	}
}

func (r *Reconciler) now() time.Time {
	if r.Now != nil {
		return r.Now().UTC()
	}
	return time.Now().UTC()
}

func (r *Reconciler) requeueDelay() time.Duration {
	if r.RequeueDelay > 0 {
		return r.RequeueDelay
	}
	return defaultRequeueDelay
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
	if r.rolloutWaitSince != nil {
		delete(r.rolloutWaitSince, key)
	}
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

// Reconcile converges Kubernetes resources and Raft cluster state toward the
// desired specification of the named VibeDBCluster.
func (r *Reconciler) Reconcile(ctx context.Context, key NamespacedName) (res ReconcileResult, err error) {
	start := r.now()
	resultLabel := "success"
	defer func() {
		if err != nil {
			resultLabel = "error"
		} else if res.Requeue || res.RequeueAfter > 0 {
			resultLabel = "requeue"
		}
		if r.Metrics != nil {
			r.Metrics.ObserveReconcile(key.Namespace, key.Name, resultLabel, r.now().Sub(start), err)
		}
	}()

	if r.Client == nil {
		return ReconcileResult{}, errors.New("reconciler: KubeClient is nil")
	}

	cluster, err := r.Client.GetCluster(ctx, key.Namespace, key.Name)
	if err != nil {
		if IsNotFound(err) {
			r.resetRolloutWait(key)
			if r.Metrics != nil {
				r.Metrics.ClearCluster(key.Namespace, key.Name)
			}
			return ReconcileResult{}, nil
		}
		return ReconcileResult{}, err
	}

	// 1. Deletion & Finalizer teardown.
	if cluster.Metadata.DeletionTimestamp != nil {
		if err := r.reconcileDelete(ctx, cluster); err != nil {
			return ReconcileResult{}, err
		}
		r.resetRolloutWait(key)
		if r.Metrics != nil {
			r.Metrics.ClearCluster(key.Namespace, key.Name)
		}
		return ReconcileResult{}, nil
	}

	// Ensure finalizer is attached before mutating child resources.
	if !hasFinalizer(cluster, FinalizerName) {
		updated := cluster.DeepCopy()
		updated.Metadata.Finalizers = append(updated.Metadata.Finalizers, FinalizerName)
		cluster, err = r.Client.UpdateCluster(ctx, updated)
		if err != nil {
			return ReconcileResult{}, err
		}
	}

	// 2. Apply defaults & validate spec.
	desired := cluster.DeepCopy()
	desired.ApplyDefaults()
	status := cluster.Status
	status.ObservedGeneration = cluster.Metadata.Generation

	if valErr := desired.Validate(); valErr != nil {
		status.Phase = PhaseDegraded
		status.SetCondition(Condition{
			Type:               ConditionReady,
			Status:             ConditionFalse,
			ObservedGeneration: cluster.Metadata.Generation,
			Reason:             "InvalidSpec",
			Message:            valErr.Error(),
		}, r.now())
		_ = r.updateStatus(ctx, cluster, status)
		return ReconcileResult{}, valErr
	}

	// 3. Paused guard.
	if desired.Spec.Paused {
		resultLabel = "paused"
		if status.Phase == "" {
			status.Phase = PhasePending
		}
		status.SetCondition(Condition{
			Type:               ConditionReady,
			Status:             ConditionUnknown,
			ObservedGeneration: cluster.Metadata.Generation,
			Reason:             "ReconciliationPaused",
			Message:            "reconciliation paused because spec.paused=true",
		}, r.now())
		if err := r.updateStatus(ctx, cluster, status); err != nil {
			return ReconcileResult{}, err
		}
		return ReconcileResult{}, nil
	}

	// 4. Inspect TLS secret for validity, expiry, and rotation hash.
	tlsState, err := r.inspectTLS(ctx, desired)
	if err != nil {
		return ReconcileResult{}, err
	}
	if tlsState.valid {
		status.TLSSecretHash = tlsState.hash
	}
	status.SetCondition(Condition{
		Type:               ConditionTLSCertsValid,
		Status:             tlsState.condStatus,
		ObservedGeneration: cluster.Metadata.Generation,
		Reason:             tlsState.reason,
		Message:            tlsState.message,
	}, r.now())

	// 5. One-shot Restore reconciliation.
	if desired.Spec.Restore != nil {
		opKey := desired.Spec.Restore.RestoreOperationKey()
		if status.LastRestoreOperation != opKey && cluster.Metadata.Annotations[AnnotationRestoredOperation] != opKey {
			status.Phase = PhaseRestoring
			status.SetCondition(Condition{
				Type:               ConditionReady,
				Status:             ConditionFalse,
				ObservedGeneration: cluster.Metadata.Generation,
				Reason:             "Restoring",
				Message:            fmt.Sprintf("executing restore operation %s", opKey),
			}, r.now())
			if err := r.updateStatus(ctx, cluster, status); err != nil {
				return ReconcileResult{}, err
			}
			if restoreErr := r.executeRestore(ctx, desired); restoreErr != nil {
				status.Phase = PhaseDegraded
				status.SetCondition(Condition{
					Type:               ConditionReady,
					Status:             ConditionFalse,
					ObservedGeneration: cluster.Metadata.Generation,
					Reason:             "RestoreFailed",
					Message:            restoreErr.Error(),
				}, r.now())
				_ = r.updateStatus(ctx, cluster, status)
				return ReconcileResult{}, restoreErr
			}
			status.LastRestoreOperation = opKey
		}
	}

	// 6. Inspect existing Shard StatefulSet & enforce minimum quorum scale-in guard.
	shardSTSName := shardStatefulSetName(cluster.Metadata.Name)
	existingSTS, err := r.Client.GetStatefulSet(ctx, cluster.Metadata.Namespace, shardSTSName)
	hasExistingSTS := false
	var currentSTSReplicas int32
	if err == nil && existingSTS != nil && existingSTS.Spec.Replicas != nil {
		hasExistingSTS = true
		currentSTSReplicas = *existingSTS.Spec.Replicas
	} else if err != nil && !IsNotFound(err) {
		return ReconcileResult{}, err
	}

	desiredShards := desired.Spec.Shards.Replicas
	if desiredShards < MinQuorumShards && !desired.Spec.Shards.AllowUnsafeScaleBelowQuorum {
		status.Phase = PhaseDegraded
		status.SetCondition(Condition{
			Type:               ConditionReady,
			Status:             ConditionFalse,
			ObservedGeneration: cluster.Metadata.Generation,
			Reason:             "UnsafeScaleBelowQuorum",
			Message:            ErrUnsafeScaleBelowQuorum.Error(),
		}, r.now())
		status.SetCondition(Condition{
			Type:               ConditionQuorumHealthy,
			Status:             ConditionFalse,
			ObservedGeneration: cluster.Metadata.Generation,
			Reason:             "UnsafeScaleBelowQuorum",
			Message:            ErrUnsafeScaleBelowQuorum.Error(),
		}, r.now())
		_ = r.updateStatus(ctx, cluster, status)
		return ReconcileResult{}, ErrUnsafeScaleBelowQuorum
	}

	// During scale-in, keep current StatefulSet replicas until the highest-ordinal
	// shard node is drained and removed via ClusterAdminClient.
	effectiveSTSReplicas := desiredShards
	scalingIn := hasExistingSTS && currentSTSReplicas > desiredShards
	scalingOut := hasExistingSTS && currentSTSReplicas < desiredShards
	if scalingIn {
		effectiveSTSReplicas = currentSTSReplicas
	}

	// 6b. Pre-mutation version monotonicity & adjacent-step guard when UpgradeControl is wired.
	// Prevents downgrading or version-skipping StatefulSet/Deployment templates before any pod rolls.
	var (
		observedUpgradeState clusterversion.ClusterUpgradeState
		hasUpgradeState      bool
	)
	targetVer, hasTargetVer := clusterversion.TargetVersionFromImage(desired.Spec.Image)
	if r.UpgradeControl != nil {
		if upState, upErr := r.UpgradeControl.Status(ctx, desired); upErr == nil && upState.ActiveVersion.Valid() {
			observedUpgradeState = upState
			hasUpgradeState = true
			status.ActiveVersion = upState.ActiveVersion.String()
			if hasTargetVer {
				if targetVer.Compare(upState.ActiveVersion) < 0 {
					fenceErr := fmt.Errorf("%w: desired image %q (%s) is below active cluster version %s",
						clusterversion.ErrVersionDowngrade, desired.Spec.Image, targetVer, upState.ActiveVersion)
					status.Phase = PhaseDegraded
					status.SetCondition(Condition{
						Type:               ConditionUpgrading,
						Status:             ConditionFalse,
						ObservedGeneration: cluster.Metadata.Generation,
						Reason:             "VersionDowngradeRejected",
						Message:            fenceErr.Error(),
					}, r.now())
					status.SetCondition(Condition{
						Type:               ConditionReady,
						Status:             ConditionFalse,
						ObservedGeneration: cluster.Metadata.Generation,
						Reason:             "VersionDowngradeRejected",
						Message:            fenceErr.Error(),
					}, r.now())
					_ = r.updateStatus(ctx, cluster, status)
					return ReconcileResult{}, fenceErr
				}
				if !clusterversion.IsAdjacentUpgradeStep(upState.ActiveVersion, targetVer) {
					skipErr := fmt.Errorf("%w: desired image %q (%s) skips beyond N+1 from active %s",
						clusterversion.ErrVersionSkip, desired.Spec.Image, targetVer, upState.ActiveVersion)
					status.Phase = PhaseDegraded
					status.SetCondition(Condition{
						Type:               ConditionUpgrading,
						Status:             ConditionFalse,
						ObservedGeneration: cluster.Metadata.Generation,
						Reason:             "VersionSkipRejected",
						Message:            skipErr.Error(),
					}, r.now())
					status.SetCondition(Condition{
						Type:               ConditionReady,
						Status:             ConditionFalse,
						ObservedGeneration: cluster.Metadata.Generation,
						Reason:             "VersionSkipRejected",
						Message:            skipErr.Error(),
					}, r.now())
					_ = r.updateStatus(ctx, cluster, status)
					return ReconcileResult{}, skipErr
				}
			}
		}
	}

	// 7. Converge Kubernetes resources (Services, ConfigMap, PDBs, StatefulSet, Deployment, Backup CronJob).
	if err := r.convergeResources(ctx, desired, effectiveSTSReplicas, tlsState); err != nil {
		return ReconcileResult{}, err
	}

	// 8. Reconcile backup verification status if enabled.
	r.reconcileBackupStatus(ctx, desired, &status)

	// 9. Observe live shard & gateway pods.
	shardPods, err := r.listComponentPods(ctx, cluster.Metadata.Namespace, cluster.Metadata.Name, "shard")
	if err != nil {
		return ReconcileResult{}, err
	}
	gatewayPods, err := r.listComponentPods(ctx, cluster.Metadata.Namespace, cluster.Metadata.Name, "gateway")
	if err != nil {
		return ReconcileResult{}, err
	}
	readyShards := countReadyPods(shardPods)
	readyGateways := countReadyPods(gatewayPods)
	status.ReadyShards = readyShards
	status.ReadyGateways = readyGateways

	// 10. Query Raft quorum health from ClusterAdminClient.
	var quorum ClusterQuorumStatus
	var quorumErr error
	quorumHealthy := true
	if r.Admin != nil && len(shardPods) > 0 {
		quorum, quorumErr = r.Admin.GetQuorumStatus(ctx, desired)
		if quorumErr != nil {
			quorumHealthy = false
			status.SetCondition(Condition{
				Type:               ConditionQuorumHealthy,
				Status:             ConditionFalse,
				ObservedGeneration: cluster.Metadata.Generation,
				Reason:             "QuorumCheckFailed",
				Message:            quorumErr.Error(),
			}, r.now())
		} else if !quorum.QuorumHealthy {
			quorumHealthy = false
			msg := quorum.Reason
			if msg == "" {
				msg = fmt.Sprintf("healthy voters %d/%d below quorum", quorum.HealthyVoters, quorum.TotalVoters)
			}
			status.SetCondition(Condition{
				Type:               ConditionQuorumHealthy,
				Status:             ConditionFalse,
				ObservedGeneration: cluster.Metadata.Generation,
				Reason:             "QuorumUnhealthy",
				Message:            msg,
			}, r.now())
		} else {
			status.SetCondition(Condition{
				Type:               ConditionQuorumHealthy,
				Status:             ConditionTrue,
				ObservedGeneration: cluster.Metadata.Generation,
				Reason:             "QuorumHealthy",
				Message:            fmt.Sprintf("leader=%s healthy=%d/%d", quorum.LeaderPod, quorum.HealthyVoters, quorum.TotalVoters),
			}, r.now())
		}
	} else {
		quorumHealthy = len(shardPods) >= int(MinQuorum(desiredShards)) && readyShards >= MinQuorum(desiredShards)
		qCondStatus := ConditionFalse
		qReason := "WaitingForPods"
		if quorumHealthy {
			qCondStatus = ConditionTrue
			qReason = "PodsReady"
		}
		status.SetCondition(Condition{
			Type:               ConditionQuorumHealthy,
			Status:             qCondStatus,
			ObservedGeneration: cluster.Metadata.Generation,
			Reason:             qReason,
			Message:            fmt.Sprintf("%d/%d shard pods ready", readyShards, desiredShards),
		}, r.now())
	}

	memberByPod := r.acquireMemberIndex(quorum.Members)
	defer r.releaseMemberIndex(memberByPod)

	// 11. Scale-out: wait for new pods to become ready and join them into the Raft cluster.
	if r.Admin != nil && quorumErr == nil && quorum.QuorumHealthy && len(quorum.Members) > 0 {
		var sortBuf [8]Pod
		sortedAsc := appendPodsSortedByOrdinal(sortBuf[:0], shardPods, false)
		joinedAny := false
		for _, pod := range sortedAsc {
			if !isPodReady(pod) {
				continue
			}
			if memberByPod.has(pod.Metadata.Name) {
				continue
			}
			if joinErr := r.Admin.JoinNode(ctx, desired, pod.Metadata.Name); joinErr != nil {
				status.Phase = PhaseDegraded
				status.SetCondition(Condition{
					Type:               ConditionReady,
					Status:             ConditionFalse,
					ObservedGeneration: cluster.Metadata.Generation,
					Reason:             "JoinNodeFailed",
					Message:            joinErr.Error(),
				}, r.now())
				_ = r.updateStatus(ctx, cluster, status)
				return ReconcileResult{}, joinErr
			}
			joinedAny = true
		}
		if joinedAny {
			status.Phase = PhaseScaling
			status.SetCondition(Condition{
				Type:               ConditionReady,
				Status:             ConditionFalse,
				ObservedGeneration: cluster.Metadata.Generation,
				Reason:             "ScalingOut",
				Message:            "joined newly created shard pod(s) into Raft cluster",
			}, r.now())
			if err := r.updateStatus(ctx, cluster, status); err != nil {
				return ReconcileResult{}, err
			}
			return ReconcileResult{Requeue: true, RequeueAfter: r.requeueDelay()}, nil
		}
	}
	if scalingOut && readyShards < desiredShards {
		status.Phase = PhaseScaling
		status.SetCondition(Condition{
			Type:               ConditionReady,
			Status:             ConditionFalse,
			ObservedGeneration: cluster.Metadata.Generation,
			Reason:             "ScalingOut",
			Message:            fmt.Sprintf("waiting for scaled shard pods (%d/%d ready)", readyShards, desiredShards),
		}, r.now())
		if err := r.updateStatus(ctx, cluster, status); err != nil {
			return ReconcileResult{}, err
		}
		return ReconcileResult{Requeue: true, RequeueAfter: r.requeueDelay()}, nil
	}

	// 12. Scale-in: drain & remove highest-ordinal node BEFORE shrinking StatefulSet replicas.
	if scalingIn {
		if desired.VerifyQuorumBeforeRoll() && !quorumHealthy {
			status.Phase = PhaseDegraded
			status.SetCondition(Condition{
				Type:               ConditionReady,
				Status:             ConditionFalse,
				ObservedGeneration: cluster.Metadata.Generation,
				Reason:             "ScaleInPausedQuorumUnhealthy",
				Message:            "refusing to drain and shrink shards while Raft quorum is unhealthy",
			}, r.now())
			if err := r.updateStatus(ctx, cluster, status); err != nil {
				return ReconcileResult{}, err
			}
			return ReconcileResult{Requeue: true, RequeueAfter: r.requeueDelay()}, nil
		}
		if readyShards < currentSTSReplicas {
			status.Phase = PhaseScaling
			status.SetCondition(Condition{
				Type:               ConditionReady,
				Status:             ConditionFalse,
				ObservedGeneration: cluster.Metadata.Generation,
				Reason:             "ScalingInWaitingForPods",
				Message:            fmt.Sprintf("waiting for all %d current shard pods to be ready before draining", currentSTSReplicas),
			}, r.now())
			if err := r.updateStatus(ctx, cluster, status); err != nil {
				return ReconcileResult{}, err
			}
			return ReconcileResult{Requeue: true, RequeueAfter: r.requeueDelay()}, nil
		}
		victimPod := fmt.Sprintf("%s-%d", shardSTSName, currentSTSReplicas-1)
		if r.Admin != nil {
			if drainErr := r.Admin.DrainAndRemoveNode(ctx, desired, victimPod, desired.DrainTimeout()); drainErr != nil {
				status.Phase = PhaseDegraded
				status.SetCondition(Condition{
					Type:               ConditionReady,
					Status:             ConditionFalse,
					ObservedGeneration: cluster.Metadata.Generation,
					Reason:             "DrainAndRemoveFailed",
					Message:            drainErr.Error(),
				}, r.now())
				_ = r.updateStatus(ctx, cluster, status)
				return ReconcileResult{}, drainErr
			}
		}
		nextReplicas := currentSTSReplicas - 1
		if _, err := r.Client.ApplyStatefulSet(ctx, buildShardStatefulSet(desired, nextReplicas, tlsState)); err != nil {
			return ReconcileResult{}, err
		}
		if _, err := r.Client.ApplyPodDisruptionBudget(ctx, buildShardPDB(desired, nextReplicas)); err != nil {
			return ReconcileResult{}, err
		}
		status.Phase = PhaseScaling
		status.SetCondition(Condition{
			Type:               ConditionReady,
			Status:             ConditionFalse,
			ObservedGeneration: cluster.Metadata.Generation,
			Reason:             "ScalingIn",
			Message:            fmt.Sprintf("drained %s and shrunk shard StatefulSet to %d", victimPod, nextReplicas),
		}, r.now())
		if err := r.updateStatus(ctx, cluster, status); err != nil {
			return ReconcileResult{}, err
		}
		return ReconcileResult{Requeue: true, RequeueAfter: r.requeueDelay()}, nil
	}

	// 13. Quorum-safe Raft-aware rolling upgrade (image change or valid TLS secret rotation).
	// Never roll pods onto an invalid/expired TLS secret.
	effectiveTLSHashForRoll := ""
	if tlsState.valid {
		effectiveTLSHashForRoll = tlsState.hash
	}
	outdatedPods := findOutdatedShardPods(shardPods, desired.Spec.Image, effectiveTLSHashForRoll)
	outdatedGateways := findOutdatedGatewayPods(gatewayPods, desired.Spec.Image, effectiveTLSHashForRoll)
	upgradeNeedsFinalize := r.UpgradeControl != nil && hasUpgradeState &&
		(observedUpgradeState.Phase.Active() || (hasTargetVer && targetVer.Compare(observedUpgradeState.ActiveVersion) > 0))
	upgradeInProgress := len(outdatedPods) > 0 || r.hasRolloutWait(key) ||
		cluster.Status.Phase == PhaseUpgrading ||
		(cluster.Status.CurrentImage != "" && cluster.Status.CurrentImage != desired.Spec.Image) ||
		upgradeNeedsFinalize ||
		(r.UpgradeControl != nil && len(outdatedGateways) > 0)
	if upgradeInProgress {
		res, done, err := r.reconcileRollingUpgrade(ctx, key, cluster, desired, &status, shardPods, outdatedPods, gatewayPods, outdatedGateways, quorum, quorumHealthy, memberByPod)
		if !done || err != nil {
			return res, err
		}
	}
	r.resetRolloutWait(key)
	status.SetCondition(Condition{
		Type:               ConditionUpgrading,
		Status:             ConditionFalse,
		ObservedGeneration: cluster.Metadata.Generation,
		Reason:             "UpToDate",
		Message:            "all shard pods match desired image and TLS revision",
	}, r.now())

	// 14. Steady-state status convergence.
	allShardsReady := readyShards == desiredShards
	allGatewaysReady := readyGateways == desired.Spec.Gateways.Replicas

	switch {
	case !allShardsReady || !allGatewaysReady:
		if cluster.Status.Phase == "" || cluster.Status.Phase == PhasePending || cluster.Status.Phase == PhaseBootstrapping {
			status.Phase = PhaseBootstrapping
		} else if !quorumHealthy {
			status.Phase = PhaseDegraded
		} else {
			status.Phase = PhaseBootstrapping
		}
		status.SetCondition(Condition{
			Type:               ConditionReady,
			Status:             ConditionFalse,
			ObservedGeneration: cluster.Metadata.Generation,
			Reason:             "WaitingForPods",
			Message:            fmt.Sprintf("shards=%d/%d gateways=%d/%d ready", readyShards, desiredShards, readyGateways, desired.Spec.Gateways.Replicas),
		}, r.now())
		if err := r.updateStatus(ctx, cluster, status); err != nil {
			return ReconcileResult{}, err
		}
		return ReconcileResult{Requeue: true, RequeueAfter: r.requeueDelay()}, nil

	case desired.VerifyQuorumBeforeRoll() && !quorumHealthy:
		status.Phase = PhaseDegraded
		status.SetCondition(Condition{
			Type:               ConditionReady,
			Status:             ConditionFalse,
			ObservedGeneration: cluster.Metadata.Generation,
			Reason:             "QuorumUnhealthy",
			Message:            "Raft quorum is unhealthy",
		}, r.now())
		if err := r.updateStatus(ctx, cluster, status); err != nil {
			return ReconcileResult{}, err
		}
		return ReconcileResult{Requeue: true, RequeueAfter: r.requeueDelay()}, nil

	case !tlsState.valid:
		status.Phase = PhaseDegraded
		status.SetCondition(Condition{
			Type:               ConditionReady,
			Status:             ConditionFalse,
			ObservedGeneration: cluster.Metadata.Generation,
			Reason:             tlsState.reason,
			Message:            tlsState.message,
		}, r.now())
		if err := r.updateStatus(ctx, cluster, status); err != nil {
			return ReconcileResult{}, err
		}
		return ReconcileResult{Requeue: true, RequeueAfter: r.requeueDelay()}, nil

	default:
		status.Phase = PhaseRunning
		status.CurrentImage = desired.Spec.Image
		if r.UpgradeControl != nil {
			if upState, stErr := r.UpgradeControl.Status(ctx, desired); stErr == nil && upState.ActiveVersion.Valid() {
				status.ActiveVersion = upState.ActiveVersion.String()
			} else if status.ActiveVersion == "" && quorum.ActiveVersion != "" {
				status.ActiveVersion = quorum.ActiveVersion
			}
		} else if quorum.ActiveVersion != "" {
			status.ActiveVersion = quorum.ActiveVersion
		} else {
			status.ActiveVersion = extractImageTag(desired.Spec.Image)
		}
		status.SetCondition(Condition{
			Type:               ConditionReady,
			Status:             ConditionTrue,
			ObservedGeneration: cluster.Metadata.Generation,
			Reason:             "ClusterReady",
			Message:            fmt.Sprintf("all %d shards and %d gateways are healthy", desiredShards, desired.Spec.Gateways.Replicas),
		}, r.now())
		if err := r.updateStatus(ctx, cluster, status); err != nil {
			return ReconcileResult{}, err
		}
		return ReconcileResult{}, nil
	}
}

func (r *Reconciler) reconcileRollingUpgrade(
	ctx context.Context,
	key NamespacedName,
	cluster *VibeDBCluster,
	desired *VibeDBCluster,
	status *VibeDBClusterStatus,
	allShardPods []Pod,
	outdatedPods []Pod,
	gatewayPods []Pod,
	outdatedGateways []Pod,
	quorum ClusterQuorumStatus,
	quorumHealthy bool,
	memberByPod *shardMemberIndex,
) (ReconcileResult, bool, error) {
	now := r.now()

	// Gate 1: Never roll any pod when Raft quorum is unhealthy.
	if desired.VerifyQuorumBeforeRoll() && !quorumHealthy {
		status.Phase = PhaseDegraded
		status.SetCondition(Condition{
			Type:               ConditionUpgrading,
			Status:             ConditionTrue,
			ObservedGeneration: cluster.Metadata.Generation,
			Reason:             "WaitingForQuorum",
			Message:            "rolling upgrade paused: Raft quorum is unhealthy",
		}, now)
		status.SetCondition(Condition{
			Type:               ConditionReady,
			Status:             ConditionFalse,
			ObservedGeneration: cluster.Metadata.Generation,
			Reason:             "QuorumUnhealthy",
			Message:            "rolling upgrade paused until Raft quorum recovers",
		}, now)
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
			if pod.Metadata.DeletionTimestamp != nil || !isPodReady(pod) {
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
			status.SetCondition(Condition{
				Type:               ConditionUpgrading,
				Status:             ConditionFalse,
				ObservedGeneration: cluster.Metadata.Generation,
				Reason:             "UpgradeReadinessTimeout",
				Message:            fmt.Sprintf("rolling upgrade timed out after %s: %s", desired.ReadinessTimeout(), waitingReason),
			}, now)
			status.SetCondition(Condition{
				Type:               ConditionReady,
				Status:             ConditionFalse,
				ObservedGeneration: cluster.Metadata.Generation,
				Reason:             "UpgradeReadinessTimeout",
				Message:            waitingReason,
			}, now)
			if err := r.updateStatus(ctx, cluster, *status); err != nil {
				return ReconcileResult{}, false, err
			}
			return ReconcileResult{Requeue: true, RequeueAfter: r.requeueDelay()}, false, nil
		}
		status.Phase = PhaseUpgrading
		status.SetCondition(Condition{
			Type:               ConditionUpgrading,
			Status:             ConditionTrue,
			ObservedGeneration: cluster.Metadata.Generation,
			Reason:             "WaitingForPodCatchUp",
			Message:            waitingReason,
		}, now)
		status.SetCondition(Condition{
			Type:               ConditionReady,
			Status:             ConditionFalse,
			ObservedGeneration: cluster.Metadata.Generation,
			Reason:             "Upgrading",
			Message:            waitingReason,
		}, now)
		if err := r.updateStatus(ctx, cluster, *status); err != nil {
			return ReconcileResult{}, false, err
		}
		return ReconcileResult{Requeue: true, RequeueAfter: r.requeueDelay()}, false, nil
	}

	// All pods are ready and caught up; clear wait timer.
	r.resetRolloutWait(key)
	targetVer, hasTargetVer := clusterversion.TargetVersionFromImage(desired.Spec.Image)
	if len(outdatedPods) == 0 {
		if r.UpgradeControl != nil {
			if int32(len(gatewayPods)) < desired.Spec.Gateways.Replicas ||
				countReadyPods(gatewayPods) < desired.Spec.Gateways.Replicas ||
				len(outdatedGateways) > 0 {
				status.Phase = PhaseUpgrading
				status.SetCondition(Condition{
					Type:               ConditionUpgrading,
					Status:             ConditionTrue,
					ObservedGeneration: cluster.Metadata.Generation,
					Reason:             "WaitingForGateways",
					Message:            fmt.Sprintf("waiting for gateway pods to finish rolling to %s (%d/%d ready, %d outdated)", desired.Spec.Image, countReadyPods(gatewayPods), desired.Spec.Gateways.Replicas, len(outdatedGateways)),
				}, now)
				status.SetCondition(Condition{
					Type:               ConditionReady,
					Status:             ConditionFalse,
					ObservedGeneration: cluster.Metadata.Generation,
					Reason:             "Upgrading",
					Message:            "waiting for all gateway pods to roll before finalizing active version",
				}, now)
				if err := r.updateStatus(ctx, cluster, *status); err != nil {
					return ReconcileResult{}, false, err
				}
				return ReconcileResult{Requeue: true, RequeueAfter: r.requeueDelay()}, false, nil
			}
			if hasTargetVer {
				finalState, finErr := r.UpgradeControl.Finalize(ctx, desired, targetVer)
				if finErr != nil {
					status.Phase = PhaseDegraded
					status.SetCondition(Condition{
						Type:               ConditionUpgrading,
						Status:             ConditionFalse,
						ObservedGeneration: cluster.Metadata.Generation,
						Reason:             "UpgradeFinalizeFailed",
						Message:            finErr.Error(),
					}, now)
					status.SetCondition(Condition{
						Type:               ConditionReady,
						Status:             ConditionFalse,
						ObservedGeneration: cluster.Metadata.Generation,
						Reason:             "UpgradeFinalizeFailed",
						Message:            finErr.Error(),
					}, now)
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
			status.SetCondition(Condition{
				Type:               ConditionUpgrading,
				Status:             ConditionFalse,
				ObservedGeneration: cluster.Metadata.Generation,
				Reason:             "UpgradePrepareFailed",
				Message:            prepErr.Error(),
			}, now)
			status.SetCondition(Condition{
				Type:               ConditionReady,
				Status:             ConditionFalse,
				ObservedGeneration: cluster.Metadata.Generation,
				Reason:             "UpgradePrepareFailed",
				Message:            prepErr.Error(),
			}, now)
			_ = r.updateStatus(ctx, cluster, *status)
			return ReconcileResult{}, false, prepErr
		}
		if upState.ActiveVersion.Valid() {
			status.ActiveVersion = upState.ActiveVersion.String()
		}
	}

	// Select exactly 1 pod to roll per reconcile pass: non-leaders first (highest ordinal first),
	// Raft leader strictly last!
	var nonLeaders, leaders []Pod
	for _, pod := range outdatedPods {
		if isLeaderPod(pod.Metadata.Name, quorum, memberByPod) {
			leaders = append(leaders, pod)
		} else {
			nonLeaders = append(nonLeaders, pod)
		}
	}
	nonLeaders = sortPodsByOrdinal(nonLeaders, true)
	leaders = sortPodsByOrdinal(leaders, true)

	var victim Pod
	victimIsLeader := false
	if len(nonLeaders) > 0 {
		victim = nonLeaders[0]
	} else {
		victim = leaders[0]
		victimIsLeader = true
	}

	// Before deleting a Raft leader pod, transfer leadership and drain gracefully.
	if victimIsLeader && r.Admin != nil {
		if drainErr := r.Admin.TransferLeadershipAndDrain(ctx, desired, victim.Metadata.Name, desired.DrainTimeout()); drainErr != nil {
			status.Phase = PhaseDegraded
			status.SetCondition(Condition{
				Type:               ConditionUpgrading,
				Status:             ConditionFalse,
				ObservedGeneration: cluster.Metadata.Generation,
				Reason:             "LeaderDrainFailed",
				Message:            drainErr.Error(),
			}, now)
			status.SetCondition(Condition{
				Type:               ConditionReady,
				Status:             ConditionFalse,
				ObservedGeneration: cluster.Metadata.Generation,
				Reason:             "LeaderDrainFailed",
				Message:            drainErr.Error(),
			}, now)
			_ = r.updateStatus(ctx, cluster, *status)
			return ReconcileResult{}, false, drainErr
		}
	}

	// Delete the chosen pod; StatefulSet (OnDelete) will recreate it with the new template.
	if err := r.Client.DeletePod(ctx, cluster.Metadata.Namespace, victim.Metadata.Name, int64Ptr(defaultPodGracePeriod)); err != nil {
		return ReconcileResult{}, false, err
	}
	r.setRolloutWait(key, now)

	status.Phase = PhaseUpgrading
	status.SetCondition(Condition{
		Type:               ConditionUpgrading,
		Status:             ConditionTrue,
		ObservedGeneration: cluster.Metadata.Generation,
		Reason:             "RollingPod",
		Message:            fmt.Sprintf("rolling shard pod %s to %s (%d remaining)", victim.Metadata.Name, desired.Spec.Image, len(outdatedPods)-1),
	}, now)
	status.SetCondition(Condition{
		Type:               ConditionReady,
		Status:             ConditionFalse,
		ObservedGeneration: cluster.Metadata.Generation,
		Reason:             "Upgrading",
		Message:            fmt.Sprintf("rolling shard pod %s", victim.Metadata.Name),
	}, now)
	if err := r.updateStatus(ctx, cluster, *status); err != nil {
		return ReconcileResult{}, false, err
	}
	return ReconcileResult{Requeue: true, RequeueAfter: r.requeueDelay()}, false, nil
}

func (r *Reconciler) reconcileDelete(ctx context.Context, cluster *VibeDBCluster) error {
	if !hasFinalizer(cluster, FinalizerName) {
		return nil
	}
	// Best-effort cleanup of backup CronJob before releasing finalizer.
	if err := r.Client.DeleteCronJob(ctx, cluster.Metadata.Namespace, backupCronJobName(cluster.Metadata.Name)); err != nil && !IsNotFound(err) {
		return err
	}
	updated := cluster.DeepCopy()
	updated.Metadata.Finalizers = removeFinalizer(updated.Metadata.Finalizers, FinalizerName)
	_, err := r.Client.UpdateCluster(ctx, updated)
	return err
}

func (r *Reconciler) updateStatus(ctx context.Context, cluster *VibeDBCluster, status VibeDBClusterStatus) error {
	payload := cluster.DeepCopy()
	payload.Status = status
	if _, err := r.Client.UpdateClusterStatus(ctx, payload); err != nil {
		return err
	}
	if r.Metrics != nil && status.Phase != "" {
		r.Metrics.SetClusterPhase(cluster.Metadata.Namespace, cluster.Metadata.Name, status.Phase)
	}
	return nil
}

type tlsInspection struct {
	secretName      string
	hash            string
	resourceVersion string
	valid           bool
	condStatus      ConditionStatus
	reason          string
	message         string
}

func (r *Reconciler) inspectTLS(ctx context.Context, cluster *VibeDBCluster) (tlsInspection, error) {
	if cluster.Spec.TLS.SecretName == "" {
		return tlsInspection{
			valid:      true,
			condStatus: ConditionTrue,
			reason:     "TLSNotConfigured",
			message:    "no custom TLS secret configured",
		}, nil
	}
	secret, err := r.Client.GetSecret(ctx, cluster.Metadata.Namespace, cluster.Spec.TLS.SecretName)
	if err != nil {
		if IsNotFound(err) {
			return tlsInspection{
				secretName: cluster.Spec.TLS.SecretName,
				valid:      false,
				condStatus: ConditionFalse,
				reason:     "SecretNotFound",
				message:    fmt.Sprintf("TLS secret %q not found", cluster.Spec.TLS.SecretName),
			}, nil
		}
		return tlsInspection{}, err
	}
	hash := hashSecretData(secret)
	now := r.now()
	var rotationWindow time.Duration
	if cluster.Spec.TLS.RotationInterval != "" {
		if d, parseErr := time.ParseDuration(cluster.Spec.TLS.RotationInterval); parseErr == nil && d > 0 {
			rotationWindow = d
		}
	}

	var earliestExpiry time.Time
	certsChecked := 0
	checkPEM := func(key string, raw []byte) *tlsInspection {
		rest := raw
		for len(rest) > 0 {
			var block *pem.Block
			block, rest = pem.Decode(rest)
			if block == nil {
				break
			}
			if block.Type != "CERTIFICATE" {
				continue
			}
			cert, parseErr := x509.ParseCertificate(block.Bytes)
			if parseErr != nil {
				return &tlsInspection{
					secretName:      secret.Metadata.Name,
					hash:            hash,
					resourceVersion: secret.Metadata.ResourceVersion,
					valid:           false,
					condStatus:      ConditionFalse,
					reason:          "CertificateParseError",
					message:         fmt.Sprintf("invalid certificate in %s/%s: %v", secret.Metadata.Name, key, parseErr),
				}
			}
			certsChecked++
			if now.After(cert.NotAfter) {
				return &tlsInspection{
					secretName:      secret.Metadata.Name,
					hash:            hash,
					resourceVersion: secret.Metadata.ResourceVersion,
					valid:           false,
					condStatus:      ConditionFalse,
					reason:          "CertificateExpired",
					message:         fmt.Sprintf("certificate %s in %s expired at %s", key, secret.Metadata.Name, cert.NotAfter.UTC().Format(time.RFC3339)),
				}
			}
			if now.Before(cert.NotBefore) {
				return &tlsInspection{
					secretName:      secret.Metadata.Name,
					hash:            hash,
					resourceVersion: secret.Metadata.ResourceVersion,
					valid:           false,
					condStatus:      ConditionFalse,
					reason:          "CertificateNotYetValid",
					message:         fmt.Sprintf("certificate %s in %s not valid until %s", key, secret.Metadata.Name, cert.NotBefore.UTC().Format(time.RFC3339)),
				}
			}
			if earliestExpiry.IsZero() || cert.NotAfter.Before(earliestExpiry) {
				earliestExpiry = cert.NotAfter
			}
		}
		return nil
	}

	var keyBuf [16]string
	keys := appendSortedMapKeys(keyBuf[:0], secret.Data)
	for _, k := range keys {
		if failure := checkPEM(k, secret.Data[k]); failure != nil {
			return *failure, nil
		}
	}
	sKeys := appendSortedMapKeys(keyBuf[:0], secret.StringData)
	for _, k := range sKeys {
		if failure := checkPEM(k, []byte(secret.StringData[k])); failure != nil {
			return *failure, nil
		}
	}

	if certsChecked > 0 && !earliestExpiry.IsZero() {
		warnWindow := defaultCertWarningAhead
		if rotationWindow > 0 && rotationWindow < warnWindow {
			warnWindow = rotationWindow
		}
		if earliestExpiry.Sub(now) <= warnWindow {
			return tlsInspection{
				secretName:      secret.Metadata.Name,
				hash:            hash,
				resourceVersion: secret.Metadata.ResourceVersion,
				valid:           true,
				condStatus:      ConditionTrue,
				reason:          "RotationDue",
				message:         fmt.Sprintf("TLS certificate expires at %s; rotation recommended", earliestExpiry.UTC().Format(time.RFC3339)),
			}, nil
		}
		return tlsInspection{
			secretName:      secret.Metadata.Name,
			hash:            hash,
			resourceVersion: secret.Metadata.ResourceVersion,
			valid:           true,
			condStatus:      ConditionTrue,
			reason:          "Valid",
			message:         fmt.Sprintf("verified %d TLS certificate(s); earliest expiry %s", certsChecked, earliestExpiry.UTC().Format(time.RFC3339)),
		}, nil
	}

	return tlsInspection{
		secretName:      secret.Metadata.Name,
		hash:            hash,
		resourceVersion: secret.Metadata.ResourceVersion,
		valid:           true,
		condStatus:      ConditionTrue,
		reason:          "SecretPresent",
		message:         fmt.Sprintf("TLS secret %q present (rv=%s)", secret.Metadata.Name, secret.Metadata.ResourceVersion),
	}, nil
}

func appendSortedMapKeys[V any](dst []string, m map[string]V) []string {
	start := len(dst)
	for k := range m {
		dst = append(dst, k)
	}
	slices.Sort(dst[start:])
	return dst
}

func hashSecretData(secret *Secret) string {
	h := sha256.New()
	var keyBuf [16]string
	keys := appendSortedMapKeys(keyBuf[:0], secret.Data)
	var sep [1]byte
	for _, k := range keys {
		_, _ = io.WriteString(h, "d:")
		_, _ = io.WriteString(h, k)
		_, _ = h.Write(sep[:])
		_, _ = h.Write(secret.Data[k])
		_, _ = h.Write(sep[:])
	}
	sKeys := appendSortedMapKeys(keyBuf[:0], secret.StringData)
	for _, k := range sKeys {
		_, _ = io.WriteString(h, "s:")
		_, _ = io.WriteString(h, k)
		_, _ = h.Write(sep[:])
		_, _ = io.WriteString(h, secret.StringData[k])
		_, _ = h.Write(sep[:])
	}
	return hex.EncodeToString(h.Sum(nil))
}

func (r *Reconciler) executeRestore(ctx context.Context, cluster *VibeDBCluster) error {
	if r.RestoreRunner != nil {
		return r.RestoreRunner(ctx, cluster)
	}
	spec := cluster.Spec.Restore
	if spec == nil {
		return nil
	}
	// When certified local restore inputs are supplied, invoke VibeDB's existing
	// RestoreGroup engine directly.
	if spec.RootDir != "" && spec.TemplatePath != "" && spec.OperationPath != "" && spec.ArtifactPath != "" {
		return r.executeLocalRestoreGroup(ctx, spec)
	}
	// Otherwise persist an authenticated restore tracking ConfigMap for cluster bootstrap.
	cm := &ConfigMap{
		TypeMeta: TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
		Metadata: ObjectMeta{
			Name:            cluster.Metadata.Name + "-restore",
			Namespace:       cluster.Metadata.Namespace,
			Labels:          clusterLabels(cluster, "restore"),
			OwnerReferences: []OwnerReference{ownerRef(cluster)},
		},
		Data: map[string]string{
			"operationID":  spec.RestoreOperationKey(),
			"backupURI":    spec.BackupURI,
			"pointInTime":  spec.PointInTime,
			"groupOrdinal": strconv.FormatUint(uint64(spec.GroupOrdinal), 10),
		},
	}
	_, err := r.Client.ApplyConfigMap(ctx, cm)
	return err
}

func (r *Reconciler) executeLocalRestoreGroup(ctx context.Context, spec *RestoreSpec) error {
	for _, p := range []string{spec.RootDir, spec.TemplatePath, spec.OperationPath, spec.ArtifactPath} {
		if !filepath.IsAbs(p) || filepath.Clean(p) != p {
			return fmt.Errorf("%w: restore path %q must be canonical and absolute", ErrInvalidClusterSpec, p)
		}
	}
	if err := os.MkdirAll(spec.RootDir, 0o700); err != nil {
		return err
	}
	template, err := readBoundedFile(spec.TemplatePath, RestoreTemplateMaxBytes)
	if err != nil {
		return err
	}
	opRaw, err := readBoundedFile(spec.OperationPath, maxRestoreOpFileBytes)
	if err != nil {
		return err
	}
	operation, err := clusterrestore.OpenOperation(opRaw)
	if err != nil {
		return err
	}
	artifact, err := os.Open(spec.ArtifactPath)
	if err != nil {
		return err
	}
	_, restoreErr := RestoreGroup(ctx, RestoreGroupConfig{
		Root:      spec.RootDir,
		Template:  template,
		Operation: operation,
		Ordinal:   spec.GroupOrdinal,
		Artifact:  artifact,
	})
	closeErr := artifact.Close()
	return errors.Join(restoreErr, closeErr)
}

func readBoundedFile(path string, maxBytes int64) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	raw, readErr := io.ReadAll(io.LimitReader(f, maxBytes+1))
	closeErr := f.Close()
	if readErr != nil || closeErr != nil || int64(len(raw)) == 0 || int64(len(raw)) > maxBytes {
		return nil, errors.Join(readErr, closeErr, fmt.Errorf("restore input %q empty or exceeds %d bytes", path, maxBytes))
	}
	return raw, nil
}

func (r *Reconciler) reconcileBackupStatus(ctx context.Context, cluster *VibeDBCluster, status *VibeDBClusterStatus) {
	now := r.now()
	if !cluster.Spec.Backup.Enabled {
		status.SetCondition(Condition{
			Type:               ConditionBackupHealthy,
			Status:             ConditionTrue,
			ObservedGeneration: cluster.Metadata.Generation,
			Reason:             "BackupDisabled",
			Message:            "scheduled backups are disabled",
		}, now)
		return
	}
	if r.Admin == nil {
		status.SetCondition(Condition{
			Type:               ConditionBackupHealthy,
			Status:             ConditionTrue,
			ObservedGeneration: cluster.Metadata.Generation,
			Reason:             "CronJobScheduled",
			Message:            fmt.Sprintf("backup CronJob scheduled (%s)", cluster.Spec.Backup.Schedule),
		}, now)
		return
	}
	bStatus, err := r.Admin.VerifyBackup(ctx, cluster)
	if err != nil {
		status.SetCondition(Condition{
			Type:               ConditionBackupHealthy,
			Status:             ConditionFalse,
			ObservedGeneration: cluster.Metadata.Generation,
			Reason:             "BackupVerifyFailed",
			Message:            err.Error(),
		}, now)
		return
	}
	if bStatus.LastBackupTime != nil {
		t := bStatus.LastBackupTime.UTC()
		status.LastBackupTime = &t
	}
	if bStatus.Healthy {
		msg := bStatus.Message
		if msg == "" {
			msg = fmt.Sprintf("backup healthy (%s)", cluster.Spec.Backup.RepositoryURI)
		}
		status.SetCondition(Condition{
			Type:               ConditionBackupHealthy,
			Status:             ConditionTrue,
			ObservedGeneration: cluster.Metadata.Generation,
			Reason:             "BackupHealthy",
			Message:            msg,
		}, now)
	} else {
		msg := bStatus.Message
		if msg == "" {
			msg = "backup verification reported unhealthy state"
		}
		status.SetCondition(Condition{
			Type:               ConditionBackupHealthy,
			Status:             ConditionFalse,
			ObservedGeneration: cluster.Metadata.Generation,
			Reason:             "BackupUnhealthy",
			Message:            msg,
		}, now)
	}
}

func (r *Reconciler) convergeResources(ctx context.Context, cluster *VibeDBCluster, shardReplicas int32, tlsState tlsInspection) error {
	if _, err := r.Client.ApplyConfigMap(ctx, buildClusterConfigMap(cluster)); err != nil {
		return fmt.Errorf("apply configmap: %w", err)
	}
	if _, err := r.Client.ApplyService(ctx, buildShardPeerService(cluster)); err != nil {
		return fmt.Errorf("apply shard peer service: %w", err)
	}
	if _, err := r.Client.ApplyService(ctx, buildGatewayService(cluster)); err != nil {
		return fmt.Errorf("apply gateway service: %w", err)
	}
	if _, err := r.Client.ApplyPodDisruptionBudget(ctx, buildShardPDB(cluster, shardReplicas)); err != nil {
		return fmt.Errorf("apply shard pdb: %w", err)
	}
	if _, err := r.Client.ApplyPodDisruptionBudget(ctx, buildGatewayPDB(cluster)); err != nil {
		return fmt.Errorf("apply gateway pdb: %w", err)
	}
	if _, err := r.Client.ApplyStatefulSet(ctx, buildShardStatefulSet(cluster, shardReplicas, tlsState)); err != nil {
		return fmt.Errorf("apply shard statefulset: %w", err)
	}
	if _, err := r.Client.ApplyDeployment(ctx, buildGatewayDeployment(cluster, tlsState)); err != nil {
		return fmt.Errorf("apply gateway deployment: %w", err)
	}
	if cluster.Spec.Backup.Enabled {
		if _, err := r.Client.ApplyCronJob(ctx, buildBackupCronJob(cluster)); err != nil {
			return fmt.Errorf("apply backup cronjob: %w", err)
		}
	} else {
		if err := r.Client.DeleteCronJob(ctx, cluster.Metadata.Namespace, backupCronJobName(cluster.Metadata.Name)); err != nil && !IsNotFound(err) {
			return fmt.Errorf("delete disabled backup cronjob: %w", err)
		}
	}
	return nil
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

// --- Resource builders ---

func shardStatefulSetName(clusterName string) string  { return clusterName + "-shards" }
func shardPeerServiceName(clusterName string) string  { return clusterName + "-shard-peer" }
func shardPDBName(clusterName string) string          { return clusterName + "-shards-pdb" }
func gatewayDeploymentName(clusterName string) string { return clusterName + "-gateways" }
func gatewayServiceName(clusterName string) string    { return clusterName + "-gateway" }
func gatewayPDBName(clusterName string) string        { return clusterName + "-gateways-pdb" }
func clusterConfigMapName(clusterName string) string  { return clusterName + "-config" }
func backupCronJobName(clusterName string) string     { return clusterName + "-backup" }

func ownerRef(cluster *VibeDBCluster) OwnerReference {
	return OwnerReference{
		APIVersion:         CRDAPIVersion,
		Kind:               CRDKind,
		Name:               cluster.Metadata.Name,
		UID:                cluster.Metadata.UID,
		Controller:         boolPtr(true),
		BlockOwnerDeletion: boolPtr(true),
	}
}

func clusterLabels(cluster *VibeDBCluster, component string) map[string]string {
	return map[string]string{
		LabelCluster:   cluster.Metadata.Name,
		LabelName:      "vibedb-" + component,
		LabelComponent: component,
		LabelPartOf:    "vibedb",
		LabelManagedBy: "vibedb-operator",
	}
}

func selectorLabels(cluster *VibeDBCluster, component string) map[string]string {
	return map[string]string{
		LabelCluster:   cluster.Metadata.Name,
		LabelComponent: component,
	}
}

func buildClusterConfigMap(cluster *VibeDBCluster) *ConfigMap {
	data := map[string]string{
		"cluster.name":       cluster.Metadata.Name,
		"shards.replicas":    strconv.FormatInt(int64(cluster.Spec.Shards.Replicas), 10),
		"shards.storageSize": cluster.Spec.Shards.StorageSize,
		"gateways.replicas":  strconv.FormatInt(int64(cluster.Spec.Gateways.Replicas), 10),
		"image":              cluster.Spec.Image,
	}
	if cluster.Spec.Shards.MemoryBudgetBytes > 0 {
		data["shards.memoryBudgetBytes"] = strconv.FormatInt(cluster.Spec.Shards.MemoryBudgetBytes, 10)
	}
	if cluster.Spec.TLS.SecretName != "" {
		data["tls.secretName"] = cluster.Spec.TLS.SecretName
	}
	if cluster.Spec.Backup.Enabled {
		data["backup.schedule"] = cluster.Spec.Backup.Schedule
		data["backup.repositoryURI"] = cluster.Spec.Backup.RepositoryURI
		data["backup.retentionDays"] = strconv.FormatInt(int64(cluster.Spec.Backup.RetentionDays), 10)
	}
	return &ConfigMap{
		TypeMeta: TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
		Metadata: ObjectMeta{
			Name:            clusterConfigMapName(cluster.Metadata.Name),
			Namespace:       cluster.Metadata.Namespace,
			Labels:          clusterLabels(cluster, "config"),
			OwnerReferences: []OwnerReference{ownerRef(cluster)},
		},
		Data: data,
	}
}

func buildShardPeerService(cluster *VibeDBCluster) *Service {
	return &Service{
		TypeMeta: TypeMeta{APIVersion: "v1", Kind: "Service"},
		Metadata: ObjectMeta{
			Name:            shardPeerServiceName(cluster.Metadata.Name),
			Namespace:       cluster.Metadata.Namespace,
			Labels:          clusterLabels(cluster, "shard"),
			OwnerReferences: []OwnerReference{ownerRef(cluster)},
		},
		Spec: ServiceSpec{
			ClusterIP:                "None",
			PublishNotReadyAddresses: true,
			Selector:                 selectorLabels(cluster, "shard"),
			Ports: []ServicePort{
				{Name: "peer", Port: 7411, TargetPort: *StrVal("peer"), Protocol: "TCP"},
				{Name: "native", Port: 7511, TargetPort: *StrVal("native"), Protocol: "TCP"},
				{Name: "snapshot", Port: 7611, TargetPort: *StrVal("snapshot"), Protocol: "TCP"},
				{Name: "control", Port: 7711, TargetPort: *StrVal("control"), Protocol: "TCP"},
			},
		},
	}
}

func buildGatewayService(cluster *VibeDBCluster) *Service {
	return &Service{
		TypeMeta: TypeMeta{APIVersion: "v1", Kind: "Service"},
		Metadata: ObjectMeta{
			Name:            gatewayServiceName(cluster.Metadata.Name),
			Namespace:       cluster.Metadata.Namespace,
			Labels:          clusterLabels(cluster, "gateway"),
			OwnerReferences: []OwnerReference{ownerRef(cluster)},
		},
		Spec: ServiceSpec{
			Type:     cluster.Spec.Gateways.ServiceType,
			Selector: selectorLabels(cluster, "gateway"),
			Ports: []ServicePort{
				{Name: "client", Port: 7400, TargetPort: *StrVal("client"), Protocol: "TCP"},
				{Name: "control", Port: 7401, TargetPort: *StrVal("control"), Protocol: "TCP"},
			},
		},
	}
}

func buildShardPDB(cluster *VibeDBCluster, replicas int32) *PodDisruptionBudget {
	return &PodDisruptionBudget{
		TypeMeta: TypeMeta{APIVersion: "policy/v1", Kind: "PodDisruptionBudget"},
		Metadata: ObjectMeta{
			Name:            shardPDBName(cluster.Metadata.Name),
			Namespace:       cluster.Metadata.Namespace,
			Labels:          clusterLabels(cluster, "shard"),
			OwnerReferences: []OwnerReference{ownerRef(cluster)},
		},
		Spec: PodDisruptionBudgetSpec{
			MinAvailable: IntVal(MinQuorum(replicas)),
			Selector:     &LabelSelector{MatchLabels: selectorLabels(cluster, "shard")},
		},
	}
}

func buildGatewayPDB(cluster *VibeDBCluster) *PodDisruptionBudget {
	minAvail := cluster.Spec.Gateways.Replicas - 1
	if minAvail < 1 {
		minAvail = 1
	}
	return &PodDisruptionBudget{
		TypeMeta: TypeMeta{APIVersion: "policy/v1", Kind: "PodDisruptionBudget"},
		Metadata: ObjectMeta{
			Name:            gatewayPDBName(cluster.Metadata.Name),
			Namespace:       cluster.Metadata.Namespace,
			Labels:          clusterLabels(cluster, "gateway"),
			OwnerReferences: []OwnerReference{ownerRef(cluster)},
		},
		Spec: PodDisruptionBudgetSpec{
			MinAvailable: IntVal(minAvail),
			Selector:     &LabelSelector{MatchLabels: selectorLabels(cluster, "gateway")},
		},
	}
}

func hardenedPodSecurityContext() *PodSecurityContext {
	return &PodSecurityContext{
		RunAsNonRoot:        boolPtr(true),
		RunAsUser:           int64Ptr(65532),
		RunAsGroup:          int64Ptr(65532),
		FSGroup:             int64Ptr(65532),
		FSGroupChangePolicy: "OnRootMismatch",
		SeccompProfile:      &SeccompProfile{Type: "RuntimeDefault"},
	}
}

func hardenedContainerSecurityContext() *SecurityContext {
	return &SecurityContext{
		AllowPrivilegeEscalation: boolPtr(false),
		Capabilities:             &Capabilities{Drop: []string{"ALL"}},
	}
}

func templateAnnotations(cluster *VibeDBCluster, tlsState tlsInspection) map[string]string {
	ann := map[string]string{
		AnnotationDesiredImage: cluster.Spec.Image,
	}
	if tlsState.valid && tlsState.hash != "" {
		ann[AnnotationTLSHash] = tlsState.hash
		if tlsState.resourceVersion != "" {
			ann[AnnotationTLSResourceVersion] = tlsState.resourceVersion
		}
	} else if !tlsState.valid && cluster.Status.TLSSecretHash != "" {
		// Preserve the last known valid TLS hash so workloads do not roll onto an expired cert.
		ann[AnnotationTLSHash] = cluster.Status.TLSSecretHash
	}
	return ann
}

func buildShardStatefulSet(cluster *VibeDBCluster, replicas int32, tlsState tlsInspection) *StatefulSet {
	sel := selectorLabels(cluster, "shard")
	labels := clusterLabels(cluster, "shard")

	env := []EnvVar{
		{Name: "VIBEDB_CLUSTER_NAME", Value: cluster.Metadata.Name},
	}
	if cluster.Spec.Shards.MemoryBudgetBytes > 0 {
		env = append(env, EnvVar{
			Name:  "VIBEDB_MEMORY_BUDGET_BYTES",
			Value: strconv.FormatInt(cluster.Spec.Shards.MemoryBudgetBytes, 10),
		})
	}

	mounts := []VolumeMount{
		{Name: "data", MountPath: "/var/lib/vibedb"},
		{Name: "config", MountPath: "/etc/vibedb", ReadOnly: true},
	}
	volumes := []Volume{
		{Name: "config", ConfigMap: &ConfigMapVolumeSource{Name: clusterConfigMapName(cluster.Metadata.Name)}},
	}
	if cluster.Spec.TLS.SecretName != "" {
		mounts = append(mounts, VolumeMount{Name: "tls", MountPath: "/run/secrets/vibedb", ReadOnly: true})
		volumes = append(volumes, Volume{Name: "tls", Secret: &SecretVolumeSource{SecretName: cluster.Spec.TLS.SecretName}})
	}

	pvcSpec := PersistentVolumeClaimSpec{
		AccessModes: []string{"ReadWriteOnce"},
		Resources: ResourceRequirements{
			Requests: map[string]string{"storage": cluster.Spec.Shards.StorageSize},
		},
	}
	if cluster.Spec.Shards.StorageClassName != "" {
		pvcSpec.StorageClassName = strPtr(cluster.Spec.Shards.StorageClassName)
	}

	resources := cluster.Spec.Shards.Resources.DeepCopy()
	if len(resources.Requests) == 0 {
		resources.Requests = map[string]string{"cpu": "500m", "memory": "1Gi"}
	}

	return &StatefulSet{
		TypeMeta: TypeMeta{APIVersion: "apps/v1", Kind: "StatefulSet"},
		Metadata: ObjectMeta{
			Name:            shardStatefulSetName(cluster.Metadata.Name),
			Namespace:       cluster.Metadata.Namespace,
			Labels:          labels,
			OwnerReferences: []OwnerReference{ownerRef(cluster)},
		},
		Spec: StatefulSetSpec{
			ServiceName:          shardPeerServiceName(cluster.Metadata.Name),
			Replicas:             int32Ptr(replicas),
			MinReadySeconds:      5,
			RevisionHistoryLimit: int32Ptr(2),
			PodManagementPolicy:  "Parallel",
			// OnDelete guarantees the reconciling controller owns every pod eviction
			// and enforces Raft quorum + leader transfer before deletion.
			UpdateStrategy: StatefulSetUpdateStrategy{Type: "OnDelete"},
			PersistentVolumeClaimRetentionPolicy: &StatefulSetPVCRetentionPolicy{
				WhenDeleted: "Retain",
				WhenScaled:  "Retain",
			},
			Selector: &LabelSelector{MatchLabels: sel},
			Template: PodTemplateSpec{
				Metadata: ObjectMeta{
					Labels:      labels,
					Annotations: templateAnnotations(cluster, tlsState),
				},
				Spec: PodSpec{
					AutomountServiceAccountToken:  boolPtr(false),
					EnableServiceLinks:            boolPtr(false),
					TerminationGracePeriodSeconds: int64Ptr(120),
					SecurityContext:               hardenedPodSecurityContext(),
					TopologySpreadConstraints: []TopologySpreadConstraint{
						{
							MaxSkew:           1,
							TopologyKey:       "kubernetes.io/hostname",
							WhenUnsatisfiable: "DoNotSchedule",
							LabelSelector:     &LabelSelector{MatchLabels: sel},
						},
					},
					Affinity: &Affinity{
						PodAntiAffinity: &PodAntiAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: []PodAffinityTerm{
								{
									TopologyKey:   "kubernetes.io/hostname",
									LabelSelector: &LabelSelector{MatchLabels: sel},
								},
							},
						},
					},
					Containers: []Container{
						{
							Name:            "shard",
							Image:           cluster.Spec.Image,
							Command:         []string{"vibedb-shard"},
							Args:            []string{"serve-rf3", "-manifest", "/var/lib/vibedb/member/serve-rf3.vibejson"},
							Env:             env,
							SecurityContext: hardenedContainerSecurityContext(),
							Ports: []ContainerPort{
								{Name: "peer", ContainerPort: 7411, Protocol: "TCP"},
								{Name: "native", ContainerPort: 7511, Protocol: "TCP"},
								{Name: "snapshot", ContainerPort: 7611, Protocol: "TCP"},
								{Name: "control", ContainerPort: 7711, Protocol: "TCP"},
							},
							StartupProbe:   &Probe{TCPSocket: &TCPSocketAction{Port: *StrVal("native")}, PeriodSeconds: 2, FailureThreshold: 60},
							ReadinessProbe: &Probe{TCPSocket: &TCPSocketAction{Port: *StrVal("native")}, PeriodSeconds: 2, FailureThreshold: 2},
							LivenessProbe:  &Probe{TCPSocket: &TCPSocketAction{Port: *StrVal("native")}, PeriodSeconds: 10, FailureThreshold: 6},
							Resources:      resources,
							VolumeMounts:   mounts,
						},
					},
					Volumes: volumes,
				},
			},
			VolumeClaimTemplates: []PersistentVolumeClaimTemplate{
				{
					Metadata: ObjectMeta{Name: "data"},
					Spec:     pvcSpec,
				},
			},
		},
	}
}

func buildGatewayDeployment(cluster *VibeDBCluster, tlsState tlsInspection) *Deployment {
	sel := selectorLabels(cluster, "gateway")
	labels := clusterLabels(cluster, "gateway")

	mounts := []VolumeMount{
		{Name: "config", MountPath: "/etc/vibedb", ReadOnly: true},
	}
	volumes := []Volume{
		{Name: "config", ConfigMap: &ConfigMapVolumeSource{Name: clusterConfigMapName(cluster.Metadata.Name)}},
	}
	if cluster.Spec.TLS.SecretName != "" {
		mounts = append(mounts, VolumeMount{Name: "tls", MountPath: "/run/secrets/vibedb", ReadOnly: true})
		volumes = append(volumes, Volume{Name: "tls", Secret: &SecretVolumeSource{SecretName: cluster.Spec.TLS.SecretName}})
	}

	resources := cluster.Spec.Gateways.Resources.DeepCopy()
	if len(resources.Requests) == 0 {
		resources.Requests = map[string]string{"cpu": "250m", "memory": "512Mi"}
	}

	return &Deployment{
		TypeMeta: TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"},
		Metadata: ObjectMeta{
			Name:            gatewayDeploymentName(cluster.Metadata.Name),
			Namespace:       cluster.Metadata.Namespace,
			Labels:          labels,
			OwnerReferences: []OwnerReference{ownerRef(cluster)},
		},
		Spec: DeploymentSpec{
			Replicas: int32Ptr(cluster.Spec.Gateways.Replicas),
			Selector: &LabelSelector{MatchLabels: sel},
			Strategy: DeploymentStrategy{
				Type: "RollingUpdate",
				RollingUpdate: &RollingUpdateDeployment{
					MaxUnavailable: IntVal(1),
					MaxSurge:       IntVal(1),
				},
			},
			Template: PodTemplateSpec{
				Metadata: ObjectMeta{
					Labels:      labels,
					Annotations: templateAnnotations(cluster, tlsState),
				},
				Spec: PodSpec{
					AutomountServiceAccountToken:  boolPtr(false),
					EnableServiceLinks:            boolPtr(false),
					TerminationGracePeriodSeconds: int64Ptr(60),
					SecurityContext:               hardenedPodSecurityContext(),
					Containers: []Container{
						{
							Name:            "gateway",
							Image:           cluster.Spec.Image,
							Command:         []string{"vibedb-gateway"},
							Args:            []string{"serve", "-listen=0.0.0.0:7400"},
							SecurityContext: hardenedContainerSecurityContext(),
							Ports: []ContainerPort{
								{Name: "client", ContainerPort: 7400, Protocol: "TCP"},
								{Name: "control", ContainerPort: 7401, Protocol: "TCP"},
							},
							StartupProbe:   &Probe{TCPSocket: &TCPSocketAction{Port: *StrVal("client")}, PeriodSeconds: 2, FailureThreshold: 30},
							ReadinessProbe: &Probe{TCPSocket: &TCPSocketAction{Port: *StrVal("client")}, PeriodSeconds: 2, FailureThreshold: 2},
							LivenessProbe:  &Probe{TCPSocket: &TCPSocketAction{Port: *StrVal("client")}, PeriodSeconds: 10, FailureThreshold: 6},
							Resources:      resources,
							VolumeMounts:   mounts,
						},
					},
					Volumes: volumes,
				},
			},
		},
	}
}

func buildBackupCronJob(cluster *VibeDBCluster) *CronJob {
	labels := clusterLabels(cluster, "backup")
	return &CronJob{
		TypeMeta: TypeMeta{APIVersion: "batch/v1", Kind: "CronJob"},
		Metadata: ObjectMeta{
			Name:            backupCronJobName(cluster.Metadata.Name),
			Namespace:       cluster.Metadata.Namespace,
			Labels:          labels,
			OwnerReferences: []OwnerReference{ownerRef(cluster)},
		},
		Spec: CronJobSpec{
			Schedule:                   cluster.Spec.Backup.Schedule,
			ConcurrencyPolicy:          "Forbid",
			SuccessfulJobsHistoryLimit: int32Ptr(3),
			FailedJobsHistoryLimit:     int32Ptr(3),
			JobTemplate: JobTemplateSpec{
				Metadata: ObjectMeta{Labels: labels},
				Spec: JobSpec{
					BackoffLimit: int32Ptr(2),
					Template: PodTemplateSpec{
						Metadata: ObjectMeta{Labels: labels},
						Spec: PodSpec{
							RestartPolicy:   "OnFailure",
							SecurityContext: hardenedPodSecurityContext(),
							Containers: []Container{
								{
									Name:    "backup",
									Image:   cluster.Spec.Image,
									Command: []string{"vibedb"},
									Args: []string{
										"backup",
										"--cluster=" + cluster.Metadata.Name,
										"--repository-uri=" + cluster.Spec.Backup.RepositoryURI,
										"--retention-days=" + strconv.FormatInt(int64(cluster.Spec.Backup.RetentionDays), 10),
									},
									SecurityContext: hardenedContainerSecurityContext(),
								},
							},
						},
					},
				},
			},
		},
	}
}

// --- Pod & helper utilities ---

func hasFinalizer(cluster *VibeDBCluster, name string) bool {
	return slices.Contains(cluster.Metadata.Finalizers, name)
}

func removeFinalizer(finalizers []string, name string) []string {
	out := make([]string, 0, len(finalizers))
	for _, f := range finalizers {
		if f != name {
			out = append(out, f)
		}
	}
	return out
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

func shardPodImage(pod Pod) string {
	for _, c := range pod.Spec.Containers {
		if c.Name == "shard" {
			return c.Image
		}
	}
	if len(pod.Spec.Containers) > 0 {
		return pod.Spec.Containers[0].Image
	}
	return ""
}

func findOutdatedShardPods(pods []Pod, desiredImage, desiredTLSHash string) []Pod {
	var outdated []Pod
	for _, pod := range pods {
		if shardPodImage(pod) != desiredImage {
			outdated = append(outdated, pod)
			continue
		}
		if desiredTLSHash != "" && pod.Metadata.Annotations[AnnotationTLSHash] != desiredTLSHash {
			outdated = append(outdated, pod)
		}
	}
	return outdated
}

func gatewayPodImage(pod Pod) string {
	for _, c := range pod.Spec.Containers {
		if c.Name == "gateway" {
			return c.Image
		}
	}
	if len(pod.Spec.Containers) > 0 {
		return pod.Spec.Containers[0].Image
	}
	return ""
}

func findOutdatedGatewayPods(pods []Pod, desiredImage, desiredTLSHash string) []Pod {
	var outdated []Pod
	for _, pod := range pods {
		if gatewayPodImage(pod) != desiredImage {
			outdated = append(outdated, pod)
			continue
		}
		if desiredTLSHash != "" && pod.Metadata.Annotations[AnnotationTLSHash] != desiredTLSHash {
			outdated = append(outdated, pod)
		}
	}
	return outdated
}

func isLeaderPod(podName string, quorum ClusterQuorumStatus, memberByPod *shardMemberIndex) bool {
	if quorum.LeaderPod != "" && quorum.LeaderPod == podName {
		return true
	}
	return memberByPod.isLeader(podName)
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

func appendPodsSortedByOrdinal(dst, pods []Pod, descending bool) []Pod {
	start := len(dst)
	dst = append(dst, pods...)
	sort.Slice(dst[start:], func(i, j int) bool {
		a, b := dst[start+i].Metadata.Name, dst[start+j].Metadata.Name
		oi, oj := extractOrdinal(a), extractOrdinal(b)
		if oi != oj {
			if descending {
				return oi > oj
			}
			return oi < oj
		}
		if descending {
			return a > b
		}
		return a < b
	})
	return dst
}

func sortPodsByOrdinal(pods []Pod, descending bool) []Pod {
	return appendPodsSortedByOrdinal(make([]Pod, 0, len(pods)), pods, descending)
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
