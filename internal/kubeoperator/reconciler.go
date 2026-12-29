package kubeoperator

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/internal/clusterversion"
)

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
	if !cluster.hasFinalizer(FinalizerName) {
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
		return r.failWithStatus(ctx, cluster, &status, "InvalidSpec", valErr)
	}

	// 3. Paused guard.
	if desired.Spec.Paused {
		resultLabel = "paused"
		if status.Phase == "" {
			status.Phase = PhasePending
		}
		status.setCond(ConditionReady, ConditionUnknown, cluster.Metadata.Generation,
			"ReconciliationPaused", "reconciliation paused because spec.paused=true", r.now())
		return ReconcileResult{}, r.updateStatus(ctx, cluster, status)
	}

	// 4. Inspect TLS secret for validity, expiry, and rotation hash.
	tlsState, err := r.inspectTLS(ctx, desired)
	if err != nil {
		return ReconcileResult{}, err
	}
	if tlsState.valid {
		status.TLSSecretHash = tlsState.hash
	}
	status.setCond(ConditionTLSCertsValid, tlsState.condStatus, cluster.Metadata.Generation,
		tlsState.reason, tlsState.message, r.now())

	// 5. One-shot Restore reconciliation.
	if desired.Spec.Restore != nil {
		opKey := desired.Spec.Restore.RestoreOperationKey()
		if status.LastRestoreOperation != opKey && cluster.Metadata.Annotations[AnnotationRestoredOperation] != opKey {
			status.Phase = PhaseRestoring
			status.setCond(ConditionReady, ConditionFalse, cluster.Metadata.Generation,
				"Restoring", fmt.Sprintf("executing restore operation %s", opKey), r.now())
			if err := r.updateStatus(ctx, cluster, status); err != nil {
				return ReconcileResult{}, err
			}
			if restoreErr := r.executeRestore(ctx, desired); restoreErr != nil {
				return r.failWithStatus(ctx, cluster, &status, "RestoreFailed", restoreErr)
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
		status.setCond(ConditionQuorumHealthy, ConditionFalse, cluster.Metadata.Generation,
			"UnsafeScaleBelowQuorum", ErrUnsafeScaleBelowQuorum.Error(), r.now())
		return r.failWithStatus(ctx, cluster, &status, "UnsafeScaleBelowQuorum", ErrUnsafeScaleBelowQuorum)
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
					res, _, err := r.failUpgrade(ctx, cluster, &status, "VersionDowngradeRejected", fenceErr, r.now())
					return res, err
				}
				if !clusterversion.IsAdjacentUpgradeStep(upState.ActiveVersion, targetVer) {
					skipErr := fmt.Errorf("%w: desired image %q (%s) skips beyond N+1 from active %s",
						clusterversion.ErrVersionSkip, desired.Spec.Image, targetVer, upState.ActiveVersion)
					res, _, err := r.failUpgrade(ctx, cluster, &status, "VersionSkipRejected", skipErr, r.now())
					return res, err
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
		switch {
		case quorumErr != nil:
			quorumHealthy = false
			status.setCond(ConditionQuorumHealthy, ConditionFalse, cluster.Metadata.Generation,
				"QuorumCheckFailed", quorumErr.Error(), r.now())
		case !quorum.QuorumHealthy:
			quorumHealthy = false
			msg := quorum.Reason
			if msg == "" {
				msg = fmt.Sprintf("healthy voters %d/%d below quorum", quorum.HealthyVoters, quorum.TotalVoters)
			}
			status.setCond(ConditionQuorumHealthy, ConditionFalse, cluster.Metadata.Generation,
				"QuorumUnhealthy", msg, r.now())
		default:
			status.setCond(ConditionQuorumHealthy, ConditionTrue, cluster.Metadata.Generation,
				"QuorumHealthy", fmt.Sprintf("leader=%s healthy=%d/%d", quorum.LeaderPod, quorum.HealthyVoters, quorum.TotalVoters), r.now())
		}
	} else {
		quorumHealthy = len(shardPods) >= int(MinQuorum(desiredShards)) && readyShards >= MinQuorum(desiredShards)
		qCondStatus, qReason := ConditionFalse, "WaitingForPods"
		if quorumHealthy {
			qCondStatus, qReason = ConditionTrue, "PodsReady"
		}
		status.setCond(ConditionQuorumHealthy, qCondStatus, cluster.Metadata.Generation,
			qReason, fmt.Sprintf("%d/%d shard pods ready", readyShards, desiredShards), r.now())
	}

	memberByPod := acquireMemberIndex(quorum.Members)
	defer memberIndexPool.Put(memberByPod)

	// 11. Scale-out: wait for new pods to become ready and join them into the Raft cluster.
	if r.Admin != nil && quorumErr == nil && quorum.QuorumHealthy && len(quorum.Members) > 0 {
		var names [8]string
		joins := memberByPod.appendJoinCandidates(names[:0], shardPods)
		for _, name := range joins {
			if joinErr := r.Admin.JoinNode(ctx, desired, name); joinErr != nil {
				return r.failWithStatus(ctx, cluster, &status, "JoinNodeFailed", joinErr)
			}
		}
		if len(joins) != 0 {
			return r.requeueWithStatus(ctx, cluster, &status, PhaseScaling,
				"ScalingOut", "joined newly created shard pod(s) into Raft cluster")
		}
	}
	if scalingOut && readyShards < desiredShards {
		return r.requeueWithStatus(ctx, cluster, &status, PhaseScaling,
			"ScalingOut", fmt.Sprintf("waiting for scaled shard pods (%d/%d ready)", readyShards, desiredShards))
	}

	// 12. Scale-in: drain & remove highest-ordinal node BEFORE shrinking StatefulSet replicas.
	if scalingIn {
		if desired.VerifyQuorumBeforeRoll() && !quorumHealthy {
			return r.requeueWithStatus(ctx, cluster, &status, PhaseDegraded,
				"ScaleInPausedQuorumUnhealthy", "refusing to drain and shrink shards while Raft quorum is unhealthy")
		}
		if readyShards < currentSTSReplicas {
			return r.requeueWithStatus(ctx, cluster, &status, PhaseScaling,
				"ScalingInWaitingForPods", fmt.Sprintf("waiting for all %d current shard pods to be ready before draining", currentSTSReplicas))
		}
		victimPod := fmt.Sprintf("%s-%d", shardSTSName, currentSTSReplicas-1)
		if r.Admin != nil {
			if drainErr := r.Admin.DrainAndRemoveNode(ctx, desired, victimPod, desired.DrainTimeout()); drainErr != nil {
				return r.failWithStatus(ctx, cluster, &status, "DrainAndRemoveFailed", drainErr)
			}
		}
		nextReplicas := currentSTSReplicas - 1
		if _, err := r.Client.ApplyStatefulSet(ctx, desired.buildShardStatefulSet(nextReplicas, tlsState)); err != nil {
			return ReconcileResult{}, err
		}
		if _, err := r.Client.ApplyPodDisruptionBudget(ctx, desired.buildShardPDB(nextReplicas)); err != nil {
			return ReconcileResult{}, err
		}
		return r.requeueWithStatus(ctx, cluster, &status, PhaseScaling,
			"ScalingIn", fmt.Sprintf("drained %s and shrunk shard StatefulSet to %d", victimPod, nextReplicas))
	}

	// 13. Quorum-safe Raft-aware rolling upgrade (image change or valid TLS secret rotation).
	// Never roll pods onto an invalid/expired TLS secret.
	effectiveTLSHashForRoll := ""
	if tlsState.valid {
		effectiveTLSHashForRoll = tlsState.hash
	}
	plan := memberByPod.planRollout(shardPods, gatewayPods, desired.Spec.Image, effectiveTLSHashForRoll, quorum.LeaderPod)
	upgradeNeedsFinalize := r.UpgradeControl != nil && hasUpgradeState &&
		(observedUpgradeState.Phase.Active() || (hasTargetVer && targetVer.Compare(observedUpgradeState.ActiveVersion) > 0))
	upgradeInProgress := plan.shards > 0 || r.hasRolloutWait(key) ||
		cluster.Status.Phase == PhaseUpgrading ||
		(cluster.Status.CurrentImage != "" && cluster.Status.CurrentImage != desired.Spec.Image) ||
		upgradeNeedsFinalize ||
		(r.UpgradeControl != nil && plan.gateways > 0)
	if upgradeInProgress {
		res, done, err := r.reconcileRollingUpgrade(ctx, key, cluster, desired, &status, shardPods, plan, quorumHealthy, memberByPod)
		if !done || err != nil {
			return res, err
		}
	}
	r.resetRolloutWait(key)
	status.setCond(ConditionUpgrading, ConditionFalse, cluster.Metadata.Generation,
		"UpToDate", "all shard pods match desired image and TLS revision", r.now())

	// 14. Steady-state status convergence.
	allShardsReady := readyShards == desiredShards
	allGatewaysReady := readyGateways == desired.Spec.Gateways.Replicas

	switch {
	case !allShardsReady || !allGatewaysReady:
		phase := PhaseBootstrapping
		if !quorumHealthy && cluster.Status.Phase != "" && cluster.Status.Phase != PhasePending && cluster.Status.Phase != PhaseBootstrapping {
			phase = PhaseDegraded
		}
		return r.requeueWithStatus(ctx, cluster, &status, phase,
			"WaitingForPods", fmt.Sprintf("shards=%d/%d gateways=%d/%d ready", readyShards, desiredShards, readyGateways, desired.Spec.Gateways.Replicas))

	case desired.VerifyQuorumBeforeRoll() && !quorumHealthy:
		return r.requeueWithStatus(ctx, cluster, &status, PhaseDegraded,
			"QuorumUnhealthy", "Raft quorum is unhealthy")

	case !tlsState.valid:
		return r.requeueWithStatus(ctx, cluster, &status, PhaseDegraded, tlsState.reason, tlsState.message)

	default:
		status.Phase = PhaseRunning
		status.CurrentImage = desired.Spec.Image
		if r.UpgradeControl != nil {
			if upState, stErr := r.UpgradeControl.Status(ctx, desired); stErr == nil && upState.ActiveVersion.Valid() {
				status.ActiveVersion = upState.ActiveVersion.String()
			} else if status.ActiveVersion == "" {
				status.ActiveVersion = quorum.ActiveVersion
			}
		} else if quorum.ActiveVersion != "" {
			status.ActiveVersion = quorum.ActiveVersion
		} else {
			status.ActiveVersion = extractImageTag(desired.Spec.Image)
		}
		status.setCond(ConditionReady, ConditionTrue, cluster.Metadata.Generation,
			"ClusterReady", fmt.Sprintf("all %d shards and %d gateways are healthy", desiredShards, desired.Spec.Gateways.Replicas), r.now())
		return ReconcileResult{}, r.updateStatus(ctx, cluster, status)
	}
}

func (r *Reconciler) reconcileDelete(ctx context.Context, cluster *VibeDBCluster) error {
	if !cluster.hasFinalizer(FinalizerName) {
		return nil
	}
	// Best-effort cleanup of backup CronJob before releasing finalizer.
	if err := r.Client.DeleteCronJob(ctx, cluster.Metadata.Namespace, backupCronJobName(cluster.Metadata.Name)); err != nil && !IsNotFound(err) {
		return err
	}
	updated := cluster.DeepCopy()
	updated.Metadata.Finalizers = slices.DeleteFunc(updated.Metadata.Finalizers, func(f string) bool { return f == FinalizerName })
	_, err := r.Client.UpdateCluster(ctx, updated)
	return err
}

func (r *Reconciler) failWithStatus(ctx context.Context, cluster *VibeDBCluster, status *VibeDBClusterStatus, reason string, err error) (ReconcileResult, error) {
	status.Phase = PhaseDegraded
	status.setCond(ConditionReady, ConditionFalse, cluster.Metadata.Generation, reason, err.Error(), r.now())
	_ = r.updateStatus(ctx, cluster, *status)
	return ReconcileResult{}, err
}

func (r *Reconciler) requeueWithStatus(ctx context.Context, cluster *VibeDBCluster, status *VibeDBClusterStatus, phase ClusterPhase, reason, msg string) (ReconcileResult, error) {
	status.Phase = phase
	status.setCond(ConditionReady, ConditionFalse, cluster.Metadata.Generation, reason, msg, r.now())
	if err := r.updateStatus(ctx, cluster, *status); err != nil {
		return ReconcileResult{}, err
	}
	return ReconcileResult{Requeue: true, RequeueAfter: r.requeueDelay()}, nil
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

// --- Pod & helper utilities ---

func (cluster *VibeDBCluster) hasFinalizer(name string) bool {
	return slices.Contains(cluster.Metadata.Finalizers, name)
}
