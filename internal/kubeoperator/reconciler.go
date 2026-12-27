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
	memberIndexPool  sync.Pool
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
					setUpgradeConditions(&status, cluster.Metadata.Generation, ConditionFalse, "VersionDowngradeRejected", fenceErr.Error(), "VersionDowngradeRejected", fenceErr.Error(), r.now())
					_ = r.updateStatus(ctx, cluster, status)
					return ReconcileResult{}, fenceErr
				}
				if !clusterversion.IsAdjacentUpgradeStep(upState.ActiveVersion, targetVer) {
					skipErr := fmt.Errorf("%w: desired image %q (%s) skips beyond N+1 from active %s",
						clusterversion.ErrVersionSkip, desired.Spec.Image, targetVer, upState.ActiveVersion)
					status.Phase = PhaseDegraded
					setUpgradeConditions(&status, cluster.Metadata.Generation, ConditionFalse, "VersionSkipRejected", skipErr.Error(), "VersionSkipRejected", skipErr.Error(), r.now())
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
		var names [8]string
		joins := appendJoinCandidates(names[:0], shardPods, memberByPod)
		for _, name := range joins {
			if joinErr := r.Admin.JoinNode(ctx, desired, name); joinErr != nil {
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
		}
		if len(joins) != 0 {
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
	plan := planRollout(shardPods, gatewayPods, desired.Spec.Image, effectiveTLSHashForRoll, quorum.LeaderPod, memberByPod)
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
		status.Phase = PhaseBootstrapping
		if !quorumHealthy && cluster.Status.Phase != "" && cluster.Status.Phase != PhasePending && cluster.Status.Phase != PhaseBootstrapping {
			status.Phase = PhaseDegraded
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
