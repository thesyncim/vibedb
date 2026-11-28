package k8soperator

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/thesyncim/vibedb/internal/clusterversion"
)

// DefaultRequeueDelay is the default requeue interval when waiting for pods or
// multi-step state machine transitions.
const DefaultRequeueDelay = 5 * time.Second

// ReconcileAction describes the single deterministic step taken during a
// Reconcile invocation.
type ReconcileAction string

const (
	ActionNone              ReconcileAction = "None"
	ActionEnsureResources   ReconcileAction = "EnsureResources"
	ActionWaitPodsReady     ReconcileAction = "WaitPodsReady"
	ActionScaleUp           ReconcileAction = "ScaleUp"
	ActionScaleDown         ReconcileAction = "ScaleDown"
	ActionUpgradePod        ReconcileAction = "UpgradePod"
	ActionTriggerBackup     ReconcileAction = "TriggerBackup"
	ActionHaltDegraded      ReconcileAction = "HaltDegraded"
	ActionRejectInvalidSpec ReconcileAction = "RejectInvalidSpec"
)

// PodState represents the Kubernetes-observed state of one StatefulSet pod.
type PodState struct {
	Name     string
	Ordinal  int32
	Image    string
	Ready    bool
	Deleting bool
}

// QuorumHealth summarizes the Raft quorum state reported by VibeDB nodes.
type QuorumHealth struct {
	Healthy       bool
	LeaderPod     string
	HealthyVoters int32
	TotalVoters   int32
	Reason        string
}

// ClusterClient abstracts Kubernetes API operations for Services,
// PodDisruptionBudgets, StatefulSets, and Pods.
type ClusterClient interface {
	GetService(ctx context.Context, namespace, name string) (*K8sService, bool, error)
	ApplyService(ctx context.Context, svc *K8sService) error
	GetPodDisruptionBudget(ctx context.Context, namespace, name string) (*K8sPodDisruptionBudget, bool, error)
	ApplyPodDisruptionBudget(ctx context.Context, pdb *K8sPodDisruptionBudget) error
	GetStatefulSet(ctx context.Context, namespace, name string) (*K8sStatefulSet, bool, error)
	ApplyStatefulSet(ctx context.Context, sts *K8sStatefulSet) error
	ListPods(ctx context.Context, namespace, clusterName string) ([]PodState, error)
	UpdatePodImage(ctx context.Context, namespace, podName, image string) error
}

// NodeAdmin abstracts VibeDB node-level administrative operations:
// /readyz probes, clusterversion negotiation, Raft quorum health checks,
// graceful frontend/replica drain, and backup triggering.
type NodeAdmin interface {
	CheckReady(ctx context.Context, namespace, podName string) (bool, error)
	GetNodeVersion(ctx context.Context, namespace, podName string) (clusterversion.NodeVersion, error)
	CheckQuorumHealth(ctx context.Context, namespace, clusterName string) (QuorumHealth, error)
	DrainNode(ctx context.Context, namespace, podName string) error
	TriggerBackup(ctx context.Context, namespace, clusterName string, schedule BackupScheduleSpec) error
}

// ReconcileResult is the deterministic output of one Reconcile pass.
// Reconcile does not mutate the input VibeDBCluster; callers should persist
// Result.Status to the status subresource.
type ReconcileResult struct {
	Status       VibeDBClusterStatus
	Requeue      bool
	RequeueAfter time.Duration
	Action       ReconcileAction
	TargetPod    string
	Mutations    int
}

// Reconciler is a stateless, level-triggered, one-step-per-reconcile
// Kubernetes operator controller for VibeDBCluster resources.
type Reconciler struct {
	Client       ClusterClient
	Admin        NodeAdmin
	Now          func() time.Time
	RequeueDelay time.Duration
}

// NewReconciler constructs a Reconciler with default clock and requeue delay.
func NewReconciler(client ClusterClient, admin NodeAdmin) *Reconciler {
	return &Reconciler{
		Client:       client,
		Admin:        admin,
		Now:          time.Now,
		RequeueDelay: DefaultRequeueDelay,
	}
}

func (r *Reconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func (r *Reconciler) requeueDelay() time.Duration {
	if r.RequeueDelay > 0 {
		return r.RequeueDelay
	}
	return DefaultRequeueDelay
}

// Reconcile drives the cluster one deterministic, quorum-safe step closer to
// its desired VibeDBClusterSpec. It is safe to crash and restart at any point.
func (r *Reconciler) Reconcile(ctx context.Context, cluster *VibeDBCluster) (ReconcileResult, error) {
	if r == nil || r.Client == nil || r.Admin == nil {
		return ReconcileResult{}, errors.New("k8soperator: reconciler requires non-nil Client and Admin")
	}
	if cluster == nil {
		return ReconcileResult{}, fmt.Errorf("%w: nil cluster", ErrInvalidSpec)
	}
	if err := ctx.Err(); err != nil {
		return ReconcileResult{}, err
	}

	now := r.now()
	spec := cluster.Spec.WithDefaults()
	if spec.Name == "" {
		spec.Name = cluster.Metadata.Name
	}
	if cluster.Metadata.Namespace != "" && cluster.Spec.Namespace == "" {
		spec.Namespace = cluster.Metadata.Namespace
	}

	status := VibeDBClusterStatus{
		Phase:              cluster.Status.Phase,
		ObservedGeneration: cluster.Metadata.Generation,
		CurrentVersion:     cluster.Status.CurrentVersion,
		LastBackupTime:     cluster.Status.LastBackupTime,
	}

	// Step 0: Validate spec invariants (including RF3 >= 3 replicas and quorum budget).
	if err := spec.Validate(); err != nil {
		reason := "InvalidSpec"
		if errors.Is(err, ErrMinReplicasViolation) {
			reason = "MinReplicasViolation"
		} else if errors.Is(err, ErrQuorumBudgetViolation) {
			reason = "QuorumBudgetViolation"
		}
		status.Phase = PhaseDegraded
		status.Conditions = []Condition{
			{Type: ConditionReady, Status: ConditionFalse, Reason: reason, Message: err.Error(), LastTransitionTime: now},
			{Type: ConditionDegraded, Status: ConditionTrue, Reason: reason, Message: err.Error(), LastTransitionTime: now},
		}
		return ReconcileResult{
			Status: status,
			Action: ActionRejectInvalidSpec,
		}, err
	}

	ns := spec.Namespace
	mutations := 0

	// Step 1: Ensure Headless Service, Client Service, PDB, and StatefulSet exist.
	headlessName := HeadlessServiceName(spec.Name)
	headlessSvc, exists, err := r.Client.GetService(ctx, ns, headlessName)
	if err != nil {
		return ReconcileResult{Status: status}, err
	}
	if !exists || !headlessServiceMatches(headlessSvc, &spec) {
		desired := BuildHeadlessService(spec)
		if err := r.Client.ApplyService(ctx, &desired); err != nil {
			return ReconcileResult{Status: status, Mutations: mutations}, err
		}
		mutations++
	}

	clientName := ClientServiceName(spec.Name)
	clientSvc, exists, err := r.Client.GetService(ctx, ns, clientName)
	if err != nil {
		return ReconcileResult{Status: status, Mutations: mutations}, err
	}
	if !exists || !clientServiceMatches(clientSvc, &spec) {
		desired := BuildClientService(spec)
		if err := r.Client.ApplyService(ctx, &desired); err != nil {
			return ReconcileResult{Status: status, Mutations: mutations}, err
		}
		mutations++
	}

	stsName := StatefulSetName(spec.Name)
	sts, stsExists, err := r.Client.GetStatefulSet(ctx, ns, stsName)
	if err != nil {
		return ReconcileResult{Status: status, Mutations: mutations}, err
	}

	effectiveReplicas := spec.Replicas
	if stsExists {
		// Always size the PDB for the currently running StatefulSet replica count
		// so voluntary disruptions never violate the active Raft quorum during
		// scale-up or scale-down transitions.
		effectiveReplicas = sts.Spec.Replicas
	}

	pdbName := PDBName(spec.Name)
	pdb, pdbExists, err := r.Client.GetPodDisruptionBudget(ctx, ns, pdbName)
	if err != nil {
		return ReconcileResult{Status: status, Mutations: mutations}, err
	}
	desiredMinAvail := QuorumMinAvailable(effectiveReplicas, spec.MaxUnavailable)
	if !pdbExists || !pdbMatches(pdb, &spec, desiredMinAvail) {
		desiredPDB := BuildPodDisruptionBudget(spec, effectiveReplicas)
		if err := r.Client.ApplyPodDisruptionBudget(ctx, &desiredPDB); err != nil {
			return ReconcileResult{Status: status, Mutations: mutations}, err
		}
		mutations++
	}

	if !stsExists {
		desiredSTS := BuildStatefulSet(spec)
		if err := r.Client.ApplyStatefulSet(ctx, &desiredSTS); err != nil {
			return ReconcileResult{Status: status, Mutations: mutations}, err
		}
		mutations++
		status.Phase = PhaseProvisioning
		status.Conditions = []Condition{
			{Type: ConditionReady, Status: ConditionFalse, Reason: "Provisioning", Message: "created cluster resources", LastTransitionTime: now},
			{Type: ConditionDegraded, Status: ConditionFalse, Reason: "Provisioning", LastTransitionTime: now},
		}
		return ReconcileResult{
			Status:       status,
			Requeue:      true,
			RequeueAfter: r.requeueDelay(),
			Action:       ActionEnsureResources,
			Mutations:    mutations,
		}, nil
	}

	// Reconcile non-replica, non-image structural StatefulSet drift (ports, resources, storage, TLS)
	// as its own deterministic step so a single reconcile never double-applies the StatefulSet.
	if !statefulSetStructuralMatches(sts, &spec) {
		updated := BuildStatefulSet(spec)
		updated.Spec.Replicas = sts.Spec.Replicas
		if len(updated.Spec.Template.Spec.Containers) > 0 && statefulSetImage(sts) != "" {
			updated.Spec.Template.Spec.Containers[0].Image = statefulSetImage(sts)
		}
		if err := r.Client.ApplyStatefulSet(ctx, &updated); err != nil {
			return ReconcileResult{Status: status, Mutations: mutations}, err
		}
		mutations++
		if status.Phase == "" || status.Phase == PhasePending {
			status.Phase = PhaseProvisioning
		}
		status.Conditions = []Condition{
			{Type: ConditionReady, Status: ConditionFalse, Reason: "ReconcilingResources", Message: "updated StatefulSet structural configuration", LastTransitionTime: now},
			{Type: ConditionDegraded, Status: ConditionFalse, Reason: "ReconcilingResources", LastTransitionTime: now},
		}
		return ReconcileResult{
			Status:       status,
			Requeue:      true,
			RequeueAfter: r.requeueDelay(),
			Action:       ActionEnsureResources,
			Mutations:    mutations,
		}, nil
	}

	// Step 2: Observe live pods, /readyz health, clusterversion, and Raft quorum.
	pods, err := r.Client.ListPods(ctx, ns, spec.Name)
	if err != nil {
		return ReconcileResult{Status: status, Mutations: mutations}, err
	}
	sortPodsByOrdinal(pods)

	nodeStatuses := make([]NodeStatus, len(pods))
	var nodeVersions []clusterversion.NodeVersion
	var readyReplicas int32
	var minBinaryVersion clusterversion.Version
	var unreadyPod string

	for i := range pods {
		p := pods[i]
		nsEntry := NodeStatus{
			PodName: p.Name,
			Ordinal: p.Ordinal,
			Image:   p.Image,
		}
		if p.Ready && !p.Deleting {
			ready, readyErr := r.Admin.CheckReady(ctx, ns, p.Name)
			if readyErr != nil {
				nsEntry.Ready = false
				nsEntry.Message = readyErr.Error()
			} else {
				nsEntry.Ready = ready
				if !ready {
					nsEntry.Message = "readyz check returned false"
				}
			}
		} else if p.Deleting {
			nsEntry.Message = "pod terminating"
		} else {
			nsEntry.Message = "pod not ready"
		}

		if nsEntry.Ready {
			readyReplicas++
			nsEntry.QuorumMember = true
			nv, verErr := r.Admin.GetNodeVersion(ctx, ns, p.Name)
			if verErr != nil {
				nsEntry.Ready = false
				nsEntry.QuorumMember = false
				nsEntry.Message = verErr.Error()
				readyReplicas--
				if unreadyPod == "" {
					unreadyPod = p.Name
				}
			} else {
				nsEntry.Version = nv.BinaryVersion
				nodeVersions = append(nodeVersions, nv)
				if !minBinaryVersion.Valid() || nv.BinaryVersion.Compare(minBinaryVersion) < 0 {
					minBinaryVersion = nv.BinaryVersion
				}
			}
		} else if unreadyPod == "" {
			unreadyPod = p.Name
		}

		nodeStatuses[i] = nsEntry
	}

	status.NodeStatuses = nodeStatuses
	status.ReadyReplicas = readyReplicas
	if minBinaryVersion.Valid() {
		status.CurrentVersion = minBinaryVersion
	}

	quorum, quorumErr := r.Admin.CheckQuorumHealth(ctx, ns, spec.Name)
	if quorumErr != nil {
		quorum = QuorumHealth{Healthy: false, Reason: quorumErr.Error()}
	}

	// Step 3: Gate on exact pod count, full pod readiness, and healthy Raft quorum
	// before any upgrade or scaling mutation.
	podCountMatches := int32(len(pods)) == sts.Spec.Replicas
	allPodsReady := podCountMatches && readyReplicas == sts.Spec.Replicas
	isInitialProvisioning := cluster.Status.Phase == "" ||
		cluster.Status.Phase == PhasePending ||
		cluster.Status.Phase == PhaseProvisioning

	if !allPodsReady || !quorum.Healthy {
		if isInitialProvisioning && quorumErr == nil {
			status.Phase = PhaseProvisioning
			status.Conditions = []Condition{
				{Type: ConditionReady, Status: ConditionFalse, Reason: "WaitingForPods", Message: "waiting for all pods and quorum to become ready", LastTransitionTime: now},
				{Type: ConditionQuorumHealthy, Status: boolCondition(quorum.Healthy), Reason: quorumReason(quorum), LastTransitionTime: now},
				{Type: ConditionDegraded, Status: ConditionFalse, Reason: "Provisioning", LastTransitionTime: now},
			}
			return ReconcileResult{
				Status:       status,
				Requeue:      true,
				RequeueAfter: r.requeueDelay(),
				Action:       ActionWaitPodsReady,
				TargetPod:    unreadyPod,
				Mutations:    mutations,
			}, nil
		}

		// During scale-up with healthy Raft quorum, wait cleanly for newly created
		// pods to become ready instead of falsely reporting Degraded.
		if cluster.Status.Phase == PhaseScalingUp && quorumErr == nil && quorum.Healthy && int32(len(pods)) <= sts.Spec.Replicas {
			anyDeleting := false
			for i := range pods {
				if pods[i].Deleting {
					anyDeleting = true
					break
				}
			}
			if !anyDeleting {
				status.Phase = PhaseScalingUp
				status.Conditions = []Condition{
					{Type: ConditionReady, Status: ConditionFalse, Reason: "WaitingForScaleUpPods", Message: "waiting for scaled-up pods to become ready", LastTransitionTime: now},
					{Type: ConditionQuorumHealthy, Status: ConditionTrue, Reason: "QuorumHealthy", LastTransitionTime: now},
					{Type: ConditionScaling, Status: ConditionTrue, Reason: "ScaleUp", LastTransitionTime: now},
					{Type: ConditionDegraded, Status: ConditionFalse, Reason: "ScalingUp", LastTransitionTime: now},
				}
				return ReconcileResult{
					Status:       status,
					Requeue:      true,
					RequeueAfter: r.requeueDelay(),
					Action:       ActionWaitPodsReady,
					TargetPod:    unreadyPod,
					Mutations:    mutations,
				}, nil
			}
		}

		// During scale-down with healthy Raft quorum, wait cleanly while removed
		// higher-ordinal pods terminate, provided all remaining target pods are ready.
		if cluster.Status.Phase == PhaseScalingDown && quorumErr == nil && quorum.Healthy && int32(len(pods)) > sts.Spec.Replicas {
			remainingReady := int32(0)
			for i := range pods {
				if pods[i].Ordinal < sts.Spec.Replicas && nodeStatuses[i].Ready {
					remainingReady++
				}
			}
			if remainingReady == sts.Spec.Replicas {
				terminatingPod := pods[len(pods)-1].Name
				status.Phase = PhaseScalingDown
				status.Conditions = []Condition{
					{Type: ConditionReady, Status: ConditionFalse, Reason: "WaitingForPodTermination", Message: "waiting for removed pod " + terminatingPod + " to terminate", LastTransitionTime: now},
					{Type: ConditionQuorumHealthy, Status: ConditionTrue, Reason: "QuorumHealthy", LastTransitionTime: now},
					{Type: ConditionScaling, Status: ConditionTrue, Reason: "ScaleDown", LastTransitionTime: now},
					{Type: ConditionDegraded, Status: ConditionFalse, Reason: "ScalingDown", LastTransitionTime: now},
				}
				return ReconcileResult{
					Status:       status,
					Requeue:      true,
					RequeueAfter: r.requeueDelay(),
					Action:       ActionWaitPodsReady,
					TargetPod:    terminatingPod,
					Mutations:    mutations,
				}, nil
			}
		}

		reason := "PodNotReady"
		msg := "one or more pods failed readiness"
		if unreadyPod != "" {
			msg = "pod " + unreadyPod + " is not ready"
		} else if !podCountMatches {
			reason = "PodCountMismatch"
			msg = "waiting for pod count to match StatefulSet replicas"
		} else if !quorum.Healthy {
			reason = "QuorumUnhealthy"
			msg = quorumReason(quorum)
		}
		status.Phase = PhaseDegraded
		status.Conditions = []Condition{
			{Type: ConditionReady, Status: ConditionFalse, Reason: reason, Message: msg, LastTransitionTime: now},
			{Type: ConditionQuorumHealthy, Status: boolCondition(quorum.Healthy), Reason: quorumReason(quorum), LastTransitionTime: now},
			{Type: ConditionDegraded, Status: ConditionTrue, Reason: reason, Message: msg, LastTransitionTime: now},
		}
		return ReconcileResult{
			Status:       status,
			Requeue:      true,
			RequeueAfter: r.requeueDelay(),
			Action:       ActionHaltDegraded,
			TargetPod:    unreadyPod,
			Mutations:    mutations,
		}, nil
	}

	// Step 4: Quorum-Safe Rolling Upgrade (one pod per reconcile, highest ordinal first).
	upgradeTargetIdx := -1
	for i := len(pods) - 1; i >= 0; i-- {
		if pods[i].Image != spec.Image || nodeStatuses[i].Version.Compare(spec.Version) != 0 {
			upgradeTargetIdx = i
			break
		}
	}
	stsNeedsImageUpdate := statefulSetImage(sts) != spec.Image

	if upgradeTargetIdx >= 0 || stsNeedsImageUpdate {
		committedActive := cluster.Status.CurrentVersion
		if !committedActive.Valid() {
			committedActive = minBinaryVersion
		}
		if err := clusterversion.ValidateAdvance(committedActive, spec.Version, nodeVersions); err != nil {
			wrapErr := fmt.Errorf("%w: %v", ErrVersionIncompatible, err)
			status.Phase = PhaseDegraded
			status.Conditions = []Condition{
				{Type: ConditionReady, Status: ConditionFalse, Reason: "IncompatibleVersion", Message: wrapErr.Error(), LastTransitionTime: now},
				{Type: ConditionQuorumHealthy, Status: ConditionTrue, Reason: "QuorumHealthy", LastTransitionTime: now},
				{Type: ConditionDegraded, Status: ConditionTrue, Reason: "IncompatibleVersion", Message: wrapErr.Error(), LastTransitionTime: now},
			}
			return ReconcileResult{
				Status:    status,
				Action:    ActionHaltDegraded,
				Mutations: mutations,
			}, wrapErr
		}

		if upgradeTargetIdx >= 0 {
			targetPod := pods[upgradeTargetIdx].Name
			if err := r.Admin.DrainNode(ctx, ns, targetPod); err != nil {
				status.Phase = PhaseDegraded
				status.Conditions = []Condition{
					{Type: ConditionReady, Status: ConditionFalse, Reason: "DrainFailed", Message: err.Error(), LastTransitionTime: now},
					{Type: ConditionQuorumHealthy, Status: ConditionTrue, Reason: "QuorumHealthy", LastTransitionTime: now},
					{Type: ConditionDegraded, Status: ConditionTrue, Reason: "DrainFailed", Message: err.Error(), LastTransitionTime: now},
				}
				return ReconcileResult{
					Status:       status,
					Requeue:      true,
					RequeueAfter: r.requeueDelay(),
					Action:       ActionHaltDegraded,
					TargetPod:    targetPod,
					Mutations:    mutations,
				}, err
			}
			nodeStatuses[upgradeTargetIdx].Drained = true

			// Ensure StatefulSet template carries the target image (OnDelete strategy
			// prevents Kubernetes from restarting pods out of band) only after drain succeeds.
			if stsNeedsImageUpdate {
				updated := BuildStatefulSet(spec)
				updated.Spec.Replicas = sts.Spec.Replicas
				if err := r.Client.ApplyStatefulSet(ctx, &updated); err != nil {
					return ReconcileResult{Status: status, Mutations: mutations}, err
				}
				mutations++
			}

			if err := r.Client.UpdatePodImage(ctx, ns, targetPod, spec.Image); err != nil {
				status.Phase = PhaseDegraded
				status.Conditions = []Condition{
					{Type: ConditionReady, Status: ConditionFalse, Reason: "PodUpgradeFailed", Message: err.Error(), LastTransitionTime: now},
					{Type: ConditionQuorumHealthy, Status: ConditionTrue, Reason: "QuorumHealthy", LastTransitionTime: now},
					{Type: ConditionDegraded, Status: ConditionTrue, Reason: "PodUpgradeFailed", Message: err.Error(), LastTransitionTime: now},
				}
				return ReconcileResult{
					Status:       status,
					Requeue:      true,
					RequeueAfter: r.requeueDelay(),
					Action:       ActionHaltDegraded,
					TargetPod:    targetPod,
					Mutations:    mutations,
				}, err
			}
			mutations++

			status.Phase = PhaseUpgrading
			status.Conditions = []Condition{
				{Type: ConditionReady, Status: ConditionFalse, Reason: "Upgrading", Message: "upgrading pod " + targetPod, LastTransitionTime: now},
				{Type: ConditionQuorumHealthy, Status: ConditionTrue, Reason: "QuorumHealthy", LastTransitionTime: now},
				{Type: ConditionUpgrading, Status: ConditionTrue, Reason: "RollingUpgrade", Message: "upgrading pod " + targetPod, LastTransitionTime: now},
				{Type: ConditionDegraded, Status: ConditionFalse, Reason: "Healthy", LastTransitionTime: now},
			}
			return ReconcileResult{
				Status:       status,
				Requeue:      true,
				RequeueAfter: r.requeueDelay(),
				Action:       ActionUpgradePod,
				TargetPod:    targetPod,
				Mutations:    mutations,
			}, nil
		}

		// All pods already run the target image/version; synchronize the drifted
		// StatefulSet template image.
		if stsNeedsImageUpdate {
			updated := BuildStatefulSet(spec)
			updated.Spec.Replicas = sts.Spec.Replicas
			if err := r.Client.ApplyStatefulSet(ctx, &updated); err != nil {
				return ReconcileResult{Status: status, Mutations: mutations}, err
			}
			mutations++
		}
		status.Phase = PhaseUpgrading
		status.Conditions = []Condition{
			{Type: ConditionReady, Status: ConditionFalse, Reason: "ReconcilingTemplate", Message: "synchronized StatefulSet template image", LastTransitionTime: now},
			{Type: ConditionQuorumHealthy, Status: ConditionTrue, Reason: "QuorumHealthy", LastTransitionTime: now},
			{Type: ConditionUpgrading, Status: ConditionTrue, Reason: "RollingUpgrade", LastTransitionTime: now},
			{Type: ConditionDegraded, Status: ConditionFalse, Reason: "Healthy", LastTransitionTime: now},
		}
		return ReconcileResult{
			Status:       status,
			Requeue:      true,
			RequeueAfter: r.requeueDelay(),
			Action:       ActionEnsureResources,
			Mutations:    mutations,
		}, nil
	}

	// Step 5: Quorum-Safe Scaling (scale-out or one-by-one drained scale-in).
	if spec.Replicas > sts.Spec.Replicas {
		updated := BuildStatefulSet(spec)
		updated.Spec.Replicas = spec.Replicas
		if err := r.Client.ApplyStatefulSet(ctx, &updated); err != nil {
			return ReconcileResult{Status: status, Mutations: mutations}, err
		}
		mutations++
		status.Phase = PhaseScalingUp
		status.Conditions = []Condition{
			{Type: ConditionReady, Status: ConditionFalse, Reason: "ScalingUp", Message: "scaling cluster replicas up", LastTransitionTime: now},
			{Type: ConditionQuorumHealthy, Status: ConditionTrue, Reason: "QuorumHealthy", LastTransitionTime: now},
			{Type: ConditionScaling, Status: ConditionTrue, Reason: "ScaleUp", LastTransitionTime: now},
			{Type: ConditionDegraded, Status: ConditionFalse, Reason: "Healthy", LastTransitionTime: now},
		}
		return ReconcileResult{
			Status:       status,
			Requeue:      true,
			RequeueAfter: r.requeueDelay(),
			Action:       ActionScaleUp,
			Mutations:    mutations,
		}, nil
	}

	if spec.Replicas < sts.Spec.Replicas {
		// Highest-ordinal pod must be drained before decrementing replicas by 1.
		highestIdx := len(pods) - 1
		highestPod := pods[highestIdx].Name
		if err := r.Admin.DrainNode(ctx, ns, highestPod); err != nil {
			status.Phase = PhaseDegraded
			status.Conditions = []Condition{
				{Type: ConditionReady, Status: ConditionFalse, Reason: "DrainFailed", Message: err.Error(), LastTransitionTime: now},
				{Type: ConditionQuorumHealthy, Status: ConditionTrue, Reason: "QuorumHealthy", LastTransitionTime: now},
				{Type: ConditionDegraded, Status: ConditionTrue, Reason: "DrainFailed", Message: err.Error(), LastTransitionTime: now},
			}
			return ReconcileResult{
				Status:       status,
				Requeue:      true,
				RequeueAfter: r.requeueDelay(),
				Action:       ActionHaltDegraded,
				TargetPod:    highestPod,
				Mutations:    mutations,
			}, err
		}
		nodeStatuses[highestIdx].Drained = true

		nextReplicas := sts.Spec.Replicas - 1
		nextMinAvail := QuorumMinAvailable(nextReplicas, spec.MaxUnavailable)
		if !pdbMatches(pdb, &spec, nextMinAvail) {
			desiredPDB := BuildPodDisruptionBudget(spec, nextReplicas)
			if err := r.Client.ApplyPodDisruptionBudget(ctx, &desiredPDB); err != nil {
				return ReconcileResult{Status: status, Mutations: mutations}, err
			}
			mutations++
		}

		updated := BuildStatefulSet(spec)
		updated.Spec.Replicas = nextReplicas
		if err := r.Client.ApplyStatefulSet(ctx, &updated); err != nil {
			return ReconcileResult{Status: status, Mutations: mutations}, err
		}
		mutations++

		status.Phase = PhaseScalingDown
		status.Conditions = []Condition{
			{Type: ConditionReady, Status: ConditionFalse, Reason: "ScalingDown", Message: "draining and removing pod " + highestPod, LastTransitionTime: now},
			{Type: ConditionQuorumHealthy, Status: ConditionTrue, Reason: "QuorumHealthy", LastTransitionTime: now},
			{Type: ConditionScaling, Status: ConditionTrue, Reason: "ScaleDown", Message: "removing pod " + highestPod, LastTransitionTime: now},
			{Type: ConditionDegraded, Status: ConditionFalse, Reason: "Healthy", LastTransitionTime: now},
		}
		return ReconcileResult{
			Status:       status,
			Requeue:      true,
			RequeueAfter: r.requeueDelay(),
			Action:       ActionScaleDown,
			TargetPod:    highestPod,
			Mutations:    mutations,
		}, nil
	}

	// Step 6: Ensure PDB matches final converged replica count.
	finalMinAvail := QuorumMinAvailable(spec.Replicas, spec.MaxUnavailable)
	if !pdbMatches(pdb, &spec, finalMinAvail) {
		desiredPDB := BuildPodDisruptionBudget(spec, spec.Replicas)
		if err := r.Client.ApplyPodDisruptionBudget(ctx, &desiredPDB); err != nil {
			return ReconcileResult{Status: status, Mutations: mutations}, err
		}
		mutations++
	}

	// Step 7: Scheduled Backup Triggering (only when cluster is Ready & converged).
	action := ActionNone
	var requeueAfter time.Duration
	var backupCond *Condition

	if spec.BackupSchedule != nil && spec.BackupSchedule.Interval > 0 {
		elapsed := now.Sub(status.LastBackupTime)
		if status.LastBackupTime.IsZero() || elapsed >= spec.BackupSchedule.Interval {
			if err := r.Admin.TriggerBackup(ctx, ns, spec.Name, *spec.BackupSchedule); err != nil {
				status.Phase = PhaseReady
				status.Conditions = []Condition{
					{Type: ConditionReady, Status: ConditionTrue, Reason: "Converged", LastTransitionTime: now},
					{Type: ConditionQuorumHealthy, Status: ConditionTrue, Reason: "QuorumHealthy", LastTransitionTime: now},
					{Type: ConditionBackupHealthy, Status: ConditionFalse, Reason: "BackupFailed", Message: err.Error(), LastTransitionTime: now},
					{Type: ConditionDegraded, Status: ConditionFalse, Reason: "Healthy", LastTransitionTime: now},
				}
				return ReconcileResult{
					Status:       status,
					Requeue:      true,
					RequeueAfter: r.requeueDelay(),
					Action:       ActionTriggerBackup,
					Mutations:    mutations,
				}, err
			}
			status.LastBackupTime = now
			action = ActionTriggerBackup
			mutations++
			requeueAfter = spec.BackupSchedule.Interval
			backupCond = &Condition{
				Type:               ConditionBackupHealthy,
				Status:             ConditionTrue,
				Reason:             "BackupTriggered",
				LastTransitionTime: now,
			}
		} else {
			requeueAfter = spec.BackupSchedule.Interval - elapsed
		}
	}

	// Step 8: Converged Ready state.
	status.Phase = PhaseReady
	if backupCond != nil {
		status.Conditions = []Condition{
			{Type: ConditionReady, Status: ConditionTrue, Reason: "Converged", LastTransitionTime: now},
			{Type: ConditionQuorumHealthy, Status: ConditionTrue, Reason: "QuorumHealthy", LastTransitionTime: now},
			*backupCond,
			{Type: ConditionDegraded, Status: ConditionFalse, Reason: "Healthy", LastTransitionTime: now},
		}
	} else {
		status.Conditions = []Condition{
			{Type: ConditionReady, Status: ConditionTrue, Reason: "Converged", LastTransitionTime: now},
			{Type: ConditionQuorumHealthy, Status: ConditionTrue, Reason: "QuorumHealthy", LastTransitionTime: now},
			{Type: ConditionDegraded, Status: ConditionFalse, Reason: "Healthy", LastTransitionTime: now},
		}
	}

	return ReconcileResult{
		Status:       status,
		Requeue:      false,
		RequeueAfter: requeueAfter,
		Action:       action,
		Mutations:    mutations,
	}, nil
}

// sortPodsByOrdinal sorts pods in-place by ascending Ordinal using an
// allocation-free insertion sort (O(N) when already sorted).
func sortPodsByOrdinal(pods []PodState) {
	for i := 1; i < len(pods); i++ {
		cur := pods[i]
		j := i - 1
		for j >= 0 && pods[j].Ordinal > cur.Ordinal {
			pods[j+1] = pods[j]
			j--
		}
		pods[j+1] = cur
	}
}

func boolCondition(v bool) ConditionStatus {
	if v {
		return ConditionTrue
	}
	return ConditionFalse
}

func quorumReason(q QuorumHealth) string {
	if q.Healthy {
		return "QuorumHealthy"
	}
	if q.Reason != "" {
		return q.Reason
	}
	return "QuorumUnhealthy"
}
