package kubeoperator

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"
)

const (
	CRDGroup      = "vibedb.io"
	CRDVersion    = "v1alpha1"
	CRDAPIVersion = CRDGroup + "/" + CRDVersion
	CRDKind       = "VibeDBCluster"
	CRDPlural     = "vibedbclusters"
	CRDSingular   = "vibedbcluster"
	CRDShortName  = "vdb"
	CRDName       = CRDPlural + "." + CRDGroup

	FinalizerName = "vibedb.io/finalizer"

	LabelCluster   = "vibedb.io/cluster"
	LabelName      = "app.kubernetes.io/name"
	LabelComponent = "app.kubernetes.io/component"
	LabelPartOf    = "app.kubernetes.io/part-of"
	LabelManagedBy = "app.kubernetes.io/managed-by"

	AnnotationTLSHash            = "vibedb.io/tls-secret-hash"
	AnnotationTLSResourceVersion = "vibedb.io/tls-secret-resource-version"
	AnnotationDesiredImage       = "vibedb.io/desired-image"
	AnnotationRestoredOperation  = "vibedb.io/restored-operation"

	MinQuorumShards int32 = 3

	DefaultShardReplicas    int32 = 3
	DefaultShardStorage           = "20Gi"
	DefaultGatewayReplicas  int32 = 2
	DefaultGatewayService         = "ClusterIP"
	DefaultMaxUnavailable   int32 = 1
	DefaultDrainTimeout           = 60 * time.Second
	DefaultReadinessTimeout       = 5 * time.Minute
	DefaultRetentionDays    int32 = 7
)

var (
	// ErrInvalidClusterSpec reports a malformed VibeDBCluster specification.
	ErrInvalidClusterSpec = errors.New("kubeoperator: invalid VibeDBCluster spec")
	// ErrUnsafeScaleBelowQuorum reports a refused shard scale-in below minimum RF3 quorum.
	ErrUnsafeScaleBelowQuorum = errors.New("kubeoperator: refusing to scale shards below minimum RF3 quorum (3)")
)

// ClusterPhase summarizes the high-level lifecycle state of a VibeDBCluster.
type ClusterPhase string

const (
	PhasePending       ClusterPhase = "Pending"
	PhaseBootstrapping ClusterPhase = "Bootstrapping"
	PhaseRunning       ClusterPhase = "Running"
	PhaseUpgrading     ClusterPhase = "Upgrading"
	PhaseScaling       ClusterPhase = "Scaling"
	PhaseRestoring     ClusterPhase = "Restoring"
	PhaseDegraded      ClusterPhase = "Degraded"
)

// AllClusterPhases lists every valid ClusterPhase in canonical order.
var AllClusterPhases = [...]ClusterPhase{
	PhasePending,
	PhaseBootstrapping,
	PhaseRunning,
	PhaseUpgrading,
	PhaseScaling,
	PhaseRestoring,
	PhaseDegraded,
}

// Condition types reported in VibeDBClusterStatus.Conditions.
const (
	ConditionReady         = "Ready"
	ConditionQuorumHealthy = "QuorumHealthy"
	ConditionUpgrading     = "Upgrading"
	ConditionBackupHealthy = "BackupHealthy"
	ConditionTLSCertsValid = "TLSCertsValid"
)

// ConditionStatus mirrors Kubernetes metav1.ConditionStatus.
type ConditionStatus string

const (
	ConditionTrue    ConditionStatus = "True"
	ConditionFalse   ConditionStatus = "False"
	ConditionUnknown ConditionStatus = "Unknown"
)

// Condition describes a single observed aspect of a VibeDBCluster.
type Condition struct {
	Type               string          `json:"type"`
	Status             ConditionStatus `json:"status"`
	ObservedGeneration int64           `json:"observedGeneration,omitempty"`
	LastTransitionTime time.Time       `json:"lastTransitionTime,omitempty"`
	Reason             string          `json:"reason,omitempty"`
	Message            string          `json:"message,omitempty"`
}

// ResourceRequirements captures Kubernetes container CPU/memory requests and limits.
type ResourceRequirements struct {
	Requests map[string]string `json:"requests,omitempty"`
	Limits   map[string]string `json:"limits,omitempty"`
}

// ShardPoolSpec configures the StatefulSet managing VibeDB Raft shards.
type ShardPoolSpec struct {
	Replicas                    int32                `json:"replicas,omitempty"`
	StorageSize                 string               `json:"storageSize,omitempty"`
	StorageClassName            string               `json:"storageClassName,omitempty"`
	Resources                   ResourceRequirements `json:"resources,omitempty"`
	MemoryBudgetBytes           int64                `json:"memoryBudgetBytes,omitempty"`
	AllowUnsafeScaleBelowQuorum bool                 `json:"allowUnsafeScaleBelowQuorum,omitempty"`
	ManifestConfigMap           string               `json:"manifestConfigMap,omitempty"`
}

// GatewayPoolSpec configures the stateless SQL/routing gateway Deployment and Service.
type GatewayPoolSpec struct {
	Replicas    int32                `json:"replicas,omitempty"`
	Resources   ResourceRequirements `json:"resources,omitempty"`
	ServiceType string               `json:"serviceType,omitempty"`
	ConfigMap   string               `json:"configMap,omitempty"`
}

// TLSSpec configures mTLS credentials and rotation monitoring.
type TLSSpec struct {
	SecretName       string `json:"secretName,omitempty"`
	RotationInterval string `json:"rotationInterval,omitempty"`
}

// BackupSpec configures scheduled cluster backups via CronJob.
type BackupSpec struct {
	Enabled       bool   `json:"enabled,omitempty"`
	Schedule      string `json:"schedule,omitempty"`
	RepositoryURI string `json:"repositoryURI,omitempty"`
	RetentionDays int32  `json:"retentionDays,omitempty"`
}

// RestoreSpec requests a one-shot backup or point-in-time restore operation.
type RestoreSpec struct {
	BackupURI     string `json:"backupURI,omitempty"`
	PointInTime   string `json:"pointInTime,omitempty"`
	OperationID   string `json:"operationID,omitempty"`
	RootDir       string `json:"rootDir,omitempty"`
	TemplatePath  string `json:"templatePath,omitempty"`
	OperationPath string `json:"operationPath,omitempty"`
	ArtifactPath  string `json:"artifactPath,omitempty"`
	GroupOrdinal  uint32 `json:"groupOrdinal,omitempty"`
}

// UpgradePolicySpec governs quorum-safe rolling upgrades.
type UpgradePolicySpec struct {
	MaxUnavailable         *int32 `json:"maxUnavailable,omitempty"`
	DrainTimeout           string `json:"drainTimeout,omitempty"`
	VerifyQuorumBeforeRoll *bool  `json:"verifyQuorumBeforeRoll,omitempty"`
	ReadinessTimeout       string `json:"readinessTimeout,omitempty"`
}

// VibeDBClusterSpec defines the desired state of a VibeDBCluster custom resource.
type VibeDBClusterSpec struct {
	Image         string            `json:"image"`
	Shards        ShardPoolSpec     `json:"shards,omitempty"`
	Gateways      GatewayPoolSpec   `json:"gateways,omitempty"`
	TLS           TLSSpec           `json:"tls,omitempty"`
	Backup        BackupSpec        `json:"backup,omitempty"`
	Restore       *RestoreSpec      `json:"restore,omitempty"`
	UpgradePolicy UpgradePolicySpec `json:"upgradePolicy,omitempty"`
	Paused        bool              `json:"paused,omitempty"`
}

// VibeDBClusterStatus captures the observed runtime state of a VibeDBCluster.
type VibeDBClusterStatus struct {
	Phase                ClusterPhase `json:"phase,omitempty"`
	ObservedGeneration   int64        `json:"observedGeneration,omitempty"`
	ReadyShards          int32        `json:"readyShards"`
	ReadyGateways        int32        `json:"readyGateways"`
	CurrentImage         string       `json:"currentImage,omitempty"`
	ActiveVersion        string       `json:"activeVersion,omitempty"`
	LastBackupTime       *time.Time   `json:"lastBackupTime,omitempty"`
	LastRestoreOperation string       `json:"lastRestoreOperation,omitempty"`
	TLSSecretHash        string       `json:"tlsSecretHash,omitempty"`
	Conditions           []Condition  `json:"conditions,omitempty"`
}

// VibeDBCluster is the Go representation of the vibedb.io/v1alpha1 VibeDBCluster CRD.
type VibeDBCluster struct {
	TypeMeta `json:",inline"`
	Metadata ObjectMeta          `json:"metadata"`
	Spec     VibeDBClusterSpec   `json:"spec"`
	Status   VibeDBClusterStatus `json:"status,omitempty"`
}

// VibeDBClusterList is a Kubernetes list envelope of VibeDBCluster objects.
type VibeDBClusterList struct {
	TypeMeta `json:",inline"`
	Metadata ListMeta        `json:"metadata"`
	Items    []VibeDBCluster `json:"items"`
}

// ApplyDefaults populates safe production defaults for unset spec fields.
func (c *VibeDBCluster) ApplyDefaults() {
	if c == nil {
		return
	}
	if c.APIVersion == "" {
		c.APIVersion = CRDAPIVersion
	}
	if c.Kind == "" {
		c.Kind = CRDKind
	}
	if c.Spec.Shards.Replicas == 0 {
		c.Spec.Shards.Replicas = DefaultShardReplicas
	}
	if c.Spec.Shards.StorageSize == "" {
		c.Spec.Shards.StorageSize = DefaultShardStorage
	}
	if c.Spec.Gateways.Replicas == 0 {
		c.Spec.Gateways.Replicas = DefaultGatewayReplicas
	}
	if c.Spec.Gateways.ServiceType == "" {
		c.Spec.Gateways.ServiceType = DefaultGatewayService
	}
	if c.Spec.UpgradePolicy.MaxUnavailable == nil {
		v := DefaultMaxUnavailable
		c.Spec.UpgradePolicy.MaxUnavailable = &v
	}
	if c.Spec.UpgradePolicy.DrainTimeout == "" {
		c.Spec.UpgradePolicy.DrainTimeout = DefaultDrainTimeout.String()
	}
	if c.Spec.UpgradePolicy.VerifyQuorumBeforeRoll == nil {
		v := true
		c.Spec.UpgradePolicy.VerifyQuorumBeforeRoll = &v
	}
	if c.Spec.UpgradePolicy.ReadinessTimeout == "" {
		c.Spec.UpgradePolicy.ReadinessTimeout = DefaultReadinessTimeout.String()
	}
	if c.Spec.Backup.Enabled && c.Spec.Backup.RetentionDays == 0 {
		c.Spec.Backup.RetentionDays = DefaultRetentionDays
	}
}

// Validate checks syntactic and semantic invariants of a VibeDBCluster.
// Scale-below-quorum is evaluated separately during reconciliation so the
// controller can surface a Degraded status condition without rejecting admission.
func (c *VibeDBCluster) Validate() error {
	if c == nil {
		return fmt.Errorf("%w: nil cluster", ErrInvalidClusterSpec)
	}
	if c.Metadata.Name == "" || len(c.Metadata.Name) > 63 || !dnsLabel.MatchString(c.Metadata.Name) {
		return fmt.Errorf("%w: invalid metadata.name %q", ErrInvalidClusterSpec, c.Metadata.Name)
	}
	if c.Metadata.Namespace == "" || len(c.Metadata.Namespace) > 63 || !dnsLabel.MatchString(c.Metadata.Namespace) {
		return fmt.Errorf("%w: invalid metadata.namespace %q", ErrInvalidClusterSpec, c.Metadata.Namespace)
	}
	if c.Spec.Image == "" || !imageRef.MatchString(c.Spec.Image) {
		return fmt.Errorf("%w: invalid spec.image %q", ErrInvalidClusterSpec, c.Spec.Image)
	}
	if c.Spec.Shards.Replicas < 1 {
		return fmt.Errorf("%w: spec.shards.replicas must be >= 1, got %d", ErrInvalidClusterSpec, c.Spec.Shards.Replicas)
	}
	if !quantity.MatchString(c.Spec.Shards.StorageSize) {
		return fmt.Errorf("%w: invalid spec.shards.storageSize %q", ErrInvalidClusterSpec, c.Spec.Shards.StorageSize)
	}
	if c.Spec.Shards.StorageClassName != "" && (len(c.Spec.Shards.StorageClassName) > 63 || !dnsLabel.MatchString(c.Spec.Shards.StorageClassName)) {
		return fmt.Errorf("%w: invalid spec.shards.storageClassName %q", ErrInvalidClusterSpec, c.Spec.Shards.StorageClassName)
	}
	if c.Spec.Shards.MemoryBudgetBytes < 0 {
		return fmt.Errorf("%w: spec.shards.memoryBudgetBytes must be >= 0", ErrInvalidClusterSpec)
	}
	if c.Spec.Gateways.Replicas < 1 {
		return fmt.Errorf("%w: spec.gateways.replicas must be >= 1, got %d", ErrInvalidClusterSpec, c.Spec.Gateways.Replicas)
	}
	switch c.Spec.Gateways.ServiceType {
	case "ClusterIP", "NodePort", "LoadBalancer":
	default:
		return fmt.Errorf("%w: invalid spec.gateways.serviceType %q", ErrInvalidClusterSpec, c.Spec.Gateways.ServiceType)
	}
	if c.Spec.TLS.SecretName != "" && (len(c.Spec.TLS.SecretName) > 63 || !dnsLabel.MatchString(c.Spec.TLS.SecretName)) {
		return fmt.Errorf("%w: invalid spec.tls.secretName %q", ErrInvalidClusterSpec, c.Spec.TLS.SecretName)
	}
	if c.Spec.TLS.RotationInterval != "" {
		d, err := time.ParseDuration(c.Spec.TLS.RotationInterval)
		if err != nil || d <= 0 {
			return fmt.Errorf("%w: invalid spec.tls.rotationInterval %q", ErrInvalidClusterSpec, c.Spec.TLS.RotationInterval)
		}
	}
	if c.Spec.UpgradePolicy.MaxUnavailable != nil && *c.Spec.UpgradePolicy.MaxUnavailable < 1 {
		return fmt.Errorf("%w: spec.upgradePolicy.maxUnavailable must be >= 1", ErrInvalidClusterSpec)
	}
	if c.Spec.UpgradePolicy.DrainTimeout != "" {
		d, err := time.ParseDuration(c.Spec.UpgradePolicy.DrainTimeout)
		if err != nil || d <= 0 {
			return fmt.Errorf("%w: invalid spec.upgradePolicy.drainTimeout %q", ErrInvalidClusterSpec, c.Spec.UpgradePolicy.DrainTimeout)
		}
	}
	if c.Spec.UpgradePolicy.ReadinessTimeout != "" {
		d, err := time.ParseDuration(c.Spec.UpgradePolicy.ReadinessTimeout)
		if err != nil || d <= 0 {
			return fmt.Errorf("%w: invalid spec.upgradePolicy.readinessTimeout %q", ErrInvalidClusterSpec, c.Spec.UpgradePolicy.ReadinessTimeout)
		}
	}
	if c.Spec.Backup.Enabled {
		if len(strings.Fields(c.Spec.Backup.Schedule)) != 5 {
			return fmt.Errorf("%w: spec.backup.schedule must be a 5-field cron expression, got %q", ErrInvalidClusterSpec, c.Spec.Backup.Schedule)
		}
		if err := validateURI(c.Spec.Backup.RepositoryURI); err != nil {
			return fmt.Errorf("%w: invalid spec.backup.repositoryURI: %v", ErrInvalidClusterSpec, err)
		}
		if c.Spec.Backup.RetentionDays < 1 {
			return fmt.Errorf("%w: spec.backup.retentionDays must be >= 1", ErrInvalidClusterSpec)
		}
	}
	if c.Spec.Restore != nil {
		if err := validateRestoreSpec(c.Spec.Restore); err != nil {
			return err
		}
	}
	return nil
}

func validateURI(raw string) error {
	if strings.TrimSpace(raw) == "" {
		return errors.New("empty URI")
	}
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Scheme == "" {
		return fmt.Errorf("URI %q must have a valid scheme", raw)
	}
	return nil
}

func validateRestoreSpec(r *RestoreSpec) error {
	hasLocal := r.RootDir != "" || r.TemplatePath != "" || r.OperationPath != "" || r.ArtifactPath != ""
	if r.BackupURI == "" && !hasLocal {
		return fmt.Errorf("%w: spec.restore requires backupURI or local restore paths", ErrInvalidClusterSpec)
	}
	if r.BackupURI != "" {
		if err := validateURI(r.BackupURI); err != nil {
			return fmt.Errorf("%w: invalid spec.restore.backupURI: %v", ErrInvalidClusterSpec, err)
		}
	}
	if r.PointInTime != "" {
		if _, err := time.Parse(time.RFC3339, r.PointInTime); err != nil {
			return fmt.Errorf("%w: spec.restore.pointInTime must be RFC3339: %v", ErrInvalidClusterSpec, err)
		}
	}
	return nil
}

// MinQuorum returns the Raft majority quorum for a given replica count (RF/2 + 1).
func MinQuorum(replicas int32) int32 {
	if replicas <= 1 {
		return 1
	}
	return replicas/2 + 1
}

// MinQuorum returns the Raft majority quorum for this cluster's shard pool.
func (c *VibeDBCluster) MinQuorum() int32 {
	return MinQuorum(c.Spec.Shards.Replicas)
}

// EffectiveMaxUnavailable returns the quorum-guarded maximum unavailable shard count.
func (c *VibeDBCluster) EffectiveMaxUnavailable() int32 {
	desired := DefaultMaxUnavailable
	if c.Spec.UpgradePolicy.MaxUnavailable != nil && *c.Spec.UpgradePolicy.MaxUnavailable > 0 {
		desired = *c.Spec.UpgradePolicy.MaxUnavailable
	}
	replicas := c.Spec.Shards.Replicas
	if replicas <= 1 {
		return 1
	}
	quorumSafeMax := replicas - MinQuorum(replicas)
	if quorumSafeMax < 1 {
		return 1
	}
	if desired > quorumSafeMax {
		return quorumSafeMax
	}
	return desired
}

// VerifyQuorumBeforeRoll reports whether quorum verification is enforced before rolling a pod.
func (c *VibeDBCluster) VerifyQuorumBeforeRoll() bool {
	if c.Spec.UpgradePolicy.VerifyQuorumBeforeRoll == nil {
		return true
	}
	return *c.Spec.UpgradePolicy.VerifyQuorumBeforeRoll
}

// DrainTimeout returns the configured drain timeout or DefaultDrainTimeout.
func (c *VibeDBCluster) DrainTimeout() time.Duration {
	if c.Spec.UpgradePolicy.DrainTimeout == "" {
		return DefaultDrainTimeout
	}
	d, err := time.ParseDuration(c.Spec.UpgradePolicy.DrainTimeout)
	if err != nil || d <= 0 {
		return DefaultDrainTimeout
	}
	return d
}

// ReadinessTimeout returns the configured rollout readiness timeout or DefaultReadinessTimeout.
func (c *VibeDBCluster) ReadinessTimeout() time.Duration {
	if c.Spec.UpgradePolicy.ReadinessTimeout == "" {
		return DefaultReadinessTimeout
	}
	d, err := time.ParseDuration(c.Spec.UpgradePolicy.ReadinessTimeout)
	if err != nil || d <= 0 {
		return DefaultReadinessTimeout
	}
	return d
}

// RestoreOperationKey returns a deterministic idempotency key for spec.restore.
func (r *RestoreSpec) RestoreOperationKey() string {
	if r == nil {
		return ""
	}
	if r.OperationID != "" {
		return r.OperationID
	}
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "%s|%s|%s|%s|%s|%s|%d",
		r.BackupURI, r.PointInTime, r.RootDir, r.TemplatePath, r.OperationPath, r.ArtifactPath, r.GroupOrdinal)
	return hex.EncodeToString(h.Sum(nil))[:16]
}

// SetCondition upserts a status condition while preserving LastTransitionTime
// when the condition's Status is unchanged.
func (s *VibeDBClusterStatus) SetCondition(cond Condition, now time.Time) {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	for i := range s.Conditions {
		if s.Conditions[i].Type == cond.Type {
			if s.Conditions[i].Status == cond.Status && !s.Conditions[i].LastTransitionTime.IsZero() {
				cond.LastTransitionTime = s.Conditions[i].LastTransitionTime
			} else if cond.LastTransitionTime.IsZero() {
				cond.LastTransitionTime = now.UTC()
			}
			s.Conditions[i] = cond
			return
		}
	}
	if cond.LastTransitionTime.IsZero() {
		cond.LastTransitionTime = now.UTC()
	}
	s.Conditions = append(s.Conditions, cond)
}

// GetCondition returns the named condition if present.
func (s *VibeDBClusterStatus) GetCondition(condType string) (Condition, bool) {
	for _, c := range s.Conditions {
		if c.Type == condType {
			return c, true
		}
	}
	return Condition{}, false
}

// DeepCopy creates an independent copy of VibeDBCluster.
func (c *VibeDBCluster) DeepCopy() *VibeDBCluster {
	if c == nil {
		return nil
	}
	out := *c
	out.Metadata = c.Metadata.DeepCopy()
	out.Spec.Shards.Resources = c.Spec.Shards.Resources.DeepCopy()
	out.Spec.Gateways.Resources = c.Spec.Gateways.Resources.DeepCopy()
	if c.Spec.Restore != nil {
		rc := *c.Spec.Restore
		out.Spec.Restore = &rc
	}
	if c.Spec.UpgradePolicy.MaxUnavailable != nil {
		v := *c.Spec.UpgradePolicy.MaxUnavailable
		out.Spec.UpgradePolicy.MaxUnavailable = &v
	}
	if c.Spec.UpgradePolicy.VerifyQuorumBeforeRoll != nil {
		v := *c.Spec.UpgradePolicy.VerifyQuorumBeforeRoll
		out.Spec.UpgradePolicy.VerifyQuorumBeforeRoll = &v
	}
	if c.Status.LastBackupTime != nil {
		t := *c.Status.LastBackupTime
		out.Status.LastBackupTime = &t
	}
	if len(c.Status.Conditions) > 0 {
		out.Status.Conditions = make([]Condition, len(c.Status.Conditions))
		copy(out.Status.Conditions, c.Status.Conditions)
	}
	return &out
}

// DeepCopy clones ResourceRequirements maps.
func (r ResourceRequirements) DeepCopy() ResourceRequirements {
	var out ResourceRequirements
	if len(r.Requests) > 0 {
		out.Requests = make(map[string]string, len(r.Requests))
		for k, v := range r.Requests {
			out.Requests[k] = v
		}
	}
	if len(r.Limits) > 0 {
		out.Limits = make(map[string]string, len(r.Limits))
		for k, v := range r.Limits {
			out.Limits[k] = v
		}
	}
	return out
}
