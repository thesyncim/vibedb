// Package k8soperator implements a zero-external-dependency, level-triggered
// Kubernetes reconciling operator controller for VibeDB clusters.
//
// It manages VibeDBCluster custom resources, renders deterministic Kubernetes
// manifests (CRD, Headless Service, Client Service, PodDisruptionBudget, and
// StatefulSet), and drives a quorum-safe, one-step-per-reconcile state machine
// for provisioning, rolling upgrades, scaling, and scheduled backups.
package k8soperator

import (
	"errors"
	"fmt"
	"time"

	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibedb/internal/clusterversion"
)

const (
	// APIGroup is the Kubernetes API group for VibeDB custom resources.
	APIGroup = "vibedb.io"
	// APIVersion is the Kubernetes API version for VibeDBCluster.
	APIVersion = "vibedb.io/v1alpha1"
	// KindVibeDBCluster is the Kubernetes Kind for VibeDBCluster.
	KindVibeDBCluster = "VibeDBCluster"

	// MinRF3Replicas is the minimum replica count required to maintain RF3
	// Raft quorum fault tolerance.
	MinRF3Replicas int32 = 3

	// DefaultPGWirePort is the default PostgreSQL wire-protocol port.
	DefaultPGWirePort int32 = 5432
	// DefaultMetricsPort is the default Prometheus/health metrics port.
	DefaultMetricsPort int32 = 9090
	// DefaultRaftPort is the default internal Raft peer transport port.
	DefaultRaftPort int32 = 2380
	// DefaultStorageSizeGiB is the default PVC capacity per StatefulSet pod.
	DefaultStorageSizeGiB int32 = 10
	// DefaultMaxUnavailable is the default maximum number of unavailable pods
	// permitted during voluntary disruptions.
	DefaultMaxUnavailable int32 = 1
)

var (
	// ErrInvalidSpec is returned when a VibeDBClusterSpec fails validation.
	ErrInvalidSpec = errors.New("k8soperator: invalid cluster spec")
	// ErrMinReplicasViolation is returned when desired replicas is below RF3 (3).
	ErrMinReplicasViolation = errors.New("k8soperator: replicas must be at least 3 for RF3 quorum")
	// ErrQuorumBudgetViolation is returned when MaxUnavailable would break Raft quorum.
	ErrQuorumBudgetViolation = errors.New("k8soperator: maxUnavailable breaks Raft quorum")
	// ErrVersionIncompatible is returned when clusterversion pre-flight checks fail.
	ErrVersionIncompatible = errors.New("k8soperator: incompatible cluster version upgrade")
)

// ClusterPhase represents the high-level lifecycle phase of a VibeDBCluster.
type ClusterPhase string

const (
	PhasePending      ClusterPhase = "Pending"
	PhaseProvisioning ClusterPhase = "Provisioning"
	PhaseReady        ClusterPhase = "Ready"
	PhaseScalingUp    ClusterPhase = "ScalingUp"
	PhaseScalingDown  ClusterPhase = "ScalingDown"
	PhaseUpgrading    ClusterPhase = "Upgrading"
	PhaseDegraded     ClusterPhase = "Degraded"
)

// ConditionType identifies a specific status condition on VibeDBClusterStatus.
type ConditionType string

const (
	ConditionReady         ConditionType = "Ready"
	ConditionQuorumHealthy ConditionType = "QuorumHealthy"
	ConditionUpgrading     ConditionType = "Upgrading"
	ConditionScaling       ConditionType = "Scaling"
	ConditionDegraded      ConditionType = "Degraded"
	ConditionBackupHealthy ConditionType = "BackupHealthy"
)

// ConditionStatus is the tri-state value of a Kubernetes condition.
type ConditionStatus string

const (
	ConditionTrue    ConditionStatus = "True"
	ConditionFalse   ConditionStatus = "False"
	ConditionUnknown ConditionStatus = "Unknown"
)

// BackupTargetType identifies the storage backend for scheduled backups.
type BackupTargetType string

const (
	BackupTargetS3 BackupTargetType = "s3"
	BackupTargetFS BackupTargetType = "fs"
)

// ObjectMeta is a minimal Kubernetes object metadata header.
type ObjectMeta struct {
	Name        string            `json:"name"`
	Namespace   string            `json:"namespace,omitempty"`
	Generation  int64             `json:"generation,omitempty"`
	Labels      map[string]string `json:"labels,omitempty"`
	Annotations map[string]string `json:"annotations,omitempty"`
}

// ResourceList specifies CPU and Memory quantities (Kubernetes quantity strings).
type ResourceList struct {
	CPU    string `json:"cpu,omitempty"`
	Memory string `json:"memory,omitempty"`
}

// ResourceRequirements specifies compute resource requests and limits.
type ResourceRequirements struct {
	Requests ResourceList `json:"requests,omitempty"`
	Limits   ResourceList `json:"limits,omitempty"`
}

// TLSConfig configures mutual/server TLS secret references for a cluster.
type TLSConfig struct {
	Enabled       bool   `json:"enabled"`
	CASecretRef   string `json:"caSecretRef,omitempty"`
	CertSecretRef string `json:"certSecretRef,omitempty"`
}

// BackupScheduleSpec configures periodic automated cluster backups.
type BackupScheduleSpec struct {
	// Interval is the minimum duration between scheduled backups.
	Interval time.Duration `json:"interval"`
	// TargetType selects the backup destination ("s3" or "fs").
	TargetType BackupTargetType `json:"targetType"`
	// TargetURI is the destination bucket/path URI (e.g. "s3://bucket/prefix" or "/backups").
	TargetURI string `json:"targetURI"`
	// RetentionCount is the optional number of snapshots to retain (0 = unbounded).
	RetentionCount int32 `json:"retentionCount,omitempty"`
}

// VibeDBClusterSpec defines the desired state of a VibeDB cluster.
type VibeDBClusterSpec struct {
	Name           string                 `json:"name"`
	Namespace      string                 `json:"namespace"`
	Replicas       int32                  `json:"replicas"`
	Image          string                 `json:"image"`
	Version        clusterversion.Version `json:"version"`
	StorageSizeGiB int32                  `json:"storageSizeGiB"`
	Resources      ResourceRequirements   `json:"resources,omitempty"`
	TLS            TLSConfig              `json:"tls,omitempty"`
	MetricsPort    int32                  `json:"metricsPort"`
	PGWirePort     int32                  `json:"pgWirePort"`
	BackupSchedule *BackupScheduleSpec    `json:"backupSchedule,omitempty"`
	MaxUnavailable int32                  `json:"maxUnavailable"`
}

// Condition describes one aspect of a VibeDBCluster's observed state.
type Condition struct {
	Type               ConditionType   `json:"type"`
	Status             ConditionStatus `json:"status"`
	Reason             string          `json:"reason,omitempty"`
	Message            string          `json:"message,omitempty"`
	LastTransitionTime time.Time       `json:"lastTransitionTime,omitempty"`
}

// NodeStatus reports the observed state of a single StatefulSet pod.
type NodeStatus struct {
	PodName      string                 `json:"podName"`
	Ordinal      int32                  `json:"ordinal"`
	Image        string                 `json:"image"`
	Version      clusterversion.Version `json:"version,omitempty"`
	Ready        bool                   `json:"ready"`
	Drained      bool                   `json:"drained,omitempty"`
	QuorumMember bool                   `json:"quorumMember"`
	Message      string                 `json:"message,omitempty"`
}

// VibeDBClusterStatus defines the observed state of a VibeDBCluster.
type VibeDBClusterStatus struct {
	Phase              ClusterPhase           `json:"phase"`
	ObservedGeneration int64                  `json:"observedGeneration"`
	ReadyReplicas      int32                  `json:"readyReplicas"`
	CurrentVersion     clusterversion.Version `json:"currentVersion,omitempty"`
	LastBackupTime     time.Time              `json:"lastBackupTime,omitempty"`
	Conditions         []Condition            `json:"conditions,omitempty"`
	NodeStatuses       []NodeStatus           `json:"nodeStatuses,omitempty"`
}

// VibeDBCluster is the top-level Kubernetes Custom Resource for VibeDB.
type VibeDBCluster struct {
	APIVersion string              `json:"apiVersion"`
	Kind       string              `json:"kind"`
	Metadata   ObjectMeta          `json:"metadata"`
	Spec       VibeDBClusterSpec   `json:"spec"`
	Status     VibeDBClusterStatus `json:"status,omitempty"`
}

// QuorumSize returns the strict majority required for Raft quorum with n voters.
func QuorumSize(replicas int32) int32 {
	if replicas <= 0 {
		return 0
	}
	return replicas/2 + 1
}

// QuorumMaxUnavailable returns the maximum number of nodes that can be
// simultaneously unavailable without losing Raft quorum: (replicas - 1) / 2.
func QuorumMaxUnavailable(replicas int32) int32 {
	if replicas <= 1 {
		return 0
	}
	return (replicas - 1) / 2
}

// QuorumMinAvailable returns the PodDisruptionBudget minAvailable value that
// honors maxUnavailable while never permitting Raft quorum loss.
func QuorumMinAvailable(replicas, maxUnavailable int32) int32 {
	if replicas <= 0 {
		return 0
	}
	if maxUnavailable <= 0 {
		maxUnavailable = DefaultMaxUnavailable
	}
	quorum := QuorumSize(replicas)
	budgetMin := replicas - maxUnavailable
	if budgetMin < quorum {
		return quorum
	}
	return budgetMin
}

// WithDefaults returns a copy of spec with zero-valued optional fields set to
// safe production defaults.
func (s VibeDBClusterSpec) WithDefaults() VibeDBClusterSpec {
	out := s
	if out.Namespace == "" {
		out.Namespace = "default"
	}
	if out.StorageSizeGiB == 0 {
		out.StorageSizeGiB = DefaultStorageSizeGiB
	}
	if out.PGWirePort == 0 {
		out.PGWirePort = DefaultPGWirePort
	}
	if out.MetricsPort == 0 {
		out.MetricsPort = DefaultMetricsPort
	}
	if out.MaxUnavailable == 0 {
		out.MaxUnavailable = DefaultMaxUnavailable
	}
	return out
}

// Validate checks all invariants of a VibeDBClusterSpec.
func (s VibeDBClusterSpec) Validate() error {
	if !isValidDNSLabel(s.Name) {
		return fmt.Errorf("%w: invalid name %q", ErrInvalidSpec, s.Name)
	}
	if !isValidDNSLabel(s.Namespace) {
		return fmt.Errorf("%w: invalid namespace %q", ErrInvalidSpec, s.Namespace)
	}
	if s.Replicas < MinRF3Replicas {
		return fmt.Errorf("%w: got %d", ErrMinReplicasViolation, s.Replicas)
	}
	if !isValidImageRef(s.Image) {
		return fmt.Errorf("%w: invalid image %q", ErrInvalidSpec, s.Image)
	}
	if !s.Version.Valid() {
		return fmt.Errorf("%w: invalid cluster version %s", ErrInvalidSpec, s.Version)
	}
	if s.StorageSizeGiB <= 0 {
		return fmt.Errorf("%w: storageSizeGiB must be positive, got %d", ErrInvalidSpec, s.StorageSizeGiB)
	}
	if s.PGWirePort <= 0 || s.PGWirePort > 65535 {
		return fmt.Errorf("%w: invalid pgWirePort %d", ErrInvalidSpec, s.PGWirePort)
	}
	if s.MetricsPort <= 0 || s.MetricsPort > 65535 {
		return fmt.Errorf("%w: invalid metricsPort %d", ErrInvalidSpec, s.MetricsPort)
	}
	if s.PGWirePort == s.MetricsPort || s.PGWirePort == DefaultRaftPort || s.MetricsPort == DefaultRaftPort {
		return fmt.Errorf("%w: ports must be distinct (pgwire=%d, metrics=%d, raft=%d)",
			ErrInvalidSpec, s.PGWirePort, s.MetricsPort, DefaultRaftPort)
	}
	maxAllowed := QuorumMaxUnavailable(s.Replicas)
	if s.MaxUnavailable < 1 || s.MaxUnavailable > maxAllowed {
		return fmt.Errorf("%w: maxUnavailable=%d exceeds quorum limit %d for %d replicas",
			ErrQuorumBudgetViolation, s.MaxUnavailable, maxAllowed, s.Replicas)
	}
	if s.TLS.Enabled {
		if !isValidDNSLabel(s.TLS.CASecretRef) {
			return fmt.Errorf("%w: invalid tls.caSecretRef %q", ErrInvalidSpec, s.TLS.CASecretRef)
		}
		if !isValidDNSLabel(s.TLS.CertSecretRef) {
			return fmt.Errorf("%w: invalid tls.certSecretRef %q", ErrInvalidSpec, s.TLS.CertSecretRef)
		}
	}
	if s.BackupSchedule != nil {
		if s.BackupSchedule.Interval < 0 {
			return fmt.Errorf("%w: backupSchedule.interval must be non-negative", ErrInvalidSpec)
		}
		if s.BackupSchedule.RetentionCount < 0 {
			return fmt.Errorf("%w: backupSchedule.retentionCount must be non-negative", ErrInvalidSpec)
		}
		if s.BackupSchedule.Interval > 0 {
			if s.BackupSchedule.TargetType != BackupTargetS3 && s.BackupSchedule.TargetType != BackupTargetFS {
				return fmt.Errorf("%w: unsupported backupSchedule.targetType %q", ErrInvalidSpec, s.BackupSchedule.TargetType)
			}
			if s.BackupSchedule.TargetURI == "" {
				return fmt.Errorf("%w: backupSchedule.targetURI is required", ErrInvalidSpec)
			}
		}
	}
	return nil
}

// MarshalClusterJSON encodes a VibeDBCluster using vibejson (zero encoding/json).
func MarshalClusterJSON(cluster *VibeDBCluster) ([]byte, error) {
	if cluster == nil {
		return nil, fmt.Errorf("%w: nil cluster", ErrInvalidSpec)
	}
	return vibejson.Marshal(cluster)
}

// MarshalClusterJSONIndent encodes a VibeDBCluster as indented JSON via vibejson.
func MarshalClusterJSONIndent(cluster *VibeDBCluster, prefix, indent string) ([]byte, error) {
	raw, err := MarshalClusterJSON(cluster)
	if err != nil {
		return nil, err
	}
	return vibejson.Indent(raw, prefix, indent)
}

// UnmarshalClusterJSON decodes a VibeDBCluster using vibejson (zero encoding/json).
func UnmarshalClusterJSON(data []byte) (*VibeDBCluster, error) {
	var cluster VibeDBCluster
	if err := vibejson.Unmarshal(data, &cluster); err != nil {
		return nil, err
	}
	return &cluster, nil
}

// isValidDNSLabel validates an RFC 1123 DNS label (1..63 lowercase alnum or '-').
func isValidDNSLabel(s string) bool {
	if len(s) == 0 || len(s) > 63 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		isAlnum := (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')
		if !isAlnum && c != '-' {
			return false
		}
		if (i == 0 || i == len(s)-1) && c == '-' {
			return false
		}
	}
	return true
}

// isValidImageRef performs lightweight, allocation-free container image validation.
func isValidImageRef(s string) bool {
	if len(s) == 0 {
		return false
	}
	c0 := s[0]
	if !((c0 >= 'a' && c0 <= 'z') || (c0 >= 'A' && c0 <= 'Z') || (c0 >= '0' && c0 <= '9')) {
		return false
	}
	for i := 1; i < len(s); i++ {
		c := s[i]
		ok := (c >= 'a' && c <= 'z') ||
			(c >= 'A' && c <= 'Z') ||
			(c >= '0' && c <= '9') ||
			c == '.' || c == '_' || c == '/' || c == '@' || c == ':' || c == '-'
		if !ok {
			return false
		}
	}
	return true
}
