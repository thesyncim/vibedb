package kubeoperator

import (
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
)

var (
	// ErrInvalidCRDManifest reports that crd-vibedbcluster.yaml fails schema or formatting checks.
	ErrInvalidCRDManifest = errors.New("kubeoperator: invalid VibeDBCluster CRD manifest")
	// ErrInvalidOperatorManifest reports that operator.yaml fails RBAC, probe, or hardening checks.
	ErrInvalidOperatorManifest = errors.New("kubeoperator: invalid operator deployment manifest")
)

// ValidateCRDManifest verifies deploy/kubernetes/crd-vibedbcluster.yaml
// retains the canonical vibedb.io/v1alpha1 CRD identity, status subresource,
// printer columns, OpenAPI v3 schema fields, and strict 2-space YAML hygiene.
func ValidateCRDManifest(raw []byte) error {
	return validateYAMLManifest(raw, ErrInvalidCRDManifest, 0, "schema entry", []string{
		"apiVersion: apiextensions.k8s.io/v1",
		"kind: CustomResourceDefinition",
		"name: vibedbclusters.vibedb.io",
		"group: vibedb.io",
		"kind: VibeDBCluster",
		"plural: vibedbclusters",
		"singular: vibedbcluster",
		"- vdb",
		"scope: Namespaced",
		"- name: v1alpha1",
		"subresources:",
		"status: {}",
		"openAPIV3Schema:",
		"image:",
		"paused:",
		"shards:",
		"storageSize:",
		"storageClassName:",
		"memoryBudgetBytes:",
		"gateways:",
		"serviceType:",
		"tls:",
		"secretName:",
		"rotationInterval:",
		"backup:",
		"schedule:",
		"repositoryURI:",
		"retentionDays:",
		"restore:",
		"backupURI:",
		"pointInTime:",
		"upgradePolicy:",
		"maxUnavailable:",
		"drainTimeout:",
		"verifyQuorumBeforeRoll:",
		"readinessTimeout:",
		"observedGeneration:",
		"readyShards:",
		"readyGateways:",
		"currentImage:",
		"activeVersion:",
		"lastBackupTime:",
		"conditions:",
		"- Pending",
		"- Bootstrapping",
		"- Running",
		"- Upgrading",
		"- Scaling",
		"- Restoring",
		"- Degraded",
		"- Ready",
		"- QuorumHealthy",
		"- BackupHealthy",
		"- TLSCertsValid",
	})
}

// ValidateOperatorManifest verifies deploy/kubernetes/operator.yaml contains
// all 6 required resources (Namespace, ServiceAccount, ClusterRole,
// ClusterRoleBinding, Service, Deployment), RBAC rules, hardened security
// context, and liveness/readiness probes.
func ValidateOperatorManifest(raw []byte) error {
	return validateYAMLManifest(raw, ErrInvalidOperatorManifest, 6, "entry", []string{
		"kind: Namespace",
		"name: vibedb-system",
		"kind: ServiceAccount",
		"kind: ClusterRole",
		"kind: ClusterRoleBinding",
		"kind: Service",
		"kind: Deployment",
		"- vibedbclusters",
		"- vibedbclusters/status",
		"- vibedbclusters/finalizers",
		"- statefulsets",
		"- deployments",
		"- poddisruptionbudgets",
		"- cronjobs",
		"- leases",
		"- reconcile",
		"- --in-cluster",
		"- --metrics-addr=:8080",
		"path: /healthz",
		"path: /readyz",
		"runAsNonRoot: true",
		"allowPrivilegeEscalation: false",
		"readOnlyRootFilesystem: true",
		"type: RuntimeDefault",
		"- ALL",
	})
}

func validateYAMLManifest(raw []byte, sentinel error, expectedDocs int, entryLabel string, required []string) error {
	if len(raw) == 0 || len(raw) > MaxManifestBytes {
		return fmt.Errorf("%w: empty or oversized (%d bytes)", sentinel, len(raw))
	}
	content := string(raw)
	if strings.Contains(content, "\t") || strings.Contains(content, "\r") {
		return fmt.Errorf("%w: YAML must not contain tabs or CR line endings", sentinel)
	}
	if expectedDocs > 0 {
		if docs := strings.Split(content, "\n---\n"); len(docs) != expectedDocs {
			return fmt.Errorf("%w: expected %d YAML documents, got %d", sentinel, expectedDocs, len(docs))
		}
	}
	for _, want := range required {
		if !strings.Contains(content, want) {
			return fmt.Errorf("%w: missing required %s %q", sentinel, entryLabel, want)
		}
	}
	for lineNum, line := range strings.Split(content, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") || (expectedDocs > 0 && trimmed == "---") {
			continue
		}
		leading := len(line) - len(strings.TrimLeft(line, " "))
		if leading%2 != 0 {
			return fmt.Errorf("%w: line %d has odd indentation (%d spaces)", sentinel, lineNum+1, leading)
		}
	}
	return nil
}

// ValidateCRDManifestFile reads and validates a CRD YAML file from disk.
func ValidateCRDManifestFile(path string) error {
	raw, err := readManifestFile(path)
	if err != nil {
		return fmt.Errorf("%w: read %q: %v", ErrInvalidCRDManifest, path, err)
	}
	return ValidateCRDManifest(raw)
}

// ValidateOperatorManifestFile reads and validates an operator deployment YAML file from disk.
func ValidateOperatorManifestFile(path string) error {
	raw, err := readManifestFile(path)
	if err != nil {
		return fmt.Errorf("%w: read %q: %v", ErrInvalidOperatorManifest, path, err)
	}
	return ValidateOperatorManifest(raw)
}

func readManifestFile(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	raw, readErr := io.ReadAll(io.LimitReader(f, MaxManifestBytes+1))
	closeErr := f.Close()
	if readErr != nil || closeErr != nil {
		return nil, errors.Join(readErr, closeErr)
	}
	if len(raw) > MaxManifestBytes {
		return nil, fmt.Errorf("manifest exceeds %d bytes", MaxManifestBytes)
	}
	return raw, nil
}
