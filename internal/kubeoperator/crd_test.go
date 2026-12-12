package kubeoperator

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestCRDManifestYAMLSchemaAndStructure(t *testing.T) {
	path := filepath.Join("..", "..", "deploy", "kubernetes", "crd-vibedbcluster.yaml")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read CRD yaml: %v", err)
	}
	content := string(raw)
	if strings.Contains(content, "\t") || strings.Contains(content, "\r") {
		t.Fatal("CRD YAML must not contain tabs or CR line endings")
	}

	// Validate top-level CRD identity, subresources, printer columns, and OpenAPI v3 schema fields.
	requiredSnippets := []string{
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
		// Spec fields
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
		// Status fields & enums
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
		"- Upgrading",
		"- BackupHealthy",
		"- TLSCertsValid",
	}
	for _, want := range requiredSnippets {
		if !strings.Contains(content, want) {
			t.Errorf("CRD YAML missing required schema entry %q", want)
		}
	}

	// Structural indentation verification: every indented line uses 2-space increments.
	for lineNum, line := range strings.Split(content, "\n") {
		if strings.TrimSpace(line) == "" || strings.HasPrefix(strings.TrimSpace(line), "#") {
			continue
		}
		leading := len(line) - len(strings.TrimLeft(line, " "))
		if leading%2 != 0 {
			t.Errorf("CRD YAML line %d has odd indentation (%d spaces): %q", lineNum+1, leading, line)
		}
	}
}

func TestOperatorDeploymentManifestYAML(t *testing.T) {
	path := filepath.Join("..", "..", "deploy", "kubernetes", "operator.yaml")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read operator yaml: %v", err)
	}
	content := string(raw)
	if strings.Contains(content, "\t") || strings.Contains(content, "\r") {
		t.Fatal("operator YAML must not contain tabs or CR line endings")
	}

	docs := strings.Split(content, "\n---\n")
	if len(docs) != 6 {
		t.Fatalf("expected 6 YAML documents in operator.yaml (Namespace, SA, ClusterRole, ClusterRoleBinding, Service, Deployment), got %d", len(docs))
	}

	requiredSnippets := []string{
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
	}
	for _, want := range requiredSnippets {
		if !strings.Contains(content, want) {
			t.Errorf("operator.yaml missing required entry %q", want)
		}
	}
}

func TestVibeDBClusterDefaultsValidationAndQuorumGuards(t *testing.T) {
	cl := &VibeDBCluster{
		Metadata: ObjectMeta{Name: "prod-db", Namespace: "vibedb", Generation: 1},
		Spec: VibeDBClusterSpec{
			Image: "ghcr.io/thesyncim/vibedb:v1.2.3",
		},
	}
	cl.ApplyDefaults()
	if err := cl.Validate(); err != nil {
		t.Fatalf("unexpected validation error: %v", err)
	}
	if cl.APIVersion != CRDAPIVersion || cl.Kind != CRDKind {
		t.Fatalf("defaults missed TypeMeta: %+v", cl.TypeMeta)
	}
	if cl.Spec.Shards.Replicas != 3 || cl.Spec.Shards.StorageSize != "20Gi" {
		t.Fatalf("unexpected shard defaults: %+v", cl.Spec.Shards)
	}
	if cl.Spec.Gateways.Replicas != 2 || cl.Spec.Gateways.ServiceType != "ClusterIP" {
		t.Fatalf("unexpected gateway defaults: %+v", cl.Spec.Gateways)
	}
	if cl.MinQuorum() != 2 {
		t.Fatalf("expected MinQuorum(3)=2, got %d", cl.MinQuorum())
	}
	if cl.EffectiveMaxUnavailable() != 1 {
		t.Fatalf("expected EffectiveMaxUnavailable=1, got %d", cl.EffectiveMaxUnavailable())
	}
	if !cl.VerifyQuorumBeforeRoll() {
		t.Fatal("expected VerifyQuorumBeforeRoll default true")
	}

	// Quorum guard clamps excessive maxUnavailable.
	cl.Spec.Shards.Replicas = 3
	cl.Spec.UpgradePolicy.MaxUnavailable = int32Ptr(3)
	if got := cl.EffectiveMaxUnavailable(); got != 1 {
		t.Fatalf("3-shard maxUnavailable=3 should clamp to 1, got %d", got)
	}
	cl.Spec.Shards.Replicas = 5
	cl.Spec.UpgradePolicy.MaxUnavailable = int32Ptr(4)
	if got := cl.EffectiveMaxUnavailable(); got != 2 {
		t.Fatalf("5-shard maxUnavailable=4 should clamp to 2 (preserving quorum 3), got %d", got)
	}
	if cl.MinQuorum() != 3 {
		t.Fatalf("expected MinQuorum(5)=3, got %d", cl.MinQuorum())
	}

	// JSON round-trip.
	raw, err := json.Marshal(cl)
	if err != nil {
		t.Fatalf("marshal VibeDBCluster: %v", err)
	}
	var roundTripped VibeDBCluster
	if err := json.Unmarshal(raw, &roundTripped); err != nil {
		t.Fatalf("unmarshal VibeDBCluster: %v", err)
	}
	if roundTripped.Spec.Image != cl.Spec.Image || roundTripped.Spec.Shards.Replicas != 5 {
		t.Fatalf("JSON round-trip mismatch: %+v", roundTripped)
	}

	// Condition transition time preservation.
	t0 := time.Date(2026, 5, 1, 10, 0, 0, 0, time.UTC)
	t1 := t0.Add(5 * time.Minute)
	t2 := t1.Add(5 * time.Minute)
	cl.Status.SetCondition(Condition{Type: ConditionReady, Status: ConditionTrue, Reason: "Init"}, t0)
	cl.Status.SetCondition(Condition{Type: ConditionReady, Status: ConditionTrue, Reason: "StillReady"}, t1)
	cond, ok := cl.Status.GetCondition(ConditionReady)
	if !ok || !cond.LastTransitionTime.Equal(t0) || cond.Reason != "StillReady" {
		t.Fatalf("expected LastTransitionTime preserved at t0, got %+v", cond)
	}
	cl.Status.SetCondition(Condition{Type: ConditionReady, Status: ConditionFalse, Reason: "Degraded"}, t2)
	cond, _ = cl.Status.GetCondition(ConditionReady)
	if !cond.LastTransitionTime.Equal(t2) {
		t.Fatalf("expected LastTransitionTime updated on status flip to t2, got %+v", cond)
	}
}

func TestVibeDBClusterValidationRejectsMalformedSpecs(t *testing.T) {
	base := func() *VibeDBCluster {
		c := &VibeDBCluster{
			Metadata: ObjectMeta{Name: "test-cluster", Namespace: "vibedb"},
			Spec:     VibeDBClusterSpec{Image: "vibedb:v1.0.0"},
		}
		c.ApplyDefaults()
		return c
	}

	cases := []struct {
		name   string
		mutate func(*VibeDBCluster)
	}{
		{"bad name", func(c *VibeDBCluster) { c.Metadata.Name = "Bad_Name" }},
		{"bad namespace", func(c *VibeDBCluster) { c.Metadata.Namespace = "" }},
		{"empty image", func(c *VibeDBCluster) { c.Spec.Image = "" }},
		{"image injection", func(c *VibeDBCluster) { c.Spec.Image = "vibedb:v1\nkind: Secret" }},
		{"bad storage quantity", func(c *VibeDBCluster) { c.Spec.Shards.StorageSize = "twenty-gigs" }},
		{"negative memory budget", func(c *VibeDBCluster) { c.Spec.Shards.MemoryBudgetBytes = -1 }},
		{"invalid service type", func(c *VibeDBCluster) { c.Spec.Gateways.ServiceType = "ExternalName" }},
		{"bad rotation interval", func(c *VibeDBCluster) { c.Spec.TLS.RotationInterval = "not-a-duration" }},
		{"bad drain timeout", func(c *VibeDBCluster) { c.Spec.UpgradePolicy.DrainTimeout = "-5s" }},
		{"backup bad schedule", func(c *VibeDBCluster) {
			c.Spec.Backup = BackupSpec{Enabled: true, Schedule: "0 2 *", RepositoryURI: "s3://bucket/path", RetentionDays: 7}
		}},
		{"backup bad uri", func(c *VibeDBCluster) {
			c.Spec.Backup = BackupSpec{Enabled: true, Schedule: "0 2 * * *", RepositoryURI: "not-a-uri", RetentionDays: 7}
		}},
		{"restore missing source", func(c *VibeDBCluster) {
			c.Spec.Restore = &RestoreSpec{}
		}},
		{"restore invalid pitr", func(c *VibeDBCluster) {
			c.Spec.Restore = &RestoreSpec{BackupURI: "s3://bucket/b1", PointInTime: "yesterday"}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := base()
			tc.mutate(c)
			if err := c.Validate(); err == nil {
				t.Fatalf("expected validation failure for %s", tc.name)
			}
		})
	}
}
