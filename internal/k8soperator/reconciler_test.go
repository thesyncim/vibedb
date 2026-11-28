package k8soperator

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibedb/internal/clusterversion"
)

// fakeClusterSim is a deterministic, race-safe in-memory simulator of both
// Kubernetes API objects (ClusterClient) and VibeDB node admin (NodeAdmin).
type fakeClusterSim struct {
	mu sync.Mutex

	services map[string]*K8sService
	pdbs     map[string]*K8sPodDisruptionBudget
	stss     map[string]*K8sStatefulSet
	pods     []PodState

	imageVersions        map[string]clusterversion.NodeVersion
	failReadyz           map[string]bool
	autoReadyNewPod      bool
	delayScaleDownDelete bool
	quorumHealthy        bool
	quorumReason         string
	drainErr             error
	backupErr            error

	drainedPods   []string
	upgradedPods  []string
	backupCalls   []BackupScheduleSpec
	applyCount    int
	stsApplyCount int
}

func newFakeClusterSim() *fakeClusterSim {
	return &fakeClusterSim{
		services: make(map[string]*K8sService),
		pdbs:     make(map[string]*K8sPodDisruptionBudget),
		stss:     make(map[string]*K8sStatefulSet),
		imageVersions: map[string]clusterversion.NodeVersion{
			"vibedb:1.0": {
				MinSupported:  clusterversion.V1_0,
				MaxSupported:  clusterversion.V1_1,
				BinaryVersion: clusterversion.V1_0,
			},
			"vibedb:1.1": {
				MinSupported:  clusterversion.V1_0,
				MaxSupported:  clusterversion.V1_1,
				BinaryVersion: clusterversion.V1_1,
			},
			"vibedb:1.0-strict": {
				MinSupported:  clusterversion.V1_0,
				MaxSupported:  clusterversion.V1_0,
				BinaryVersion: clusterversion.V1_0,
			},
		},
		failReadyz:      make(map[string]bool),
		autoReadyNewPod: true,
		quorumHealthy:   true,
	}
}

func keyNS(ns, name string) string { return ns + "/" + name }

func (f *fakeClusterSim) GetService(_ context.Context, ns, name string) (*K8sService, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	svc, ok := f.services[keyNS(ns, name)]
	return svc, ok, nil
}

func (f *fakeClusterSim) ApplyService(_ context.Context, svc *K8sService) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	cp := *svc
	f.services[keyNS(svc.Metadata.Namespace, svc.Metadata.Name)] = &cp
	f.applyCount++
	return nil
}

func (f *fakeClusterSim) GetPodDisruptionBudget(_ context.Context, ns, name string) (*K8sPodDisruptionBudget, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	pdb, ok := f.pdbs[keyNS(ns, name)]
	return pdb, ok, nil
}

func (f *fakeClusterSim) ApplyPodDisruptionBudget(_ context.Context, pdb *K8sPodDisruptionBudget) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	cp := *pdb
	f.pdbs[keyNS(pdb.Metadata.Namespace, pdb.Metadata.Name)] = &cp
	f.applyCount++
	return nil
}

func (f *fakeClusterSim) GetStatefulSet(_ context.Context, ns, name string) (*K8sStatefulSet, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	sts, ok := f.stss[keyNS(ns, name)]
	return sts, ok, nil
}

func (f *fakeClusterSim) ApplyStatefulSet(_ context.Context, sts *K8sStatefulSet) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	cp := *sts
	f.stss[keyNS(sts.Metadata.Namespace, sts.Metadata.Name)] = &cp
	f.applyCount++
	f.stsApplyCount++

	// Synchronize pod count with StatefulSet replicas (OnDelete: existing pods keep their image).
	desired := int(sts.Spec.Replicas)
	img := statefulSetImage(sts)
	if len(f.pods) < desired {
		for ord := len(f.pods); ord < desired; ord++ {
			f.pods = append(f.pods, PodState{
				Name:    PodName(sts.Metadata.Name, int32(ord)),
				Ordinal: int32(ord),
				Image:   img,
				Ready:   f.autoReadyNewPod,
			})
		}
	} else if len(f.pods) > desired && !f.delayScaleDownDelete {
		f.pods = f.pods[:desired]
	}
	return nil
}

func (f *fakeClusterSim) ListPods(_ context.Context, _, _ string) ([]PodState, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]PodState, len(f.pods))
	copy(out, f.pods)
	return out, nil
}

func (f *fakeClusterSim) UpdatePodImage(_ context.Context, _, podName, image string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for i := range f.pods {
		if f.pods[i].Name == podName {
			f.pods[i].Image = image
			f.pods[i].Ready = !f.failReadyz[podName]
			f.upgradedPods = append(f.upgradedPods, podName)
			return nil
		}
	}
	return errors.New("pod not found: " + podName)
}

func (f *fakeClusterSim) CheckReady(_ context.Context, _, podName string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failReadyz[podName] {
		return false, nil
	}
	for i := range f.pods {
		if f.pods[i].Name == podName {
			return f.pods[i].Ready, nil
		}
	}
	return false, errors.New("pod not found")
}

func (f *fakeClusterSim) GetNodeVersion(_ context.Context, _, podName string) (clusterversion.NodeVersion, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for i := range f.pods {
		if f.pods[i].Name == podName {
			if nv, ok := f.imageVersions[f.pods[i].Image]; ok {
				return nv, nil
			}
			return clusterversion.LocalNodeVersion(), nil
		}
	}
	return clusterversion.NodeVersion{}, errors.New("pod not found")
}

func (f *fakeClusterSim) CheckQuorumHealth(_ context.Context, _, _ string) (QuorumHealth, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var ready int32
	for i := range f.pods {
		if f.pods[i].Ready && !f.failReadyz[f.pods[i].Name] {
			ready++
		}
	}
	total := int32(len(f.pods))
	healthy := f.quorumHealthy && total >= MinRF3Replicas && ready >= QuorumSize(total)
	reason := f.quorumReason
	if !healthy && reason == "" {
		reason = "quorum lost"
	}
	leader := ""
	if len(f.pods) > 0 {
		leader = f.pods[0].Name
	}
	return QuorumHealth{
		Healthy:       healthy,
		LeaderPod:     leader,
		HealthyVoters: ready,
		TotalVoters:   total,
		Reason:        reason,
	}, nil
}

func (f *fakeClusterSim) DrainNode(_ context.Context, _, podName string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.drainErr != nil {
		return f.drainErr
	}
	f.drainedPods = append(f.drainedPods, podName)
	return nil
}

func (f *fakeClusterSim) TriggerBackup(_ context.Context, _, _ string, schedule BackupScheduleSpec) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.backupErr != nil {
		return f.backupErr
	}
	f.backupCalls = append(f.backupCalls, schedule)
	return nil
}

func (f *fakeClusterSim) setAllPodsReady(ready bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for i := range f.pods {
		f.pods[i].Ready = ready
	}
}

func (f *fakeClusterSim) setPodReadyzFail(podName string, fail bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if fail {
		f.failReadyz[podName] = true
	} else {
		delete(f.failReadyz, podName)
	}
	for i := range f.pods {
		if f.pods[i].Name == podName {
			f.pods[i].Ready = !fail
		}
	}
}

func baseCluster() *VibeDBCluster {
	return &VibeDBCluster{
		APIVersion: APIVersion,
		Kind:       KindVibeDBCluster,
		Metadata: ObjectMeta{
			Name:       "prod",
			Namespace:  "vibedb",
			Generation: 1,
		},
		Spec: VibeDBClusterSpec{
			Name:           "prod",
			Namespace:      "vibedb",
			Replicas:       3,
			Image:          "vibedb:1.0",
			Version:        clusterversion.V1_0,
			StorageSizeGiB: 50,
			Resources: ResourceRequirements{
				Requests: ResourceList{CPU: "500m", Memory: "1Gi"},
				Limits:   ResourceList{CPU: "2", Memory: "4Gi"},
			},
			TLS: TLSConfig{
				Enabled:       true,
				CASecretRef:   "vibedb-ca",
				CertSecretRef: "vibedb-cert",
			},
			MetricsPort:    9090,
			PGWirePort:     5432,
			MaxUnavailable: 1,
		},
	}
}

func TestCRDSpecValidationAndVibeJSONRoundTrip(t *testing.T) {
	now := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	cluster := baseCluster()
	cluster.Spec.BackupSchedule = &BackupScheduleSpec{
		Interval:       time.Hour,
		TargetType:     BackupTargetS3,
		TargetURI:      "s3://vibedb-backups/prod",
		RetentionCount: 7,
	}
	cluster.Status = VibeDBClusterStatus{
		Phase:              PhaseReady,
		ObservedGeneration: 1,
		ReadyReplicas:      3,
		CurrentVersion:     clusterversion.V1_0,
		LastBackupTime:     now,
		Conditions: []Condition{
			{Type: ConditionReady, Status: ConditionTrue, Reason: "Converged", LastTransitionTime: now},
		},
		NodeStatuses: []NodeStatus{
			{PodName: "prod-0", Ordinal: 0, Image: "vibedb:1.0", Version: clusterversion.V1_0, Ready: true, QuorumMember: true},
		},
	}

	raw, err := MarshalClusterJSON(cluster)
	if err != nil {
		t.Fatalf("MarshalClusterJSON failed: %v", err)
	}
	if !vibejson.Valid(raw) {
		t.Fatalf("MarshalClusterJSON emitted invalid JSON: %s", raw)
	}
	pretty, err := MarshalClusterJSONIndent(cluster, "", "  ")
	if err != nil {
		t.Fatalf("MarshalClusterJSONIndent failed: %v", err)
	}
	if !vibejson.Valid(pretty) {
		t.Fatalf("MarshalClusterJSONIndent emitted invalid JSON")
	}

	decoded, err := UnmarshalClusterJSON(raw)
	if err != nil {
		t.Fatalf("UnmarshalClusterJSON failed: %v", err)
	}
	if decoded.Spec.Name != cluster.Spec.Name ||
		decoded.Spec.Replicas != 3 ||
		decoded.Spec.Version != clusterversion.V1_0 ||
		decoded.Spec.Resources != cluster.Spec.Resources ||
		decoded.Spec.TLS != cluster.Spec.TLS ||
		decoded.Spec.BackupSchedule == nil ||
		decoded.Spec.BackupSchedule.Interval != time.Hour ||
		decoded.Spec.BackupSchedule.TargetType != BackupTargetS3 ||
		decoded.Spec.BackupSchedule.TargetURI != "s3://vibedb-backups/prod" ||
		decoded.Spec.BackupSchedule.RetentionCount != 7 ||
		decoded.Status.Phase != PhaseReady ||
		!decoded.Status.LastBackupTime.Equal(now) ||
		len(decoded.Status.NodeStatuses) != 1 {
		t.Fatalf("round-trip mismatch: got %+v", decoded)
	}

	// CRD YAML & JSON rendering (must declare all spec/status fields for K8s structural schema).
	crdYAML := RenderCRDYAML()
	for _, want := range []string{
		"apiextensions.k8s.io/v1",
		"vibedbclusters.vibedb.io",
		"kind: VibeDBCluster",
		"minimum: 3",
		"resources:",
		"tls:",
		"backupSchedule:",
		"currentVersion:",
		"lastBackupTime:",
		"conditions:",
		"nodeStatuses:",
	} {
		if !strings.Contains(crdYAML, want) {
			t.Fatalf("RenderCRDYAML missing %q", want)
		}
	}
	crdJSON, err := RenderCRDJSON()
	if err != nil {
		t.Fatalf("RenderCRDJSON failed: %v", err)
	}
	if !vibejson.Valid(crdJSON) {
		t.Fatalf("RenderCRDJSON invalid JSON")
	}
	for _, want := range []string{`"resources"`, `"tls"`, `"backupSchedule"`, `"currentVersion"`, `"lastBackupTime"`, `"conditions"`, `"nodeStatuses"`} {
		if !strings.Contains(string(crdJSON), want) {
			t.Fatalf("RenderCRDJSON missing schema field %s", want)
		}
	}

	// Cluster manifests YAML & JSON rendering.
	yamlOut, err := RenderClusterManifestsYAML(cluster.Spec)
	if err != nil {
		t.Fatalf("RenderClusterManifestsYAML failed: %v", err)
	}
	for _, want := range []string{
		"kind: Service",
		"clusterIP: None",
		"kind: PodDisruptionBudget",
		"minAvailable: 2",
		"kind: StatefulSet",
		"type: OnDelete",
		"secretName: vibedb-ca",
		"storage: 50Gi",
	} {
		if !strings.Contains(yamlOut, want) {
			t.Fatalf("RenderClusterManifestsYAML missing %q", want)
		}
	}

	jsonDocs, err := RenderClusterManifestsJSON(cluster.Spec)
	if err != nil {
		t.Fatalf("RenderClusterManifestsJSON failed: %v", err)
	}
	if len(jsonDocs) != 4 {
		t.Fatalf("expected 4 JSON manifests, got %d", len(jsonDocs))
	}
	for i, doc := range jsonDocs {
		if !vibejson.Valid(doc) {
			t.Fatalf("manifest %d invalid JSON", i)
		}
	}
	// Verify StatefulSet JSON matches real Kubernetes apps/v1 schema paths.
	var stsDoc map[string]any
	if err := vibejson.Unmarshal(jsonDocs[3], &stsDoc); err != nil {
		t.Fatalf("unmarshal StatefulSet JSON failed: %v", err)
	}
	stsSpec, ok := stsDoc["spec"].(map[string]any)
	if !ok {
		t.Fatalf("StatefulSet JSON missing spec object")
	}
	if _, legacy := stsSpec["updateStrategyType"]; legacy {
		t.Fatalf("StatefulSet JSON must use spec.updateStrategy.type, not updateStrategyType")
	}
	updStrat, ok := stsSpec["updateStrategy"].(map[string]any)
	if !ok || updStrat["type"] != "OnDelete" {
		t.Fatalf("expected spec.updateStrategy.type=OnDelete, got %+v", stsSpec["updateStrategy"])
	}
	tmpl, ok := stsSpec["template"].(map[string]any)
	if !ok {
		t.Fatalf("StatefulSet JSON missing spec.template")
	}
	podSpec, ok := tmpl["spec"].(map[string]any)
	if !ok {
		t.Fatalf("StatefulSet JSON missing spec.template.spec wrapper")
	}
	if containers, ok := podSpec["containers"].([]any); !ok || len(containers) != 1 {
		t.Fatalf("StatefulSet JSON missing spec.template.spec.containers: %+v", podSpec)
	}
	vcts, ok := stsSpec["volumeClaimTemplates"].([]any)
	if !ok || len(vcts) != 1 {
		t.Fatalf("StatefulSet JSON missing volumeClaimTemplates")
	}
	vct0, _ := vcts[0].(map[string]any)
	vctMeta, _ := vct0["metadata"].(map[string]any)
	vctSpec, _ := vct0["spec"].(map[string]any)
	vctRes, _ := vctSpec["resources"].(map[string]any)
	vctReq, _ := vctRes["requests"].(map[string]any)
	if vctMeta["name"] != "data" || vctReq["storage"] != "50Gi" {
		t.Fatalf("unexpected volumeClaimTemplates[0] schema: %+v", vct0)
	}

	// Validation negative cases.
	badMin := cluster.Spec
	badMin.Replicas = 2
	if err := badMin.Validate(); !errors.Is(err, ErrMinReplicasViolation) {
		t.Fatalf("expected ErrMinReplicasViolation, got %v", err)
	}

	badBudget := cluster.Spec
	badBudget.Replicas = 3
	badBudget.MaxUnavailable = 2 // breaks quorum of 3
	if err := badBudget.Validate(); !errors.Is(err, ErrQuorumBudgetViolation) {
		t.Fatalf("expected ErrQuorumBudgetViolation, got %v", err)
	}

	badPort := cluster.Spec
	badPort.MetricsPort = badPort.PGWirePort
	if err := badPort.Validate(); !errors.Is(err, ErrInvalidSpec) {
		t.Fatalf("expected ErrInvalidSpec for colliding ports, got %v", err)
	}

	badTLS := cluster.Spec
	badTLS.TLS = TLSConfig{Enabled: true, CASecretRef: "INVALID_UPPER"}
	if err := badTLS.Validate(); !errors.Is(err, ErrInvalidSpec) {
		t.Fatalf("expected ErrInvalidSpec for invalid TLS secret, got %v", err)
	}

	badBackup := cluster.Spec
	badBackup.BackupSchedule = &BackupScheduleSpec{Interval: time.Minute, TargetType: "gcs", TargetURI: "gs://bucket"}
	if err := badBackup.Validate(); !errors.Is(err, ErrInvalidSpec) {
		t.Fatalf("expected ErrInvalidSpec for unsupported backup target, got %v", err)
	}
}

func TestReconcileProvisionFresh3NodeCluster(t *testing.T) {
	ctx := context.Background()
	sim := newFakeClusterSim()
	sim.autoReadyNewPod = false // simulate pods starting unready

	rec := NewReconciler(sim, sim)
	rec.Now = func() time.Time { return time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC) }

	cluster := baseCluster()

	// Step 1: Provision Service + Client Service + PDB + StatefulSet.
	res, err := rec.Reconcile(ctx, cluster)
	if err != nil {
		t.Fatalf("Reconcile step 1 failed: %v", err)
	}
	if res.Action != ActionEnsureResources || res.Status.Phase != PhaseProvisioning || !res.Requeue {
		t.Fatalf("unexpected step 1 result: %+v", res)
	}
	if res.Mutations != 4 {
		t.Fatalf("expected 4 mutations (headless svc, client svc, pdb, sts), got %d", res.Mutations)
	}
	cluster.Status = res.Status

	// Verify PDB minAvailable = 2 for RF3.
	pdb, ok, _ := sim.GetPodDisruptionBudget(ctx, "vibedb", PDBName("prod"))
	if !ok || pdb.Spec.MinAvailable != 2 {
		t.Fatalf("expected PDB minAvailable=2, got %+v", pdb)
	}

	// Step 2: Pods still starting (not ready yet).
	res, err = rec.Reconcile(ctx, cluster)
	if err != nil {
		t.Fatalf("Reconcile step 2 failed: %v", err)
	}
	if res.Action != ActionWaitPodsReady || res.Status.Phase != PhaseProvisioning || res.Mutations != 0 {
		t.Fatalf("unexpected step 2 result: %+v", res)
	}
	cluster.Status = res.Status

	// Step 3: Pods become ready -> cluster converges to Ready.
	sim.setAllPodsReady(true)
	res, err = rec.Reconcile(ctx, cluster)
	if err != nil {
		t.Fatalf("Reconcile step 3 failed: %v", err)
	}
	if res.Action != ActionNone || res.Status.Phase != PhaseReady || res.Status.ReadyReplicas != 3 || res.Status.CurrentVersion != clusterversion.V1_0 {
		t.Fatalf("unexpected step 3 result: %+v", res)
	}
	if res.Mutations != 0 {
		t.Fatalf("expected 0 mutations on convergence, got %d", res.Mutations)
	}
	cluster.Status = res.Status

	// Step 4: Idempotent re-reconcile performs 0 mutations.
	applyBefore := sim.applyCount
	res, err = rec.Reconcile(ctx, cluster)
	if err != nil {
		t.Fatalf("Reconcile step 4 failed: %v", err)
	}
	if res.Action != ActionNone || res.Mutations != 0 || sim.applyCount != applyBefore {
		t.Fatalf("converged re-reconcile must perform 0 mutations: res=%+v applyDelta=%d", res, sim.applyCount-applyBefore)
	}
}

func TestReconcileQuorumSafeRollingUpgradeAndHaltRecovery(t *testing.T) {
	ctx := context.Background()
	sim := newFakeClusterSim()
	rec := NewReconciler(sim, sim)
	rec.Now = func() time.Time { return time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC) }

	cluster := baseCluster()
	// Converge initial 3-node cluster at V1_0.
	for i := 0; i < 3; i++ {
		res, err := rec.Reconcile(ctx, cluster)
		if err != nil {
			t.Fatalf("provision reconcile %d failed: %v", i, err)
		}
		cluster.Status = res.Status
	}
	if cluster.Status.Phase != PhaseReady {
		t.Fatalf("expected Ready before upgrade, got %s", cluster.Status.Phase)
	}

	// Pre-flight check: incompatible target version V2_0 must halt with 0 drains.
	badCluster := *cluster
	badCluster.Spec.Image = "vibedb:2.0"
	badCluster.Spec.Version = clusterversion.Version{Major: 2, Minor: 0}
	res, err := rec.Reconcile(ctx, &badCluster)
	if !errors.Is(err, ErrVersionIncompatible) {
		t.Fatalf("expected ErrVersionIncompatible for V2_0, got %v", err)
	}
	if res.Action != ActionHaltDegraded || res.Status.Phase != PhaseDegraded || len(sim.drainedPods) != 0 {
		t.Fatalf("incompatible upgrade must halt without draining: res=%+v drained=%v", res, sim.drainedPods)
	}

	// Start valid rolling upgrade V1_0 -> V1_1.
	cluster.Metadata.Generation++
	cluster.Spec.Image = "vibedb:1.1"
	cluster.Spec.Version = clusterversion.V1_1

	// Reconcile 1: drains and upgrades ONLY prod-2 (highest ordinal).
	res, err = rec.Reconcile(ctx, cluster)
	if err != nil {
		t.Fatalf("upgrade step 1 failed: %v", err)
	}
	if res.Action != ActionUpgradePod || res.TargetPod != "prod-2" || res.Status.Phase != PhaseUpgrading {
		t.Fatalf("expected upgrade of prod-2, got %+v", res)
	}
	if len(sim.drainedPods) != 1 || sim.drainedPods[0] != "prod-2" {
		t.Fatalf("expected only prod-2 drained, got %v", sim.drainedPods)
	}
	cluster.Status = res.Status

	// Inject /readyz failure on prod-2 -> reconciler MUST halt and set Degraded!
	sim.setPodReadyzFail("prod-2", true)
	res, err = rec.Reconcile(ctx, cluster)
	if err != nil {
		t.Fatalf("degraded reconcile returned unexpected error: %v", err)
	}
	if res.Action != ActionHaltDegraded || res.Status.Phase != PhaseDegraded || res.TargetPod != "prod-2" {
		t.Fatalf("expected ActionHaltDegraded on prod-2 failure, got %+v", res)
	}
	if len(sim.drainedPods) != 1 {
		t.Fatalf("must not drain another pod while prod-2 is degraded, drained=%v", sim.drainedPods)
	}
	hasDegradedTrue := false
	for _, c := range res.Status.Conditions {
		if c.Type == ConditionDegraded && c.Status == ConditionTrue {
			hasDegradedTrue = true
		}
	}
	if !hasDegradedTrue {
		t.Fatalf("expected Degraded=True condition, got %+v", res.Status.Conditions)
	}
	cluster.Status = res.Status

	// Recover prod-2 -> reconciler resumes with prod-1, then prod-0, then Ready!
	sim.setPodReadyzFail("prod-2", false)

	res, err = rec.Reconcile(ctx, cluster)
	if err != nil {
		t.Fatalf("upgrade step 2 (prod-1) failed: %v", err)
	}
	if res.Action != ActionUpgradePod || res.TargetPod != "prod-1" || res.Status.Phase != PhaseUpgrading {
		t.Fatalf("expected upgrade of prod-1, got %+v", res)
	}
	cluster.Status = res.Status

	res, err = rec.Reconcile(ctx, cluster)
	if err != nil {
		t.Fatalf("upgrade step 3 (prod-0) failed: %v", err)
	}
	if res.Action != ActionUpgradePod || res.TargetPod != "prod-0" || res.Status.Phase != PhaseUpgrading {
		t.Fatalf("expected upgrade of prod-0, got %+v", res)
	}
	cluster.Status = res.Status

	// Final reconcile converges to Ready at V1_1 with 0 mutations.
	res, err = rec.Reconcile(ctx, cluster)
	if err != nil {
		t.Fatalf("final upgrade convergence failed: %v", err)
	}
	if res.Action != ActionNone || res.Status.Phase != PhaseReady || res.Status.CurrentVersion != clusterversion.V1_1 || res.Mutations != 0 {
		t.Fatalf("expected Ready at V1_1 with 0 mutations, got %+v", res)
	}
	wantOrder := []string{"prod-2", "prod-1", "prod-0"}
	if len(sim.drainedPods) != len(wantOrder) {
		t.Fatalf("unexpected drain count: got %v, want %v", sim.drainedPods, wantOrder)
	}
	for i := range wantOrder {
		if sim.drainedPods[i] != wantOrder[i] {
			t.Fatalf("drain order mismatch at %d: got %v, want %v", i, sim.drainedPods, wantOrder)
		}
	}

	// Verify downgrade V1_1 -> V1_0 is rejected after cluster reached V1_1.
	cluster.Status = res.Status
	downgradeCluster := *cluster
	downgradeCluster.Spec.Image = "vibedb:1.0"
	downgradeCluster.Spec.Version = clusterversion.V1_0
	res, err = rec.Reconcile(ctx, &downgradeCluster)
	if !errors.Is(err, ErrVersionIncompatible) {
		t.Fatalf("expected ErrVersionIncompatible on downgrade, got %v", err)
	}
	if res.Action != ActionHaltDegraded {
		t.Fatalf("expected ActionHaltDegraded on downgrade, got %+v", res)
	}
}

func TestReconcileQuorumSafeScaleOutAndScaleIn(t *testing.T) {
	ctx := context.Background()
	sim := newFakeClusterSim()
	rec := NewReconciler(sim, sim)
	rec.Now = func() time.Time { return time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC) }

	cluster := baseCluster()
	for i := 0; i < 3; i++ {
		res, err := rec.Reconcile(ctx, cluster)
		if err != nil {
			t.Fatalf("provision %d failed: %v", i, err)
		}
		cluster.Status = res.Status
	}

	// Scale-out 3 -> 5.
	cluster.Metadata.Generation++
	cluster.Spec.Replicas = 5
	res, err := rec.Reconcile(ctx, cluster)
	if err != nil {
		t.Fatalf("scale-out failed: %v", err)
	}
	if res.Action != ActionScaleUp || res.Status.Phase != PhaseScalingUp {
		t.Fatalf("expected ActionScaleUp, got %+v", res)
	}
	cluster.Status = res.Status

	// Next reconcile sees 5 ready pods, updates PDB minAvailable to 4, and converges to Ready.
	res, err = rec.Reconcile(ctx, cluster)
	if err != nil {
		t.Fatalf("scale-out converge failed: %v", err)
	}
	if res.Status.Phase != PhaseReady || res.Status.ReadyReplicas != 5 {
		t.Fatalf("expected 5 ready replicas, got %+v", res)
	}
	pdb, _, _ := sim.GetPodDisruptionBudget(ctx, "vibedb", PDBName("prod"))
	if pdb.Spec.MinAvailable != 4 {
		t.Fatalf("expected PDB minAvailable=4 for 5 replicas, got %d", pdb.Spec.MinAvailable)
	}
	cluster.Status = res.Status

	// Scale-in 5 -> 3 (one pod drained and removed per reconcile: prod-4, then prod-3).
	cluster.Metadata.Generation++
	cluster.Spec.Replicas = 3

	res, err = rec.Reconcile(ctx, cluster)
	if err != nil {
		t.Fatalf("scale-in step 1 failed: %v", err)
	}
	if res.Action != ActionScaleDown || res.TargetPod != "prod-4" || res.Status.Phase != PhaseScalingDown {
		t.Fatalf("expected ActionScaleDown on prod-4, got %+v", res)
	}
	pdb, _, _ = sim.GetPodDisruptionBudget(ctx, "vibedb", PDBName("prod"))
	if pdb.Spec.MinAvailable != 3 {
		t.Fatalf("expected PDB minAvailable=3 after shrinking to 4, got %d", pdb.Spec.MinAvailable)
	}
	cluster.Status = res.Status

	res, err = rec.Reconcile(ctx, cluster)
	if err != nil {
		t.Fatalf("scale-in step 2 failed: %v", err)
	}
	if res.Action != ActionScaleDown || res.TargetPod != "prod-3" || res.Status.Phase != PhaseScalingDown {
		t.Fatalf("expected ActionScaleDown on prod-3, got %+v", res)
	}
	pdb, _, _ = sim.GetPodDisruptionBudget(ctx, "vibedb", PDBName("prod"))
	if pdb.Spec.MinAvailable != 2 {
		t.Fatalf("expected PDB minAvailable=2 after shrinking to 3, got %d", pdb.Spec.MinAvailable)
	}
	cluster.Status = res.Status

	res, err = rec.Reconcile(ctx, cluster)
	if err != nil {
		t.Fatalf("scale-in converge failed: %v", err)
	}
	if res.Action != ActionNone || res.Status.Phase != PhaseReady || res.Status.ReadyReplicas != 3 || res.Mutations != 0 {
		t.Fatalf("expected converged 3-node Ready cluster, got %+v", res)
	}
	if len(sim.drainedPods) != 2 || sim.drainedPods[0] != "prod-4" || sim.drainedPods[1] != "prod-3" {
		t.Fatalf("expected drain order [prod-4 prod-3], got %v", sim.drainedPods)
	}
	cluster.Status = res.Status

	// Refuse scale-in below RF3 (3 -> 2).
	drainsBefore := len(sim.drainedPods)
	cluster.Metadata.Generation++
	cluster.Spec.Replicas = 2
	res, err = rec.Reconcile(ctx, cluster)
	if !errors.Is(err, ErrMinReplicasViolation) {
		t.Fatalf("expected ErrMinReplicasViolation for replicas=2, got %v", err)
	}
	if res.Action != ActionRejectInvalidSpec || res.Status.Phase != PhaseDegraded {
		t.Fatalf("expected ActionRejectInvalidSpec, got %+v", res)
	}
	if len(sim.drainedPods) != drainsBefore {
		t.Fatalf("must not drain any pod when rejecting replicas < 3")
	}
	sts, _, _ := sim.GetStatefulSet(ctx, "vibedb", StatefulSetName("prod"))
	if sts.Spec.Replicas != 3 {
		t.Fatalf("StatefulSet must stay at 3 replicas, got %d", sts.Spec.Replicas)
	}
}

func TestReconcileScheduledBackupAndIdempotency(t *testing.T) {
	ctx := context.Background()
	sim := newFakeClusterSim()
	now := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)

	rec := NewReconciler(sim, sim)
	rec.Now = func() time.Time { return now }

	cluster := baseCluster()
	cluster.Spec.BackupSchedule = &BackupScheduleSpec{
		Interval:       time.Hour,
		TargetType:     BackupTargetS3,
		TargetURI:      "s3://vibedb-backups/prod",
		RetentionCount: 14,
	}

	// Step 1: Provision resources (should NOT trigger backup while provisioning).
	res, err := rec.Reconcile(ctx, cluster)
	if err != nil {
		t.Fatalf("provision failed: %v", err)
	}
	if len(sim.backupCalls) != 0 {
		t.Fatalf("must not trigger backup during provisioning")
	}
	cluster.Status = res.Status

	// Step 2: Cluster becomes Ready and triggers initial backup.
	res, err = rec.Reconcile(ctx, cluster)
	if err != nil {
		t.Fatalf("first ready reconcile failed: %v", err)
	}
	if res.Action != ActionTriggerBackup || res.Status.Phase != PhaseReady || !res.Status.LastBackupTime.Equal(now) {
		t.Fatalf("expected initial backup trigger, got %+v", res)
	}
	if len(sim.backupCalls) != 1 {
		t.Fatalf("expected 1 backup call, got %d", len(sim.backupCalls))
	}
	cluster.Status = res.Status

	// Step 3: 30 minutes later -> idempotent, 0 mutations, no extra backup.
	now = now.Add(30 * time.Minute)
	res, err = rec.Reconcile(ctx, cluster)
	if err != nil {
		t.Fatalf("mid-interval reconcile failed: %v", err)
	}
	if res.Action != ActionNone || res.Mutations != 0 || len(sim.backupCalls) != 1 {
		t.Fatalf("expected 0 mutations before interval elapses, got res=%+v backups=%d", res, len(sim.backupCalls))
	}
	if res.RequeueAfter != 30*time.Minute {
		t.Fatalf("expected RequeueAfter=30m, got %v", res.RequeueAfter)
	}
	cluster.Status = res.Status

	// Step 4: Full 60 minutes elapsed -> triggers 2nd backup.
	now = now.Add(30 * time.Minute)
	res, err = rec.Reconcile(ctx, cluster)
	if err != nil {
		t.Fatalf("due backup reconcile failed: %v", err)
	}
	if res.Action != ActionTriggerBackup || len(sim.backupCalls) != 2 || !res.Status.LastBackupTime.Equal(now) {
		t.Fatalf("expected 2nd backup trigger, got res=%+v backups=%d", res, len(sim.backupCalls))
	}
	cluster.Status = res.Status

	// Step 5: Immediate re-reconcile -> 0 mutations.
	res, err = rec.Reconcile(ctx, cluster)
	if err != nil {
		t.Fatalf("post-backup reconcile failed: %v", err)
	}
	if res.Action != ActionNone || res.Mutations != 0 || len(sim.backupCalls) != 2 {
		t.Fatalf("expected 0 mutations immediately after backup, got %+v", res)
	}
}

func TestReconcileCrashRestartIdempotencyMidUpgrade(t *testing.T) {
	ctx := context.Background()
	sim := newFakeClusterSim()
	fixedNow := func() time.Time { return time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC) }

	rec1 := NewReconciler(sim, sim)
	rec1.Now = fixedNow

	cluster := baseCluster()
	for i := 0; i < 3; i++ {
		res, err := rec1.Reconcile(ctx, cluster)
		if err != nil {
			t.Fatalf("provision %d failed: %v", i, err)
		}
		cluster.Status = res.Status
	}

	// Begin rolling upgrade V1_0 -> V1_1 with controller instance #1.
	cluster.Metadata.Generation++
	cluster.Spec.Image = "vibedb:1.1"
	cluster.Spec.Version = clusterversion.V1_1

	res, err := rec1.Reconcile(ctx, cluster)
	if err != nil {
		t.Fatalf("rec1 upgrade prod-2 failed: %v", err)
	}
	if res.TargetPod != "prod-2" {
		t.Fatalf("expected prod-2, got %s", res.TargetPod)
	}
	cluster.Status = res.Status

	// Simulate controller process crash & fresh restart (new Reconciler, zero in-memory state).
	rec2 := NewReconciler(sim, sim)
	rec2.Now = fixedNow

	for step := 0; step < 5; step++ {
		res, err = rec2.Reconcile(ctx, cluster)
		if err != nil {
			t.Fatalf("rec2 step %d failed: %v", step, err)
		}
		cluster.Status = res.Status
		if res.Status.Phase == PhaseReady && res.Action == ActionNone {
			break
		}
	}

	if cluster.Status.Phase != PhaseReady || cluster.Status.CurrentVersion != clusterversion.V1_1 {
		t.Fatalf("crashed-and-restarted controller failed to converge: %+v", cluster.Status)
	}
	// Each pod must have been drained exactly once: prod-2, prod-1, prod-0.
	want := []string{"prod-2", "prod-1", "prod-0"}
	if len(sim.drainedPods) != len(want) {
		t.Fatalf("expected exactly 3 drains across crash-restart, got %v", sim.drainedPods)
	}
	for i := range want {
		if sim.drainedPods[i] != want[i] {
			t.Fatalf("drain[%d] = %s, want %s", i, sim.drainedPods[i], want[i])
		}
	}
}

func TestReconcileConcurrentReadSafety(t *testing.T) {
	ctx := context.Background()
	sim := newFakeClusterSim()
	rec := NewReconciler(sim, sim)
	rec.Now = func() time.Time { return time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC) }

	cluster := baseCluster()
	for i := 0; i < 3; i++ {
		res, err := rec.Reconcile(ctx, cluster)
		if err != nil {
			t.Fatalf("provision %d failed: %v", i, err)
		}
		cluster.Status = res.Status
	}

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				res, err := rec.Reconcile(ctx, cluster)
				if err != nil {
					t.Errorf("concurrent reconcile failed: %v", err)
					return
				}
				if res.Status.Phase != PhaseReady || res.Mutations != 0 {
					t.Errorf("unexpected concurrent reconcile result: %+v", res)
					return
				}
			}
		}()
	}
	wg.Wait()
}

func TestReconcileEdgeCasesAndErrorPaths(t *testing.T) {
	ctx := context.Background()
	sim := newFakeClusterSim()
	now := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	rec := NewReconciler(sim, sim)
	rec.Now = func() time.Time { return now }

	// Nil cluster and cancelled context.
	if _, err := rec.Reconcile(ctx, nil); !errors.Is(err, ErrInvalidSpec) {
		t.Fatalf("expected ErrInvalidSpec for nil cluster, got %v", err)
	}
	cancelledCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := rec.Reconcile(cancelledCtx, baseCluster()); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	// Converge cluster.
	cluster := baseCluster()
	for i := 0; i < 3; i++ {
		res, err := rec.Reconcile(ctx, cluster)
		if err != nil {
			t.Fatalf("provision %d failed: %v", i, err)
		}
		cluster.Status = res.Status
	}

	// Unhealthy Raft quorum even when pods are ready -> halt degraded.
	sim.mu.Lock()
	sim.quorumHealthy = false
	sim.quorumReason = "no elected leader"
	sim.mu.Unlock()

	res, err := rec.Reconcile(ctx, cluster)
	if err != nil {
		t.Fatalf("quorum unhealthy reconcile returned unexpected error: %v", err)
	}
	if res.Action != ActionHaltDegraded || res.Status.Phase != PhaseDegraded {
		t.Fatalf("expected ActionHaltDegraded when quorum unhealthy, got %+v", res)
	}
	sim.mu.Lock()
	sim.quorumHealthy = true
	sim.quorumReason = ""
	sim.mu.Unlock()

	// Recover back to Ready.
	res, err = rec.Reconcile(ctx, cluster)
	if err != nil || res.Status.Phase != PhaseReady {
		t.Fatalf("expected recovery to Ready, got res=%+v err=%v", res, err)
	}
	cluster.Status = res.Status

	// DrainNode failure during upgrade must NOT update pod image.
	sim.mu.Lock()
	sim.drainErr = errors.New("raft transfer timeout")
	sim.mu.Unlock()

	upgradeCluster := *cluster
	upgradeCluster.Spec.Image = "vibedb:1.1"
	upgradeCluster.Spec.Version = clusterversion.V1_1
	res, err = rec.Reconcile(ctx, &upgradeCluster)
	if err == nil || res.Action != ActionHaltDegraded || res.Status.Phase != PhaseDegraded {
		t.Fatalf("expected drain failure halt, got res=%+v err=%v", res, err)
	}
	if len(sim.upgradedPods) != 0 {
		t.Fatalf("must not update pod image when drain fails, upgraded=%v", sim.upgradedPods)
	}
	sim.mu.Lock()
	sim.drainErr = nil
	sim.mu.Unlock()

	// Backup failure keeps cluster Ready, sets BackupHealthy=False, and preserves LastBackupTime.
	sim.mu.Lock()
	sim.backupErr = errors.New("s3 503 unavailable")
	sim.mu.Unlock()

	backupCluster := *cluster
	backupCluster.Spec.BackupSchedule = &BackupScheduleSpec{
		Interval:   time.Hour,
		TargetType: BackupTargetS3,
		TargetURI:  "s3://bucket/prefix",
	}
	res, err = rec.Reconcile(ctx, &backupCluster)
	if err == nil {
		t.Fatalf("expected backup error")
	}
	if res.Status.Phase != PhaseReady || !res.Status.LastBackupTime.IsZero() {
		t.Fatalf("backup error should keep cluster Ready and not advance LastBackupTime: %+v", res.Status)
	}
	foundUnhealthyBackup := false
	for _, c := range res.Status.Conditions {
		if c.Type == ConditionBackupHealthy && c.Status == ConditionFalse {
			foundUnhealthyBackup = true
		}
	}
	if !foundUnhealthyBackup {
		t.Fatalf("expected BackupHealthy=False condition, got %+v", res.Status.Conditions)
	}
	sim.mu.Lock()
	sim.backupErr = nil
	sim.mu.Unlock()

	// sortPodsByOrdinal handles reverse-ordered pods cleanly.
	unordered := []PodState{{Name: "p-2", Ordinal: 2}, {Name: "p-0", Ordinal: 0}, {Name: "p-1", Ordinal: 1}}
	sortPodsByOrdinal(unordered)
	if unordered[0].Ordinal != 0 || unordered[1].Ordinal != 1 || unordered[2].Ordinal != 2 {
		t.Fatalf("sortPodsByOrdinal failed: %+v", unordered)
	}
}

func TestReconcileAsyncScaleUpAndScaleDownTermination(t *testing.T) {
	ctx := context.Background()
	sim := newFakeClusterSim()
	rec := NewReconciler(sim, sim)
	rec.Now = func() time.Time { return time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC) }

	cluster := baseCluster()
	for i := 0; i < 3; i++ {
		res, err := rec.Reconcile(ctx, cluster)
		if err != nil {
			t.Fatalf("provision %d failed: %v", i, err)
		}
		cluster.Status = res.Status
	}

	// Scale-out 3 -> 5 with realistic async pod startup (new pods start unready).
	sim.mu.Lock()
	sim.autoReadyNewPod = false
	sim.mu.Unlock()

	cluster.Metadata.Generation++
	cluster.Spec.Replicas = 5
	res, err := rec.Reconcile(ctx, cluster)
	if err != nil {
		t.Fatalf("scale-out failed: %v", err)
	}
	if res.Action != ActionScaleUp || res.Status.Phase != PhaseScalingUp {
		t.Fatalf("expected ActionScaleUp, got %+v", res)
	}
	cluster.Status = res.Status

	// While prod-3 and prod-4 are still booting (quorum 3/5 is healthy), reconciler
	// MUST wait in PhaseScalingUp (NOT falsely transition to PhaseDegraded).
	res, err = rec.Reconcile(ctx, cluster)
	if err != nil {
		t.Fatalf("async scale-up wait failed: %v", err)
	}
	if res.Action != ActionWaitPodsReady || res.Status.Phase != PhaseScalingUp {
		t.Fatalf("expected ActionWaitPodsReady in PhaseScalingUp, got %+v", res)
	}
	cluster.Status = res.Status

	// Once new pods become ready, cluster converges to Ready with 5 replicas.
	sim.setAllPodsReady(true)
	res, err = rec.Reconcile(ctx, cluster)
	if err != nil {
		t.Fatalf("scale-up converge failed: %v", err)
	}
	if res.Action != ActionNone || res.Status.Phase != PhaseReady || res.Status.ReadyReplicas != 5 {
		t.Fatalf("expected Ready with 5 replicas, got %+v", res)
	}
	cluster.Status = res.Status

	// Scale-in 5 -> 3 with delayed pod deletion: prod-4 lingers after sts.Replicas=4.
	sim.mu.Lock()
	sim.delayScaleDownDelete = true
	sim.mu.Unlock()

	cluster.Metadata.Generation++
	cluster.Spec.Replicas = 3
	res, err = rec.Reconcile(ctx, cluster)
	if err != nil {
		t.Fatalf("scale-in step 1 failed: %v", err)
	}
	if res.Action != ActionScaleDown || res.TargetPod != "prod-4" || res.Status.Phase != PhaseScalingDown {
		t.Fatalf("expected ActionScaleDown on prod-4, got %+v", res)
	}
	cluster.Status = res.Status

	// Reconcile while prod-4 is still present (not yet deleted by K8s):
	// MUST wait in PhaseScalingDown, MUST NOT double-drain prod-4 or shrink to 3 without draining prod-3!
	res, err = rec.Reconcile(ctx, cluster)
	if err != nil {
		t.Fatalf("scale-in wait failed: %v", err)
	}
	if res.Action != ActionWaitPodsReady || res.Status.Phase != PhaseScalingDown {
		t.Fatalf("expected ActionWaitPodsReady in PhaseScalingDown while prod-4 lingers, got %+v", res)
	}
	if len(sim.drainedPods) != 1 || sim.drainedPods[0] != "prod-4" {
		t.Fatalf("must not drain again while waiting for prod-4 removal, drained=%v", sim.drainedPods)
	}
	sts, _, _ := sim.GetStatefulSet(ctx, "vibedb", StatefulSetName("prod"))
	if sts.Spec.Replicas != 4 {
		t.Fatalf("StatefulSet must stay at 4 replicas until prod-4 is gone, got %d", sts.Spec.Replicas)
	}
	cluster.Status = res.Status

	// Mark prod-4 as Deleting -> still waits in PhaseScalingDown.
	sim.mu.Lock()
	sim.pods[4].Deleting = true
	sim.mu.Unlock()
	res, err = rec.Reconcile(ctx, cluster)
	if err != nil {
		t.Fatalf("scale-in deleting wait failed: %v", err)
	}
	if res.Action != ActionWaitPodsReady || res.Status.Phase != PhaseScalingDown {
		t.Fatalf("expected ActionWaitPodsReady while prod-4 terminating, got %+v", res)
	}
	cluster.Status = res.Status

	// Now K8s finishes removing prod-4 -> reconciler drains prod-3 and shrinks 4 -> 3.
	sim.mu.Lock()
	sim.pods = sim.pods[:4]
	sim.delayScaleDownDelete = false
	sim.mu.Unlock()

	res, err = rec.Reconcile(ctx, cluster)
	if err != nil {
		t.Fatalf("scale-in step 2 failed: %v", err)
	}
	if res.Action != ActionScaleDown || res.TargetPod != "prod-3" || res.Status.Phase != PhaseScalingDown {
		t.Fatalf("expected ActionScaleDown on prod-3, got %+v", res)
	}
	cluster.Status = res.Status

	res, err = rec.Reconcile(ctx, cluster)
	if err != nil {
		t.Fatalf("scale-in final converge failed: %v", err)
	}
	if res.Action != ActionNone || res.Status.Phase != PhaseReady || res.Status.ReadyReplicas != 3 {
		t.Fatalf("expected Ready at 3 replicas, got %+v", res)
	}
	if len(sim.drainedPods) != 2 || sim.drainedPods[0] != "prod-4" || sim.drainedPods[1] != "prod-3" {
		t.Fatalf("expected exact drain sequence [prod-4 prod-3], got %v", sim.drainedPods)
	}
}

func TestReconcileSimultaneousStructuralDriftAndUpgrade(t *testing.T) {
	ctx := context.Background()
	sim := newFakeClusterSim()
	rec := NewReconciler(sim, sim)
	rec.Now = func() time.Time { return time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC) }

	cluster := baseCluster()
	for i := 0; i < 3; i++ {
		res, err := rec.Reconcile(ctx, cluster)
		if err != nil {
			t.Fatalf("provision %d failed: %v", i, err)
		}
		cluster.Status = res.Status
	}

	// Update structural fields (Resources + MetricsPort) AND Image/Version together.
	cluster.Metadata.Generation++
	cluster.Spec.MetricsPort = 9091
	cluster.Spec.Resources.Limits.Memory = "8Gi"
	cluster.Spec.Image = "vibedb:1.1"
	cluster.Spec.Version = clusterversion.V1_1

	stsAppliesBefore := sim.stsApplyCount
	res, err := rec.Reconcile(ctx, cluster)
	if err != nil {
		t.Fatalf("structural drift reconcile failed: %v", err)
	}
	if res.Action != ActionEnsureResources || !res.Requeue {
		t.Fatalf("expected ActionEnsureResources for structural drift step, got %+v", res)
	}
	if sim.stsApplyCount-stsAppliesBefore != 1 {
		t.Fatalf("expected exactly 1 StatefulSet apply in structural step, got %d", sim.stsApplyCount-stsAppliesBefore)
	}
	if len(sim.drainedPods) != 0 {
		t.Fatalf("structural drift step must not drain pods yet, drained=%v", sim.drainedPods)
	}
	cluster.Status = res.Status

	// Subsequent reconciles perform the rolling upgrade cleanly pod by pod.
	for step := 0; step < 5; step++ {
		res, err = rec.Reconcile(ctx, cluster)
		if err != nil {
			t.Fatalf("upgrade step %d failed: %v", step, err)
		}
		cluster.Status = res.Status
		if res.Status.Phase == PhaseReady && res.Action == ActionNone {
			break
		}
	}
	if cluster.Status.Phase != PhaseReady || cluster.Status.CurrentVersion != clusterversion.V1_1 {
		t.Fatalf("failed to converge after simultaneous structural drift + upgrade: %+v", cluster.Status)
	}
	if len(sim.drainedPods) != 3 {
		t.Fatalf("expected 3 drained pods, got %v", sim.drainedPods)
	}
}

func BenchmarkReconcileConverged(b *testing.B) {
	ctx := context.Background()
	sim := newFakeClusterSim()
	fixedTime := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	rec := NewReconciler(sim, sim)
	rec.Now = func() time.Time { return fixedTime }

	cluster := baseCluster()
	for i := 0; i < 3; i++ {
		res, err := rec.Reconcile(ctx, cluster)
		if err != nil {
			b.Fatalf("provision failed: %v", err)
		}
		cluster.Status = res.Status
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := rec.Reconcile(ctx, cluster)
		if err != nil {
			b.Fatal(err)
		}
		if res.Mutations != 0 || res.Action != ActionNone {
			b.Fatalf("unexpected mutation during converged benchmark: %+v", res)
		}
	}
}
