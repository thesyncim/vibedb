package kubeoperator

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeClusterAdmin simulates VibeDB's Raft admin plane for deterministic integration tests.
type fakeClusterAdmin struct {
	mu             sync.Mutex
	quorumHealthy  bool
	quorumReason   string
	leaderPod      string
	activeVersion  string
	members        map[string]ShardMemberHealth
	backupStatus   BackupStatus
	drainErr       error
	joinErr        error
	removeErr      error
	eventLog       *orderedEventLog
	joinedPods     []string
	removedPods    []string
	transferredPod []string
}

func newFakeClusterAdmin(clusterName string, replicas int, log *orderedEventLog) *fakeClusterAdmin {
	a := &fakeClusterAdmin{
		quorumHealthy: true,
		leaderPod:     fmt.Sprintf("%s-shards-0", clusterName),
		activeVersion: "v1.0.0",
		members:       make(map[string]ShardMemberHealth, replicas),
		eventLog:      log,
	}
	for i := 0; i < replicas; i++ {
		name := fmt.Sprintf("%s-shards-%d", clusterName, i)
		role := ShardRoleFollower
		if i == 0 {
			role = ShardRoleLeader
		}
		a.members[name] = ShardMemberHealth{
			PodName:  name,
			Role:     role,
			Healthy:  true,
			CaughtUp: true,
		}
	}
	return a
}

func (a *fakeClusterAdmin) GetQuorumStatus(_ context.Context, _ *VibeDBCluster) (ClusterQuorumStatus, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	members := make([]ShardMemberHealth, 0, len(a.members))
	healthy := 0
	for _, m := range a.members {
		members = append(members, m)
		if m.Healthy {
			healthy++
		}
	}
	sort.Slice(members, func(i, j int) bool { return members[i].PodName < members[j].PodName })
	return ClusterQuorumStatus{
		QuorumHealthy: a.quorumHealthy,
		LeaderPod:     a.leaderPod,
		TotalVoters:   len(members),
		HealthyVoters: healthy,
		Members:       members,
		ActiveVersion: a.activeVersion,
		Reason:        a.quorumReason,
	}, nil
}

func (a *fakeClusterAdmin) GetPodHealth(_ context.Context, _ *VibeDBCluster, podName string) (ShardMemberHealth, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if m, ok := a.members[podName]; ok {
		return m, nil
	}
	return ShardMemberHealth{PodName: podName, Role: ShardRoleFollower, Healthy: false, CaughtUp: false}, nil
}

func (a *fakeClusterAdmin) TransferLeadershipAndDrain(_ context.Context, _ *VibeDBCluster, podName string, _ time.Duration) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.eventLog.Record("transfer-and-drain:" + podName)
	a.transferredPod = append(a.transferredPod, podName)
	if a.drainErr != nil {
		return a.drainErr
	}
	// Move leadership to another healthy member.
	if m, ok := a.members[podName]; ok {
		m.Role = ShardRoleFollower
		a.members[podName] = m
	}
	for name, m := range a.members {
		if name != podName && m.Healthy {
			m.Role = ShardRoleLeader
			a.members[name] = m
			a.leaderPod = name
			break
		}
	}
	return nil
}

func (a *fakeClusterAdmin) JoinNode(_ context.Context, _ *VibeDBCluster, podName string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.eventLog.Record("join-node:" + podName)
	if a.joinErr != nil {
		return a.joinErr
	}
	a.joinedPods = append(a.joinedPods, podName)
	a.members[podName] = ShardMemberHealth{
		PodName:  podName,
		Role:     ShardRoleFollower,
		Healthy:  true,
		CaughtUp: true,
	}
	return nil
}

func (a *fakeClusterAdmin) DrainAndRemoveNode(_ context.Context, _ *VibeDBCluster, podName string, _ time.Duration) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.eventLog.Record("drain-and-remove:" + podName)
	if a.removeErr != nil {
		return a.removeErr
	}
	a.removedPods = append(a.removedPods, podName)
	delete(a.members, podName)
	if a.leaderPod == podName {
		for name, m := range a.members {
			m.Role = ShardRoleLeader
			a.members[name] = m
			a.leaderPod = name
			break
		}
	}
	return nil
}

func (a *fakeClusterAdmin) VerifyBackup(_ context.Context, _ *VibeDBCluster) (BackupStatus, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.backupStatus, nil
}

func generateSelfSignedCertPEM(t *testing.T, notBefore, notAfter time.Time) []byte {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "vibedb-test"},
		NotBefore:    notBefore,
		NotAfter:     notAfter,
		KeyUsage:     x509.KeyUsageDigitalSignature,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

// --- Integration Test 1: Initial Reconcile, Idempotency & Finalizer Teardown ---

func TestReconcilerInitialClusterConvergenceAndFinalizer(t *testing.T) {
	log := &orderedEventLog{}
	api := newFakeKubeAPIServer(t, log)
	admin := newFakeClusterAdmin("alpha", 3, log)
	metrics := NewOperatorMetrics()
	rec := NewReconciler(api.client(t), admin, metrics)
	rec.RequeueDelay = 10 * time.Millisecond

	api.putCluster(&VibeDBCluster{
		Metadata: ObjectMeta{Name: "alpha", Namespace: "vibedb", Generation: 1},
		Spec: VibeDBClusterSpec{
			Image:    "ghcr.io/thesyncim/vibedb:v1.0.0",
			Shards:   ShardPoolSpec{Replicas: 3, StorageSize: "50Gi", StorageClassName: "nvme", MemoryBudgetBytes: 4 << 30},
			Gateways: GatewayPoolSpec{Replicas: 2, ServiceType: "LoadBalancer"},
		},
	})

	key := NamespacedName{Namespace: "vibedb", Name: "alpha"}
	res, err := rec.Reconcile(t.Context(), key)
	if err != nil {
		t.Fatalf("initial Reconcile: %v", err)
	}
	if res.Requeue || res.RequeueAfter != 0 {
		t.Fatalf("expected converged result without requeue, got %+v", res)
	}

	// Verify finalizer & status.
	cl := api.getCluster("vibedb", "alpha")
	if !hasFinalizer(cl, FinalizerName) {
		t.Fatalf("expected finalizer %q attached, got %v", FinalizerName, cl.Metadata.Finalizers)
	}
	if cl.Status.Phase != PhaseRunning {
		t.Fatalf("expected phase Running, got %q", cl.Status.Phase)
	}
	if cl.Status.ReadyShards != 3 || cl.Status.ReadyGateways != 2 {
		t.Fatalf("expected 3 shards and 2 gateways ready, got %d/%d", cl.Status.ReadyShards, cl.Status.ReadyGateways)
	}
	if cl.Status.CurrentImage != "ghcr.io/thesyncim/vibedb:v1.0.0" || cl.Status.ActiveVersion != "v1.0.0" {
		t.Fatalf("unexpected version status: image=%q activeVersion=%q", cl.Status.CurrentImage, cl.Status.ActiveVersion)
	}
	readyCond, ok := cl.Status.GetCondition(ConditionReady)
	if !ok || readyCond.Status != ConditionTrue {
		t.Fatalf("expected Ready=True, got %+v", readyCond)
	}
	quorumCond, ok := cl.Status.GetCondition(ConditionQuorumHealthy)
	if !ok || quorumCond.Status != ConditionTrue {
		t.Fatalf("expected QuorumHealthy=True, got %+v", quorumCond)
	}

	// Verify created Kubernetes resources.
	api.mu.Lock()
	pdb := api.pdbs[NamespacedName{Namespace: "vibedb", Name: "alpha-shards-pdb"}]
	sts := api.statefulSets[NamespacedName{Namespace: "vibedb", Name: "alpha-shards"}]
	dep := api.deployments[NamespacedName{Namespace: "vibedb", Name: "alpha-gateways"}]
	peerSvc := api.services[NamespacedName{Namespace: "vibedb", Name: "alpha-shard-peer"}]
	gwSvc := api.services[NamespacedName{Namespace: "vibedb", Name: "alpha-gateway"}]
	cm := api.configMaps[NamespacedName{Namespace: "vibedb", Name: "alpha-config"}]
	api.mu.Unlock()

	if pdb == nil || pdb.Spec.MinAvailable == nil || pdb.Spec.MinAvailable.IntVal != 2 {
		t.Fatalf("expected shard PDB minAvailable=2 for 3 shards, got %+v", pdb)
	}
	if sts == nil || sts.Spec.UpdateStrategy.Type != "OnDelete" || *sts.Spec.Replicas != 3 {
		t.Fatalf("expected Shard StatefulSet OnDelete replicas=3, got %+v", sts)
	}
	if dep == nil || *dep.Spec.Replicas != 2 {
		t.Fatalf("expected Gateway Deployment replicas=2, got %+v", dep)
	}
	if peerSvc == nil || peerSvc.Spec.ClusterIP != "None" || !peerSvc.Spec.PublishNotReadyAddresses {
		t.Fatalf("expected headless shard peer service, got %+v", peerSvc)
	}
	if gwSvc == nil || gwSvc.Spec.Type != "LoadBalancer" {
		t.Fatalf("expected gateway LoadBalancer service, got %+v", gwSvc)
	}
	if cm == nil || cm.Data["shards.memoryBudgetBytes"] != strconv.FormatInt(4<<30, 10) {
		t.Fatalf("expected ConfigMap with memoryBudgetBytes, got %+v", cm)
	}

	// Second reconcile is idempotent: zero pod deletions.
	if res2, err := rec.Reconcile(t.Context(), key); err != nil || res2.Requeue {
		t.Fatalf("idempotent reconcile failed: res=%+v err=%v", res2, err)
	}
	if len(log.Snapshot()) != 0 {
		t.Fatalf("expected zero pod mutations on idempotent reconcile, got %v", log.Snapshot())
	}

	// Clean deletion removes finalizer and deletes cluster.
	api.markClusterDeleting("vibedb", "alpha")
	if _, err := rec.Reconcile(t.Context(), key); err != nil {
		t.Fatalf("delete Reconcile: %v", err)
	}
	if api.getCluster("vibedb", "alpha") != nil {
		t.Fatal("expected cluster removed after finalizer teardown")
	}
}

// --- Integration Test 2: Quorum-Safe Raft-Aware Rolling Upgrade ---

func TestReconcilerQuorumSafeRollingUpgrade(t *testing.T) {
	log := &orderedEventLog{}
	api := newFakeKubeAPIServer(t, log)
	admin := newFakeClusterAdmin("prod", 3, log)
	rec := NewReconciler(api.client(t), admin, NewOperatorMetrics())
	rec.RequeueDelay = 5 * time.Millisecond

	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	rec.Now = func() time.Time { return now }

	key := NamespacedName{Namespace: "vibedb", Name: "prod"}
	api.putCluster(&VibeDBCluster{
		Metadata: ObjectMeta{Name: "prod", Namespace: "vibedb", Generation: 1},
		Spec: VibeDBClusterSpec{
			Image:    "vibedb:v1.0.0",
			Shards:   ShardPoolSpec{Replicas: 3},
			Gateways: GatewayPoolSpec{Replicas: 2},
			UpgradePolicy: UpgradePolicySpec{
				ReadinessTimeout: "2m",
				DrainTimeout:     "30s",
			},
		},
	})
	if _, err := rec.Reconcile(t.Context(), key); err != nil {
		t.Fatalf("initial reconcile: %v", err)
	}

	// When a pod is deleted during upgrade, simulate StatefulSet recreating it
	// initially NOT caught up in Raft so we verify the catch-up gate!
	api.mu.Lock()
	api.recreatePodReady = false
	api.onPodDeleted = func(podName string) {
		admin.mu.Lock()
		m := admin.members[podName]
		m.CaughtUp = false
		admin.members[podName] = m
		admin.mu.Unlock()
	}
	api.mu.Unlock()

	// Trigger rolling upgrade to v2.0.0. Leader is prod-shards-0.
	api.updateClusterSpec("vibedb", "prod", func(c *VibeDBCluster) {
		c.Spec.Image = "vibedb:v2.0.0"
	})

	// Step 1: Must roll non-leader prod-shards-2 first (NOT leader prod-shards-0), and ONLY 1 pod.
	res, err := rec.Reconcile(t.Context(), key)
	if err != nil || !res.Requeue {
		t.Fatalf("step 1 upgrade reconcile: res=%+v err=%v", res, err)
	}
	if events := log.Snapshot(); !slices.Equal(events, []string{"delete-pod:prod-shards-2"}) {
		t.Fatalf("expected ONLY non-leader prod-shards-2 deleted first, got %v", events)
	}

	// Step 2: Replacement pod prod-shards-2 is NOT Ready yet -> must refuse to roll next pod!
	if _, err := rec.Reconcile(t.Context(), key); err != nil {
		t.Fatalf("step 2 wait-ready reconcile: %v", err)
	}
	if events := log.Snapshot(); len(events) != 1 {
		t.Fatalf("must not delete second pod while prod-shards-2 is unready; events=%v", events)
	}

	// Step 3: Mark prod-shards-2 Ready in K8s, but STILL not CaughtUp in Raft -> must still wait!
	api.setPodReady("vibedb", "prod-shards-2", true)
	if _, err := rec.Reconcile(t.Context(), key); err != nil {
		t.Fatalf("step 3 wait-catchup reconcile: %v", err)
	}
	if events := log.Snapshot(); len(events) != 1 {
		t.Fatalf("must not delete second pod until Raft replica reports CaughtUp; events=%v", events)
	}

	// Step 4: Mark prod-shards-2 CaughtUp, BUT inject QuorumHealthy=false -> must refuse to roll and set Degraded!
	admin.mu.Lock()
	m2 := admin.members["prod-shards-2"]
	m2.CaughtUp = true
	admin.members["prod-shards-2"] = m2
	admin.quorumHealthy = false
	admin.quorumReason = "network partition"
	admin.mu.Unlock()

	if _, err := rec.Reconcile(t.Context(), key); err != nil {
		t.Fatalf("step 4 unhealthy quorum reconcile: %v", err)
	}
	if events := log.Snapshot(); len(events) != 1 {
		t.Fatalf("must NOT roll any pod while quorum is unhealthy; events=%v", events)
	}
	if cl := api.getCluster("vibedb", "prod"); cl.Status.Phase != PhaseDegraded {
		t.Fatalf("expected Phase=Degraded when quorum unhealthy during upgrade, got %q", cl.Status.Phase)
	}

	// Step 5: Quorum recovers -> upgrade resumes automatically and rolls second non-leader prod-shards-1!
	admin.mu.Lock()
	admin.quorumHealthy = true
	admin.quorumReason = ""
	admin.mu.Unlock()
	if _, err := rec.Reconcile(t.Context(), key); err != nil {
		t.Fatalf("step 5 resume reconcile: %v", err)
	}
	if events := log.Snapshot(); !slices.Equal(events, []string{"delete-pod:prod-shards-2", "delete-pod:prod-shards-1"}) {
		t.Fatalf("expected second non-leader prod-shards-1 rolled next, got %v", events)
	}

	// Step 6: Bring prod-shards-1 ready & caught up -> now ONLY leader prod-shards-0 remains outdated!
	api.setPodReady("vibedb", "prod-shards-1", true)
	admin.mu.Lock()
	m1 := admin.members["prod-shards-1"]
	m1.CaughtUp = true
	admin.members["prod-shards-1"] = m1
	admin.mu.Unlock()

	if _, err := rec.Reconcile(t.Context(), key); err != nil {
		t.Fatalf("step 6 leader roll reconcile: %v", err)
	}
	// Verify strict causal order: TransferLeadershipAndDrain(prod-shards-0) BEFORE DeletePod(prod-shards-0)!
	drainIdx := log.IndexOf("transfer-and-drain:prod-shards-0")
	delIdx := log.IndexOf("delete-pod:prod-shards-0")
	if drainIdx < 0 || delIdx < 0 || drainIdx >= delIdx {
		t.Fatalf("leader must be transferred & drained BEFORE deletion; events=%v", log.Snapshot())
	}

	// Step 7: Test readiness timeout if prod-shards-0 stays unready past ReadinessTimeout (2m).
	now = now.Add(3 * time.Minute)
	if _, err := rec.Reconcile(t.Context(), key); err != nil {
		t.Fatalf("step 7 timeout reconcile: %v", err)
	}
	cl := api.getCluster("vibedb", "prod")
	if cl.Status.Phase != PhaseDegraded {
		t.Fatalf("expected Phase=Degraded on readiness timeout, got %q", cl.Status.Phase)
	}
	if upCond, ok := cl.Status.GetCondition(ConditionUpgrading); !ok || upCond.Reason != "UpgradeReadinessTimeout" {
		t.Fatalf("expected UpgradeReadinessTimeout condition, got %+v", upCond)
	}

	// Step 8: prod-shards-0 becomes Ready and CaughtUp -> upgrade finishes cleanly!
	api.setPodReady("vibedb", "prod-shards-0", true)
	admin.mu.Lock()
	m0 := admin.members["prod-shards-0"]
	m0.CaughtUp = true
	admin.members["prod-shards-0"] = m0
	admin.activeVersion = "v2.0.0"
	admin.mu.Unlock()

	res, err = rec.Reconcile(t.Context(), key)
	if err != nil || res.Requeue {
		t.Fatalf("step 8 final reconcile: res=%+v err=%v", res, err)
	}
	cl = api.getCluster("vibedb", "prod")
	if cl.Status.Phase != PhaseRunning || cl.Status.CurrentImage != "vibedb:v2.0.0" || cl.Status.ActiveVersion != "v2.0.0" {
		t.Fatalf("expected completed Running v2.0.0 status, got %+v", cl.Status)
	}
	if upCond, ok := cl.Status.GetCondition(ConditionUpgrading); !ok || upCond.Status != ConditionFalse {
		t.Fatalf("expected Upgrading=False after completion, got %+v", upCond)
	}
}

func TestReconcilerLeaderDrainFailurePausesAndSetsDegraded(t *testing.T) {
	log := &orderedEventLog{}
	api := newFakeKubeAPIServer(t, log)
	admin := newFakeClusterAdmin("drainfail", 3, log)
	rec := NewReconciler(api.client(t), admin, NewOperatorMetrics())

	key := NamespacedName{Namespace: "vibedb", Name: "drainfail"}
	api.putCluster(&VibeDBCluster{
		Metadata: ObjectMeta{Name: "drainfail", Namespace: "vibedb", Generation: 1},
		Spec:     VibeDBClusterSpec{Image: "vibedb:v1.0.0", Shards: ShardPoolSpec{Replicas: 3}, Gateways: GatewayPoolSpec{Replicas: 2}},
	})
	if _, err := rec.Reconcile(t.Context(), key); err != nil {
		t.Fatal(err)
	}

	// Upgrade followers first, then inject leader drain error.
	api.updateClusterSpec("vibedb", "drainfail", func(c *VibeDBCluster) { c.Spec.Image = "vibedb:v2.0.0" })
	if _, err := rec.Reconcile(t.Context(), key); err != nil {
		t.Fatal(err)
	}
	if _, err := rec.Reconcile(t.Context(), key); err != nil {
		t.Fatal(err)
	}

	admin.mu.Lock()
	admin.drainErr = errors.New("leader transfer timeout")
	admin.mu.Unlock()

	if _, err := rec.Reconcile(t.Context(), key); err == nil {
		t.Fatal("expected error when leader transfer/drain fails")
	}
	if log.IndexOf("delete-pod:drainfail-shards-0") >= 0 {
		t.Fatalf("leader pod MUST NOT be deleted when drain fails; events=%v", log.Snapshot())
	}
	if cl := api.getCluster("vibedb", "drainfail"); cl.Status.Phase != PhaseDegraded {
		t.Fatalf("expected Degraded phase on drain failure, got %q", cl.Status.Phase)
	}
}

// --- Integration Test 3: Scale-Out (3->5), Safe Scale-In (5->3), Unsafe Scale Rejection (3->2) ---

func TestReconcilerScaleOutSafeScaleInAndUnsafeScaleRejection(t *testing.T) {
	log := &orderedEventLog{}
	api := newFakeKubeAPIServer(t, log)
	admin := newFakeClusterAdmin("scale", 3, log)
	rec := NewReconciler(api.client(t), admin, NewOperatorMetrics())
	rec.RequeueDelay = 5 * time.Millisecond

	key := NamespacedName{Namespace: "vibedb", Name: "scale"}
	api.putCluster(&VibeDBCluster{
		Metadata: ObjectMeta{Name: "scale", Namespace: "vibedb", Generation: 1},
		Spec:     VibeDBClusterSpec{Image: "vibedb:v1.0.0", Shards: ShardPoolSpec{Replicas: 3}, Gateways: GatewayPoolSpec{Replicas: 2}},
	})
	if _, err := rec.Reconcile(t.Context(), key); err != nil {
		t.Fatal(err)
	}

	// 1. Scale-out: 3 -> 5 shards.
	api.updateClusterSpec("vibedb", "scale", func(c *VibeDBCluster) {
		c.Spec.Shards.Replicas = 5
	})
	res, err := rec.Reconcile(t.Context(), key)
	if err != nil || !res.Requeue {
		t.Fatalf("scale-out reconcile 1: res=%+v err=%v", res, err)
	}
	// Verify JoinNode called for pods -3 and -4 and PDB minAvailable updated to 3.
	admin.mu.Lock()
	joined := append([]string(nil), admin.joinedPods...)
	admin.mu.Unlock()
	if !slices.Equal(joined, []string{"scale-shards-3", "scale-shards-4"}) {
		t.Fatalf("expected JoinNode for scale-shards-3 and scale-shards-4, got %v", joined)
	}
	api.mu.Lock()
	pdb5 := api.pdbs[NamespacedName{Namespace: "vibedb", Name: "scale-shards-pdb"}]
	api.mu.Unlock()
	if pdb5.Spec.MinAvailable.IntVal != 3 {
		t.Fatalf("expected PDB minAvailable=3 for 5 shards, got %d", pdb5.Spec.MinAvailable.IntVal)
	}
	// Next reconcile converges to Running with 5 ready shards.
	if res, err := rec.Reconcile(t.Context(), key); err != nil || res.Requeue {
		t.Fatalf("scale-out convergence reconcile: res=%+v err=%v", res, err)
	}
	if cl := api.getCluster("vibedb", "scale"); cl.Status.Phase != PhaseRunning || cl.Status.ReadyShards != 5 {
		t.Fatalf("expected Running with 5 shards, got %+v", cl.Status)
	}

	// 2. Safe scale-in: 5 -> 3 shards (must drain highest ordinal BEFORE shrinking StatefulSet!).
	api.updateClusterSpec("vibedb", "scale", func(c *VibeDBCluster) {
		c.Spec.Shards.Replicas = 3
	})
	// Pass 1: drains scale-shards-4, then shrinks StatefulSet 5 -> 4.
	if res, err := rec.Reconcile(t.Context(), key); err != nil || !res.Requeue {
		t.Fatalf("scale-in pass 1: res=%+v err=%v", res, err)
	}
	// Pass 2: drains scale-shards-3, then shrinks StatefulSet 4 -> 3.
	if res, err := rec.Reconcile(t.Context(), key); err != nil || !res.Requeue {
		t.Fatalf("scale-in pass 2: res=%+v err=%v", res, err)
	}
	// Pass 3: converges to Running with 3 shards and PDB minAvailable=2.
	if res, err := rec.Reconcile(t.Context(), key); err != nil || res.Requeue {
		t.Fatalf("scale-in pass 3: res=%+v err=%v", res, err)
	}

	// Verify strict drain-before-shrink ordering for both steps!
	d4 := log.IndexOf("drain-and-remove:scale-shards-4")
	s54 := log.IndexOf("sts-scale:scale-shards:5->4")
	d3 := log.IndexOf("drain-and-remove:scale-shards-3")
	s43 := log.IndexOf("sts-scale:scale-shards:4->3")
	if d4 < 0 || s54 < 0 || d3 < 0 || s43 < 0 || !(d4 < s54 && s54 < d3 && d3 < s43) {
		t.Fatalf("scale-in must strictly drain before shrinking each ordinal; events=%v", log.Snapshot())
	}
	api.mu.Lock()
	pdb3 := api.pdbs[NamespacedName{Namespace: "vibedb", Name: "scale-shards-pdb"}]
	api.mu.Unlock()
	if pdb3.Spec.MinAvailable.IntVal != 2 {
		t.Fatalf("expected PDB minAvailable=2 after shrinking to 3 shards, got %d", pdb3.Spec.MinAvailable.IntVal)
	}

	// 3. Unsafe scale-in below quorum: 3 -> 2 MUST be rejected!
	beforeEvents := len(log.Snapshot())
	api.updateClusterSpec("vibedb", "scale", func(c *VibeDBCluster) {
		c.Spec.Shards.Replicas = 2
	})
	if _, err := rec.Reconcile(t.Context(), key); !errors.Is(err, ErrUnsafeScaleBelowQuorum) {
		t.Fatalf("expected ErrUnsafeScaleBelowQuorum, got %v", err)
	}
	if len(log.Snapshot()) != beforeEvents {
		t.Fatalf("unsafe scale-in must not drain or scale StatefulSet; events=%v", log.Snapshot())
	}
	api.mu.Lock()
	sts := api.statefulSets[NamespacedName{Namespace: "vibedb", Name: "scale-shards"}]
	api.mu.Unlock()
	if *sts.Spec.Replicas != 3 {
		t.Fatalf("expected StatefulSet to remain at 3 replicas, got %d", *sts.Spec.Replicas)
	}
	cl := api.getCluster("vibedb", "scale")
	if cl.Status.Phase != PhaseDegraded {
		t.Fatalf("expected Degraded phase on unsafe scale rejection, got %q", cl.Status.Phase)
	}
	if readyCond, ok := cl.Status.GetCondition(ConditionReady); !ok || readyCond.Reason != "UnsafeScaleBelowQuorum" {
		t.Fatalf("expected UnsafeScaleBelowQuorum condition, got %+v", readyCond)
	}
}

// --- Integration Test 4: Watch Reconnect + Backoff + Metrics + Healthz/Readyz + Leader Election ---

func TestControllerWatchReconnectBackoffMetricsAndLeaderElection(t *testing.T) {
	log := &orderedEventLog{}
	api := newFakeKubeAPIServer(t, log)
	admin := newFakeClusterAdmin("live", 3, log)
	metrics := NewOperatorMetrics()
	rec := NewReconciler(api.client(t), admin, metrics)
	rec.RequeueDelay = 10 * time.Millisecond

	api.putCluster(&VibeDBCluster{
		Metadata: ObjectMeta{Name: "live", Namespace: "vibedb", Generation: 1},
		Spec:     VibeDBClusterSpec{Image: "vibedb:v1.0.0", Shards: ShardPoolSpec{Replicas: 3}, Gateways: GatewayPoolSpec{Replicas: 2}},
	})

	ctrl := NewController(api.client(t), rec, ControllerConfig{
		Namespace:               "vibedb",
		ResyncPeriod:            time.Hour,
		Workers:                 2,
		MetricsAddr:             "127.0.0.1:0",
		LeaderElect:             true,
		LeaderElectionNamespace: "vibedb",
		LeaderElectionLeaseName: "vibedb-operator-leader",
		LeaderElectionIdentity:  "operator-pod-0",
		LeaseDuration:           5 * time.Second,
		LeaseRenewInterval:      50 * time.Millisecond,
		WatchBackoffMin:         10 * time.Millisecond,
		WatchBackoffMax:         50 * time.Millisecond,
		QueueBaseDelay:          10 * time.Millisecond,
		QueueMaxDelay:           100 * time.Millisecond,
	})

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- ctrl.Run(ctx) }()

	// Wait for cluster to reach Running and Lease to be acquired.
	waitUntil(t, 3*time.Second, func() bool {
		cl := api.getCluster("vibedb", "live")
		return cl != nil && cl.Status.Phase == PhaseRunning && api.watchOpens.Load() >= 1 && ctrl.BoundMetricsAddr() != ""
	}, "controller initial convergence and watch open")

	// Verify Lease acquired.
	api.mu.Lock()
	lease := api.leases[NamespacedName{Namespace: "vibedb", Name: "vibedb-operator-leader"}]
	api.mu.Unlock()
	if lease == nil || lease.Spec.HolderIdentity == nil || *lease.Spec.HolderIdentity != "operator-pod-0" {
		t.Fatalf("expected leader lease held by operator-pod-0, got %+v", lease)
	}

	// Verify /healthz, /readyz, and /metrics HTTP endpoints.
	baseURL := "http://" + ctrl.BoundMetricsAddr()
	probe := http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	for _, ep := range []string{"/healthz", "/readyz"} {
		resp, err := probe.Get(baseURL + ep)
		if err != nil {
			t.Fatalf("GET %s: %v", ep, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s expected 200, got %d", ep, resp.StatusCode)
		}
	}

	// Simulate API server watch stream reset -> controller must reconnect with backoff!
	beforeOpens := api.watchOpens.Load()
	api.dropAllWatches()
	waitUntil(t, 3*time.Second, func() bool {
		return api.watchOpens.Load() > beforeOpens && metrics.WatchReconnects() >= 1
	}, "watch stream reconnect after reset")

	// After reconnect, push a cluster spec update via watch and verify controller reconciles it!
	api.updateClusterSpec("vibedb", "live", func(c *VibeDBCluster) {
		c.Spec.Image = "vibedb:v1.1.0"
	})
	waitUntil(t, 3*time.Second, func() bool {
		cl := api.getCluster("vibedb", "live")
		if cl == nil || cl.Status.Phase != PhaseRunning || cl.Status.CurrentImage != "vibedb:v1.1.0" {
			return false
		}
		return strings.Contains(string(metrics.RenderPrometheus()),
			`vibedb_operator_cluster_phase{namespace="vibedb",cluster="live",phase="Running"} 1`)
	}, "cluster upgrade reconciled over reconnected watch stream")

	// Scrape /metrics and assert all required metric families.
	resp, err := probe.Get(baseURL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	bodyBytes, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	body := string(bodyBytes)
	for _, metric := range []string{
		"vibedb_operator_reconciles_total",
		"vibedb_operator_reconcile_errors_total",
		"vibedb_operator_reconcile_duration_seconds_bucket",
		"vibedb_operator_reconcile_duration_seconds_count",
		`vibedb_operator_cluster_phase{namespace="vibedb",cluster="live",phase="Running"} 1`,
		"vibedb_operator_watch_reconnects_total",
	} {
		if !strings.Contains(body, metric) {
			t.Errorf("/metrics missing expected metric %q:\n%s", metric, body)
		}
	}

	// Cancel context and verify clean graceful shutdown.
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Controller.Run returned error on graceful shutdown: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Controller.Run did not shut down cleanly")
	}
	if metrics.Alive() || metrics.Ready() {
		t.Fatal("expected alive=false and ready=false after graceful shutdown")
	}
}

// --- Integration Test 5: TLS Rotation, Backup CronJob, Restore & Paused ---

func TestReconcilerTLSRotationBackupCronJobAndRestore(t *testing.T) {
	log := &orderedEventLog{}
	api := newFakeKubeAPIServer(t, log)
	admin := newFakeClusterAdmin("secure", 3, log)
	backupTime := time.Date(2026, 6, 1, 2, 0, 0, 0, time.UTC)
	admin.backupStatus = BackupStatus{
		Healthy:        true,
		LastBackupTime: &backupTime,
		LastBackupURI:  "s3://vibedb-backups/secure/2026-06-01",
	}

	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	rec := NewReconciler(api.client(t), admin, NewOperatorMetrics())
	rec.Now = func() time.Time { return now }
	rec.RequeueDelay = 5 * time.Millisecond

	var restoreCalls atomic.Int32
	rec.RestoreRunner = func(_ context.Context, cl *VibeDBCluster) error {
		restoreCalls.Add(1)
		log.Record("restore:" + cl.Spec.Restore.RestoreOperationKey())
		return nil
	}

	// Seed valid TLS secret v1.
	certV1 := generateSelfSignedCertPEM(t, now.Add(-time.Hour), now.Add(30*24*time.Hour))
	api.putSecret(&Secret{
		Metadata: ObjectMeta{Name: "secure-tls", Namespace: "vibedb"},
		Data:     map[string][]byte{"tls.crt": certV1},
	})

	key := NamespacedName{Namespace: "vibedb", Name: "secure"}
	api.putCluster(&VibeDBCluster{
		Metadata: ObjectMeta{Name: "secure", Namespace: "vibedb", Generation: 1},
		Spec: VibeDBClusterSpec{
			Image:    "vibedb:v1.0.0",
			Shards:   ShardPoolSpec{Replicas: 3},
			Gateways: GatewayPoolSpec{Replicas: 2},
			TLS:      TLSSpec{SecretName: "secure-tls", RotationInterval: "24h"},
			Backup: BackupSpec{
				Enabled:       true,
				Schedule:      "0 2 * * *",
				RepositoryURI: "s3://vibedb-backups/secure",
				RetentionDays: 14,
			},
			Restore: &RestoreSpec{
				BackupURI:   "s3://vibedb-backups/seed",
				PointInTime: "2026-06-01T01:30:00Z",
				OperationID: "restore-op-001",
			},
		},
	})

	// Initial reconcile executes one-shot restore, creates CronJob, annotates TLS hash, reaches Running.
	if res, err := rec.Reconcile(t.Context(), key); err != nil || res.Requeue {
		t.Fatalf("initial reconcile: res=%+v err=%v", res, err)
	}
	if restoreCalls.Load() != 1 {
		t.Fatalf("expected restore called once, got %d", restoreCalls.Load())
	}
	cl := api.getCluster("vibedb", "secure")
	if cl.Status.Phase != PhaseRunning || cl.Status.LastRestoreOperation != "restore-op-001" {
		t.Fatalf("unexpected cluster status after initial reconcile: %+v", cl.Status)
	}
	if cl.Status.LastBackupTime == nil || !cl.Status.LastBackupTime.Equal(backupTime) {
		t.Fatalf("expected LastBackupTime=%v, got %v", backupTime, cl.Status.LastBackupTime)
	}
	if cond, ok := cl.Status.GetCondition(ConditionBackupHealthy); !ok || cond.Status != ConditionTrue {
		t.Fatalf("expected BackupHealthy=True, got %+v", cond)
	}
	if cond, ok := cl.Status.GetCondition(ConditionTLSCertsValid); !ok || cond.Status != ConditionTrue {
		t.Fatalf("expected TLSCertsValid=True, got %+v", cond)
	}
	api.mu.Lock()
	cj := api.cronJobs[NamespacedName{Namespace: "vibedb", Name: "secure-backup"}]
	sts := api.statefulSets[NamespacedName{Namespace: "vibedb", Name: "secure-shards"}]
	api.mu.Unlock()
	if cj == nil || cj.Spec.Schedule != "0 2 * * *" {
		t.Fatalf("expected backup CronJob with schedule '0 2 * * *', got %+v", cj)
	}
	hashV1 := sts.Spec.Template.Metadata.Annotations[AnnotationTLSHash]
	if hashV1 == "" {
		t.Fatal("expected TLS hash annotation on StatefulSet pod template")
	}

	// Second reconcile must NOT re-run one-shot restore!
	if _, err := rec.Reconcile(t.Context(), key); err != nil {
		t.Fatal(err)
	}
	if restoreCalls.Load() != 1 {
		t.Fatalf("one-shot restore re-executed unexpectedly: count=%d", restoreCalls.Load())
	}

	// Rotate TLS secret to certV2 -> pod template annotation updates & triggers controlled rolling reload!
	certV2 := generateSelfSignedCertPEM(t, now.Add(-time.Minute), now.Add(60*24*time.Hour))
	api.putSecret(&Secret{
		Metadata: ObjectMeta{Name: "secure-tls", Namespace: "vibedb"},
		Data:     map[string][]byte{"tls.crt": certV2},
	})

	// Roll through all 3 shard pods (2 followers + 1 leader with TransferLeadershipAndDrain) + final converge pass.
	for pass := 0; pass < 4; pass++ {
		if _, err := rec.Reconcile(t.Context(), key); err != nil {
			t.Fatalf("TLS rotation pass %d: %v", pass, err)
		}
	}
	api.mu.Lock()
	stsAfter := api.statefulSets[NamespacedName{Namespace: "vibedb", Name: "secure-shards"}]
	api.mu.Unlock()
	hashV2 := stsAfter.Spec.Template.Metadata.Annotations[AnnotationTLSHash]
	if hashV2 == "" || hashV2 == hashV1 {
		t.Fatalf("expected rotated TLS hash annotation to change: v1=%q v2=%q", hashV1, hashV2)
	}
	// Leader must have been transferred & drained before deletion during TLS rotation too!
	if idxDrain, idxDel := log.IndexOf("transfer-and-drain:secure-shards-0"), log.IndexOf("delete-pod:secure-shards-0"); idxDrain < 0 || idxDel < 0 || idxDrain >= idxDel {
		t.Fatalf("TLS rotation must transfer & drain leader before deleting leader pod; events=%v", log.Snapshot())
	}
	if cl := api.getCluster("vibedb", "secure"); cl.Status.Phase != PhaseRunning || cl.Status.TLSSecretHash != hashV2 {
		t.Fatalf("expected Running with updated TLS hash, got %+v", cl.Status)
	}

	// Disable backup -> CronJob must be deleted.
	api.updateClusterSpec("vibedb", "secure", func(c *VibeDBCluster) {
		c.Spec.Backup.Enabled = false
	})
	if _, err := rec.Reconcile(t.Context(), key); err != nil {
		t.Fatal(err)
	}
	api.mu.Lock()
	_, cjStillExists := api.cronJobs[NamespacedName{Namespace: "vibedb", Name: "secure-backup"}]
	api.mu.Unlock()
	if cjStillExists {
		t.Fatal("expected backup CronJob deleted when spec.backup.enabled=false")
	}

	// Expired TLS cert -> TLSCertsValid=False (CertificateExpired), Phase=Degraded, and MUST NOT roll pods onto expired cert!
	eventsBeforeExpired := len(log.Snapshot())
	expiredCert := generateSelfSignedCertPEM(t, now.Add(-48*time.Hour), now.Add(-time.Hour))
	api.putSecret(&Secret{
		Metadata: ObjectMeta{Name: "secure-tls", Namespace: "vibedb"},
		Data:     map[string][]byte{"tls.crt": expiredCert},
	})
	if _, err := rec.Reconcile(t.Context(), key); err != nil {
		t.Fatal(err)
	}
	if len(log.Snapshot()) != eventsBeforeExpired {
		t.Fatalf("must not roll pods onto an expired TLS certificate; events=%v", log.Snapshot())
	}
	cl = api.getCluster("vibedb", "secure")
	if cl.Status.Phase != PhaseDegraded {
		t.Fatalf("expected Phase=Degraded on expired TLS cert, got %q", cl.Status.Phase)
	}
	tlsCond, ok := cl.Status.GetCondition(ConditionTLSCertsValid)
	if !ok || tlsCond.Status != ConditionFalse || tlsCond.Reason != "CertificateExpired" {
		t.Fatalf("expected TLSCertsValid=False (CertificateExpired), got %+v", tlsCond)
	}

	// Paused cluster skips reconciliation cleanly.
	api.updateClusterSpec("vibedb", "secure", func(c *VibeDBCluster) {
		c.Spec.Paused = true
	})
	if res, err := rec.Reconcile(t.Context(), key); err != nil || res.Requeue {
		t.Fatalf("paused reconcile: res=%+v err=%v", res, err)
	}
	cl = api.getCluster("vibedb", "secure")
	if readyCond, ok := cl.Status.GetCondition(ConditionReady); !ok || readyCond.Reason != "ReconciliationPaused" {
		t.Fatalf("expected ReconciliationPaused condition, got %+v", readyCond)
	}
}

func waitUntil(t *testing.T, timeout time.Duration, pred func() bool, desc string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if pred() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}
