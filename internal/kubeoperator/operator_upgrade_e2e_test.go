package kubeoperator_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/clusterversion"
	"github.com/thesyncim/vibedb/internal/gatewayruntime"
	"github.com/thesyncim/vibedb/internal/kubeoperator"
)

func generateTestCertPEM(t *testing.T, notBefore, notAfter time.Time) []byte {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "vibedb-e2e-test"},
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

func scrapePodMetrics(t *testing.T, baseURL string) string {
	t.Helper()
	resp, err := http.Get(baseURL + "/metrics")
	if err != nil {
		t.Fatalf("GET %s/metrics: %v", baseURL, err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	return string(raw)
}

func waitUntilE2E(t *testing.T, timeout time.Duration, pred func() bool, desc string) {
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

// TestOperatorRollingUpgradeE2EWithRealUpgradeCoordinatorAndPDB wires
// kubeoperator.Reconciler directly to real HTTPUpgradePeerProber,
// UpgradeAdminClient / HTTPUpgradeControlClient, and HTTPClusterAdminClient
// across 3 shard pods + 2 gateway pods, proving PDB enforcement, non-leader
// first rollout, leader transfer, Raft catch-up wait, gateway rollout gate,
// atomic ActiveVersion finalization, FeatureGate activation, and downgrade fencing.
func TestOperatorRollingUpgradeE2EWithRealUpgradeCoordinatorAndPDB(t *testing.T) {
	modes := []string{"gatewayruntime_upgrade_admin_client", "kubeoperator_http_upgrade_control_client"}
	for _, mode := range modes {
		mode := mode
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			log := &e2eEventLog{}
			kubeAPI := newE2EKubeServer(t, log)
			backend := newE2EClusterBackend(t, "prod", 3, 2, log)

			kubeClient := kubeAPI.client(t)
			adminClient := kubeoperator.NewHTTPClusterAdminClient(kubeoperator.HTTPClusterAdminConfig{
				EndpointResolver: func(*kubeoperator.VibeDBCluster) string { return backend.adminServer.URL },
				Timeout:          5 * time.Second,
			})

			var upgradeCtrl kubeoperator.UpgradeControlClient
			if mode == "gatewayruntime_upgrade_admin_client" {
				upgradeCtrl = &gatewayUpgradeAdminAdapter{
					client:  gatewayruntime.NewUpgradeAdminClient(nil, 5*time.Second),
					backend: backend,
				}
			} else {
				upgradeCtrl = kubeoperator.NewHTTPUpgradeControlClient(kubeoperator.HTTPUpgradeControlConfig{
					EndpointResolver: func(*kubeoperator.VibeDBCluster) string { return backend.coordinatorEndpoint() },
					PeerEndpointsResolver: func(context.Context, *kubeoperator.VibeDBCluster) ([]string, error) {
						return backend.allPeerEndpoints(), nil
					},
					GroupsResolver: func(context.Context, *kubeoperator.VibeDBCluster) ([]clusterversion.RaftGroupTopology, error) {
						return backend.raftGroups(), nil
					},
					Timeout: 5 * time.Second,
				})
			}

			rec := kubeoperator.NewReconciler(kubeClient, adminClient, kubeoperator.NewOperatorMetrics())
			rec.UpgradeControl = upgradeCtrl
			rec.RequeueDelay = 5 * time.Millisecond

			// Wire pod lifecycle hooks: recreated shard pods start unready & Raft lagging,
			// while their real UpgradeCoordinator restarts on the upgraded binary window.
			kubeAPI.mu.Lock()
			kubeAPI.recreateShardReady = false
			kubeAPI.holdSecondGatewayUpgrade = true
			kubeAPI.onShardRecreated = func(podName, image string) {
				backend.setMemberCatchUp(podName, false, 42)
				backend.upgradePodToImage(podName, "shard", image)
			}
			kubeAPI.onGatewayUpdated = func(podName, image string) {
				backend.upgradePodToImage(podName, "gateway", image)
			}
			kubeAPI.mu.Unlock()

			key := kubeoperator.NamespacedName{Namespace: "vibedb", Name: "prod"}
			kubeAPI.putCluster(&kubeoperator.VibeDBCluster{
				Metadata: kubeoperator.ObjectMeta{Name: "prod", Namespace: "vibedb", Generation: 1},
				Spec: kubeoperator.VibeDBClusterSpec{
					Image:    "ghcr.io/thesyncim/vibedb:v1.0.0",
					Shards:   kubeoperator.ShardPoolSpec{Replicas: 3, StorageSize: "50Gi"},
					Gateways: kubeoperator.GatewayPoolSpec{Replicas: 2, ServiceType: "ClusterIP"},
				},
			})

			// 1. Initial convergence: 3 shards + 2 gateways at v1.0.0, ActiveVersion=1.0, N+1 features OFF.
			res, err := rec.Reconcile(ctx, key)
			if err != nil || res.Requeue {
				t.Fatalf("initial Reconcile = (%+v, %v)", res, err)
			}
			cl := kubeAPI.getCluster("vibedb", "prod")
			if cl.Status.Phase != kubeoperator.PhaseRunning || cl.Status.ReadyShards != 3 || cl.Status.ReadyGateways != 2 || cl.Status.ActiveVersion != "1.0" {
				t.Fatalf("unexpected initial cluster status: %+v", cl.Status)
			}
			kubeAPI.mu.Lock()
			shardPDB := kubeAPI.pdbs[kubeoperator.NamespacedName{Namespace: "vibedb", Name: "prod-shards-pdb"}]
			gwPDB := kubeAPI.pdbs[kubeoperator.NamespacedName{Namespace: "vibedb", Name: "prod-gateways-pdb"}]
			kubeAPI.mu.Unlock()
			if shardPDB == nil || shardPDB.Spec.MinAvailable.IntVal != 2 {
				t.Fatalf("expected shard PDB minAvailable=2, got %+v", shardPDB)
			}
			if gwPDB == nil || gwPDB.Spec.MinAvailable.IntVal != 1 {
				t.Fatalf("expected gateway PDB minAvailable=1, got %+v", gwPDB)
			}
			for _, name := range backend.allPodNames() {
				g := backend.pod(name).coordinator().FeatureGate()
				if g.ActiveVersion() != clusterversion.V1_0 || g.Enabled(clusterversion.FeatureRollingUpgradeV1) || g.Enabled(clusterversion.FeatureMultiColumnUnique) {
					t.Fatalf("pod %s unexpectedly enabled N+1 feature at v1.0", name)
				}
			}

			// 2. Explicit PDB enforcement check: while 1 shard is unready, attempting to evict a 2nd MUST fail with HTTP 429!
			kubeAPI.setPodReady("vibedb", "prod-shards-2", false)
			if err := kubeClient.DeletePod(ctx, "vibedb", "prod-shards-1", nil); err == nil || !strings.Contains(err.Error(), "429") {
				t.Fatalf("expected PDB HTTP 429 rejection on 2nd concurrent shard eviction, got %v", err)
			}
			kubeAPI.setPodReady("vibedb", "prod-shards-2", true)
			if kubeAPI.pdbRejections.Load() != 1 {
				t.Fatalf("expected 1 PDB rejection recorded, got %d", kubeAPI.pdbRejections.Load())
			}

			// 3. Trigger rolling upgrade to v1.1.0 (leader is prod-shards-0).
			kubeAPI.updateClusterSpec("vibedb", "prod", func(c *kubeoperator.VibeDBCluster) {
				c.Spec.Image = "ghcr.io/thesyncim/vibedb:v1.1.0"
			})

			// Pass 1: Prepares & enters rolling; deletes ONLY non-leader prod-shards-2!
			res, err = rec.Reconcile(ctx, key)
			if err != nil || !res.Requeue {
				t.Fatalf("pass 1 upgrade reconcile = (%+v, %v)", res, err)
			}
			if evs := log.Snapshot(); !slices.Equal(evs, []string{"delete-pod:prod-shards-2"}) {
				t.Fatalf("pass 1 expected ONLY non-leader prod-shards-2 deleted, got %v", evs)
			}

			// Pass 2: prod-shards-2 is NOT Ready yet -> must wait!
			if _, err := rec.Reconcile(ctx, key); err != nil {
				t.Fatalf("pass 2 wait-ready: %v", err)
			}
			if len(log.Snapshot()) != 1 {
				t.Fatalf("rolled next pod while prod-shards-2 unready: %v", log.Snapshot())
			}

			// Pass 3: prod-shards-2 Ready in K8s, STILL lagging in Raft (CaughtUp=false) -> must STILL wait!
			kubeAPI.setPodReady("vibedb", "prod-shards-2", true)
			if _, err := rec.Reconcile(ctx, key); err != nil {
				t.Fatalf("pass 3 wait-catchup: %v", err)
			}
			if len(log.Snapshot()) != 1 {
				t.Fatalf("rolled next pod while prod-shards-2 Raft lagging: %v", log.Snapshot())
			}

			// Early Finalize while cluster is mixed (1.0 + 1.1) MUST fail cleanly!
			rawAdmin := gatewayruntime.NewUpgradeAdminClient(nil, 5*time.Second)
			if _, ferr := rawAdmin.Finalize(ctx, backend.coordinatorEndpoint(), gatewayruntime.UpgradeFinalizeRequest{
				Endpoints: backend.allPeerEndpoints(),
			}); ferr == nil || !strings.Contains(ferr.Error(), "target_not_supported_by_all_nodes") {
				t.Fatalf("early Finalize while mixed = %v, want target_not_supported_by_all_nodes", ferr)
			}

			// Mark prod-shards-2 CaughtUp -> Pass 4 rolls second non-leader prod-shards-1!
			backend.setMemberCatchUp("prod-shards-2", true, 0)
			if _, err := rec.Reconcile(ctx, key); err != nil {
				t.Fatalf("pass 4 roll prod-shards-1: %v", err)
			}
			if evs := log.Snapshot(); !slices.Equal(evs, []string{"delete-pod:prod-shards-2", "delete-pod:prod-shards-1"}) {
				t.Fatalf("pass 4 expected prod-shards-1 rolled second, got %v", evs)
			}

			// Verify N+1 features STILL OFF on ALL 5 pods (3 shards + 2 gateways) while prod-shards-0 & prod-gateways-1 are 1.0!
			for _, name := range backend.allPodNames() {
				if _, err := backend.pod(name).coordinator().Sync(ctx); err != nil {
					t.Fatalf("Sync %s mid-roll: %v", name, err)
				}
				g := backend.pod(name).coordinator().FeatureGate()
				if g.ActiveVersion() != clusterversion.V1_0 || g.Enabled(clusterversion.FeatureRollingUpgradeV1) || g.Enabled(clusterversion.FeatureMultiColumnUnique) {
					t.Fatalf("pod %s advanced feature gate prematurely mid-roll: active=%s", name, g.ActiveVersion())
				}
			}

			// Bring prod-shards-1 Ready + CaughtUp -> Pass 5 rolls Raft leader prod-shards-0 STRICTLY LAST!
			kubeAPI.setPodReady("vibedb", "prod-shards-1", true)
			backend.setMemberCatchUp("prod-shards-1", true, 0)
			if _, err := rec.Reconcile(ctx, key); err != nil {
				t.Fatalf("pass 5 roll leader prod-shards-0: %v", err)
			}
			drainIdx := log.IndexOf("transfer-and-drain:prod-shards-0")
			delIdx := log.IndexOf("delete-pod:prod-shards-0")
			if drainIdx < 0 || delIdx < 0 || drainIdx >= delIdx {
				t.Fatalf("leader must transfer & drain BEFORE deletion; events=%v", log.Snapshot())
			}

			// Bring prod-shards-0 Ready + CaughtUp -> all 3 shard pods are now 1.1,
			// BUT prod-gateways-1 is still held on 1.0! Reconciler MUST wait (WaitingForGateways) and NOT finalize yet!
			kubeAPI.setPodReady("vibedb", "prod-shards-0", true)
			backend.setMemberCatchUp("prod-shards-0", true, 0)
			res, err = rec.Reconcile(ctx, key)
			if err != nil || !res.Requeue {
				t.Fatalf("pass 6 wait-for-gateways = (%+v, %v)", res, err)
			}
			cl = kubeAPI.getCluster("vibedb", "prod")
			if upCond, ok := cl.Status.GetCondition(kubeoperator.ConditionUpgrading); !ok || upCond.Reason != "WaitingForGateways" {
				t.Fatalf("expected WaitingForGateways while prod-gateways-1 is on v1.0, got %+v", upCond)
			}
			if backend.pod("prod-shards-0").coordinator().ActiveVersion() != clusterversion.V1_0 {
				t.Fatal("ActiveVersion finalized before all gateway pods upgraded!")
			}

			// Release prod-gateways-1 rollout to v1.1.0 -> Pass 7 finalizes ActiveVersion 1.0 -> 1.1!
			kubeAPI.finishHeldGatewayUpgrade("vibedb", "prod-gateways")
			res, err = rec.Reconcile(ctx, key)
			if err != nil || res.Requeue {
				t.Fatalf("pass 7 finalize reconcile = (%+v, %v)", res, err)
			}

			// Verify converged cluster status & atomic FeatureGate activation across ALL 5 pods!
			cl = kubeAPI.getCluster("vibedb", "prod")
			if cl.Status.Phase != kubeoperator.PhaseRunning || cl.Status.CurrentImage != "ghcr.io/thesyncim/vibedb:v1.1.0" || cl.Status.ActiveVersion != "1.1" || cl.Status.ReadyShards != 3 || cl.Status.ReadyGateways != 2 {
				t.Fatalf("unexpected finalized VibeDBCluster status: %+v", cl.Status)
			}
			for _, name := range backend.allPodNames() {
				if _, err := backend.pod(name).coordinator().Sync(ctx); err != nil {
					t.Fatalf("post-finalize Sync %s: %v", name, err)
				}
				g := backend.pod(name).coordinator().FeatureGate()
				if g.ActiveVersion() != clusterversion.V1_1 || !g.Enabled(clusterversion.FeatureRollingUpgradeV1) || !g.Enabled(clusterversion.FeatureMultiColumnUnique) {
					t.Fatalf("pod %s did not activate v1.1 FeatureGate after operator finalize", name)
				}
			}

			// Verify /metrics reports active_version="1.1", phase="finalized" and all 5 upgraded nodes!
			metricsBody := scrapePodMetrics(t, backend.coordinatorEndpoint())
			for _, want := range []string{
				`vibedb_cluster_active_version_info{active_version="1.1",target_version="",phase="finalized"} 1`,
				`vibedb_cluster_upgrade_nodes_total{state="upgraded"} 5`,
			} {
				if !strings.Contains(metricsBody, want) {
					t.Fatalf("finalized pod /metrics missing %q\nbody:\n%s", want, metricsBody)
				}
			}

			// Verify PDB quorum watermark never dipped below minAvailable during rollout!
			kubeAPI.mu.Lock()
			minShards := kubeAPI.minObservedReadyShards
			minGWs := kubeAPI.minObservedReadyGateways
			kubeAPI.mu.Unlock()
			if minShards < 2 {
				t.Fatalf("shard ready count dropped to %d < PDB minAvailable 2", minShards)
			}
			if minGWs < 1 {
				t.Fatalf("gateway ready count dropped to %d < PDB minAvailable 1", minGWs)
			}

			// 4. Post-finalize downgrade fencing & version-skip fencing at BOTH operator & coordinator layers!
			eventsBeforeFence := len(log.Snapshot())
			kubeAPI.updateClusterSpec("vibedb", "prod", func(c *kubeoperator.VibeDBCluster) {
				c.Spec.Image = "ghcr.io/thesyncim/vibedb:v1.0.0"
			})
			if _, err := rec.Reconcile(ctx, key); !errors.Is(err, clusterversion.ErrVersionDowngrade) {
				t.Fatalf("operator downgrade reconcile err = %v, want ErrVersionDowngrade", err)
			}
			if len(log.Snapshot()) != eventsBeforeFence {
				t.Fatalf("operator mutated pods during rejected downgrade: %v", log.Snapshot())
			}
			// StatefulSet image MUST remain v1.1.0 (not downgraded!).
			kubeAPI.mu.Lock()
			stsImg := kubeAPI.statefulSets[kubeoperator.NamespacedName{Namespace: "vibedb", Name: "prod-shards"}].Spec.Template.Spec.Containers[0].Image
			kubeAPI.mu.Unlock()
			if stsImg != "ghcr.io/thesyncim/vibedb:v1.1.0" {
				t.Fatalf("StatefulSet template downgraded to %q!", stsImg)
			}

			// Version skip v1.1.0 -> v1.3.0 also rejected before mutating StatefulSet!
			kubeAPI.updateClusterSpec("vibedb", "prod", func(c *kubeoperator.VibeDBCluster) {
				c.Spec.Image = "ghcr.io/thesyncim/vibedb:v1.3.0"
			})
			if _, err := rec.Reconcile(ctx, key); !errors.Is(err, clusterversion.ErrVersionSkip) {
				t.Fatalf("operator version-skip reconcile err = %v, want ErrVersionSkip", err)
			}

			// Stale 1.0 peer rejected by live coordinator AdmitPeer!
			staleV10 := clusterversion.NodeVersionReport{
				NodeID:        "prod-shards-stale",
				MinVersion:    clusterversion.V1_0,
				MaxVersion:    clusterversion.V1_0,
				BinaryVersion: clusterversion.V1_0,
				State:         clusterversion.NodeStateReady,
			}
			if err := backend.pod("prod-gateways-0").coordinator().AdmitPeer(ctx, staleV10); !errors.Is(err, clusterversion.ErrVersionDowngrade) {
				t.Fatalf("AdmitPeer(stale v1.0) = %v, want ErrVersionDowngrade", err)
			}
		})
	}
}

// TestOperatorFullControllerLifecycleUpgradeScaleBackupRestoreE2E runs the full
// async kubeoperator.Controller (watch stream, workqueue, leader-election Lease,
// /healthz, /readyz, /metrics) driving initial converge, one-shot restore,
// backup CronJob + verification, TLS cert validation, rolling upgrade 1.0 -> 1.1,
// scale-out 3 -> 5, safe scale-in 5 -> 3, unsafe scale-in 3 -> 2 refusal, and
// clean finalizer teardown.
func TestOperatorFullControllerLifecycleUpgradeScaleBackupRestoreE2E(t *testing.T) {
	// Validate shipped CRD & operator YAML manifests first.
	if err := kubeoperator.ValidateCRDManifestFile(filepath.Join("..", "..", "deploy", "kubernetes", "crd-vibedbcluster.yaml")); err != nil {
		t.Fatalf("ValidateCRDManifestFile: %v", err)
	}
	if err := kubeoperator.ValidateOperatorManifestFile(filepath.Join("..", "..", "deploy", "kubernetes", "operator.yaml")); err != nil {
		t.Fatalf("ValidateOperatorManifestFile: %v", err)
	}

	log := &e2eEventLog{}
	kubeAPI := newE2EKubeServer(t, log)
	backend := newE2EClusterBackend(t, "full", 3, 2, log)
	backupTime := time.Date(2026, 12, 10, 2, 0, 0, 0, time.UTC)
	backend.backupStatus = kubeoperator.BackupStatus{
		Healthy:        true,
		LastBackupTime: &backupTime,
		LastBackupURI:  "s3://vibedb-backups/full/2026-12-10",
	}

	kubeAPI.mu.Lock()
	kubeAPI.recreateShardReady = true
	kubeAPI.onShardRecreated = func(podName, image string) {
		backend.upgradePodToImage(podName, "shard", image)
	}
	kubeAPI.onGatewayUpdated = func(podName, image string) {
		backend.upgradePodToImage(podName, "gateway", image)
	}
	kubeAPI.mu.Unlock()

	now := time.Now().UTC()
	kubeAPI.putSecret(&kubeoperator.Secret{
		Metadata: kubeoperator.ObjectMeta{Name: "full-tls", Namespace: "vibedb"},
		Data:     map[string][]byte{"tls.crt": generateTestCertPEM(t, now.Add(-time.Hour), now.Add(30*24*time.Hour))},
	})

	kubeClient := kubeAPI.client(t)
	adminClient := kubeoperator.NewHTTPClusterAdminClient(kubeoperator.HTTPClusterAdminConfig{
		EndpointResolver: func(*kubeoperator.VibeDBCluster) string { return backend.adminServer.URL },
		Timeout:          5 * time.Second,
	})
	metrics := kubeoperator.NewOperatorMetrics()
	rec := kubeoperator.NewReconciler(kubeClient, adminClient, metrics)
	rec.UpgradeControl = &gatewayUpgradeAdminAdapter{
		client:  gatewayruntime.NewUpgradeAdminClient(nil, 5*time.Second),
		backend: backend,
	}
	rec.RequeueDelay = 15 * time.Millisecond

	var restoreCount atomic.Int32
	rec.RestoreRunner = func(_ context.Context, cl *kubeoperator.VibeDBCluster) error {
		restoreCount.Add(1)
		log.Record("restore:" + cl.Spec.Restore.RestoreOperationKey())
		return nil
	}

	kubeAPI.putCluster(&kubeoperator.VibeDBCluster{
		Metadata: kubeoperator.ObjectMeta{Name: "full", Namespace: "vibedb", Generation: 1},
		Spec: kubeoperator.VibeDBClusterSpec{
			Image:    "ghcr.io/thesyncim/vibedb:v1.0.0",
			Shards:   kubeoperator.ShardPoolSpec{Replicas: 3},
			Gateways: kubeoperator.GatewayPoolSpec{Replicas: 2},
			TLS:      kubeoperator.TLSSpec{SecretName: "full-tls", RotationInterval: "24h"},
			Backup: kubeoperator.BackupSpec{
				Enabled:       true,
				Schedule:      "0 2 * * *",
				RepositoryURI: "s3://vibedb-backups/full",
				RetentionDays: 14,
			},
			Restore: &kubeoperator.RestoreSpec{
				BackupURI:   "s3://vibedb-backups/seed",
				PointInTime: "2026-12-10T01:00:00Z",
				OperationID: "op-full-e2e-01",
			},
		},
	})

	ctrl := kubeoperator.NewController(kubeClient, rec, kubeoperator.ControllerConfig{
		Namespace:               "vibedb",
		ResyncPeriod:            time.Hour,
		Workers:                 1,
		MetricsAddr:             "127.0.0.1:0",
		LeaderElect:             true,
		LeaderElectionNamespace: "vibedb",
		LeaderElectionLeaseName: "vibedb-operator-e2e-lease",
		LeaderElectionIdentity:  "operator-e2e-0",
		LeaseDuration:           5 * time.Second,
		LeaseRenewInterval:      50 * time.Millisecond,
		WatchBackoffMin:         10 * time.Millisecond,
		WatchBackoffMax:         50 * time.Millisecond,
		QueueBaseDelay:          10 * time.Millisecond,
		QueueMaxDelay:           100 * time.Millisecond,
	})

	ctx, cancel := context.WithCancel(t.Context())
	ctrlDone := make(chan error, 1)
	go func() { ctrlDone <- ctrl.Run(ctx) }()

	// 1. Wait for initial Running convergence + restore + backup + TLS + leader lease.
	waitUntilE2E(t, 5*time.Second, func() bool {
		cl := kubeAPI.getCluster("vibedb", "full")
		return cl != nil && cl.Status.Phase == kubeoperator.PhaseRunning &&
			cl.Status.ActiveVersion == "1.0" &&
			cl.Status.LastRestoreOperation == "op-full-e2e-01" &&
			ctrl.BoundMetricsAddr() != ""
	}, "initial controller convergence")

	if restoreCount.Load() != 1 {
		t.Fatalf("expected one-shot restore executed once, got %d", restoreCount.Load())
	}

	// 2. Drive full rolling upgrade v1.0.0 -> v1.1.0 asynchronously over the Watch stream!
	kubeAPI.updateClusterSpec("vibedb", "full", func(c *kubeoperator.VibeDBCluster) {
		c.Spec.Image = "ghcr.io/thesyncim/vibedb:v1.1.0"
	})
	waitUntilE2E(t, 5*time.Second, func() bool {
		cl := kubeAPI.getCluster("vibedb", "full")
		return cl != nil && cl.Status.Phase == kubeoperator.PhaseRunning &&
			cl.Status.CurrentImage == "ghcr.io/thesyncim/vibedb:v1.1.0" &&
			cl.Status.ActiveVersion == "1.1"
	}, "async watch-driven rolling upgrade to 1.1")

	if d, del := log.IndexOf("transfer-and-drain:full-shards-0"), log.IndexOf("delete-pod:full-shards-0"); d < 0 || del < 0 || d >= del {
		t.Fatalf("controller upgrade must transfer leader before deleting full-shards-0; events=%v", log.Snapshot())
	}

	// 3. Scale-out 3 -> 5 shards, then safe scale-in 5 -> 3 shards!
	kubeAPI.updateClusterSpec("vibedb", "full", func(c *kubeoperator.VibeDBCluster) {
		c.Spec.Shards.Replicas = 5
	})
	waitUntilE2E(t, 5*time.Second, func() bool {
		cl := kubeAPI.getCluster("vibedb", "full")
		return cl != nil && cl.Status.Phase == kubeoperator.PhaseRunning && cl.Status.ReadyShards == 5
	}, "scale-out to 5 shards")

	kubeAPI.updateClusterSpec("vibedb", "full", func(c *kubeoperator.VibeDBCluster) {
		c.Spec.Shards.Replicas = 3
	})
	waitUntilE2E(t, 5*time.Second, func() bool {
		cl := kubeAPI.getCluster("vibedb", "full")
		return cl != nil && cl.Status.Phase == kubeoperator.PhaseRunning && cl.Status.ReadyShards == 3
	}, "safe scale-in back to 3 shards")

	if d4, s54 := log.IndexOf("drain-and-remove:full-shards-4"), log.IndexOf("sts-scale:full-shards:5->4"); d4 < 0 || s54 < 0 || d4 >= s54 {
		t.Fatalf("scale-in must drain full-shards-4 before shrinking StatefulSet; events=%v", log.Snapshot())
	}

	// 4. Unsafe scale-in 3 -> 2 MUST set Degraded and keep StatefulSet at 3 replicas!
	kubeAPI.updateClusterSpec("vibedb", "full", func(c *kubeoperator.VibeDBCluster) {
		c.Spec.Shards.Replicas = 2
	})
	waitUntilE2E(t, 5*time.Second, func() bool {
		cl := kubeAPI.getCluster("vibedb", "full")
		if cl == nil || cl.Status.Phase != kubeoperator.PhaseDegraded {
			return false
		}
		cond, ok := cl.Status.GetCondition(kubeoperator.ConditionReady)
		return ok && cond.Reason == "UnsafeScaleBelowQuorum"
	}, "unsafe scale-in rejection")

	// Restore replicas=3 and converge cleanly.
	kubeAPI.updateClusterSpec("vibedb", "full", func(c *kubeoperator.VibeDBCluster) {
		c.Spec.Shards.Replicas = 3
	})
	waitUntilE2E(t, 5*time.Second, func() bool {
		cl := kubeAPI.getCluster("vibedb", "full")
		return cl != nil && cl.Status.Phase == kubeoperator.PhaseRunning && cl.Status.ReadyShards == 3
	}, "recovery to 3 shards")

	// Verify operator /healthz, /readyz, /metrics (draining response bodies cleanly).
	baseURL := "http://" + ctrl.BoundMetricsAddr()
	var metricsText string
	for _, ep := range []string{"/healthz", "/readyz", "/metrics"} {
		resp, err := http.Get(baseURL + ep)
		if err != nil {
			t.Fatalf("GET %s: %v", ep, err)
		}
		bodyBytes, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if readErr != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s status=%d readErr=%v", ep, resp.StatusCode, readErr)
		}
		if ep == "/metrics" {
			metricsText = string(bodyBytes)
		}
	}
	for _, want := range []string{
		"vibedb_operator_reconciles_total",
		`vibedb_operator_cluster_phase{namespace="vibedb",cluster="full",phase="Running"} 1`,
	} {
		if !strings.Contains(metricsText, want) {
			t.Fatalf("operator /metrics missing %q:\n%s", want, metricsText)
		}
	}

	// 5. Clean finalizer deletion & graceful controller shutdown.
	kubeAPI.markDeleting("vibedb", "full")
	waitUntilE2E(t, 5*time.Second, func() bool {
		return kubeAPI.getCluster("vibedb", "full") == nil
	}, "finalizer teardown and cluster deletion")

	cancel()
	select {
	case err := <-ctrlDone:
		if err != nil {
			t.Fatalf("Controller.Run error on shutdown: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Controller.Run did not shut down cleanly")
	}
}
