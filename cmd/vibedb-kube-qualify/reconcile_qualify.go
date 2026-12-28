package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/internal/clusterversion"
	"github.com/thesyncim/vibedb/internal/gatewayruntime"
	"github.com/thesyncim/vibedb/internal/kubeoperator"
)

type reconcileQualifyOptions struct {
	crdManifest        string
	operatorManifest   string
	namespace          string
	cluster            string
	initialImage       string
	targetImage        string
	kubeconfig         string
	inCluster          bool
	requireLiveCluster bool
	timeout            time.Duration
}

type reconcileQualificationEvidence struct {
	Format                    uint16   `json:"format"`
	Mode                      string   `json:"mode"`
	Namespace                 string   `json:"namespace"`
	Cluster                   string   `json:"cluster"`
	CRDManifestValid          bool     `json:"crd_manifest_valid"`
	OperatorManifestValid     bool     `json:"operator_manifest_valid"`
	LiveCRDVerified           bool     `json:"live_crd_verified"`
	LiveClusterVerified       bool     `json:"live_cluster_verified"`
	ShardPDBMinAvailable      int32    `json:"shard_pdb_min_available"`
	GatewayPDBMinAvailable    int32    `json:"gateway_pdb_min_available"`
	PDBEnforcementVerified    bool     `json:"pdb_enforcement_verified"`
	LeaderTransferredFirst    bool     `json:"leader_transferred_first"`
	RaftCatchUpGated          bool     `json:"raft_catchup_gated"`
	MixedVersionGatedOff      bool     `json:"mixed_version_gated_off"`
	DowngradeFenced           bool     `json:"downgrade_fenced"`
	ScaleLifecycleVerified    bool     `json:"scale_lifecycle_verified"`
	FinalizerTeardownVerified bool     `json:"finalizer_teardown_verified"`
	InitialActiveVersion      string   `json:"initial_active_version"`
	FinalActiveVersion        string   `json:"final_active_version"`
	ShardRollOrder            []string `json:"shard_roll_order"`
	DurationMillis            int64    `json:"duration_millis"`
}

func parseReconcileQualifyOptions(arguments []string) (reconcileQualifyOptions, error) {
	flags := flag.NewFlagSet("reconcile-qualify", flag.ContinueOnError)
	var opts reconcileQualifyOptions
	flags.StringVar(&opts.crdManifest, "crd-manifest", "", "path to deploy/kubernetes/crd-vibedbcluster.yaml (auto-discovered if empty)")
	flags.StringVar(&opts.operatorManifest, "operator-manifest", "", "path to deploy/kubernetes/operator.yaml (auto-discovered if empty)")
	flags.StringVar(&opts.namespace, "namespace", "vibedb-qualify", "Kubernetes namespace for qualification")
	flags.StringVar(&opts.cluster, "cluster", "qualify", "VibeDBCluster resource name")
	flags.StringVar(&opts.initialImage, "initial-image", "ghcr.io/thesyncim/vibedb:v1.0.0", "initial cluster image for rolling upgrade qualification")
	flags.StringVar(&opts.targetImage, "target-image", "ghcr.io/thesyncim/vibedb:v1.1.0", "target cluster image for rolling upgrade qualification")
	flags.StringVar(&opts.kubeconfig, "kubeconfig", "", "optional kubeconfig path to also qualify a live Kubernetes/kind cluster")
	flags.BoolVar(&opts.inCluster, "in-cluster", false, "use in-cluster Kubernetes config to also qualify a live cluster")
	flags.BoolVar(&opts.requireLiveCluster, "require-live-cluster", false, "in live mode, fail if the named VibeDBCluster is not present and Running")
	flags.DurationVar(&opts.timeout, "timeout", 30*time.Second, "whole reconcile qualification deadline")

	if err := flags.Parse(arguments); err != nil || flags.NArg() != 0 {
		return reconcileQualifyOptions{}, fmt.Errorf("%w: invalid reconcile-qualify flags", errQualification)
	}
	if !validDNSLabel(opts.namespace) || !validDNSLabel(opts.cluster) {
		return reconcileQualifyOptions{}, fmt.Errorf("%w: namespace and cluster must be valid DNS labels", errQualification)
	}
	if opts.inCluster && opts.kubeconfig != "" {
		return reconcileQualifyOptions{}, fmt.Errorf("%w: -in-cluster and -kubeconfig are mutually exclusive", errQualification)
	}
	if opts.requireLiveCluster && !opts.inCluster && opts.kubeconfig == "" {
		return reconcileQualifyOptions{}, fmt.Errorf("%w: -require-live-cluster requires -kubeconfig or -in-cluster", errQualification)
	}
	if opts.timeout <= 0 || opts.timeout > 5*time.Minute {
		return reconcileQualifyOptions{}, fmt.Errorf("%w: -timeout must be between 1ns and 5m", errQualification)
	}
	initVer, ok1 := clusterversion.TargetVersionFromImage(opts.initialImage)
	tgtVer, ok2 := clusterversion.TargetVersionFromImage(opts.targetImage)
	if !ok1 || !ok2 || tgtVer.Compare(initVer) <= 0 || !clusterversion.IsAdjacentUpgradeStep(initVer, tgtVer) {
		return reconcileQualifyOptions{}, fmt.Errorf("%w: images %q -> %q must form a valid N -> N+1 version pair",
			errQualification, opts.initialImage, opts.targetImage)
	}
	return opts, nil
}

func runReconcileQualify(arguments []string, stdout io.Writer) error {
	opts, err := parseReconcileQualifyOptions(arguments)
	if err != nil {
		return err
	}
	started := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), opts.timeout)
	defer cancel()

	crdPath, err := resolveManifestPath(opts.crdManifest, filepath.Join("deploy", "kubernetes", "crd-vibedbcluster.yaml"))
	if err != nil {
		return fmt.Errorf("%w: resolve CRD manifest: %v", errQualification, err)
	}
	opPath, err := resolveManifestPath(opts.operatorManifest, filepath.Join("deploy", "kubernetes", "operator.yaml"))
	if err != nil {
		return fmt.Errorf("%w: resolve operator manifest: %v", errQualification, err)
	}

	if err := kubeoperator.ValidateCRDManifestFile(crdPath); err != nil {
		return fmt.Errorf("%w: CRD manifest validation failed: %v", errQualification, err)
	}
	if err := kubeoperator.ValidateOperatorManifestFile(opPath); err != nil {
		return fmt.Errorf("%w: operator manifest validation failed: %v", errQualification, err)
	}

	evidence := reconcileQualificationEvidence{
		Format:                1,
		Mode:                  "self-contained",
		Namespace:             opts.namespace,
		Cluster:               opts.cluster,
		CRDManifestValid:      true,
		OperatorManifestValid: true,
	}

	if opts.inCluster || opts.kubeconfig != "" {
		evidence.Mode = "live-kind"
		liveClusterOK, liveErr := verifyLiveKubernetesCluster(ctx, opts)
		if liveErr != nil {
			return fmt.Errorf("%w: live cluster qualification: %v", errQualification, liveErr)
		}
		evidence.LiveCRDVerified = true
		evidence.LiveClusterVerified = liveClusterOK
	}

	if err := runSelfContainedReconcileLifecycle(ctx, opts, &evidence); err != nil {
		return fmt.Errorf("%w: self-contained reconcile lifecycle: %v", errQualification, err)
	}
	evidence.DurationMillis = time.Since(started).Milliseconds()

	return writeEvidenceLine(stdout, &evidence)
}

func resolveManifestPath(explicit, repoRel string) (string, error) {
	if strings.TrimSpace(explicit) != "" {
		return filepath.Clean(explicit), nil
	}
	dir, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for {
		candidate := filepath.Join(dir, repoRel)
		if info, statErr := os.Stat(candidate); statErr == nil && !info.IsDir() {
			return candidate, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", fmt.Errorf("could not locate %s from working directory", repoRel)
		}
		dir = parent
	}
}

func verifyLiveKubernetesCluster(ctx context.Context, opts reconcileQualifyOptions) (bool, error) {
	var cfg kubeoperator.KubeClientConfig
	var err error
	if opts.inCluster {
		cfg, err = kubeoperator.LoadInClusterConfig()
	} else {
		cfg, err = kubeoperator.LoadKubeconfig(opts.kubeconfig)
	}
	if err != nil {
		return false, err
	}
	client, err := kubeoperator.NewHTTPKubeClient(cfg)
	if err != nil {
		return false, err
	}
	list, err := client.ListClusters(ctx, opts.namespace)
	if err != nil {
		return false, fmt.Errorf("list VibeDBCluster CRD in namespace %q: %w", opts.namespace, err)
	}
	var target *kubeoperator.VibeDBCluster
	for i := range list.Items {
		if list.Items[i].Metadata.Name == opts.cluster {
			target = &list.Items[i]
			break
		}
	}
	if target == nil {
		if opts.requireLiveCluster {
			return false, fmt.Errorf("VibeDBCluster %s/%s not found", opts.namespace, opts.cluster)
		}
		return false, nil
	}
	if target.Status.Phase != kubeoperator.PhaseRunning {
		return false, fmt.Errorf("VibeDBCluster %s/%s phase=%q, want Running", opts.namespace, opts.cluster, target.Status.Phase)
	}
	if target.Status.ReadyShards < target.MinQuorum() || target.Status.ReadyGateways < 1 {
		return false, fmt.Errorf("VibeDBCluster %s/%s degraded readyShards=%d readyGateways=%d",
			opts.namespace, opts.cluster, target.Status.ReadyShards, target.Status.ReadyGateways)
	}
	if cond, ok := target.Status.GetCondition(kubeoperator.ConditionQuorumHealthy); !ok || cond.Status != kubeoperator.ConditionTrue {
		return false, fmt.Errorf("VibeDBCluster %s/%s QuorumHealthy=%+v", opts.namespace, opts.cluster, cond)
	}
	sts, err := client.GetStatefulSet(ctx, opts.namespace, opts.cluster+"-shards")
	if err != nil {
		return false, fmt.Errorf("get shard StatefulSet: %w", err)
	}
	if sts.Spec.UpdateStrategy.Type != "OnDelete" {
		return false, fmt.Errorf("shard StatefulSet updateStrategy=%q, want OnDelete", sts.Spec.UpdateStrategy.Type)
	}
	return true, nil
}

func runSelfContainedReconcileLifecycle(
	ctx context.Context,
	opts reconcileQualifyOptions,
	evidence *reconcileQualificationEvidence,
) error {
	initVer, _ := clusterversion.TargetVersionFromImage(opts.initialImage)
	targetVer, _ := clusterversion.TargetVersionFromImage(opts.targetImage)

	tmpDir, err := os.MkdirTemp("", "vibedb-reconcile-qualify-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmpDir)

	log := &qualifyEventLog{}
	kubeAPI := newQualifyKubeServer(log)
	defer kubeAPI.close()

	runtimeCluster, err := newQualifyRuntimeCluster(ctx, tmpDir, opts.cluster, initVer, targetVer, log)
	if err != nil {
		return err
	}
	defer runtimeCluster.close()

	kubeClient, err := kubeoperator.NewHTTPKubeClient(kubeoperator.KubeClientConfig{
		BaseURL:        kubeAPI.server.URL,
		RequestTimeout: 10 * time.Second,
	})
	if err != nil {
		return err
	}
	adminClient := kubeoperator.NewHTTPClusterAdminClient(kubeoperator.HTTPClusterAdminConfig{
		EndpointResolver: func(*kubeoperator.VibeDBCluster) string { return runtimeCluster.adminServer.URL },
		Timeout:          5 * time.Second,
	})
	upgradeCtrl := kubeoperator.NewHTTPUpgradeControlClient(kubeoperator.HTTPUpgradeControlConfig{
		EndpointResolver: func(*kubeoperator.VibeDBCluster) string { return runtimeCluster.coordinatorURL() },
		PeerEndpointsResolver: func(context.Context, *kubeoperator.VibeDBCluster) ([]string, error) {
			return runtimeCluster.allPeerEndpoints(), nil
		},
		GroupsResolver: func(context.Context, *kubeoperator.VibeDBCluster) ([]clusterversion.RaftGroupTopology, error) {
			return runtimeCluster.raftGroups(), nil
		},
		StartedBy: "vibedb-kube-qualify",
		Timeout:   5 * time.Second,
	})

	metrics := kubeoperator.NewOperatorMetrics()
	rec := kubeoperator.NewReconciler(kubeClient, adminClient, metrics)
	rec.UpgradeControl = upgradeCtrl
	rec.RequeueDelay = 5 * time.Millisecond

	kubeAPI.mu.Lock()
	kubeAPI.recreateShardReady = false
	kubeAPI.onShardRecreated = func(podName, image string) {
		runtimeCluster.setCaughtUp(podName, false, 16)
		_ = runtimeCluster.upgradePodToImage(ctx, podName, image)
	}
	kubeAPI.onGatewayUpdated = func(podName, image string) {
		_ = runtimeCluster.upgradePodToImage(ctx, podName, image)
	}
	kubeAPI.mu.Unlock()

	key := kubeoperator.NamespacedName{Namespace: opts.namespace, Name: opts.cluster}
	kubeAPI.putCluster(&kubeoperator.VibeDBCluster{
		Metadata: kubeoperator.ObjectMeta{Name: opts.cluster, Namespace: opts.namespace, Generation: 1},
		Spec: kubeoperator.VibeDBClusterSpec{
			Image:    opts.initialImage,
			Shards:   kubeoperator.ShardPoolSpec{Replicas: 3, StorageSize: "20Gi"},
			Gateways: kubeoperator.GatewayPoolSpec{Replicas: 2, ServiceType: "ClusterIP"},
		},
	})

	// 1. Initial converge at initialImage (3 shards, 2 gateways, ActiveVersion = initVer).
	if res, err := rec.Reconcile(ctx, key); err != nil || res.Requeue {
		return fmt.Errorf("initial reconcile: res=%+v err=%w", res, err)
	}
	cl := kubeAPI.getCluster(opts.namespace, opts.cluster)
	if cl == nil || cl.Status.Phase != kubeoperator.PhaseRunning || cl.Status.ReadyShards != 3 || cl.Status.ReadyGateways != 2 || cl.Status.ActiveVersion != initVer.String() {
		return fmt.Errorf("unexpected initial cluster status: %+v", cl)
	}
	evidence.InitialActiveVersion = cl.Status.ActiveVersion

	kubeAPI.mu.Lock()
	shardPDB := kubeAPI.pdbs[kubeoperator.NamespacedName{Namespace: opts.namespace, Name: opts.cluster + "-shards-pdb"}]
	gwPDB := kubeAPI.pdbs[kubeoperator.NamespacedName{Namespace: opts.namespace, Name: opts.cluster + "-gateways-pdb"}]
	kubeAPI.mu.Unlock()
	if shardPDB == nil || shardPDB.Spec.MinAvailable == nil || shardPDB.Spec.MinAvailable.IntVal != 2 {
		return fmt.Errorf("shard PDB missing or invalid: %+v", shardPDB)
	}
	if gwPDB == nil || gwPDB.Spec.MinAvailable == nil || gwPDB.Spec.MinAvailable.IntVal != 1 {
		return fmt.Errorf("gateway PDB missing or invalid: %+v", gwPDB)
	}
	evidence.ShardPDBMinAvailable = shardPDB.Spec.MinAvailable.IntVal
	evidence.GatewayPDBMinAvailable = gwPDB.Spec.MinAvailable.IntVal

	// 2. Verify PDB actively blocks disrupting a 2nd RF3 shard pod while 1 is unready!
	shard2 := opts.cluster + "-shards-2"
	shard1 := opts.cluster + "-shards-1"
	shard0 := opts.cluster + "-shards-0"
	kubeAPI.setPodReady(opts.namespace, shard2, false)
	if delErr := kubeClient.DeletePod(ctx, opts.namespace, shard1, nil); delErr == nil || !strings.Contains(delErr.Error(), "429") {
		return fmt.Errorf("PDB did not reject concurrent shard eviction: %v", delErr)
	}
	kubeAPI.setPodReady(opts.namespace, shard2, true)
	evidence.PDBEnforcementVerified = kubeAPI.pdbRejections.Load() == 1

	// 3. Leader-aware mixed-version rolling upgrade: initialImage -> targetImage.
	kubeAPI.updateClusterSpec(opts.namespace, opts.cluster, func(c *kubeoperator.VibeDBCluster) {
		c.Spec.Image = opts.targetImage
	})

	// Roll shard-2 (non-leader), prove Ready & Raft CaughtUp gate blocks rolling next pod!
	if res, err := rec.Reconcile(ctx, key); err != nil || !res.Requeue {
		return fmt.Errorf("roll shard-2: res=%+v err=%w", res, err)
	}
	if evs := log.Snapshot(); !slices.Equal(evs, []string{"delete-pod:" + shard2}) {
		return fmt.Errorf("expected non-leader %s rolled first, got %v", shard2, evs)
	}
	if _, err := rec.Reconcile(ctx, key); err != nil {
		return fmt.Errorf("wait-ready shard-2: %w", err)
	}
	kubeAPI.setPodReady(opts.namespace, shard2, true)
	if _, err := rec.Reconcile(ctx, key); err != nil {
		return fmt.Errorf("wait-catchup shard-2: %w", err)
	}
	if len(log.Snapshot()) != 1 {
		return fmt.Errorf("reconciler rolled next pod before Raft catch-up: %v", log.Snapshot())
	}
	evidence.RaftCatchUpGated = true

	// Confirm N+1 features stay gated OFF across ALL 5 pods while mixed & premature Finalize fails!
	rawAdmin := gatewayruntime.NewUpgradeAdminClient(nil, 5*time.Second)
	if _, ferr := rawAdmin.Finalize(ctx, runtimeCluster.coordinatorURL(), gatewayruntime.UpgradeFinalizeRequest{
		Endpoints: runtimeCluster.allPeerEndpoints(),
	}); ferr == nil || !strings.Contains(ferr.Error(), "target_not_supported_by_all_nodes") {
		return fmt.Errorf("premature Finalize while mixed = %v, want target_not_supported_by_all_nodes", ferr)
	}
	for _, podName := range runtimeCluster.allPodNames() {
		if _, err := runtimeCluster.pod(podName).coordinator().Sync(ctx); err != nil {
			return fmt.Errorf("sync %s mid-roll: %w", podName, err)
		}
		g := runtimeCluster.pod(podName).coordinator().FeatureGate()
		if g.ActiveVersion() != initVer || g.Enabled(clusterversion.FeatureRollingUpgradeV1) || g.Enabled(clusterversion.FeatureMultiColumnUnique) {
			return fmt.Errorf("pod %s enabled N+1 features prematurely while mixed", podName)
		}
	}
	evidence.MixedVersionGatedOff = true

	// Mark shard-2 caught up -> roll shard-1 (second non-leader).
	runtimeCluster.setCaughtUp(shard2, true, 0)
	if _, err := rec.Reconcile(ctx, key); err != nil {
		return fmt.Errorf("roll shard-1: %w", err)
	}
	kubeAPI.setPodReady(opts.namespace, shard1, true)
	runtimeCluster.setCaughtUp(shard1, true, 0)

	// Roll shard-0 (leader strictly LAST) -> verify TransferLeadershipAndDrain BEFORE DeletePod!
	if _, err := rec.Reconcile(ctx, key); err != nil {
		return fmt.Errorf("roll leader shard-0: %w", err)
	}
	drainIdx := log.IndexOf("transfer-and-drain:" + shard0)
	delIdx := log.IndexOf("delete-pod:" + shard0)
	if drainIdx < 0 || delIdx < 0 || drainIdx >= delIdx {
		return fmt.Errorf("leader transfer-and-drain did not precede delete-pod: %v", log.Snapshot())
	}
	evidence.LeaderTransferredFirst = true
	evidence.ShardRollOrder = []string{shard2, shard1, shard0}

	// Bring shard-0 Ready + CaughtUp -> final reconcile finalizes ActiveVersion -> targetVer!
	kubeAPI.setPodReady(opts.namespace, shard0, true)
	runtimeCluster.setCaughtUp(shard0, true, 0)
	if res, err := rec.Reconcile(ctx, key); err != nil || res.Requeue {
		return fmt.Errorf("finalize reconcile: res=%+v err=%w", res, err)
	}
	cl = kubeAPI.getCluster(opts.namespace, opts.cluster)
	if cl.Status.Phase != kubeoperator.PhaseRunning || cl.Status.ActiveVersion != targetVer.String() {
		return fmt.Errorf("post-finalize cluster status unexpected: %+v", cl.Status)
	}
	for _, podName := range runtimeCluster.allPodNames() {
		if _, err := runtimeCluster.pod(podName).coordinator().Sync(ctx); err != nil {
			return fmt.Errorf("post-finalize sync %s: %w", podName, err)
		}
		g := runtimeCluster.pod(podName).coordinator().FeatureGate()
		if g.ActiveVersion() != targetVer || !g.Enabled(clusterversion.FeatureRollingUpgradeV1) || !g.Enabled(clusterversion.FeatureMultiColumnUnique) {
			return fmt.Errorf("pod %s did not activate %s FeatureGate post-finalize", podName, targetVer)
		}
	}
	metricsResp, err := http.Get(runtimeCluster.coordinatorURL() + "/metrics")
	if err != nil {
		return fmt.Errorf("scrape finalized pod /metrics: %w", err)
	}
	metricsRaw, readErr := io.ReadAll(metricsResp.Body)
	_ = metricsResp.Body.Close()
	if readErr != nil || metricsResp.StatusCode != http.StatusOK {
		return fmt.Errorf("scrape finalized pod /metrics status=%d err=%v", metricsResp.StatusCode, readErr)
	}
	wantActiveMetric := fmt.Sprintf(`vibedb_cluster_active_version_info{active_version=%q,target_version="",phase="finalized"} 1`, targetVer.String())
	if !strings.Contains(string(metricsRaw), wantActiveMetric) {
		return fmt.Errorf("finalized pod /metrics missing %s", wantActiveMetric)
	}
	evidence.FinalActiveVersion = cl.Status.ActiveVersion

	// 4. Verify downgrade fencing post-finalize.
	kubeAPI.updateClusterSpec(opts.namespace, opts.cluster, func(c *kubeoperator.VibeDBCluster) {
		c.Spec.Image = opts.initialImage
	})
	if _, err := rec.Reconcile(ctx, key); !errors.Is(err, clusterversion.ErrVersionDowngrade) {
		return fmt.Errorf("post-finalize downgrade err = %v, want ErrVersionDowngrade", err)
	}
	// Restore targetImage and verify convergence.
	kubeAPI.updateClusterSpec(opts.namespace, opts.cluster, func(c *kubeoperator.VibeDBCluster) {
		c.Spec.Image = opts.targetImage
	})
	if _, err := rec.Reconcile(ctx, key); err != nil {
		return fmt.Errorf("restore target image reconcile: %w", err)
	}
	evidence.DowngradeFenced = true

	// 5. Scale-out 3->5, safe scale-in 5->3, unsafe scale-in 3->2 refusal.
	kubeAPI.mu.Lock()
	kubeAPI.recreateShardReady = true
	kubeAPI.mu.Unlock()
	kubeAPI.updateClusterSpec(opts.namespace, opts.cluster, func(c *kubeoperator.VibeDBCluster) {
		c.Spec.Shards.Replicas = 5
	})
	if _, err := rec.Reconcile(ctx, key); err != nil {
		return fmt.Errorf("scale-out pass 1: %w", err)
	}
	if res, err := rec.Reconcile(ctx, key); err != nil || res.Requeue {
		return fmt.Errorf("scale-out pass 2: res=%+v err=%w", res, err)
	}
	kubeAPI.updateClusterSpec(opts.namespace, opts.cluster, func(c *kubeoperator.VibeDBCluster) {
		c.Spec.Shards.Replicas = 3
	})
	for pass := 0; pass < 3; pass++ {
		if _, err := rec.Reconcile(ctx, key); err != nil {
			return fmt.Errorf("scale-in pass %d: %w", pass, err)
		}
	}
	kubeAPI.updateClusterSpec(opts.namespace, opts.cluster, func(c *kubeoperator.VibeDBCluster) {
		c.Spec.Shards.Replicas = 2
	})
	if _, err := rec.Reconcile(ctx, key); !errors.Is(err, kubeoperator.ErrUnsafeScaleBelowQuorum) {
		return fmt.Errorf("unsafe scale-in 3->2 err = %v, want ErrUnsafeScaleBelowQuorum", err)
	}
	kubeAPI.updateClusterSpec(opts.namespace, opts.cluster, func(c *kubeoperator.VibeDBCluster) {
		c.Spec.Shards.Replicas = 3
	})
	if _, err := rec.Reconcile(ctx, key); err != nil {
		return fmt.Errorf("restore 3 shards: %w", err)
	}
	evidence.ScaleLifecycleVerified = true

	// 6. Run live Controller loop (Watch + Leader Election Lease + /healthz /readyz /metrics) to tear down finalizer cleanly!
	ctrl := kubeoperator.NewController(kubeClient, rec, kubeoperator.ControllerConfig{
		Namespace:               opts.namespace,
		ResyncPeriod:            time.Hour,
		Workers:                 1,
		MetricsAddr:             "127.0.0.1:0",
		LeaderElect:             true,
		LeaderElectionNamespace: opts.namespace,
		LeaderElectionLeaseName: "vibedb-qualify-leader",
		LeaderElectionIdentity:  "qualify-operator-0",
		LeaseDuration:           5 * time.Second,
		LeaseRenewInterval:      50 * time.Millisecond,
		WatchBackoffMin:         10 * time.Millisecond,
		WatchBackoffMax:         50 * time.Millisecond,
		QueueBaseDelay:          10 * time.Millisecond,
		QueueMaxDelay:           100 * time.Millisecond,
	})
	ctrlCtx, ctrlCancel := context.WithCancel(ctx)
	ctrlDone := make(chan error, 1)
	go func() { ctrlDone <- ctrl.Run(ctrlCtx) }()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if ctrl.BoundMetricsAddr() != "" && metrics.Ready() {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if ctrl.BoundMetricsAddr() == "" || !metrics.Ready() {
		ctrlCancel()
		<-ctrlDone
		return errors.New("controller did not become ready with leader lease")
	}
	for _, ep := range []string{"/healthz", "/readyz", "/metrics"} {
		resp, gerr := http.Get("http://" + ctrl.BoundMetricsAddr() + ep)
		if gerr != nil {
			ctrlCancel()
			<-ctrlDone
			return fmt.Errorf("controller probe %s: %w", ep, gerr)
		}
		_, _ = io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			ctrlCancel()
			<-ctrlDone
			return fmt.Errorf("controller probe %s status=%d", ep, resp.StatusCode)
		}
	}

	kubeAPI.markDeleting(opts.namespace, opts.cluster)
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if kubeAPI.getCluster(opts.namespace, opts.cluster) == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if kubeAPI.getCluster(opts.namespace, opts.cluster) != nil {
		ctrlCancel()
		<-ctrlDone
		return errors.New("controller did not complete finalizer deletion teardown")
	}
	evidence.FinalizerTeardownVerified = true

	ctrlCancel()
	select {
	case runErr := <-ctrlDone:
		if runErr != nil {
			return fmt.Errorf("controller graceful shutdown: %w", runErr)
		}
	case <-time.After(5 * time.Second):
		return errors.New("controller did not shut down within 5s")
	}
	return nil
}
