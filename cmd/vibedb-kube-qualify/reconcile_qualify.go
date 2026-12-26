package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/buildgate"
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/clusterversion"
	"github.com/thesyncim/vibedb/internal/gatewayruntime"
	"github.com/thesyncim/vibedb/internal/kubeoperator"
	"github.com/thesyncim/vibejson"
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

	raw, err := vibejson.Marshal(&evidence)
	if err != nil {
		return err
	}
	_, err = stdout.Write(append(raw, '\n'))
	return err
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

// --- Deterministic Self-Contained Reconciling Operator Qualification Harness ---

type qualifyEventLog struct {
	mu     sync.Mutex
	events []string
}

func (l *qualifyEventLog) Record(ev string) {
	l.mu.Lock()
	l.events = append(l.events, ev)
	l.mu.Unlock()
}

func (l *qualifyEventLog) Snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]string, len(l.events))
	copy(out, l.events)
	return out
}

func (l *qualifyEventLog) IndexOf(ev string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Index(l.events, ev)
}

type qualifyPodNode struct {
	name      string
	component string
	mu        sync.RWMutex
	coord     *gatewayruntime.UpgradeCoordinator
	handler   http.Handler
	server    *httptest.Server
}

func (p *qualifyPodNode) coordinator() *gatewayruntime.UpgradeCoordinator {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.coord
}

const (
	qualifyMemberFlagLeader uint8 = 1 << iota
	qualifyMemberFlagHealthy
	qualifyMemberFlagCaughtUp
)

func qualifyMemberFlags(m kubeoperator.ShardMemberHealth) uint8 {
	var flags uint8
	if m.Role == kubeoperator.ShardRoleLeader {
		flags |= qualifyMemberFlagLeader
	}
	if m.Healthy {
		flags |= qualifyMemberFlagHealthy
	}
	if m.CaughtUp {
		flags |= qualifyMemberFlagCaughtUp
	}
	return flags
}

type qualifyPodSlot struct {
	name string
	node *qualifyPodNode
}

type qualifyPodIndex struct {
	byName  bytemap.Table[uint32]
	entries []qualifyPodSlot
}

func (idx *qualifyPodIndex) get(name string) (*qualifyPodNode, bool) {
	slot, ok := idx.byName.GetString(name)
	if !ok {
		return nil, false
	}
	return idx.entries[slot].node, true
}

func (idx *qualifyPodIndex) put(name string, node *qualifyPodNode) {
	if slot, ok := idx.byName.GetString(name); ok {
		idx.entries[slot].node = node
		return
	}
	slot := uint32(len(idx.entries))
	idx.entries = append(idx.entries, qualifyPodSlot{name: name, node: node})
	idx.byName.PutString(name, slot)
}

func (idx *qualifyPodIndex) delete(name string) (*qualifyPodNode, bool) {
	slot, ok := idx.byName.GetString(name)
	if !ok {
		return nil, false
	}
	removed := idx.entries[slot].node
	last := len(idx.entries) - 1
	if int(slot) != last {
		moved := idx.entries[last]
		idx.entries[slot] = moved
		idx.byName.PutString(moved.name, slot)
	}
	idx.entries[last] = qualifyPodSlot{}
	idx.entries = idx.entries[:last]
	idx.byName.DeleteString(name)
	return removed, true
}

func (idx *qualifyPodIndex) appendNames(dst []string) []string {
	start := len(dst)
	for i := range idx.entries {
		dst = append(dst, idx.entries[i].name)
	}
	slices.Sort(dst[start:])
	return dst
}

func (idx *qualifyPodIndex) appendNodes(dst []*qualifyPodNode) []*qualifyPodNode {
	for i := range idx.entries {
		dst = append(dst, idx.entries[i].node)
	}
	return dst
}

type qualifyMemberSlot struct {
	health kubeoperator.ShardMemberHealth
	flags  uint8
}

type qualifyMemberIndex struct {
	byName  bytemap.Table[uint32]
	entries []qualifyMemberSlot
}

func (idx *qualifyMemberIndex) get(name string) (kubeoperator.ShardMemberHealth, bool) {
	slot, ok := idx.byName.GetString(name)
	if !ok {
		return kubeoperator.ShardMemberHealth{}, false
	}
	return idx.entries[slot].health, true
}

func (idx *qualifyMemberIndex) put(m kubeoperator.ShardMemberHealth) {
	flags := qualifyMemberFlags(m)
	if slot, ok := idx.byName.GetString(m.PodName); ok {
		idx.entries[slot] = qualifyMemberSlot{health: m, flags: flags}
		return
	}
	slot := uint32(len(idx.entries))
	idx.entries = append(idx.entries, qualifyMemberSlot{health: m, flags: flags})
	idx.byName.PutString(m.PodName, slot)
}

func (idx *qualifyMemberIndex) delete(name string) {
	slot, ok := idx.byName.GetString(name)
	if !ok {
		return
	}
	last := len(idx.entries) - 1
	if int(slot) != last {
		moved := idx.entries[last]
		idx.entries[slot] = moved
		idx.byName.PutString(moved.health.PodName, slot)
	}
	idx.entries[last] = qualifyMemberSlot{}
	idx.entries = idx.entries[:last]
	idx.byName.DeleteString(name)
}

func (idx *qualifyMemberIndex) appendNames(dst []string) []string {
	start := len(dst)
	for i := range idx.entries {
		dst = append(dst, idx.entries[i].health.PodName)
	}
	slices.Sort(dst[start:])
	return dst
}

func (idx *qualifyMemberIndex) appendSortedHealths(dst []kubeoperator.ShardMemberHealth) ([]kubeoperator.ShardMemberHealth, int) {
	start := len(dst)
	healthy := 0
	for i := range idx.entries {
		dst = append(dst, idx.entries[i].health)
		if idx.entries[i].flags&qualifyMemberFlagHealthy != 0 {
			healthy++
		}
	}
	sort.Slice(dst[start:], func(i, j int) bool {
		return dst[start+i].PodName < dst[start+j].PodName
	})
	return dst, healthy
}

type qualifyLabelPair struct {
	key string
	val string
}

func parseQualifyLabelSelector(raw string, dst []qualifyLabelPair) []qualifyLabelPair {
	for _, part := range strings.Split(raw, ",") {
		if lk, lv, ok := strings.Cut(part, "="); ok {
			dst = append(dst, qualifyLabelPair{
				key: strings.TrimSpace(lk),
				val: strings.TrimSpace(lv),
			})
		}
	}
	return dst
}

type qualifyWatchFrame struct {
	Type   kubeoperator.WatchEventType `json:"type"`
	Object json.RawMessage             `json:"object"`
}

type qualifyRuntimeCluster struct {
	clusterName string
	store       gatewayruntime.UpgradeStateStore
	log         *qualifyEventLog
	initVer     clusterversion.Version
	targetVer   clusterversion.Version
	initNode    clusterversion.NodeVersion
	targetNode  clusterversion.NodeVersion
	initProf    buildgate.Profile
	targetProf  buildgate.Profile

	mu          sync.Mutex
	pods        qualifyPodIndex
	leaderPod   string
	members     qualifyMemberIndex
	adminServer *httptest.Server
}

func newQualifyRuntimeCluster(
	ctx context.Context,
	stateDir, clusterName string,
	initVer, targetVer clusterversion.Version,
	log *qualifyEventLog,
) (*qualifyRuntimeCluster, error) {
	store, err := gatewayruntime.NewFileUpgradeStateStore(filepath.Join(stateDir, "upgrade.state"))
	if err != nil {
		return nil, err
	}
	targetProf := buildgate.CurrentProfile()
	initProf := targetProf
	initProf.WireGrammar[0] ^= 0x10
	initProf.DiskGrammar[0] ^= 0x20

	rc := &qualifyRuntimeCluster{
		clusterName: clusterName,
		store:       store,
		log:         log,
		initVer:     initVer,
		targetVer:   targetVer,
		initNode:    clusterversion.NodeVersion{MinSupported: initVer, MaxSupported: initVer, BinaryVersion: initVer},
		targetNode:  clusterversion.NodeVersion{MinSupported: initVer, MaxSupported: targetVer, BinaryVersion: targetVer},
		initProf:    initProf,
		targetProf:  targetProf,
		leaderPod:   clusterName + "-shards-0",
	}

	for i := 0; i < 3; i++ {
		name := fmt.Sprintf("%s-shards-%d", clusterName, i)
		role := kubeoperator.ShardRoleFollower
		if i == 0 {
			role = kubeoperator.ShardRoleLeader
		}
		rc.members.put(kubeoperator.ShardMemberHealth{
			PodName:  name,
			NodeID:   name,
			Role:     role,
			Healthy:  true,
			CaughtUp: true,
			Version:  initVer.String(),
		})
		if err := rc.bootPod(ctx, name, "shard", rc.initNode, rc.initProf, "vibedb-"+initVer.String()); err != nil {
			rc.close()
			return nil, err
		}
	}
	for i := 0; i < 2; i++ {
		name := fmt.Sprintf("%s-gateways-%d", clusterName, i)
		if err := rc.bootPod(ctx, name, "gateway", rc.initNode, rc.initProf, "vibedb-"+initVer.String()); err != nil {
			rc.close()
			return nil, err
		}
	}

	rc.adminServer = httptest.NewServer(http.HandlerFunc(rc.serveAdminHTTP))
	return rc, nil
}

func (rc *qualifyRuntimeCluster) close() {
	if rc.adminServer != nil {
		rc.adminServer.Close()
	}
	rc.mu.Lock()
	var podBuf [8]*qualifyPodNode
	pods := rc.pods.appendNodes(podBuf[:0])
	rc.mu.Unlock()
	for _, p := range pods {
		if p.server != nil {
			p.server.Close()
		}
	}
}

func (rc *qualifyRuntimeCluster) bootPod(
	ctx context.Context,
	name, component string,
	ver clusterversion.NodeVersion,
	prof buildgate.Profile,
	buildID string,
) error {
	rc.mu.Lock()
	p, ok := rc.pods.get(name)
	if !ok {
		p = &qualifyPodNode{name: name, component: component}
		p.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			p.mu.RLock()
			h := p.handler
			p.mu.RUnlock()
			if h == nil {
				http.Error(w, "restarting", http.StatusServiceUnavailable)
				return
			}
			h.ServeHTTP(w, r)
		}))
		rc.pods.put(name, p)
	}
	rc.mu.Unlock()

	coord, err := gatewayruntime.NewUpgradeCoordinator(ctx, gatewayruntime.UpgradeCoordinatorConfig{
		NodeID:           name,
		Endpoint:         p.server.URL,
		BuildID:          buildID,
		LocalVersion:     ver,
		LocalProfile:     prof,
		InitialActive:    rc.initVer,
		Store:            rc.store,
		Prober:           gatewayruntime.NewHTTPUpgradePeerProber(nil, 3*time.Second),
		TopologyProvider: func(context.Context) ([]clusterversion.RaftGroupTopology, error) { return rc.raftGroups(), nil },
	})
	if err != nil {
		return err
	}
	h := gatewayruntime.NewObservabilityHandler(gatewayruntime.ObservabilitySource{UpgradeCoordinator: coord})
	p.mu.Lock()
	p.coord = coord
	p.handler = h
	p.mu.Unlock()
	return nil
}

func (rc *qualifyRuntimeCluster) upgradePodToImage(ctx context.Context, name, component, image string) error {
	ver, prof := rc.initNode, rc.initProf
	if tv, ok := clusterversion.TargetVersionFromImage(image); ok && tv.Compare(rc.targetVer) >= 0 {
		ver, prof = rc.targetNode, rc.targetProf
	}
	if err := rc.bootPod(ctx, name, component, ver, prof, "vibedb-"+ver.BinaryVersion.String()); err != nil {
		return err
	}
	rc.mu.Lock()
	if m, ok := rc.members.get(name); ok {
		m.Version = ver.BinaryVersion.String()
		rc.members.put(m)
	}
	rc.mu.Unlock()
	return nil
}

func (rc *qualifyRuntimeCluster) coordinatorURL() string {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	if p, ok := rc.pods.get(rc.clusterName + "-gateways-0"); ok {
		return p.server.URL
	}
	return ""
}

func (rc *qualifyRuntimeCluster) allPeerEndpoints() []string {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	var nameBuf [8]string
	names := rc.pods.appendNames(nameBuf[:0])
	out := make([]string, 0, len(names))
	for _, name := range names {
		if p, ok := rc.pods.get(name); ok {
			out = append(out, p.server.URL)
		}
	}
	return out
}

func (rc *qualifyRuntimeCluster) allPodNames() []string {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	return rc.pods.appendNames(make([]string, 0, len(rc.pods.entries)))
}

func (rc *qualifyRuntimeCluster) pod(name string) *qualifyPodNode {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	p, _ := rc.pods.get(name)
	return p
}

func (rc *qualifyRuntimeCluster) raftGroups() []clusterversion.RaftGroupTopology {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	replicas := rc.members.appendNames(make([]string, 0, len(rc.members.entries)))
	return []clusterversion.RaftGroupTopology{
		{GroupID: rc.clusterName + "-raft-0", LeaderNode: rc.leaderPod, Replicas: replicas},
	}
}

func (rc *qualifyRuntimeCluster) setCaughtUp(podName string, caughtUp bool, lag uint64) {
	rc.mu.Lock()
	if m, ok := rc.members.get(podName); ok {
		m.CaughtUp = caughtUp
		m.LagEntries = lag
		rc.members.put(m)
	}
	rc.mu.Unlock()
}

func (rc *qualifyRuntimeCluster) serveAdminHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	path := r.URL.Path
	switch {
	case r.Method == http.MethodGet && path == "/v1/admin/quorum":
		rc.mu.Lock()
		members, healthy := rc.members.appendSortedHealths(make([]kubeoperator.ShardMemberHealth, 0, len(rc.members.entries)))
		leader := rc.leaderPod
		gw, _ := rc.pods.get(rc.clusterName + "-gateways-0")
		rc.mu.Unlock()
		activeVer := rc.initVer.String()
		if gw != nil && gw.coordinator() != nil {
			if st, err := gw.coordinator().Sync(r.Context()); err == nil && st.ActiveVersion.Valid() {
				activeVer = st.ActiveVersion.String()
			}
		}
		_ = json.NewEncoder(w).Encode(kubeoperator.ClusterQuorumStatus{
			QuorumHealthy: true,
			LeaderPod:     leader,
			TotalVoters:   len(members),
			HealthyVoters: healthy,
			Members:       members,
			ActiveVersion: activeVer,
		})
	case r.Method == http.MethodGet && strings.HasPrefix(path, "/v1/admin/pods/") && strings.HasSuffix(path, "/health"):
		podName := strings.TrimSuffix(strings.TrimPrefix(path, "/v1/admin/pods/"), "/health")
		rc.mu.Lock()
		m, ok := rc.members.get(podName)
		rc.mu.Unlock()
		if !ok {
			m = kubeoperator.ShardMemberHealth{PodName: podName, Role: kubeoperator.ShardRoleFollower}
		}
		_ = json.NewEncoder(w).Encode(m)
	case r.Method == http.MethodPost && strings.HasPrefix(path, "/v1/admin/pods/") && strings.HasSuffix(path, "/transfer-and-drain"):
		podName := strings.TrimSuffix(strings.TrimPrefix(path, "/v1/admin/pods/"), "/transfer-and-drain")
		rc.log.Record("transfer-and-drain:" + podName)
		rc.mu.Lock()
		if m, ok := rc.members.get(podName); ok {
			m.Role = kubeoperator.ShardRoleFollower
			rc.members.put(m)
		}
		var nameBuf [8]string
		names := rc.members.appendNames(nameBuf[:0])
		for _, name := range names {
			if name == podName {
				continue
			}
			if m, ok := rc.members.get(name); ok && m.Healthy {
				m.Role = kubeoperator.ShardRoleLeader
				rc.members.put(m)
				rc.leaderPod = name
				break
			}
		}
		rc.mu.Unlock()
		_, _ = w.Write([]byte(`{"ok":true}`))
	case r.Method == http.MethodPost && path == "/v1/admin/nodes/join":
		var req struct {
			PodName string `json:"podName"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		rc.log.Record("join-node:" + req.PodName)
		rc.mu.Lock()
		rc.members.put(kubeoperator.ShardMemberHealth{
			PodName:  req.PodName,
			NodeID:   req.PodName,
			Role:     kubeoperator.ShardRoleFollower,
			Healthy:  true,
			CaughtUp: true,
			Version:  rc.targetVer.String(),
		})
		rc.mu.Unlock()
		_ = rc.bootPod(r.Context(), req.PodName, "shard", rc.targetNode, rc.targetProf, "vibedb-"+rc.targetVer.String())
		_, _ = w.Write([]byte(`{"ok":true}`))
	case r.Method == http.MethodPost && path == "/v1/admin/nodes/drain-and-remove":
		var req struct {
			PodName string `json:"podName"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		rc.log.Record("drain-and-remove:" + req.PodName)
		rc.mu.Lock()
		rc.members.delete(req.PodName)
		if p, ok := rc.pods.delete(req.PodName); ok && p.server != nil {
			defer p.server.Close()
		}
		if rc.leaderPod == req.PodName && len(rc.members.entries) > 0 {
			m := rc.members.entries[0].health
			m.Role = kubeoperator.ShardRoleLeader
			rc.members.put(m)
			rc.leaderPod = m.PodName
		}
		rc.mu.Unlock()
		_, _ = w.Write([]byte(`{"ok":true}`))
	case r.Method == http.MethodGet && path == "/v1/admin/backups/status":
		now := time.Now().UTC()
		_ = json.NewEncoder(w).Encode(kubeoperator.BackupStatus{
			Healthy:        true,
			LastBackupTime: &now,
		})
	default:
		http.NotFound(w, r)
	}
}

type qualifyKubeServer struct {
	server *httptest.Server

	mu           sync.Mutex
	rvCounter    int64
	clusters     map[kubeoperator.NamespacedName]*kubeoperator.VibeDBCluster
	statefulSets map[kubeoperator.NamespacedName]*kubeoperator.StatefulSet
	deployments  map[kubeoperator.NamespacedName]*kubeoperator.Deployment
	services     map[kubeoperator.NamespacedName]*kubeoperator.Service
	configMaps   map[kubeoperator.NamespacedName]*kubeoperator.ConfigMap
	pdbs         map[kubeoperator.NamespacedName]*kubeoperator.PodDisruptionBudget
	cronJobs     map[kubeoperator.NamespacedName]*kubeoperator.CronJob
	pods         map[kubeoperator.NamespacedName]*kubeoperator.Pod
	leases       map[kubeoperator.NamespacedName]*kubeoperator.Lease

	recreateShardReady bool
	onShardRecreated   func(podName, image string)
	onGatewayUpdated   func(podName, image string)
	log                *qualifyEventLog
	pdbRejections      atomic.Int64

	watchMu       sync.Mutex
	watchers      map[int]chan qualifyWatchEvent
	nextWatcherID int
}

type qualifyWatchEvent struct {
	evType kubeoperator.WatchEventType
	obj    any
	close  bool
}

func newQualifyKubeServer(log *qualifyEventLog) *qualifyKubeServer {
	ks := &qualifyKubeServer{
		clusters:           make(map[kubeoperator.NamespacedName]*kubeoperator.VibeDBCluster),
		statefulSets:       make(map[kubeoperator.NamespacedName]*kubeoperator.StatefulSet),
		deployments:        make(map[kubeoperator.NamespacedName]*kubeoperator.Deployment),
		services:           make(map[kubeoperator.NamespacedName]*kubeoperator.Service),
		configMaps:         make(map[kubeoperator.NamespacedName]*kubeoperator.ConfigMap),
		pdbs:               make(map[kubeoperator.NamespacedName]*kubeoperator.PodDisruptionBudget),
		cronJobs:           make(map[kubeoperator.NamespacedName]*kubeoperator.CronJob),
		pods:               make(map[kubeoperator.NamespacedName]*kubeoperator.Pod),
		leases:             make(map[kubeoperator.NamespacedName]*kubeoperator.Lease),
		watchers:           make(map[int]chan qualifyWatchEvent),
		recreateShardReady: true,
		log:                log,
	}
	ks.server = httptest.NewServer(http.HandlerFunc(ks.serveHTTP))
	return ks
}

func (k *qualifyKubeServer) close() {
	k.watchMu.Lock()
	for id, ch := range k.watchers {
		select {
		case ch <- qualifyWatchEvent{close: true}:
		default:
		}
		delete(k.watchers, id)
	}
	k.watchMu.Unlock()
	k.server.Close()
}

func (k *qualifyKubeServer) nextRVLocked() string {
	k.rvCounter++
	return strconv.FormatInt(k.rvCounter, 10)
}

func (k *qualifyKubeServer) putCluster(cl *kubeoperator.VibeDBCluster) {
	k.mu.Lock()
	cp := cl.DeepCopy()
	if cp.Metadata.UID == "" {
		cp.Metadata.UID = "uid-" + cp.Metadata.Namespace + "-" + cp.Metadata.Name
	}
	if cp.Metadata.Generation == 0 {
		cp.Metadata.Generation = 1
	}
	cp.Metadata.ResourceVersion = k.nextRVLocked()
	key := kubeoperator.NamespacedName{Namespace: cp.Metadata.Namespace, Name: cp.Metadata.Name}
	_, existed := k.clusters[key]
	k.clusters[key] = cp
	k.mu.Unlock()
	ev := kubeoperator.WatchAdded
	if existed {
		ev = kubeoperator.WatchModified
	}
	k.broadcast(ev, cp.DeepCopy())
}

func (k *qualifyKubeServer) updateClusterSpec(ns, name string, mutate func(*kubeoperator.VibeDBCluster)) {
	k.mu.Lock()
	key := kubeoperator.NamespacedName{Namespace: ns, Name: name}
	cur := k.clusters[key].DeepCopy()
	mutate(cur)
	cur.Metadata.Generation++
	cur.Metadata.ResourceVersion = k.nextRVLocked()
	k.clusters[key] = cur
	k.mu.Unlock()
	k.broadcast(kubeoperator.WatchModified, cur.DeepCopy())
}

func (k *qualifyKubeServer) markDeleting(ns, name string) {
	k.mu.Lock()
	key := kubeoperator.NamespacedName{Namespace: ns, Name: name}
	cur := k.clusters[key].DeepCopy()
	now := time.Now().UTC()
	cur.Metadata.DeletionTimestamp = &now
	cur.Metadata.ResourceVersion = k.nextRVLocked()
	k.clusters[key] = cur
	k.mu.Unlock()
	k.broadcast(kubeoperator.WatchModified, cur.DeepCopy())
}

func (k *qualifyKubeServer) getCluster(ns, name string) *kubeoperator.VibeDBCluster {
	k.mu.Lock()
	defer k.mu.Unlock()
	if cl, ok := k.clusters[kubeoperator.NamespacedName{Namespace: ns, Name: name}]; ok {
		return cl.DeepCopy()
	}
	return nil
}

func (k *qualifyKubeServer) setPodReady(ns, name string, ready bool) {
	k.mu.Lock()
	defer k.mu.Unlock()
	p, ok := k.pods[kubeoperator.NamespacedName{Namespace: ns, Name: name}]
	if !ok {
		return
	}
	if ready {
		p.Status.Phase = "Running"
		p.Status.Conditions = []kubeoperator.PodCondition{{Type: "Ready", Status: kubeoperator.ConditionTrue}}
	} else {
		p.Status.Phase = "Pending"
		p.Status.Conditions = []kubeoperator.PodCondition{{Type: "Ready", Status: kubeoperator.ConditionFalse}}
	}
}

func (k *qualifyKubeServer) broadcast(evType kubeoperator.WatchEventType, obj any) {
	k.watchMu.Lock()
	defer k.watchMu.Unlock()
	for _, ch := range k.watchers {
		select {
		case ch <- qualifyWatchEvent{evType: evType, obj: obj}:
		default:
		}
	}
}

func (k *qualifyKubeServer) checkPDBLocked(ns string, victim *kubeoperator.Pod) error {
	if !qualifyPodReady(victim) {
		return nil
	}
	for pdbKey, pdb := range k.pdbs {
		if pdbKey.Namespace != ns || pdb.Spec.Selector == nil || pdb.Spec.MinAvailable == nil {
			continue
		}
		if !qualifyLabelsMatch(victim.Metadata.Labels, pdb.Spec.Selector.MatchLabels) {
			continue
		}
		var readyCount int32
		for podKey, p := range k.pods {
			if podKey.Namespace == ns && qualifyLabelsMatch(p.Metadata.Labels, pdb.Spec.Selector.MatchLabels) && qualifyPodReady(p) {
				readyCount++
			}
		}
		if readyCount-1 < pdb.Spec.MinAvailable.IntVal {
			k.pdbRejections.Add(1)
			return fmt.Errorf("PDB %s violation: ready=%d would drop to %d < minAvailable=%d",
				pdb.Metadata.Name, readyCount, readyCount-1, pdb.Spec.MinAvailable.IntVal)
		}
	}
	return nil
}

func (k *qualifyKubeServer) materializeSTSLocked(sts *kubeoperator.StatefulSet) {
	if sts.Spec.Replicas == nil {
		return
	}
	desired := int(*sts.Spec.Replicas)
	for i := 0; i < desired; i++ {
		podName := fmt.Sprintf("%s-%d", sts.Metadata.Name, i)
		key := kubeoperator.NamespacedName{Namespace: sts.Metadata.Namespace, Name: podName}
		if _, exists := k.pods[key]; exists {
			continue
		}
		k.pods[key] = qualifyPodFromTemplate(sts.Metadata.Namespace, podName, sts.Spec.Template, true)
	}
	for key := range k.pods {
		if key.Namespace != sts.Metadata.Namespace || !strings.HasPrefix(key.Name, sts.Metadata.Name+"-") {
			continue
		}
		if ord := qualifyPodOrdinal(key.Name); ord >= desired {
			delete(k.pods, key)
		}
	}
}

func (k *qualifyKubeServer) materializeDeployLocked(dep *kubeoperator.Deployment) []func() {
	if dep.Spec.Replicas == nil {
		return nil
	}
	desired := int(*dep.Spec.Replicas)
	var cbs []func()
	for i := 0; i < desired; i++ {
		podName := fmt.Sprintf("%s-%d", dep.Metadata.Name, i)
		key := kubeoperator.NamespacedName{Namespace: dep.Metadata.Namespace, Name: podName}
		prev, existed := k.pods[key]
		prevImg := ""
		if existed && len(prev.Spec.Containers) > 0 {
			prevImg = prev.Spec.Containers[0].Image
		}
		k.pods[key] = qualifyPodFromTemplate(dep.Metadata.Namespace, podName, dep.Spec.Template, true)
		if existed && len(dep.Spec.Template.Spec.Containers) > 0 {
			newImg := dep.Spec.Template.Spec.Containers[0].Image
			if newImg != prevImg && k.onGatewayUpdated != nil {
				fn := k.onGatewayUpdated
				pName, img := podName, newImg
				cbs = append(cbs, func() { fn(pName, img) })
			}
		}
	}
	return cbs
}

func qualifyPodFromTemplate(ns, name string, tmpl kubeoperator.PodTemplateSpec, ready bool) *kubeoperator.Pod {
	meta := tmpl.Metadata.DeepCopy()
	meta.Name = name
	meta.Namespace = ns
	cond := kubeoperator.ConditionFalse
	phase := "Pending"
	if ready {
		cond = kubeoperator.ConditionTrue
		phase = "Running"
	}
	containers := make([]kubeoperator.Container, len(tmpl.Spec.Containers))
	copy(containers, tmpl.Spec.Containers)
	return &kubeoperator.Pod{
		TypeMeta: kubeoperator.TypeMeta{APIVersion: "v1", Kind: "Pod"},
		Metadata: meta,
		Spec:     kubeoperator.PodSpec{Containers: containers},
		Status:   kubeoperator.PodStatus{Phase: phase, Conditions: []kubeoperator.PodCondition{{Type: "Ready", Status: cond}}},
	}
}

func qualifyPodReady(p *kubeoperator.Pod) bool {
	if p == nil || p.Metadata.DeletionTimestamp != nil || p.Status.Phase != "Running" {
		return false
	}
	for _, c := range p.Status.Conditions {
		if c.Type == "Ready" {
			return c.Status == kubeoperator.ConditionTrue
		}
	}
	return false
}

func qualifyPodOrdinal(name string) int {
	cut := strings.LastIndexByte(name, '-')
	if cut < 0 || cut == len(name)-1 {
		return -1
	}
	n, err := strconv.Atoi(name[cut+1:])
	if err != nil {
		return -1
	}
	return n
}

func qualifyLabelsMatchPairs(labels map[string]string, sel []qualifyLabelPair) bool {
	for _, p := range sel {
		if labels[p.key] != p.val {
			return false
		}
	}
	return true
}

func qualifyLabelsMatch(labels, sel map[string]string) bool {
	for k, v := range sel {
		if labels[k] != v {
			return false
		}
	}
	return true
}

func writeQualifyJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeQualifyNotFound(w http.ResponseWriter, msg string) {
	writeQualifyJSON(w, http.StatusNotFound, kubeoperator.K8sStatus{Status: "Failure", Reason: "NotFound", Code: 404, Message: msg})
}

func (k *qualifyKubeServer) serveHTTP(w http.ResponseWriter, r *http.Request) {
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	if len(parts) >= 4 && parts[0] == "apis" && parts[1] == kubeoperator.CRDGroup && parts[2] == kubeoperator.CRDVersion {
		k.handleCRD(w, r, parts[3:])
		return
	}
	if len(parts) >= 6 && parts[0] == "apis" && parts[1] == "apps" && parts[2] == "v1" && parts[3] == "namespaces" {
		ns, res := parts[4], parts[5]
		name := ""
		if len(parts) >= 7 {
			name = parts[6]
		}
		if res == "statefulsets" {
			k.handleStatefulSets(w, r, ns, name)
			return
		}
		if res == "deployments" {
			k.handleDeployments(w, r, ns, name)
			return
		}
	}
	if len(parts) >= 6 && parts[0] == "apis" && parts[1] == "policy" && parts[2] == "v1" && parts[3] == "namespaces" && parts[5] == "poddisruptionbudgets" {
		name := ""
		if len(parts) >= 7 {
			name = parts[6]
		}
		k.handlePDBs(w, r, parts[4], name)
		return
	}
	if len(parts) >= 6 && parts[0] == "apis" && parts[1] == "batch" && parts[2] == "v1" && parts[3] == "namespaces" && parts[5] == "cronjobs" {
		name := ""
		if len(parts) >= 7 {
			name = parts[6]
		}
		k.handleCronJobs(w, r, parts[4], name)
		return
	}
	if len(parts) >= 6 && parts[0] == "apis" && parts[1] == "coordination.k8s.io" && parts[2] == "v1" && parts[3] == "namespaces" && parts[5] == "leases" {
		name := ""
		if len(parts) >= 7 {
			name = parts[6]
		}
		k.handleLeases(w, r, parts[4], name)
		return
	}
	if len(parts) >= 4 && parts[0] == "api" && parts[1] == "v1" && parts[2] == "namespaces" {
		ns, res := parts[3], parts[4]
		name := ""
		if len(parts) >= 6 {
			name = parts[5]
		}
		switch res {
		case "services":
			k.handleServices(w, r, ns, name)
			return
		case "configmaps":
			k.handleConfigMaps(w, r, ns, name)
			return
		case "pods":
			k.handlePods(w, r, ns, name)
			return
		}
	}
	writeQualifyNotFound(w, "unknown path")
}

func (k *qualifyKubeServer) handleCRD(w http.ResponseWriter, r *http.Request, tail []string) {
	if r.URL.Query().Get("watch") == "true" {
		k.handleWatch(w, r)
		return
	}
	ns, name, isStatus := "", "", false
	if len(tail) >= 3 && tail[0] == "namespaces" && tail[2] == kubeoperator.CRDPlural {
		ns = tail[1]
		if len(tail) >= 4 {
			name = tail[3]
		}
		if len(tail) >= 5 && tail[4] == "status" {
			isStatus = true
		}
	}
	switch r.Method {
	case http.MethodGet:
		if name == "" {
			k.mu.Lock()
			var items []kubeoperator.VibeDBCluster
			for key, cl := range k.clusters {
				if ns == "" || key.Namespace == ns {
					items = append(items, *cl.DeepCopy())
				}
			}
			rv := strconv.FormatInt(k.rvCounter, 10)
			k.mu.Unlock()
			writeQualifyJSON(w, http.StatusOK, kubeoperator.VibeDBClusterList{
				TypeMeta: kubeoperator.TypeMeta{APIVersion: kubeoperator.CRDAPIVersion, Kind: "VibeDBClusterList"},
				Metadata: kubeoperator.ListMeta{ResourceVersion: rv},
				Items:    items,
			})
			return
		}
		cl := k.getCluster(ns, name)
		if cl == nil {
			writeQualifyNotFound(w, "cluster not found")
			return
		}
		writeQualifyJSON(w, http.StatusOK, cl)
	case http.MethodPut:
		var incoming kubeoperator.VibeDBCluster
		_ = json.NewDecoder(r.Body).Decode(&incoming)
		key := kubeoperator.NamespacedName{Namespace: ns, Name: name}
		k.mu.Lock()
		cur, ok := k.clusters[key]
		if !ok {
			k.mu.Unlock()
			writeQualifyNotFound(w, "cluster not found")
			return
		}
		updated := cur.DeepCopy()
		if isStatus {
			updated.Status = incoming.Status
		} else {
			updated.Metadata.Finalizers = incoming.Metadata.Finalizers
			updated.Spec = incoming.Spec
		}
		updated.Metadata.ResourceVersion = k.nextRVLocked()
		if updated.Metadata.DeletionTimestamp != nil && len(updated.Metadata.Finalizers) == 0 {
			delete(k.clusters, key)
			k.mu.Unlock()
			k.broadcast(kubeoperator.WatchDeleted, updated.DeepCopy())
			writeQualifyJSON(w, http.StatusOK, updated)
			return
		}
		k.clusters[key] = updated
		k.mu.Unlock()
		if !isStatus {
			k.broadcast(kubeoperator.WatchModified, updated.DeepCopy())
		}
		writeQualifyJSON(w, http.StatusOK, updated)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (k *qualifyKubeServer) handleWatch(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()
	ch := make(chan qualifyWatchEvent, 32)
	k.watchMu.Lock()
	id := k.nextWatcherID
	k.nextWatcherID++
	k.watchers[id] = ch
	k.watchMu.Unlock()
	defer func() {
		k.watchMu.Lock()
		delete(k.watchers, id)
		k.watchMu.Unlock()
	}()
	enc := json.NewEncoder(w)
	for {
		select {
		case <-r.Context().Done():
			return
		case ev := <-ch:
			if ev.close {
				return
			}
			raw, _ := json.Marshal(ev.obj)
			_ = enc.Encode(qualifyWatchFrame{Type: ev.evType, Object: json.RawMessage(raw)})
			flusher.Flush()
		}
	}
}

func (k *qualifyKubeServer) handleStatefulSets(w http.ResponseWriter, r *http.Request, ns, name string) {
	switch r.Method {
	case http.MethodGet:
		k.mu.Lock()
		sts, ok := k.statefulSets[kubeoperator.NamespacedName{Namespace: ns, Name: name}]
		k.mu.Unlock()
		if !ok {
			writeQualifyNotFound(w, "sts not found")
			return
		}
		writeQualifyJSON(w, http.StatusOK, sts)
	case http.MethodPost:
		var sts kubeoperator.StatefulSet
		_ = json.NewDecoder(r.Body).Decode(&sts)
		k.mu.Lock()
		sts.Metadata.ResourceVersion = k.nextRVLocked()
		k.statefulSets[kubeoperator.NamespacedName{Namespace: ns, Name: sts.Metadata.Name}] = &sts
		k.materializeSTSLocked(&sts)
		k.mu.Unlock()
		writeQualifyJSON(w, http.StatusCreated, &sts)
	case http.MethodPatch:
		key := kubeoperator.NamespacedName{Namespace: ns, Name: name}
		var sts kubeoperator.StatefulSet
		_ = json.NewDecoder(r.Body).Decode(&sts)
		k.mu.Lock()
		cur, ok := k.statefulSets[key]
		if !ok {
			k.mu.Unlock()
			writeQualifyNotFound(w, "sts not found")
			return
		}
		if cur.Spec.Replicas != nil && sts.Spec.Replicas != nil && *cur.Spec.Replicas != *sts.Spec.Replicas {
			k.log.Record(fmt.Sprintf("sts-scale:%s:%d->%d", name, *cur.Spec.Replicas, *sts.Spec.Replicas))
		}
		sts.Metadata.ResourceVersion = k.nextRVLocked()
		k.statefulSets[key] = &sts
		k.materializeSTSLocked(&sts)
		k.mu.Unlock()
		writeQualifyJSON(w, http.StatusOK, &sts)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (k *qualifyKubeServer) handleDeployments(w http.ResponseWriter, r *http.Request, ns, name string) {
	switch r.Method {
	case http.MethodPost:
		var dep kubeoperator.Deployment
		_ = json.NewDecoder(r.Body).Decode(&dep)
		k.mu.Lock()
		dep.Metadata.ResourceVersion = k.nextRVLocked()
		k.deployments[kubeoperator.NamespacedName{Namespace: ns, Name: dep.Metadata.Name}] = &dep
		cbs := k.materializeDeployLocked(&dep)
		k.mu.Unlock()
		for _, cb := range cbs {
			cb()
		}
		writeQualifyJSON(w, http.StatusCreated, &dep)
	case http.MethodPatch:
		key := kubeoperator.NamespacedName{Namespace: ns, Name: name}
		var dep kubeoperator.Deployment
		_ = json.NewDecoder(r.Body).Decode(&dep)
		k.mu.Lock()
		if _, ok := k.deployments[key]; !ok {
			k.mu.Unlock()
			writeQualifyNotFound(w, "deployment not found")
			return
		}
		dep.Metadata.ResourceVersion = k.nextRVLocked()
		k.deployments[key] = &dep
		cbs := k.materializeDeployLocked(&dep)
		k.mu.Unlock()
		for _, cb := range cbs {
			cb()
		}
		writeQualifyJSON(w, http.StatusOK, &dep)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (k *qualifyKubeServer) handleServices(w http.ResponseWriter, r *http.Request, ns, name string) {
	var svc kubeoperator.Service
	_ = json.NewDecoder(r.Body).Decode(&svc)
	k.mu.Lock()
	svc.Metadata.ResourceVersion = k.nextRVLocked()
	if r.Method == http.MethodPost {
		k.services[kubeoperator.NamespacedName{Namespace: ns, Name: svc.Metadata.Name}] = &svc
		k.mu.Unlock()
		writeQualifyJSON(w, http.StatusCreated, &svc)
		return
	}
	key := kubeoperator.NamespacedName{Namespace: ns, Name: name}
	if _, ok := k.services[key]; !ok {
		k.mu.Unlock()
		writeQualifyNotFound(w, "service not found")
		return
	}
	k.services[key] = &svc
	k.mu.Unlock()
	writeQualifyJSON(w, http.StatusOK, &svc)
}

func (k *qualifyKubeServer) handleConfigMaps(w http.ResponseWriter, r *http.Request, ns, name string) {
	var cm kubeoperator.ConfigMap
	_ = json.NewDecoder(r.Body).Decode(&cm)
	k.mu.Lock()
	cm.Metadata.ResourceVersion = k.nextRVLocked()
	if r.Method == http.MethodPost {
		k.configMaps[kubeoperator.NamespacedName{Namespace: ns, Name: cm.Metadata.Name}] = &cm
		k.mu.Unlock()
		writeQualifyJSON(w, http.StatusCreated, &cm)
		return
	}
	key := kubeoperator.NamespacedName{Namespace: ns, Name: name}
	if _, ok := k.configMaps[key]; !ok {
		k.mu.Unlock()
		writeQualifyNotFound(w, "cm not found")
		return
	}
	k.configMaps[key] = &cm
	k.mu.Unlock()
	writeQualifyJSON(w, http.StatusOK, &cm)
}

func (k *qualifyKubeServer) handlePDBs(w http.ResponseWriter, r *http.Request, ns, name string) {
	var pdb kubeoperator.PodDisruptionBudget
	_ = json.NewDecoder(r.Body).Decode(&pdb)
	k.mu.Lock()
	pdb.Metadata.ResourceVersion = k.nextRVLocked()
	if r.Method == http.MethodPost {
		k.pdbs[kubeoperator.NamespacedName{Namespace: ns, Name: pdb.Metadata.Name}] = &pdb
		k.mu.Unlock()
		writeQualifyJSON(w, http.StatusCreated, &pdb)
		return
	}
	key := kubeoperator.NamespacedName{Namespace: ns, Name: name}
	if _, ok := k.pdbs[key]; !ok {
		k.mu.Unlock()
		writeQualifyNotFound(w, "pdb not found")
		return
	}
	k.pdbs[key] = &pdb
	k.mu.Unlock()
	writeQualifyJSON(w, http.StatusOK, &pdb)
}

func (k *qualifyKubeServer) handleCronJobs(w http.ResponseWriter, r *http.Request, ns, name string) {
	key := kubeoperator.NamespacedName{Namespace: ns, Name: name}
	if r.Method == http.MethodDelete {
		k.mu.Lock()
		_, ok := k.cronJobs[key]
		delete(k.cronJobs, key)
		k.mu.Unlock()
		if !ok {
			writeQualifyNotFound(w, "cronjob not found")
			return
		}
		writeQualifyJSON(w, http.StatusOK, kubeoperator.K8sStatus{Status: "Success"})
		return
	}
	var cj kubeoperator.CronJob
	_ = json.NewDecoder(r.Body).Decode(&cj)
	k.mu.Lock()
	cj.Metadata.ResourceVersion = k.nextRVLocked()
	if r.Method == http.MethodPost {
		k.cronJobs[kubeoperator.NamespacedName{Namespace: ns, Name: cj.Metadata.Name}] = &cj
		k.mu.Unlock()
		writeQualifyJSON(w, http.StatusCreated, &cj)
		return
	}
	if _, ok := k.cronJobs[key]; !ok {
		k.mu.Unlock()
		writeQualifyNotFound(w, "cronjob not found")
		return
	}
	k.cronJobs[key] = &cj
	k.mu.Unlock()
	writeQualifyJSON(w, http.StatusOK, &cj)
}

func (k *qualifyKubeServer) handlePods(w http.ResponseWriter, r *http.Request, ns, name string) {
	switch r.Method {
	case http.MethodGet:
		var selBuf [8]qualifyLabelPair
		sel := parseQualifyLabelSelector(r.URL.Query().Get("labelSelector"), selBuf[:0])
		k.mu.Lock()
		var items []kubeoperator.Pod
		for key, p := range k.pods {
			if key.Namespace == ns && qualifyLabelsMatchPairs(p.Metadata.Labels, sel) {
				items = append(items, *p)
			}
		}
		k.mu.Unlock()
		sort.Slice(items, func(i, j int) bool { return items[i].Metadata.Name < items[j].Metadata.Name })
		writeQualifyJSON(w, http.StatusOK, kubeoperator.PodList{
			TypeMeta: kubeoperator.TypeMeta{APIVersion: "v1", Kind: "PodList"},
			Items:    items,
		})
	case http.MethodDelete:
		key := kubeoperator.NamespacedName{Namespace: ns, Name: name}
		k.mu.Lock()
		victim, ok := k.pods[key]
		if !ok {
			k.mu.Unlock()
			writeQualifyNotFound(w, "pod not found")
			return
		}
		if err := k.checkPDBLocked(ns, victim); err != nil {
			k.mu.Unlock()
			writeQualifyJSON(w, http.StatusTooManyRequests, kubeoperator.K8sStatus{
				Status: "Failure", Reason: "TooManyRequests", Code: http.StatusTooManyRequests, Message: err.Error(),
			})
			return
		}
		delete(k.pods, key)
		k.log.Record("delete-pod:" + name)
		var img string
		for stsKey, sts := range k.statefulSets {
			if stsKey.Namespace == ns && strings.HasPrefix(name, sts.Metadata.Name+"-") {
				k.pods[key] = qualifyPodFromTemplate(ns, name, sts.Spec.Template, k.recreateShardReady)
				if len(sts.Spec.Template.Spec.Containers) > 0 {
					img = sts.Spec.Template.Spec.Containers[0].Image
				}
				break
			}
		}
		hook := k.onShardRecreated
		k.mu.Unlock()
		if hook != nil && img != "" {
			hook(name, img)
		}
		writeQualifyJSON(w, http.StatusOK, kubeoperator.K8sStatus{Status: "Success"})
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (k *qualifyKubeServer) handleLeases(w http.ResponseWriter, r *http.Request, ns, name string) {
	switch r.Method {
	case http.MethodGet:
		k.mu.Lock()
		l, ok := k.leases[kubeoperator.NamespacedName{Namespace: ns, Name: name}]
		k.mu.Unlock()
		if !ok {
			writeQualifyNotFound(w, "lease not found")
			return
		}
		writeQualifyJSON(w, http.StatusOK, l)
	case http.MethodPost:
		var l kubeoperator.Lease
		_ = json.NewDecoder(r.Body).Decode(&l)
		key := kubeoperator.NamespacedName{Namespace: ns, Name: l.Metadata.Name}
		k.mu.Lock()
		l.Metadata.ResourceVersion = k.nextRVLocked()
		k.leases[key] = &l
		k.mu.Unlock()
		writeQualifyJSON(w, http.StatusCreated, &l)
	case http.MethodPut:
		var l kubeoperator.Lease
		_ = json.NewDecoder(r.Body).Decode(&l)
		key := kubeoperator.NamespacedName{Namespace: ns, Name: name}
		k.mu.Lock()
		l.Metadata.ResourceVersion = k.nextRVLocked()
		k.leases[key] = &l
		k.mu.Unlock()
		writeQualifyJSON(w, http.StatusOK, &l)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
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
		_ = runtimeCluster.upgradePodToImage(ctx, podName, "shard", image)
	}
	kubeAPI.onGatewayUpdated = func(podName, image string) {
		_ = runtimeCluster.upgradePodToImage(ctx, podName, "gateway", image)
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
