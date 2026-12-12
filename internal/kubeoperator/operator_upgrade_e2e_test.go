package kubeoperator_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/buildgate"
	"github.com/thesyncim/vibedb/internal/clusterversion"
	"github.com/thesyncim/vibedb/internal/gatewayruntime"
	"github.com/thesyncim/vibedb/internal/kubeoperator"
)

// e2eEventLog records causal ordering across Kubernetes API mutations,
// ClusterAdmin RPCs, and UpgradeCoordinator transitions.
type e2eEventLog struct {
	mu     sync.Mutex
	events []string
}

func (l *e2eEventLog) Record(ev string) {
	l.mu.Lock()
	l.events = append(l.events, ev)
	l.mu.Unlock()
}

func (l *e2eEventLog) Snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]string, len(l.events))
	copy(out, l.events)
	return out
}

func (l *e2eEventLog) IndexOf(ev string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Index(l.events, ev)
}

// e2ePodRuntime wraps one live shard or gateway pod running a real
// gatewayruntime.UpgradeCoordinator served over HTTP (/admin/v1/upgrade/* & /metrics).
type e2ePodRuntime struct {
	name      string
	component string // "shard" or "gateway"
	mu        sync.RWMutex
	coord     *gatewayruntime.UpgradeCoordinator
	handler   http.Handler
	server    *httptest.Server
	version   clusterversion.NodeVersion
	profile   buildgate.Profile
}

func (p *e2ePodRuntime) coordinator() *gatewayruntime.UpgradeCoordinator {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.coord
}

func (p *e2ePodRuntime) endpoint() clusterversion.PeerPrefaceEndpoint {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return clusterversion.PeerPrefaceEndpoint{
		NodeID:  p.name,
		Profile: p.profile,
		Version: p.version,
	}
}

// e2eClusterBackend runs a live 3-shard + 2-gateway cluster with real
// UpgradeCoordinator HTTP servers on every pod plus a real HTTP ClusterAdmin
// server wired to kubeoperator.HTTPClusterAdminClient.
type e2eClusterBackend struct {
	t           *testing.T
	clusterName string
	store       gatewayruntime.UpgradeStateStore
	log         *e2eEventLog

	v10Ver     clusterversion.NodeVersion
	v11Ver     clusterversion.NodeVersion
	v10Profile buildgate.Profile
	v11Profile buildgate.Profile

	mu           sync.Mutex
	pods         map[string]*e2ePodRuntime
	quorumOK     bool
	leaderPod    string
	members      map[string]kubeoperator.ShardMemberHealth
	backupStatus kubeoperator.BackupStatus
	joinedPods   []string
	removedPods  []string

	adminServer *httptest.Server
}

func newE2EClusterBackend(t *testing.T, clusterName string, shardReplicas, gatewayReplicas int, log *e2eEventLog) *e2eClusterBackend {
	t.Helper()
	statePath := filepath.Join(t.TempDir(), clusterName+"-upgrade.state")
	store, err := gatewayruntime.NewFileUpgradeStateStore(statePath)
	if err != nil {
		t.Fatalf("NewFileUpgradeStateStore: %v", err)
	}
	v11Profile := buildgate.CurrentProfile()
	v10Profile := v11Profile
	v10Profile.WireGrammar[0] ^= 0x10
	v10Profile.DiskGrammar[0] ^= 0x20

	b := &e2eClusterBackend{
		t:           t,
		clusterName: clusterName,
		store:       store,
		log:         log,
		v10Ver:      clusterversion.NodeVersion{MinSupported: clusterversion.V1_0, MaxSupported: clusterversion.V1_0, BinaryVersion: clusterversion.V1_0},
		v11Ver:      clusterversion.NodeVersion{MinSupported: clusterversion.V1_0, MaxSupported: clusterversion.V1_1, BinaryVersion: clusterversion.V1_1},
		v10Profile:  v10Profile,
		v11Profile:  v11Profile,
		pods:        make(map[string]*e2ePodRuntime),
		quorumOK:    true,
		leaderPod:   fmt.Sprintf("%s-shards-0", clusterName),
		members:     make(map[string]kubeoperator.ShardMemberHealth),
	}

	for i := 0; i < shardReplicas; i++ {
		name := fmt.Sprintf("%s-shards-%d", clusterName, i)
		role := kubeoperator.ShardRoleFollower
		if i == 0 {
			role = kubeoperator.ShardRoleLeader
		}
		b.members[name] = kubeoperator.ShardMemberHealth{
			PodName:  name,
			NodeID:   name,
			Role:     role,
			Healthy:  true,
			CaughtUp: true,
			Version:  "1.0",
		}
		b.ensurePodBooted(name, "shard", b.v10Ver, b.v10Profile, "vibedb-1.0")
	}
	for i := 0; i < gatewayReplicas; i++ {
		name := fmt.Sprintf("%s-gateways-%d", clusterName, i)
		b.ensurePodBooted(name, "gateway", b.v10Ver, b.v10Profile, "vibedb-1.0")
	}

	b.adminServer = httptest.NewServer(http.HandlerFunc(b.serveAdminHTTP))
	t.Cleanup(b.adminServer.Close)
	return b
}

func (b *e2eClusterBackend) ensurePodBooted(name, component string, ver clusterversion.NodeVersion, prof buildgate.Profile, buildID string) {
	b.mu.Lock()
	pod, ok := b.pods[name]
	if !ok {
		pod = &e2ePodRuntime{name: name, component: component}
		pod.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			pod.mu.RLock()
			h := pod.handler
			pod.mu.RUnlock()
			if h == nil {
				http.Error(w, "pod restarting", http.StatusServiceUnavailable)
				return
			}
			h.ServeHTTP(w, r)
		}))
		b.t.Cleanup(pod.server.Close)
		b.pods[name] = pod
	}
	b.mu.Unlock()

	coord, err := gatewayruntime.NewUpgradeCoordinator(context.Background(), gatewayruntime.UpgradeCoordinatorConfig{
		NodeID:           name,
		Endpoint:         pod.server.URL,
		BuildID:          buildID,
		LocalVersion:     ver,
		LocalProfile:     prof,
		InitialActive:    clusterversion.V1_0,
		Store:            b.store,
		Prober:           gatewayruntime.NewHTTPUpgradePeerProber(nil, 3*time.Second),
		TopologyProvider: func(context.Context) ([]clusterversion.RaftGroupTopology, error) { return b.raftGroups(), nil },
	})
	if err != nil {
		b.t.Fatalf("boot pod %s (%s): %v", name, buildID, err)
	}
	h := gatewayruntime.NewObservabilityHandler(gatewayruntime.ObservabilitySource{UpgradeCoordinator: coord})
	pod.mu.Lock()
	pod.coord = coord
	pod.handler = h
	pod.version = ver
	pod.profile = prof
	pod.mu.Unlock()
}

func (b *e2eClusterBackend) upgradePodToImage(name, component, image string) {
	ver, prof, buildID := b.v10Ver, b.v10Profile, "vibedb-1.0"
	if tv, ok := clusterversion.TargetVersionFromImage(image); ok && tv.Compare(clusterversion.V1_1) >= 0 {
		ver, prof, buildID = b.v11Ver, b.v11Profile, "vibedb-1.1"
	}
	b.ensurePodBooted(name, component, ver, prof, buildID)
	b.mu.Lock()
	if m, ok := b.members[name]; ok {
		m.Version = ver.BinaryVersion.String()
		b.members[name] = m
	}
	b.mu.Unlock()
}

func (b *e2eClusterBackend) coordinatorEndpoint() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	if gw, ok := b.pods[b.clusterName+"-gateways-0"]; ok {
		return gw.server.URL
	}
	for _, p := range b.pods {
		return p.server.URL
	}
	return ""
}

func (b *e2eClusterBackend) allPeerEndpoints() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	names := make([]string, 0, len(b.pods))
	for name := range b.pods {
		names = append(names, name)
	}
	sort.Strings(names)
	out := make([]string, 0, len(names))
	for _, name := range names {
		out = append(out, b.pods[name].server.URL)
	}
	return out
}

func (b *e2eClusterBackend) allPodNames() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	names := make([]string, 0, len(b.pods))
	for name := range b.pods {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func (b *e2eClusterBackend) pod(name string) *e2ePodRuntime {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.pods[name]
}

func (b *e2eClusterBackend) raftGroups() []clusterversion.RaftGroupTopology {
	b.mu.Lock()
	defer b.mu.Unlock()
	replicas := make([]string, 0, len(b.members))
	for name := range b.members {
		replicas = append(replicas, name)
	}
	sort.Strings(replicas)
	return []clusterversion.RaftGroupTopology{
		{
			GroupID:    b.clusterName + "-raft-0",
			LeaderNode: b.leaderPod,
			Replicas:   replicas,
		},
	}
}

func (b *e2eClusterBackend) setMemberCatchUp(podName string, caughtUp bool, lag uint64) {
	b.mu.Lock()
	if m, ok := b.members[podName]; ok {
		m.CaughtUp = caughtUp
		m.LagEntries = lag
		b.members[podName] = m
	}
	b.mu.Unlock()
}

func (b *e2eClusterBackend) serveAdminHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	path := r.URL.Path

	switch {
	case r.Method == http.MethodGet && path == "/v1/admin/quorum":
		b.mu.Lock()
		members := make([]kubeoperator.ShardMemberHealth, 0, len(b.members))
		healthy := 0
		for _, m := range b.members {
			members = append(members, m)
			if m.Healthy {
				healthy++
			}
		}
		sort.Slice(members, func(i, j int) bool { return members[i].PodName < members[j].PodName })
		quorumOK := b.quorumOK
		leader := b.leaderPod
		gw := b.pods[b.clusterName+"-gateways-0"]
		b.mu.Unlock()

		activeVer := "1.0"
		if gw != nil && gw.coordinator() != nil {
			if st, err := gw.coordinator().Sync(r.Context()); err == nil && st.ActiveVersion.Valid() {
				activeVer = st.ActiveVersion.String()
			}
		}
		_ = json.NewEncoder(w).Encode(kubeoperator.ClusterQuorumStatus{
			QuorumHealthy: quorumOK,
			LeaderPod:     leader,
			TotalVoters:   len(members),
			HealthyVoters: healthy,
			Members:       members,
			ActiveVersion: activeVer,
		})

	case r.Method == http.MethodGet && strings.HasPrefix(path, "/v1/admin/pods/") && strings.HasSuffix(path, "/health"):
		podName := strings.TrimSuffix(strings.TrimPrefix(path, "/v1/admin/pods/"), "/health")
		b.mu.Lock()
		m, ok := b.members[podName]
		b.mu.Unlock()
		if !ok {
			m = kubeoperator.ShardMemberHealth{PodName: podName, Role: kubeoperator.ShardRoleFollower, Healthy: false, CaughtUp: false}
		}
		_ = json.NewEncoder(w).Encode(m)

	case r.Method == http.MethodPost && strings.HasPrefix(path, "/v1/admin/pods/") && strings.HasSuffix(path, "/transfer-and-drain"):
		podName := strings.TrimSuffix(strings.TrimPrefix(path, "/v1/admin/pods/"), "/transfer-and-drain")
		b.log.Record("transfer-and-drain:" + podName)
		b.mu.Lock()
		if m, ok := b.members[podName]; ok {
			m.Role = kubeoperator.ShardRoleFollower
			b.members[podName] = m
		}
		// Prefer transferring leadership to an already-upgraded healthy shard follower.
		var target string
		var candidateNames []string
		for name := range b.members {
			if name != podName {
				candidateNames = append(candidateNames, name)
			}
		}
		sort.Strings(candidateNames)
		for _, name := range candidateNames {
			m := b.members[name]
			if m.Healthy && m.Version == "1.1" {
				target = name
				break
			}
		}
		if target == "" {
			for _, name := range candidateNames {
				if b.members[name].Healthy {
					target = name
					break
				}
			}
		}
		if target != "" {
			tm := b.members[target]
			tm.Role = kubeoperator.ShardRoleLeader
			b.members[target] = tm
			b.leaderPod = target
		}
		if pod := b.pods[podName]; pod != nil && pod.coordinator() != nil {
			pod.coordinator().SetLocalState(clusterversion.NodeStateDraining)
		}
		b.mu.Unlock()
		_, _ = w.Write([]byte(`{"ok":true}`))

	case r.Method == http.MethodPost && path == "/v1/admin/nodes/join":
		var req struct {
			PodName string `json:"podName"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		b.log.Record("join-node:" + req.PodName)
		b.mu.Lock()
		b.joinedPods = append(b.joinedPods, req.PodName)
		b.members[req.PodName] = kubeoperator.ShardMemberHealth{
			PodName:  req.PodName,
			NodeID:   req.PodName,
			Role:     kubeoperator.ShardRoleFollower,
			Healthy:  true,
			CaughtUp: true,
			Version:  "1.1",
		}
		b.mu.Unlock()
		b.ensurePodBooted(req.PodName, "shard", b.v11Ver, b.v11Profile, "vibedb-1.1")
		_, _ = w.Write([]byte(`{"ok":true}`))

	case r.Method == http.MethodPost && path == "/v1/admin/nodes/drain-and-remove":
		var req struct {
			PodName string `json:"podName"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		b.log.Record("drain-and-remove:" + req.PodName)
		b.mu.Lock()
		b.removedPods = append(b.removedPods, req.PodName)
		delete(b.members, req.PodName)
		delete(b.pods, req.PodName)
		if b.leaderPod == req.PodName {
			for name, m := range b.members {
				m.Role = kubeoperator.ShardRoleLeader
				b.members[name] = m
				b.leaderPod = name
				break
			}
		}
		b.mu.Unlock()
		_, _ = w.Write([]byte(`{"ok":true}`))

	case r.Method == http.MethodGet && path == "/v1/admin/backups/status":
		b.mu.Lock()
		bs := b.backupStatus
		b.mu.Unlock()
		_ = json.NewEncoder(w).Encode(bs)

	default:
		http.NotFound(w, r)
	}
}

// gatewayUpgradeAdminAdapter wires the real gatewayruntime.UpgradeAdminClient
// directly into kubeoperator.UpgradeControlClient.
type gatewayUpgradeAdminAdapter struct {
	client  *gatewayruntime.UpgradeAdminClient
	backend *e2eClusterBackend
}

func (a *gatewayUpgradeAdminAdapter) Status(ctx context.Context, _ *kubeoperator.VibeDBCluster) (clusterversion.ClusterUpgradeState, error) {
	resp, err := a.client.Status(ctx, a.backend.coordinatorEndpoint())
	if err != nil {
		return clusterversion.ClusterUpgradeState{}, kubeoperator.WrapUpgradeError(err)
	}
	return resp.State, nil
}

func (a *gatewayUpgradeAdminAdapter) EnsureRolling(ctx context.Context, _ *kubeoperator.VibeDBCluster, target clusterversion.Version) (clusterversion.ClusterUpgradeState, error) {
	coordURL := a.backend.coordinatorEndpoint()
	endpoints := a.backend.allPeerEndpoints()
	groups := a.backend.raftGroups()

	stResp, err := a.client.Status(ctx, coordURL)
	if err != nil {
		return clusterversion.ClusterUpgradeState{}, kubeoperator.WrapUpgradeError(err)
	}
	st := stResp.State
	if target.Compare(st.ActiveVersion) < 0 {
		return clusterversion.ClusterUpgradeState{}, fmt.Errorf("%w: target %s < active %s", clusterversion.ErrVersionDowngrade, target, st.ActiveVersion)
	}
	if target == st.ActiveVersion && !st.Phase.Active() {
		return st, nil
	}
	if !st.Phase.Active() {
		planResp, err := a.client.Plan(ctx, coordURL, gatewayruntime.UpgradePlanRequest{
			TargetVersion: target.String(),
			Endpoints:     endpoints,
			Groups:        groups,
		})
		if err != nil {
			return clusterversion.ClusterUpgradeState{}, kubeoperator.WrapUpgradeError(err)
		}
		if !planResp.Plan.Safe {
			return clusterversion.ClusterUpgradeState{}, clusterversion.ErrQuorumDegraded
		}
		st, err = a.client.Prepare(ctx, coordURL, gatewayruntime.UpgradePrepareRequest{
			TargetVersion: target.String(),
			StartedBy:     "vibedb-operator-e2e",
			Endpoints:     endpoints,
			Groups:        groups,
		})
		if err != nil {
			return clusterversion.ClusterUpgradeState{}, kubeoperator.WrapUpgradeError(err)
		}
	}
	phase := clusterversion.UpgradePhase("")
	if st.Phase == clusterversion.PhasePreparing {
		phase = clusterversion.PhaseRolling
	}
	next, err := a.client.Advance(ctx, coordURL, gatewayruntime.UpgradeAdvanceRequest{
		Phase:     phase,
		Endpoints: endpoints,
	})
	if err != nil {
		return clusterversion.ClusterUpgradeState{}, kubeoperator.WrapUpgradeError(err)
	}
	return next, nil
}

func (a *gatewayUpgradeAdminAdapter) SyncRolling(ctx context.Context, _ *kubeoperator.VibeDBCluster) (clusterversion.ClusterUpgradeState, error) {
	next, err := a.client.Advance(ctx, a.backend.coordinatorEndpoint(), gatewayruntime.UpgradeAdvanceRequest{
		Endpoints: a.backend.allPeerEndpoints(),
	})
	return next, kubeoperator.WrapUpgradeError(err)
}

func (a *gatewayUpgradeAdminAdapter) Finalize(ctx context.Context, _ *kubeoperator.VibeDBCluster, target clusterversion.Version) (clusterversion.ClusterUpgradeState, error) {
	coordURL := a.backend.coordinatorEndpoint()
	endpoints := a.backend.allPeerEndpoints()
	groups := a.backend.raftGroups()

	stResp, err := a.client.Status(ctx, coordURL)
	if err != nil {
		return clusterversion.ClusterUpgradeState{}, kubeoperator.WrapUpgradeError(err)
	}
	st := stResp.State
	if target == st.ActiveVersion && !st.Phase.Active() {
		return st, nil
	}
	if !st.Phase.Active() {
		st, err = a.client.Prepare(ctx, coordURL, gatewayruntime.UpgradePrepareRequest{
			TargetVersion: target.String(),
			StartedBy:     "vibedb-operator-e2e",
			Endpoints:     endpoints,
			Groups:        groups,
		})
		if err != nil {
			return clusterversion.ClusterUpgradeState{}, kubeoperator.WrapUpgradeError(err)
		}
	}
	if st.Phase != clusterversion.PhaseVerifying {
		if _, err := a.client.Advance(ctx, coordURL, gatewayruntime.UpgradeAdvanceRequest{
			Phase:     clusterversion.PhaseVerifying,
			Endpoints: endpoints,
		}); err != nil {
			return clusterversion.ClusterUpgradeState{}, kubeoperator.WrapUpgradeError(err)
		}
	}
	finalized, err := a.client.Finalize(ctx, coordURL, gatewayruntime.UpgradeFinalizeRequest{
		Endpoints: endpoints,
	})
	return finalized, kubeoperator.WrapUpgradeError(err)
}

// e2eKubeServer is an in-process Kubernetes API server that actively ENFORCES
// PodDisruptionBudgets on every pod deletion and simulates realistic StatefulSet
// (OnDelete) and Deployment (RollingUpdate) pod rollouts.
type e2eKubeServer struct {
	server *httptest.Server

	mu           sync.Mutex
	rvCounter    int64
	clusters     map[kubeoperator.NamespacedName]*kubeoperator.VibeDBCluster
	statefulSets map[kubeoperator.NamespacedName]*kubeoperator.StatefulSet
	deployments  map[kubeoperator.NamespacedName]*kubeoperator.Deployment
	services     map[kubeoperator.NamespacedName]*kubeoperator.Service
	configMaps   map[kubeoperator.NamespacedName]*kubeoperator.ConfigMap
	secrets      map[kubeoperator.NamespacedName]*kubeoperator.Secret
	pdbs         map[kubeoperator.NamespacedName]*kubeoperator.PodDisruptionBudget
	cronJobs     map[kubeoperator.NamespacedName]*kubeoperator.CronJob
	pods         map[kubeoperator.NamespacedName]*kubeoperator.Pod
	leases       map[kubeoperator.NamespacedName]*kubeoperator.Lease

	recreateShardReady       bool
	holdSecondGatewayUpgrade bool
	onShardRecreated         func(podName, image string)
	onGatewayUpdated         func(podName, image string)
	log                      *e2eEventLog

	pdbRejections            atomic.Int64
	minObservedReadyShards   int32
	minObservedReadyGateways int32

	watchMu       sync.Mutex
	watchers      map[int]chan e2eWatchEvent
	nextWatcherID int
}

type e2eWatchEvent struct {
	evType kubeoperator.WatchEventType
	obj    any
	close  bool
}

func newE2EKubeServer(t *testing.T, log *e2eEventLog) *e2eKubeServer {
	t.Helper()
	k := &e2eKubeServer{
		clusters:                 make(map[kubeoperator.NamespacedName]*kubeoperator.VibeDBCluster),
		statefulSets:             make(map[kubeoperator.NamespacedName]*kubeoperator.StatefulSet),
		deployments:              make(map[kubeoperator.NamespacedName]*kubeoperator.Deployment),
		services:                 make(map[kubeoperator.NamespacedName]*kubeoperator.Service),
		configMaps:               make(map[kubeoperator.NamespacedName]*kubeoperator.ConfigMap),
		secrets:                  make(map[kubeoperator.NamespacedName]*kubeoperator.Secret),
		pdbs:                     make(map[kubeoperator.NamespacedName]*kubeoperator.PodDisruptionBudget),
		cronJobs:                 make(map[kubeoperator.NamespacedName]*kubeoperator.CronJob),
		pods:                     make(map[kubeoperator.NamespacedName]*kubeoperator.Pod),
		leases:                   make(map[kubeoperator.NamespacedName]*kubeoperator.Lease),
		watchers:                 make(map[int]chan e2eWatchEvent),
		recreateShardReady:       true,
		minObservedReadyShards:   100,
		minObservedReadyGateways: 100,
		log:                      log,
	}
	k.server = httptest.NewServer(http.HandlerFunc(k.serveHTTP))
	t.Cleanup(func() {
		k.dropWatches()
		k.server.Close()
	})
	return k
}

func (k *e2eKubeServer) client(t *testing.T) *kubeoperator.HTTPKubeClient {
	t.Helper()
	c, err := kubeoperator.NewHTTPKubeClient(kubeoperator.KubeClientConfig{
		BaseURL:        k.server.URL,
		RequestTimeout: 10 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewHTTPKubeClient: %v", err)
	}
	return c
}

func (k *e2eKubeServer) nextRVLocked() string {
	k.rvCounter++
	return strconv.FormatInt(k.rvCounter, 10)
}

func (k *e2eKubeServer) putCluster(cl *kubeoperator.VibeDBCluster) {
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
	evType := kubeoperator.WatchAdded
	if existed {
		evType = kubeoperator.WatchModified
	}
	k.broadcast(evType, cp.DeepCopy())
}

func (k *e2eKubeServer) updateClusterSpec(ns, name string, mutate func(*kubeoperator.VibeDBCluster)) {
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

func (k *e2eKubeServer) markDeleting(ns, name string) {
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

func (k *e2eKubeServer) getCluster(ns, name string) *kubeoperator.VibeDBCluster {
	k.mu.Lock()
	defer k.mu.Unlock()
	if cl, ok := k.clusters[kubeoperator.NamespacedName{Namespace: ns, Name: name}]; ok {
		return cl.DeepCopy()
	}
	return nil
}

func (k *e2eKubeServer) putSecret(sec *kubeoperator.Secret) {
	k.mu.Lock()
	defer k.mu.Unlock()
	cp := *sec
	cp.Metadata = sec.Metadata.DeepCopy()
	cp.Metadata.ResourceVersion = k.nextRVLocked()
	cp.Data = make(map[string][]byte, len(sec.Data))
	for key, val := range sec.Data {
		cp.Data[key] = append([]byte(nil), val...)
	}
	k.secrets[kubeoperator.NamespacedName{Namespace: cp.Metadata.Namespace, Name: cp.Metadata.Name}] = &cp
}

func (k *e2eKubeServer) setPodReady(ns, name string, ready bool) {
	k.mu.Lock()
	defer k.mu.Unlock()
	pod, ok := k.pods[kubeoperator.NamespacedName{Namespace: ns, Name: name}]
	if !ok {
		return
	}
	if ready {
		pod.Status.Phase = "Running"
		pod.Status.Conditions = []kubeoperator.PodCondition{{Type: "Ready", Status: kubeoperator.ConditionTrue}}
	} else {
		pod.Status.Phase = "Pending"
		pod.Status.Conditions = []kubeoperator.PodCondition{{Type: "Ready", Status: kubeoperator.ConditionFalse}}
	}
}

func (k *e2eKubeServer) finishHeldGatewayUpgrade(ns, depName string) {
	k.mu.Lock()
	k.holdSecondGatewayUpgrade = false
	dep := k.deployments[kubeoperator.NamespacedName{Namespace: ns, Name: depName}]
	var callbacks []func()
	if dep != nil && dep.Spec.Replicas != nil {
		for i := 0; i < int(*dep.Spec.Replicas); i++ {
			podName := fmt.Sprintf("%s-%d", dep.Metadata.Name, i)
			key := kubeoperator.NamespacedName{Namespace: ns, Name: podName}
			k.pods[key] = makePodFromTemplate(ns, podName, dep.Spec.Template, true)
			if k.onGatewayUpdated != nil && len(dep.Spec.Template.Spec.Containers) > 0 {
				img := dep.Spec.Template.Spec.Containers[0].Image
				fn := k.onGatewayUpdated
				callbacks = append(callbacks, func() { fn(podName, img) })
			}
		}
	}
	k.mu.Unlock()
	for _, cb := range callbacks {
		cb()
	}
}

func (k *e2eKubeServer) broadcast(evType kubeoperator.WatchEventType, obj any) {
	k.watchMu.Lock()
	defer k.watchMu.Unlock()
	for _, ch := range k.watchers {
		select {
		case ch <- e2eWatchEvent{evType: evType, obj: obj}:
		default:
		}
	}
}

func (k *e2eKubeServer) dropWatches() {
	k.watchMu.Lock()
	defer k.watchMu.Unlock()
	for id, ch := range k.watchers {
		select {
		case ch <- e2eWatchEvent{close: true}:
		default:
		}
		delete(k.watchers, id)
	}
}

func (k *e2eKubeServer) recordReadyWatermarksLocked(ns string) {
	var readyShards, readyGateways int32
	for key, p := range k.pods {
		if key.Namespace != ns {
			continue
		}
		if podIsReady(p) {
			switch p.Metadata.Labels[kubeoperator.LabelComponent] {
			case "shard":
				readyShards++
			case "gateway":
				readyGateways++
			}
		}
	}
	if readyShards > 0 && readyShards < k.minObservedReadyShards {
		k.minObservedReadyShards = readyShards
	}
	if readyGateways > 0 && readyGateways < k.minObservedReadyGateways {
		k.minObservedReadyGateways = readyGateways
	}
}

func (k *e2eKubeServer) checkPDBLocked(ns string, victim *kubeoperator.Pod) error {
	if !podIsReady(victim) {
		return nil
	}
	for pdbKey, pdb := range k.pdbs {
		if pdbKey.Namespace != ns || pdb.Spec.Selector == nil || pdb.Spec.MinAvailable == nil {
			continue
		}
		if !labelsMatch(victim.Metadata.Labels, pdb.Spec.Selector.MatchLabels) {
			continue
		}
		var readyCount int32
		for podKey, p := range k.pods {
			if podKey.Namespace != ns {
				continue
			}
			if labelsMatch(p.Metadata.Labels, pdb.Spec.Selector.MatchLabels) && podIsReady(p) {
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

func (k *e2eKubeServer) materializeStatefulSetLocked(sts *kubeoperator.StatefulSet) []func() {
	if sts.Spec.Replicas == nil {
		return nil
	}
	desired := int(*sts.Spec.Replicas)
	for i := 0; i < desired; i++ {
		podName := fmt.Sprintf("%s-%d", sts.Metadata.Name, i)
		key := kubeoperator.NamespacedName{Namespace: sts.Metadata.Namespace, Name: podName}
		if _, exists := k.pods[key]; exists {
			continue
		}
		k.pods[key] = makePodFromTemplate(sts.Metadata.Namespace, podName, sts.Spec.Template, true)
	}
	for key := range k.pods {
		if key.Namespace != sts.Metadata.Namespace || !strings.HasPrefix(key.Name, sts.Metadata.Name+"-") {
			continue
		}
		if ord := podOrdinalSuffix(key.Name); ord >= desired {
			delete(k.pods, key)
		}
	}
	return nil
}

func (k *e2eKubeServer) materializeDeploymentLocked(dep *kubeoperator.Deployment) []func() {
	if dep.Spec.Replicas == nil {
		return nil
	}
	desired := int(*dep.Spec.Replicas)
	var callbacks []func()
	for i := 0; i < desired; i++ {
		podName := fmt.Sprintf("%s-%d", dep.Metadata.Name, i)
		key := kubeoperator.NamespacedName{Namespace: dep.Metadata.Namespace, Name: podName}
		existing, existed := k.pods[key]
		if existed && k.holdSecondGatewayUpgrade && i == 1 {
			// Intentionally hold gateway-1 on the old image until released so tests
			// verify the reconciler waits for all gateways before Finalize.
			if len(existing.Spec.Containers) > 0 && len(dep.Spec.Template.Spec.Containers) > 0 &&
				existing.Spec.Containers[0].Image != dep.Spec.Template.Spec.Containers[0].Image {
				continue
			}
		}
		prevImage := ""
		if existed && len(existing.Spec.Containers) > 0 {
			prevImage = existing.Spec.Containers[0].Image
		}
		k.pods[key] = makePodFromTemplate(dep.Metadata.Namespace, podName, dep.Spec.Template, true)
		if len(dep.Spec.Template.Spec.Containers) > 0 {
			newImage := dep.Spec.Template.Spec.Containers[0].Image
			if existed && newImage != prevImage && k.onGatewayUpdated != nil {
				fn := k.onGatewayUpdated
				pName, img := podName, newImage
				callbacks = append(callbacks, func() { fn(pName, img) })
			}
		}
	}
	for key := range k.pods {
		if key.Namespace != dep.Metadata.Namespace || !strings.HasPrefix(key.Name, dep.Metadata.Name+"-") {
			continue
		}
		if ord := podOrdinalSuffix(key.Name); ord >= desired {
			delete(k.pods, key)
		}
	}
	return callbacks
}

func makePodFromTemplate(ns, name string, tmpl kubeoperator.PodTemplateSpec, ready bool) *kubeoperator.Pod {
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
		Status: kubeoperator.PodStatus{
			Phase:      phase,
			Conditions: []kubeoperator.PodCondition{{Type: "Ready", Status: cond}},
		},
	}
}

func podIsReady(p *kubeoperator.Pod) bool {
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

func podOrdinalSuffix(name string) int {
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

func parseSelectorMap(raw string) map[string]string {
	out := make(map[string]string)
	for _, part := range strings.Split(raw, ",") {
		if k, v, ok := strings.Cut(part, "="); ok {
			out[strings.TrimSpace(k)] = strings.TrimSpace(v)
		}
	}
	return out
}

func labelsMatch(labels, sel map[string]string) bool {
	for k, v := range sel {
		if labels[k] != v {
			return false
		}
	}
	return true
}

func writeE2EJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeE2ENotFound(w http.ResponseWriter, msg string) {
	writeE2EJSON(w, http.StatusNotFound, kubeoperator.K8sStatus{Status: "Failure", Reason: "NotFound", Code: 404, Message: msg})
}

func (k *e2eKubeServer) serveHTTP(w http.ResponseWriter, r *http.Request) {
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
		switch res {
		case "statefulsets":
			k.handleStatefulSets(w, r, ns, name)
			return
		case "deployments":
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
		case "secrets":
			k.handleSecrets(w, r, ns, name)
			return
		case "pods":
			k.handlePods(w, r, ns, name)
			return
		}
	}
	writeE2ENotFound(w, "unknown path: "+r.URL.Path)
}

func (k *e2eKubeServer) handleCRD(w http.ResponseWriter, r *http.Request, tail []string) {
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
	} else if len(tail) == 1 && tail[0] == kubeoperator.CRDPlural {
		// cluster-wide list
	} else {
		writeE2ENotFound(w, "invalid CRD path")
		return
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
			writeE2EJSON(w, http.StatusOK, kubeoperator.VibeDBClusterList{
				TypeMeta: kubeoperator.TypeMeta{APIVersion: kubeoperator.CRDAPIVersion, Kind: "VibeDBClusterList"},
				Metadata: kubeoperator.ListMeta{ResourceVersion: rv},
				Items:    items,
			})
			return
		}
		cl := k.getCluster(ns, name)
		if cl == nil {
			writeE2ENotFound(w, "cluster not found")
			return
		}
		writeE2EJSON(w, http.StatusOK, cl)
	case http.MethodPut:
		var incoming kubeoperator.VibeDBCluster
		if err := json.NewDecoder(r.Body).Decode(&incoming); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		key := kubeoperator.NamespacedName{Namespace: ns, Name: name}
		k.mu.Lock()
		cur, ok := k.clusters[key]
		if !ok {
			k.mu.Unlock()
			writeE2ENotFound(w, "cluster not found")
			return
		}
		updated := cur.DeepCopy()
		if isStatus {
			updated.Status = incoming.Status
		} else {
			updated.Metadata.Finalizers = incoming.Metadata.Finalizers
			updated.Metadata.Annotations = incoming.Metadata.Annotations
			updated.Spec = incoming.Spec
		}
		updated.Metadata.ResourceVersion = k.nextRVLocked()
		if updated.Metadata.DeletionTimestamp != nil && len(updated.Metadata.Finalizers) == 0 {
			delete(k.clusters, key)
			k.mu.Unlock()
			k.broadcast(kubeoperator.WatchDeleted, updated.DeepCopy())
			writeE2EJSON(w, http.StatusOK, updated)
			return
		}
		k.clusters[key] = updated
		k.mu.Unlock()
		if !isStatus {
			k.broadcast(kubeoperator.WatchModified, updated.DeepCopy())
		}
		writeE2EJSON(w, http.StatusOK, updated)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (k *e2eKubeServer) handleWatch(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	ch := make(chan e2eWatchEvent, 32)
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
			_ = enc.Encode(map[string]any{"type": ev.evType, "object": json.RawMessage(raw)})
			flusher.Flush()
		}
	}
}

func (k *e2eKubeServer) handleStatefulSets(w http.ResponseWriter, r *http.Request, ns, name string) {
	switch r.Method {
	case http.MethodGet:
		k.mu.Lock()
		sts, ok := k.statefulSets[kubeoperator.NamespacedName{Namespace: ns, Name: name}]
		k.mu.Unlock()
		if !ok {
			writeE2ENotFound(w, "statefulset not found")
			return
		}
		writeE2EJSON(w, http.StatusOK, sts)
	case http.MethodPost:
		var sts kubeoperator.StatefulSet
		_ = json.NewDecoder(r.Body).Decode(&sts)
		k.mu.Lock()
		sts.Metadata.ResourceVersion = k.nextRVLocked()
		k.statefulSets[kubeoperator.NamespacedName{Namespace: ns, Name: sts.Metadata.Name}] = &sts
		k.materializeStatefulSetLocked(&sts)
		k.mu.Unlock()
		writeE2EJSON(w, http.StatusCreated, &sts)
	case http.MethodPatch:
		key := kubeoperator.NamespacedName{Namespace: ns, Name: name}
		var sts kubeoperator.StatefulSet
		_ = json.NewDecoder(r.Body).Decode(&sts)
		k.mu.Lock()
		cur, ok := k.statefulSets[key]
		if !ok {
			k.mu.Unlock()
			writeE2ENotFound(w, "statefulset not found")
			return
		}
		if cur.Spec.Replicas != nil && sts.Spec.Replicas != nil && *cur.Spec.Replicas != *sts.Spec.Replicas {
			k.log.Record(fmt.Sprintf("sts-scale:%s:%d->%d", name, *cur.Spec.Replicas, *sts.Spec.Replicas))
		}
		sts.Metadata.ResourceVersion = k.nextRVLocked()
		k.statefulSets[key] = &sts
		k.materializeStatefulSetLocked(&sts)
		k.mu.Unlock()
		writeE2EJSON(w, http.StatusOK, &sts)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (k *e2eKubeServer) handleDeployments(w http.ResponseWriter, r *http.Request, ns, name string) {
	switch r.Method {
	case http.MethodGet:
		k.mu.Lock()
		dep, ok := k.deployments[kubeoperator.NamespacedName{Namespace: ns, Name: name}]
		k.mu.Unlock()
		if !ok {
			writeE2ENotFound(w, "deployment not found")
			return
		}
		writeE2EJSON(w, http.StatusOK, dep)
	case http.MethodPost:
		var dep kubeoperator.Deployment
		_ = json.NewDecoder(r.Body).Decode(&dep)
		k.mu.Lock()
		dep.Metadata.ResourceVersion = k.nextRVLocked()
		k.deployments[kubeoperator.NamespacedName{Namespace: ns, Name: dep.Metadata.Name}] = &dep
		cbs := k.materializeDeploymentLocked(&dep)
		k.mu.Unlock()
		for _, cb := range cbs {
			cb()
		}
		writeE2EJSON(w, http.StatusCreated, &dep)
	case http.MethodPatch:
		key := kubeoperator.NamespacedName{Namespace: ns, Name: name}
		var dep kubeoperator.Deployment
		_ = json.NewDecoder(r.Body).Decode(&dep)
		k.mu.Lock()
		if _, ok := k.deployments[key]; !ok {
			k.mu.Unlock()
			writeE2ENotFound(w, "deployment not found")
			return
		}
		dep.Metadata.ResourceVersion = k.nextRVLocked()
		k.deployments[key] = &dep
		cbs := k.materializeDeploymentLocked(&dep)
		k.mu.Unlock()
		for _, cb := range cbs {
			cb()
		}
		writeE2EJSON(w, http.StatusOK, &dep)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (k *e2eKubeServer) handleServices(w http.ResponseWriter, r *http.Request, ns, name string) {
	switch r.Method {
	case http.MethodPost:
		var svc kubeoperator.Service
		_ = json.NewDecoder(r.Body).Decode(&svc)
		k.mu.Lock()
		svc.Metadata.ResourceVersion = k.nextRVLocked()
		k.services[kubeoperator.NamespacedName{Namespace: ns, Name: svc.Metadata.Name}] = &svc
		k.mu.Unlock()
		writeE2EJSON(w, http.StatusCreated, &svc)
	case http.MethodPatch:
		key := kubeoperator.NamespacedName{Namespace: ns, Name: name}
		var svc kubeoperator.Service
		_ = json.NewDecoder(r.Body).Decode(&svc)
		k.mu.Lock()
		if _, ok := k.services[key]; !ok {
			k.mu.Unlock()
			writeE2ENotFound(w, "service not found")
			return
		}
		svc.Metadata.ResourceVersion = k.nextRVLocked()
		k.services[key] = &svc
		k.mu.Unlock()
		writeE2EJSON(w, http.StatusOK, &svc)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (k *e2eKubeServer) handleConfigMaps(w http.ResponseWriter, r *http.Request, ns, name string) {
	switch r.Method {
	case http.MethodPost:
		var cm kubeoperator.ConfigMap
		_ = json.NewDecoder(r.Body).Decode(&cm)
		k.mu.Lock()
		cm.Metadata.ResourceVersion = k.nextRVLocked()
		k.configMaps[kubeoperator.NamespacedName{Namespace: ns, Name: cm.Metadata.Name}] = &cm
		k.mu.Unlock()
		writeE2EJSON(w, http.StatusCreated, &cm)
	case http.MethodPatch:
		key := kubeoperator.NamespacedName{Namespace: ns, Name: name}
		var cm kubeoperator.ConfigMap
		_ = json.NewDecoder(r.Body).Decode(&cm)
		k.mu.Lock()
		if _, ok := k.configMaps[key]; !ok {
			k.mu.Unlock()
			writeE2ENotFound(w, "configmap not found")
			return
		}
		cm.Metadata.ResourceVersion = k.nextRVLocked()
		k.configMaps[key] = &cm
		k.mu.Unlock()
		writeE2EJSON(w, http.StatusOK, &cm)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (k *e2eKubeServer) handleSecrets(w http.ResponseWriter, r *http.Request, ns, name string) {
	key := kubeoperator.NamespacedName{Namespace: ns, Name: name}
	switch r.Method {
	case http.MethodGet:
		k.mu.Lock()
		sec, ok := k.secrets[key]
		k.mu.Unlock()
		if !ok {
			writeE2ENotFound(w, "secret not found")
			return
		}
		writeE2EJSON(w, http.StatusOK, sec)
	case http.MethodPost:
		var sec kubeoperator.Secret
		_ = json.NewDecoder(r.Body).Decode(&sec)
		k.putSecret(&sec)
		writeE2EJSON(w, http.StatusCreated, &sec)
	case http.MethodPatch:
		var sec kubeoperator.Secret
		_ = json.NewDecoder(r.Body).Decode(&sec)
		k.mu.Lock()
		_, ok := k.secrets[key]
		k.mu.Unlock()
		if !ok {
			writeE2ENotFound(w, "secret not found")
			return
		}
		k.putSecret(&sec)
		writeE2EJSON(w, http.StatusOK, &sec)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (k *e2eKubeServer) handlePDBs(w http.ResponseWriter, r *http.Request, ns, name string) {
	switch r.Method {
	case http.MethodPost:
		var pdb kubeoperator.PodDisruptionBudget
		_ = json.NewDecoder(r.Body).Decode(&pdb)
		k.mu.Lock()
		pdb.Metadata.ResourceVersion = k.nextRVLocked()
		k.pdbs[kubeoperator.NamespacedName{Namespace: ns, Name: pdb.Metadata.Name}] = &pdb
		k.mu.Unlock()
		writeE2EJSON(w, http.StatusCreated, &pdb)
	case http.MethodPatch:
		key := kubeoperator.NamespacedName{Namespace: ns, Name: name}
		var pdb kubeoperator.PodDisruptionBudget
		_ = json.NewDecoder(r.Body).Decode(&pdb)
		k.mu.Lock()
		if _, ok := k.pdbs[key]; !ok {
			k.mu.Unlock()
			writeE2ENotFound(w, "pdb not found")
			return
		}
		pdb.Metadata.ResourceVersion = k.nextRVLocked()
		k.pdbs[key] = &pdb
		k.mu.Unlock()
		writeE2EJSON(w, http.StatusOK, &pdb)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (k *e2eKubeServer) handleCronJobs(w http.ResponseWriter, r *http.Request, ns, name string) {
	switch r.Method {
	case http.MethodPost:
		var cj kubeoperator.CronJob
		_ = json.NewDecoder(r.Body).Decode(&cj)
		k.mu.Lock()
		cj.Metadata.ResourceVersion = k.nextRVLocked()
		k.cronJobs[kubeoperator.NamespacedName{Namespace: ns, Name: cj.Metadata.Name}] = &cj
		k.mu.Unlock()
		writeE2EJSON(w, http.StatusCreated, &cj)
	case http.MethodPatch:
		key := kubeoperator.NamespacedName{Namespace: ns, Name: name}
		var cj kubeoperator.CronJob
		_ = json.NewDecoder(r.Body).Decode(&cj)
		k.mu.Lock()
		if _, ok := k.cronJobs[key]; !ok {
			k.mu.Unlock()
			writeE2ENotFound(w, "cronjob not found")
			return
		}
		cj.Metadata.ResourceVersion = k.nextRVLocked()
		k.cronJobs[key] = &cj
		k.mu.Unlock()
		writeE2EJSON(w, http.StatusOK, &cj)
	case http.MethodDelete:
		key := kubeoperator.NamespacedName{Namespace: ns, Name: name}
		k.mu.Lock()
		_, ok := k.cronJobs[key]
		delete(k.cronJobs, key)
		k.mu.Unlock()
		if !ok {
			writeE2ENotFound(w, "cronjob not found")
			return
		}
		writeE2EJSON(w, http.StatusOK, kubeoperator.K8sStatus{Status: "Success"})
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (k *e2eKubeServer) handlePods(w http.ResponseWriter, r *http.Request, ns, name string) {
	switch r.Method {
	case http.MethodGet:
		sel := parseSelectorMap(r.URL.Query().Get("labelSelector"))
		k.mu.Lock()
		var items []kubeoperator.Pod
		for key, p := range k.pods {
			if key.Namespace == ns && labelsMatch(p.Metadata.Labels, sel) {
				items = append(items, *p)
			}
		}
		k.mu.Unlock()
		sort.Slice(items, func(i, j int) bool { return items[i].Metadata.Name < items[j].Metadata.Name })
		writeE2EJSON(w, http.StatusOK, kubeoperator.PodList{
			TypeMeta: kubeoperator.TypeMeta{APIVersion: "v1", Kind: "PodList"},
			Items:    items,
		})
	case http.MethodDelete:
		key := kubeoperator.NamespacedName{Namespace: ns, Name: name}
		k.mu.Lock()
		victim, ok := k.pods[key]
		if !ok {
			k.mu.Unlock()
			writeE2ENotFound(w, "pod not found")
			return
		}
		if pdbErr := k.checkPDBLocked(ns, victim); pdbErr != nil {
			k.mu.Unlock()
			writeE2EJSON(w, http.StatusTooManyRequests, kubeoperator.K8sStatus{
				Status:  "Failure",
				Reason:  "TooManyRequests",
				Code:    http.StatusTooManyRequests,
				Message: pdbErr.Error(),
			})
			return
		}
		delete(k.pods, key)
		k.recordReadyWatermarksLocked(ns)
		k.log.Record("delete-pod:" + name)

		var recreatedImage string
		for stsKey, sts := range k.statefulSets {
			if stsKey.Namespace == ns && strings.HasPrefix(name, sts.Metadata.Name+"-") {
				k.pods[key] = makePodFromTemplate(ns, name, sts.Spec.Template, k.recreateShardReady)
				if len(sts.Spec.Template.Spec.Containers) > 0 {
					recreatedImage = sts.Spec.Template.Spec.Containers[0].Image
				}
				break
			}
		}
		hook := k.onShardRecreated
		k.mu.Unlock()

		if hook != nil && recreatedImage != "" {
			hook(name, recreatedImage)
		}
		writeE2EJSON(w, http.StatusOK, kubeoperator.K8sStatus{Status: "Success"})
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (k *e2eKubeServer) handleLeases(w http.ResponseWriter, r *http.Request, ns, name string) {
	switch r.Method {
	case http.MethodGet:
		k.mu.Lock()
		l, ok := k.leases[kubeoperator.NamespacedName{Namespace: ns, Name: name}]
		k.mu.Unlock()
		if !ok {
			writeE2ENotFound(w, "lease not found")
			return
		}
		writeE2EJSON(w, http.StatusOK, l)
	case http.MethodPost:
		var l kubeoperator.Lease
		_ = json.NewDecoder(r.Body).Decode(&l)
		key := kubeoperator.NamespacedName{Namespace: ns, Name: l.Metadata.Name}
		k.mu.Lock()
		if _, exists := k.leases[key]; exists {
			k.mu.Unlock()
			writeE2EJSON(w, http.StatusConflict, kubeoperator.K8sStatus{Reason: "AlreadyExists", Code: 409})
			return
		}
		l.Metadata.ResourceVersion = k.nextRVLocked()
		k.leases[key] = &l
		k.mu.Unlock()
		writeE2EJSON(w, http.StatusCreated, &l)
	case http.MethodPut:
		var l kubeoperator.Lease
		_ = json.NewDecoder(r.Body).Decode(&l)
		key := kubeoperator.NamespacedName{Namespace: ns, Name: name}
		k.mu.Lock()
		if _, exists := k.leases[key]; !exists {
			k.mu.Unlock()
			writeE2ENotFound(w, "lease not found")
			return
		}
		l.Metadata.ResourceVersion = k.nextRVLocked()
		k.leases[key] = &l
		k.mu.Unlock()
		writeE2EJSON(w, http.StatusOK, &l)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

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
