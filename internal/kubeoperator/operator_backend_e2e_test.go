package kubeoperator_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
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
