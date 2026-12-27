package gatewayruntime

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/buildgate"
	"github.com/thesyncim/vibedb/internal/clusterversion"
)

// The store contract uses one replicated key. Reject any other key so a
// change in the default cannot silently create an independent state record.
type upgradeCASBackend struct {
	mu      sync.Mutex
	value   []byte
	present bool
}

func (b *upgradeCASBackend) Get(_ context.Context, key string) ([]byte, bool, error) {
	if key != "cluster-upgrade/state" {
		return nil, false, fmt.Errorf("unexpected upgrade key %q", key)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return bytes.Clone(b.value), b.present, nil
}

func (b *upgradeCASBackend) CompareAndSwap(_ context.Context, key string, expected []byte, expectedPresent bool, next []byte) (bool, []byte, bool, error) {
	if key != "cluster-upgrade/state" {
		return false, nil, false, fmt.Errorf("unexpected upgrade key %q", key)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.present != expectedPresent || (b.present && !bytes.Equal(b.value, expected)) {
		return false, bytes.Clone(b.value), b.present, nil
	}
	b.value = append(b.value[:0], next...)
	b.present = true
	return true, bytes.Clone(b.value), true, nil
}

func TestUpgradeStateStoresCASPersistenceAndCorruption(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	initState, err := clusterversion.InitialUpgradeState(clusterversion.V1_0, now)
	if err != nil {
		t.Fatal(err)
	}
	peersV10 := []clusterversion.NodeVersionReport{
		{NodeID: "n1", MinVersion: clusterversion.V1_0, MaxVersion: clusterversion.V1_0, BinaryVersion: clusterversion.V1_0, State: clusterversion.NodeStateReady},
		{NodeID: "n2", MinVersion: clusterversion.V1_0, MaxVersion: clusterversion.V1_0, BinaryVersion: clusterversion.V1_0, State: clusterversion.NodeStateReady},
		{NodeID: "n3", MinVersion: clusterversion.V1_0, MaxVersion: clusterversion.V1_0, BinaryVersion: clusterversion.V1_0, State: clusterversion.NodeStateReady},
	}
	prepState, err := initState.Prepare(clusterversion.V1_1, "test", peersV10, now.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}

	runStoreContract := func(t *testing.T, store UpgradeStateStore) {
		t.Helper()
		if _, found, err := store.Read(ctx); err != nil || found {
			t.Fatalf("empty Read = (%v, %v), want (false, nil)", found, err)
		}
		if swapped, obs, err := store.CompareAndSwap(ctx, 1, prepState); err != nil || swapped || obs.Generation != 0 {
			t.Fatalf("update before creation = (%v, %+v, %v)", swapped, obs, err)
		}
		if swapped, obs, err := store.CompareAndSwap(ctx, 0, prepState); !errors.Is(err, clusterversion.ErrInvalidVersion) || swapped || obs.Generation != 0 {
			t.Fatalf("create at generation 2 = (%v, %+v, %v)", swapped, obs, err)
		}
		swapped, obs, err := store.CompareAndSwap(ctx, 0, initState)
		if err != nil || !swapped || obs.Generation != 1 {
			t.Fatalf("initial CAS = (%v, %+v, %v)", swapped, obs, err)
		}
		// Duplicate create-if-absent must fail cleanly without error.
		swapped, obs, err = store.CompareAndSwap(ctx, 0, initState)
		if err != nil || swapped || obs.Generation != 1 {
			t.Fatalf("duplicate create CAS = (%v, %+v, %v)", swapped, obs, err)
		}
		skipped := prepState.Clone()
		skipped.Generation++
		swapped, obs, err = store.CompareAndSwap(ctx, 1, skipped)
		if !errors.Is(err, clusterversion.ErrUpgradeConflict) || swapped || obs.Generation != 1 {
			t.Fatalf("skipped generation CAS = (%v, %+v, %v)", swapped, obs, err)
		}
		// Valid generation 1 -> 2 CAS succeeds.
		swapped, obs, err = store.CompareAndSwap(ctx, 1, prepState)
		if err != nil || !swapped || obs.Generation != 2 || obs.Phase != clusterversion.PhasePreparing {
			t.Fatalf("gen 1->2 CAS = (%v, %+v, %v)", swapped, obs, err)
		}
		// The observed state belongs to the caller, including peer reports.
		obs.NodeVersions[0].NodeID = "mutated"
		// Stale expectedGeneration=1 must conflict cleanly.
		staleNext := prepState.Clone()
		staleNext.Generation = 2
		swapped, obs, err = store.CompareAndSwap(ctx, 1, staleNext)
		if err != nil || swapped || obs.Generation != 2 || obs.NodeVersions[0].NodeID != "n1" {
			t.Fatalf("stale CAS = (%v, %+v, %v)", swapped, obs, err)
		}
		// Store-level active version downgrade refusal.
		peersV11 := []clusterversion.NodeVersionReport{
			{NodeID: "n1", MinVersion: clusterversion.V1_0, MaxVersion: clusterversion.V1_1, BinaryVersion: clusterversion.V1_1, State: clusterversion.NodeStateReady},
			{NodeID: "n2", MinVersion: clusterversion.V1_0, MaxVersion: clusterversion.V1_1, BinaryVersion: clusterversion.V1_1, State: clusterversion.NodeStateReady},
			{NodeID: "n3", MinVersion: clusterversion.V1_0, MaxVersion: clusterversion.V1_1, BinaryVersion: clusterversion.V1_1, State: clusterversion.NodeStateReady},
		}
		finalState, err := prepState.Finalize(peersV11, now.Add(2*time.Second))
		if err != nil {
			t.Fatal(err)
		}
		swapped, obs, err = store.CompareAndSwap(ctx, 2, finalState)
		if err != nil || !swapped || obs.ActiveVersion != clusterversion.V1_1 {
			t.Fatalf("finalize CAS = (%v, %+v, %v)", swapped, obs, err)
		}
		badDowngrade := finalState.Clone()
		badDowngrade.Generation = 4
		badDowngrade.ActiveVersion = clusterversion.V1_0
		badDowngrade.MinCompatibleVersion = clusterversion.V1_0
		if _, _, err := store.CompareAndSwap(ctx, 3, badDowngrade); !errors.Is(err, clusterversion.ErrVersionDowngrade) {
			t.Fatalf("downgrade CAS err = %v, want ErrVersionDowngrade", err)
		}
	}

	t.Run("memory", func(t *testing.T) {
		runStoreContract(t, NewMemoryUpgradeStateStore())
	})

	t.Run("file_persistence_and_corruption", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "upgrade.state")
		store, err := NewFileUpgradeStateStore(path)
		if err != nil {
			t.Fatal(err)
		}
		runStoreContract(t, store)

		// Reopen from disk to prove state survives restarts.
		reopened, err := NewFileUpgradeStateStore(path)
		if err != nil {
			t.Fatal(err)
		}
		got, found, err := reopened.Read(ctx)
		if err != nil || !found || got.Generation != 3 || got.ActiveVersion != clusterversion.V1_1 {
			t.Fatalf("reopened Read = (%+v, %v, %v)", got, found, err)
		}

		// Flip a byte to verify checksum detects corruption and fails closed.
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		raw[0] ^= 0xff
		if err := os.WriteFile(path, raw, 0o600); err != nil {
			t.Fatal(err)
		}
		if _, _, err := reopened.Read(ctx); !errors.Is(err, ErrCorruptUpgradeState) {
			t.Fatalf("corrupted Read err = %v, want ErrCorruptUpgradeState", err)
		}
	})

	t.Run("replicated_cas_backend", func(t *testing.T) {
		store, err := NewReplicatedUpgradeStateStore(&upgradeCASBackend{}, "")
		if err != nil {
			t.Fatal(err)
		}
		runStoreContract(t, store)
	})
}

func TestUpgradeHTTPAdminEndpointsAndMetrics(t *testing.T) {
	ctx := t.Context()
	store := NewMemoryUpgradeStateStore()
	coord, err := NewUpgradeCoordinator(ctx, UpgradeCoordinatorConfig{
		NodeID:        "node-1",
		BuildID:       "build-1.0",
		LocalVersion:  clusterversion.NodeVersion{MinSupported: clusterversion.V1_0, MaxSupported: clusterversion.V1_0, BinaryVersion: clusterversion.V1_0},
		InitialActive: clusterversion.V1_0,
		Store:         store,
	})
	if err != nil {
		t.Fatalf("NewUpgradeCoordinator: %v", err)
	}
	handler := NewObservabilityHandler(ObservabilitySource{
		UpgradeCoordinator: coord,
	})

	// Method enforcement on /admin/v1/upgrade/*
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, UpgradeStatusPath, nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST /status = %d, want 405", rec.Code)
	}
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, UpgradePlanPath, nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("GET /plan = %d, want 405", rec.Code)
	}
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, UpgradePreparePath, strings.NewReader("{bad-json")))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("malformed JSON /prepare = %d, want 400", rec.Code)
	}

	// Prometheus /metrics exports vibedb_cluster_active_version_info & vibedb_cluster_upgrade_nodes_total.
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics = %d", rec.Code)
	}
	metricsBody := rec.Body.String()
	for _, want := range []string{
		`vibedb_cluster_binary_version_info{current="1.1",min_supported="1.0",max_supported="1.1"} 1`,
		`vibedb_cluster_active_version_info{active_version="1.0",target_version="",phase="idle"} 1`,
		`vibedb_cluster_upgrade_nodes_total{state="ready"} 1`,
		`vibedb_cluster_upgrade_nodes_total{state="draining"} 0`,
		`vibedb_cluster_upgrade_nodes_total{state="upgraded"} 0`,
	} {
		if !strings.Contains(metricsBody, want) {
			t.Fatalf("/metrics missing %q\nbody:\n%s", want, metricsBody)
		}
	}
}

func TestUpgradeCoordinatorAbortFlow(t *testing.T) {
	ctx := t.Context()
	store := NewMemoryUpgradeStateStore()
	v10 := clusterversion.NodeVersion{MinSupported: clusterversion.V1_0, MaxSupported: clusterversion.V1_0, BinaryVersion: clusterversion.V1_0}

	var servers []*httptest.Server
	var endpoints []string
	var coords []*UpgradeCoordinator
	for i := 1; i <= 3; i++ {
		id := fmt.Sprintf("node-%d", i)
		c, err := NewUpgradeCoordinator(ctx, UpgradeCoordinatorConfig{
			NodeID:        id,
			LocalVersion:  v10,
			InitialActive: clusterversion.V1_0,
			Store:         store,
		})
		if err != nil {
			t.Fatalf("node %s init: %v", id, err)
		}
		srv := httptest.NewServer(NewObservabilityHandler(ObservabilitySource{UpgradeCoordinator: c}))
		t.Cleanup(srv.Close)
		coords = append(coords, c)
		servers = append(servers, srv)
		endpoints = append(endpoints, srv.URL)
	}
	_ = servers

	client := NewUpgradeAdminClient(nil, 5*time.Second)
	st, err := client.Prepare(ctx, endpoints[0], UpgradePrepareRequest{
		TargetVersion: "1.1",
		StartedBy:     "ops-abort-test",
		Endpoints:     endpoints,
	})
	if err != nil || st.Phase != clusterversion.PhasePreparing {
		t.Fatalf("Prepare = (%+v, %v)", st, err)
	}
	// Dropping the last endpoint must not narrow the persisted roster.
	if _, err := client.Advance(ctx, endpoints[0], UpgradeAdvanceRequest{Endpoints: endpoints[:2]}); err == nil {
		t.Fatal("advanced without probing the third node")
	}
	if current, found, err := store.Read(ctx); err != nil || !found || current.Generation != st.Generation || len(current.NodeVersions) != 3 {
		t.Fatalf("unexpected state after incomplete probe: %+v, %v", current, err)
	}
	st, err = client.Advance(ctx, endpoints[0], UpgradeAdvanceRequest{Endpoints: endpoints})
	if err != nil || st.Phase != clusterversion.PhaseRolling {
		t.Fatalf("Advance(rolling) = (%+v, %v)", st, err)
	}

	// Abort returns cleanly to idle; active remains 1.0 and N+1 features remain disabled.
	st, err = client.Abort(ctx, endpoints[0], UpgradeAbortRequest{Reason: "canary regression"})
	if err != nil || st.Phase != clusterversion.PhaseIdle || st.ActiveVersion != clusterversion.V1_0 || st.TargetVersion != nil {
		t.Fatalf("Abort = (%+v, %v)", st, err)
	}
	if coords[0].FeatureGate().Enabled(clusterversion.FeatureMultiColumnUnique) {
		t.Fatal("N+1 feature enabled after aborted upgrade")
	}

	// A fresh prepare succeeds from idle after abort.
	st, err = client.Prepare(ctx, endpoints[0], UpgradePrepareRequest{
		TargetVersion: "1.1",
		StartedBy:     "ops-retry",
		Endpoints:     endpoints,
	})
	if err != nil || st.Phase != clusterversion.PhasePreparing {
		t.Fatalf("re-Prepare after abort = (%+v, %v)", st, err)
	}
}

// simulatedRF3Cluster models an RF3 Raft group with live concurrent traffic,
// explicit leader transfer, and per-node restarts to a new binary version while
// preserving quorum >= 2 at every drain step.
type simulatedRF3Cluster struct {
	mu       sync.RWMutex
	leader   string
	online   map[string]bool
	kv       map[string]int64
	quorumOK atomic.Uint64
	quorumNo atomic.Uint64
}

func newSimulatedRF3Cluster(leader string, nodes ...string) *simulatedRF3Cluster {
	online := make(map[string]bool, len(nodes))
	for _, n := range nodes {
		online[n] = true
	}
	return &simulatedRF3Cluster{
		leader: leader,
		online: online,
		kv:     map[string]int64{},
	}
}

func (c *simulatedRF3Cluster) Topology() []clusterversion.RaftGroupTopology {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return []clusterversion.RaftGroupTopology{
		{
			GroupID:    "g-data-0",
			LeaderNode: c.leader,
			Replicas:   []string{"node-1", "node-2", "node-3"},
		},
	}
}

func (c *simulatedRF3Cluster) TransferLeader(from, to string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.leader != from {
		return fmt.Errorf("node %s is not leader (current=%s)", from, c.leader)
	}
	if !c.online[to] {
		return fmt.Errorf("transfer target %s is offline", to)
	}
	c.leader = to
	return nil
}

func (c *simulatedRF3Cluster) SetOnline(node string, up bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !up && c.leader == node {
		return fmt.Errorf("cannot drain leader %s without leader transfer", node)
	}
	c.online[node] = up
	return nil
}

func (c *simulatedRF3Cluster) WriteAndRead(key string, val int64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	onlineCount := 0
	for _, up := range c.online {
		if up {
			onlineCount++
		}
	}
	if !c.online[c.leader] || onlineCount < 2 {
		c.quorumNo.Add(1)
		return fmt.Errorf("quorum lost: leader=%s leader_online=%v online=%d", c.leader, c.online[c.leader], onlineCount)
	}
	c.kv[key] = val
	if got := c.kv[key]; got != val {
		c.quorumNo.Add(1)
		return fmt.Errorf("read mismatch: got %d want %d", got, val)
	}
	c.quorumOK.Add(1)
	return nil
}

// TestRollingUpgradeRF3MixedVersionEndToEnd exercises a complete RF3
// mixed-version rolling upgrade from v1.0 to v1.1 across 3 live HTTP nodes
// backed by a durable FileUpgradeStateStore:
//  1. All 3 nodes start at v1.0 ([1.0, 1.0]), ActiveVersion=1.0, N+1 features gated off.
//  2. Plan verifies non-leaders first, explicit leader transfer before leader drain, quorum >= 2.
//  3. Prepare locks target 1.1 in durable CAS; survives coordinator restart.
//  4. Nodes upgrade one-by-one to v1.1 ([1.0, 1.1]) while live read/write traffic runs continuously
//     with zero quorum failures; preface compatibility bridges mixed 1.0 <-> 1.1.
//  5. While mixed (1.0 + 1.1), Finalize is rejected and N+1 features stay gated on ALL nodes.
//  6. Once all 3 nodes run v1.1, Finalize atomically advances ActiveVersion -> 1.1 and enables
//     N+1 features on all 3 nodes.
//  7. Post-finalize, Abort is rejected and stale v1.0 nodes are fenced on rejoin and startup.
func TestRollingUpgradeRF3MixedVersionEndToEnd(t *testing.T) {
	ctx := t.Context()
	statePath := filepath.Join(t.TempDir(), "cluster-upgrade.state")
	store, err := NewFileUpgradeStateStore(statePath)
	if err != nil {
		t.Fatalf("NewFileUpgradeStateStore: %v", err)
	}

	v10Ver := clusterversion.NodeVersion{MinSupported: clusterversion.V1_0, MaxSupported: clusterversion.V1_0, BinaryVersion: clusterversion.V1_0}
	v11Ver := clusterversion.NodeVersion{MinSupported: clusterversion.V1_0, MaxSupported: clusterversion.V1_1, BinaryVersion: clusterversion.V1_1}

	v11Profile := buildgate.CurrentProfile()
	v10Profile := v11Profile
	v10Profile.WireGrammar[0] ^= 0x10
	v10Profile.DiskGrammar[0] ^= 0x20

	raftSim := newSimulatedRF3Cluster("node-1", "node-1", "node-2", "node-3")

	type simNode struct {
		id      string
		mu      sync.RWMutex
		coord   *UpgradeCoordinator
		handler http.Handler
		server  *httptest.Server
		profile buildgate.Profile
		version clusterversion.NodeVersion
	}

	nodes := make(map[string]*simNode, 3)
	nodeIDs := []string{"node-1", "node-2", "node-3"}
	endpoints := make([]string, 0, 3)

	bootNode := func(sn *simNode, ver clusterversion.NodeVersion, prof buildgate.Profile, buildID string) error {
		c, err := NewUpgradeCoordinator(ctx, UpgradeCoordinatorConfig{
			NodeID:           sn.id,
			Endpoint:         sn.server.URL,
			BuildID:          buildID,
			LocalVersion:     ver,
			LocalProfile:     prof,
			InitialActive:    clusterversion.V1_0,
			Store:            store,
			TopologyProvider: func(context.Context) ([]clusterversion.RaftGroupTopology, error) { return raftSim.Topology(), nil },
		})
		if err != nil {
			return err
		}
		h := NewObservabilityHandler(ObservabilitySource{UpgradeCoordinator: c})
		sn.mu.Lock()
		sn.coord = c
		sn.handler = h
		sn.profile = prof
		sn.version = ver
		sn.mu.Unlock()
		return nil
	}

	for _, id := range nodeIDs {
		sn := &simNode{id: id}
		sn.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			sn.mu.RLock()
			h := sn.handler
			sn.mu.RUnlock()
			if h == nil {
				http.Error(w, "node restarting", http.StatusServiceUnavailable)
				return
			}
			h.ServeHTTP(w, r)
		}))
		t.Cleanup(sn.server.Close)
		if err := bootNode(sn, v10Ver, v10Profile, "vibedb-1.0"); err != nil {
			t.Fatalf("boot %s at v1.0: %v", id, err)
		}
		nodes[id] = sn
		endpoints = append(endpoints, sn.server.URL)
	}

	// Start continuous live RF3 read/write traffic during the entire rolling upgrade.
	trafficDone := make(chan struct{})
	stopTraffic := make(chan struct{})
	go func() {
		defer close(trafficDone)
		var seq int64
		for {
			select {
			case <-stopTraffic:
				return
			default:
				seq++
				_ = raftSim.WriteAndRead("k", seq)
				time.Sleep(time.Millisecond)
			}
		}
	}()
	defer func() {
		close(stopTraffic)
		<-trafficDone
	}()

	// Verify initial state: all 3 nodes at 1.0, N+1 features gated off.
	for _, id := range nodeIDs {
		g := nodes[id].coord.FeatureGate()
		if g.ActiveVersion() != clusterversion.V1_0 || !g.Enabled(clusterversion.FeatureBaseRF3) {
			t.Fatalf("node %s unexpected initial gate: active=%s", id, g.ActiveVersion())
		}
		if g.Enabled(clusterversion.FeatureMultiColumnUnique) || g.Enabled(clusterversion.FeatureBatchedCopy) || g.Enabled(clusterversion.FeatureRollingUpgradeV1) {
			t.Fatalf("node %s enabled N+1 feature prematurely at v1.0", id)
		}
	}

	client := NewUpgradeAdminClient(nil, 5*time.Second)
	coordURL := nodes["node-1"].server.URL

	// Step 1: Plan rolling upgrade to 1.1.
	planResp, err := client.Plan(ctx, coordURL, UpgradePlanRequest{
		TargetVersion: "1.1",
		Endpoints:     endpoints,
	})
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if !planResp.Plan.Safe || len(planResp.Plan.NodeOrder) != 3 {
		t.Fatalf("unexpected plan: %+v", planResp.Plan)
	}
	if planResp.Plan.NodeOrder[2] != "node-1" {
		t.Fatalf("leader node-1 must be upgraded last; got order %v", planResp.Plan.NodeOrder)
	}

	// Step 2: Prepare locks target 1.1 in durable CAS.
	prepState, err := client.Prepare(ctx, coordURL, UpgradePrepareRequest{
		TargetVersion: "1.1",
		StartedBy:     "rf3-e2e-operator",
		Endpoints:     endpoints,
	})
	if err != nil || prepState.Phase != clusterversion.PhasePreparing || prepState.TargetVersion == nil || *prepState.TargetVersion != clusterversion.V1_1 {
		t.Fatalf("Prepare = (%+v, %v)", prepState, err)
	}

	// Simulate coordinator restart right after Prepare: state MUST survive on disk!
	reopenedStore, err := NewFileUpgradeStateStore(statePath)
	if err != nil {
		t.Fatalf("reopen FileUpgradeStateStore: %v", err)
	}
	store = reopenedStore
	if err := bootNode(nodes["node-1"], v10Ver, v10Profile, "vibedb-1.0"); err != nil {
		t.Fatalf("reboot coordinator after prepare: %v", err)
	}
	statusAfterReboot, err := client.Status(ctx, coordURL)
	if err != nil || statusAfterReboot.State.Phase != clusterversion.PhasePreparing || statusAfterReboot.State.TargetVersion == nil || *statusAfterReboot.State.TargetVersion != clusterversion.V1_1 {
		t.Fatalf("state lost across coordinator restart: (%+v, %v)", statusAfterReboot, err)
	}

	// Step 3: Enter rolling phase.
	rollState, err := client.Advance(ctx, coordURL, UpgradeAdvanceRequest{Endpoints: endpoints})
	if err != nil || rollState.Phase != clusterversion.PhaseRolling {
		t.Fatalf("Advance(rolling) = (%+v, %v)", rollState, err)
	}

	// Step 4: Execute node-by-node rolling upgrade in planned order.
	for idx, targetNodeID := range planResp.Plan.NodeOrder {
		// Transfer leadership off targetNodeID if it currently leads g-data-0.
		topo := raftSim.Topology()[0]
		if topo.LeaderNode == targetNodeID {
			// Transfer to the first already-upgraded node.
			transferTo := planResp.Plan.NodeOrder[0]
			if err := raftSim.TransferLeader(targetNodeID, transferTo); err != nil {
				t.Fatalf("TransferLeader %s->%s: %v", targetNodeID, transferTo, err)
			}
		}

		// Mark draining, stop node, replace binary with v1.1, restart!
		nodes[targetNodeID].coord.SetLocalState(clusterversion.NodeStateDraining)
		if err := raftSim.SetOnline(targetNodeID, false); err != nil {
			t.Fatalf("drain %s: %v", targetNodeID, err)
		}
		if err := bootNode(nodes[targetNodeID], v11Ver, v11Profile, "vibedb-1.1"); err != nil {
			t.Fatalf("upgrade %s to v1.1: %v", targetNodeID, err)
		}
		if err := raftSim.SetOnline(targetNodeID, true); err != nil {
			t.Fatalf("rejoin %s: %v", targetNodeID, err)
		}

		// Refresh rolling state on coordinator.
		curState, err := client.Advance(ctx, coordURL, UpgradeAdvanceRequest{Endpoints: endpoints})
		if err != nil {
			t.Fatalf("Advance after upgrading %s: %v", targetNodeID, err)
		}

		if idx < len(planResp.Plan.NodeOrder)-1 {
			// Mixed-version state (some 1.1, some 1.0):
			// 1) Mixed-minor preface handshake between upgraded 1.1 and remaining 1.0 node MUST succeed with bridge.
			remainingV10ID := planResp.Plan.NodeOrder[len(planResp.Plan.NodeOrder)-1]
			prefaceRes, perr := clusterversion.NegotiatePreface(
				clusterversion.PeerPrefaceEndpoint{
					NodeID:  targetNodeID,
					Profile: nodes[targetNodeID].profile,
					Version: nodes[targetNodeID].version,
				},
				clusterversion.PeerPrefaceEndpoint{
					NodeID:  remainingV10ID,
					Profile: nodes[remainingV10ID].profile,
					Version: nodes[remainingV10ID].version,
				},
				clusterversion.V1_0,
				true,
			)
			if perr != nil || !prefaceRes.Compatible || !prefaceRes.MixedMinorBridged {
				t.Fatalf("mixed-minor preface between %s(1.1) and %s(1.0) failed: (%+v, %v)", targetNodeID, remainingV10ID, prefaceRes, perr)
			}

			// 2) Finalize MUST be rejected while any node is still on 1.0!
			if _, ferr := client.Finalize(ctx, coordURL, UpgradeFinalizeRequest{Endpoints: endpoints}); ferr == nil {
				t.Fatalf("Finalize succeeded prematurely with mixed cluster after upgrading %s", targetNodeID)
			}

			// 3) N+1 features MUST stay gated OFF on ALL nodes (including newly upgraded v1.1 nodes!).
			for _, id := range nodeIDs {
				if _, serr := nodes[id].coord.Sync(ctx); serr != nil {
					t.Fatalf("Sync %s: %v", id, serr)
				}
				g := nodes[id].coord.FeatureGate()
				if g.ActiveVersion() != clusterversion.V1_0 {
					t.Fatalf("node %s active version advanced prematurely to %s", id, g.ActiveVersion())
				}
				if g.Enabled(clusterversion.FeatureMultiColumnUnique) || g.Enabled(clusterversion.FeatureBatchedCopy) {
					t.Fatalf("node %s enabled N+1 features while cluster is mixed", id)
				}
			}

			// 4) Metrics must report active_version=1.0, target_version=1.1, phase=rolling.
			resp, merr := http.Get(coordURL + "/metrics")
			if merr != nil {
				t.Fatalf("scrape /metrics: %v", merr)
			}
			var buf bytes.Buffer
			_, _ = buf.ReadFrom(resp.Body)
			resp.Body.Close()
			if !strings.Contains(buf.String(), `vibedb_cluster_active_version_info{active_version="1.0",target_version="1.1",phase="rolling"} 1`) {
				t.Fatalf("rolling /metrics missing expected active_version gauge:\n%s", buf.String())
			}
			if curState.Phase != clusterversion.PhaseRolling {
				t.Fatalf("phase during mixed cluster = %q, want rolling", curState.Phase)
			}
		} else {
			// All 3 nodes are now v1.1 -> Advance auto-transitions rolling -> verifying!
			if curState.Phase != clusterversion.PhaseVerifying {
				t.Fatalf("phase after all nodes upgraded = %q, want verifying", curState.Phase)
			}
		}
	}

	// Step 5: Finalize atomically advances ActiveVersion 1.0 -> 1.1!
	finalState, err := client.Finalize(ctx, coordURL, UpgradeFinalizeRequest{Endpoints: endpoints})
	if err != nil {
		t.Fatalf("Finalize after all nodes upgraded: %v", err)
	}
	if finalState.Phase != clusterversion.PhaseFinalized || finalState.ActiveVersion != clusterversion.V1_1 || finalState.MinCompatibleVersion != clusterversion.V1_1 || finalState.TargetVersion != nil {
		t.Fatalf("unexpected finalized state: %+v", finalState)
	}

	// Step 6: All 3 nodes observe ActiveVersion=1.1 and activate N+1 features atomically!
	for _, id := range nodeIDs {
		stResp, serr := client.Status(ctx, nodes[id].server.URL)
		if serr != nil {
			t.Fatalf("Status %s after finalize: %v", id, serr)
		}
		if stResp.State.ActiveVersion != clusterversion.V1_1 {
			t.Fatalf("node %s ActiveVersion = %s, want 1.1", id, stResp.State.ActiveVersion)
		}
		g := nodes[id].coord.FeatureGate()
		for _, feat := range []clusterversion.Feature{
			clusterversion.FeatureMultiColumnUnique,
			clusterversion.FeatureBatchedCopy,
			clusterversion.FeatureRollingUpgradeV1,
			clusterversion.FeatureGlobalIndexSplitPrune,
		} {
			if !g.Enabled(feat) {
				t.Fatalf("node %s feature %s did not activate after finalize", id, clusterversion.FeatureName(feat))
			}
		}
	}

	// Verify /metrics reports active_version=1.1, target_version="", phase=finalized.
	resp, err := http.Get(coordURL + "/metrics")
	if err != nil {
		t.Fatalf("scrape finalized /metrics: %v", err)
	}
	var mBuf bytes.Buffer
	_, _ = mBuf.ReadFrom(resp.Body)
	resp.Body.Close()
	for _, want := range []string{
		`vibedb_cluster_active_version_info{active_version="1.1",target_version="",phase="finalized"} 1`,
		`vibedb_cluster_upgrade_nodes_total{state="upgraded"} 3`,
	} {
		if !strings.Contains(mBuf.String(), want) {
			t.Fatalf("finalized /metrics missing %q\nfull:\n%s", want, mBuf.String())
		}
	}

	// Step 7: Post-finalize invariants:
	// 7a) Abort after finalize is rejected.
	if _, err := client.Abort(ctx, coordURL, UpgradeAbortRequest{Reason: "too late"}); err == nil {
		t.Fatal("Abort succeeded after Finalize")
	}
	// 7b) Stale v1.0 node rejected on rejoin via AdmitPeer!
	staleV10Report := clusterversion.NodeVersionReport{
		NodeID:        "node-stale-v10",
		MinVersion:    clusterversion.V1_0,
		MaxVersion:    clusterversion.V1_0,
		BinaryVersion: clusterversion.V1_0,
		State:         clusterversion.NodeStateReady,
	}
	if err := nodes["node-1"].coord.AdmitPeer(ctx, staleV10Report); !errors.Is(err, clusterversion.ErrVersionDowngrade) || !errors.Is(err, clusterversion.ErrPeerOutOfWindow) {
		t.Fatalf("AdmitPeer(stale v1.0) = %v, want ErrVersionDowngrade+ErrPeerOutOfWindow", err)
	}
	// 7c) Stale v1.0 binary attempting to boot coordinator against finalized store is FENCED!
	if _, err := NewUpgradeCoordinator(ctx, UpgradeCoordinatorConfig{
		NodeID:       "node-stale-v10",
		LocalVersion: v10Ver,
		LocalProfile: v10Profile,
		Store:        store,
	}); !errors.Is(err, clusterversion.ErrVersionDowngrade) || !errors.Is(err, clusterversion.ErrPeerOutOfWindow) {
		t.Fatalf("stale v1.0 coordinator boot = %v, want ErrVersionDowngrade+ErrPeerOutOfWindow", err)
	}
	// 7d) Stale v1.0 preface rejected against active=1.1 even with allowMixedMinor=true!
	if _, err := clusterversion.NegotiatePreface(
		clusterversion.PeerPrefaceEndpoint{NodeID: "node-1", Profile: v11Profile, Version: v11Ver},
		clusterversion.PeerPrefaceEndpoint{NodeID: "node-stale-v10", Profile: v10Profile, Version: v10Ver},
		clusterversion.V1_1,
		true,
	); !errors.Is(err, clusterversion.ErrVersionDowngrade) {
		t.Fatalf("stale v1.0 preface after finalize = %v, want ErrVersionDowngrade", err)
	}

	// Step 8: Verify live RF3 traffic suffered ZERO quorum failures throughout the entire upgrade!
	if raftSim.quorumNo.Load() != 0 {
		t.Fatalf("observed %d quorum failures during rolling upgrade", raftSim.quorumNo.Load())
	}
	if raftSim.quorumOK.Load() == 0 {
		t.Fatal("expected live RF3 traffic to execute during rolling upgrade")
	}
}

func TestUpgradeRequiresTopologyWhenConfigured(t *testing.T) {
	ctx := t.Context()
	unavailable := errors.New("topology unavailable")
	c, err := NewUpgradeCoordinator(ctx, UpgradeCoordinatorConfig{
		NodeID: "a", InitialActive: clusterversion.V1_0, Store: NewMemoryUpgradeStateStore(),
		TopologyProvider: func(context.Context) ([]clusterversion.RaftGroupTopology, error) { return nil, unavailable },
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Plan(ctx, UpgradePlanRequest{TargetVersion: "1.1"}); !errors.Is(err, unavailable) {
		t.Fatalf("plan: %v", err)
	}
	if _, err := c.Prepare(ctx, UpgradePrepareRequest{TargetVersion: "1.1"}); !errors.Is(err, unavailable) {
		t.Fatalf("prepare: %v", err)
	}
	s, err := c.Sync(ctx)
	if err != nil || s.Generation != 1 || s.Phase != clusterversion.PhaseIdle {
		t.Fatalf("state=%+v err=%v", s, err)
	}
}
