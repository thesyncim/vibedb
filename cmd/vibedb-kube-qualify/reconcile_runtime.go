package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/internal/buildgate"
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/clusterversion"
	"github.com/thesyncim/vibedb/internal/gatewayruntime"
	"github.com/thesyncim/vibedb/internal/kubeoperator"
)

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
	name    string
	mu      sync.RWMutex
	coord   *gatewayruntime.UpgradeCoordinator
	handler http.Handler
	server  *httptest.Server
}

func (p *qualifyPodNode) coordinator() *gatewayruntime.UpgradeCoordinator {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.coord
}

type qualifyMember kubeoperator.ShardMemberHealth

func (m qualifyMember) podName() string   { return m.PodName }
func (p *qualifyPodNode) podName() string { return p.name }

// qualifyIndex keeps pods and shard health records in dense slices. On
// removal, the last entry takes the vacated slot and its name is reindexed.
type qualifyIndex[T interface{ podName() string }] struct {
	byName  bytemap.Table[uint32]
	entries []T
}

func (idx *qualifyIndex[T]) get(name string) (T, bool) {
	slot, ok := idx.byName.GetString(name)
	if !ok {
		var zero T
		return zero, false
	}
	return idx.entries[slot], true
}

func (idx *qualifyIndex[T]) put(entry T) {
	name := entry.podName()
	if slot, ok := idx.byName.GetString(name); ok {
		idx.entries[slot] = entry
		return
	}
	slot := uint32(len(idx.entries))
	idx.entries = append(idx.entries, entry)
	idx.byName.PutString(name, slot)
}

func (idx *qualifyIndex[T]) delete(name string) (T, bool) {
	var zero T
	slot, ok := idx.byName.DeleteString(name)
	if !ok {
		return zero, false
	}
	removed := idx.entries[slot]
	last := len(idx.entries) - 1
	if int(slot) != last {
		moved := idx.entries[last]
		idx.entries[slot] = moved
		idx.byName.PutString(moved.podName(), slot)
	}
	idx.entries[last] = zero
	idx.entries = idx.entries[:last]
	return removed, true
}

func (idx *qualifyIndex[T]) appendNames(dst []string) []string {
	start := len(dst)
	for i := range idx.entries {
		dst = append(dst, idx.entries[i].podName())
	}
	slices.Sort(dst[start:])
	return dst
}

func (rc *qualifyRuntimeCluster) sortedHealthsLocked() ([]kubeoperator.ShardMemberHealth, int) {
	members := make([]kubeoperator.ShardMemberHealth, len(rc.members.entries))
	healthy := 0
	for i, m := range rc.members.entries {
		members[i] = kubeoperator.ShardMemberHealth(m)
		if m.Healthy {
			healthy++
		}
	}
	slices.SortFunc(members, func(a, b kubeoperator.ShardMemberHealth) int {
		return strings.Compare(a.PodName, b.PodName)
	})
	return members, healthy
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
	pods        qualifyIndex[*qualifyPodNode]
	leaderPod   string
	members     qualifyIndex[qualifyMember]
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
		rc.members.put(qualifyMember{
			PodName:  name,
			NodeID:   name,
			Role:     role,
			Healthy:  true,
			CaughtUp: true,
			Version:  initVer.String(),
		})
		if err := rc.bootPod(ctx, name, rc.initNode, rc.initProf, "vibedb-"+initVer.String()); err != nil {
			rc.close()
			return nil, err
		}
	}
	for i := 0; i < 2; i++ {
		name := fmt.Sprintf("%s-gateways-%d", clusterName, i)
		if err := rc.bootPod(ctx, name, rc.initNode, rc.initProf, "vibedb-"+initVer.String()); err != nil {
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
	pods := append(podBuf[:0], rc.pods.entries...)
	rc.mu.Unlock()
	for _, p := range pods {
		if p.server != nil {
			p.server.Close()
		}
	}
}

func (rc *qualifyRuntimeCluster) bootPod(
	ctx context.Context,
	name string,
	ver clusterversion.NodeVersion,
	prof buildgate.Profile,
	buildID string,
) error {
	rc.mu.Lock()
	p, ok := rc.pods.get(name)
	if !ok {
		p = &qualifyPodNode{name: name}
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
		rc.pods.put(p)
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

func (rc *qualifyRuntimeCluster) upgradePodToImage(ctx context.Context, name, image string) error {
	ver, prof := rc.initNode, rc.initProf
	if tv, ok := clusterversion.TargetVersionFromImage(image); ok && tv.Compare(rc.targetVer) >= 0 {
		ver, prof = rc.targetNode, rc.targetProf
	}
	if err := rc.bootPod(ctx, name, ver, prof, "vibedb-"+ver.BinaryVersion.String()); err != nil {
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
		members, healthy := rc.sortedHealthsLocked()
		leader := rc.leaderPod
		gw, _ := rc.pods.get(rc.clusterName + "-gateways-0")
		rc.mu.Unlock()
		activeVer := rc.initVer.String()
		if gw != nil {
			if coord := gw.coordinator(); coord != nil {
				if st, err := coord.Sync(r.Context()); err == nil && st.ActiveVersion.Valid() {
					activeVer = st.ActiveVersion.String()
				}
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
			m = qualifyMember{PodName: podName, Role: kubeoperator.ShardRoleFollower}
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
		rc.members.put(qualifyMember{
			PodName:  req.PodName,
			NodeID:   req.PodName,
			Role:     kubeoperator.ShardRoleFollower,
			Healthy:  true,
			CaughtUp: true,
			Version:  rc.targetVer.String(),
		})
		rc.mu.Unlock()
		_ = rc.bootPod(r.Context(), req.PodName, rc.targetNode, rc.targetProf, "vibedb-"+rc.targetVer.String())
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
			m := rc.members.entries[0]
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
