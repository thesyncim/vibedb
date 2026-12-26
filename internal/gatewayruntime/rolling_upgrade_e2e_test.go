package gatewayruntime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/buildgate"
	"github.com/thesyncim/vibedb/internal/clusterversion"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// silentRaftLogger suppresses verbose go.etcd.io/raft/v3 info/debug noise in tests.
type silentRaftLogger struct{}

func (silentRaftLogger) Debug(...interface{})          {}
func (silentRaftLogger) Debugf(string, ...interface{}) {}
func (silentRaftLogger) Error(...interface{})          {}
func (silentRaftLogger) Errorf(string, ...interface{}) {}
func (silentRaftLogger) Info(...interface{})           {}
func (silentRaftLogger) Infof(string, ...interface{})  {}
func (silentRaftLogger) Warning(...interface{})        {}
func (silentRaftLogger) Warningf(string, ...interface{}) {
}
func (silentRaftLogger) Fatal(v ...interface{})                 { panic(fmt.Sprint(v...)) }
func (silentRaftLogger) Fatalf(format string, v ...interface{}) { panic(fmt.Sprintf(format, v...)) }
func (silentRaftLogger) Panic(v ...interface{})                 { panic(fmt.Sprint(v...)) }
func (silentRaftLogger) Panicf(format string, v ...interface{}) { panic(fmt.Sprintf(format, v...)) }

type rf3RaftCommand struct {
	ReqID           string `json:"req_id"`
	Op              string `json:"op"` // "put" or "cas"
	Key             string `json:"key"`
	Val             int64  `json:"val,omitempty"`
	Expected        []byte `json:"expected,omitempty"`
	ExpectedPresent bool   `json:"expected_present,omitempty"`
	Next            []byte `json:"next,omitempty"`
}

type rf3ApplyResult struct {
	index    uint64
	swapped  bool
	observed []byte
	present  bool
}

type persistentRaftStorage struct {
	*raft.MemoryStorage
	mu        sync.Mutex
	confState *raftpb.ConfState
}

func newPersistentRaftStorage() *persistentRaftStorage {
	return &persistentRaftStorage{MemoryStorage: raft.NewMemoryStorage()}
}

func (s *persistentRaftStorage) SetConfState(cs *raftpb.ConfState) {
	if cs == nil {
		return
	}
	s.mu.Lock()
	s.confState = proto.Clone(cs).(*raftpb.ConfState)
	s.mu.Unlock()
}

func (s *persistentRaftStorage) InitialState() (*raftpb.HardState, *raftpb.ConfState, error) {
	hs, cs, err := s.MemoryStorage.InitialState()
	if err != nil {
		return hs, cs, err
	}
	s.mu.Lock()
	if s.confState != nil {
		cs = proto.Clone(s.confState).(*raftpb.ConfState)
	}
	s.mu.Unlock()
	return hs, cs, nil
}

type liveRF3RaftNode struct {
	id      uint64
	name    string
	cluster *liveRF3RaftCluster

	// Persisted Raft storage (log, HardState, ConfState) surviving binary upgrades/restarts.
	storage *persistentRaftStorage

	online         atomic.Bool
	appliedIndex   atomic.Uint64
	committedIndex atomic.Uint64
	leaderID       atomic.Uint64
	term           atomic.Uint64

	stateMu     sync.RWMutex
	kv          map[string]int64
	cas         map[string][]byte
	appliedReqs map[string]rf3ApplyResult

	readMu      sync.Mutex
	readWaiters map[string]chan uint64

	runMu  sync.RWMutex
	node   raft.Node
	stepCh chan *raftpb.Message
	stopCh chan struct{}
	doneCh chan struct{}
}

// liveRF3RaftCluster runs a real 3-node go.etcd.io/raft/v3 RF3 consensus group
// supporting real leadership election, explicit TransferLeadership, per-node
// stop/restart with durable log/state retention, linearizable ReadIndex reads,
// and Raft-replicated CAS (implementing controllerlease.ReplicatedCASBackend).
type liveRF3RaftCluster struct {
	groupID string
	nodes   map[uint64]*liveRF3RaftNode
	byName  map[string]*liveRF3RaftNode
	order   []uint64

	reqSeq  atomic.Uint64
	waitMu  sync.Mutex
	waiters map[string]chan rf3ApplyResult
}

func newLiveRF3RaftCluster(t *testing.T, groupID string, names []string) *liveRF3RaftCluster {
	t.Helper()
	c := &liveRF3RaftCluster{
		groupID: groupID,
		nodes:   make(map[uint64]*liveRF3RaftNode, len(names)),
		byName:  make(map[string]*liveRF3RaftNode, len(names)),
		order:   make([]uint64, 0, len(names)),
		waiters: make(map[string]chan rf3ApplyResult),
	}
	peers := make([]raft.Peer, 0, len(names))
	for i, name := range names {
		id := uint64(i + 1)
		c.order = append(c.order, id)
		peers = append(peers, raft.Peer{ID: id})
		n := &liveRF3RaftNode{
			id:          id,
			name:        name,
			cluster:     c,
			storage:     newPersistentRaftStorage(),
			kv:          make(map[string]int64),
			cas:         make(map[string][]byte),
			appliedReqs: make(map[string]rf3ApplyResult),
			readWaiters: make(map[string]chan uint64),
		}
		c.nodes[id] = n
		c.byName[name] = n
	}

	for _, id := range c.order {
		c.nodes[id].startInitial(peers)
	}
	t.Cleanup(func() {
		for _, id := range c.order {
			c.nodes[id].stop()
		}
	})
	return c
}

func (n *liveRF3RaftNode) raftConfig(applied uint64) *raft.Config {
	return &raft.Config{
		ID:              n.id,
		ElectionTick:    10,
		HeartbeatTick:   1,
		Storage:         n.storage,
		Applied:         applied,
		MaxSizePerMsg:   1 << 20,
		MaxInflightMsgs: 256,
		CheckQuorum:     true,
		PreVote:         true,
		ReadOnlyOption:  raft.ReadOnlySafe,
		Logger:          silentRaftLogger{},
	}
}

func (n *liveRF3RaftNode) startInitial(peers []raft.Peer) {
	n.runMu.Lock()
	n.node = raft.StartNode(n.raftConfig(0), peers)
	n.stepCh = make(chan *raftpb.Message, 512)
	n.stopCh = make(chan struct{})
	n.doneCh = make(chan struct{})
	node, stepCh, stopCh, doneCh := n.node, n.stepCh, n.stopCh, n.doneCh
	n.online.Store(true)
	n.runMu.Unlock()
	go n.runLoop(node, stepCh, stopCh, doneCh)
}

func (n *liveRF3RaftNode) stop() {
	n.online.Store(false)
	n.runMu.Lock()
	stopCh := n.stopCh
	doneCh := n.doneCh
	n.stopCh = nil
	n.doneCh = nil
	n.node = nil
	n.stepCh = nil
	n.runMu.Unlock()
	if stopCh != nil {
		close(stopCh)
	}
	if doneCh != nil {
		<-doneCh
	}
}

func (n *liveRF3RaftNode) restart() {
	n.stop()
	n.runMu.Lock()
	n.node = raft.RestartNode(n.raftConfig(n.appliedIndex.Load()))
	n.stepCh = make(chan *raftpb.Message, 512)
	n.stopCh = make(chan struct{})
	n.doneCh = make(chan struct{})
	node, stepCh, stopCh, doneCh := n.node, n.stepCh, n.stopCh, n.doneCh
	n.online.Store(true)
	n.runMu.Unlock()
	go n.runLoop(node, stepCh, stopCh, doneCh)
}

func (n *liveRF3RaftNode) deliver(msg *raftpb.Message) {
	if !n.online.Load() {
		return
	}
	cloned := proto.Clone(msg).(*raftpb.Message)
	n.runMu.RLock()
	ch := n.stepCh
	n.runMu.RUnlock()
	if ch == nil {
		return
	}
	select {
	case ch <- cloned:
	default:
	}
}

func (n *liveRF3RaftNode) runLoop(node raft.Node, stepCh chan *raftpb.Message, stopCh, doneCh chan struct{}) {
	defer func() {
		node.Stop()
		close(doneCh)
	}()

	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-stopCh:
			return
		case <-ticker.C:
			node.Tick()
		case msg := <-stepCh:
			_ = node.Step(context.Background(), msg)
		case rd := <-node.Ready():
			if rd.SoftState != nil {
				n.leaderID.Store(rd.SoftState.Lead)
			}
			if !raft.IsEmptyHardState(rd.HardState) {
				if err := n.storage.SetHardState(rd.HardState); err != nil {
					panic(err)
				}
				n.term.Store(rd.HardState.GetTerm())
				n.committedIndex.Store(rd.HardState.GetCommit())
			}
			if !raft.IsEmptySnap(rd.Snapshot) {
				if err := n.storage.ApplySnapshot(rd.Snapshot); err != nil {
					panic(err)
				}
			}
			if len(rd.Entries) > 0 {
				if err := n.storage.Append(rd.Entries); err != nil {
					panic(err)
				}
			}
			for _, msg := range rd.Messages {
				if target, ok := n.cluster.nodes[msg.GetTo()]; ok {
					target.deliver(msg)
				}
			}
			for _, entry := range rd.CommittedEntries {
				n.applyEntry(entry)
			}
			for _, rs := range rd.ReadStates {
				key := string(rs.RequestCtx)
				n.readMu.Lock()
				if ch, ok := n.readWaiters[key]; ok {
					delete(n.readWaiters, key)
					select {
					case ch <- rs.Index:
					default:
					}
				}
				n.readMu.Unlock()
			}
			node.Advance()
		}
	}
}

func (n *liveRF3RaftNode) applyEntry(entry *raftpb.Entry) {
	if entry == nil {
		return
	}
	if entry.GetType() == raftpb.EntryConfChange && len(entry.Data) > 0 {
		var cc raftpb.ConfChange
		if err := proto.Unmarshal(entry.Data, &cc); err == nil {
			n.runMu.RLock()
			node := n.node
			n.runMu.RUnlock()
			if node != nil {
				if cs := node.ApplyConfChange(&cc); cs != nil {
					n.storage.SetConfState(cs)
				}
			}
		}
	} else if entry.GetType() == raftpb.EntryNormal && len(entry.Data) > 0 {
		var cmd rf3RaftCommand
		if err := json.Unmarshal(entry.Data, &cmd); err == nil && cmd.ReqID != "" {
			n.stateMu.Lock()
			res, dup := n.appliedReqs[cmd.ReqID]
			if !dup {
				res = rf3ApplyResult{index: entry.GetIndex()}
				switch cmd.Op {
				case "put":
					n.kv[cmd.Key] = cmd.Val
					res.swapped = true
					res.present = true
				case "cas":
					cur, ok := n.cas[cmd.Key]
					if !cmd.ExpectedPresent {
						if ok {
							res.swapped = false
							res.observed = append([]byte(nil), cur...)
							res.present = true
						} else {
							n.cas[cmd.Key] = append([]byte(nil), cmd.Next...)
							res.swapped = true
							res.observed = append([]byte(nil), cmd.Next...)
							res.present = true
						}
					} else if !ok || !bytes.Equal(cur, cmd.Expected) {
						res.swapped = false
						if ok {
							res.observed = append([]byte(nil), cur...)
							res.present = true
						}
					} else {
						n.cas[cmd.Key] = append([]byte(nil), cmd.Next...)
						res.swapped = true
						res.observed = append([]byte(nil), cmd.Next...)
						res.present = true
					}
				}
				n.appliedReqs[cmd.ReqID] = res
			}
			n.stateMu.Unlock()
			n.cluster.notifyApplied(cmd.ReqID, res)
		}
	}
	if entry.GetIndex() > n.appliedIndex.Load() {
		n.appliedIndex.Store(entry.GetIndex())
	}
}

func (c *liveRF3RaftCluster) notifyApplied(reqID string, res rf3ApplyResult) {
	c.waitMu.Lock()
	ch, ok := c.waiters[reqID]
	if ok {
		delete(c.waiters, reqID)
	}
	c.waitMu.Unlock()
	if ok {
		select {
		case ch <- res:
		default:
		}
	}
}

func (c *liveRF3RaftCluster) currentLeader() *liveRF3RaftNode {
	var best *liveRF3RaftNode
	var bestTerm uint64
	for _, id := range c.order {
		n := c.nodes[id]
		if !n.online.Load() {
			continue
		}
		if n.leaderID.Load() == id {
			t := n.term.Load()
			if best == nil || t >= bestTerm {
				best = n
				bestTerm = t
			}
		}
	}
	return best
}

func (c *liveRF3RaftCluster) LeaderName() string {
	if l := c.currentLeader(); l != nil {
		return l.name
	}
	return ""
}

func (c *liveRF3RaftCluster) WaitForLeader(ctx context.Context) (string, error) {
	for {
		if l := c.currentLeader(); l != nil {
			// Wait until initial leader no-op entry is committed.
			if l.appliedIndex.Load() > 0 {
				return l.name, nil
			}
		}
		select {
		case <-ctx.Done():
			return "", fmt.Errorf("timed out waiting for Raft leader: %w", ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func (c *liveRF3RaftCluster) Campaign(ctx context.Context, name string) error {
	n, ok := c.byName[name]
	if !ok {
		return fmt.Errorf("unknown node %q", name)
	}
	n.runMu.RLock()
	node := n.node
	n.runMu.RUnlock()
	if node == nil {
		return fmt.Errorf("node %q is stopped", name)
	}
	return node.Campaign(ctx)
}

func (c *liveRF3RaftCluster) TransferLeadership(ctx context.Context, fromName, toName string) error {
	from, ok1 := c.byName[fromName]
	to, ok2 := c.byName[toName]
	if !ok1 || !ok2 {
		return fmt.Errorf("unknown transfer node from=%q to=%q", fromName, toName)
	}
	deadline := time.NewTicker(40 * time.Millisecond)
	defer deadline.Stop()
	for {
		if l := c.currentLeader(); l != nil && l.id == to.id && l.appliedIndex.Load() >= from.committedIndex.Load() {
			return nil
		}
		from.runMu.RLock()
		node := from.node
		from.runMu.RUnlock()
		if node != nil && from.leaderID.Load() == from.id {
			node.TransferLeadership(ctx, from.id, to.id)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("TransferLeadership %s->%s timed out (leader=%s): %w", fromName, toName, c.LeaderName(), ctx.Err())
		case <-deadline.C:
		}
	}
}

func (c *liveRF3RaftCluster) StopNode(name string) {
	if n, ok := c.byName[name]; ok {
		n.stop()
	}
}

func (c *liveRF3RaftCluster) RestartNodeAndWaitCatchUp(ctx context.Context, name string) error {
	n, ok := c.byName[name]
	if !ok {
		return fmt.Errorf("unknown node %q", name)
	}
	n.restart()
	return c.WaitNodeCaughtUp(ctx, name)
}

func (c *liveRF3RaftCluster) WaitNodeCaughtUp(ctx context.Context, name string) error {
	n, ok := c.byName[name]
	if !ok {
		return fmt.Errorf("unknown node %q", name)
	}
	for {
		leader := c.currentLeader()
		if leader != nil && n.online.Load() && n.leaderID.Load() == leader.id {
			targetCommit := leader.committedIndex.Load()
			if targetCommit > 0 && n.appliedIndex.Load() >= targetCommit {
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("node %s failed to catch up (applied=%d): %w", name, n.appliedIndex.Load(), ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func (c *liveRF3RaftCluster) Topology() []clusterversion.RaftGroupTopology {
	replicas := make([]string, 0, len(c.order))
	for _, id := range c.order {
		replicas = append(replicas, c.nodes[id].name)
	}
	sort.Strings(replicas)
	return []clusterversion.RaftGroupTopology{
		{
			GroupID:    c.groupID,
			LeaderNode: c.LeaderName(),
			Replicas:   replicas,
		},
	}
}

func (c *liveRF3RaftCluster) proposeCommand(ctx context.Context, cmd rf3RaftCommand) (rf3ApplyResult, error) {
	if cmd.ReqID == "" {
		cmd.ReqID = fmt.Sprintf("req-%d", c.reqSeq.Add(1))
	}
	raw, err := json.Marshal(cmd)
	if err != nil {
		return rf3ApplyResult{}, err
	}
	ch := make(chan rf3ApplyResult, 1)
	c.waitMu.Lock()
	c.waiters[cmd.ReqID] = ch
	c.waitMu.Unlock()
	defer func() {
		c.waitMu.Lock()
		delete(c.waiters, cmd.ReqID)
		c.waitMu.Unlock()
	}()

	for {
		// Check if already applied on current leader (e.g. retried right across leader transfer).
		leader := c.currentLeader()
		if leader != nil {
			leader.stateMu.RLock()
			prev, done := leader.appliedReqs[cmd.ReqID]
			leader.stateMu.RUnlock()
			if done {
				return prev, nil
			}
			leader.runMu.RLock()
			node := leader.node
			leader.runMu.RUnlock()
			if node != nil {
				propCtx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
				_ = node.Propose(propCtx, raw)
				cancel()
			}
		}

		timer := time.NewTimer(150 * time.Millisecond)
		select {
		case res := <-ch:
			timer.Stop()
			return res, nil
		case <-ctx.Done():
			timer.Stop()
			return rf3ApplyResult{}, ctx.Err()
		case <-timer.C:
		}
	}
}

func (c *liveRF3RaftCluster) linearizableReadBarrier(ctx context.Context) (*liveRF3RaftNode, error) {
	for {
		leader := c.currentLeader()
		if leader == nil {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(10 * time.Millisecond):
				continue
			}
		}
		rctx := fmt.Sprintf("read-%d", c.reqSeq.Add(1))
		ch := make(chan uint64, 1)
		leader.readMu.Lock()
		leader.readWaiters[rctx] = ch
		leader.readMu.Unlock()

		leader.runMu.RLock()
		node := leader.node
		leader.runMu.RUnlock()
		if node != nil {
			readCtx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
			_ = node.ReadIndex(readCtx, []byte(rctx))
			cancel()
		}

		timer := time.NewTimer(150 * time.Millisecond)
		select {
		case readIdx := <-ch:
			timer.Stop()
			for leader.appliedIndex.Load() < readIdx {
				select {
				case <-ctx.Done():
					return nil, ctx.Err()
				case <-time.After(2 * time.Millisecond):
				}
			}
			return leader, nil
		case <-ctx.Done():
			timer.Stop()
			leader.readMu.Lock()
			delete(leader.readWaiters, rctx)
			leader.readMu.Unlock()
			return nil, ctx.Err()
		case <-timer.C:
			leader.readMu.Lock()
			delete(leader.readWaiters, rctx)
			leader.readMu.Unlock()
		}
	}
}

func (c *liveRF3RaftCluster) Put(ctx context.Context, key string, val int64) (uint64, error) {
	res, err := c.proposeCommand(ctx, rf3RaftCommand{
		Op:  "put",
		Key: key,
		Val: val,
	})
	return res.index, err
}

func (c *liveRF3RaftCluster) ReadKV(ctx context.Context, key string) (int64, bool, error) {
	leader, err := c.linearizableReadBarrier(ctx)
	if err != nil {
		return 0, false, err
	}
	leader.stateMu.RLock()
	val, ok := leader.kv[key]
	leader.stateMu.RUnlock()
	return val, ok, nil
}

// Get implements controllerlease.ReplicatedCASBackend via linearizable Raft ReadIndex.
func (c *liveRF3RaftCluster) Get(ctx context.Context, key string) ([]byte, bool, error) {
	leader, err := c.linearizableReadBarrier(ctx)
	if err != nil {
		return nil, false, err
	}
	leader.stateMu.RLock()
	val, ok := leader.cas[key]
	var cp []byte
	if ok {
		cp = append([]byte(nil), val...)
	}
	leader.stateMu.RUnlock()
	return cp, ok, nil
}

// CompareAndSwap implements controllerlease.ReplicatedCASBackend via real Raft log consensus.
func (c *liveRF3RaftCluster) CompareAndSwap(
	ctx context.Context,
	key string,
	expected []byte,
	expectedPresent bool,
	next []byte,
) (bool, []byte, bool, error) {
	res, err := c.proposeCommand(ctx, rf3RaftCommand{
		Op:              "cas",
		Key:             key,
		Expected:        append([]byte(nil), expected...),
		ExpectedPresent: expectedPresent,
		Next:            append([]byte(nil), next...),
	})
	if err != nil {
		return false, nil, false, err
	}
	return res.swapped, res.observed, res.present, nil
}

func (c *liveRF3RaftCluster) ReplicaSnapshotKV(name string) map[string]int64 {
	n := c.byName[name]
	n.stateMu.RLock()
	defer n.stateMu.RUnlock()
	out := make(map[string]int64, len(n.kv))
	for k, v := range n.kv {
		out[k] = v
	}
	return out
}

type liveUpgradeHTTPNode struct {
	id      string
	mu      sync.RWMutex
	coord   *UpgradeCoordinator
	handler http.Handler
	server  *httptest.Server
	profile buildgate.Profile
	version clusterversion.NodeVersion
}

func (n *liveUpgradeHTTPNode) setOffline() {
	n.mu.Lock()
	n.handler = nil
	n.mu.Unlock()
}

func (n *liveUpgradeHTTPNode) coordinator() *UpgradeCoordinator {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.coord
}

func (n *liveUpgradeHTTPNode) endpoint() clusterversion.PeerPrefaceEndpoint {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return clusterversion.PeerPrefaceEndpoint{
		NodeID:  n.id,
		Profile: n.profile,
		Version: n.version,
	}
}

func scrapeMetricsBody(t *testing.T, baseURL string) string {
	t.Helper()
	resp, err := http.Get(baseURL + "/metrics")
	if err != nil {
		t.Fatalf("GET %s/metrics: %v", baseURL, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET %s/metrics status = %d", baseURL, resp.StatusCode)
	}
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read %s/metrics: %v", baseURL, err)
	}
	return string(raw)
}

// TestRollingUpgradeLiveRF3RaftTrafficAndZeroLostWrites stands up a real 3-node
// RF3 Raft cluster with live UpgradeCoordinator HTTP admin servers, durable
// FileUpgradeStateStore and Raft-backed ReplicatedUpgradeStateStore backends,
// live FeatureGate activation, and continuous background read/write traffic
// proving ZERO lost committed writes across every upgrade step.
func TestRollingUpgradeLiveRF3RaftTrafficAndZeroLostWrites(t *testing.T) {
	backends := []string{"file_upgrade_state_store", "replicated_raft_cas_store"}
	for _, backendName := range backends {
		backendName := backendName
		t.Run(backendName, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
			defer cancel()

			nodeIDs := []string{"node-1", "node-2", "node-3"}
			raftCluster := newLiveRF3RaftCluster(t, "g-rf3-data-0", nodeIDs)

			// Elect initial leader on node-1 deterministically.
			if err := raftCluster.Campaign(ctx, "node-1"); err != nil {
				t.Fatalf("campaign node-1: %v", err)
			}
			initialLeader, err := raftCluster.WaitForLeader(ctx)
			if err != nil {
				t.Fatalf("WaitForLeader: %v", err)
			}

			var store UpgradeStateStore
			var stateFilePath string
			if backendName == "file_upgrade_state_store" {
				stateFilePath = filepath.Join(t.TempDir(), "cluster-upgrade.state")
				fs, err := NewFileUpgradeStateStore(stateFilePath)
				if err != nil {
					t.Fatalf("NewFileUpgradeStateStore: %v", err)
				}
				store = fs
			} else {
				rs, err := NewReplicatedUpgradeStateStore(raftCluster, "cluster-upgrade/rf3-state")
				if err != nil {
					t.Fatalf("NewReplicatedUpgradeStateStore: %v", err)
				}
				store = rs
			}

			v10Ver := clusterversion.NodeVersion{MinSupported: clusterversion.V1_0, MaxSupported: clusterversion.V1_0, BinaryVersion: clusterversion.V1_0}
			v11Ver := clusterversion.NodeVersion{MinSupported: clusterversion.V1_0, MaxSupported: clusterversion.V1_1, BinaryVersion: clusterversion.V1_1}
			v11Profile := buildgate.CurrentProfile()
			v10Profile := v11Profile
			v10Profile.WireGrammar[0] ^= 0x10
			v10Profile.DiskGrammar[0] ^= 0x20

			nodes := make(map[string]*liveUpgradeHTTPNode, len(nodeIDs))
			endpoints := make([]string, 0, len(nodeIDs))

			bootHTTPNode := func(sn *liveUpgradeHTTPNode, ver clusterversion.NodeVersion, prof buildgate.Profile, buildID string, st UpgradeStateStore) error {
				coord, err := NewUpgradeCoordinator(ctx, UpgradeCoordinatorConfig{
					NodeID:           sn.id,
					Endpoint:         sn.server.URL,
					BuildID:          buildID,
					LocalVersion:     ver,
					LocalProfile:     prof,
					InitialActive:    clusterversion.V1_0,
					Store:            st,
					Prober:           NewHTTPUpgradePeerProber(nil, 3*time.Second),
					TopologyProvider: func(context.Context) ([]clusterversion.RaftGroupTopology, error) { return raftCluster.Topology(), nil },
				})
				if err != nil {
					return err
				}
				h := NewObservabilityHandler(ObservabilitySource{UpgradeCoordinator: coord})
				sn.mu.Lock()
				sn.coord = coord
				sn.handler = h
				sn.profile = prof
				sn.version = ver
				sn.mu.Unlock()
				return nil
			}

			for _, id := range nodeIDs {
				sn := &liveUpgradeHTTPNode{id: id}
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
				if err := bootHTTPNode(sn, v10Ver, v10Profile, "vibedb-1.0", store); err != nil {
					t.Fatalf("boot %s at v1.0: %v", id, err)
				}
				nodes[id] = sn
				endpoints = append(endpoints, sn.server.URL)
			}

			// Step 1: Verify all 3 nodes start at [1.0, 1.0], ActiveVersion=1.0, N+1 features OFF.
			nPlusOneFeatures := []clusterversion.Feature{
				clusterversion.FeatureRollingUpgradeV1,
				clusterversion.FeatureMultiColumnUnique,
				clusterversion.FeatureBatchedCopy,
				clusterversion.FeatureGlobalIndexSplitPrune,
				clusterversion.FeatureTinPersistedSidecar,
			}
			for _, id := range nodeIDs {
				g := nodes[id].coordinator().FeatureGate()
				if g.ActiveVersion() != clusterversion.V1_0 || !g.Enabled(clusterversion.FeatureBaseRF3) {
					t.Fatalf("node %s unexpected initial gate: active=%s", id, g.ActiveVersion())
				}
				for _, f := range nPlusOneFeatures {
					if g.Enabled(f) {
						t.Fatalf("node %s enabled N+1 feature %s at v1.0", id, clusterversion.FeatureName(f))
					}
				}
			}

			// Start continuous background read/write traffic through the REAL RF3 Raft group.
			var (
				phaseTag     atomic.Int32 // 0=pre, 1=rolling, 2=post-finalize
				ledgerMu     sync.Mutex
				committedKV  = make(map[string]int64)
				phaseWrites  [3]atomic.Int64
				readMismatch atomic.Int64
				writeErrs    atomic.Int64
			)
			trafficCtx, stopTraffic := context.WithCancel(ctx)
			trafficDone := make(chan struct{})
			go func() {
				defer close(trafficDone)
				var seq int64
				for trafficCtx.Err() == nil {
					seq++
					key := fmt.Sprintf("tx-%06d", seq)
					opCtx, opCancel := context.WithTimeout(trafficCtx, 3*time.Second)
					_, perr := raftCluster.Put(opCtx, key, seq)
					opCancel()
					if perr != nil {
						if trafficCtx.Err() != nil {
							return
						}
						writeErrs.Add(1)
						continue
					}
					ledgerMu.Lock()
					committedKV[key] = seq
					ledgerMu.Unlock()
					phaseWrites[phaseTag.Load()].Add(1)

					// Linearizable ReadIndex immediately confirms the committed write is visible.
					rCtx, rCancel := context.WithTimeout(trafficCtx, 3*time.Second)
					got, found, rerr := raftCluster.ReadKV(rCtx, key)
					rCancel()
					if rerr == nil && (!found || got != seq) {
						readMismatch.Add(1)
					}
					time.Sleep(2 * time.Millisecond)
				}
			}()
			defer func() {
				stopTraffic()
				<-trafficDone
			}()

			// Wait for initial pre-upgrade writes to commit.
			waitForCondition(t, 5*time.Second, func() bool { return phaseWrites[0].Load() >= 5 }, "pre-upgrade Raft writes")

			client := NewUpgradeAdminClient(nil, 5*time.Second)
			coordURL := nodes[initialLeader].server.URL
			initialGroups := raftCluster.Topology()

			// Step 2: Plan & Prepare for TargetVersion = 1.1.
			planResp, err := client.Plan(ctx, coordURL, UpgradePlanRequest{
				TargetVersion: "1.1",
				Endpoints:     endpoints,
			})
			if err != nil {
				t.Fatalf("POST /admin/v1/upgrade/plan: %v", err)
			}
			if !planResp.Plan.Safe || len(planResp.Plan.NodeOrder) != 3 {
				t.Fatalf("unexpected plan: %+v", planResp.Plan)
			}
			if planResp.Plan.NodeOrder[2] != initialLeader {
				t.Fatalf("leader %s must be upgraded strictly last; got order %v", initialLeader, planResp.Plan.NodeOrder)
			}

			prepState, err := client.Prepare(ctx, coordURL, UpgradePrepareRequest{
				TargetVersion: "1.1",
				StartedBy:     "rolling-upgrade-e2e",
				Endpoints:     endpoints,
			})
			if err != nil || prepState.Phase != clusterversion.PhasePreparing || prepState.TargetVersion == nil || *prepState.TargetVersion != clusterversion.V1_1 {
				t.Fatalf("POST /admin/v1/upgrade/prepare = (%+v, %v)", prepState, err)
			}

			// Enter PhaseRolling.
			rollState, err := client.Advance(ctx, coordURL, UpgradeAdvanceRequest{Endpoints: endpoints})
			if err != nil || rollState.Phase != clusterversion.PhaseRolling {
				t.Fatalf("POST /admin/v1/upgrade/advance (rolling) = (%+v, %v)", rollState, err)
			}
			phaseTag.Store(1)

			// Step 3: Upgrade nodes one-by-one following BuildRollingUpgradePlan.
			var trace []clusterversion.PlanExecutionEvent
			for idx, targetNodeID := range planResp.Plan.NodeOrder {
				// Pick a live coordinator URL that is NOT the node being drained.
				adminNodeID := nodeIDs[0]
				if adminNodeID == targetNodeID {
					adminNodeID = nodeIDs[1]
				}
				adminURL := nodes[adminNodeID].server.URL

				// Transfer Raft leadership explicitly before draining the current leader.
				topo := raftCluster.Topology()[0]
				if topo.LeaderNode == targetNodeID {
					transferTo := planResp.Plan.NodeOrder[0]
					if err := raftCluster.TransferLeadership(ctx, targetNodeID, transferTo); err != nil {
						t.Fatalf("TransferLeadership %s->%s: %v", targetNodeID, transferTo, err)
					}
					trace = append(trace, clusterversion.PlanExecutionEvent{
						Action:             clusterversion.StepActionTransferLeader,
						GroupID:            topo.GroupID,
						NodeID:             targetNodeID,
						TransferTargetNode: transferTo,
					})
					if gotLeader := raftCluster.LeaderName(); gotLeader != transferTo {
						t.Fatalf("after TransferLeadership, leader = %s, want %s", gotLeader, transferTo)
					}
				}

				// Drain & stop targetNodeID while the other 2 RF3 nodes continue serving live writes!
				nodes[targetNodeID].coordinator().SetLocalState(clusterversion.NodeStateDraining)
				trace = append(trace, clusterversion.PlanExecutionEvent{
					Action: clusterversion.StepActionDrainNode,
					NodeID: targetNodeID,
				})
				nodes[targetNodeID].setOffline()
				raftCluster.StopNode(targetNodeID)

				// Confirm live RF3 Raft writes keep committing with 2/3 quorum while targetNodeID is offline!
				beforeDrainWrites := phaseWrites[1].Load()
				waitForCondition(t, 5*time.Second, func() bool {
					return phaseWrites[1].Load() >= beforeDrainWrites+3
				}, "quorum writes while "+targetNodeID+" is restarting")

				// Upgrade node binary to [1.0, 1.1] and restart Raft from persisted storage.
				targetVer := clusterversion.V1_1
				trace = append(trace, clusterversion.PlanExecutionEvent{
					Action:        clusterversion.StepActionUpgradeNode,
					NodeID:        targetNodeID,
					TargetVersion: &targetVer,
				})
				if err := bootHTTPNode(nodes[targetNodeID], v11Ver, v11Profile, "vibedb-1.1", store); err != nil {
					t.Fatalf("upgrade %s to v1.1: %v", targetNodeID, err)
				}
				if err := raftCluster.RestartNodeAndWaitCatchUp(ctx, targetNodeID); err != nil {
					t.Fatalf("restart & catch-up %s: %v", targetNodeID, err)
				}
				trace = append(trace, clusterversion.PlanExecutionEvent{
					Action:        clusterversion.StepActionVerifyNode,
					NodeID:        targetNodeID,
					TargetVersion: &targetVer,
				})

				curState, err := client.Advance(ctx, adminURL, UpgradeAdvanceRequest{Endpoints: endpoints})
				if err != nil {
					t.Fatalf("POST /admin/v1/upgrade/advance after upgrading %s: %v", targetNodeID, err)
				}

				if idx < len(planResp.Plan.NodeOrder)-1 {
					// Still mixed 1.0 + 1.1!
					if curState.Phase != clusterversion.PhaseRolling {
						t.Fatalf("phase while mixed after %s = %q, want rolling", targetNodeID, curState.Phase)
					}

					// Mixed-minor preface handshake bridges 1.1 <-> 1.0 while strict mode rejects differing digests.
					remainingV10ID := planResp.Plan.NodeOrder[len(planResp.Plan.NodeOrder)-1]
					bridgeRes, berr := clusterversion.NegotiatePreface(
						nodes[targetNodeID].endpoint(),
						nodes[remainingV10ID].endpoint(),
						clusterversion.V1_0,
						true,
					)
					if berr != nil || !bridgeRes.Compatible || !bridgeRes.MixedMinorBridged {
						t.Fatalf("mixed-minor preface %s(1.1)<->%s(1.0) failed: (%+v, %v)", targetNodeID, remainingV10ID, bridgeRes, berr)
					}
					if _, serr := clusterversion.NegotiatePreface(
						nodes[targetNodeID].endpoint(),
						nodes[remainingV10ID].endpoint(),
						clusterversion.V1_0,
						false,
					); serr == nil {
						t.Fatalf("strict preface unexpectedly accepted mismatched 1.1/1.0 digests")
					}

					// Premature Finalize MUST fail cleanly while any node is still on 1.0!
					if _, ferr := client.Finalize(ctx, adminURL, UpgradeFinalizeRequest{Endpoints: endpoints}); ferr == nil || !strings.Contains(ferr.Error(), "target_not_supported_by_all_nodes") {
						t.Fatalf("early Finalize err = %v, want target_not_supported_by_all_nodes", ferr)
					}

					// Verify ALL 3 nodes keep ActiveVersion=1.0 and N+1 features OFF.
					observedNodes := make([]clusterversion.NodeVersionReport, 0, len(nodeIDs))
					gateVersions := make([]clusterversion.NodeGateVersion, 0, len(nodeIDs))
					for _, id := range nodeIDs {
						if _, serr := nodes[id].coordinator().Sync(ctx); serr != nil {
							t.Fatalf("Sync %s: %v", id, serr)
						}
						observedNodes = append(observedNodes, nodes[id].coordinator().LocalReport())
						gateVersions = append(gateVersions, clusterversion.NodeGateVersion{
							NodeID:  id,
							Version: nodes[id].coordinator().FeatureGate().ActiveVersion(),
						})
					}
					if err := clusterversion.VerifyMixedVersionInvariants(curState, observedNodes, raftCluster.Topology(), gateVersions, nPlusOneFeatures); err != nil {
						t.Fatalf("mixed-version invariants violated after %s: %v", targetNodeID, err)
					}

					metricsBody := scrapeMetricsBody(t, adminURL)
					if !strings.Contains(metricsBody, `vibedb_cluster_active_version_info{active_version="1.0",target_version="1.1",phase="rolling"} 1`) {
						t.Fatalf("rolling /metrics missing gauge:\n%s", metricsBody)
					}
				} else {
					if curState.Phase != clusterversion.PhaseVerifying {
						t.Fatalf("phase after all 3 nodes upgraded = %q, want verifying", curState.Phase)
					}
				}
			}

			// While in PhaseVerifying, a stale v1.0 node cannot join.
			staleV10 := clusterversion.NodeVersionReport{
				NodeID:        "node-stale-v10",
				MinVersion:    clusterversion.V1_0,
				MaxVersion:    clusterversion.V1_0,
				BinaryVersion: clusterversion.V1_0,
				State:         clusterversion.NodeStateReady,
			}
			if err := nodes["node-1"].coordinator().AdmitPeer(ctx, staleV10); !errors.Is(err, clusterversion.ErrTargetNotSupportedByAllNodes) {
				t.Fatalf("AdmitPeer(v1.0 during verifying) = %v, want ErrTargetNotSupportedByAllNodes", err)
			}

			// Step 4: Finalize succeeds once all 3 nodes report 1.1!
			finalState, err := client.Finalize(ctx, coordURL, UpgradeFinalizeRequest{Endpoints: endpoints})
			if err != nil {
				t.Fatalf("POST /admin/v1/upgrade/finalize: %v", err)
			}
			trace = append(trace, clusterversion.PlanExecutionEvent{Action: clusterversion.StepActionFinalize})
			if finalState.Phase != clusterversion.PhaseFinalized || finalState.ActiveVersion != clusterversion.V1_1 || finalState.MinCompatibleVersion != clusterversion.V1_1 || finalState.TargetVersion != nil {
				t.Fatalf("unexpected finalized state: %+v", finalState)
			}
			phaseTag.Store(2)

			// Verify all 3 nodes atomically observe ActiveVersion=1.1 and enable N+1 FeatureGate!
			for _, id := range nodeIDs {
				stResp, serr := client.Status(ctx, nodes[id].server.URL)
				if serr != nil {
					t.Fatalf("GET /admin/v1/upgrade/status on %s: %v", id, serr)
				}
				if stResp.State.ActiveVersion != clusterversion.V1_1 || stResp.State.Phase != clusterversion.PhaseFinalized {
					t.Fatalf("node %s post-finalize status = %+v", id, stResp.State)
				}
				g := nodes[id].coordinator().FeatureGate()
				if g.ActiveVersion() != clusterversion.V1_1 {
					t.Fatalf("node %s gate active = %s, want 1.1", id, g.ActiveVersion())
				}
				for _, f := range nPlusOneFeatures {
					if !g.Enabled(f) {
						t.Fatalf("node %s N+1 feature %s did not activate after finalize", id, clusterversion.FeatureName(f))
					}
				}
			}

			// Verify /metrics exports finalized active_version=1.1 gauge & upgraded node count.
			finalMetrics := scrapeMetricsBody(t, coordURL)
			for _, want := range []string{
				`vibedb_cluster_active_version_info{active_version="1.1",target_version="",phase="finalized"} 1`,
				`vibedb_cluster_upgrade_nodes_total{state="upgraded"} 3`,
			} {
				if !strings.Contains(finalMetrics, want) {
					t.Fatalf("finalized /metrics missing %q\nbody:\n%s", want, finalMetrics)
				}
			}

			// Step 5: Downgrade fencing post-finalize!
			if err := clusterversion.VerifyDowngradeFencing(
				finalState,
				staleV10,
				nodes["node-1"].endpoint(),
				clusterversion.PeerPrefaceEndpoint{NodeID: "node-stale-v10", Profile: v10Profile, Version: v10Ver},
			); err != nil {
				t.Fatalf("VerifyDowngradeFencing: %v", err)
			}
			if err := nodes["node-1"].coordinator().AdmitPeer(ctx, staleV10); !errors.Is(err, clusterversion.ErrVersionDowngrade) || !errors.Is(err, clusterversion.ErrPeerOutOfWindow) {
				t.Fatalf("AdmitPeer(stale v1.0 post-finalize) = %v, want ErrVersionDowngrade+ErrPeerOutOfWindow", err)
			}
			// Stale v1.0 binary attempting to start a coordinator against the finalized store is FENCED!
			if _, err := NewUpgradeCoordinator(ctx, UpgradeCoordinatorConfig{
				NodeID:       "node-stale-v10",
				LocalVersion: v10Ver,
				LocalProfile: v10Profile,
				Store:        store,
			}); !errors.Is(err, clusterversion.ErrVersionDowngrade) || !errors.Is(err, clusterversion.ErrPeerOutOfWindow) {
				t.Fatalf("stale v1.0 startup against finalized store = %v, want ErrVersionDowngrade+ErrPeerOutOfWindow", err)
			}
			// HTTP Prepare downgrade (1.1 -> 1.0) rejected.
			if _, err := client.Prepare(ctx, coordURL, UpgradePrepareRequest{
				TargetVersion: "1.0",
				Endpoints:     endpoints,
			}); err == nil || !strings.Contains(err.Error(), "version_downgrade") {
				t.Fatalf("downgrade Prepare err = %v, want version_downgrade", err)
			}
			// HTTP Abort post-finalize rejected.
			if _, err := client.Abort(ctx, coordURL, UpgradeAbortRequest{Reason: "too late"}); err == nil || !strings.Contains(err.Error(), "invalid_transition") {
				t.Fatalf("post-finalize Abort err = %v, want invalid_transition", err)
			}

			// Wait for post-finalize writes, then stop traffic and assert ZERO LOST COMMITTED WRITES across ALL 3 replicas!
			waitForCondition(t, 5*time.Second, func() bool { return phaseWrites[2].Load() >= 5 }, "post-finalize Raft writes")
			stopTraffic()
			<-trafficDone

			if writeErrs.Load() != 0 {
				t.Fatalf("observed %d failed Raft write attempts during rolling upgrade", writeErrs.Load())
			}
			if readMismatch.Load() != 0 {
				t.Fatalf("observed %d linearizable read mismatches during rolling upgrade", readMismatch.Load())
			}
			if phaseWrites[0].Load() == 0 || phaseWrites[1].Load() == 0 || phaseWrites[2].Load() == 0 {
				t.Fatalf("expected writes in all phases (pre=%d, rolling=%d, post=%d)",
					phaseWrites[0].Load(), phaseWrites[1].Load(), phaseWrites[2].Load())
			}

			// Ensure all 3 Raft replicas have applied every committed entry, then audit every committed key!
			for _, id := range nodeIDs {
				if err := raftCluster.WaitNodeCaughtUp(ctx, id); err != nil {
					t.Fatalf("final catch-up %s: %v", id, err)
				}
			}
			ledgerMu.Lock()
			totalCommitted := len(committedKV)
			for _, id := range nodeIDs {
				snap := raftCluster.ReplicaSnapshotKV(id)
				for k, wantVal := range committedKV {
					gotVal, ok := snap[k]
					if !ok || gotVal != wantVal {
						ledgerMu.Unlock()
						t.Fatalf("LOST COMMITTED WRITE on replica %s: key=%s got=(%d, %v) want=%d", id, k, gotVal, ok, wantVal)
					}
				}
			}
			ledgerMu.Unlock()
			if totalCommitted < 15 {
				t.Fatalf("expected substantial committed write count across upgrade, got %d", totalCommitted)
			}

			// Audit full execution trace against BuildRollingUpgradePlan.
			if err := clusterversion.VerifyPlanExecutionOrder(planResp.Plan, initialGroups, trace); err != nil {
				t.Fatalf("VerifyPlanExecutionOrder: %v", err)
			}

			// For file store, also verify reopening from disk preserves finalized state intact.
			if stateFilePath != "" {
				reopened, err := NewFileUpgradeStateStore(stateFilePath)
				if err != nil {
					t.Fatalf("reopen FileUpgradeStateStore: %v", err)
				}
				persisted, found, err := reopened.Read(ctx)
				if err != nil || !found || persisted.ActiveVersion != clusterversion.V1_1 || persisted.Phase != clusterversion.PhaseFinalized {
					t.Fatalf("reopened finalized file store = (%+v, %v, %v)", persisted, found, err)
				}
			}
		})
	}
}

// TestRollingUpgradeMidRollCrashRecoveryAndAbort proves that crashing and
// restarting the upgrade coordinator mid-roll recovers exact CAS state from
// both FileUpgradeStateStore and Raft-backed ReplicatedUpgradeStateStore,
// enforces CAS conflict safety, cleanly aborts pre-finalize, and allows a
// subsequent fresh rollout to finalize cleanly.
func TestRollingUpgradeMidRollCrashRecoveryAndAbort(t *testing.T) {
	backends := []string{"file_store", "replicated_raft_store"}
	for _, backendName := range backends {
		backendName := backendName
		t.Run(backendName, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()

			nodeIDs := []string{"node-1", "node-2", "node-3"}
			var (
				raftCluster *liveRF3RaftCluster
				statePath   string
				openStore   func() UpgradeStateStore
			)
			if backendName == "file_store" {
				statePath = filepath.Join(t.TempDir(), "midroll-upgrade.state")
				openStore = func() UpgradeStateStore {
					s, err := NewFileUpgradeStateStore(statePath)
					if err != nil {
						t.Fatalf("NewFileUpgradeStateStore: %v", err)
					}
					return s
				}
			} else {
				raftCluster = newLiveRF3RaftCluster(t, "g-rf3-abort", nodeIDs)
				if err := raftCluster.Campaign(ctx, "node-1"); err != nil {
					t.Fatalf("campaign: %v", err)
				}
				if _, err := raftCluster.WaitForLeader(ctx); err != nil {
					t.Fatalf("WaitForLeader: %v", err)
				}
				openStore = func() UpgradeStateStore {
					s, err := NewReplicatedUpgradeStateStore(raftCluster, "cluster-upgrade/midroll")
					if err != nil {
						t.Fatalf("NewReplicatedUpgradeStateStore: %v", err)
					}
					return s
				}
			}

			v10Ver := clusterversion.NodeVersion{MinSupported: clusterversion.V1_0, MaxSupported: clusterversion.V1_0, BinaryVersion: clusterversion.V1_0}
			v11Ver := clusterversion.NodeVersion{MinSupported: clusterversion.V1_0, MaxSupported: clusterversion.V1_1, BinaryVersion: clusterversion.V1_1}
			prof := buildgate.CurrentProfile()

			nodes := make(map[string]*liveUpgradeHTTPNode, 3)
			endpoints := make([]string, 0, 3)
			boot := func(sn *liveUpgradeHTTPNode, ver clusterversion.NodeVersion, st UpgradeStateStore) {
				coord, err := NewUpgradeCoordinator(ctx, UpgradeCoordinatorConfig{
					NodeID:        sn.id,
					Endpoint:      sn.server.URL,
					LocalVersion:  ver,
					LocalProfile:  prof,
					InitialActive: clusterversion.V1_0,
					Store:         st,
					Prober:        NewHTTPUpgradePeerProber(nil, 3*time.Second),
				})
				if err != nil {
					t.Fatalf("boot %s: %v", sn.id, err)
				}
				h := NewObservabilityHandler(ObservabilitySource{UpgradeCoordinator: coord})
				sn.mu.Lock()
				sn.coord = coord
				sn.handler = h
				sn.version = ver
				sn.profile = prof
				sn.mu.Unlock()
			}

			initialStore := openStore()
			for _, id := range nodeIDs {
				sn := &liveUpgradeHTTPNode{id: id}
				sn.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					sn.mu.RLock()
					h := sn.handler
					sn.mu.RUnlock()
					if h == nil {
						http.Error(w, "restarting", http.StatusServiceUnavailable)
						return
					}
					h.ServeHTTP(w, r)
				}))
				t.Cleanup(sn.server.Close)
				boot(sn, v10Ver, initialStore)
				nodes[id] = sn
				endpoints = append(endpoints, sn.server.URL)
			}

			client := NewUpgradeAdminClient(nil, 5*time.Second)
			coordURL := nodes["node-1"].server.URL

			// Prepare -> Rolling -> Upgrade node-2 to 1.1 -> Advance (mid-roll!).
			if _, err := client.Prepare(ctx, coordURL, UpgradePrepareRequest{
				TargetVersion: "1.1",
				StartedBy:     "crash-recovery-test",
				Endpoints:     endpoints,
			}); err != nil {
				t.Fatalf("Prepare: %v", err)
			}
			if _, err := client.Advance(ctx, coordURL, UpgradeAdvanceRequest{Endpoints: endpoints}); err != nil {
				t.Fatalf("Advance(rolling): %v", err)
			}
			boot(nodes["node-2"], v11Ver, openStore())
			midState, err := client.Advance(ctx, coordURL, UpgradeAdvanceRequest{Endpoints: endpoints})
			if err != nil {
				t.Fatalf("Advance mid-roll: %v", err)
			}
			n2Mid, n2OK := midState.FindNodeVersion("node-2")
			if midState.Phase != clusterversion.PhaseRolling || midState.ActiveVersion != clusterversion.V1_0 || !n2OK || n2Mid.State != clusterversion.NodeStateUpgraded {
				t.Fatalf("unexpected mid-roll state: %+v", midState)
			}

			// Crash and restart the coordinator on node-1 with a brand-new reopened store!
			nodes["node-1"].setOffline()
			reopenedStore := openStore()
			boot(nodes["node-1"], v10Ver, reopenedStore)

			recovered, err := client.Status(ctx, coordURL)
			if err != nil {
				t.Fatalf("Status after coordinator crash-restart: %v", err)
			}
			n2Rec, n2RecOK := recovered.State.FindNodeVersion("node-2")
			if recovered.State.Generation != midState.Generation ||
				recovered.State.Phase != clusterversion.PhaseRolling ||
				recovered.State.ActiveVersion != clusterversion.V1_0 ||
				recovered.State.TargetVersion == nil ||
				*recovered.State.TargetVersion != clusterversion.V1_1 ||
				!n2RecOK || n2Rec.State != clusterversion.NodeStateUpgraded {
				t.Fatalf("recovered CAS state mismatch: got %+v, want gen=%d rolling target=1.1", recovered.State, midState.Generation)
			}

			// Prove stale CAS write conflicts cleanly without mutating persisted state.
			stale := recovered.State.Clone()
			stale.Generation = recovered.State.Generation
			swapped, obs, err := reopenedStore.CompareAndSwap(ctx, recovered.State.Generation-1, stale)
			if err != nil || swapped || obs.Generation != recovered.State.Generation {
				t.Fatalf("stale CAS = (%v, gen=%d, %v), want (false, gen=%d, nil)", swapped, obs.Generation, err, recovered.State.Generation)
			}

			// Clean pre-finalize Abort via HTTP!
			aborted, err := client.Abort(ctx, coordURL, UpgradeAbortRequest{Reason: "canary latency regression"})
			if err != nil {
				t.Fatalf("POST /admin/v1/upgrade/abort: %v", err)
			}
			if aborted.Phase != clusterversion.PhaseIdle || aborted.ActiveVersion != clusterversion.V1_0 || aborted.TargetVersion != nil || aborted.AbortReason != "canary latency regression" {
				t.Fatalf("unexpected aborted state: %+v", aborted)
			}

			// Restart coordinator again -> aborted idle state persisted cleanly; N+1 features STILL OFF on all nodes!
			boot(nodes["node-1"], v10Ver, openStore())
			for _, id := range nodeIDs {
				if _, err := nodes[id].coordinator().Sync(ctx); err != nil {
					t.Fatalf("Sync %s after abort: %v", id, err)
				}
				g := nodes[id].coordinator().FeatureGate()
				if g.ActiveVersion() != clusterversion.V1_0 || g.Enabled(clusterversion.FeatureRollingUpgradeV1) || g.Enabled(clusterversion.FeatureMultiColumnUnique) {
					t.Fatalf("node %s enabled N+1 features after aborted mid-roll upgrade", id)
				}
			}

			// Re-prepare and complete full upgrade after clean abort!
			if _, err := client.Prepare(ctx, coordURL, UpgradePrepareRequest{
				TargetVersion: "1.1",
				StartedBy:     "retry-after-abort",
				Endpoints:     endpoints,
			}); err != nil {
				t.Fatalf("re-Prepare after abort: %v", err)
			}
			boot(nodes["node-1"], v11Ver, openStore())
			boot(nodes["node-3"], v11Ver, openStore())
			if _, err := client.Advance(ctx, coordURL, UpgradeAdvanceRequest{Endpoints: endpoints}); err != nil {
				t.Fatalf("Advance after full retry upgrade: %v", err)
			}
			finalized, err := client.Finalize(ctx, coordURL, UpgradeFinalizeRequest{Endpoints: endpoints})
			if err != nil || finalized.ActiveVersion != clusterversion.V1_1 || finalized.Phase != clusterversion.PhaseFinalized {
				t.Fatalf("Finalize after retry = (%+v, %v)", finalized, err)
			}
		})
	}
}

// TestRollingUpgradeQuorumDegradedAndConcurrencyFencing verifies that
// /admin/v1/upgrade/plan & prepare fail closed when quorum is degraded or a
// version skip is requested, and concurrent Prepare calls serialize via CAS.
func TestRollingUpgradeQuorumDegradedAndConcurrencyFencing(t *testing.T) {
	ctx := t.Context()
	store := NewMemoryUpgradeStateStore()
	v10Ver := clusterversion.NodeVersion{MinSupported: clusterversion.V1_0, MaxSupported: clusterversion.V1_0, BinaryVersion: clusterversion.V1_0}

	nodes := make([]*liveUpgradeHTTPNode, 3)
	endpoints := make([]string, 3)
	for i := range nodes {
		id := fmt.Sprintf("node-%d", i+1)
		sn := &liveUpgradeHTTPNode{id: id}
		sn.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			sn.mu.RLock()
			h := sn.handler
			sn.mu.RUnlock()
			if h == nil {
				http.Error(w, "offline", http.StatusServiceUnavailable)
				return
			}
			h.ServeHTTP(w, r)
		}))
		t.Cleanup(sn.server.Close)
		c, err := NewUpgradeCoordinator(ctx, UpgradeCoordinatorConfig{
			NodeID:        id,
			Endpoint:      sn.server.URL,
			LocalVersion:  v10Ver,
			InitialActive: clusterversion.V1_0,
			Store:         store,
			Prober:        NewHTTPUpgradePeerProber(nil, 2*time.Second),
		})
		if err != nil {
			t.Fatalf("init %s: %v", id, err)
		}
		sn.coord = c
		sn.handler = NewObservabilityHandler(ObservabilitySource{UpgradeCoordinator: c})
		nodes[i] = sn
		endpoints[i] = sn.server.URL
	}

	client := NewUpgradeAdminClient(nil, 5*time.Second)

	// 1. Version skip 1.0 -> 1.2 fails closed.
	if _, err := client.Plan(ctx, endpoints[0], UpgradePlanRequest{
		TargetVersion: "1.2",
		Endpoints:     endpoints,
	}); err == nil || !strings.Contains(err.Error(), "version_skip") {
		t.Fatalf("version skip Plan err = %v, want version_skip", err)
	}

	// 2. Degraded RF3 (node-3 unreachable) -> Plan & Prepare fail closed with quorum_degraded.
	nodes[2].setOffline()
	if _, err := client.Plan(ctx, endpoints[0], UpgradePlanRequest{
		TargetVersion: "1.1",
		Endpoints:     endpoints,
	}); err == nil || !strings.Contains(err.Error(), "quorum_degraded") {
		t.Fatalf("degraded Plan err = %v, want quorum_degraded", err)
	}
	if _, err := client.Prepare(ctx, endpoints[0], UpgradePrepareRequest{
		TargetVersion: "1.1",
		Endpoints:     endpoints,
	}); err == nil || !strings.Contains(err.Error(), "quorum_degraded") {
		t.Fatalf("degraded Prepare err = %v, want quorum_degraded", err)
	}

	// Restore node-3 and verify concurrent Prepare requests serialize via CAS (exactly 1 winner).
	nodes[2].mu.Lock()
	nodes[2].handler = NewObservabilityHandler(ObservabilitySource{UpgradeCoordinator: nodes[2].coord})
	nodes[2].mu.Unlock()

	var (
		wg      sync.WaitGroup
		winners atomic.Int32
		losers  atomic.Int32
	)
	for i := 0; i < 6; i++ {
		ep := endpoints[i%len(endpoints)]
		wg.Add(1)
		go func(url string, idx int) {
			defer wg.Done()
			_, err := client.Prepare(ctx, url, UpgradePrepareRequest{
				TargetVersion: "1.1",
				StartedBy:     fmt.Sprintf("racer-%d", idx),
				Endpoints:     endpoints,
			})
			if err == nil {
				winners.Add(1)
			} else {
				losers.Add(1)
			}
		}(ep, i)
	}
	wg.Wait()
	if winners.Load() != 1 || losers.Load() != 5 {
		t.Fatalf("concurrent Prepare winners=%d losers=%d, want 1 winner and 5 CAS/transition rejections", winners.Load(), losers.Load())
	}
}

func waitForCondition(t *testing.T, timeout time.Duration, pred func() bool, desc string) {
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
