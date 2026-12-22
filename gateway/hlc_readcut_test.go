package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
	vibejson "github.com/thesyncim/vibejson"
)

type recordingReadCutTransport struct {
	next ShardTransport

	mu          sync.Mutex
	cutsByShard map[distribution.ShardID][]hlc.Timestamp
	policies    map[distribution.ShardID][]shardservice.ReadPolicy
}

func newRecordingReadCutTransport(next ShardTransport) *recordingReadCutTransport {
	return &recordingReadCutTransport{
		next:        next,
		cutsByShard: make(map[distribution.ShardID][]hlc.Timestamp),
		policies:    make(map[distribution.ShardID][]shardservice.ReadPolicy),
	}
}

func (r *recordingReadCutTransport) record(req *shardservice.ShardRequest) {
	if req == nil || req.Transaction.Operation != shardservice.TransactionNone {
		return
	}
	r.mu.Lock()
	r.cutsByShard[req.Shard] = append(r.cutsByShard[req.Shard], req.ReadCut)
	r.policies[req.Shard] = append(r.policies[req.Shard], req.ReadPolicy)
	r.mu.Unlock()
}

func (r *recordingReadCutTransport) reset() {
	r.mu.Lock()
	clear(r.cutsByShard)
	clear(r.policies)
	r.mu.Unlock()
}

func (r *recordingReadCutTransport) Do(ctx context.Context, addr string, req *shardservice.ShardRequest) (*shardservice.ShardResponse, error) {
	r.record(req)
	return r.next.Do(ctx, addr, req)
}

func (r *recordingReadCutTransport) DoBatches(ctx context.Context, addr string, req *shardservice.ShardRequest, fn func(*shardservice.ShardResponse) error) error {
	r.record(req)
	return r.next.DoBatches(ctx, addr, req, fn)
}

func TestExecutorMultiGroupScatterPropagatesSharedReadCutAndObservesShardHLC(t *testing.T) {
	cluster := newE2ECluster(t)
	holder := NewCatalogHolder(cluster.snapshot(t, 1))

	var gwPhys atomic.Int64
	gwPhys.Store(time.Now().UnixNano())
	gwClock := hlc.NewClock(gwPhys.Load, hlc.DefaultMaxOffset)

	rec := newRecordingReadCutTransport(cluster.client)
	profiles := DefaultProfiles()
	p := profiles[ClassBatch]
	p.ReadPolicy = shardservice.ReadStrong
	profiles[ClassBatch] = p

	exec := NewExecutor(rec, holder, Options{
		Profiles: profiles,
		Clock:    gwClock,
	})

	// Multi-shard scatter-gather SELECT across all shards in the cluster.
	res, err := exec.Query(t.Context(), Query{
		SQL:   `SELECT tenant_id, n FROM messages ORDER BY n`,
		Class: ClassBatch,
	})
	if err != nil {
		t.Fatalf("scatter Query = %v", err)
	}
	if res.ShardsFanned != len(cluster.shards) || res.ShardsFanned < 2 {
		t.Fatalf("ShardsFanned = %d, want %d (>=2)", res.ShardsFanned, len(cluster.shards))
	}
	if res.ReadCut.IsEmpty() {
		t.Fatal("scatter Result.ReadCut is empty, want shared HLC ReadCut")
	}
	if res.ObservedTimestamp.IsEmpty() {
		t.Fatal("scatter Result.ObservedTimestamp is empty, want observed shard HLC timestamp")
	}

	// Verify EVERY target shard received the EXACT SAME shared hlc.ReadCut.
	rec.mu.Lock()
	if len(rec.cutsByShard) != len(cluster.shards) {
		t.Fatalf("recorded shards = %d, want %d", len(rec.cutsByShard), len(cluster.shards))
	}
	for shardID, cuts := range rec.cutsByShard {
		if len(cuts) != 1 {
			t.Fatalf("shard %s got %d requests, want 1", shardID, len(cuts))
		}
		if !cuts[0].Equal(res.ReadCut) {
			t.Fatalf("shard %s ReadCut = %v, want shared %v", shardID, cuts[0], res.ReadCut)
		}
	}
	rec.mu.Unlock()

	// Verify gateway HLC was updated with observed shard timestamps (strictly > ObservedTimestamp).
	if !res.ReadCut.Less(res.ObservedTimestamp) {
		t.Fatalf("ObservedTimestamp = %v, want > ReadCut %v", res.ObservedTimestamp, res.ReadCut)
	}
	if !res.ObservedTimestamp.Less(exec.HLCClock().Peek()) {
		t.Fatalf("gateway HLC after scatter = %v, want > ObservedTimestamp %v",
			exec.HLCClock().Peek(), res.ObservedTimestamp)
	}

	// Grouped aggregate scatter-gather (DoBatches path) must also propagate one shared ReadCut.
	rec.reset()
	groupRes, err := exec.Query(t.Context(), Query{
		SQL:   `SELECT tenant_id, COUNT(*) FROM messages GROUP BY tenant_id ORDER BY tenant_id`,
		Class: ClassBatch,
	})
	if err != nil {
		t.Fatalf("grouped scatter Query = %v", err)
	}
	if groupRes.ReadCut.IsEmpty() {
		t.Fatal("grouped scatter Result.ReadCut is empty")
	}
	if !res.ReadCut.Less(groupRes.ReadCut) {
		t.Fatalf("second scatter ReadCut = %v, want > first %v", groupRes.ReadCut, res.ReadCut)
	}
	rec.mu.Lock()
	for shardID, cuts := range rec.cutsByShard {
		if len(cuts) != 1 || !cuts[0].Equal(groupRes.ReadCut) {
			t.Fatalf("grouped scatter shard %s cuts = %v, want single [%v]", shardID, cuts, groupRes.ReadCut)
		}
	}
	rec.mu.Unlock()
}

func TestExecutorReadStaleClosedTimestampMultiShard(t *testing.T) {
	cluster := newE2ECluster(t)
	holder := NewCatalogHolder(cluster.snapshot(t, 1))

	profiles := DefaultProfiles()
	staleProfile := profiles[ClassBatch]
	staleProfile.ReadPolicy = shardservice.ReadStale
	profiles[ClassBatch] = staleProfile

	rec := newRecordingReadCutTransport(cluster.client)
	exec := NewExecutor(rec, holder, Options{Profiles: profiles})

	closedTS := hlc.Timestamp{WallTime: time.Now().UnixNano(), Logical: 10}

	// Before closed timestamps are advanced on shards, ReadStale must fail closed with ErrReadCutNotClosed.
	_, err := exec.Query(t.Context(), Query{
		SQL:     `SELECT tenant_id, n FROM messages ORDER BY n`,
		Class:   ClassBatch,
		ReadCut: closedTS,
	})
	if !errors.Is(err, ErrReadCutNotClosed) {
		t.Fatalf("unclosed multi-shard ReadStale err = %v, want ErrReadCutNotClosed", err)
	}

	// Advance closed timestamp on every shard to closedTS.
	for _, sh := range cluster.shards {
		sh.server.AdvanceClosedTimestamp(closedTS)
	}

	// ReadStale at closedTS succeeds across all shards and returns all rows.
	rec.reset()
	res, err := exec.Query(t.Context(), Query{
		SQL:     `SELECT tenant_id, n FROM messages ORDER BY n`,
		Class:   ClassBatch,
		ReadCut: closedTS,
	})
	if err != nil {
		t.Fatalf("closed multi-shard ReadStale err = %v", err)
	}
	wantRows := 0
	for _, sh := range cluster.shards {
		wantRows += len(sh.keys)
	}
	if res.Rows.Len() != wantRows {
		t.Fatalf("ReadStale rows = %d, want %d", res.Rows.Len(), wantRows)
	}
	if !res.ReadCut.Equal(closedTS) || !res.ObservedTimestamp.Equal(closedTS) {
		t.Fatalf("ReadStale (ReadCut, ObservedTimestamp) = (%v, %v), want (%v, %v)",
			res.ReadCut, res.ObservedTimestamp, closedTS, closedTS)
	}

	// ReadStale strictly above closedTS must fail closed with ErrReadCutNotClosed.
	_, err = exec.Query(t.Context(), Query{
		SQL:     `SELECT tenant_id, n FROM messages ORDER BY n`,
		Class:   ClassBatch,
		ReadCut: closedTS.Next(),
	})
	if !errors.Is(err, ErrReadCutNotClosed) {
		t.Fatalf("future multi-shard ReadStale err = %v, want ErrReadCutNotClosed", err)
	}
}

// TestExecutorReadStaleMintsOneCutForEveryTarget proves ReadStale never
// carries an empty (unbounded) cut: single and multi-target reads both carry
// exactly now - Staleness, shared by every target, and a fresher explicit cut
// is kept.
func TestExecutorReadStaleMintsOneCutForEveryTarget(t *testing.T) {
	cluster := newE2ECluster(t)
	holder := NewCatalogHolder(cluster.snapshot(t, 1))
	physical := time.Now().UnixNano()
	gwClock := hlc.NewClock(func() int64 { return physical }, hlc.DefaultMaxOffset)
	const staleness = 2 * time.Second
	profiles := DefaultProfiles()
	for _, class := range []OperationClass{ClassInteractive, ClassBatch} {
		p := profiles[class]
		p.ReadPolicy, p.Staleness = shardservice.ReadStale, staleness
		profiles[class] = p
	}
	rec := newRecordingReadCutTransport(cluster.client)
	exec := NewExecutor(rec, holder, Options{Profiles: profiles, Clock: gwClock})
	for _, sh := range cluster.shards {
		sh.server.AdvanceClosedTimestamp(hlc.Timestamp{WallTime: physical})
	}
	want := hlc.Timestamp{WallTime: physical - int64(staleness)}
	checkCuts := func(name string, wantShards int, cut hlc.Timestamp) {
		t.Helper()
		rec.mu.Lock()
		defer rec.mu.Unlock()
		if len(rec.cutsByShard) != wantShards {
			t.Fatalf("%s reached %d shards, want %d", name, len(rec.cutsByShard), wantShards)
		}
		for shardID, cuts := range rec.cutsByShard {
			for index, got := range cuts {
				if got != cut || rec.policies[shardID][index] != shardservice.ReadStale {
					t.Fatalf("%s shard %s cut=%v policy=%s, want %v ReadStale", name, shardID, got,
						rec.policies[shardID][index], cut)
				}
			}
		}
	}

	key := cluster.shards[0].keys[0]
	if _, err := exec.Query(t.Context(), Query{
		SQL:    `SELECT tenant_id, n FROM messages WHERE tenant_id = ?`,
		Params: []shardservice.Param{shardservice.StringParam(key)}, Class: ClassInteractive,
	}); err != nil {
		t.Fatalf("single-target ReadStale = %v", err)
	}
	checkCuts("single-target", 1, want)

	rec.reset()
	res, err := exec.Query(t.Context(), Query{SQL: `SELECT tenant_id, n FROM messages ORDER BY n`, Class: ClassBatch})
	if err != nil {
		t.Fatalf("multi-target ReadStale = %v", err)
	}
	checkCuts("multi-target", len(cluster.shards), want)
	if res.ReadCut != want {
		t.Fatalf("Result.ReadCut = %v, want %v", res.ReadCut, want)
	}

	// A fresher explicit cut wins; an older one cannot weaken the bound.
	rec.reset()
	fresher := hlc.Timestamp{WallTime: physical - int64(time.Second)}
	if _, err := exec.Query(t.Context(), Query{SQL: `SELECT tenant_id, n FROM messages ORDER BY n`, Class: ClassBatch, ReadCut: fresher}); err != nil {
		t.Fatal(err)
	}
	checkCuts("fresher explicit cut", len(cluster.shards), fresher)
	rec.reset()
	if _, err := exec.Query(t.Context(), Query{SQL: `SELECT tenant_id, n FROM messages ORDER BY n`, Class: ClassBatch,
		ReadCut: hlc.Timestamp{WallTime: 1}}); err != nil {
		t.Fatal(err)
	}
	checkCuts("older explicit cut", len(cluster.shards), want)
}

func TestProfileReadStalenessValidation(t *testing.T) {
	if MinReadStaleness != raftservice.ClosedTimestampApplyAllowance+hlc.DefaultMaxOffset {
		t.Fatalf("MinReadStaleness = %v", MinReadStaleness)
	}
	stale := Profile{ReadPolicy: shardservice.ReadStale}
	if got := stale.withDefaults(); got.Staleness != DefaultReadStaleness || got.ValidateReadStaleness() != nil {
		t.Fatalf("default staleness = %v (%v)", got.Staleness, got.ValidateReadStaleness())
	}
	for _, staleness := range []time.Duration{-time.Second, time.Millisecond, MinReadStaleness - 1} {
		p := stale
		p.Staleness = staleness
		if err := p.withDefaults().ValidateReadStaleness(); !errors.Is(err, ErrReadStaleness) {
			t.Fatalf("staleness %v validation = %v, want ErrReadStaleness", staleness, err)
		}
		if _, err := p.withDefaults().staleReadCut(hlc.NewClock(nil, 0), hlc.Timestamp{}); !errors.Is(err, ErrReadStaleness) {
			t.Fatalf("staleness %v minted a cut: %v", staleness, err)
		}
	}
	p := stale
	p.Staleness = MinReadStaleness
	if err := p.ValidateReadStaleness(); err != nil {
		t.Fatalf("minimum staleness refused: %v", err)
	}
	// Other policies never consult the bound.
	if err := (Profile{ReadPolicy: shardservice.ReadStrong, Staleness: time.Nanosecond}).ValidateReadStaleness(); err != nil {
		t.Fatal(err)
	}

	// A too-small configured bound fails closed at routing, before any shard.
	cluster := newE2ECluster(t)
	profiles := DefaultProfiles()
	bad := profiles[ClassBatch]
	bad.ReadPolicy, bad.Staleness = shardservice.ReadStale, time.Millisecond
	profiles[ClassBatch] = bad
	rec := newRecordingReadCutTransport(cluster.client)
	exec := NewExecutor(rec, NewCatalogHolder(cluster.snapshot(t, 1)), Options{Profiles: profiles})
	if _, err := exec.Query(t.Context(), Query{SQL: `SELECT tenant_id, n FROM messages ORDER BY n`, Class: ClassBatch}); !errors.Is(err, ErrReadStaleness) {
		t.Fatalf("too-small staleness query err = %v, want ErrReadStaleness", err)
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if len(rec.cutsByShard) != 0 {
		t.Fatal("a too-small staleness reached a shard")
	}
}

func TestExecutorReadSessionCausalReadYourWrites(t *testing.T) {
	cluster := newE2ECluster(t)
	holder := NewCatalogHolder(cluster.snapshot(t, 1))

	profiles := DefaultProfiles()
	sessionProfile := profiles[ClassInteractive]
	sessionProfile.ReadPolicy = shardservice.ReadSession
	profiles[ClassInteractive] = sessionProfile

	exec := NewExecutor(cluster.client, holder, Options{Profiles: profiles})

	// Pick a fresh key belonging to shard 0 and write it via Exec.
	freshKey := cluster.freshKeysForShard(t, cluster.shards[0].id, 1)[0]
	execRes, err := exec.Exec(t.Context(), Query{
		SQL: `INSERT INTO messages (tenant_id, n) VALUES (?, ?)`,
		Params: []shardservice.Param{
			shardservice.StringParam(freshKey),
			shardservice.NumberParam("999"),
		},
		Class: ClassInteractive,
	})
	if err != nil {
		t.Fatalf("Exec INSERT = %v", err)
	}
	if execRes.RowsAffected != 1 {
		t.Fatalf("RowsAffected = %d, want 1", execRes.RowsAffected)
	}

	// ReadSession immediately observes the write and returns a causal ObservedTimestamp.
	q1, err := exec.Query(t.Context(), Query{
		SQL:    `SELECT tenant_id, n FROM messages WHERE tenant_id = ?`,
		Params: []shardservice.Param{shardservice.StringParam(freshKey)},
		Class:  ClassInteractive,
	})
	if err != nil {
		t.Fatalf("ReadSession #1 = %v", err)
	}
	if q1.Rows.Len() != 1 || q1.ObservedTimestamp.IsEmpty() {
		t.Fatalf("ReadSession #1 = (%d rows, obs=%v), want 1 row + non-empty ObservedTimestamp",
			q1.Rows.Len(), q1.ObservedTimestamp)
	}

	// Second ReadSession passing q1.ObservedTimestamp advances monotonically.
	q2, err := exec.Query(t.Context(), Query{
		SQL:     `SELECT tenant_id, n FROM messages WHERE tenant_id = ?`,
		Params:  []shardservice.Param{shardservice.StringParam(freshKey)},
		Class:   ClassInteractive,
		ReadCut: q1.ObservedTimestamp,
	})
	if err != nil {
		t.Fatalf("ReadSession #2 = %v", err)
	}
	if !q1.ObservedTimestamp.Less(q2.ObservedTimestamp) {
		t.Fatalf("ReadSession #2 obs = %v, want strictly > %v", q2.ObservedTimestamp, q1.ObservedTimestamp)
	}
	if !q2.ObservedTimestamp.Less(exec.HLCClock().Peek()) {
		t.Fatalf("gateway HLC = %v, want > %v", exec.HLCClock().Peek(), q2.ObservedTimestamp)
	}
}

func TestExecutorConcurrentScatterReadCutRace(t *testing.T) {
	cluster := newE2ECluster(t)
	holder := NewCatalogHolder(cluster.snapshot(t, 1))
	exec := NewExecutor(cluster.client, holder, Options{})

	var wg sync.WaitGroup
	for range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 5 {
				res, err := exec.Query(t.Context(), Query{
					SQL:   `SELECT tenant_id, n FROM messages ORDER BY n`,
					Class: ClassBatch,
				})
				if err != nil {
					t.Errorf("concurrent scatter Query = %v", err)
					return
				}
				if res.ReadCut.IsEmpty() || res.ObservedTimestamp.IsEmpty() {
					t.Errorf("concurrent scatter missing HLC timestamps: cut=%v obs=%v",
						res.ReadCut, res.ObservedTimestamp)
					return
				}
			}
		}()
	}
	wg.Wait()
}

type mockReadStaleRoundTripper struct {
	route              ReplicatedRoute
	leaderMember       uint64
	followerNotLeader  bool
	unclosedMembers    map[uint64]bool
	readBehindMembers  map[uint64]bool
	observedTS         hlc.Timestamp
	leaderQueryCalls   atomic.Int64
	followerQueryCalls atomic.Int64
	// The fallback's leader barrier and its demand bit, and the policy each
	// query carried, in arrival order.
	barrierCalls atomic.Int64
	demandCalls  atomic.Int64
	policyMu     sync.Mutex
	policies     []shardservice.ReadPolicy
}

func (m *mockReadStaleRoundTripper) stateFor(ep ReplicatedEndpoint) shardservice.ReplicatedMemberState {
	return shardservice.ReplicatedMemberState{
		Fence: shardservice.ReplicatedFence{
			Group:                m.route.Group,
			AllocationGeneration: m.route.AllocationGeneration,
			Command:              m.route.Command,
			MemberID:             ep.Member,
			StoreID:              ep.StoreID,
			NodeIncarnation:      ep.NodeIncarnation,
			Term:                 3,
		},
		LeaderID: m.leaderMember,
		Commit:   10,
		Applied:  10,
	}
}

func (m *mockReadStaleRoundTripper) DoReplicated(
	_ context.Context,
	ep ReplicatedEndpoint,
	req *shardservice.ReplicatedRequest,
) (*shardservice.ReplicatedResponse, error) {
	st := m.stateFor(ep)
	if req.Operation == shardservice.ReplicatedProbe {
		return &shardservice.ReplicatedResponse{
			Kind:     shardservice.ReplicatedHandshake,
			HasState: true,
			State:    st,
		}, nil
	}
	isLeader := ep.Member == m.leaderMember
	if req.Operation == shardservice.ReplicatedReadBarrier || req.Operation == shardservice.ReplicatedReadBarrierStaleDemand {
		m.barrierCalls.Add(1)
		if req.Operation == shardservice.ReplicatedReadBarrierStaleDemand {
			m.demandCalls.Add(1)
		}
		if !isLeader {
			return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedNotLeader, HasState: true, State: st}, nil
		}
		return &shardservice.ReplicatedResponse{
			Kind: shardservice.ReplicatedReadBarrierResult, HasState: true, State: st, ReadApplied: st.Commit,
		}, nil
	}
	policy := shardservice.ReadStale
	if decoded, err := shardservice.DecodeRequest(bytes.NewReader(req.Query)); err == nil {
		policy = decoded.ReadPolicy
	}
	m.policyMu.Lock()
	m.policies = append(m.policies, policy)
	m.policyMu.Unlock()
	if isLeader {
		m.leaderQueryCalls.Add(1)
	} else {
		m.followerQueryCalls.Add(1)
		if m.followerNotLeader {
			return &shardservice.ReplicatedResponse{
				Kind:     shardservice.ReplicatedNotLeader,
				HasState: true,
				State:    st,
			}, nil
		}
	}
	if m.readBehindMembers[ep.Member] {
		return &shardservice.ReplicatedResponse{
			Kind:     shardservice.ReplicatedRefusal,
			Refusal:  shardservice.ReplicatedRefusalReadBehind,
			HasState: true,
			State:    st,
		}, nil
	}
	// Only a closed-timestamp read can be refused as not closed; the
	// fallback's applied-floor and leader legs never consult the watermark.
	if m.unclosedMembers[ep.Member] && policy == shardservice.ReadStale {
		errResp := shardservice.NewErrorResponse(shardservice.ErrorReadCutNotClosed, shardservice.ErrReadCutNotClosed.Error())
		var buf bytes.Buffer
		if err := shardservice.EncodeResponse(&buf, errResp); err != nil {
			return nil, err
		}
		return &shardservice.ReplicatedResponse{
			Kind:        shardservice.ReplicatedQueryResult,
			HasState:    true,
			State:       st,
			ReadApplied: st.Applied,
			Value:       buf.Bytes(),
		}, nil
	}
	resp := shardservice.RowsResponse([]shardservice.Column{{Name: "id", TypeOID: 25}}, colwire.Rows{})
	resp.SetObservedTimestamp(m.observedTS)
	var buf bytes.Buffer
	if err := shardservice.EncodeResponse(&buf, resp); err != nil {
		return nil, err
	}
	return &shardservice.ReplicatedResponse{
		Kind:        shardservice.ReplicatedQueryResult,
		HasState:    true,
		State:       st,
		ReadApplied: st.Applied,
		Value:       buf.Bytes(),
	}, nil
}

func TestReplicatedExecutorReadStaleFollowerRoutingAndLeaderFallback(t *testing.T) {
	var group raftmember.GroupKey
	group.ClusterID[0] = 1
	group.ClusterIncarnation[0] = 2
	group.TopologyRecoveryEpoch = 1
	group.ShardIncarnation[0] = 3
	group.GroupID[0] = 4

	var digest replication.Digest
	digest[0] = 1
	var manifestDigest [32]byte
	manifestDigest[0] = 1
	route := ReplicatedRoute{
		Distribution:         "messages",
		Shard:                "all",
		Group:                group,
		AllocationGeneration: 1,
		Command: raftservice.CommandFence{
			ReplicaSetVersion:      1,
			ActivePolicyGeneration: 1,
			ProtectionEpoch:        1,
			OwnershipEpoch:         1,
			SchemaGeneration:       1,
			RelationManifestDigest: manifestDigest,
			RoutingVersion:         1,
			RouteGeneration:        1,
		},
		RangeIdentity:        digest,
		LineageDigest:        digest,
		ForwardingRuleDigest: digest,
		Replicas: []ReplicatedEndpoint{
			{Member: 1, Node: rafttransport.NodeID{1}, StoreID: [16]byte{1}, NodeIncarnation: 1, NativeEndpoint: "ep-1", Address: "127.0.0.1:1001"},
			{Member: 2, Node: rafttransport.NodeID{2}, StoreID: [16]byte{2}, NodeIncarnation: 1, NativeEndpoint: "ep-2", Address: "127.0.0.1:1002"},
			{Member: 3, Node: rafttransport.NodeID{3}, StoreID: [16]byte{3}, NodeIncarnation: 1, NativeEndpoint: "ep-3", Address: "127.0.0.1:1003"},
		},
	}

	ts := hlc.Timestamp{WallTime: 1_700_000_000_000_000_000, Logical: 7}
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	req := &shardservice.ShardRequest{
		Authority:            authority,
		SQL:                  `SELECT 1`,
		Distribution:         route.Distribution,
		Shard:                route.Shard,
		AllocationGeneration: distribution.ShardAllocationGeneration(route.AllocationGeneration),
		RoutingVersion:       distribution.RoutingVersion(route.Command.RoutingVersion),
		OwnershipEpoch:       distribution.OwnershipEpoch(route.Command.OwnershipEpoch),
		ReadPolicy:           shardservice.ReadStale,
		ReadCut:              ts,
		ExecutionMode:        shardservice.ExecutionReadOnly,
		MaxRows:              10,
		MaxResultBytes:       shardservice.MaxReplicatedSQLResultBytes,
	}

	t.Run("FollowerServesDirectlyWithoutLeader", func(t *testing.T) {
		rt := &mockReadStaleRoundTripper{
			route:        route,
			leaderMember: 1,
			observedTS:   ts,
		}
		re, err := NewReplicatedExecutor(rt, 3, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := re.QuerySQLDirect(t.Context(), route, req, nil)
		if err != nil {
			t.Fatalf("QuerySQLDirect(ReadStale) = %v", err)
		}
		if !resp.ObservedTimestamp().Equal(ts) {
			t.Fatalf("ObservedTimestamp = %v, want %v", resp.ObservedTimestamp(), ts)
		}
		if rt.followerQueryCalls.Load() != 1 || rt.leaderQueryCalls.Load() != 0 {
			t.Fatalf("calls: follower=%d leader=%d, want 1/0",
				rt.followerQueryCalls.Load(), rt.leaderQueryCalls.Load())
		}
	})

	t.Run("FollowerNotLeaderFallsBackToLeader", func(t *testing.T) {
		rt := &mockReadStaleRoundTripper{
			route:             route,
			leaderMember:      1,
			followerNotLeader: true,
			observedTS:        ts,
		}
		re, err := NewReplicatedExecutor(rt, 3, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := re.QuerySQLDirect(t.Context(), route, req, nil)
		if err != nil {
			t.Fatalf("QuerySQLDirect(ReadStale fallback) = %v", err)
		}
		if !resp.ObservedTimestamp().Equal(ts) {
			t.Fatalf("ObservedTimestamp = %v, want %v", resp.ObservedTimestamp(), ts)
		}
		if rt.followerQueryCalls.Load() != 1 || rt.leaderQueryCalls.Load() != 1 {
			t.Fatalf("calls: follower=%d leader=%d, want 1/1",
				rt.followerQueryCalls.Load(), rt.leaderQueryCalls.Load())
		}
	})

	t.Run("LaggingFollowerReadCutNotClosedTriesHealthyFollower", func(t *testing.T) {
		rt := &mockReadStaleRoundTripper{
			route:           route,
			leaderMember:    1,
			unclosedMembers: map[uint64]bool{2: true},
			observedTS:      ts,
		}
		re, err := NewReplicatedExecutor(rt, 3, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := re.QuerySQLDirect(t.Context(), route, req, nil)
		if err != nil {
			t.Fatalf("QuerySQLDirect(ReadStale lagging follower) = %v", err)
		}
		if !resp.ObservedTimestamp().Equal(ts) {
			t.Fatalf("ObservedTimestamp = %v, want %v", resp.ObservedTimestamp(), ts)
		}
		if rt.followerQueryCalls.Load() != 2 || rt.leaderQueryCalls.Load() != 0 {
			t.Fatalf("calls: follower=%d leader=%d, want 2/0",
				rt.followerQueryCalls.Load(), rt.leaderQueryCalls.Load())
		}
	})

	t.Run("LaggingFollowerReadBehindTriesHealthyFollower", func(t *testing.T) {
		rt := &mockReadStaleRoundTripper{
			route:             route,
			leaderMember:      1,
			readBehindMembers: map[uint64]bool{2: true},
			observedTS:        ts,
		}
		re, err := NewReplicatedExecutor(rt, 3, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := re.QuerySQLDirect(t.Context(), route, req, nil)
		if err != nil {
			t.Fatalf("QuerySQLDirect(ReadStale read-behind follower) = %v", err)
		}
		if !resp.ObservedTimestamp().Equal(ts) {
			t.Fatalf("ObservedTimestamp = %v, want %v", resp.ObservedTimestamp(), ts)
		}
		if rt.followerQueryCalls.Load() != 2 || rt.leaderQueryCalls.Load() != 0 {
			t.Fatalf("calls: follower=%d leader=%d, want 2/0",
				rt.followerQueryCalls.Load(), rt.leaderQueryCalls.Load())
		}
	})

	// The last follower candidate has not closed the cut: the read is re-run
	// through the two-leg path whose barrier carries the stale-read demand,
	// and an applied-floor follower serves it. The request shell keeps the
	// caller's policy afterwards.
	t.Run("AllFollowersUnclosedFallBackThroughDemandBarrier", func(t *testing.T) {
		rt := &mockReadStaleRoundTripper{
			route:           route,
			leaderMember:    1,
			unclosedMembers: map[uint64]bool{2: true, 3: true},
			observedTS:      ts,
		}
		re, err := NewReplicatedExecutor(rt, 3, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := re.QuerySQLDirect(t.Context(), route, req, nil)
		if err != nil {
			t.Fatalf("QuerySQLDirect(ReadStale all followers unclosed) = %v", err)
		}
		if !resp.ObservedTimestamp().Equal(ts) {
			t.Fatalf("ObservedTimestamp = %v, want %v", resp.ObservedTimestamp(), ts)
		}
		if rt.demandCalls.Load() != 1 || rt.barrierCalls.Load() != 1 || rt.leaderQueryCalls.Load() != 0 {
			t.Fatalf("fallback barrier=%d demand=%d leader queries=%d, want 1/1/0",
				rt.barrierCalls.Load(), rt.demandCalls.Load(), rt.leaderQueryCalls.Load())
		}
		if got := rt.policies; len(got) != 3 || got[0] != shardservice.ReadStale || got[1] != shardservice.ReadStale ||
			got[2] != shardservice.ReadFollower {
			t.Fatalf("policies = %v, want two stale attempts then one applied-floor leg", got)
		}
		if req.ReadPolicy != shardservice.ReadStale || req.ReadAppliedFloor != 0 {
			t.Fatalf("fallback leaked policy=%s floor=%d into the caller's request", req.ReadPolicy, req.ReadAppliedFloor)
		}
	})

	// A not-closed answer from the leader replica itself (reached after the
	// follower refused leadership) is never surfaced either.
	t.Run("LeaderReplicaUnclosedNeverSurfacesNotClosed", func(t *testing.T) {
		rt := &mockReadStaleRoundTripper{
			route:             route,
			leaderMember:      1,
			followerNotLeader: true,
			unclosedMembers:   map[uint64]bool{1: true, 2: true, 3: true},
			observedTS:        ts,
		}
		re, err := NewReplicatedExecutor(rt, 3, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := re.QuerySQLDirect(t.Context(), route, req, nil); err != nil {
			t.Fatalf("QuerySQLDirect(leader unclosed) = %v, want a leader-served result", err)
		}
		if rt.demandCalls.Load() != 1 {
			t.Fatalf("demand barriers = %d, want 1", rt.demandCalls.Load())
		}
		rt.policyMu.Lock()
		last := rt.policies[len(rt.policies)-1]
		rt.policyMu.Unlock()
		if last != shardservice.ReadStrong {
			t.Fatalf("final leg policy = %s, want the leader's linearizable read", last)
		}
	})

	// Follower lag on the last attempt falls back the same way.
	t.Run("AllFollowersReadBehindFallBack", func(t *testing.T) {
		rt := &mockReadStaleRoundTripper{
			route:             route,
			leaderMember:      1,
			readBehindMembers: map[uint64]bool{2: true, 3: true},
			observedTS:        ts,
		}
		re, err := NewReplicatedExecutor(rt, 2, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := re.QuerySQLDirect(t.Context(), route, req, nil); err != nil {
			t.Fatalf("QuerySQLDirect(all read-behind) = %v", err)
		}
		if rt.demandCalls.Load() != 1 || rt.leaderQueryCalls.Load() != 1 {
			t.Fatalf("demand=%d leader=%d, want 1/1", rt.demandCalls.Load(), rt.leaderQueryCalls.Load())
		}
	})
}

func TestQueryReadCutJSONOmitZero(t *testing.T) {
	codecs := []struct {
		name      string
		marshal   func(*Query) ([]byte, error)
		unmarshal func([]byte, *Query) error
	}{
		{"encoding/json", func(q *Query) ([]byte, error) { return json.Marshal(q) }, func(b []byte, q *Query) error { return json.Unmarshal(b, q) }},
		{"vibejson", vibejson.Marshal[Query], vibejson.Unmarshal[Query]},
	}

	for _, codec := range codecs {
		t.Run(codec.name, func(t *testing.T) {
			zero := Query{SQL: "SELECT 1", Class: ClassBatch}
			rawZero, err := codec.marshal(&zero)
			if err != nil {
				t.Fatalf("marshal zero ReadCut: %v", err)
			}
			if bytes.Contains(rawZero, []byte(`"ReadCut"`)) {
				t.Fatalf("zero ReadCut must be omitted from JSON, got %s", rawZero)
			}
			var decodedZero Query
			if err := codec.unmarshal(rawZero, &decodedZero); err != nil {
				t.Fatalf("unmarshal zero ReadCut: %v", err)
			}
			if !decodedZero.ReadCut.IsEmpty() {
				t.Fatalf("decoded zero ReadCut = %+v, want zero", decodedZero.ReadCut)
			}

			for _, ts := range []hlc.Timestamp{
				{WallTime: 1_700_000_000_123_456_789, Logical: 0},
				{WallTime: 0, Logical: 1},
				{WallTime: 1_700_000_000_123_456_789, Logical: 42},
			} {
				withCut := Query{SQL: "SELECT 1", Class: ClassBatch, ReadCut: ts}
				raw, err := codec.marshal(&withCut)
				if err != nil {
					t.Fatalf("marshal ReadCut=%+v: %v", ts, err)
				}
				if !bytes.Contains(raw, []byte(`"ReadCut"`)) {
					t.Fatalf("non-zero ReadCut=%+v omitted from JSON: %s", ts, raw)
				}
				var decoded Query
				if err := codec.unmarshal(raw, &decoded); err != nil {
					t.Fatalf("unmarshal ReadCut=%+v: %v", ts, err)
				}
				if !decoded.ReadCut.Equal(ts) {
					t.Fatalf("decoded ReadCut = %+v, want %+v", decoded.ReadCut, ts)
				}
			}
		})
	}
}
