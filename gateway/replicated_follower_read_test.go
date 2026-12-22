package gateway

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
	"github.com/thesyncim/vibedb/shardservice/shardtest"
)

// followerLegMode selects how the fake follower answers a ReadFollower leg.
type followerLegMode uint8

const (
	followerServes followerLegMode = iota
	followerBehind
	followerUnreachable
	followerHangs
	followerTermMovesOnce
)

type followerReadQuery struct {
	member uint64
	policy shardservice.ReadPolicy
	floor  uint64
	budget time.Duration
	term   uint64
	cut    hlc.Timestamp
}

// followerReadTestTransport is one RF3 group whose leader returns a fixed
// barrier floor and whose followers answer ReadFollower legs per mode.
type followerReadTestTransport struct {
	mu                 sync.Mutex
	route              ReplicatedRoute
	leader             uint64
	floor              uint64
	terms              map[uint64]uint64
	mode               followerLegMode
	barrierMovesLeader uint64
	barriers           []uint64
	barrierGroups      []raftmember.GroupKey
	routes             map[raftmember.GroupKey]ReplicatedRoute
	queries            []followerReadQuery
	// value, when set, is the JSON cell every replica answers, so callers
	// can compare rows across policies and identify the serving leg only
	// through queries.
	value string
	// staleNotClosed makes every replica refuse a ReadStale leg as not
	// closed, so the read takes the stale fallback's barrier and follower leg.
	staleNotClosed bool
	// staleHistoryLost makes every replica refuse a ReadStale leg as below
	// its retained AS OF history.
	staleHistoryLost bool
	// barrierDelay delays every leader barrier answer.
	barrierDelay time.Duration
	// queryRefusal, when set, refuses every query leg with that class.
	queryRefusal shardservice.ReplicatedRefusalCode
	// strongNeedsLeader makes a member that is not the current leader answer
	// a strong query leg with NotLeader, as a deposed leader does.
	strongNeedsLeader bool
}

func (c *followerReadTestTransport) state(member uint64, applied uint64) shardservice.ReplicatedMemberState {
	return c.groupState(c.route, member, applied)
}

func (c *followerReadTestTransport) groupState(route ReplicatedRoute, member uint64, applied uint64) shardservice.ReplicatedMemberState {
	endpoint, _ := replicatedCandidateByMember(route, member)
	term := c.terms[member]
	if term == 0 {
		term = 3
	}
	commit := max(applied, c.floor)
	return shardservice.ReplicatedMemberState{
		Fence: shardservice.ReplicatedFence{Group: route.Group, AllocationGeneration: route.AllocationGeneration,
			Command: route.Command, MemberID: member, StoreID: endpoint.StoreID,
			NodeIncarnation: endpoint.NodeIncarnation, Term: term},
		LeaderID: c.leader, Commit: commit, Applied: applied, CheckpointApplied: 1,
	}
}

func replicatedCandidateByMember(route ReplicatedRoute, member uint64) (ReplicatedEndpoint, bool) {
	for _, replica := range route.Replicas {
		if replica.Member == member {
			return replica, true
		}
	}
	return ReplicatedEndpoint{}, false
}

func (c *followerReadTestTransport) DoReplicated(ctx context.Context, endpoint ReplicatedEndpoint, req *shardservice.ReplicatedRequest) (*shardservice.ReplicatedResponse, error) {
	c.mu.Lock()
	if route, ok := c.routes[req.Fence.Group]; ok {
		c.route = route
	}
	member := endpoint.Member
	switch req.Operation {
	case shardservice.ReplicatedProbe:
		state := c.state(member, 5)
		c.mu.Unlock()
		return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedHandshake, HasState: true, State: state}, nil
	case shardservice.ReplicatedReadBarrier, shardservice.ReplicatedReadBarrierStaleDemand:
		if delay := c.barrierDelay; delay > 0 {
			c.mu.Unlock()
			select {
			case <-time.After(delay):
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			c.mu.Lock()
		}
		c.barriers = append(c.barriers, member)
		c.barrierGroups = append(c.barrierGroups, req.Fence.Group)
		if c.leader == 0 || member != c.leader || req.Capability != serviceauthz.CapabilityDataRead {
			state := c.state(member, 5)
			c.mu.Unlock()
			return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedNotLeader, HasState: true, State: state}, nil
		}
		if c.barrierMovesLeader != 0 {
			// Leadership moves while the barrier is in flight.
			c.leader, c.barrierMovesLeader = c.barrierMovesLeader, 0
			c.terms = map[uint64]uint64{1: 4, 2: 4, 3: 4}
			state := c.state(member, 5)
			c.mu.Unlock()
			return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedNotLeader, HasState: true, State: state}, nil
		}
		state := c.state(member, 5)
		state.Fence = req.Fence
		c.mu.Unlock()
		return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedReadBarrierResult, HasState: true,
			State: state, ReadApplied: c.floor}, nil
	case shardservice.ReplicatedQueryLeader:
		if c.strongNeedsLeader && member != c.leader {
			state := c.state(member, 5)
			c.mu.Unlock()
			return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedNotLeader, HasState: true, State: state}, nil
		}
		if c.queryRefusal != shardservice.ReplicatedRefusalNone {
			state := c.state(member, 5)
			c.mu.Unlock()
			return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedRefusal, HasState: true,
				State: state, Refusal: c.queryRefusal}, nil
		}
	default:
		c.mu.Unlock()
		return nil, ErrReplicatedRoute
	}
	inner, err := shardservice.DecodeRequest(bytes.NewReader(req.Query))
	if err != nil {
		c.mu.Unlock()
		return nil, err
	}
	c.queries = append(c.queries, followerReadQuery{member: member, policy: inner.ReadPolicy,
		floor: inner.ReadAppliedFloor, budget: inner.Deadline, term: req.Fence.Term, cut: inner.ReadCut})
	value := `"leader"`
	applied := uint64(30)
	if inner.ReadPolicy == shardservice.ReadStale && (c.staleNotClosed || c.staleHistoryLost) {
		state := c.state(member, 5)
		state.Fence.Term = req.Fence.Term
		c.mu.Unlock()
		kind, message := shardservice.ErrorReadCutNotClosed, shardservice.ErrReadCutNotClosed.Error()
		if c.staleHistoryLost {
			kind, message = shardservice.ErrorReadHistoryUnavailable, "replicatedstate: as-of history unavailable: 1,0 is below the window floor 9,0"
		}
		var encoded bytes.Buffer
		if err := shardservice.EncodeResponse(&encoded, shardservice.NewErrorResponse(kind, message)); err != nil {
			return nil, err
		}
		return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedQueryResult, HasState: true,
			State: state, ReadApplied: 5, Value: encoded.Bytes()}, nil
	}
	if member != c.leader && inner.ReadPolicy == shardservice.ReadStale {
		// A closed cut is served from the follower's applied state.
		value, applied = `"follower"`, 5
	} else if member != c.leader {
		if inner.ReadPolicy != shardservice.ReadFollower {
			state := c.state(member, 5)
			c.mu.Unlock()
			return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedNotLeader, HasState: true, State: state}, nil
		}
		switch c.mode {
		case followerBehind:
			state := c.state(member, 5)
			c.mu.Unlock()
			return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedRefusal,
				Refusal: shardservice.ReplicatedRefusalReadBehind, HasState: true, State: state}, nil
		case followerUnreachable:
			c.mu.Unlock()
			return nil, io.ErrUnexpectedEOF
		case followerHangs:
			c.mu.Unlock()
			<-ctx.Done()
			return nil, ctx.Err()
		case followerTermMovesOnce:
			c.mode = followerServes
			c.terms = map[uint64]uint64{member: 4}
			state := c.state(member, 5)
			c.mu.Unlock()
			return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedNotLeader, HasState: true, State: state}, nil
		}
		value, applied = `"follower"`, inner.ReadAppliedFloor
	}
	if c.value != "" {
		value = c.value
	}
	state := c.state(member, applied)
	state.Fence.Term = req.Fence.Term
	c.mu.Unlock()
	var encoded bytes.Buffer
	if err := shardservice.EncodeResponse(&encoded, shardservice.RowsResponse(
		[]shardservice.Column{{Name: "id", TypeOID: 114}}, rowsOfJSON([][]shardservice.Cell{{{Bytes: []byte(value)}}}),
	)); err != nil {
		return nil, err
	}
	return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedQueryResult, HasState: true,
		State: state, ReadApplied: applied, Value: encoded.Bytes()}, nil
}

func newFollowerReadTestExecutor(t testing.TB, attemptTimeout time.Duration) (*ReplicatedExecutor, *followerReadTestTransport) {
	t.Helper()
	config, endpoints, descriptor, profile := testReplicatedTableInput(t)
	snapshot, err := NewSnapshotWithReplicatedTableMetadata(config, endpoints, 5, nil, nil,
		[]ReplicatedShardDescriptor{descriptor}, []ReplicatedTableProfile{profile})
	if err != nil {
		t.Fatal(err)
	}
	route, ok := snapshot.ResolveReplicatedRoute("data", "all", nil)
	if !ok {
		t.Fatal("missing route")
	}
	client := &followerReadTestTransport{route: route, leader: 2, floor: 17}
	executor, err := NewReplicatedExecutor(client, 3, attemptTimeout)
	if err != nil {
		t.Fatal(err)
	}
	return executor, client
}

func followerReadTestRequest(route ReplicatedRoute) *shardservice.ShardRequest {
	return &shardservice.ShardRequest{
		SQL: `SELECT id FROM messages`, Distribution: route.Distribution, Shard: route.Shard,
		AllocationGeneration: distribution.ShardAllocationGeneration(route.AllocationGeneration),
		RoutingVersion:       distribution.RoutingVersion(route.Command.RoutingVersion),
		OwnershipEpoch:       distribution.OwnershipEpoch(route.Command.OwnershipEpoch),
		ReadPolicy:           shardservice.ReadFollower, ExecutionMode: shardservice.ExecutionReadOnly,
		Deadline: 2 * time.Second, MaxRows: 10, MaxResultBytes: 4096,
	}
}

func followerReadContext(t testing.TB) context.Context {
	t.Helper()
	ctx, err := serviceauthz.WithAuthority(t.Context(), serviceauthz.Authority{Node: [16]byte{0x71}, Generation: 1})
	if err != nil {
		t.Fatal(err)
	}
	return ctx
}

func TestReplicatedFollowerReadTwoLegs(t *testing.T) {
	executor, client := newFollowerReadTestExecutor(t, time.Second)
	req := followerReadTestRequest(client.route)
	result, err := executor.QuerySQLDirect(followerReadContext(t), client.route, req, nil)
	if err != nil || result == nil || result.Rows.Len() != 1 || string(shardtest.JSONRow(&result.Rows, 0)[0].Bytes) != `"follower"` {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	client.mu.Lock()
	defer client.mu.Unlock()
	if len(client.barriers) != 1 || client.barriers[0] != client.leader {
		t.Fatalf("barriers=%v, want one on the leader", client.barriers)
	}
	if len(client.queries) != 1 {
		t.Fatalf("queries=%+v, want only the follower leg", client.queries)
	}
	query := client.queries[0]
	if query.member == client.leader || query.policy != shardservice.ReadFollower || query.floor != client.floor ||
		query.budget <= 0 || query.budget > time.Second {
		t.Fatalf("follower leg=%+v, want the barrier floor under a sub-deadline", query)
	}
	// The plan-owned request is restored and never retains a floor.
	if req.ReadPolicy != shardservice.ReadFollower || req.ReadAppliedFloor != 0 || req.Deadline != 2*time.Second {
		t.Fatalf("request not restored: policy=%s floor=%d deadline=%s", req.ReadPolicy, req.ReadAppliedFloor, req.Deadline)
	}
}

func TestReplicatedFollowerReadFallsBackToLeader(t *testing.T) {
	for name, mode := range map[string]followerLegMode{
		"read-behind": followerBehind, "unreachable": followerUnreachable, "sub-deadline": followerHangs,
	} {
		t.Run(name, func(t *testing.T) {
			executor, client := newFollowerReadTestExecutor(t, 200*time.Millisecond)
			client.mode = mode
			ctx, cancel := context.WithTimeout(followerReadContext(t), 10*time.Second)
			defer cancel()
			result, err := executor.QuerySQLDirect(ctx, client.route, followerReadTestRequest(client.route), nil)
			// A follower-lag condition is never surfaced while a leader answers.
			if err != nil || result == nil || result.Rows.Len() != 1 || string(shardtest.JSONRow(&result.Rows, 0)[0].Bytes) != `"leader"` {
				t.Fatalf("result=%+v err=%v, want the leader's read", result, err)
			}
			client.mu.Lock()
			defer client.mu.Unlock()
			last := client.queries[len(client.queries)-1]
			if len(client.queries) != 2 || client.queries[0].policy != shardservice.ReadFollower ||
				last.member != client.leader || last.policy != shardservice.ReadStrong || last.floor != 0 {
				t.Fatalf("queries=%+v, want one follower leg then a strong leader read", client.queries)
			}
			if mode == followerHangs && client.queries[0].budget > 200*time.Millisecond {
				t.Fatalf("follower leg budget=%s exceeds the attempt bound", client.queries[0].budget)
			}
		})
	}
}

// TestReplicatedReadServingCounters proves each replica-read outcome moves
// exactly its own counter, once per successful target-group read.
func TestReplicatedReadServingCounters(t *testing.T) {
	for _, testCase := range []struct {
		name           string
		policy         shardservice.ReadPolicy
		mode           followerLegMode
		staleNotClosed bool
		want           ReplicatedReadServingSnapshot
	}{
		{name: "follower-by-follower", policy: shardservice.ReadFollower,
			want: ReplicatedReadServingSnapshot{FollowerServedFollower: 1}},
		{name: "follower-by-leader", policy: shardservice.ReadFollower, mode: followerBehind,
			want: ReplicatedReadServingSnapshot{FollowerServedLeader: 1}},
		{name: "stale-closed-on-follower", policy: shardservice.ReadStale,
			want: ReplicatedReadServingSnapshot{StaleFollowerClosed: 1}},
		{name: "stale-not-closed-fallback", policy: shardservice.ReadStale, staleNotClosed: true,
			want: ReplicatedReadServingSnapshot{StaleLeaderFallback: 1}},
		{name: "stale-not-closed-fallback-to-leader", policy: shardservice.ReadStale, staleNotClosed: true, mode: followerBehind,
			want: ReplicatedReadServingSnapshot{StaleLeaderFallback: 1}},
		{name: "strong-uncounted", policy: shardservice.ReadStrong},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			executor, client := newFollowerReadTestExecutor(t, 200*time.Millisecond)
			client.mode, client.staleNotClosed = testCase.mode, testCase.staleNotClosed
			req := followerReadTestRequest(client.route)
			req.ReadPolicy = testCase.policy
			if testCase.policy == shardservice.ReadStale {
				req.ReadCut = hlc.Timestamp{WallTime: 1}
			}
			ctx, cancel := context.WithTimeout(followerReadContext(t), 10*time.Second)
			defer cancel()
			if result, err := executor.QuerySQLDirect(ctx, client.route, req, nil); err != nil || result == nil {
				t.Fatalf("result=%+v err=%v", result, err)
			}
			if got := executor.ReadServingSnapshot(); got != testCase.want {
				t.Fatalf("counters=%+v, want %+v", got, testCase.want)
			}
		})
	}
	// A failed read counts nothing.
	executor, client := newFollowerReadTestExecutor(t, time.Second)
	client.leader = 0
	if _, err := executor.QuerySQLDirect(followerReadContext(t), client.route, followerReadTestRequest(client.route), nil); err == nil {
		t.Fatal("leaderless follower read succeeded")
	}
	if got := executor.ReadServingSnapshot(); got != (ReplicatedReadServingSnapshot{}) {
		t.Fatalf("failed read moved counters %+v", got)
	}
	if got := (*ReplicatedExecutor)(nil).ReadServingSnapshot(); got != (ReplicatedReadServingSnapshot{}) {
		t.Fatalf("nil executor counters %+v", got)
	}
}

func TestReplicatedFollowerReadRetriesMovedFollowerTermWithSameFloor(t *testing.T) {
	executor, client := newFollowerReadTestExecutor(t, time.Second)
	client.mode = followerTermMovesOnce
	result, err := executor.QuerySQLDirect(followerReadContext(t), client.route, followerReadTestRequest(client.route), nil)
	if err != nil || result == nil || string(shardtest.JSONRow(&result.Rows, 0)[0].Bytes) != `"follower"` {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	client.mu.Lock()
	defer client.mu.Unlock()
	if len(client.barriers) != 1 || len(client.queries) != 2 ||
		client.queries[0].member != client.queries[1].member ||
		client.queries[0].floor != client.floor || client.queries[1].floor != client.floor ||
		client.queries[0].term == client.queries[1].term {
		t.Fatalf("barriers=%v queries=%+v, want one barrier and a same-floor retry under the new term",
			client.barriers, client.queries)
	}
}

func TestReplicatedFollowerReadBarrierFailureMapping(t *testing.T) {
	t.Run("leader-change-during-barrier", func(t *testing.T) {
		executor, client := newFollowerReadTestExecutor(t, time.Second)
		client.barrierMovesLeader = 3
		result, err := executor.QuerySQLDirect(followerReadContext(t), client.route, followerReadTestRequest(client.route), nil)
		if err != nil || result == nil || string(shardtest.JSONRow(&result.Rows, 0)[0].Bytes) != `"follower"` {
			t.Fatalf("result=%+v err=%v", result, err)
		}
		client.mu.Lock()
		defer client.mu.Unlock()
		if len(client.barriers) != 2 || client.barriers[0] != 2 || client.barriers[1] != 3 {
			t.Fatalf("barriers=%v, want rediscovery onto the new leader", client.barriers)
		}
		if len(client.queries) != 1 || client.queries[0].member == 3 {
			t.Fatalf("queries=%+v, want a follower of the new leader", client.queries)
		}
	})
	t.Run("no-leader", func(t *testing.T) {
		executor, client := newFollowerReadTestExecutor(t, 50*time.Millisecond)
		client.leader = 0
		_, err := executor.QuerySQLDirect(followerReadContext(t), client.route, followerReadTestRequest(client.route), nil)
		if !errors.Is(err, ErrReplicatedLeader) {
			t.Fatalf("no-leader err=%v, want retryable ErrReplicatedLeader", err)
		}
		client.mu.Lock()
		defer client.mu.Unlock()
		if len(client.queries) != 0 {
			t.Fatalf("queries=%+v, want no data leg without a barrier", client.queries)
		}
	})
	t.Run("caller-supplied-floor", func(t *testing.T) {
		executor, client := newFollowerReadTestExecutor(t, time.Second)
		req := followerReadTestRequest(client.route)
		req.ReadAppliedFloor = 99
		if _, err := executor.QuerySQLDirect(followerReadContext(t), client.route, req, nil); !errors.Is(err, ErrReplicatedRoute) {
			t.Fatalf("stale floor err=%v, want ErrReplicatedRoute", err)
		}
		client.mu.Lock()
		defer client.mu.Unlock()
		if len(client.barriers) != 0 || len(client.queries) != 0 {
			t.Fatalf("a caller floor reached the wire: barriers=%v queries=%+v", client.barriers, client.queries)
		}
	})
}

// encodingShardTransport is a single-copy transport: like the real client it
// must encode every request before any shard sees it.
type encodingShardTransport struct{ calls int }

func (c *encodingShardTransport) Do(_ context.Context, _ string, req *shardservice.ShardRequest) (*shardservice.ShardResponse, error) {
	c.calls++
	if _, err := shardservice.EncodeRequestBytes(req); err != nil {
		return nil, err
	}
	return shardservice.RowsResponse([]shardservice.Column{{Name: "id", TypeOID: 114}},
		rowsOfJSON([][]shardservice.Cell{{{Bytes: []byte(`"unfenced"`)}}})), nil
}

func (c *encodingShardTransport) DoBatches(ctx context.Context, address string, req *shardservice.ShardRequest, consume func(*shardservice.ShardResponse) error) error {
	resp, err := c.Do(ctx, address, req)
	if err != nil {
		return err
	}
	return consume(resp)
}

func followerProfiles() map[OperationClass]Profile {
	profiles := DefaultProfiles()
	for class, profile := range profiles {
		profile.ReadPolicy = shardservice.ReadFollower
		profiles[class] = profile
	}
	return profiles
}

// newTwoGroupFollowerReadExecutor routes messages across two RF3 groups served
// by one followerReadTestTransport.
func newTwoGroupFollowerReadExecutor(t testing.TB, profiles map[OperationClass]Profile) (*Executor, *Snapshot, *followerReadTestTransport) {
	t.Helper()
	config, endpoints, descriptor, profile := testReplicatedTableInput(t)
	boundary := distribution.KeyspacePoint{0x80}
	manifest, err := distribution.NewManifest("data", 3, []distribution.Shard{
		{ID: "left", AllocationGeneration: 1, Epoch: 7, Leaders: []distribution.EndpointID{"peer-a", "peer-b", "peer-c"}, Range: distribution.KeyRange{End: distribution.KeyspaceEnd{Point: boundary}}},
		{ID: "right", AllocationGeneration: 2, Epoch: 7, Leaders: []distribution.EndpointID{"peer-a", "peer-b", "peer-c"}, Range: distribution.KeyRange{Start: boundary, End: distribution.KeyspaceEnd{Max: true}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	config.Manifests = []*distribution.Manifest{manifest}
	left, right := descriptor, descriptor
	left.Shard, right.Shard, right.AllocationGeneration = "left", "right", 2
	right.Group.GroupID[0]++
	right.Group.ShardIncarnation[0]++
	snapshot, err := NewSnapshotWithReplicatedTableMetadata(config, endpoints, 5, nil, nil,
		[]ReplicatedShardDescriptor{left, right}, []ReplicatedTableProfile{profile})
	if err != nil {
		t.Fatal(err)
	}
	client := &followerReadTestTransport{leader: 2, floor: 17, routes: make(map[raftmember.GroupKey]ReplicatedRoute)}
	for _, id := range []distribution.ShardID{"left", "right"} {
		route, ok := snapshot.ResolveReplicatedRoute("data", id, nil)
		if !ok {
			t.Fatal("missing route")
		}
		client.routes[route.Group] = route
	}
	native, err := NewReplicatedExecutor(client, 3, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	executor := NewExecutor(&ReplicatedSQLTransport{Executor: native}, NewCatalogHolder(snapshot),
		Options{Profiles: profiles})
	return executor, snapshot, client
}

func TestExecutorReadFollowerProfileThroughQuery(t *testing.T) {
	executor, snapshot, client := newTwoGroupFollowerReadExecutor(t, followerProfiles())
	ctx := followerReadContext(t)

	for _, test := range []struct {
		sql     string
		targets int
	}{
		{`SELECT id FROM messages WHERE id = 'a'`, 1},
		{`SELECT id FROM messages ORDER BY id DESC LIMIT 1`, 2},
	} {
		client.mu.Lock()
		client.barriers, client.barrierGroups, client.queries = nil, nil, nil
		client.mu.Unlock()
		result, err := executor.Query(ctx, Query{SQL: test.sql, Class: ClassBatch})
		if err != nil || result.Rows.Len() != 1 || string(shardtest.JSONRow(&result.Rows, 0)[0].Bytes) != `"follower"` {
			t.Fatalf("%s: result=%+v err=%v", test.sql, result, err)
		}
		client.mu.Lock()
		groups := map[raftmember.GroupKey]bool{}
		for _, group := range client.barrierGroups {
			groups[group] = true
		}
		if len(client.barriers) != test.targets || len(groups) != test.targets || len(client.queries) != test.targets {
			t.Fatalf("%s: barriers=%v groups=%d queries=%+v, want one barrier and one follower leg per group",
				test.sql, client.barriers, len(groups), client.queries)
		}
		for _, query := range client.queries {
			if query.policy != shardservice.ReadFollower || query.floor != client.floor || query.member == client.leader {
				t.Fatalf("%s: leg=%+v", test.sql, query)
			}
		}
		client.mu.Unlock()
	}

	// A single-copy transport has no barrier: the request fails closed before
	// any shard serves it, never as a silent unfenced read.
	legacy := &encodingShardTransport{}
	legacyExecutor := NewExecutor(legacy, NewCatalogHolder(snapshot), Options{Profiles: followerProfiles()})
	if result, err := legacyExecutor.Query(ctx, Query{SQL: `SELECT id FROM messages WHERE id = 'a'`, Class: ClassBatch}); err == nil {
		t.Fatalf("single-copy ReadFollower served %+v", result)
	}
}

func TestProfileMutationReadPolicyKeepsWritesOnTheLeader(t *testing.T) {
	for policy, want := range map[shardservice.ReadPolicy]shardservice.ReadPolicy{
		shardservice.ReadStrong:   shardservice.ReadStrong,
		shardservice.ReadSession:  shardservice.ReadSession,
		shardservice.ReadStale:    shardservice.ReadStale,
		shardservice.ReadFollower: shardservice.ReadStrong,
	} {
		if got := (Profile{ReadPolicy: policy}).mutationReadPolicy(); got != want {
			t.Fatalf("%s mutation policy=%s, want %s", policy, got, want)
		}
	}
}

// TestReplicatedAsOfLostHistoryTriesTheLeaderOnceAndFailsClosed pins the
// gateway side of the lost-history class: a follower's refusal is followed
// by exactly one leg on the leader, whose own window may reach further back,
// and when that refuses too the read fails with ErrReadHistoryUnavailable,
// never the retryable not-closed error or a latest-state fallback.
func TestReplicatedAsOfLostHistoryTriesTheLeaderOnceAndFailsClosed(t *testing.T) {
	executor, client := newFollowerReadTestExecutor(t, time.Second)
	client.staleHistoryLost = true
	req := followerReadTestRequest(client.route)
	req.ReadPolicy, req.ReadAsOf, req.ReadCut = shardservice.ReadStale, true, hlc.Timestamp{WallTime: 1}
	_, err := executor.QuerySQLDirect(followerReadContext(t), client.route, req, nil)
	if !errors.Is(err, ErrReadHistoryUnavailable) || errors.Is(err, ErrReadCutNotClosed) {
		t.Fatalf("lost-history AS OF read = %v, want ErrReadHistoryUnavailable only", err)
	}
	client.mu.Lock()
	defer client.mu.Unlock()
	if len(client.queries) != 2 || client.queries[0].member == client.leader || client.queries[1].member != client.leader {
		t.Fatalf("legs=%+v, want one follower leg then one leader leg", client.queries)
	}
	for _, leg := range client.queries {
		if leg.policy != shardservice.ReadStale {
			t.Fatalf("leg %+v fell back from the AS OF cut", leg)
		}
	}
}
