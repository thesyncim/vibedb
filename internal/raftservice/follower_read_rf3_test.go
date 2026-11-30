package raftservice_test

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

type rf3FollowerReadOwner struct {
	*Owner
	readIndexCalls    atomic.Uint64
	pointReadCalls    atomic.Uint64
	followerReadCalls atomic.Uint64
}

func (o *rf3FollowerReadOwner) ReadLinearizableDataInto(
	ctx context.Context,
	request raftservice.LinearizableDataReadRequest,
	cut *raftservice.LinearizableDataReadCut,
) error {
	o.readIndexCalls.Add(1)
	return o.Owner.ReadLinearizableDataInto(ctx, request, cut)
}

func (o *rf3FollowerReadOwner) ReadLinearizablePointInto(
	ctx context.Context,
	request raftservice.LinearizablePointReadRequest,
	cut *raftservice.LinearizablePointReadCut,
) error {
	o.pointReadCalls.Add(1)
	return o.Owner.ReadLinearizablePointInto(ctx, request, cut)
}

// ReadFollowerData adapts raftservice.Owner.ReadFollowerDataInto to
// shardservice.ReplicatedSQLFollowerReadOwner without touching shardservice/.
func (o *rf3FollowerReadOwner) ReadFollowerData(
	ctx context.Context,
	fence raftservice.ServingFence,
) (*shardservice.ReplicatedFollowerDataCut, error) {
	o.followerReadCalls.Add(1)
	var cut raftservice.LinearizableDataReadCut
	err := o.Owner.ReadFollowerDataInto(ctx, raftservice.FollowerDataReadRequest{
		Fence:      fence,
		Capability: serviceauthz.CapabilityDataRead,
	}, &cut)
	if err != nil {
		return nil, err
	}
	source, ok := cut.Source().(interface {
		NewDataReadSession(context.Context, *replicatedstate.DataReadCut, query.ExecOptions) (*sqldriver.ReplicatedReadSession, error)
	})
	if !ok {
		_ = cut.Close()
		return nil, raftservice.ErrServingFence
	}
	return &shardservice.ReplicatedFollowerDataCut{
		State:  cut.State(),
		Source: source,
		Data:   cut.Data(),
		Close:  cut.Close,
	}, nil
}

func TestRF3LiveFollowerReadsClosedTimestampAndLaggingIsolation(t *testing.T) {
	cluster := newMultiGroupRF3Cluster(t, 1)
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()

	group := cluster.groups[0].key
	if err := cluster.owners[0].Campaign(ctx, group); err != nil {
		t.Fatal(err)
	}
	leader := waitRF3Leader(t, ctx, cluster.owners[:], nil, group)
	waitRF3Applied(t, ctx, cluster.owners[:], nil, group, 2)

	var followers []int
	for m := 0; m < multiGroupRF3Voters; m++ {
		if m != leader {
			followers = append(followers, m)
		}
	}
	if len(followers) != 2 {
		t.Fatalf("expected 2 followers, got %d", len(followers))
	}
	follower1, follower2 := followers[0], followers[1]

	route := cluster.route(0)
	domain := rafttransport.TrustDomain{ClusterID: group.ClusterID, ClusterIncarnation: group.ClusterIncarnation}
	credentials := newPeerServerTestAuthority(t)
	gatewayIdentity := rafttransport.PeerIdentity{TrustDomain: domain, Node: rafttransport.NodeID{92}}
	gatewayTLS := newPeerServerTestTLS(t, credentials, gatewayIdentity)
	actor := serviceauthz.Authority{Node: rafttransport.NodeID{93}, Generation: 1}
	policy, err := serviceauthz.NewPolicy(1, []serviceauthz.Entry{
		{Node: gatewayIdentity.Node, Capabilities: serviceauthz.CapabilityDelegate},
		{Node: actor.Node, Capabilities: serviceauthz.CapabilityDataRead | serviceauthz.CapabilityDataWrite},
	})
	if err != nil {
		t.Fatal(err)
	}
	gate, _ := serviceauthz.NewGate(policy)
	ctx, err = serviceauthz.WithAuthority(ctx, actor)
	if err != nil {
		t.Fatal(err)
	}
	deadline := func() time.Time { return time.Now().Add(3 * time.Second) }
	remote, err := gateway.NewAuthenticatedReplicatedClient(gateway.AuthenticatedReplicatedClientOptions{
		TLS: gatewayTLS, Dial: func(ctx context.Context, address string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "tcp", address)
		},
		HandshakeDeadline: deadline, MaxConnections: 8, MaxPerEndpoint: 4, MaxIdlePerEndpoint: 2,
		MaxWaiters: 8, MaxIdleAge: time.Minute, MaxLifetime: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = remote.Close() })

	var servers [3]*shardservice.ReplicatedServer
	var tlsCfg [3]*shardservice.ReplicatedServerTLS
	var owners [3]*rf3FollowerReadOwner
	var trackers [3]*hlc.ClosedTimestampTracker
	var local *gateway.ReplicatedNodeClient

	for member := range servers {
		tracker := hlc.NewClosedTimestampTracker()
		trackers[member] = tracker
		cluster.owners[member].BindClosedTimestampTracker(tracker)

		owner := &rf3FollowerReadOwner{Owner: cluster.owners[member]}
		owners[member] = owner
		server, err := shardservice.NewReplicatedServer(owner, shardservice.DefaultReplicatedInFlightFrameBytes, 3*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		server.BindClosedTimestampTracker(tracker)
		servers[member] = server
		if err := server.BindAuthorization(gate, nil); err != nil {
			t.Fatal(err)
		}
		if err := server.BindServingAuthority(func(raftservice.ServingState) bool { return true }); err != nil {
			t.Fatal(err)
		}
		storageTLS := newPeerServerTestTLS(t, credentials, rafttransport.PeerIdentity{TrustDomain: domain, Node: route.Replicas[member].Node})
		tlsCfg[member], err = shardservice.NewReplicatedServerTLS(storageTLS, []rafttransport.NodeID{gatewayIdentity.Node})
		if err != nil {
			t.Fatal(err)
		}
		if member == leader {
			local, err = gateway.NewReplicatedNodeClient(tlsCfg[member], gatewayTLS, server, remote)
			if err != nil {
				t.Fatal(err)
			}
		}
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		route.Replicas[member].Address = listener.Addr().String()
		route.Replicas[member].NativeEndpoint = listener.Addr().String()
		serveCtx, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- server.ServeAuthenticated(serveCtx, listener, tlsCfg[member], deadline, 16, 4) }()
		t.Cleanup(func() {
			stop()
			_ = listener.Close()
			select {
			case <-done:
			case <-time.After(3 * time.Second):
				t.Error("native listener did not stop")
			}
		})
	}

	// Commit initial rows ("a", "b") through the leader.
	executor, err := gateway.NewReplicatedExecutor(local, 4, 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	session, err := gateway.NewNativeSession(gateway.NativeSessionOptions{
		Executor: executor, Route: route, Distribution: string(route.Distribution), Shard: string(route.Shard),
		Tenant: []byte("tenant"), ClientID: replication.ID128{0x55}, ProposalCapability: serviceauthz.CapabilityDataWrite,
		Resolver: gateway.BaseRelationResolver{Relation: 1}, MaxRelationBatches: 4, MaxMutations: 8,
		InitialCommandBytes: 512, MaxCommandBytes: 1 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := session.Open(ctx, 2_000_000_000_000_000_000); err != nil {
		t.Fatal(err)
	}
	putDoc := func(id string) {
		t.Helper()
		key, ok := orderedkey.AppendJSONString(nil, []byte(`"`+id+`"`), orderedkey.Ascending)
		if !ok {
			t.Fatal("key encoding")
		}
		if _, err := session.Put(ctx, key, []byte(`{"id":"`+id+`","value":"v-`+id+`"}`)); err != nil {
			t.Fatalf("put %s: %v", id, err)
		}
	}
	putDoc("a")
	putDoc("b")

	leaderState1, err := cluster.owners[leader].Probe(ctx, group)
	if err != nil {
		t.Fatal(err)
	}
	applied1 := leaderState1.Status.Applied
	waitRF3Applied(t, ctx, cluster.owners[:], nil, group, applied1)

	makeFollowerCall := func(member int, sql string, policy shardservice.ReadPolicy, cut hlc.Timestamp) shardservice.ReplicatedCall {
		t.Helper()
		st, err := cluster.owners[member].Probe(ctx, group)
		if err != nil {
			t.Fatal(err)
		}
		f := st.Fence()
		return shardservice.ReplicatedCall{
			Request: shardservice.ReplicatedRequest{
				Operation:     shardservice.ReplicatedQueryLeader,
				Authority:     actor,
				Capability:    serviceauthz.CapabilityDataRead,
				Fence:         shardservice.ReplicatedFence{Group: f.Group, AllocationGeneration: f.AllocationGeneration, Command: f.Command, MemberID: f.MemberID, StoreID: f.StoreID, NodeIncarnation: f.NodeIncarnation, Term: f.Term},
				MaxValueBytes: 4096,
			},
			SQL: &shardservice.ShardRequest{
				Authority:            actor,
				SQL:                  sql,
				Distribution:         route.Distribution,
				Shard:                route.Shard,
				AllocationGeneration: distribution.ShardAllocationGeneration(route.AllocationGeneration),
				RoutingVersion:       distribution.RoutingVersion(route.Command.RoutingVersion),
				OwnershipEpoch:       distribution.OwnershipEpoch(route.Command.OwnershipEpoch),
				ReadPolicy:           policy,
				ReadCut:              cut,
				ExecutionMode:        shardservice.ExecutionReadOnly,
				MaxRows:              20,
				MaxResultBytes:       4096,
			},
		}
	}

	t1 := hlc.Timestamp{WallTime: 10_000, Logical: 1}
	t2 := hlc.Timestamp{WallTime: 20_000, Logical: 1}

	// Reset counters before follower-read assertions.
	owners[leader].readIndexCalls.Store(0)
	owners[leader].pointReadCalls.Store(0)
	owners[follower1].followerReadCalls.Store(0)
	owners[follower2].followerReadCalls.Store(0)

	// 1) Before any closed timestamp is established: ReadStale on follower1 must fail closed.
	call := makeFollowerCall(follower1, `SELECT id FROM docs ORDER BY id`, shardservice.ReadStale, t1)
	res, err := remote.DoReplicatedCall(ctx, route.Replicas[follower1], &call)
	if err != nil {
		t.Fatalf("unclosed follower ReadStale transport err: %v", err)
	}
	if res.Response.Kind != shardservice.ReplicatedQueryResult || res.SQL == nil ||
		res.SQL.Kind != shardservice.ResponseError || res.SQL.ErrorKind != shardservice.ErrorReadCutNotClosed {
		t.Fatalf("unclosed follower ReadStale = (%+v, sql=%+v), want ErrorReadCutNotClosed", res.Response, res.SQL)
	}
	if owners[leader].readIndexCalls.Load() != 0 || owners[follower1].followerReadCalls.Load() != 0 {
		t.Fatalf("unclosed ReadStale touched leader=%d or follower=%d, want 0/0",
			owners[leader].readIndexCalls.Load(), owners[follower1].followerReadCalls.Load())
	}
	// Direct Owner.ReadFollowerDataInto must also fail closed with ErrReadCutNotClosed.
	f1State, err := cluster.owners[follower1].Probe(ctx, group)
	if err != nil {
		t.Fatal(err)
	}
	var directCut raftservice.LinearizableDataReadCut
	if err := cluster.owners[follower1].ReadFollowerDataInto(ctx, raftservice.FollowerDataReadRequest{
		Fence: f1State.Fence(), Capability: serviceauthz.CapabilityDataRead, ReadCut: t1,
	}, &directCut); !errors.Is(err, raftservice.ErrReadCutNotClosed) {
		t.Fatalf("direct unclosed ReadFollowerDataInto err=%v, want ErrReadCutNotClosed", err)
	}

	// 2) Advance closed timestamp on both followers to (t1, applied1).
	if adv, err := cluster.owners[follower1].AdvanceClosedTimestamp(ctx, group, t1, applied1); err != nil || !adv {
		t.Fatalf("follower1 AdvanceClosedTimestamp(t1) = (%v, %v), want (true, nil)", adv, err)
	}
	if adv, err := cluster.owners[follower2].AdvanceClosedTimestamp(ctx, group, t1, applied1); err != nil || !adv {
		t.Fatalf("follower2 AdvanceClosedTimestamp(t1) = (%v, %v), want (true, nil)", adv, err)
	}

	// Execute ReadStale at t1 on non-leader follower1. An empty ReadCut is an
	// unbounded staleness and is refused before any read.
	call = makeFollowerCall(follower1, `SELECT id FROM docs ORDER BY id`, shardservice.ReadStale, t1)
	res, err = remote.DoReplicatedCall(ctx, route.Replicas[follower1], &call)
	if err != nil {
		t.Fatalf("follower1 ReadStale(%v) err: %v", t1, err)
	}
	if res.Response.Kind != shardservice.ReplicatedQueryResult || res.SQL == nil ||
		res.SQL.Kind != shardservice.ResponseRows || len(res.SQL.Rows) != 2 {
		t.Fatalf("follower1 ReadStale(%v) = (%+v, sql=%+v), want 2 rows", t1, res.Response, res.SQL)
	}
	call = makeFollowerCall(follower1, `SELECT id FROM docs ORDER BY id`, shardservice.ReadStale, hlc.Timestamp{})
	res, err = remote.DoReplicatedCall(ctx, route.Replicas[follower1], &call)
	if err != nil {
		t.Fatalf("follower1 empty-cut ReadStale err: %v", err)
	}
	if res.Response.Kind != shardservice.ReplicatedQueryResult || res.SQL == nil ||
		res.SQL.Kind != shardservice.ResponseError || res.SQL.ErrorKind != shardservice.ErrorUnsupportedReadPolicy {
		t.Fatalf("follower1 empty-cut ReadStale = (%+v, sql=%+v), want ErrorUnsupportedReadPolicy", res.Response, res.SQL)
	}
	if owners[leader].readIndexCalls.Load() != 0 || owners[leader].pointReadCalls.Load() != 0 {
		t.Fatalf("follower ReadStale contacted leader: readIndex=%d point=%d, want 0/0",
			owners[leader].readIndexCalls.Load(), owners[leader].pointReadCalls.Load())
	}
	if owners[follower1].followerReadCalls.Load() != 1 {
		t.Fatalf("follower1 followerReadCalls = %d, want 1", owners[follower1].followerReadCalls.Load())
	}

	// ReadStrong on follower1 must still reject with ReplicatedNotLeader.
	strongCall := makeFollowerCall(follower1, `SELECT id FROM docs ORDER BY id`, shardservice.ReadStrong, hlc.Timestamp{})
	strongRes, err := remote.DoReplicatedCall(ctx, route.Replicas[follower1], &strongCall)
	if err != nil {
		t.Fatalf("follower1 ReadStrong err: %v", err)
	}
	if strongRes.Response.Kind != shardservice.ReplicatedNotLeader {
		t.Fatalf("follower1 ReadStrong = %+v, want ReplicatedNotLeader", strongRes.Response)
	}

	// 3) Isolate follower2, commit new rows ("c", "d") on leader + follower1 quorum.
	cluster.network.isolate(follower2)
	defer cluster.network.heal(follower2)

	putDoc("c")
	putDoc("d")

	leaderState2, err := cluster.owners[leader].Probe(ctx, group)
	if err != nil {
		t.Fatal(err)
	}
	applied2 := leaderState2.Status.Applied
	if applied2 <= applied1 {
		t.Fatalf("applied2=%d did not advance past applied1=%d", applied2, applied1)
	}
	// Wait for healthy follower1 (not isolated follower2) to apply applied2.
	waitRF3Applied(t, ctx, []*Owner{cluster.owners[leader], cluster.owners[follower1]}, nil, group, applied2)

	// Lagging/isolated follower2 cannot advance its closed timestamp to (t2, applied2).
	if adv, err := cluster.owners[follower2].AdvanceClosedTimestamp(ctx, group, t2, applied2); !errors.Is(err, replicatedstate.ErrReadBehind) || adv {
		t.Fatalf("lagging follower2 AdvanceClosedTimestamp(t2, %d) = (%v, %v), want (false, ErrReadBehind)", applied2, adv, err)
	}
	// Lagging follower2 MUST refuse ReadStale at t2.
	lagCall := makeFollowerCall(follower2, `SELECT id FROM docs ORDER BY id`, shardservice.ReadStale, t2)
	lagRes, err := remote.DoReplicatedCall(ctx, route.Replicas[follower2], &lagCall)
	if err != nil {
		t.Fatalf("lagging follower2 ReadStale(t2) transport err: %v", err)
	}
	if lagRes.Response.Kind != shardservice.ReplicatedQueryResult || lagRes.SQL == nil ||
		lagRes.SQL.Kind != shardservice.ResponseError || lagRes.SQL.ErrorKind != shardservice.ErrorReadCutNotClosed {
		t.Fatalf("lagging follower2 ReadStale(t2) = (%+v, sql=%+v), want ErrorReadCutNotClosed", lagRes.Response, lagRes.SQL)
	}
	// Direct Owner.ReadFollowerDataInto on lagging follower2 with MinimumApplied=applied2 fails closed with ErrReadBehind.
	f2State, err := cluster.owners[follower2].Probe(ctx, group)
	if err != nil {
		t.Fatal(err)
	}
	if err := cluster.owners[follower2].ReadFollowerDataInto(ctx, raftservice.FollowerDataReadRequest{
		Fence: f2State.Fence(), Capability: serviceauthz.CapabilityDataRead, ReadCut: t1, MinimumApplied: applied2,
	}, &directCut); !errors.Is(err, replicatedstate.ErrReadBehind) {
		t.Fatalf("lagging follower2 ReadFollowerDataInto(minApplied=%d) err=%v, want ErrReadBehind", applied2, err)
	}
	// Lagging follower2 can still safely serve ReadStale at its already-closed t1 (2 rows only).
	t1Call := makeFollowerCall(follower2, `SELECT id FROM docs ORDER BY id`, shardservice.ReadStale, t1)
	t1Res, err := remote.DoReplicatedCall(ctx, route.Replicas[follower2], &t1Call)
	if err != nil {
		t.Fatalf("lagging follower2 ReadStale(t1) err: %v", err)
	}
	if t1Res.Response.Kind != shardservice.ReplicatedQueryResult || t1Res.SQL == nil ||
		t1Res.SQL.Kind != shardservice.ResponseRows || len(t1Res.SQL.Rows) != 2 {
		t.Fatalf("lagging follower2 ReadStale(t1) = (%+v, sql=%+v), want 2 rows", t1Res.Response, t1Res.SQL)
	}

	// Healthy follower1 advances closed timestamp to (t2, applied2) and serves all 4 rows locally with 0 leader reads.
	if adv, err := cluster.owners[follower1].AdvanceClosedTimestamp(ctx, group, t2, applied2); err != nil || !adv {
		t.Fatalf("follower1 AdvanceClosedTimestamp(t2) = (%v, %v), want (true, nil)", adv, err)
	}
	f1T2Call := makeFollowerCall(follower1, `SELECT id FROM docs ORDER BY id`, shardservice.ReadStale, t2)
	f1T2Res, err := remote.DoReplicatedCall(ctx, route.Replicas[follower1], &f1T2Call)
	if err != nil {
		t.Fatalf("follower1 ReadStale(t2) err: %v", err)
	}
	if f1T2Res.Response.Kind != shardservice.ReplicatedQueryResult || f1T2Res.SQL == nil ||
		f1T2Res.SQL.Kind != shardservice.ResponseRows || len(f1T2Res.SQL.Rows) != 4 {
		t.Fatalf("follower1 ReadStale(t2) = (%+v, sql=%+v), want 4 rows", f1T2Res.Response, f1T2Res.SQL)
	}
	if owners[leader].readIndexCalls.Load() != 0 || owners[leader].pointReadCalls.Load() != 0 {
		t.Fatalf("follower ReadStale(t2) contacted leader: readIndex=%d point=%d, want 0/0",
			owners[leader].readIndexCalls.Load(), owners[leader].pointReadCalls.Load())
	}

	// Linearizable follower read end to end through the authenticated native
	// stack: a leader barrier, then a follower leg. Whichever replica the
	// gateway picks (the caught-up follower1, or the raft-isolated follower2
	// that parks until the leg's sub-deadline and falls back to the leader),
	// every acknowledged write is visible.
	followerQuery := &shardservice.ShardRequest{
		SQL: `SELECT id FROM docs ORDER BY id`, Distribution: route.Distribution, Shard: route.Shard,
		AllocationGeneration: distribution.ShardAllocationGeneration(route.AllocationGeneration),
		RoutingVersion:       distribution.RoutingVersion(route.Command.RoutingVersion),
		OwnershipEpoch:       distribution.OwnershipEpoch(route.Command.OwnershipEpoch),
		ReadPolicy:           shardservice.ReadFollower, ExecutionMode: shardservice.ExecutionReadOnly,
		Deadline: 2 * time.Second, MaxRows: 20, MaxResultBytes: 4096,
	}
	followerRes, err := executor.QuerySQL(ctx, route, followerQuery)
	if err != nil || followerRes.Kind != shardservice.ResponseRows || len(followerRes.Rows) != 4 {
		t.Fatalf("end-to-end ReadFollower = (%+v, %v), want 4 rows", followerRes, err)
	}
	if followerQuery.ReadPolicy != shardservice.ReadFollower || followerQuery.ReadAppliedFloor != 0 {
		t.Fatalf("ReadFollower request retained floor %d / policy %s", followerQuery.ReadAppliedFloor, followerQuery.ReadPolicy)
	}

	// 4) Mismatched term fails closed with NotLeaderError.
	badFence := f1State.Fence()
	badFence.Term += 99
	var notLeader *raftservice.NotLeaderError
	if err := cluster.owners[follower1].ReadFollowerDataInto(ctx, raftservice.FollowerDataReadRequest{
		Fence: badFence, Capability: serviceauthz.CapabilityDataRead, ReadCut: t2,
	}, &directCut); !errors.As(err, &notLeader) {
		t.Fatalf("mismatched term ReadFollowerDataInto err=%v, want NotLeaderError", err)
	}

	// Verify ClosedTimestampGroupID matches shardservice.ClosedTimestampGroupID identically.
	if raftservice.ClosedTimestampGroupID(group) != shardservice.ClosedTimestampGroupID(group) {
		t.Fatalf("ClosedTimestampGroupID mismatch: raftservice=%d shardservice=%d",
			raftservice.ClosedTimestampGroupID(group), shardservice.ClosedTimestampGroupID(group))
	}

	// 5) Stopping an Owner removes its closed timestamps from the tracker and fails closed.
	cluster.network.heal(follower2)
	cluster.cancels[follower2]()
	select {
	case <-cluster.owners[follower2].Done():
	case <-time.After(5 * time.Second):
		t.Fatal("follower2 owner did not stop")
	}
	if got := trackers[follower2].SafeFollowerReadTS(raftservice.ClosedTimestampGroupID(group)); !got.IsEmpty() {
		t.Fatalf("stopped follower2 retained closed timestamp %v in tracker", got)
	}
	if err := cluster.owners[follower2].ReadFollowerDataInto(ctx, raftservice.FollowerDataReadRequest{
		Fence: f2State.Fence(), Capability: serviceauthz.CapabilityDataRead, ReadCut: t1,
	}, &directCut); !errors.Is(err, raftservice.ErrOwnerClosed) {
		t.Fatalf("stopped follower2 ReadFollowerDataInto err=%v, want ErrOwnerClosed", err)
	}
}

func TestOwnerReadFollowerDataIntoWarmReuse(t *testing.T) {
	cluster := newMultiGroupRF3Cluster(t, 1)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	group := cluster.groups[0].key
	if err := cluster.owners[0].Campaign(ctx, group); err != nil {
		t.Fatal(err)
	}
	leader := waitRF3Leader(t, ctx, cluster.owners[:], nil, group)
	waitRF3Applied(t, ctx, cluster.owners[:], nil, group, 2)

	follower := (leader + 1) % multiGroupRF3Voters
	st, err := cluster.owners[follower].Probe(ctx, group)
	if err != nil {
		t.Fatal(err)
	}
	t1 := hlc.Timestamp{WallTime: 50_000, Logical: 1}
	if adv, err := cluster.owners[follower].AdvanceClosedTimestamp(ctx, group, t1, st.Status.Applied); err != nil || !adv {
		t.Fatalf("AdvanceClosedTimestamp = (%v, %v)", adv, err)
	}
	req := raftservice.FollowerDataReadRequest{
		Fence:      st.Fence(),
		Capability: serviceauthz.CapabilityDataRead,
		ReadCut:    t1,
	}
	var cut raftservice.LinearizableDataReadCut
	// Warm up pooled delivery + snapshot workspace.
	for i := 0; i < 4; i++ {
		if err := cluster.owners[follower].ReadFollowerDataInto(ctx, req, &cut); err != nil {
			t.Fatalf("warmup %d: %v", i, err)
		}
		if err := cut.Close(); err != nil {
			t.Fatalf("warmup close %d: %v", i, err)
		}
	}
	// Verify concurrent follower reads under -race do not deadlock or race.
	errCh := make(chan error, 8)
	for g := 0; g < 8; g++ {
		go func() {
			var localCut raftservice.LinearizableDataReadCut
			for i := 0; i < 16; i++ {
				if err := cluster.owners[follower].ReadFollowerDataInto(ctx, req, &localCut); err != nil {
					errCh <- err
					return
				}
				if localCut.Data() == nil || localCut.Source() == nil {
					_ = localCut.Close()
					errCh <- errors.New("nil data/source on open follower cut")
					return
				}
				if err := localCut.Close(); err != nil {
					errCh <- err
					return
				}
			}
			errCh <- nil
		}()
	}
	for g := 0; g < 8; g++ {
		if err := <-errCh; err != nil {
			t.Fatalf("concurrent follower read failed: %v", err)
		}
	}
}

func BenchmarkOwnerReadFollowerDataInto(b *testing.B) {
	cluster := newMultiGroupRF3Cluster(b, 1)
	ctx, cancel := context.WithTimeout(b.Context(), 30*time.Second)
	defer cancel()

	group := cluster.groups[0].key
	if err := cluster.owners[0].Campaign(ctx, group); err != nil {
		b.Fatal(err)
	}
	leader := waitRF3Leader(b, ctx, cluster.owners[:], nil, group)
	waitRF3Applied(b, ctx, cluster.owners[:], nil, group, 2)

	follower := (leader + 1) % multiGroupRF3Voters
	st, err := cluster.owners[follower].Probe(ctx, group)
	if err != nil {
		b.Fatal(err)
	}
	t1 := hlc.Timestamp{WallTime: 50_000, Logical: 1}
	if adv, err := cluster.owners[follower].AdvanceClosedTimestamp(ctx, group, t1, st.Status.Applied); err != nil || !adv {
		b.Fatalf("AdvanceClosedTimestamp = (%v, %v)", adv, err)
	}
	req := raftservice.FollowerDataReadRequest{
		Fence:      st.Fence(),
		Capability: serviceauthz.CapabilityDataRead,
		ReadCut:    t1,
	}
	var cut raftservice.LinearizableDataReadCut
	for i := 0; i < 4; i++ {
		if err := cluster.owners[follower].ReadFollowerDataInto(ctx, req, &cut); err != nil {
			b.Fatal(err)
		}
		if err := cut.Close(); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := cluster.owners[follower].ReadFollowerDataInto(ctx, req, &cut); err != nil {
			b.Fatal(err)
		}
		if err := cut.Close(); err != nil {
			b.Fatal(err)
		}
	}
}

// TestRF3AutomaticClosedTimestampPropagationAndFailover drives proof-gated
// closed timestamps end to end over the real authenticated peer transport:
// each leader emits only after its own quorum barrier, frames travel on the
// existing peer streams, and followers serve ReadStale with zero leader reads.
// An idle group freezes; a stale-read demand on the leader re-arms exactly one
// emission. A partitioned stale leader never advances its watermark.
func TestRF3AutomaticClosedTimestampPropagationAndFailover(t *testing.T) {
	cluster := newMultiGroupRF3Cluster(t, 1)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	group := cluster.groups[0].key
	groupTrackerID := raftservice.ClosedTimestampGroupID(group)

	var trackers [multiGroupRF3Voters]*hlc.ClosedTimestampTracker
	var clocks [multiGroupRF3Voters]*hlc.Clock
	for m := 0; m < multiGroupRF3Voters; m++ {
		trackers[m] = hlc.NewClosedTimestampTracker()
		clocks[m] = hlc.NewClock(nil, hlc.DefaultMaxOffset)
		cluster.owners[m].BindClosedTimestampTracker(trackers[m])
		if err := cluster.owners[m].BindClosedTimestampPropagation(raftservice.ClosedTimestampPropagationConfig{
			Clock: clocks[m], EmitInterval: time.Millisecond,
		}); err != nil {
			t.Fatalf("BindClosedTimestampPropagation(%d): %v", m, err)
		}
	}

	if err := cluster.owners[0].Campaign(ctx, group); err != nil {
		t.Fatal(err)
	}
	waitRF3Applied(t, ctx, cluster.owners[:], nil, group, 2)

	route := cluster.route(0)
	domain := rafttransport.TrustDomain{ClusterID: group.ClusterID, ClusterIncarnation: group.ClusterIncarnation}
	credentials := newPeerServerTestAuthority(t)
	gatewayIdentity := rafttransport.PeerIdentity{TrustDomain: domain, Node: rafttransport.NodeID{94}}
	gatewayTLS := newPeerServerTestTLS(t, credentials, gatewayIdentity)
	actor := serviceauthz.Authority{Node: rafttransport.NodeID{95}, Generation: 1}
	policy, err := serviceauthz.NewPolicy(1, []serviceauthz.Entry{
		{Node: gatewayIdentity.Node, Capabilities: serviceauthz.CapabilityDelegate},
		{Node: actor.Node, Capabilities: serviceauthz.CapabilityDataRead | serviceauthz.CapabilityDataWrite},
	})
	if err != nil {
		t.Fatal(err)
	}
	gate, _ := serviceauthz.NewGate(policy)
	ctx, err = serviceauthz.WithAuthority(ctx, actor)
	if err != nil {
		t.Fatal(err)
	}
	deadline := func() time.Time { return time.Now().Add(3 * time.Second) }
	remote, err := gateway.NewAuthenticatedReplicatedClient(gateway.AuthenticatedReplicatedClientOptions{
		TLS: gatewayTLS, Dial: func(ctx context.Context, address string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "tcp", address)
		},
		HandshakeDeadline: deadline, MaxConnections: 8, MaxPerEndpoint: 4, MaxIdlePerEndpoint: 2,
		MaxWaiters: 8, MaxIdleAge: time.Minute, MaxLifetime: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = remote.Close() })

	var servers [multiGroupRF3Voters]*shardservice.ReplicatedServer
	var tlsCfg [multiGroupRF3Voters]*shardservice.ReplicatedServerTLS
	var owners [multiGroupRF3Voters]*rf3FollowerReadOwner
	var nodeClients [multiGroupRF3Voters]*gateway.ReplicatedNodeClient

	for member := range servers {
		owner := &rf3FollowerReadOwner{Owner: cluster.owners[member]}
		owners[member] = owner
		server, err := shardservice.NewReplicatedServer(owner, shardservice.DefaultReplicatedInFlightFrameBytes, 3*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		server.BindClosedTimestampTracker(trackers[member])
		servers[member] = server
		if err := server.BindAuthorization(gate, nil); err != nil {
			t.Fatal(err)
		}
		if err := server.BindServingAuthority(func(raftservice.ServingState) bool { return true }); err != nil {
			t.Fatal(err)
		}
		storageTLS := newPeerServerTestTLS(t, credentials, rafttransport.PeerIdentity{TrustDomain: domain, Node: route.Replicas[member].Node})
		tlsCfg[member], err = shardservice.NewReplicatedServerTLS(storageTLS, []rafttransport.NodeID{gatewayIdentity.Node})
		if err != nil {
			t.Fatal(err)
		}
		nodeClients[member], err = gateway.NewReplicatedNodeClient(tlsCfg[member], gatewayTLS, server, remote)
		if err != nil {
			t.Fatal(err)
		}
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		route.Replicas[member].Address = listener.Addr().String()
		route.Replicas[member].NativeEndpoint = listener.Addr().String()
		serveCtx, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- server.ServeAuthenticated(serveCtx, listener, tlsCfg[member], deadline, 16, 4) }()
		t.Cleanup(func() {
			stop()
			_ = listener.Close()
			select {
			case <-done:
			case <-time.After(3 * time.Second):
				t.Error("native listener did not stop")
			}
		})
	}

	makeFollowerCall := func(member int, sql string, cut hlc.Timestamp) shardservice.ReplicatedCall {
		t.Helper()
		st, err := cluster.owners[member].Probe(ctx, group)
		if err != nil {
			t.Fatal(err)
		}
		f := st.Fence()
		return shardservice.ReplicatedCall{
			Request: shardservice.ReplicatedRequest{
				Operation:     shardservice.ReplicatedQueryLeader,
				Authority:     actor,
				Capability:    serviceauthz.CapabilityDataRead,
				Fence:         shardservice.ReplicatedFence{Group: f.Group, AllocationGeneration: f.AllocationGeneration, Command: f.Command, MemberID: f.MemberID, StoreID: f.StoreID, NodeIncarnation: f.NodeIncarnation, Term: f.Term},
				MaxValueBytes: 4096,
			},
			SQL: &shardservice.ShardRequest{
				Authority:            actor,
				SQL:                  sql,
				Distribution:         route.Distribution,
				Shard:                route.Shard,
				AllocationGeneration: distribution.ShardAllocationGeneration(route.AllocationGeneration),
				RoutingVersion:       distribution.RoutingVersion(route.Command.RoutingVersion),
				OwnershipEpoch:       distribution.OwnershipEpoch(route.Command.OwnershipEpoch),
				ReadPolicy:           shardservice.ReadStale,
				ReadCut:              cut,
				ExecutionMode:        shardservice.ExecutionReadOnly,
				MaxRows:              20,
				MaxResultBytes:       4096,
			},
		}
	}

	waitClosedTSAfter := func(member int, after hlc.Timestamp) hlc.Timestamp {
		t.Helper()
		deadline := time.Now().Add(8 * time.Second)
		for time.Now().Before(deadline) {
			ts := trackers[member].SafeFollowerReadTS(groupTrackerID)
			if !ts.IsEmpty() && after.Less(ts) {
				return ts
			}
			time.Sleep(5 * time.Millisecond)
		}
		t.Fatalf("member %d closed timestamp did not advance past %v (current=%v)",
			member, after, trackers[member].SafeFollowerReadTS(groupTrackerID))
		return hlc.Timestamp{}
	}

	// demand runs the leader half of a stale-read fallback: one linearizable
	// barrier that also arms a single closed-timestamp emission. It returns
	// the term whose leader admitted it.
	demand := func(member int) (uint64, error) {
		st, err := cluster.owners[member].Probe(ctx, group)
		if err != nil {
			return 0, err
		}
		if _, err := cluster.owners[member].ReadLinearizableBarrier(ctx, raftservice.LinearizableBarrierRequest{
			Fence: st.Fence(), Capability: serviceauthz.CapabilityDataRead, StaleReadDemand: true,
		}); err != nil {
			return 0, err
		}
		return st.Status.Term, nil
	}

	// onCurrentLeader runs step against the member leading now and returns
	// it once step succeeds there. CheckQuorum legitimately deposes a leader
	// whose quorum heartbeats stall, so leadership may move while step runs;
	// a deposed member refuses leader work (a stale-read demand included)
	// before arming anything, and the next term emits on its own, so step is
	// rerun on the new leader exactly as a redirected client would. An error
	// while the same member still leads the same term is a real failure.
	// Every step here is idempotent: puts upsert identical documents.
	onCurrentLeader := func(removed map[int]bool, step func(leader int) error) int {
		t.Helper()
		for {
			leader := waitRF3Leader(t, ctx, cluster.owners[:], removed, group)
			before, err := cluster.owners[leader].Probe(ctx, group)
			if err != nil {
				t.Fatal(err)
			}
			err = step(leader)
			if err == nil {
				return leader
			}
			after, probeErr := cluster.owners[leader].Probe(ctx, group)
			if probeErr == nil && after.Status.Term == before.Status.Term &&
				after.Status.LeaderID == after.Identity.MemberID {
				t.Fatalf("member %d leading term %d: %v", leader, before.Status.Term, err)
			}
			t.Logf("member %d lost leadership of term %d mid-step (%v); rerunning on the current leader",
				leader, before.Status.Term, err)
		}
	}

	nextClient := byte(0x61)
	openSession := func(targetLeader int) (*gateway.NativeSession, error) {
		exec, err := gateway.NewReplicatedExecutor(nodeClients[targetLeader], 4, 3*time.Second)
		if err != nil {
			return nil, err
		}
		sess, err := gateway.NewNativeSession(gateway.NativeSessionOptions{
			Executor: exec, Route: route, Distribution: string(route.Distribution), Shard: string(route.Shard),
			Tenant: []byte("tenant"), ClientID: replication.ID128{nextClient}, ProposalCapability: serviceauthz.CapabilityDataWrite,
			Resolver: gateway.BaseRelationResolver{Relation: 1}, MaxRelationBatches: 4, MaxMutations: 8,
			InitialCommandBytes: 512, MaxCommandBytes: 1 << 20,
		})
		if err != nil {
			return nil, err
		}
		nextClient++
		if _, err := sess.Open(ctx, 2_000_000_000_000_000_000); err != nil {
			return nil, err
		}
		return sess, nil
	}
	putDocs := func(targetLeader int, ids ...string) error {
		sess, err := openSession(targetLeader)
		if err != nil {
			return err
		}
		for _, id := range ids {
			key, ok := orderedkey.AppendJSONString(nil, []byte(`"`+id+`"`), orderedkey.Ascending)
			if !ok {
				t.Fatal("key encoding")
			}
			if _, err := sess.Put(ctx, key, []byte(`{"id":"`+id+`","value":"v-`+id+`"}`)); err != nil {
				return err
			}
		}
		return nil
	}

	// 1) Commit rows ("a", "b") through the leader with zero manual
	// AdvanceClosedTimestamp calls. The writes' own commit arms emission; the
	// demand covers a cut read after the last acknowledgement. Roles are bound
	// to the leader that admitted the demand.
	var afterWrite1TS hlc.Timestamp
	var applied1, term1 uint64
	leader := onCurrentLeader(nil, func(leader int) error {
		if err := putDocs(leader, "a", "b"); err != nil {
			return err
		}
		afterWrite1TS = clocks[leader].Now()
		st, err := cluster.owners[leader].Probe(ctx, group)
		if err != nil {
			return err
		}
		applied1 = st.Status.Applied
		waitRF3Applied(t, ctx, cluster.owners[:], nil, group, applied1)
		term1, err = demand(leader)
		return err
	})

	var followers []int
	for m := 0; m < multiGroupRF3Voters; m++ {
		if m != leader {
			followers = append(followers, m)
		}
	}
	follower1, follower2 := followers[0], followers[1]

	f1TS1 := waitClosedTSAfter(follower1, afterWrite1TS)
	_ = waitClosedTSAfter(follower2, afterWrite1TS)

	owners[leader].readIndexCalls.Store(0)
	owners[leader].pointReadCalls.Store(0)
	owners[follower1].followerReadCalls.Store(0)

	// Direct ReadFollowerDataInto on follower1 succeeds with no manual AdvanceClosedTimestamp.
	f1State, err := cluster.owners[follower1].Probe(ctx, group)
	if err != nil {
		t.Fatal(err)
	}
	var directCut raftservice.LinearizableDataReadCut
	if err := cluster.owners[follower1].ReadFollowerDataInto(ctx, raftservice.FollowerDataReadRequest{
		Fence: f1State.Fence(), Capability: serviceauthz.CapabilityDataRead, ReadCut: f1TS1, MinimumApplied: applied1,
	}, &directCut); err != nil {
		t.Fatalf("follower1 automatic ReadFollowerDataInto err=%v", err)
	}
	if err := directCut.Close(); err != nil {
		t.Fatal(err)
	}

	// SQL ReadStale on follower1 returns exact committed rows ("a", "b") with 0 leader reads.
	call := makeFollowerCall(follower1, `SELECT id FROM docs ORDER BY id`, f1TS1)
	res, err := remote.DoReplicatedCall(ctx, route.Replicas[follower1], &call)
	if err != nil {
		t.Fatalf("follower1 ReadStale err=%v", err)
	}
	if res.Response.Kind != shardservice.ReplicatedQueryResult || res.SQL == nil ||
		res.SQL.Kind != shardservice.ResponseRows || len(res.SQL.Rows) != 2 {
		t.Fatalf("follower1 ReadStale = (%+v, sql=%+v), want 2 rows", res.Response, res.SQL)
	}
	if owners[leader].readIndexCalls.Load() != 0 || owners[leader].pointReadCalls.Load() != 0 {
		t.Fatalf("follower1 ReadStale contacted leader: readIndex=%d point=%d",
			owners[leader].readIndexCalls.Load(), owners[leader].pointReadCalls.Load())
	}
	if owners[follower1].followerReadCalls.Load() != 1 {
		t.Fatalf("follower1 followerReadCalls=%d, want 1", owners[follower1].followerReadCalls.Load())
	}

	// 2) Stale-leader partition: isolate the old leader. Any barrier it issues
	// from here on cannot reach a quorum, so its watermark stays below the
	// clock value read at the isolation instant even while it still believes
	// it leads and even when a stale read demands an emission from it.
	oldLeader := leader
	cluster.network.isolate(oldLeader)
	defer cluster.network.heal(oldLeader)
	isolationTS := clocks[oldLeader].Now()
	if st, err := cluster.owners[oldLeader].Probe(ctx, group); err == nil && st.Status.LeaderID == st.Identity.MemberID {
		// The barrier itself can only fail or time out; it must not emit.
		demandCtx, demandCancel := context.WithTimeout(ctx, 200*time.Millisecond)
		_, _ = cluster.owners[oldLeader].ReadLinearizableBarrier(demandCtx, raftservice.LinearizableBarrierRequest{
			Fence: st.Fence(), Capability: serviceauthz.CapabilityDataRead, StaleReadDemand: true,
		})
		demandCancel()
	}

	// A new leader among {follower1, follower2} in a higher term commits rows
	// ("c", "d") and admits the demand; roles are bound to that leader.
	isolated := map[int]bool{oldLeader: true}
	var afterWrite2TS hlc.Timestamp
	var applied2, term2 uint64
	newLeader := onCurrentLeader(isolated, func(leader int) error {
		if err := putDocs(leader, "c", "d"); err != nil {
			return err
		}
		afterWrite2TS = clocks[leader].Now()
		st, err := cluster.owners[leader].Probe(ctx, group)
		if err != nil {
			return err
		}
		applied2 = st.Status.Applied
		if applied2 <= applied1 {
			t.Fatalf("applied2=%d did not advance past applied1=%d", applied2, applied1)
		}
		waitRF3Applied(t, ctx, cluster.owners[:], isolated, group, applied2)
		term2, err = demand(leader)
		return err
	})
	if term2 <= term1 {
		t.Fatalf("new leader %d admitted the demand in term %d, not past term %d", newLeader, term2, term1)
	}
	newFollower := follower1
	if newLeader == follower1 {
		newFollower = follower2
	}

	// The new follower's closed timestamp strictly advances past both f1TS1
	// and afterWrite2TS after the leader change.
	minTargetTS := afterWrite2TS
	if minTargetTS.Less(f1TS1) {
		minTargetTS = f1TS1
	}
	newFollowerTS := waitClosedTSAfter(newFollower, minTargetTS)
	if !f1TS1.Less(newFollowerTS) {
		t.Fatalf("post-failover closedTS=%v did not advance monotonically past %v", newFollowerTS, f1TS1)
	}
	if got := trackers[oldLeader].SafeFollowerReadTS(groupTrackerID); !got.Less(isolationTS) {
		t.Fatalf("partitioned stale leader advanced its closed timestamp to %v, at or past isolation %v", got, isolationTS)
	}

	owners[newLeader].readIndexCalls.Store(0)
	owners[newLeader].pointReadCalls.Store(0)
	owners[newFollower].followerReadCalls.Store(0)

	// New follower serves all 4 rows locally with 0 leader reads.
	call2 := makeFollowerCall(newFollower, `SELECT id FROM docs ORDER BY id`, newFollowerTS)
	res2, err := remote.DoReplicatedCall(ctx, route.Replicas[newFollower], &call2)
	if err != nil {
		t.Fatalf("newFollower ReadStale err=%v", err)
	}
	if res2.Response.Kind != shardservice.ReplicatedQueryResult || res2.SQL == nil ||
		res2.SQL.Kind != shardservice.ResponseRows || len(res2.SQL.Rows) != 4 {
		t.Fatalf("newFollower ReadStale = (%+v, sql=%+v), want 4 rows", res2.Response, res2.SQL)
	}
	if owners[newLeader].readIndexCalls.Load() != 0 || owners[newLeader].pointReadCalls.Load() != 0 {
		t.Fatalf("newFollower ReadStale contacted newLeader: readIndex=%d point=%d",
			owners[newLeader].readIndexCalls.Load(), owners[newLeader].pointReadCalls.Load())
	}

	// 3) The partitioned, lagging old leader MUST reject reads past its last
	// applied closed timestamp.
	oldState, err := cluster.owners[oldLeader].Probe(ctx, group)
	if err != nil {
		t.Fatal(err)
	}
	if err := cluster.owners[oldLeader].ReadFollowerDataInto(ctx, raftservice.FollowerDataReadRequest{
		Fence: oldState.Fence(), Capability: serviceauthz.CapabilityDataRead,
		ReadCut: f1TS1, MinimumApplied: applied2,
	}, &directCut); !errors.Is(err, replicatedstate.ErrReadBehind) {
		t.Fatalf("lagging oldLeader ReadFollowerDataInto(minApplied=%d) err=%v, want ErrReadBehind", applied2, err)
	}
	if err := cluster.owners[oldLeader].ReadFollowerDataInto(ctx, raftservice.FollowerDataReadRequest{
		Fence: oldState.Fence(), Capability: serviceauthz.CapabilityDataRead,
		ReadCut: newFollowerTS,
	}, &directCut); !errors.Is(err, raftservice.ErrReadCutNotClosed) {
		t.Fatalf("lagging oldLeader ReadFollowerDataInto(newFollowerTS) err=%v, want ErrReadCutNotClosed", err)
	}
	lagCall := makeFollowerCall(oldLeader, `SELECT id FROM docs ORDER BY id`, newFollowerTS)
	lagRes, err := remote.DoReplicatedCall(ctx, route.Replicas[oldLeader], &lagCall)
	if err != nil {
		t.Fatalf("lagging oldLeader ReadStale transport err=%v", err)
	}
	if lagRes.Response.Kind != shardservice.ReplicatedQueryResult || lagRes.SQL == nil ||
		lagRes.SQL.Kind != shardservice.ResponseError || lagRes.SQL.ErrorKind != shardservice.ErrorReadCutNotClosed {
		t.Fatalf("lagging oldLeader ReadStale = (%+v, sql=%+v), want ErrorReadCutNotClosed", lagRes.Response, lagRes.SQL)
	}

	// 4) Heal the old leader: it rejoins and catches up. The group is idle, so
	// its watermark stays frozen until a stale-read demand on the current
	// leader emits once more; then it serves all 4 rows locally.
	cluster.network.heal(oldLeader)
	waitRF3Applied(t, ctx, cluster.owners[:], nil, group, applied2)
	onCurrentLeader(nil, func(leader int) error {
		_, err := demand(leader)
		return err
	})
	healedTS := waitClosedTSAfter(oldLeader, newFollowerTS.Prev())
	healedCall := makeFollowerCall(oldLeader, `SELECT id FROM docs ORDER BY id`, healedTS)
	healedRes, err := remote.DoReplicatedCall(ctx, route.Replicas[oldLeader], &healedCall)
	if err != nil {
		t.Fatalf("healed oldLeader ReadStale err=%v", err)
	}
	if healedRes.Response.Kind != shardservice.ReplicatedQueryResult || healedRes.SQL == nil ||
		healedRes.SQL.Kind != shardservice.ResponseRows || len(healedRes.SQL.Rows) != 4 {
		t.Fatalf("healed oldLeader ReadStale = (%+v, sql=%+v), want 4 rows", healedRes.Response, healedRes.SQL)
	}
}

// appliedFloorRF3Fixture is one RF3 group with an open client session whose
// writes are acknowledged by the leader before a follower read is invoked.
type appliedFloorRF3Fixture struct {
	cluster  *multiGroupTransactionRF3Cluster
	group    raftmember.GroupKey
	leader   int
	epoch    uint64
	sequence uint64
}

func newAppliedFloorRF3Fixture(t testing.TB, ctx context.Context) *appliedFloorRF3Fixture {
	t.Helper()
	cluster := newMultiGroupRF3Cluster(t, 1)
	group := cluster.groups[0].key
	if err := cluster.owners[0].Campaign(ctx, group); err != nil {
		t.Fatal(err)
	}
	leader := waitRF3Leader(t, ctx, cluster.owners[:], nil, group)
	waitRF3Applied(t, ctx, cluster.owners[:], nil, group, 2)
	open := rf3SessionOpenCommand(cluster.groups[0].bases[leader])
	result, err := cluster.submit(ctx, 0, leader, appendRF3Command(t, open), multiGroupRF3NoFault)
	if err != nil {
		t.Fatalf("session open: %v", err)
	}
	completion, err := replication.OpenCompletion(result.Completion)
	if err != nil || completion.ClientEpoch == 0 {
		t.Fatalf("session open completion = %+v, %v", completion, err)
	}
	waitRF3Applied(t, ctx, cluster.owners[:], nil, group, result.Outcome.AppliedIndex)
	return &appliedFloorRF3Fixture{cluster: cluster, group: group, leader: leader,
		epoch: completion.ClientEpoch, sequence: 1}
}

// put submits one acknowledged write through the current leader and returns
// its applied index.
func (fixture *appliedFloorRF3Fixture) put(t testing.TB, ctx context.Context, id string) uint64 {
	t.Helper()
	key, ok := orderedkey.AppendJSONString(nil, []byte(`"`+id+`"`), orderedkey.Ascending)
	if !ok {
		t.Fatal("encode primary key")
	}
	fixture.sequence++
	put := rf3Command(fixture.cluster.groups[0].bases[fixture.leader], replication.CommandMutationBatch,
		fixture.epoch, fixture.sequence, []replication.Mutation{{
			Kind: replication.MutationPut, Key: key, Value: []byte(`{"id":"` + id + `"}`),
		}})
	result, err := fixture.cluster.submit(ctx, 0, fixture.leader, appendRF3Command(t, put), multiGroupRF3NoFault)
	if err != nil || result.Outcome.AppliedIndex == 0 {
		t.Fatalf("put %s: %+v, %v", id, result.Outcome, err)
	}
	return result.Outcome.AppliedIndex
}

func (fixture *appliedFloorRF3Fixture) barrier(t testing.TB, ctx context.Context) uint64 {
	t.Helper()
	state := mustRF3State(t, ctx, fixture.cluster.owners[fixture.leader], fixture.group)
	result, err := fixture.cluster.owners[fixture.leader].ReadLinearizableBarrier(ctx, raftservice.LinearizableBarrierRequest{
		Fence: state.Fence(), Capability: serviceauthz.CapabilityDataRead,
	})
	if err != nil || result.MinimumApplied == 0 || result.State.Status.LeaderID != result.State.Identity.MemberID {
		t.Fatalf("leader barrier = %+v, %v", result, err)
	}
	return result.MinimumApplied
}

func waitParkedFollowerReads(t testing.TB, ctx context.Context, owner *Owner, want int) {
	t.Helper()
	for ctx.Err() == nil {
		if owner.ParkedFollowerReads() == want {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("parked follower reads = %d, want %d: %v", owner.ParkedFollowerReads(), want, context.Cause(ctx))
}

// readAppliedFloor admits one applied-floor read on member under its current
// fence. A NotLeaderError means the member's term moved while the read was
// parked; the same floor stays valid and is re-admitted under the new fence.
func readAppliedFloor(
	t testing.TB, ctx context.Context, owner *Owner, group raftmember.GroupKey, floor uint64,
	cut *raftservice.LinearizableDataReadCut,
) (retries int) {
	t.Helper()
	for {
		state := mustRF3State(t, ctx, owner, group)
		err := owner.ReadFollowerDataInto(ctx, raftservice.FollowerDataReadRequest{
			Fence: state.Fence(), Capability: serviceauthz.CapabilityDataRead,
			AppliedFloor: true, MinimumApplied: floor,
		}, cut)
		var notLeader *raftservice.NotLeaderError
		if errors.As(err, &notLeader) && retries < 8 {
			retries++
			continue
		}
		if err != nil {
			t.Fatalf("applied-floor read at %d: %v", floor, err)
		}
		if got := cut.Data().Fence().Applied; got < floor {
			t.Fatalf("applied-floor cut applied=%d below floor %d", got, floor)
		}
		return retries
	}
}

func TestRF3AppliedFloorFollowerReadParksOnLaggingReplicaThenServes(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	fixture := newAppliedFloorRF3Fixture(t, ctx)
	cluster, group := fixture.cluster, fixture.group
	lagging := (fixture.leader + 1) % multiGroupRF3Voters

	// Hold back the lagging follower's apply, then acknowledge a write.
	cluster.network.isolate(lagging)
	defer cluster.network.heal(lagging)
	acknowledged := fixture.put(t, ctx, "alpha")
	floor := fixture.barrier(t, ctx)
	if floor < acknowledged {
		t.Fatalf("barrier floor %d is below the acknowledged write %d", floor, acknowledged)
	}
	if state := mustRF3State(t, ctx, cluster.owners[lagging], group); state.Status.Applied >= floor {
		t.Fatalf("isolated follower applied %d already reached floor %d", state.Status.Applied, floor)
	}

	result := make(chan error, 1)
	var cut raftservice.LinearizableDataReadCut
	go func() {
		state, err := cluster.owners[lagging].Probe(ctx, group)
		if err == nil {
			err = cluster.owners[lagging].ReadFollowerDataInto(ctx, raftservice.FollowerDataReadRequest{
				Fence: state.Fence(), Capability: serviceauthz.CapabilityDataRead,
				AppliedFloor: true, MinimumApplied: floor,
			}, &cut)
		}
		result <- err
	}()
	// The read parks in the real Run loop instead of refusing ErrReadBehind.
	waitParkedFollowerReads(t, ctx, cluster.owners[lagging], 1)
	select {
	case err := <-result:
		t.Fatalf("lagging applied-floor read returned before apply: %v", err)
	default:
	}
	cluster.network.heal(lagging)
	err := <-result
	var notLeader *raftservice.NotLeaderError
	if errors.As(err, &notLeader) {
		// Rejoining moved the follower's term; the floor is re-admitted as is.
		readAppliedFloor(t, ctx, cluster.owners[lagging], group, floor, &cut)
	} else if err != nil {
		t.Fatalf("lagging applied-floor read: %v", err)
	}
	if got := cut.Data().Fence().Applied; got < floor {
		t.Fatalf("served cut applied=%d below floor %d", got, floor)
	}
	if state := cut.State(); state.Status.Applied < floor {
		t.Fatalf("served state applied=%d below floor %d", state.Status.Applied, floor)
	}
	if err := cut.Close(); err != nil {
		t.Fatal(err)
	}
	if got := cluster.owners[lagging].ParkedFollowerReads(); got != 0 {
		t.Fatalf("parked reads after settle = %d", got)
	}
}

func TestRF3AppliedFloorSurvivesLeaderChange(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	fixture := newAppliedFloorRF3Fixture(t, ctx)
	cluster, group := fixture.cluster, fixture.group
	oldLeader := fixture.leader
	lagging := (oldLeader + 1) % multiGroupRF3Voters
	healthy := (oldLeader + 2) % multiGroupRF3Voters
	oldState := mustRF3State(t, ctx, cluster.owners[oldLeader], group)

	cluster.network.isolate(lagging)
	acknowledged := fixture.put(t, ctx, "alpha")
	floor := fixture.barrier(t, ctx)
	if floor < acknowledged {
		t.Fatalf("barrier floor %d is below the acknowledged write %d", floor, acknowledged)
	}

	// Mid-follower-leg: park on the lagging replica under its current term.
	result := make(chan error, 1)
	var cut raftservice.LinearizableDataReadCut
	laggingState := mustRF3State(t, ctx, cluster.owners[lagging], group)
	go func() {
		result <- cluster.owners[lagging].ReadFollowerDataInto(ctx, raftservice.FollowerDataReadRequest{
			Fence: laggingState.Fence(), Capability: serviceauthz.CapabilityDataRead,
			AppliedFloor: true, MinimumApplied: floor,
		}, &cut)
	}()
	waitParkedFollowerReads(t, ctx, cluster.owners[lagging], 1)

	// After the barrier, the leader changes: isolate it and reconnect only
	// the lagging and healthy replicas, so the lagging one can reach the floor
	// solely through a leader of a higher term.
	cluster.network.isolate(oldLeader)
	defer cluster.network.heal(oldLeader)
	defer cluster.network.heal(lagging)
	cluster.network.mu.Lock()
	cluster.network.blocked[lagging][healthy] = false
	cluster.network.blocked[healthy][lagging] = false
	cluster.network.mu.Unlock()
	newLeader := -1
	for ctx.Err() == nil && newLeader < 0 {
		for _, candidate := range []int{lagging, healthy} {
			state, err := cluster.owners[candidate].Probe(ctx, group)
			if err == nil && state.Status.Term > oldState.Status.Term &&
				state.Status.LeaderID == state.Identity.MemberID {
				newLeader = candidate
			}
		}
		if newLeader < 0 {
			time.Sleep(time.Millisecond)
		}
	}
	if newLeader < 0 {
		lagState, lagErr := cluster.owners[lagging].Probe(context.Background(), group)
		healthyState, healthyErr := cluster.owners[healthy].Probe(context.Background(), group)
		t.Fatalf("no new leader: %v lagging=%+v/%v healthy=%+v/%v", context.Cause(ctx),
			lagState.Status, lagErr, healthyState.Status, healthyErr)
	}

	// The parked read either reached the floor in its admitted term or ended
	// with the typed term change; both leave the old floor valid.
	err := <-result
	var notLeader *raftservice.NotLeaderError
	if errors.As(err, &notLeader) {
		if retries := readAppliedFloor(t, ctx, cluster.owners[lagging], group, floor, &cut); retries > 8 {
			t.Fatalf("too many term retries: %d", retries)
		}
	} else if err != nil {
		t.Fatalf("parked read across leader change: %v", err)
	}
	if err := cut.Close(); err != nil {
		t.Fatal(err)
	}

	// A follower read after the leader changed still honours the old floor,
	// served by whichever replica is now a follower.
	follower := lagging
	if newLeader == lagging {
		follower = healthy
	}
	readAppliedFloor(t, ctx, cluster.owners[follower], group, floor, &cut)
	if err := cut.Close(); err != nil {
		t.Fatal(err)
	}

	// A barrier admitted under the old term is refused by the new leader with
	// the typed leadership error the gateway maps to rediscovery.
	staleFence := mustRF3State(t, ctx, cluster.owners[newLeader], group).Fence()
	staleFence.Term = oldState.Status.Term
	var staleNotLeader *raftservice.NotLeaderError
	if _, err := cluster.owners[newLeader].ReadLinearizableBarrier(ctx, raftservice.LinearizableBarrierRequest{
		Fence: staleFence, Capability: serviceauthz.CapabilityDataRead,
	}); !errors.As(err, &staleNotLeader) {
		t.Fatalf("stale-term barrier err=%v, want NotLeaderError", err)
	}
	// The new leader's barrier covers the write acknowledged by the old one.
	fixture.leader = newLeader
	if newFloor := fixture.barrier(t, ctx); newFloor < acknowledged {
		t.Fatalf("new leader barrier %d below acknowledged write %d", newFloor, acknowledged)
	}
}

func TestOwnerAppliedFloorWarmFollowerReadAllocatesNothing(t *testing.T) {
	if raceDetectorEnabled {
		t.Skip("the race runtime randomly drops pooled read deliveries")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	fixture := newAppliedFloorRF3Fixture(t, ctx)
	floor := fixture.barrier(t, ctx)
	follower := (fixture.leader + 1) % multiGroupRF3Voters
	owner := fixture.cluster.owners[follower]
	waitRF3Applied(t, ctx, []*Owner{owner}, nil, fixture.group, floor)
	request := raftservice.FollowerDataReadRequest{
		Fence: mustRF3State(t, ctx, owner, fixture.group).Fence(), Capability: serviceauthz.CapabilityDataRead,
		AppliedFloor: true, MinimumApplied: floor,
	}
	var cut raftservice.LinearizableDataReadCut
	for i := 0; i < 8; i++ {
		if err := owner.ReadFollowerDataInto(ctx, request, &cut); err != nil {
			t.Fatal(err)
		}
		if err := cut.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if got := testing.AllocsPerRun(200, func() {
		if err := owner.ReadFollowerDataInto(ctx, request, &cut); err != nil {
			panic(err)
		}
		if err := cut.Close(); err != nil {
			panic(err)
		}
	}); got != 0 {
		t.Fatalf("warm applied-floor follower read allocations = %v, want 0", got)
	}
}

func BenchmarkOwnerReadFollowerDataIntoAppliedFloor(b *testing.B) {
	ctx, cancel := context.WithTimeout(b.Context(), 30*time.Second)
	defer cancel()
	fixture := newAppliedFloorRF3Fixture(b, ctx)
	floor := fixture.barrier(b, ctx)
	follower := (fixture.leader + 1) % multiGroupRF3Voters
	owner := fixture.cluster.owners[follower]
	waitRF3Applied(b, ctx, []*Owner{owner}, nil, fixture.group, floor)
	request := raftservice.FollowerDataReadRequest{
		Fence: mustRF3State(b, ctx, owner, fixture.group).Fence(), Capability: serviceauthz.CapabilityDataRead,
		AppliedFloor: true, MinimumApplied: floor,
	}
	var cut raftservice.LinearizableDataReadCut
	for i := 0; i < 4; i++ {
		if err := owner.ReadFollowerDataInto(ctx, request, &cut); err != nil {
			b.Fatal(err)
		}
		if err := cut.Close(); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := owner.ReadFollowerDataInto(ctx, request, &cut); err != nil {
			b.Fatal(err)
		}
		if err := cut.Close(); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkOwnerReadLinearizableDataIntoLeader is the leader-read baseline for
// the follower benchmarks above, in the same RF3 harness.
func BenchmarkOwnerReadLinearizableDataIntoLeader(b *testing.B) {
	ctx, cancel := context.WithTimeout(b.Context(), 30*time.Second)
	defer cancel()
	fixture := newAppliedFloorRF3Fixture(b, ctx)
	owner := fixture.cluster.owners[fixture.leader]
	request := raftservice.LinearizableDataReadRequest{
		Fence: mustRF3State(b, ctx, owner, fixture.group).Fence(), Capability: serviceauthz.CapabilityDataRead,
	}
	var cut raftservice.LinearizableDataReadCut
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := owner.ReadLinearizableDataInto(ctx, request, &cut); err != nil {
			b.Fatal(err)
		}
		if err := cut.Close(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkOwnerReadLinearizableBarrier(b *testing.B) {
	ctx, cancel := context.WithTimeout(b.Context(), 30*time.Second)
	defer cancel()
	fixture := newAppliedFloorRF3Fixture(b, ctx)
	owner := fixture.cluster.owners[fixture.leader]
	request := raftservice.LinearizableBarrierRequest{
		Fence: mustRF3State(b, ctx, owner, fixture.group).Fence(), Capability: serviceauthz.CapabilityDataRead,
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := owner.ReadLinearizableBarrier(ctx, request); err != nil {
			b.Fatal(err)
		}
	}
}
