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
	readCut hlc.Timestamp,
) (*shardservice.ReplicatedFollowerDataCut, error) {
	o.followerReadCalls.Add(1)
	var cut raftservice.LinearizableDataReadCut
	err := o.Owner.ReadFollowerDataInto(ctx, raftservice.FollowerDataReadRequest{
		Fence:      fence,
		Capability: serviceauthz.CapabilityDataRead,
		ReadCut:    readCut,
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
	var local *gateway.ReplicatedNodeClient

	for member := range servers {
		owner := &rf3FollowerReadOwner{Owner: cluster.owners[member]}
		owners[member] = owner
		server, err := shardservice.NewReplicatedServer(owner, shardservice.DefaultReplicatedInFlightFrameBytes, 3*time.Second)
		if err != nil {
			t.Fatal(err)
		}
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

	// t1 is the closure every replica published at applied1.
	t1 := mustRF3State(t, ctx, cluster.owners[follower1], group).Status.ClosedTimestamp
	if t1.IsEmpty() {
		t.Fatal("follower1 closed nothing after two acknowledged writes")
	}
	for member := range cluster.owners {
		if st := mustRF3State(t, ctx, cluster.owners[member], group).Status; st.Applied == applied1 && st.ClosedTimestamp != t1 {
			t.Fatalf("member %d closed %s at index %d, follower1 closed %s", member, st.ClosedTimestamp, applied1, t1)
		}
	}
	future := hlc.Timestamp{WallTime: t1.WallTime + int64(time.Hour)}

	// Reset counters before follower-read assertions.
	owners[leader].readIndexCalls.Store(0)
	owners[leader].pointReadCalls.Store(0)
	owners[follower1].followerReadCalls.Store(0)
	owners[follower2].followerReadCalls.Store(0)

	// 1) A cut above the replica's closure fails closed without the leader.
	call := makeFollowerCall(follower1, `SELECT id FROM docs ORDER BY id`, shardservice.ReadStale, future)
	res, err := remote.DoReplicatedCall(ctx, route.Replicas[follower1], &call)
	if err != nil {
		t.Fatalf("unclosed follower ReadStale transport err: %v", err)
	}
	if res.Response.Kind != shardservice.ReplicatedQueryResult || res.SQL == nil ||
		res.SQL.Kind != shardservice.ResponseError || res.SQL.ErrorKind != shardservice.ErrorReadCutNotClosed {
		t.Fatalf("unclosed follower ReadStale = (%+v, sql=%+v), want ErrorReadCutNotClosed", res.Response, res.SQL)
	}
	if owners[leader].readIndexCalls.Load() != 0 || owners[leader].pointReadCalls.Load() != 0 {
		t.Fatalf("unclosed ReadStale touched leader readIndex=%d point=%d, want 0/0",
			owners[leader].readIndexCalls.Load(), owners[leader].pointReadCalls.Load())
	}
	// Direct Owner.ReadFollowerDataInto must also fail closed with ErrReadCutNotClosed.
	f1State, err := cluster.owners[follower1].Probe(ctx, group)
	if err != nil {
		t.Fatal(err)
	}
	var directCut raftservice.LinearizableDataReadCut
	if err := cluster.owners[follower1].ReadFollowerDataInto(ctx, raftservice.FollowerDataReadRequest{
		Fence: f1State.Fence(), Capability: serviceauthz.CapabilityDataRead, ReadCut: future,
	}, &directCut); !errors.Is(err, raftservice.ErrReadCutNotClosed) {
		t.Fatalf("direct unclosed ReadFollowerDataInto err=%v, want ErrReadCutNotClosed", err)
	}

	owners[follower1].followerReadCalls.Store(0)

	// 2) Execute ReadStale at t1 on non-leader follower1. An empty ReadCut is an
	// unbounded staleness and is refused before any read.
	call = makeFollowerCall(follower1, `SELECT id FROM docs ORDER BY id`, shardservice.ReadStale, t1)
	res, err = remote.DoReplicatedCall(ctx, route.Replicas[follower1], &call)
	if err != nil {
		t.Fatalf("follower1 ReadStale(%v) err: %v", t1, err)
	}
	if res.Response.Kind != shardservice.ReplicatedQueryResult || res.SQL == nil ||
		res.SQL.Kind != shardservice.ResponseRows || res.SQL.RowCount() != 2 {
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

	// t2 is follower1's closure at applied2; the isolated follower2 has not
	// applied the writes, so its own closure stays below it.
	t2 := mustRF3State(t, ctx, cluster.owners[follower1], group).Status.ClosedTimestamp
	if lagging := mustRF3State(t, ctx, cluster.owners[follower2], group).Status; !lagging.ClosedTimestamp.Less(t2) {
		t.Fatalf("isolated follower2 closed %s at %d, not below %s", lagging.ClosedTimestamp, lagging.Applied, t2)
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
		t1Res.SQL.Kind != shardservice.ResponseRows || t1Res.SQL.RowCount() != 2 {
		t.Fatalf("lagging follower2 ReadStale(t1) = (%+v, sql=%+v), want 2 rows", t1Res.Response, t1Res.SQL)
	}

	// Healthy follower1 serves all 4 rows at its closure t2 locally with 0 leader reads.
	f1T2Call := makeFollowerCall(follower1, `SELECT id FROM docs ORDER BY id`, shardservice.ReadStale, t2)
	f1T2Res, err := remote.DoReplicatedCall(ctx, route.Replicas[follower1], &f1T2Call)
	if err != nil {
		t.Fatalf("follower1 ReadStale(t2) err: %v", err)
	}
	if f1T2Res.Response.Kind != shardservice.ReplicatedQueryResult || f1T2Res.SQL == nil ||
		f1T2Res.SQL.Kind != shardservice.ResponseRows || f1T2Res.SQL.RowCount() != 4 {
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
	if err != nil || followerRes.Kind != shardservice.ResponseRows || followerRes.RowCount() != 4 {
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

	// 5) A stopped Owner fails closed.
	cluster.network.heal(follower2)
	cluster.cancels[follower2]()
	select {
	case <-cluster.owners[follower2].Done():
	case <-time.After(5 * time.Second):
		t.Fatal("follower2 owner did not stop")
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
	t1 := st.Status.ClosedTimestamp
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
	t1 := st.Status.ClosedTimestamp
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

// TestRF3ReplicatedClosedTimestampAcrossTickAndLeaderChange drives the
// replicated closure end to end over the real authenticated peer transport:
//   - every replica publishes the same closure at the same applied index, and
//     a follower serves ReadStale at it with zero leader reads;
//   - an idle group's closure stays put; a stale-read demand on the leader
//     appends one clock tick, and the followers close past the demanded cut;
//   - after a leader change the new term's writes close on the new followers,
//     while the partitioned old leader, which applies nothing, closes nothing
//     newer and refuses those cuts even after it demands a tick;
//   - once healed, the old leader applies the same entries and publishes the
//     same closure, and serves the newer cut.
func TestRF3ReplicatedClosedTimestampAcrossTickAndLeaderChange(t *testing.T) {
	cluster := newMultiGroupRF3Cluster(t, 1)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	group := cluster.groups[0].key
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

	var tlsCfg [multiGroupRF3Voters]*shardservice.ReplicatedServerTLS
	var owners [multiGroupRF3Voters]*rf3FollowerReadOwner
	var nodeClients [multiGroupRF3Voters]*gateway.ReplicatedNodeClient
	for member := range owners {
		owner := &rf3FollowerReadOwner{Owner: cluster.owners[member]}
		owners[member] = owner
		server, err := shardservice.NewReplicatedServer(owner, shardservice.DefaultReplicatedInFlightFrameBytes, 3*time.Second)
		if err != nil {
			t.Fatal(err)
		}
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

	staleRead := func(member int, cut hlc.Timestamp) *shardservice.ShardResponse {
		t.Helper()
		f := mustRF3State(t, ctx, cluster.owners[member], group).Fence()
		call := shardservice.ReplicatedCall{
			Request: shardservice.ReplicatedRequest{
				Operation: shardservice.ReplicatedQueryLeader, Authority: actor,
				Capability: serviceauthz.CapabilityDataRead,
				Fence: shardservice.ReplicatedFence{Group: f.Group, AllocationGeneration: f.AllocationGeneration,
					Command: f.Command, MemberID: f.MemberID, StoreID: f.StoreID, NodeIncarnation: f.NodeIncarnation, Term: f.Term},
				MaxValueBytes: 4096,
			},
			SQL: &shardservice.ShardRequest{
				Authority: actor, SQL: `SELECT id FROM docs ORDER BY id`,
				Distribution: route.Distribution, Shard: route.Shard,
				AllocationGeneration: distribution.ShardAllocationGeneration(route.AllocationGeneration),
				RoutingVersion:       distribution.RoutingVersion(route.Command.RoutingVersion),
				OwnershipEpoch:       distribution.OwnershipEpoch(route.Command.OwnershipEpoch),
				ReadPolicy:           shardservice.ReadStale, ReadCut: cut,
				ExecutionMode: shardservice.ExecutionReadOnly, MaxRows: 20, MaxResultBytes: 4096,
			},
		}
		res, err := remote.DoReplicatedCall(ctx, route.Replicas[member], &call)
		if err != nil || res.Response.Kind != shardservice.ReplicatedQueryResult || res.SQL == nil {
			t.Fatalf("member %d ReadStale(%s) = %+v, %v", member, cut, res.Response, err)
		}
		return res.SQL
	}
	requireRows := func(member int, cut hlc.Timestamp, rows int) {
		t.Helper()
		if sql := staleRead(member, cut); sql.Kind != shardservice.ResponseRows || sql.RowCount() != rows {
			t.Fatalf("member %d ReadStale(%s) = %+v, want %d rows", member, cut, sql, rows)
		}
	}
	requireNotClosed := func(member int, cut hlc.Timestamp) {
		t.Helper()
		if sql := staleRead(member, cut); sql.Kind != shardservice.ResponseError ||
			sql.ErrorKind != shardservice.ErrorReadCutNotClosed {
			t.Fatalf("member %d ReadStale(%s) = %+v, want ErrorReadCutNotClosed", member, cut, sql)
		}
	}
	// closedAt waits until every member outside skip has applied index and
	// checks that they all published one closure there.
	closedAt := func(skip map[int]bool, index uint64) hlc.Timestamp {
		t.Helper()
		waitRF3Applied(t, ctx, cluster.owners[:], skip, group, index)
		var closed hlc.Timestamp
		for member := range cluster.owners {
			if skip[member] {
				continue
			}
			status := mustRF3State(t, ctx, cluster.owners[member], group).Status
			if status.Applied != index {
				t.Fatalf("member %d applied %d past the idle index %d", member, status.Applied, index)
			}
			if closed.IsEmpty() {
				closed = status.ClosedTimestamp
			} else if status.ClosedTimestamp != closed {
				t.Fatalf("member %d closed %s at index %d, another replica closed %s",
					member, status.ClosedTimestamp, index, closed)
			}
		}
		if closed.IsEmpty() {
			t.Fatalf("nothing closed at index %d", index)
		}
		return closed
	}
	// demand runs the leader half of a stale-read fallback.
	demand := func(member int) error {
		st := mustRF3State(t, ctx, cluster.owners[member], group)
		_, err := cluster.owners[member].ReadLinearizableBarrier(ctx, raftservice.LinearizableBarrierRequest{
			Fence: st.Fence(), Capability: serviceauthz.CapabilityDataRead, StaleReadDemand: true,
		})
		return err
	}
	waitClosedPast := func(member int, cut hlc.Timestamp) hlc.Timestamp {
		t.Helper()
		for ctx.Err() == nil {
			if closed := mustRF3State(t, ctx, cluster.owners[member], group).Status.ClosedTimestamp; cut.LessEq(closed) {
				return closed
			}
			time.Sleep(time.Millisecond)
		}
		t.Fatalf("member %d never closed %s: %v", member, cut, context.Cause(ctx))
		return hlc.Timestamp{}
	}
	nextClient := byte(0x61)
	putDocs := func(leader int, ids ...string) uint64 {
		t.Helper()
		exec, err := gateway.NewReplicatedExecutor(nodeClients[leader], 4, 3*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		sess, err := gateway.NewNativeSession(gateway.NativeSessionOptions{
			Executor: exec, Route: route, Distribution: string(route.Distribution), Shard: string(route.Shard),
			Tenant: []byte("tenant"), ClientID: replication.ID128{nextClient}, ProposalCapability: serviceauthz.CapabilityDataWrite,
			Resolver: gateway.BaseRelationResolver{Relation: 1}, MaxRelationBatches: 4, MaxMutations: 8,
			InitialCommandBytes: 512, MaxCommandBytes: 1 << 20,
		})
		if err != nil {
			t.Fatal(err)
		}
		nextClient++
		if _, err := sess.Open(ctx, 2_000_000_000_000_000_000); err != nil {
			t.Fatal(err)
		}
		for _, id := range ids {
			key, ok := orderedkey.AppendJSONString(nil, []byte(`"`+id+`"`), orderedkey.Ascending)
			if !ok {
				t.Fatal("key encoding")
			}
			if _, err := sess.Put(ctx, key, []byte(`{"id":"`+id+`","value":"v-`+id+`"}`)); err != nil {
				t.Fatalf("put %s: %v", id, err)
			}
		}
		return mustRF3State(t, ctx, cluster.owners[leader], group).Status.Applied
	}

	// 1) Two acknowledged writes close on every replica at the same index.
	leader := waitRF3Leader(t, ctx, cluster.owners[:], nil, group)
	applied1 := putDocs(leader, "a", "b")
	closed1 := closedAt(nil, applied1)
	follower1, follower2 := (leader+1)%multiGroupRF3Voters, (leader+2)%multiGroupRF3Voters
	owners[leader].readIndexCalls.Store(0)
	owners[leader].pointReadCalls.Store(0)
	requireRows(follower1, closed1, 2)
	requireRows(follower2, closed1, 2)
	if owners[leader].readIndexCalls.Load() != 0 || owners[leader].pointReadCalls.Load() != 0 {
		t.Fatalf("follower ReadStale contacted the leader: readIndex=%d point=%d",
			owners[leader].readIndexCalls.Load(), owners[leader].pointReadCalls.Load())
	}

	// 2) The group is idle: a cut above its closure stays refused until a
	// stale-read demand ticks the clock past it.
	idleCut := hlc.Timestamp{WallTime: time.Now().UnixNano()}
	if !closed1.Less(idleCut) {
		t.Fatalf("closure %s is not behind the idle cut %s", closed1, idleCut)
	}
	requireNotClosed(follower1, idleCut)
	if err := demand(leader); err != nil {
		t.Fatalf("stale-read demand on leader %d: %v", leader, err)
	}
	ticked := waitClosedPast(follower1, idleCut)
	waitClosedPast(follower2, idleCut)
	requireRows(follower1, idleCut, 2)
	tickIndex := mustRF3State(t, ctx, cluster.owners[follower1], group).Status.Applied
	if tickIndex != applied1+1 || closedAt(nil, tickIndex) != ticked {
		t.Fatalf("the tick applied at %d closing %s, want one entry after %d", tickIndex, ticked, applied1)
	}

	// 3) Leader change: the old leader is partitioned and a new leader of a
	// higher term writes. The old leader applies nothing newer, so it closes
	// nothing newer, and a tick it appends alone never commits.
	oldLeader := leader
	cluster.network.isolate(oldLeader)
	defer cluster.network.heal(oldLeader)
	if st := mustRF3State(t, ctx, cluster.owners[oldLeader], group); st.Status.LeaderID == st.Identity.MemberID {
		demandCtx, demandCancel := context.WithTimeout(ctx, 200*time.Millisecond)
		_, _ = cluster.owners[oldLeader].ReadLinearizableBarrier(demandCtx, raftservice.LinearizableBarrierRequest{
			Fence: st.Fence(), Capability: serviceauthz.CapabilityDataRead, StaleReadDemand: true,
		})
		demandCancel()
	}
	isolated := map[int]bool{oldLeader: true}
	newLeader := waitRF3Leader(t, ctx, cluster.owners[:], isolated, group)
	applied2 := putDocs(newLeader, "c", "d")
	closed2 := closedAt(isolated, applied2)
	newFollower := follower1
	if newLeader == follower1 {
		newFollower = follower2
	}
	requireRows(newFollower, closed2, 4)
	old := mustRF3State(t, ctx, cluster.owners[oldLeader], group).Status
	if old.Applied >= applied2 || !old.ClosedTimestamp.Less(closed2) || old.ClosedTimestamp != ticked {
		t.Fatalf("partitioned old leader applied %d closed %s; new term closed %s at %d",
			old.Applied, old.ClosedTimestamp, closed2, applied2)
	}
	requireNotClosed(oldLeader, closed2)
	var directCut raftservice.LinearizableDataReadCut
	if err := cluster.owners[oldLeader].ReadFollowerDataInto(ctx, raftservice.FollowerDataReadRequest{
		Fence: mustRF3State(t, ctx, cluster.owners[oldLeader], group).Fence(), Capability: serviceauthz.CapabilityDataRead,
		ReadCut: ticked, MinimumApplied: applied2,
	}, &directCut); !errors.Is(err, replicatedstate.ErrReadBehind) {
		t.Fatalf("partitioned old leader read with floor %d err=%v, want ErrReadBehind", applied2, err)
	}

	// 4) Healed, the old leader applies the same entries and publishes the
	// same closure at the same index.
	cluster.network.heal(oldLeader)
	if closedAt(nil, applied2) != closed2 {
		t.Fatalf("healed old leader closed differently at %d", applied2)
	}
	requireRows(oldLeader, closed2, 4)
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
