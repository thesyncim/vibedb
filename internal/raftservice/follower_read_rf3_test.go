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

	// Execute ReadStale at t1 AND with empty ReadCut on non-leader follower1.
	for _, readCut := range []hlc.Timestamp{t1, {}} {
		call = makeFollowerCall(follower1, `SELECT id FROM docs ORDER BY id`, shardservice.ReadStale, readCut)
		res, err = remote.DoReplicatedCall(ctx, route.Replicas[follower1], &call)
		if err != nil {
			t.Fatalf("follower1 ReadStale(%v) err: %v", readCut, err)
		}
		if res.Response.Kind != shardservice.ReplicatedQueryResult || res.SQL == nil ||
			res.SQL.Kind != shardservice.ResponseRows || len(res.SQL.Rows) != 2 {
			t.Fatalf("follower1 ReadStale(%v) = (%+v, sql=%+v), want 2 rows", readCut, res.Response, res.SQL)
		}
	}
	if owners[leader].readIndexCalls.Load() != 0 || owners[leader].pointReadCalls.Load() != 0 {
		t.Fatalf("follower ReadStale contacted leader: readIndex=%d point=%d, want 0/0",
			owners[leader].readIndexCalls.Load(), owners[leader].pointReadCalls.Load())
	}
	if owners[follower1].followerReadCalls.Load() != 2 {
		t.Fatalf("follower1 followerReadCalls = %d, want 2", owners[follower1].followerReadCalls.Load())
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

func TestRF3AutomaticClosedTimestampPropagationAndFailover(t *testing.T) {
	cluster := newMultiGroupRF3Cluster(t, 1)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	group := cluster.groups[0].key
	groupTrackerID := raftservice.ClosedTimestampGroupID(group)

	var trackers [multiGroupRF3Voters]*hlc.ClosedTimestampTracker
	var clocks [multiGroupRF3Voters]*hlc.Clock
	type routedUpdate struct {
		from   int
		update raftservice.ClosedTimestampUpdate
	}
	// Bounded non-blocking delivery channel per target node so leader Publish
	// never blocks the serialized Owner loop.
	var inbox [multiGroupRF3Voters]chan routedUpdate
	deliverCtx, stopDelivery := context.WithCancel(ctx)
	var deliverDone [multiGroupRF3Voters]chan struct{}

	for m := 0; m < multiGroupRF3Voters; m++ {
		trackers[m] = hlc.NewClosedTimestampTracker()
		clocks[m] = hlc.NewClock(nil, hlc.DefaultMaxOffset)
		cluster.owners[m].BindClosedTimestampTracker(trackers[m])
		inbox[m] = make(chan routedUpdate, 64)
		deliverDone[m] = make(chan struct{})
		target := m
		go func() {
			defer close(deliverDone[target])
			for {
				select {
				case <-deliverCtx.Done():
					return
				case msg := <-inbox[target]:
					cluster.network.mu.Lock()
					blocked := cluster.network.blocked[msg.from][target]
					cluster.network.mu.Unlock()
					if blocked {
						continue
					}
					_, _ = cluster.owners[target].ApplyClosedTimestampUpdate(deliverCtx, msg.update)
				}
			}
		}()
	}
	t.Cleanup(func() {
		stopDelivery()
		for m := 0; m < multiGroupRF3Voters; m++ {
			<-deliverDone[m]
		}
	})

	for m := 0; m < multiGroupRF3Voters; m++ {
		sender := m
		if err := cluster.owners[m].BindClosedTimestampPropagation(raftservice.ClosedTimestampPropagationConfig{
			Clock:          clocks[m],
			TargetDuration: 15 * time.Millisecond,
			EmitInterval:   5 * time.Millisecond,
			Publish: func(u raftservice.ClosedTimestampUpdate) {
				for target := 0; target < multiGroupRF3Voters; target++ {
					if target == sender {
						continue
					}
					select {
					case inbox[target] <- routedUpdate{from: sender, update: u}:
					default:
					}
				}
			},
		}); err != nil {
			t.Fatalf("BindClosedTimestampPropagation(%d): %v", m, err)
		}
	}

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
	follower1, follower2 := followers[0], followers[1]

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

	openSession := func(targetLeader int, clientByte byte) *gateway.NativeSession {
		t.Helper()
		exec, err := gateway.NewReplicatedExecutor(nodeClients[targetLeader], 4, 3*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		sess, err := gateway.NewNativeSession(gateway.NativeSessionOptions{
			Executor: exec, Route: route, Distribution: string(route.Distribution), Shard: string(route.Shard),
			Tenant: []byte("tenant"), ClientID: replication.ID128{clientByte}, ProposalCapability: serviceauthz.CapabilityDataWrite,
			Resolver: gateway.BaseRelationResolver{Relation: 1}, MaxRelationBatches: 4, MaxMutations: 8,
			InitialCommandBytes: 512, MaxCommandBytes: 1 << 20,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := sess.Open(ctx, 2_000_000_000_000_000_000); err != nil {
			t.Fatal(err)
		}
		return sess
	}
	putDoc := func(sess *gateway.NativeSession, id string) {
		t.Helper()
		key, ok := orderedkey.AppendJSONString(nil, []byte(`"`+id+`"`), orderedkey.Ascending)
		if !ok {
			t.Fatal("key encoding")
		}
		if _, err := sess.Put(ctx, key, []byte(`{"id":"`+id+`","value":"v-`+id+`"}`)); err != nil {
			t.Fatalf("put %s: %v", id, err)
		}
	}

	// 1) Commit rows ("a", "b") through initial leader with ZERO manual AdvanceClosedTimestamp calls.
	sess1 := openSession(leader, 0x61)
	putDoc(sess1, "a")
	putDoc(sess1, "b")
	afterWrite1TS := clocks[leader].Now()

	leaderState1, err := cluster.owners[leader].Probe(ctx, group)
	if err != nil {
		t.Fatal(err)
	}
	applied1 := leaderState1.Status.Applied
	term1 := leaderState1.Status.Term
	waitRF3Applied(t, ctx, cluster.owners[:], nil, group, applied1)

	// Non-leader followers automatically receive closedTS > afterWrite1TS from leader.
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

	// 2) Leader failover: isolate old leader, elect new leader in a higher term,
	// commit ("c", "d"), and verify automatic monotonic closed-timestamp advancement.
	oldLeader := leader
	oldLeaderTSBeforeFailover := trackers[oldLeader].SafeFollowerReadTS(groupTrackerID)
	cluster.network.isolate(oldLeader)
	defer cluster.network.heal(oldLeader)

	// Wait for a new leader among {follower1, follower2} in a higher term.
	var newLeader, newFollower int
	electDeadline := time.Now().Add(10 * time.Second)
	for {
		if time.Now().After(electDeadline) {
			t.Fatal("timed out waiting for new leader after isolating old leader")
		}
		found := false
		for _, candidate := range []int{follower1, follower2} {
			st, err := cluster.owners[candidate].Probe(ctx, group)
			if err == nil && st.Status.Term > term1 && st.Status.LeaderID == st.Identity.MemberID {
				newLeader = candidate
				if candidate == follower1 {
					newFollower = follower2
				} else {
					newFollower = follower1
				}
				found = true
				break
			}
		}
		if found {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	sess2 := openSession(newLeader, 0x62)
	putDoc(sess2, "c")
	putDoc(sess2, "d")
	afterWrite2TS := clocks[newLeader].Now()

	newLeaderState, err := cluster.owners[newLeader].Probe(ctx, group)
	if err != nil {
		t.Fatal(err)
	}
	applied2 := newLeaderState.Status.Applied
	if applied2 <= applied1 {
		t.Fatalf("applied2=%d did not advance past applied1=%d", applied2, applied1)
	}
	waitRF3Applied(t, ctx, []*Owner{cluster.owners[newLeader], cluster.owners[newFollower]}, nil, group, applied2)

	// New follower automatically receives closedTS strictly advancing past both f1TS1 and afterWrite2TS.
	minTargetTS := afterWrite2TS
	if minTargetTS.Less(f1TS1) {
		minTargetTS = f1TS1
	}
	newFollowerTS := waitClosedTSAfter(newFollower, minTargetTS)
	if !f1TS1.Less(newFollowerTS) {
		t.Fatalf("post-failover closedTS=%v did not advance monotonically past %v", newFollowerTS, f1TS1)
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

	// 3) Partitioned / lagging oldLeader MUST reject reads past its last applied closedTS.
	oldState, err := cluster.owners[oldLeader].Probe(ctx, group)
	if err != nil {
		t.Fatal(err)
	}
	if err := cluster.owners[oldLeader].ReadFollowerDataInto(ctx, raftservice.FollowerDataReadRequest{
		Fence: oldState.Fence(), Capability: serviceauthz.CapabilityDataRead,
		ReadCut: oldLeaderTSBeforeFailover, MinimumApplied: applied2,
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

	// 4) Heal oldLeader: it rejoins, catches up, automatically receives closedTS >= newFollowerTS,
	// and serves all 4 rows locally!
	cluster.network.heal(oldLeader)
	waitRF3Applied(t, ctx, cluster.owners[:], nil, group, applied2)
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
