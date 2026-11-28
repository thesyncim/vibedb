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
