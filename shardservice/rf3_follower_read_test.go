package shardservice

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/internal/storeio"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
)

type rf3TestNetwork struct {
	mu        sync.Mutex
	addresses [3]string
	isolated  [3]bool
	conns     map[*rf3TestConn]struct{}
}

type rf3TestConn struct {
	net.Conn
	from int
	to   int
	net  *rf3TestNetwork
}

func (c *rf3TestConn) Close() error {
	c.net.mu.Lock()
	delete(c.net.conns, c)
	c.net.mu.Unlock()
	return c.Conn.Close()
}

func (n *rf3TestNetwork) dial(ctx context.Context, from, to int) (net.Conn, error) {
	n.mu.Lock()
	blocked := n.isolated[from] || n.isolated[to]
	addr := n.addresses[to]
	n.mu.Unlock()
	if blocked {
		return nil, errors.New("rf3 test network: isolated")
	}
	raw, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	wrapped := &rf3TestConn{Conn: raw, from: from, to: to, net: n}
	n.mu.Lock()
	if n.isolated[from] || n.isolated[to] {
		n.mu.Unlock()
		_ = raw.Close()
		return nil, errors.New("rf3 test network: isolated")
	}
	n.conns[wrapped] = struct{}{}
	n.mu.Unlock()
	return wrapped, nil
}

func (n *rf3TestNetwork) isolate(member int) {
	n.mu.Lock()
	n.isolated[member] = true
	var toClose []*rf3TestConn
	for c := range n.conns {
		if c.from == member || c.to == member {
			toClose = append(toClose, c)
		}
	}
	n.mu.Unlock()
	for _, c := range toClose {
		_ = c.Close()
	}
}

func (n *rf3TestNetwork) heal(member int) {
	n.mu.Lock()
	n.isolated[member] = false
	n.mu.Unlock()
}

type rf3SQLTestCluster struct {
	group      raftmember.GroupKey
	bases      [3]sqldriver.ReplicatedShardStoreIdentity
	owners     [3]*raftservice.Owner
	peers      [3]*raftservice.AuthenticatedPeerRuntime
	cancels    [3]context.CancelFunc
	listeners  [3]net.Listener
	pulses     [3]chan struct{}
	network    rf3TestNetwork
	stopPulses chan struct{}
}

func newRF3SQLTestCluster(t testing.TB) *rf3SQLTestCluster {
	t.Helper()
	cluster := &rf3SQLTestCluster{stopPulses: make(chan struct{})}
	cluster.network.conns = make(map[*rf3TestConn]struct{})

	walOpts := raftstore.Options{
		MaxFileBytes: 256 << 20, MaxRecordBytes: raftstore.DefaultMaxRecordBytes,
		MaxRecords: 4096, MaxEntries: 16384, MaxLiveBytes: raftstore.DefaultMaxLiveBytes,
	}
	var runtimes [3]*raftmember.Runtime
	var reads [3]*sqldriver.ReplicatedApply
	for member := 0; member < 3; member++ {
		runtimes[member], cluster.bases[member], reads[member] = newRF3MemberRuntime(t, uint64(member+1), walOpts)
	}
	cluster.group = runtimes[0].Identity().Group

	var nodes [3]rafttransport.NodeID
	members := make([]rafttransport.Member, 0, 3)
	for member := 0; member < 3; member++ {
		nodes[member][0] = byte(member + 1)
		members = append(members, rafttransport.Member{
			Group: cluster.group, ReplicaSetVersion: 1,
			MemberID: uint64(member + 1), Node: nodes[member],
			Role: rafttransport.MemberVoter,
		})
	}
	limits := rafttransport.Limits{MaxGroups: 1, MaxMembers: 3}
	domain := rafttransport.TrustDomain{
		ClusterID:          cluster.group.ClusterID,
		ClusterIncarnation: cluster.group.ClusterIncarnation,
	}
	tlsAuth := newShardTLSAuthority(t)
	var peerTLS [3]*rafttransport.PeerTLS
	for member := 0; member < 3; member++ {
		peerTLS[member] = tlsAuth.profile(t, rafttransport.PeerIdentity{
			TrustDomain: domain, Node: nodes[member],
		})
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		cluster.listeners[member] = listener
		cluster.network.addresses[member] = listener.Addr().String()
	}

	peersDir := make([]rafttransport.PhysicalPeer, 3)
	for member := 0; member < 3; member++ {
		peersDir[member] = rafttransport.PhysicalPeer{
			NodeID:           peerTLS[member].LocalIdentity().Node,
			TrustDomain:      peerTLS[member].LocalIdentity().TrustDomain,
			Incarnation:      1,
			Revision:         1,
			ServiceKeyDigest: peerTLS[member].LocalServiceKeyDigest(),
			State:            rafttransport.PeerEnrolled,
		}
	}

	deadline := func() time.Time { return time.Now().Add(10 * time.Second) }
	for member := 0; member < 3; member++ {
		registry, err := rafttransport.NewStaticRegistryWithDirectory(nodes[member], members, peersDir, 1, limits)
		if err != nil {
			t.Fatal(err)
		}
		serving, err := raftserve.NewRegistry(raftserve.Limits{
			MaxGroups: 1, MaxOutstandingIdentities: 64,
			MaxOutstandingAttempts: 128, MaxWaiters: 128,
			MaxAttemptsPerIdentity:     4,
			MaxRetainedCompletionBytes: 64 * int64(replicatedstate.MaxCompletionEnvelopeBytes),
		})
		if err != nil {
			t.Fatal(err)
		}
		host, err := serving.NewHost(multiraft.Limits{
			MaxGroups: 1, MaxQueueItems: 256, MaxQueueBytes: 64 << 20,
			MaxGroupItems: 128, MaxGroupBytes: 32 << 20,
			MaxOutboxItems: 256, MaxOutboxBytes: 64 << 20,
			MaxPendingTicks: 16,
		})
		if err != nil {
			t.Fatal(err)
		}
		rt := runtimes[member]
		if err := host.Add(rt); err != nil {
			t.Fatal(err)
		}
		identities := []raftmember.RuntimeIdentity{rt.Identity()}
		auth := cluster.bases[member].Binding.Authority
		fences := []raftservice.CommandFence{{
			ReplicaSetVersion:      1,
			ActivePolicyGeneration: auth.ActivePolicyGeneration,
			ProtectionEpoch:        auth.ProtectionEpoch,
			OwnershipEpoch:         auth.OwnershipEpoch,
			SchemaGeneration:       auth.SchemaGeneration,
			RelationManifestDigest: rt.Identity().RelationManifestDigest,
			RoutingVersion:         auth.RoutingVersion,
			RouteGeneration:        auth.RouteGeneration,
		}}
		cluster.pulses[member] = make(chan struct{}, 1)
		metrics := new(raftservice.ProgressMetrics)
		if err := metrics.ConfigureGroups(identities); err != nil {
			t.Fatal(err)
		}
		localMember := member
		remoteNodes := make([]rafttransport.NodeID, 0, 2)
		for remote := 0; remote < 3; remote++ {
			if remote != member {
				remoteNodes = append(remoteNodes, nodes[remote])
			}
		}
		peer, err := raftservice.NewAuthenticatedPeerRuntime(raftservice.AuthenticatedPeerOptions{
			Registry: registry, TLS: peerTLS[member],
			Dial: func(ctx context.Context, node rafttransport.NodeID) (net.Conn, error) {
				for remote := range nodes {
					if nodes[remote] == node {
						return cluster.network.dial(ctx, localMember, remote)
					}
				}
				return nil, rafttransport.ErrNodeNotFound
			},
			Listener: cluster.listeners[member], HandshakeDeadline: deadline, MaxInboundStreams: 8,
			Owner: raftservice.Options{
				Registry: serving, Host: host, Members: identities, CommandFences: fences,
				ReadSources:                []raftservice.ReadSource{reads[member]},
				TransactionRecoverySources: []raftservice.TransactionRecoverySource{reads[member]},
				Pulse:                      cluster.pulses[member],
				ProgressMetrics:            metrics,
				Limits: raftservice.Limits{
					MaxIngressItems: 128, MaxIngressBytes: 64 << 20,
					MaxPendingProposalItems: 64, MaxPendingProposalBytes: 64 << 20,
					MaxPendingReadItems: 64, MaxPendingReadBytes: 64 << 20,
					MaxPendingOutboundBytes: 64 << 20,
				},
			},
			Transport: rafttransport.OrdinaryTransportOptions{
				Peers: remoteNodes,
				Queue: rafttransport.QueueLimits{
					PerPeerFrames: 64, PerPeerBytes: 8 << 20,
					GlobalFrames: 128, GlobalBytes: 16 << 20,
				},
				Coalesce: rafttransport.CoalesceLimits{
					MaxFrames: 8, MaxBytes: 1 << 20,
					RetainedBytes: rafttransport.DefaultRetainedFrameBytes,
				},
				Wait: rafttransport.WaitWithTimer,
				Backoff: func(failures uint32) time.Duration {
					return time.Duration(failures) * time.Millisecond
				},
				MaxReconnectDelay:  time.Second,
				WriteDeadline:      deadline,
				RetainedFrameBytes: rafttransport.DefaultRetainedFrameBytes,
			},
			Receiver: rafttransport.OrdinaryReceiverOptions{
				ReadDeadline:       deadline,
				RetainedFrameBytes: rafttransport.DefaultRetainedFrameBytes,
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		cluster.peers[member] = peer
		cluster.owners[member] = peer.Owner()
	}
	for member := 0; member < 3; member++ {
		peerCtx, cancel := context.WithCancel(context.Background())
		cluster.cancels[member] = cancel
		go func(m int, c context.Context) {
			_ = cluster.peers[m].Run(c)
		}(member, peerCtx)
	}
	for member := 0; member < 3; member++ {
		select {
		case <-cluster.peers[member].Started():
		case <-time.After(5 * time.Second):
			t.Fatalf("peer %d did not start", member)
		}
	}

	go func() {
		ticker := time.NewTicker(50 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-cluster.stopPulses:
				return
			case <-ticker.C:
				for _, pulse := range cluster.pulses {
					select {
					case pulse <- struct{}{}:
					default:
					}
				}
			}
		}
	}()

	t.Cleanup(func() {
		close(cluster.stopPulses)
		for member := 0; member < 3; member++ {
			if cluster.cancels[member] != nil {
				cluster.cancels[member]()
			}
			if cluster.listeners[member] != nil {
				_ = cluster.listeners[member].Close()
			}
		}
		for member := 0; member < 3; member++ {
			if cluster.owners[member] != nil {
				select {
				case <-cluster.owners[member].Done():
				case <-time.After(5 * time.Second):
				}
			}
		}
	})
	return cluster
}

func newRF3MemberRuntime(
	t testing.TB,
	memberID uint64,
	walOptions raftstore.Options,
) (*raftmember.Runtime, sqldriver.ReplicatedShardStoreIdentity, *sqldriver.ReplicatedApply) {
	t.Helper()
	identity := raftstore.Identity{
		Distribution: "docs", Shard: "all",
		AllocationGeneration: 7, MemberID: memberID,
	}
	for index := range identity.ClusterID {
		identity.ClusterID[index] = byte(index + 1)
		identity.ClusterIncarnation[index] = byte(index + 21)
		identity.ShardIncarnation[index] = byte(index + 41)
		identity.GroupID[index] = byte(index + 61)
		identity.StoreID[index] = byte(index+81) ^ byte(memberID)
	}
	key := raftstore.Key{ID: "rf3-follower-key", Wrapped: []byte("opaque-wrapped-key")}
	for index := range key.Material {
		key.Material[index] = byte(index + 1)
	}
	baseIndex, baseTerm := uint64(1), uint64(1)
	storageRoot := t.TempDir()
	wal, err := raftstore.Create(
		filepath.Join(storageRoot, "member.wal"), identity, key,
		raftstore.Bootstrap{TopologyRecoveryEpoch: 3, Snapshot: &pb.Snapshot{
			Data: []byte("rf3-follower-bootstrap"),
			Metadata: &pb.SnapshotMetadata{Index: &baseIndex, Term: &baseTerm,
				ConfState: &pb.ConfState{Voters: []uint64{1, 2, 3}}},
		}},
		walOptions,
	)
	if err != nil {
		t.Fatal(err)
	}
	database, err := sqldriver.InitializeShardStore(
		filepath.Join(storageRoot, "member.vdb"), sqldriver.ShardStoreBinding{
			Distribution:         distribution.DistributionName(identity.Distribution),
			Shard:                distribution.ShardID(identity.Shard),
			AllocationGeneration: distribution.ShardAllocationGeneration(identity.AllocationGeneration),
		},
	)
	if err != nil {
		_ = wal.Close()
		t.Fatal(err)
	}
	session, err := database.NewSession(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	prepared, prepareErr := session.Prepare(context.Background(), `CREATE TABLE docs (PRIMARY KEY (id))`)
	if prepareErr == nil {
		_, prepareErr = prepared.Exec(context.Background(), nil)
	}
	if prepared != nil {
		prepareErr = errors.Join(prepareErr, prepared.Close())
	}
	if err := errors.Join(prepareErr, session.Close()); err != nil {
		t.Fatal(err)
	}
	authority := sqldriver.ReplicatedAuthorityProfile{
		ActivePolicyGeneration: 5, ProtectionEpoch: 7, OwnershipEpoch: 11,
		SchemaGeneration: 13, RoutingVersion: 17, RouteGeneration: 19,
	}
	base, err := raftmember.BindPreparedSQL(wal, database, authority, "docs")
	if errors.Is(err, storeio.ErrStrictAllocationUnsupported) {
		_ = database.Close()
		_ = wal.Close()
		if os.Getenv("VIBEDB_RF3_QUORUM_QUALIFICATION") == "1" {
			t.Fatalf("strict allocation required: %v", err)
		}
		t.Skipf("strict allocation unsupported: %v", err)
	}
	if err != nil {
		t.Fatal(err)
	}
	apply, _, err := raftmember.OpenPreparedApply(
		wal, database, authority, base, sqldriver.ReplicatedApplyOptions{
			MaxSessions: 32, RetryWindow: 8,
			TxnLimits: durable.TxnLimits{MaxCollections: 8, MaxDocuments: 1024, MaxBytes: 64 << 20},
			Placement: sqldriver.ReplicatedPlacementProfile{
				Format: sqldriver.ReplicatedPlacementProfileFormat, ShardKey: "/id",
				TupleVersion:  distribution.CurrentTupleVersion,
				MapperVersion: distribution.NativeMapperVersion,
				Range:         distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}},
			},
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	bootstrap, err := wal.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := apply.InstallSnapshot(bootstrap); err != nil {
		t.Fatal(err)
	}
	runtime, err := raftmember.AdoptPipelinedRuntime(wal, database, apply)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = database.Close()
		_ = wal.Close()
	})
	return runtime, base, apply
}

func waitRF3SQLClusterLeader(t testing.TB, ctx context.Context, owners [3]*raftservice.Owner, group raftmember.GroupKey) int {
	t.Helper()
	for ctx.Err() == nil {
		leader := -1
		var term uint64
		consistent := true
		for _, owner := range owners {
			st, err := owner.Probe(ctx, group)
			if err != nil || st.Status.LeaderID == 0 {
				consistent = false
				break
			}
			cand := int(st.Status.LeaderID - 1)
			if leader == -1 {
				leader, term = cand, st.Status.Term
			} else if leader != cand || term != st.Status.Term {
				consistent = false
				break
			}
		}
		if consistent && leader >= 0 {
			st, err := owners[leader].Probe(ctx, group)
			if err == nil && st.Status.MemberID == st.Status.LeaderID && st.Status.Term == term {
				return leader
			}
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("RF3 leader election: %v", context.Cause(ctx))
	return -1
}

func waitRF3SQLClusterApplied(t testing.TB, ctx context.Context, owners []*raftservice.Owner, group raftmember.GroupKey, index uint64) {
	t.Helper()
	for ctx.Err() == nil {
		ready := true
		for _, owner := range owners {
			st, err := owner.Probe(ctx, group)
			if err != nil || st.Status.Applied < index {
				ready = false
				break
			}
		}
		if ready {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("RF3 apply %d: %v", index, context.Cause(ctx))
}

func rf3TestCommand(
	base sqldriver.ReplicatedShardStoreIdentity,
	kind replication.CommandKind,
	epoch, seq uint64,
	mutations []replication.Mutation,
) replication.Command {
	b := base.Binding
	cmd := replication.Command{
		Kind:                   kind,
		ClusterID:              b.ClusterID,
		ClusterIncarnation:     b.ClusterIncarnation,
		TopologyRecoveryEpoch:  b.TopologyRecoveryEpoch,
		Distribution:           b.Distribution,
		Shard:                  b.Shard,
		AllocationGeneration:   b.AllocationGeneration,
		ShardIncarnation:       b.ShardIncarnation,
		GroupID:                b.GroupID,
		ReplicaSetVersion:      1,
		ActivePolicyGeneration: b.Authority.ActivePolicyGeneration,
		ProtectionEpoch:        b.Authority.ProtectionEpoch,
		OwnershipEpoch:         b.Authority.OwnershipEpoch,
		SchemaGeneration:       b.Authority.SchemaGeneration,
		RoutingVersion:         b.Authority.RoutingVersion,
		RouteGeneration:        b.Authority.RouteGeneration,
		Tenant:                 []byte("tenant"),
		ClientID:               replication.ID128{0x77},
		ClientEpoch:            epoch,
		ClientSequence:         seq,
		Fingerprint:            sha256.Sum256([]byte{byte(kind), byte(seq)}),
	}
	if len(mutations) != 0 {
		cmd.Batches = []replication.RelationMutationBatch{{Relation: 1, Mutations: mutations}}
	}
	return cmd
}

// TestReplicatedServerRF3DirectOwnerFollowerReadSQL proves that a live
// shardservice.ReplicatedServer backed DIRECTLY by *raftservice.Owner (with no
// ReplicatedSQLFollowerReadOwner wrapper) executes ReadStale SQL queries on a
// non-leader follower via ReadFollowerDataInto with exact rows and
// ObservedTimestamp, without contacting the leader, and fails closed on
// unclosed or lagging followers.
func TestReplicatedServerRF3DirectOwnerFollowerReadSQL(t *testing.T) {
	cluster := newRF3SQLTestCluster(t)
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()

	group := cluster.group
	if err := cluster.owners[0].Campaign(ctx, group); err != nil {
		t.Fatal(err)
	}
	leader := waitRF3SQLClusterLeader(t, ctx, cluster.owners, group)
	waitRF3SQLClusterApplied(t, ctx, cluster.owners[:], group, 2)

	var followers []int
	for m := 0; m < 3; m++ {
		if m != leader {
			followers = append(followers, m)
		}
	}
	follower1, follower2 := followers[0], followers[1]

	// Wire ReplicatedServer DIRECTLY to *raftservice.Owner (no adapter).
	var servers [3]*ReplicatedServer
	var trackers [3]*hlc.ClosedTimestampTracker
	for m := 0; m < 3; m++ {
		tracker := hlc.NewClosedTimestampTracker()
		trackers[m] = tracker
		cluster.owners[m].BindClosedTimestampTracker(tracker)

		srv, err := NewReplicatedServer(cluster.owners[m], DefaultReplicatedInFlightFrameBytes, 3*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		// Deliberately leave follower1's ReplicatedServer tracker unbound so
		// ReplicatedServer proves it resolves owner.ClosedTimestampTracker() directly;
		// bind explicitly on follower2 and leader.
		if m != follower1 {
			srv.BindClosedTimestampTracker(tracker)
		}
		servers[m] = srv
	}

	// Open a replicated write session on the leader and commit ("a", "b").
	leaderState, err := cluster.owners[leader].Probe(ctx, group)
	if err != nil {
		t.Fatal(err)
	}
	openCmd := rf3TestCommand(cluster.bases[leader], replication.CommandSessionOpen, 0, 1, nil)
	openCmd.NextDeadlineUnixNano = 2_000_000_000_000_000_000
	openBytes, err := replication.AppendCommand(nil, openCmd)
	if err != nil {
		t.Fatal(err)
	}
	openRes, err := cluster.owners[leader].Submit(ctx, leaderState.Fence(), openBytes)
	if err != nil {
		t.Fatalf("open session: %v", err)
	}
	openCompletion, err := replication.OpenCompletion(openRes.Completion)
	if err != nil {
		t.Fatalf("decode session open completion: %v", err)
	}
	sessionEpoch := openCompletion.ClientEpoch
	var nextSeq uint64 = 2
	commitDoc := func(id string) uint64 {
		t.Helper()
		key, ok := orderedkey.AppendJSONString(nil, []byte(`"`+id+`"`), orderedkey.Ascending)
		if !ok {
			t.Fatal("encode key")
		}
		cmd := rf3TestCommand(cluster.bases[leader], replication.CommandMutationBatch, sessionEpoch, nextSeq, []replication.Mutation{{
			Kind:  replication.MutationPut,
			Key:   key,
			Value: []byte(`{"id":"` + id + `","value":"v-` + id + `"}`),
		}})
		nextSeq++
		raw, err := replication.AppendCommand(nil, cmd)
		if err != nil {
			t.Fatal(err)
		}
		st, err := cluster.owners[leader].Probe(ctx, group)
		if err != nil {
			t.Fatal(err)
		}
		res, err := cluster.owners[leader].Submit(ctx, st.Fence(), raw)
		if err != nil {
			t.Fatalf("submit %s: %v", id, err)
		}
		return res.Outcome.AppliedIndex
	}

	commitDoc("a")
	applied1 := commitDoc("b")
	waitRF3SQLClusterApplied(t, ctx, cluster.owners[:], group, applied1)

	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 9

	makeReq := func(member int, sql string, policy ReadPolicy, cut hlc.Timestamp) (*ReplicatedRequest, *ShardRequest) {
		t.Helper()
		st, err := cluster.owners[member].Probe(ctx, group)
		if err != nil {
			t.Fatal(err)
		}
		inner := &ShardRequest{
			Authority:            authority,
			SQL:                  sql,
			Distribution:         distribution.DistributionName(st.Identity.Distribution),
			Shard:                distribution.ShardID(st.Identity.Shard),
			AllocationGeneration: distribution.ShardAllocationGeneration(st.Identity.AllocationGeneration),
			RoutingVersion:       distribution.RoutingVersion(st.Command.RoutingVersion),
			OwnershipEpoch:       distribution.OwnershipEpoch(st.Command.OwnershipEpoch),
			ReadPolicy:           policy,
			ReadCut:              cut,
			ExecutionMode:        ExecutionReadOnly,
			MaxRows:              20,
			MaxResultBytes:       MaxReplicatedSQLResultBytes,
		}
		req := &ReplicatedRequest{
			Operation:     ReplicatedQueryLeader,
			Authority:     authority,
			Capability:    serviceauthz.CapabilityDataRead,
			Fence:         replicatedWireState(st).Fence,
			MaxValueBytes: MaxReplicatedSQLResultBytes,
		}
		return req, inner
	}

	t1 := hlc.Timestamp{WallTime: 10_000, Logical: 1}
	t2 := hlc.Timestamp{WallTime: 20_000, Logical: 1}

	// 1) Before any closed timestamp is advanced: ReadStale on follower1 fails closed.
	req, inner := makeReq(follower1, `SELECT id FROM docs ORDER BY id`, ReadStale, t1)
	resp := servers[follower1].executeReplicatedAuthenticatedCallValidated(ctx, req, true, inner, true)
	if resp.Kind != ReplicatedQueryResult || resp.sqlResult == nil ||
		resp.sqlResult.Kind != ResponseError || resp.sqlResult.ErrorKind != ErrorReadCutNotClosed {
		t.Fatalf("unclosed follower1 ReadStale = (%+v, sql=%+v), want ErrorReadCutNotClosed", resp, resp.sqlResult)
	}

	// 2) Advance closed timestamp on both followers to (t1, applied1).
	if adv, err := cluster.owners[follower1].AdvanceClosedTimestamp(ctx, group, t1, applied1); err != nil || !adv {
		t.Fatalf("follower1 AdvanceClosedTimestamp(t1) = (%v, %v)", adv, err)
	}
	if adv, err := cluster.owners[follower2].AdvanceClosedTimestamp(ctx, group, t1, applied1); err != nil || !adv {
		t.Fatalf("follower2 AdvanceClosedTimestamp(t1) = (%v, %v)", adv, err)
	}

	// An empty ReadCut would be an unbounded staleness: the replicated path
	// refuses it instead of serving whatever this replica last closed.
	req, inner = makeReq(follower1, `SELECT id FROM docs ORDER BY id`, ReadStale, hlc.Timestamp{})
	resp = servers[follower1].executeReplicatedAuthenticatedCallValidated(ctx, req, true, inner, true)
	if resp.Kind != ReplicatedQueryResult || resp.sqlResult == nil ||
		resp.sqlResult.Kind != ResponseError || resp.sqlResult.ErrorKind != ErrorUnsupportedReadPolicy {
		t.Fatalf("empty-cut follower1 ReadStale = (%+v, sql=%+v), want ErrorUnsupportedReadPolicy", resp, resp.sqlResult)
	}

	// Verify ReadStale at explicit t1 executes directly on non-leader
	// follower1 (both semantic in-process and encoded wire path) and returns
	// exact committed rows + ObservedTimestamp == t1.
	for _, readCut := range []hlc.Timestamp{t1} {
		req, inner = makeReq(follower1, `SELECT id FROM docs ORDER BY id`, ReadStale, readCut)
		resp = servers[follower1].executeReplicatedAuthenticatedCallValidated(ctx, req, true, inner, true)
		if resp.Kind != ReplicatedQueryResult || resp.sqlResult == nil ||
			resp.sqlResult.Kind != ResponseRows || len(resp.sqlResult.Rows) != 2 {
			t.Fatalf("semantic follower1 ReadStale(%v) = (%+v, sql=%+v), want 2 rows", readCut, resp, resp.sqlResult)
		}
		if got := resp.sqlResult.ObservedTimestamp(); got != t1 {
			t.Fatalf("semantic follower1 ReadStale(%v) ObservedTimestamp = %v, want %v", readCut, got, t1)
		}
		if string(resp.sqlResult.Rows[0][0].Bytes) != `"a"` || string(resp.sqlResult.Rows[1][0].Bytes) != `"b"` {
			t.Fatalf("semantic follower1 rows = [%s, %s], want [\"a\", \"b\"]",
				resp.sqlResult.Rows[0][0].Bytes, resp.sqlResult.Rows[1][0].Bytes)
		}
		if resp.readLease != nil {
			resp.readLease.Release()
		}

		// Also verify wire-encoded path preserves rows + ObservedTimestamp.
		var encodedReq bytes.Buffer
		if err := EncodeRequest(&encodedReq, inner); err != nil {
			t.Fatal(err)
		}
		wireReq := *req
		wireReq.Query = encodedReq.Bytes()
		wireResp := servers[follower1].executeReplicatedAuthenticated(ctx, &wireReq, true)
		if wireResp.Kind != ReplicatedQueryResult {
			t.Fatalf("wire follower1 ReadStale(%v) = %+v, want ReplicatedQueryResult", readCut, wireResp)
		}
		decoded, err := DecodeResponse(bytes.NewReader(wireResp.Value))
		if wireResp.readLease != nil {
			wireResp.readLease.Release()
		}
		if err != nil {
			t.Fatalf("decode wire response: %v", err)
		}
		if decoded.Kind != ResponseRows || len(decoded.Rows) != 2 {
			t.Fatalf("wire follower1 decoded = %+v, want 2 rows", decoded)
		}
		if got := decoded.ObservedTimestamp(); got != t1 {
			t.Fatalf("wire follower1 ReadStale(%v) ObservedTimestamp = %v, want %v", readCut, got, t1)
		}
	}

	// 3) ReadStrong on follower1 still fails closed with ReplicatedNotLeader.
	strongReq, strongInner := makeReq(follower1, `SELECT id FROM docs ORDER BY id`, ReadStrong, hlc.Timestamp{})
	strongResp := servers[follower1].executeReplicatedAuthenticatedCallValidated(ctx, strongReq, true, strongInner, true)
	if strongResp.Kind != ReplicatedNotLeader {
		t.Fatalf("follower1 ReadStrong = %+v, want ReplicatedNotLeader", strongResp)
	}

	// 4) Isolate follower2, commit ("c", "d") on leader + follower1 quorum.
	cluster.network.isolate(follower2)
	defer cluster.network.heal(follower2)

	commitDoc("c")
	applied2 := commitDoc("d")
	waitRF3SQLClusterApplied(t, ctx, []*raftservice.Owner{cluster.owners[leader], cluster.owners[follower1]}, group, applied2)

	// Lagging follower2 cannot advance closed timestamp to (t2, applied2).
	if adv, err := cluster.owners[follower2].AdvanceClosedTimestamp(ctx, group, t2, applied2); !errors.Is(err, replicatedstate.ErrReadBehind) || adv {
		t.Fatalf("lagging follower2 AdvanceClosedTimestamp(t2) = (%v, %v), want (false, ErrReadBehind)", adv, err)
	}
	// Lagging follower2 MUST fail closed on ReadStale(t2).
	lagReq, lagInner := makeReq(follower2, `SELECT id FROM docs ORDER BY id`, ReadStale, t2)
	lagResp := servers[follower2].executeReplicatedAuthenticatedCallValidated(ctx, lagReq, true, lagInner, true)
	if lagResp.Kind != ReplicatedQueryResult || lagResp.sqlResult == nil ||
		lagResp.sqlResult.Kind != ResponseError || lagResp.sqlResult.ErrorKind != ErrorReadCutNotClosed {
		t.Fatalf("lagging follower2 ReadStale(t2) = (%+v, sql=%+v), want ErrorReadCutNotClosed", lagResp, lagResp.sqlResult)
	}
	// Lagging follower2 can still serve already-closed t1 with 2 rows.
	oldReq, oldInner := makeReq(follower2, `SELECT id FROM docs ORDER BY id`, ReadStale, t1)
	oldResp := servers[follower2].executeReplicatedAuthenticatedCallValidated(ctx, oldReq, true, oldInner, true)
	if oldResp.Kind != ReplicatedQueryResult || oldResp.sqlResult == nil ||
		oldResp.sqlResult.Kind != ResponseRows || len(oldResp.sqlResult.Rows) != 2 ||
		oldResp.sqlResult.ObservedTimestamp() != t1 {
		t.Fatalf("lagging follower2 ReadStale(t1) = (%+v, sql=%+v), want 2 rows @ t1", oldResp, oldResp.sqlResult)
	}
	if oldResp.readLease != nil {
		oldResp.readLease.Release()
	}

	// Healthy follower1 advances to (t2, applied2) and serves all 4 rows locally.
	if adv, err := cluster.owners[follower1].AdvanceClosedTimestamp(ctx, group, t2, applied2); err != nil || !adv {
		t.Fatalf("follower1 AdvanceClosedTimestamp(t2) = (%v, %v)", adv, err)
	}
	f1Req, f1Inner := makeReq(follower1, `SELECT id FROM docs ORDER BY id`, ReadStale, t2)
	f1Resp := servers[follower1].executeReplicatedAuthenticatedCallValidated(ctx, f1Req, true, f1Inner, true)
	if f1Resp.Kind != ReplicatedQueryResult || f1Resp.sqlResult == nil ||
		f1Resp.sqlResult.Kind != ResponseRows || len(f1Resp.sqlResult.Rows) != 4 ||
		f1Resp.sqlResult.ObservedTimestamp() != t2 {
		t.Fatalf("follower1 ReadStale(t2) = (%+v, sql=%+v), want 4 rows @ t2", f1Resp, f1Resp.sqlResult)
	}
	if f1Resp.readLease != nil {
		f1Resp.readLease.Release()
	}

	// 5) Concurrent ReadStale queries on follower1 under -race.
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 8 {
				r, in := makeReq(follower1, `SELECT id FROM docs ORDER BY id`, ReadStale, t2)
				res := servers[follower1].executeReplicatedAuthenticatedCallValidated(ctx, r, true, in, true)
				if res.Kind != ReplicatedQueryResult || res.sqlResult == nil ||
					res.sqlResult.Kind != ResponseRows || len(res.sqlResult.Rows) != 4 ||
					res.sqlResult.ObservedTimestamp() != t2 {
					errCh <- errors.New("unexpected concurrent follower ReadStale result")
					return
				}
				if res.readLease != nil {
					res.readLease.Release()
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for e := range errCh {
		t.Fatal(e)
	}
}

func TestReplicatedServerRF3ReadFollowerBarrierAndAppliedFloor(t *testing.T) {
	cluster := newRF3SQLTestCluster(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	group := cluster.group
	if err := cluster.owners[0].Campaign(ctx, group); err != nil {
		t.Fatal(err)
	}
	leader := waitRF3SQLClusterLeader(t, ctx, cluster.owners, group)
	waitRF3SQLClusterApplied(t, ctx, cluster.owners[:], group, 2)
	follower1, follower2 := (leader+1)%3, (leader+2)%3
	var servers [3]*ReplicatedServer
	for m := range servers {
		server, err := NewReplicatedServer(cluster.owners[m], DefaultReplicatedInFlightFrameBytes, 3*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		servers[m] = server
	}

	leaderState, err := cluster.owners[leader].Probe(ctx, group)
	if err != nil {
		t.Fatal(err)
	}
	openCmd := rf3TestCommand(cluster.bases[leader], replication.CommandSessionOpen, 0, 1, nil)
	openCmd.NextDeadlineUnixNano = 2_000_000_000_000_000_000
	openBytes, err := replication.AppendCommand(nil, openCmd)
	if err != nil {
		t.Fatal(err)
	}
	openRes, err := cluster.owners[leader].Submit(ctx, leaderState.Fence(), openBytes)
	if err != nil {
		t.Fatalf("open session: %v", err)
	}
	openCompletion, err := replication.OpenCompletion(openRes.Completion)
	if err != nil {
		t.Fatal(err)
	}
	nextSeq := uint64(2)
	commitDoc := func(id string) uint64 {
		t.Helper()
		key, ok := orderedkey.AppendJSONString(nil, []byte(`"`+id+`"`), orderedkey.Ascending)
		if !ok {
			t.Fatal("encode key")
		}
		cmd := rf3TestCommand(cluster.bases[leader], replication.CommandMutationBatch, openCompletion.ClientEpoch,
			nextSeq, []replication.Mutation{{Kind: replication.MutationPut, Key: key,
				Value: []byte(`{"id":"` + id + `","value":"v-` + id + `"}`)}})
		nextSeq++
		raw, err := replication.AppendCommand(nil, cmd)
		if err != nil {
			t.Fatal(err)
		}
		state, err := cluster.owners[leader].Probe(ctx, group)
		if err != nil {
			t.Fatal(err)
		}
		res, err := cluster.owners[leader].Submit(ctx, state.Fence(), raw)
		if err != nil {
			t.Fatalf("submit %s: %v", id, err)
		}
		return res.Outcome.AppliedIndex
	}
	commitDoc("a")
	applied1 := commitDoc("b")
	waitRF3SQLClusterApplied(t, ctx, cluster.owners[:], group, applied1)

	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 9
	barrier := func(member int) *ReplicatedResponse {
		t.Helper()
		state, err := cluster.owners[member].Probe(ctx, group)
		if err != nil {
			t.Fatal(err)
		}
		return servers[member].executeReplicatedAuthenticated(ctx, &ReplicatedRequest{
			Operation: ReplicatedReadBarrier, Authority: authority,
			Capability: serviceauthz.CapabilityDataRead, Fence: replicatedWireState(state).Fence,
		}, true)
	}
	followerQuery := func(member int, floor uint64, mode ExecutionMode) *ReplicatedResponse {
		t.Helper()
		state, err := cluster.owners[member].Probe(ctx, group)
		if err != nil {
			t.Fatal(err)
		}
		inner := &ShardRequest{
			Authority: authority, SQL: `SELECT id FROM docs ORDER BY id`,
			Distribution:         distribution.DistributionName(state.Identity.Distribution),
			Shard:                distribution.ShardID(state.Identity.Shard),
			AllocationGeneration: distribution.ShardAllocationGeneration(state.Identity.AllocationGeneration),
			RoutingVersion:       distribution.RoutingVersion(state.Command.RoutingVersion),
			OwnershipEpoch:       distribution.OwnershipEpoch(state.Command.OwnershipEpoch),
			ReadPolicy:           ReadFollower, ReadAppliedFloor: floor, ExecutionMode: mode,
			MaxRows: 20, MaxResultBytes: MaxReplicatedSQLResultBytes,
		}
		return servers[member].executeReplicatedAuthenticatedCallValidated(ctx, &ReplicatedRequest{
			Operation: ReplicatedQueryLeader, Authority: authority,
			Capability: serviceauthz.CapabilityDataRead, Fence: replicatedWireState(state).Fence,
			MaxValueBytes: MaxReplicatedSQLResultBytes,
		}, true, inner, true)
	}
	rows := func(response *ReplicatedResponse) []string {
		t.Helper()
		if response.Kind != ReplicatedQueryResult || response.sqlResult == nil ||
			response.sqlResult.Kind != ResponseRows {
			t.Fatalf("ReadFollower response=%+v sql=%+v, want rows", response, response.sqlResult)
		}
		ids := make([]string, len(response.sqlResult.Rows))
		for i, row := range response.sqlResult.Rows {
			ids[i] = string(row[0].Bytes)
		}
		if response.readLease != nil {
			response.readLease.Release()
		}
		return ids
	}

	// The barrier is leader-only and returns a floor covering every
	// acknowledged write without any data.
	leaderBarrier := barrier(leader)
	if leaderBarrier.Kind != ReplicatedReadBarrierResult || leaderBarrier.ReadApplied < applied1 ||
		len(leaderBarrier.Value) != 0 || !validReplicatedResponse(leaderBarrier) {
		t.Fatalf("leader barrier=%+v, want floor >= %d", leaderBarrier, applied1)
	}
	if got := barrier(follower1); got.Kind != ReplicatedNotLeader {
		t.Fatalf("follower barrier=%+v, want ReplicatedNotLeader", got)
	}
	// The stale-read demand variant returns the same kind of floor and arms
	// one proof-gated closed-timestamp emission on the now idle leader.
	leaderTracker := hlc.NewClosedTimestampTracker()
	cluster.owners[leader].BindClosedTimestampTracker(leaderTracker)
	if err := cluster.owners[leader].BindClosedTimestampPropagation(raftservice.ClosedTimestampPropagationConfig{
		Clock: hlc.NewClock(nil, hlc.DefaultMaxOffset),
	}); err != nil {
		t.Fatal(err)
	}
	leaderState, err = cluster.owners[leader].Probe(ctx, group)
	if err != nil {
		t.Fatal(err)
	}
	demanded := servers[leader].executeReplicatedAuthenticated(ctx, &ReplicatedRequest{
		Operation: ReplicatedReadBarrierStaleDemand, Authority: authority,
		Capability: serviceauthz.CapabilityDataRead, Fence: replicatedWireState(leaderState).Fence,
	}, true)
	if demanded.Kind != ReplicatedReadBarrierResult || demanded.ReadApplied < applied1 || !validReplicatedResponse(demanded) {
		t.Fatalf("demand barrier=%+v, want floor >= %d", demanded, applied1)
	}
	for ctx.Err() == nil && leaderTracker.SafeFollowerReadTS(ClosedTimestampGroupID(group)).IsEmpty() {
		time.Sleep(time.Millisecond)
	}
	if leaderTracker.SafeFollowerReadTS(ClosedTimestampGroupID(group)).IsEmpty() {
		t.Fatal("stale-read demand did not arm a closed-timestamp emission on the leader")
	}
	floor := leaderBarrier.ReadApplied
	for _, member := range []int{follower1, leader} {
		response := followerQuery(member, floor, ExecutionReadOnly)
		if response.ReadApplied < floor {
			t.Fatalf("member %d served applied %d below floor %d", member, response.ReadApplied, floor)
		}
		if got := rows(response); len(got) != 2 || got[0] != `"a"` || got[1] != `"b"` {
			t.Fatalf("member %d ReadFollower rows=%v", member, got)
		}
	}
	// A zero floor and a writable mode fail closed even past codec validation.
	for name, response := range map[string]*ReplicatedResponse{
		"zero-floor": followerQuery(follower1, 0, ExecutionReadOnly),
		"read-write": followerQuery(follower1, floor, ExecutionReadWrite),
	} {
		if response.Kind != ReplicatedQueryResult || response.sqlResult == nil ||
			response.sqlResult.Kind != ResponseError || response.sqlResult.ErrorKind != ErrorUnsupportedReadPolicy {
			t.Fatalf("%s ReadFollower=%+v sql=%+v, want ErrorUnsupportedReadPolicy", name, response, response.sqlResult)
		}
	}

	// Hold back follower2's apply. A write acknowledged before the read is
	// visible through ReadFollower on the lagging replica: the read parks
	// until apply reaches the floor rather than serving an old cut.
	cluster.network.isolate(follower2)
	defer cluster.network.heal(follower2)
	commitDoc("c")
	acknowledged := commitDoc("d")
	lagBarrier := barrier(leader)
	if lagBarrier.Kind != ReplicatedReadBarrierResult || lagBarrier.ReadApplied < acknowledged {
		t.Fatalf("barrier after writes=%+v, want floor >= %d", lagBarrier, acknowledged)
	}
	result := make(chan *ReplicatedResponse, 1)
	go func() { result <- followerQuery(follower2, lagBarrier.ReadApplied, ExecutionReadOnly) }()
	for ctx.Err() == nil && cluster.owners[follower2].ParkedFollowerReads() != 1 {
		time.Sleep(time.Millisecond)
	}
	if got := cluster.owners[follower2].ParkedFollowerReads(); got != 1 {
		t.Fatalf("lagging ReadFollower parked=%d, want 1", got)
	}
	cluster.network.heal(follower2)
	response := <-result
	if response.Kind == ReplicatedNotLeader {
		// Rejoining moved follower2's term while parked; the floor is
		// re-admitted unchanged under the new fence.
		response = followerQuery(follower2, lagBarrier.ReadApplied, ExecutionReadOnly)
	}
	if response.ReadApplied < lagBarrier.ReadApplied {
		t.Fatalf("lagging follower served applied %d below floor %d", response.ReadApplied, lagBarrier.ReadApplied)
	}
	if got := rows(response); len(got) != 4 || got[2] != `"c"` || got[3] != `"d"` {
		t.Fatalf("lagging ReadFollower rows=%v, want the acknowledged writes", got)
	}
}

type followerIntoErrorOwner struct {
	state       raftservice.ServingState
	followerErr error
}

func (o *followerIntoErrorOwner) Probe(context.Context, raftmember.GroupKey) (raftservice.ServingState, error) {
	return o.state, nil
}
func (o *followerIntoErrorOwner) SubmitOwned(context.Context, raftservice.ServingFence, []byte) (raftservice.Result, error) {
	return raftservice.Result{}, raftmodel.ErrNotLeader
}
func (o *followerIntoErrorOwner) ApplyMembership(context.Context, raftservice.MembershipRequest) error {
	return raftmodel.ErrNotLeader
}
func (o *followerIntoErrorOwner) ReadPoint(context.Context, raftservice.PointReadRequest) (raftservice.PointReadResult, raftservice.PointReadLease, error) {
	return raftservice.PointReadResult{}, nil, raftmodel.ErrNotLeader
}
func (o *followerIntoErrorOwner) ReadTransaction(context.Context, raftservice.TransactionReadRequest) (raftservice.TransactionReadResult, raftservice.TransactionReadLease, error) {
	return raftservice.TransactionReadResult{}, nil, raftmodel.ErrNotLeader
}
func (o *followerIntoErrorOwner) ReadRequestLedger(context.Context, raftservice.RequestLedgerReadRequest) (raftservice.RequestLedgerReadResult, raftservice.RequestLedgerReadLease, error) {
	return raftservice.RequestLedgerReadResult{}, nil, raftmodel.ErrNotLeader
}
func (o *followerIntoErrorOwner) ReadExecutionPin(context.Context, raftservice.ExecutionPinReadRequest) (raftservice.ExecutionPinReadResult, raftservice.ExecutionPinReadLease, error) {
	return raftservice.ExecutionPinReadResult{}, nil, raftmodel.ErrNotLeader
}
func (o *followerIntoErrorOwner) ReadRouteGate(context.Context, raftservice.RouteGateReadRequest) (raftservice.RouteGateReadResult, raftservice.RouteGateReadLease, error) {
	return raftservice.RouteGateReadResult{}, nil, raftmodel.ErrNotLeader
}
func (o *followerIntoErrorOwner) ReadFollowerDataInto(
	context.Context,
	raftservice.FollowerDataReadRequest,
	*raftservice.LinearizableDataReadCut,
) error {
	return o.followerErr
}

// TestReplicatedServerFollowerReadIntoErrorMappings verifies every fail-closed
// error mapping returned by ReadFollowerDataInto.
func TestReplicatedServerFollowerReadIntoErrorMappings(t *testing.T) {
	state := testReplicatedServingState()
	state.Identity.Distribution, state.Identity.Shard = "data", "all"
	state.Identity.MemberID = 2
	state.Status.MemberID = 2
	state.Status.LeaderID = 1
	state.Status.Applied = 10

	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	t1 := hlc.Timestamp{WallTime: 5_000, Logical: 1}
	groupID := ClosedTimestampGroupID(state.Identity.Group)

	cases := []struct {
		name        string
		err         error
		wantKind    ReplicatedResponseKind
		wantRefusal ReplicatedRefusalCode
		wantSQLErr  ErrorKind
	}{
		{"ErrReadCutNotClosed", raftservice.ErrReadCutNotClosed, ReplicatedQueryResult, ReplicatedRefusalNone, ErrorReadCutNotClosed},
		{"ErrReadBehind", replicatedstate.ErrReadBehind, ReplicatedRefusal, ReplicatedRefusalReadBehind, 0},
		{"ErrServingFence", raftservice.ErrServingFence, ReplicatedRefusal, ReplicatedRefusalStaleFence, 0},
		{"ErrNotLeader", raftmodel.ErrNotLeader, ReplicatedNotLeader, ReplicatedRefusalNone, 0},
		{"ErrServingAuthorization", raftservice.ErrServingAuthorization, ReplicatedRefusal, ReplicatedRefusalUnavailable, 0},
		{"ErrPendingReadsFull", raftservice.ErrPendingReadsFull, ReplicatedRefusal, ReplicatedRefusalAdmissionBound, 0},
		{"ErrReadBufferBound", replicatedstate.ErrReadBufferBound, ReplicatedRefusal, ReplicatedRefusalReadBufferBound, 0},
		{"ErrTransactionIntentActive", replicatedstate.ErrTransactionIntentActive, ReplicatedRefusal, ReplicatedRefusalReadIntentActive, 0},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			owner := &followerIntoErrorOwner{state: state, followerErr: tc.err}
			server, err := NewReplicatedServer(owner, DefaultReplicatedInFlightFrameBytes, time.Second)
			if err != nil {
				t.Fatal(err)
			}
			tracker := hlc.NewClosedTimestampTracker()
			tracker.Advance(groupID, t1)
			server.BindClosedTimestampTracker(tracker)

			inner := &ShardRequest{
				Authority:            authority,
				SQL:                  `SELECT 1`,
				Distribution:         distribution.DistributionName(state.Identity.Distribution),
				Shard:                distribution.ShardID(state.Identity.Shard),
				AllocationGeneration: distribution.ShardAllocationGeneration(state.Identity.AllocationGeneration),
				RoutingVersion:       distribution.RoutingVersion(state.Command.RoutingVersion),
				OwnershipEpoch:       distribution.OwnershipEpoch(state.Command.OwnershipEpoch),
				ReadPolicy:           ReadStale,
				ReadCut:              t1,
				ExecutionMode:        ExecutionReadOnly,
				MaxRows:              1,
				MaxResultBytes:       MaxReplicatedSQLResultBytes,
			}
			req := &ReplicatedRequest{
				Operation:     ReplicatedQueryLeader,
				Authority:     authority,
				Capability:    serviceauthz.CapabilityDataRead,
				Fence:         replicatedWireState(state).Fence,
				MaxValueBytes: MaxReplicatedSQLResultBytes,
			}
			resp := server.executeReplicatedAuthenticatedCallValidated(t.Context(), req, true, inner, true)
			if resp.Kind != tc.wantKind {
				t.Fatalf("Kind = %v, want %v (resp=%+v)", resp.Kind, tc.wantKind, resp)
			}
			if tc.wantSQLErr != 0 {
				if resp.sqlResult == nil || resp.sqlResult.Kind != ResponseError || resp.sqlResult.ErrorKind != tc.wantSQLErr {
					t.Fatalf("sqlResult = %+v, want ErrorKind %v", resp.sqlResult, tc.wantSQLErr)
				}
			} else if resp.Refusal != tc.wantRefusal {
				t.Fatalf("Refusal = %v, want %v", resp.Refusal, tc.wantRefusal)
			}
		})
	}
}

// TestReplicatedServerFusedReadStaleEarlyErrorAuthzAndFence proves that when a
// fused ReadStale request fails before ReadFollowerDataInto (e.g. unclosed
// ReadCut), sqlErrorResponse still enforces serving authorization and fence /
// identity matching from the refreshed owner Probe instead of leaking
// ErrorReadCutNotClosed for unauthorized or stale-fence callers.
func TestReplicatedServerFusedReadStaleEarlyErrorAuthzAndFence(t *testing.T) {
	state := testReplicatedServingState()
	state.Identity.Distribution, state.Identity.Shard = "data", "all"
	state.Identity.MemberID = 2
	state.Status.MemberID = 2
	state.Status.LeaderID = 1
	state.Status.Applied = 10

	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	unclosedTS := hlc.Timestamp{WallTime: 9_000, Logical: 1}

	newBase := func() (*ReplicatedRequest, *ShardRequest) {
		inner := &ShardRequest{
			Authority:            authority,
			SQL:                  `SELECT 1`,
			Distribution:         distribution.DistributionName(state.Identity.Distribution),
			Shard:                distribution.ShardID(state.Identity.Shard),
			AllocationGeneration: distribution.ShardAllocationGeneration(state.Identity.AllocationGeneration),
			RoutingVersion:       distribution.RoutingVersion(state.Command.RoutingVersion),
			OwnershipEpoch:       distribution.OwnershipEpoch(state.Command.OwnershipEpoch),
			ReadPolicy:           ReadStale,
			ReadCut:              unclosedTS,
			ExecutionMode:        ExecutionReadOnly,
			MaxRows:              1,
			MaxResultBytes:       MaxReplicatedSQLResultBytes,
		}
		req := &ReplicatedRequest{
			Operation:     ReplicatedQueryLeader,
			Authority:     authority,
			Capability:    serviceauthz.CapabilityDataRead,
			Fence:         replicatedWireState(state).Fence,
			MaxValueBytes: MaxReplicatedSQLResultBytes,
		}
		return req, inner
	}

	t.Run("ServingAuthorityDenied", func(t *testing.T) {
		owner := &followerIntoErrorOwner{state: state, followerErr: raftservice.ErrReadCutNotClosed}
		server, err := NewReplicatedServer(owner, DefaultReplicatedInFlightFrameBytes, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		if err := server.BindServingAuthority(func(raftservice.ServingState) bool { return false }); err != nil {
			t.Fatal(err)
		}
		req, inner := newBase()
		resp := server.executeReplicatedAuthenticatedCallValidated(t.Context(), req, true, inner, true)
		if resp.Kind != ReplicatedRefusal || resp.Refusal != ReplicatedRefusalUnavailable {
			t.Fatalf("unauthorized fused ReadStale = (%+v, sql=%+v), want ReplicatedRefusalUnavailable", resp, resp.sqlResult)
		}
	})

	t.Run("StaleFenceTerm", func(t *testing.T) {
		owner := &followerIntoErrorOwner{state: state, followerErr: raftservice.ErrReadCutNotClosed}
		server, err := NewReplicatedServer(owner, DefaultReplicatedInFlightFrameBytes, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		req, inner := newBase()
		req.Fence.Term++
		resp := server.executeReplicatedAuthenticatedCallValidated(t.Context(), req, true, inner, true)
		if resp.Kind != ReplicatedRefusal || resp.Refusal != ReplicatedRefusalStaleFence {
			t.Fatalf("stale-term fused ReadStale = (%+v, sql=%+v), want ReplicatedRefusalStaleFence", resp, resp.sqlResult)
		}
	})

	t.Run("MismatchedDistribution", func(t *testing.T) {
		owner := &followerIntoErrorOwner{state: state, followerErr: raftservice.ErrReadCutNotClosed}
		server, err := NewReplicatedServer(owner, DefaultReplicatedInFlightFrameBytes, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		req, inner := newBase()
		inner.Distribution = "other"
		resp := server.executeReplicatedAuthenticatedCallValidated(t.Context(), req, true, inner, true)
		if resp.Kind != ReplicatedRefusal || resp.Refusal != ReplicatedRefusalStaleFence {
			t.Fatalf("mismatched-dist fused ReadStale = (%+v, sql=%+v), want ReplicatedRefusalStaleFence", resp, resp.sqlResult)
		}
	})
}

// BenchmarkReplicatedServerFollowerReadCutInto proves 0 allocs/op on the warm
// shardservice follower-read cut acquisition path backed by a live 3-node RF3
// *raftservice.Owner follower.
func BenchmarkReplicatedServerFollowerReadCutInto(b *testing.B) {
	cluster := newRF3SQLTestCluster(b)
	ctx, cancel := context.WithTimeout(b.Context(), 30*time.Second)
	defer cancel()

	group := cluster.group
	if err := cluster.owners[0].Campaign(ctx, group); err != nil {
		b.Fatal(err)
	}
	leader := waitRF3SQLClusterLeader(b, ctx, cluster.owners, group)
	waitRF3SQLClusterApplied(b, ctx, cluster.owners[:], group, 2)

	follower := (leader + 1) % 3
	followerOwner := cluster.owners[follower]
	tracker := hlc.NewClosedTimestampTracker()
	followerOwner.BindClosedTimestampTracker(tracker)

	server, err := NewReplicatedServer(followerOwner, DefaultReplicatedInFlightFrameBytes, 3*time.Second)
	if err != nil {
		b.Fatal(err)
	}
	server.BindClosedTimestampTracker(tracker)

	st, err := followerOwner.Probe(ctx, group)
	if err != nil {
		b.Fatal(err)
	}
	t1 := hlc.Timestamp{WallTime: 50_000, Logical: 1}
	if adv, err := followerOwner.AdvanceClosedTimestamp(ctx, group, t1, st.Status.Applied); err != nil || !adv {
		b.Fatalf("AdvanceClosedTimestamp = (%v, %v)", adv, err)
	}

	groupID := ClosedTimestampGroupID(group)
	dataFence := st.Fence()
	charge := replicatedSQLTiers[0].reservationBytes()
	followerInto := any(server.owner).(replicatedSQLFollowerReadIntoOwner)

	// Warm up sync.Pool lease and owner read delivery/cut workspace.
	for range 4 {
		cut, err := admitFollowerReadCut(server.closedTimestamps.Load(), groupID, t1)
		if err != nil {
			b.Fatal(err)
		}
		if !server.frames.reserveSQL(ctx, charge) {
			b.Fatal("reserveSQL failed")
		}
		lease := acquireReplicatedSQLLease(&server.frames, charge)
		if err := followerInto.ReadFollowerDataInto(ctx, raftservice.FollowerDataReadRequest{
			Fence:      dataFence,
			Capability: serviceauthz.CapabilityDataRead,
			ReadCut:    cut.ReadTS,
		}, &lease.dataCut); err != nil {
			lease.Release()
			b.Fatal(err)
		}
		if err := lease.dataCut.Close(); err != nil {
			lease.Release()
			b.Fatal(err)
		}
		lease.Release()
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		cut, err := admitFollowerReadCut(server.closedTimestamps.Load(), groupID, t1)
		if err != nil {
			b.Fatal(err)
		}
		if !server.frames.reserveSQL(ctx, charge) {
			b.Fatal("reserveSQL failed")
		}
		lease := acquireReplicatedSQLLease(&server.frames, charge)
		if err := followerInto.ReadFollowerDataInto(ctx, raftservice.FollowerDataReadRequest{
			Fence:      dataFence,
			Capability: serviceauthz.CapabilityDataRead,
			ReadCut:    cut.ReadTS,
		}, &lease.dataCut); err != nil {
			lease.Release()
			b.Fatal(err)
		}
		if err := lease.dataCut.Close(); err != nil {
			lease.Release()
			b.Fatal(err)
		}
		lease.Release()
	}
}

// BenchmarkReplicatedServerFollowerReadAppliedFloorCutInto is the ReadFollower
// counterpart of BenchmarkReplicatedServerFollowerReadCutInto: the same warm
// follower cut, admitted by a leader-barrier floor instead of a closed
// timestamp.
func BenchmarkReplicatedServerFollowerReadAppliedFloorCutInto(b *testing.B) {
	cluster := newRF3SQLTestCluster(b)
	ctx, cancel := context.WithTimeout(b.Context(), 30*time.Second)
	defer cancel()
	group := cluster.group
	if err := cluster.owners[0].Campaign(ctx, group); err != nil {
		b.Fatal(err)
	}
	leader := waitRF3SQLClusterLeader(b, ctx, cluster.owners, group)
	waitRF3SQLClusterApplied(b, ctx, cluster.owners[:], group, 2)
	leaderState, err := cluster.owners[leader].Probe(ctx, group)
	if err != nil {
		b.Fatal(err)
	}
	floor, err := cluster.owners[leader].ReadLinearizableBarrier(ctx, raftservice.LinearizableBarrierRequest{
		Fence: leaderState.Fence(), Capability: serviceauthz.CapabilityDataRead,
	})
	if err != nil {
		b.Fatal(err)
	}
	follower := (leader + 1) % 3
	followerOwner := cluster.owners[follower]
	waitRF3SQLClusterApplied(b, ctx, []*raftservice.Owner{followerOwner}, group, floor.MinimumApplied)
	server, err := NewReplicatedServer(followerOwner, DefaultReplicatedInFlightFrameBytes, 3*time.Second)
	if err != nil {
		b.Fatal(err)
	}
	st, err := followerOwner.Probe(ctx, group)
	if err != nil {
		b.Fatal(err)
	}
	request := raftservice.FollowerDataReadRequest{
		Fence: st.Fence(), Capability: serviceauthz.CapabilityDataRead,
		MinimumApplied: floor.MinimumApplied, AppliedFloor: true,
	}
	charge := replicatedSQLTiers[0].reservationBytes()
	followerInto := any(server.owner).(replicatedSQLFollowerReadIntoOwner)
	read := func() {
		if !server.frames.reserveSQL(ctx, charge) {
			b.Fatal("reserveSQL failed")
		}
		lease := acquireReplicatedSQLLease(&server.frames, charge)
		if err := followerInto.ReadFollowerDataInto(ctx, request, &lease.dataCut); err != nil {
			lease.Release()
			b.Fatal(err)
		}
		if err := lease.dataCut.Close(); err != nil {
			lease.Release()
			b.Fatal(err)
		}
		lease.Release()
	}
	for range 4 {
		read()
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		read()
	}
}
