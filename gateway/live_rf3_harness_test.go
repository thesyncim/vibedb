package gateway

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/shardservice"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
)

type liveRF3ShardGroup struct {
	shard      distribution.ShardID
	allocGen   uint64
	keyRange   distribution.KeyRange
	group      raftmember.GroupKey
	bases      [3]sqldriver.ReplicatedShardStoreIdentity
	owners     [3]*raftservice.Owner
	peers      [3]*raftservice.AuthenticatedPeerRuntime
	servers    [3]*shardservice.ReplicatedServer
	nodes      [3]rafttransport.NodeID
	rpcAddrs   [3]string
	stopMember [3]func()
	descriptor ReplicatedShardDescriptor
	profile    ReplicatedTableProfile
}

func startLiveRF3ShardGroup(
	t testing.TB,
	tlsAuth *gatewayTLSAuthority,
	domain rafttransport.TrustDomain,
	gatewayNode rafttransport.NodeID,
	userNode rafttransport.NodeID,
	shard distribution.ShardID,
	allocGen uint64,
	keyRange distribution.KeyRange,
	nodeBase byte,
	groupSalt byte,
) *liveRF3ShardGroup {
	t.Helper()
	g := &liveRF3ShardGroup{
		shard:    shard,
		allocGen: allocGen,
		keyRange: keyRange,
	}

	walOpts := raftstore.Options{
		MaxFileBytes: 256 << 20, MaxRecordBytes: raftstore.DefaultMaxRecordBytes,
		MaxRecords: 4096, MaxEntries: 16384, MaxLiveBytes: raftstore.DefaultMaxLiveBytes,
	}
	authority := sqldriver.ReplicatedAuthorityProfile{
		ActivePolicyGeneration: 5, ProtectionEpoch: 7, OwnershipEpoch: 11,
		SchemaGeneration: 13, RoutingVersion: 17, RouteGeneration: 19,
	}

	var runtimes [3]*raftmember.Runtime
	var reads [3]*sqldriver.ReplicatedApply
	for member := 0; member < 3; member++ {
		memberID := uint64(member + 1)
		identity := raftstore.Identity{
			Distribution: "data", Shard: string(shard),
			AllocationGeneration: allocGen, MemberID: memberID,
		}
		identity.ClusterID = domain.ClusterID
		identity.ClusterIncarnation = domain.ClusterIncarnation
		for i := range identity.ShardIncarnation {
			identity.ShardIncarnation[i] = byte(i+41) ^ groupSalt
			identity.GroupID[i] = byte(i+61) ^ groupSalt
			identity.StoreID[i] = byte(i+81) ^ groupSalt ^ byte(memberID)
		}
		key := raftstore.Key{ID: "live-rf3-dtx-key", Wrapped: []byte("opaque-wrapped-key")}
		for i := range key.Material {
			key.Material[i] = byte(i + 1)
		}
		baseIndex, baseTerm := uint64(1), uint64(1)
		storageRoot := t.TempDir()
		wal, err := raftstore.Create(
			filepath.Join(storageRoot, "member.wal"), identity, key,
			raftstore.Bootstrap{TopologyRecoveryEpoch: 3, Snapshot: &pb.Snapshot{
				Data: []byte("live-rf3-dtx-bootstrap"),
				Metadata: &pb.SnapshotMetadata{
					Index: &baseIndex, Term: &baseTerm,
					ConfState: &pb.ConfState{Voters: []uint64{1, 2, 3}},
				},
			}},
			walOpts,
		)
		if err != nil {
			t.Fatal(err)
		}
		database, err := sqldriver.InitializeShardStore(
			filepath.Join(storageRoot, "member.vdb"), sqldriver.ShardStoreBinding{
				Distribution:         "data",
				Shard:                shard,
				AllocationGeneration: distribution.ShardAllocationGeneration(allocGen),
			},
		)
		if err != nil {
			_ = wal.Close()
			t.Fatal(err)
		}
		sess, err := database.NewSession(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		prep, prepErr := sess.Prepare(context.Background(), `CREATE TABLE messages (PRIMARY KEY (id))`)
		if prepErr == nil {
			_, prepErr = prep.Exec(context.Background(), nil)
		}
		if prep != nil {
			prepErr = errors.Join(prepErr, prep.Close())
		}
		if err := errors.Join(prepErr, sess.Close()); err != nil {
			t.Fatal(err)
		}

		base, err := raftmember.BindPreparedSQL(wal, database, authority, "messages")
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
					Format:        sqldriver.ReplicatedPlacementProfileFormat,
					ShardKey:      "/id",
					TupleVersion:  distribution.CurrentTupleVersion,
					MapperVersion: distribution.NativeMapperVersion,
					Range:         keyRange,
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
		rt, err := raftmember.AdoptPipelinedRuntime(wal, database, apply)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_ = database.Close()
			_ = wal.Close()
		})
		runtimes[member] = rt
		g.bases[member] = base
		reads[member] = apply
	}
	g.group = runtimes[0].Identity().Group

	members := make([]rafttransport.Member, 0, 3)
	var peerTLS [3]*rafttransport.PeerTLS
	var raftListeners [3]net.Listener
	var raftAddrs [3]string
	for member := 0; member < 3; member++ {
		g.nodes[member][0] = nodeBase + byte(member)
		members = append(members, rafttransport.Member{
			Group: g.group, ReplicaSetVersion: 1,
			MemberID: uint64(member + 1), Node: g.nodes[member],
			Role: rafttransport.MemberVoter,
		})
		peerTLS[member] = tlsAuth.profile(t, rafttransport.PeerIdentity{
			TrustDomain: domain, Node: g.nodes[member],
		})
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		raftListeners[member] = ln
		raftAddrs[member] = ln.Addr().String()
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

	limits := rafttransport.Limits{MaxGroups: 1, MaxMembers: 3}
	deadline := func() time.Time { return time.Now().Add(10 * time.Second) }
	var pulses [3]chan struct{}
	var peerCancels [3]context.CancelFunc

	for member := 0; member < 3; member++ {
		registry, err := rafttransport.NewStaticRegistryWithDirectory(g.nodes[member], members, peersDir, 1, limits)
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
		auth := g.bases[member].Binding.Authority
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
		pulses[member] = make(chan struct{}, 1)
		metrics := new(raftservice.ProgressMetrics)
		if err := metrics.ConfigureGroups(identities); err != nil {
			t.Fatal(err)
		}
		remoteNodes := make([]rafttransport.NodeID, 0, 2)
		for remote := 0; remote < 3; remote++ {
			if remote != member {
				remoteNodes = append(remoteNodes, g.nodes[remote])
			}
		}
		peer, err := raftservice.NewAuthenticatedPeerRuntime(raftservice.AuthenticatedPeerOptions{
			Registry: registry, TLS: peerTLS[member],
			Dial: func(ctx context.Context, node rafttransport.NodeID) (net.Conn, error) {
				for remote := range g.nodes {
					if g.nodes[remote] == node {
						return (&net.Dialer{}).DialContext(ctx, "tcp", raftAddrs[remote])
					}
				}
				return nil, rafttransport.ErrNodeNotFound
			},
			Listener: raftListeners[member], HandshakeDeadline: deadline, MaxInboundStreams: 8,
			Owner: raftservice.Options{
				Registry: serving, Host: host, Members: identities, CommandFences: fences,
				ReadSources:                []raftservice.ReadSource{reads[member]},
				TransactionRecoverySources: []raftservice.TransactionRecoverySource{reads[member]},
				Pulse:                      pulses[member],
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
		g.peers[member] = peer
		g.owners[member] = peer.Owner()
	}

	for member := 0; member < 3; member++ {
		peerCtx, cancel := context.WithCancel(context.Background())
		peerCancels[member] = cancel
		go func(m int, c context.Context) {
			_ = g.peers[m].Run(c)
		}(member, peerCtx)
	}
	for member := 0; member < 3; member++ {
		select {
		case <-g.peers[member].Started():
		case <-time.After(5 * time.Second):
			t.Fatalf("shard %s peer %d did not start", shard, member)
		}
	}

	stopPulses := make(chan struct{})
	go func() {
		ticker := time.NewTicker(40 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stopPulses:
				return
			case <-ticker.C:
				for _, pulse := range pulses {
					select {
					case pulse <- struct{}{}:
					default:
					}
				}
			}
		}
	}()

	// Start real mTLS multiplexed shardservice.ReplicatedServer on every replica.
	policy, err := serviceauthz.NewPolicy(1, []serviceauthz.Entry{
		{Node: gatewayNode, Capabilities: serviceauthz.CapabilityDelegate},
		{Node: userNode, Capabilities: serviceauthz.CapabilityDataRead | serviceauthz.CapabilityDataWrite},
	})
	if err != nil {
		t.Fatal(err)
	}
	gate, err := serviceauthz.NewGate(policy)
	if err != nil {
		t.Fatal(err)
	}
	var rpcListeners [3]net.Listener
	var rpcCancels [3]context.CancelFunc
	for member := 0; member < 3; member++ {
		srvTLS, err := shardservice.NewReplicatedServerTLS(peerTLS[member], []rafttransport.NodeID{gatewayNode})
		if err != nil {
			t.Fatal(err)
		}
		srv, err := shardservice.NewReplicatedServer(g.owners[member], shardservice.DefaultReplicatedInFlightFrameBytes, 10*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		if err := srv.BindAuthorization(gate, nil); err != nil {
			t.Fatal(err)
		}
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		rpcListeners[member] = ln
		g.rpcAddrs[member] = ln.Addr().String()
		g.servers[member] = srv
		rpcCtx, rpcCancel := context.WithCancel(context.Background())
		rpcCancels[member] = rpcCancel
		go func(ctx context.Context, s *shardservice.ReplicatedServer, l net.Listener, stls *shardservice.ReplicatedServerTLS) {
			_ = s.ServeAuthenticated(ctx, l, stls, deadline, 64, 16)
		}(rpcCtx, srv, ln, srvTLS)
		var stopOnce sync.Once
		m := member
		g.stopMember[m] = func() {
			stopOnce.Do(func() {
				if rpcCancels[m] != nil {
					rpcCancels[m]()
				}
				if rpcListeners[m] != nil {
					_ = rpcListeners[m].Close()
				}
				if peerCancels[m] != nil {
					peerCancels[m]()
				}
				if raftListeners[m] != nil {
					_ = raftListeners[m].Close()
				}
				if g.owners[m] != nil {
					select {
					case <-g.owners[m].Done():
					case <-time.After(5 * time.Second):
					}
				}
			})
		}
	}

	t.Cleanup(func() {
		close(stopPulses)
		for member := 0; member < 3; member++ {
			if g.stopMember[member] != nil {
				g.stopMember[member]()
			}
		}
	})

	// Wait for RF3 leader election on this shard group.
	waitCtx, waitCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer waitCancel()
	elected := false
	for waitCtx.Err() == nil {
		var leaderID uint64
		var term uint64
		okCount := 0
		for member := 0; member < 3; member++ {
			st, probeErr := g.owners[member].Probe(waitCtx, g.group)
			if probeErr == nil && st.Status.LeaderID != 0 {
				if leaderID == 0 {
					leaderID = st.Status.LeaderID
					term = st.Status.Term
				}
				if st.Status.LeaderID == leaderID && st.Status.Term == term {
					okCount++
				}
			}
		}
		if okCount == 3 && leaderID != 0 {
			elected = true
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !elected {
		t.Fatalf("shard %s did not elect RF3 leader within timeout", shard)
	}

	rt0 := runtimes[0].Identity()
	auth0 := g.bases[0].Binding.Authority
	g.descriptor = ReplicatedShardDescriptor{
		Distribution:         "data",
		Shard:                shard,
		Group:                g.group,
		AllocationGeneration: distribution.ShardAllocationGeneration(allocGen),
		RangeIdentity:        replication.Digest{0x71, groupSalt},
		LineageDigest:        replication.Digest{0x72, groupSalt},
		ForwardingRuleDigest: replication.Digest{0x73, groupSalt},
		LogicalSchemaDigest:  replication.Digest{10},
		Command: raftservice.CommandFence{
			ReplicaSetVersion:      1,
			ActivePolicyGeneration: auth0.ActivePolicyGeneration,
			ProtectionEpoch:        auth0.ProtectionEpoch,
			OwnershipEpoch:         auth0.OwnershipEpoch,
			SchemaGeneration:       auth0.SchemaGeneration,
			RelationManifestDigest: rt0.RelationManifestDigest,
			RoutingVersion:         auth0.RoutingVersion,
			RouteGeneration:        auth0.RouteGeneration,
		},
		Replicas: []ReplicatedReplicaDescriptor{
			{
				Member:          1,
				Node:            g.nodes[0],
				StoreID:         runtimes[0].Identity().StoreID,
				NodeIncarnation: runtimes[0].Identity().NodeIncarnation,
				Endpoint:        distribution.EndpointID(fmt.Sprintf("%s-a", shard)),
				NativeEndpoint:  distribution.EndpointID(fmt.Sprintf("%s-native-a", shard)),
				ControlEndpoint: distribution.EndpointID(fmt.Sprintf("%s-control-a", shard)),
			},
			{
				Member:          2,
				Node:            g.nodes[1],
				StoreID:         runtimes[1].Identity().StoreID,
				NodeIncarnation: runtimes[1].Identity().NodeIncarnation,
				Endpoint:        distribution.EndpointID(fmt.Sprintf("%s-b", shard)),
				NativeEndpoint:  distribution.EndpointID(fmt.Sprintf("%s-native-b", shard)),
				ControlEndpoint: distribution.EndpointID(fmt.Sprintf("%s-control-b", shard)),
			},
			{
				Member:          3,
				Node:            g.nodes[2],
				StoreID:         runtimes[2].Identity().StoreID,
				NodeIncarnation: runtimes[2].Identity().NodeIncarnation,
				Endpoint:        distribution.EndpointID(fmt.Sprintf("%s-c", shard)),
				NativeEndpoint:  distribution.EndpointID(fmt.Sprintf("%s-native-c", shard)),
				ControlEndpoint: distribution.EndpointID(fmt.Sprintf("%s-control-c", shard)),
			},
		},
	}
	g.profile = ReplicatedTableProfile{
		Table:               "messages",
		Relation:            1,
		PrimaryKey:          "/id",
		SchemaGeneration:    auth0.SchemaGeneration,
		LogicalSchemaDigest: replication.Digest{10},
		MaxKeyBytes:         256,
		MaxDocumentBytes:    4 << 20,
	}
	return g
}

// liveRF3MultiShardHarness is two live RF3 groups, "left" and "right", that
// split one "messages" table, and the catalog that routes to them.
type liveRF3MultiShardHarness struct {
	left   *liveRF3ShardGroup
	right  *liveRF3ShardGroup
	holder *CatalogHolder
}

func newLiveRF3MultiShardHarness(t *testing.T) *liveRF3MultiShardHarness {
	t.Helper()
	tlsAuth := newGatewayTLSAuthority(t)
	domain := rafttransport.TrustDomain{
		ClusterID:          [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
		ClusterIncarnation: [16]byte{21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36},
	}
	gatewayNode := rafttransport.NodeID{0x50}
	userNode := rafttransport.NodeID{0x60}
	boundary := distribution.KeyspacePoint{0x80}
	leftRange := distribution.KeyRange{End: distribution.KeyspaceEnd{Point: boundary}}
	rightRange := distribution.KeyRange{Start: boundary, End: distribution.KeyspaceEnd{Max: true}}
	left := startLiveRF3ShardGroup(t, tlsAuth, domain, gatewayNode, userNode, "left", 1, leftRange, 0x10, 0x01)
	right := startLiveRF3ShardGroup(t, tlsAuth, domain, gatewayNode, userNode, "right", 2, rightRange, 0x20, 0x02)
	manifest, err := distribution.NewManifest("data", 17, []distribution.Shard{
		{ID: "left", AllocationGeneration: 1, Epoch: 11,
			Leaders: []distribution.EndpointID{"left-a", "left-b", "left-c"}, Range: leftRange},
		{ID: "right", AllocationGeneration: 2, Epoch: 11,
			Leaders: []distribution.EndpointID{"right-a", "right-b", "right-c"}, Range: rightRange},
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg := distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{{Name: "data", Arity: 1, MapperVersion: distribution.NativeMapperVersion}},
		Placements:    []distribution.TablePlacement{{Table: "messages", Distribution: "data", Columns: []string{"/id"}}},
		Manifests:     []*distribution.Manifest{manifest},
	}
	endpoints := map[distribution.EndpointID]string{
		"left-a": "127.0.0.1:17001", "left-b": "127.0.0.1:17002", "left-c": "127.0.0.1:17003",
		"left-native-a": left.rpcAddrs[0], "left-native-b": left.rpcAddrs[1], "left-native-c": left.rpcAddrs[2],
		"left-control-a": "127.0.0.1:17201", "left-control-b": "127.0.0.1:17202", "left-control-c": "127.0.0.1:17203",
		"right-a": "127.0.0.1:18001", "right-b": "127.0.0.1:18002", "right-c": "127.0.0.1:18003",
		"right-native-a": right.rpcAddrs[0], "right-native-b": right.rpcAddrs[1], "right-native-c": right.rpcAddrs[2],
		"right-control-a": "127.0.0.1:18201", "right-control-b": "127.0.0.1:18202", "right-control-c": "127.0.0.1:18203",
	}
	snapshot, err := NewSnapshotWithReplicatedTableMetadata(cfg, endpoints, 5, nil, nil,
		[]ReplicatedShardDescriptor{left.descriptor, right.descriptor}, []ReplicatedTableProfile{left.profile})
	if err != nil {
		t.Fatal(err)
	}
	return &liveRF3MultiShardHarness{left: left, right: right, holder: NewCatalogHolder(snapshot)}
}
