package gateway

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/multiraft"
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
	"github.com/thesyncim/vibedb/pgwire"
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
	applies    [3]*sqldriver.ReplicatedApply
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
				MaxSessions: 32, RetryWindow: 8, WALBacked: true,
				TxnLimits: durable.TxnLimits{MaxTables: 8, MaxDocuments: 1024, MaxBytes: 64 << 20},
				Placement: sqldriver.ReplicatedPlacementProfile{
					Format:        sqldriver.ReplicatedPlacementProfileFormat,
					ShardKeys:     []string{"/id"},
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
		g.applies[member] = apply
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
		metrics.ReplicaDivergence = func(group raftmember.GroupKey, found raftmodel.ReplicaDivergence) {
			t.Errorf("replicas of group %x hold different rows: %+v", group.GroupID, found)
		}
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
		{Node: liveRF3InternalNode, Capabilities: serviceauthz.CapabilityDataRead | serviceauthz.CapabilityDataWrite |
			serviceauthz.CapabilityTransactionRecovery},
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
		PrimaryKeys:         []string{"/id"},
		SchemaGeneration:    auth0.SchemaGeneration,
		LogicalSchemaDigest: replication.Digest{10},
		MaxKeyBytes:         256,
		MaxDocumentBytes:    4 << 20,
	}
	return g
}

// liveRF3InternalNode is the gateway's own service identity in the live
// harness: it may read transaction recovery records, as a production
// gateway's internal authority does.
var liveRF3InternalNode = rafttransport.NodeID{0x70}

type liveRF3MultiShardHarness struct {
	left         *liveRF3ShardGroup
	right        *liveRF3ShardGroup
	holder       *CatalogHolder
	replicated   *ReplicatedExecutor
	executor     *Executor
	participants *ReplicatedShardParticipantStore
	coord        *distributedtxn.InteractiveCoordinator
	server       *pgwire.Server
	userAuth     serviceauthz.Authority
	internalAuth serviceauthz.Authority

	leftKey    string
	leftKey2   string
	rightKey   string
	rightKey2  string
	leftGroup  uint64
	rightGroup uint64
}

func newLiveRF3MultiShardHarness(t testing.TB) *liveRF3MultiShardHarness {
	t.Helper()
	tlsAuth := newGatewayTLSAuthority(t)
	domain := rafttransport.TrustDomain{
		ClusterID:          [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
		ClusterIncarnation: [16]byte{21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36},
	}
	gatewayNode := rafttransport.NodeID{0x50}
	userNode := rafttransport.NodeID{0x60}
	userAuth := serviceauthz.Authority{Node: userNode, Generation: 1}

	boundary := distribution.KeyspacePoint{0x80}
	leftRange := distribution.KeyRange{End: distribution.KeyspaceEnd{Point: boundary}}
	rightRange := distribution.KeyRange{Start: boundary, End: distribution.KeyspaceEnd{Max: true}}

	left := startLiveRF3ShardGroup(t, tlsAuth, domain, gatewayNode, userNode, "left", 1, leftRange, 0x10, 0x01)
	right := startLiveRF3ShardGroup(t, tlsAuth, domain, gatewayNode, userNode, "right", 2, rightRange, 0x20, 0x02)

	manifest, err := distribution.NewManifest("data", 17, []distribution.Shard{
		{
			ID: "left", AllocationGeneration: 1, Epoch: 11,
			Leaders: []distribution.EndpointID{"left-a", "left-b", "left-c"},
			Range:   leftRange,
		},
		{
			ID: "right", AllocationGeneration: 2, Epoch: 11,
			Leaders: []distribution.EndpointID{"right-a", "right-b", "right-c"},
			Range:   rightRange,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg := distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{{
			Name: "data", Arity: 1, MapperVersion: distribution.NativeMapperVersion,
		}},
		Placements: []distribution.TablePlacement{{
			Table: "messages", Distribution: "data", Columns: []string{"/id"},
		}},
		Manifests: []*distribution.Manifest{manifest},
	}
	endpoints := map[distribution.EndpointID]string{
		"left-a":          "127.0.0.1:17001",
		"left-b":          "127.0.0.1:17002",
		"left-c":          "127.0.0.1:17003",
		"left-native-a":   left.rpcAddrs[0],
		"left-native-b":   left.rpcAddrs[1],
		"left-native-c":   left.rpcAddrs[2],
		"left-control-a":  "127.0.0.1:17201",
		"left-control-b":  "127.0.0.1:17202",
		"left-control-c":  "127.0.0.1:17203",
		"right-a":         "127.0.0.1:18001",
		"right-b":         "127.0.0.1:18002",
		"right-c":         "127.0.0.1:18003",
		"right-native-a":  right.rpcAddrs[0],
		"right-native-b":  right.rpcAddrs[1],
		"right-native-c":  right.rpcAddrs[2],
		"right-control-a": "127.0.0.1:18201",
		"right-control-b": "127.0.0.1:18202",
		"right-control-c": "127.0.0.1:18203",
	}
	snapshot, err := NewSnapshotWithReplicatedTableMetadata(
		cfg, endpoints, 5, nil, nil,
		[]ReplicatedShardDescriptor{left.descriptor, right.descriptor},
		[]ReplicatedTableProfile{left.profile},
	)
	if err != nil {
		t.Fatal(err)
	}
	holder := NewCatalogHolder(snapshot)

	gatewayProfile := tlsAuth.profile(t, rafttransport.PeerIdentity{
		TrustDomain: domain, Node: gatewayNode,
	})
	dialer := &net.Dialer{}
	muxClient, err := NewAuthenticatedReplicatedClient(AuthenticatedReplicatedClientOptions{
		TLS:                      gatewayProfile,
		Dial:                     func(ctx context.Context, addr string) (net.Conn, error) { return dialer.DialContext(ctx, "tcp", addr) },
		HandshakeDeadline:        func() time.Time { return time.Now().Add(5 * time.Second) },
		MaxConnections:           12,
		MaxPerEndpoint:           2,
		MaxIdlePerEndpoint:       2,
		MaxHandshakes:            6,
		MaxWaiters:               32,
		MaxIdleAge:               time.Minute,
		MaxLifetime:              time.Hour,
		MaxInFlightPerConnection: 128,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = muxClient.Close() })

	replicatedExec, err := NewReplicatedExecutor(muxClient, 5, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	exec := NewExecutor(&ReplicatedSQLTransport{Executor: replicatedExec}, holder, Options{})

	h := &liveRF3MultiShardHarness{
		left:         left,
		right:        right,
		holder:       holder,
		replicated:   replicatedExec,
		executor:     exec,
		userAuth:     userAuth,
		internalAuth: serviceauthz.Authority{Node: liveRF3InternalNode, Generation: 1},
	}
	h.participants, h.coord, h.server = h.openGatewayStack(t)

	// Discover keys that deterministically route to "left" and "right" shards.
	dtx, err := exec.BeginDistributedTxInto(context.Background(), h.coord, sqldriver.TxOptions{ReadOnly: true}, new(DistributedTxWorkspace))
	if err != nil {
		t.Fatalf("BeginDistributedTx: %v", err)
	}
	var leftKeys, rightKeys []string
	for i := 0; i < 200 && (len(leftKeys) < 2 || len(rightKeys) < 2); i++ {
		k := fmt.Sprintf("live-%03d", i)
		gid, shard, routeErr := dtx.routeTableScalar(snapshot, "messages", distribution.NewString(k))
		if routeErr != nil {
			t.Fatalf("routeTableScalar(%s): %v", k, routeErr)
		}
		if shard == "left" && len(leftKeys) < 2 {
			leftKeys = append(leftKeys, k)
			h.leftGroup = gid
		} else if shard == "right" && len(rightKeys) < 2 {
			rightKeys = append(rightKeys, k)
			h.rightGroup = gid
		}
	}
	_ = dtx.Rollback(context.Background())
	if len(leftKeys) < 2 || len(rightKeys) < 2 || h.leftGroup == h.rightGroup {
		t.Fatalf("failed to find distinct left/right keys: left=%v(%d) right=%v(%d)", leftKeys, h.leftGroup, rightKeys, h.rightGroup)
	}
	h.leftKey, h.leftKey2 = leftKeys[0], leftKeys[1]
	h.rightKey, h.rightKey2 = rightKeys[0], rightKeys[1]
	return h
}

func (h *liveRF3MultiShardHarness) openGatewayStack(t testing.TB) (*ReplicatedShardParticipantStore, *distributedtxn.InteractiveCoordinator, *pgwire.Server) {
	t.Helper()
	store, err := NewReplicatedShardParticipantStore(ReplicatedShardParticipantStoreOptions{
		Catalog:           h.holder,
		Executor:          h.replicated,
		Authority:         h.userAuth,
		RecoveryAuthority: h.internalAuth,
	})
	if err != nil {
		t.Fatalf("NewReplicatedShardParticipantStore: %v", err)
	}
	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock:        hlc.NewClock(nil, 0),
		Decisions:    distributedtxn.NewMemoryDecisionStore(),
		Participants: store,
		Isolation:    distributedtxn.IsolationSerializable,
	})
	if err != nil {
		t.Fatalf("NewInteractiveCoordinator: %v", err)
	}
	srv, err := pgwire.NewServerWithBackend(
		&PostgreSQLBackend{
			Executor: h.executor,
			Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
				return h.userAuth, nil
			},
			DistributedTxn: coord,
		},
		pgwire.Options{Auth: pgwire.Trust(), Database: "app"},
	)
	if err != nil {
		t.Fatalf("NewServerWithBackend: %v", err)
	}
	t.Cleanup(func() { _ = srv.Close() })
	return store, coord, srv
}

func TestLiveRF3PGWireMultiShardAtomicCommitAndReopenDurability(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	writer := openSQLDiagnosticWireSession(t, h.server)
	reader1 := openSQLDiagnosticWireSession(t, h.server)
	reader2 := openSQLDiagnosticWireSession(t, h.server)

	// Seed one initial row on shard "right" via autocommit (1PC over real RF3 RPC).
	wireRequireOK(t, writer.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 100)`, h.rightKey)), 'I')

	// Open concurrent REPEATABLE READ reader BEFORE writer commits.
	wireRequireOK(t, reader1.query(t, `BEGIN ISOLATION LEVEL REPEATABLE READ`), 'T')

	// Multi-shard interactive transaction: INSERT shardA ("left") + UPDATE shardB ("right").
	wireRequireOK(t, writer.query(t, `BEGIN`), 'T')
	wireRequireOK(t, writer.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 11)`, h.leftKey)), 'T')
	wireRequireOK(t, writer.query(t, fmt.Sprintf(`UPDATE messages SET n = n + 25 WHERE id = '%s'`, h.rightKey)), 'T')

	// Writer sees read-your-own-writes across both shards before COMMIT.
	ownRows := wireRows(t, writer.query(t, `SELECT id, n FROM messages ORDER BY id`))
	if len(ownRows) != 2 {
		t.Fatalf("writer read-your-own-writes = %v, want 2 rows", ownRows)
	}

	// Concurrent reader1 sees only the pre-commit snapshot (rightKey=100, leftKey absent).
	beforeRows := wireRows(t, reader1.query(t, `SELECT id, n FROM messages ORDER BY id`))
	if len(beforeRows) != 1 || beforeRows[0][0] != strconv.Quote(h.rightKey) || beforeRows[0][1] != "100" {
		t.Fatalf("reader1 before commit = %v, want [[%q 100]]", beforeRows, h.rightKey)
	}

	// Inspect the exact release bytes sent to each Raft group.
	var releaseMu sync.Mutex
	releases := make(map[uint64]hlc.Timestamp)
	h.participants.setBeforeProposeHook(func(op distributedtxn.ReplicatedOperation, group uint64, raw []byte) {
		if op != distributedtxn.ReplicatedApplyReleaseTarget {
			return
		}
		view, err := replication.OpenCommand(raw)
		if err != nil {
			t.Error(err)
			return
		}
		control, err := distributedtxn.OpenReplicatedCommand(view.TransactionBytes())
		if err != nil {
			t.Error(err)
			return
		}
		releaseMu.Lock()
		releases[group] = control.CommitTimestamp
		releaseMu.Unlock()
	})
	wireRequireOK(t, writer.query(t, `COMMIT`), 'I')
	h.participants.setBeforeProposeHook(nil)
	releaseMu.Lock()
	leftTS, rightTS := releases[h.leftGroup], releases[h.rightGroup]
	releaseMu.Unlock()
	if leftTS.IsEmpty() || leftTS != rightTS {
		t.Fatalf("release timestamps left=%v right=%v", leftTS, rightTS)
	}
	if h.participants.PendingIntentCount(h.leftGroup) != 0 || h.participants.PendingIntentCount(h.rightGroup) != 0 {
		t.Fatalf("leaked local intents after commit: left=%d right=%d",
			h.participants.PendingIntentCount(h.leftGroup), h.participants.PendingIntentCount(h.rightGroup))
	}

	// Reader1 pinned at pre-commit ReadCut still sees the pre-commit snapshot.
	afterR1 := wireRows(t, reader1.query(t, `SELECT id, n FROM messages ORDER BY id`))
	if len(afterR1) != 1 || afterR1[0][0] != strconv.Quote(h.rightKey) || afterR1[0][1] != "100" {
		t.Fatalf("reader1 after commit = %v, want [[%q 100]]", afterR1, h.rightKey)
	}
	wireRequireOK(t, reader1.query(t, `COMMIT`), 'I')

	// Reader2 sees BOTH shardA insert and shardB update atomically.
	afterR2 := wireRows(t, reader2.query(t, `SELECT id, n FROM messages ORDER BY id`))
	if len(afterR2) != 2 {
		t.Fatalf("reader2 after commit = %v, want 2 rows", afterR2)
	}
	gotByID := map[string]string{
		afterR2[0][0]: afterR2[0][1],
		afterR2[1][0]: afterR2[1][1],
	}
	if gotByID[strconv.Quote(h.leftKey)] != "11" || gotByID[strconv.Quote(h.rightKey)] != "125" {
		t.Fatalf("reader2 values = %v, want {%q:11, %q:125}", gotByID, h.leftKey, h.rightKey)
	}

	// Simulate gateway crash & reopen: brand-new ReplicatedShardParticipantStore +
	// InteractiveCoordinator + pgwire.Server with zero in-memory state.
	reopenedStore, _, reopenedSrv := h.openGatewayStack(t)
	reopenedClient := openSQLDiagnosticWireSession(t, reopenedSrv)

	reopenedRows := wireRows(t, reopenedClient.query(t, `SELECT id, n FROM messages ORDER BY id`))
	if len(reopenedRows) != 2 {
		t.Fatalf("reopened gateway SELECT = %v, want 2 durable rows", reopenedRows)
	}
	gotReopened := map[string]string{
		reopenedRows[0][0]: reopenedRows[0][1],
		reopenedRows[1][0]: reopenedRows[1][1],
	}
	if gotReopened[strconv.Quote(h.leftKey)] != "11" || gotReopened[strconv.Quote(h.rightKey)] != "125" {
		t.Fatalf("reopened values = %v, want {%q:11, %q:125}", gotReopened, h.leftKey, h.rightKey)
	}

	// Verify point reads and follow-up multi-shard UPDATE work after reopen
	// (proves fresh instanceSalt avoids TransactionControl ID collision).
	wireRequireOK(t, reopenedClient.query(t, `BEGIN`), 'T')
	wireRequireOK(t, reopenedClient.query(t, fmt.Sprintf(`UPDATE messages SET n = 22 WHERE id = '%s'`, h.leftKey)), 'T')
	wireRequireOK(t, reopenedClient.query(t, fmt.Sprintf(`UPDATE messages SET n = 150 WHERE id = '%s'`, h.rightKey)), 'T')
	wireRequireOK(t, reopenedClient.query(t, `COMMIT`), 'I')

	if reopenedStore.PendingIntentCount(h.leftGroup) != 0 || reopenedStore.PendingIntentCount(h.rightGroup) != 0 {
		t.Fatalf("leaked intents after reopened commit: left=%d right=%d",
			reopenedStore.PendingIntentCount(h.leftGroup), reopenedStore.PendingIntentCount(h.rightGroup))
	}
	ptLeft := wireRows(t, reopenedClient.query(t, fmt.Sprintf(`SELECT id, n FROM messages WHERE id = '%s'`, h.leftKey)))
	ptRight := wireRows(t, reopenedClient.query(t, fmt.Sprintf(`SELECT id, n FROM messages WHERE id = '%s'`, h.rightKey)))
	if len(ptLeft) != 1 || ptLeft[0][1] != "22" || len(ptRight) != 1 || ptRight[0][1] != "150" {
		t.Fatalf("post-reopen point reads = left:%v right:%v, want 22 and 150", ptLeft, ptRight)
	}
}

func TestLiveRF3PGWireMultiShardSavepointRollbackToLeavesZeroLeakedIntents(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	client := openSQLDiagnosticWireSession(t, h.server)

	wireRequireOK(t, client.query(t, `BEGIN`), 'T')
	wireRequireOK(t, client.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 77)`, h.leftKey)), 'T')
	wireRequireOK(t, client.query(t, `SAVEPOINT s1`), 'T')
	wireRequireOK(t, client.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 999)`, h.rightKey)), 'T')
	wireRequireOK(t, client.query(t, `ROLLBACK TO SAVEPOINT s1`), 'T')
	wireRequireOK(t, client.query(t, `COMMIT`), 'I')

	if h.participants.PendingIntentCount(h.leftGroup) != 0 || h.participants.PendingIntentCount(h.rightGroup) != 0 {
		t.Fatalf("leaked intents after savepoint commit: left=%d right=%d",
			h.participants.PendingIntentCount(h.leftGroup), h.participants.PendingIntentCount(h.rightGroup))
	}

	// Verify from a fresh reopened gateway that shardA committed and shardB is empty.
	_, _, reopenedSrv := h.openGatewayStack(t)
	verify := openSQLDiagnosticWireSession(t, reopenedSrv)
	rows := wireRows(t, verify.query(t, `SELECT id, n FROM messages ORDER BY id`))
	if len(rows) != 1 || rows[0][0] != strconv.Quote(h.leftKey) || rows[0][1] != "77" {
		t.Fatalf("durable rows after SAVEPOINT ROLLBACK TO = %v, want [[%q 77]]", rows, h.leftKey)
	}
	// Prove shardB has zero leaked intents by inserting rightKey cleanly.
	wireRequireOK(t, verify.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 5)`, h.rightKey)), 'I')
}

func TestLiveRF3PGWireMultiShardRollbackAndWriteConflictSQLState40001(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	c1 := openSQLDiagnosticWireSession(t, h.server)
	c2 := openSQLDiagnosticWireSession(t, h.server)

	// 1. Multi-shard explicit ROLLBACK leaves zero rows and zero leaked intents.
	wireRequireOK(t, c1.query(t, `BEGIN`), 'T')
	wireRequireOK(t, c1.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 1)`, h.leftKey)), 'T')
	wireRequireOK(t, c1.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 2)`, h.rightKey)), 'T')
	wireRequireOK(t, c1.query(t, `ROLLBACK`), 'I')

	rows := wireRows(t, c1.query(t, `SELECT id, n FROM messages ORDER BY id`))
	if len(rows) != 0 {
		t.Fatalf("rows after ROLLBACK = %v, want empty", rows)
	}

	// Seed both shards for conflict test.
	wireRequireOK(t, c1.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 10)`, h.leftKey)), 'I')
	wireRequireOK(t, c1.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 20)`, h.rightKey)), 'I')

	// 2. Concurrent multi-shard write-write conflict -> SQLSTATE 40001.
	wireRequireOK(t, c1.query(t, `BEGIN`), 'T')
	wireRequireOK(t, c2.query(t, `BEGIN`), 'T')

	wireRequireOK(t, c1.query(t, fmt.Sprintf(`UPDATE messages SET n = 11 WHERE id = '%s'`, h.leftKey)), 'T')
	wireRequireOK(t, c1.query(t, fmt.Sprintf(`UPDATE messages SET n = 21 WHERE id = '%s'`, h.rightKey)), 'T')

	wireRequireOK(t, c2.query(t, fmt.Sprintf(`UPDATE messages SET n = 12 WHERE id = '%s'`, h.leftKey)), 'T')
	wireRequireOK(t, c2.query(t, fmt.Sprintf(`UPDATE messages SET n = 22 WHERE id = '%s'`, h.rightKey)), 'T')

	// c1 commits first.
	wireRequireOK(t, c1.query(t, `COMMIT`), 'I')

	// c2 MUST fail closed with SQLSTATE 40001 and leave zero orphaned intents.
	c2Msgs := c2.query(t, `COMMIT`)
	if gotState := wireErrorSQLState(t, c2Msgs); gotState != "40001" {
		t.Fatalf("conflicting COMMIT SQLSTATE = %q, want 40001", gotState)
	}
	if h.participants.PendingIntentCount(h.leftGroup) != 0 || h.participants.PendingIntentCount(h.rightGroup) != 0 {
		t.Fatalf("orphaned intents after conflict: left=%d right=%d",
			h.participants.PendingIntentCount(h.leftGroup), h.participants.PendingIntentCount(h.rightGroup))
	}

	// 3. Cross-gateway real RF3 shard ResultIntentBusy -> ErrWriteConflict.
	// Stage a durable intent on shard "left" via store A, then attempt to write
	// the same key from a completely independent store B (zero shared memory).
	storeB, _, _ := h.openGatewayStack(t)
	authCtx, err := serviceauthz.WithAuthority(context.Background(), h.userAuth)
	if err != nil {
		t.Fatal(err)
	}
	keyLeft := EncodeDistributedKey("messages", h.leftKey)
	now := hlc.NewClock(nil, 0).Now()
	intentA := []distributedtxn.WriteIntent{{
		Op:    distributedtxn.WriteOpPut,
		Key:   keyLeft,
		Value: []byte(fmt.Sprintf(`{"id":%q,"n":500}`, h.leftKey)),
	}}
	if err := h.participants.StageIntents(authCtx, h.leftGroup, 9001, now, now.Next(), intentA); err != nil {
		t.Fatalf("storeA StageIntents: %v", err)
	}

	// Store B has no local knowledge of txn 9001, so the conflict MUST come from
	// the real RF3 shard's ResultIntentBusy over shardservice RPC!
	intentB := []distributedtxn.WriteIntent{{
		Op:    distributedtxn.WriteOpPut,
		Key:   keyLeft,
		Value: []byte(fmt.Sprintf(`{"id":%q,"n":600}`, h.leftKey)),
	}}
	stageErr := storeB.StageIntents(authCtx, h.leftGroup, 9002, now, now.Next(), intentB)
	if !errors.Is(stageErr, distributedtxn.ErrWriteConflict) {
		t.Fatalf("cross-gateway StageIntents err = %v, want ErrWriteConflict", stageErr)
	}
	// Also verify ReadMVCC from store B observes ErrReplicatedReadIntentActive as IntentConflict.
	readRes, readErr := storeB.ReadMVCC(authCtx, h.leftGroup, keyLeft, hlc.NewClosedReadCut(now.Next()), 9003)
	if readErr != nil || !readRes.IntentConflict {
		t.Fatalf("cross-gateway ReadMVCC = (%+v, %v), want IntentConflict=true", readRes, readErr)
	}

	// Abort txn 9001 on the real RF3 shard -> zero leaked intents.
	if err := h.participants.ResolveIntent(authCtx, h.leftGroup, 9001, now.Next(), false); err != nil {
		t.Fatalf("storeA ResolveIntent(abort): %v", err)
	}
	if h.participants.PendingIntentCount(h.leftGroup) != 0 {
		t.Fatalf("storeA pending intents after abort = %d, want 0", h.participants.PendingIntentCount(h.leftGroup))
	}

	// Now store B's 1PC commit on keyLeft succeeds cleanly!
	if err := storeB.CommitSingleGroup(authCtx, h.leftGroup, 9004, now, now.Next(), nil, intentB); err != nil {
		t.Fatalf("storeB CommitSingleGroup after abort: %v", err)
	}
	finalRows := wireRows(t, c1.query(t, fmt.Sprintf(`SELECT id, n FROM messages WHERE id = '%s'`, h.leftKey)))
	if len(finalRows) != 1 || finalRows[0][1] != "600" {
		t.Fatalf("final row after abort+commit = %v, want [[%q 600]]", finalRows, h.leftKey)
	}
}

func TestLiveRF3PGWireScanIntentConflict1PCReadKeyAndConcurrentRace(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	clientA := openSQLDiagnosticWireSession(t, h.server)
	storeB, _, srvB := h.openGatewayStack(t)
	clientB := openSQLDiagnosticWireSession(t, srvB)

	// Seed two keys on shard "left" and one on shard "right".
	wireRequireOK(t, clientA.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 10)`, h.leftKey)), 'I')
	wireRequireOK(t, clientA.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 20)`, h.leftKey2)), 'I')
	wireRequireOK(t, clientA.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 30)`, h.rightKey)), 'I')

	authCtx, err := serviceauthz.WithAuthority(context.Background(), h.userAuth)
	if err != nil {
		t.Fatal(err)
	}
	clk := hlc.NewClock(nil, 0)
	readTS := clk.Now()
	commitTS := readTS.Next()
	keyLeft1 := EncodeDistributedKey("messages", h.leftKey)
	keyLeft2 := EncodeDistributedKey("messages", h.leftKey2)

	// 1. Stage an active durable intent on leftKey1 via store A.
	if err := h.participants.StageIntents(authCtx, h.leftGroup, 7101, readTS, commitTS, []distributedtxn.WriteIntent{{
		Op:    distributedtxn.WriteOpPut,
		Key:   keyLeft1,
		Value: []byte(fmt.Sprintf(`{"id":%q,"n":111}`, h.leftKey)),
	}}); err != nil {
		t.Fatalf("StageIntents(7101): %v", err)
	}

	// 1a. ScanKeys over pgwire on store B MUST fail closed with SQLSTATE 40001
	// (not generic XX000) when hitting ErrReplicatedReadIntentActive.
	scanMsgs := clientB.query(t, `SELECT id, n FROM messages ORDER BY id`)
	if gotState := wireErrorSQLState(t, scanMsgs); gotState != "40001" {
		t.Fatalf("ScanKeys on active intent SQLSTATE = %q, want 40001", gotState)
	}

	// 1b. CommitSingleGroup (1PC) on store B with readKeys=[leftKey1] and write=[leftKey2]
	// MUST detect the remote active intent on leftKey1 and return ErrSerializationFailure.
	onePCErr := storeB.CommitSingleGroup(
		authCtx, h.leftGroup, 7102, readTS, commitTS.Next(),
		[][]byte{keyLeft1},
		[]distributedtxn.WriteIntent{{
			Op:    distributedtxn.WriteOpPut,
			Key:   keyLeft2,
			Value: []byte(fmt.Sprintf(`{"id":%q,"n":222}`, h.leftKey2)),
		}},
	)
	if !errors.Is(onePCErr, distributedtxn.ErrSerializationFailure) {
		t.Fatalf("CommitSingleGroup with remote active readKey err = %v, want ErrSerializationFailure", onePCErr)
	}

	// 2. Abort txn 7101 using a fresh cache-empty ResolveIntent path (simulate
	// uncached/recovery abort where staged==nil in local map) and prove the
	// durable RF3 intent is actually released.
	gLeft := h.participants.getGroup(h.leftGroup)
	gLeft.mu.Lock()
	delete(gLeft.stagedTxns, 7101)
	if ks := gLeft.lookupKey(keyLeft1); ks != nil && ks.activeIntentTxn == 7101 {
		ks.activeIntentTxn = 0
		ks.activeIntentTS = hlc.Timestamp{}
	}
	gLeft.mu.Unlock()

	if err := h.participants.ResolveIntent(authCtx, h.leftGroup, 7101, commitTS, false); err != nil {
		t.Fatalf("uncached ResolveIntent(abort 7101): %v", err)
	}
	// Verify leftKey1 is unlocked on the RF3 shard by reading cleanly from store B.
	ptRows := wireRows(t, clientB.query(t, fmt.Sprintf(`SELECT id, n FROM messages WHERE id = '%s'`, h.leftKey)))
	if len(ptRows) != 1 || ptRows[0][1] != "10" {
		t.Fatalf("post-abort read from storeB = %v, want [[%q 10]]", ptRows, h.leftKey)
	}

	// 3. Concurrent 1PC CommitSingleGroup race on the same key with the same
	// readTS: exactly one must win and the other must fail with ErrWriteConflict
	// (no TOCTOU lost update).
	raceReadTS := clk.Now()
	raceCommit1 := raceReadTS.Next()
	raceCommit2 := raceCommit1.Next()
	var wg sync.WaitGroup
	errs := make([]error, 2)
	start := make(chan struct{})
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			cTS := raceCommit1
			if idx == 1 {
				cTS = raceCommit2
			}
			errs[idx] = storeB.CommitSingleGroup(
				authCtx, h.leftGroup, uint64(7200+idx), raceReadTS, cTS, nil,
				[]distributedtxn.WriteIntent{{
					Op:    distributedtxn.WriteOpPut,
					Key:   keyLeft2,
					Value: []byte(fmt.Sprintf(`{"id":%q,"n":%d}`, h.leftKey2, 300+idx)),
				}},
			)
		}(i)
	}
	close(start)
	wg.Wait()

	wins := 0
	conflicts := 0
	for _, e := range errs {
		if e == nil {
			wins++
		} else if errors.Is(e, distributedtxn.ErrWriteConflict) {
			conflicts++
		} else {
			t.Fatalf("unexpected concurrent 1PC error: %v", e)
		}
	}
	if wins != 1 || conflicts != 1 {
		t.Fatalf("concurrent 1PC results: wins=%d conflicts=%d errs=%v, want 1 win and 1 ErrWriteConflict", wins, conflicts, errs)
	}

	// 4. Multi-shard DELETE inside an interactive transaction + MVCC GC.
	wireRequireOK(t, clientA.query(t, `BEGIN`), 'T')
	wireRequireOK(t, clientA.query(t, fmt.Sprintf(`DELETE FROM messages WHERE id = '%s'`, h.leftKey)), 'T')
	wireRequireOK(t, clientA.query(t, fmt.Sprintf(`DELETE FROM messages WHERE id = '%s'`, h.rightKey)), 'T')
	wireRequireOK(t, clientA.query(t, `COMMIT`), 'I')

	remRows := wireRows(t, clientB.query(t, `SELECT id, n FROM messages ORDER BY id`))
	if len(remRows) != 1 || remRows[0][0] != strconv.Quote(h.leftKey2) {
		t.Fatalf("rows after multi-shard DELETE = %v, want only %q", remRows, h.leftKey2)
	}
	_ = h.participants.GC(clk.Now().Next())
	_ = storeB.GC(clk.Now().Next())
}

func TestLiveRF3PGWireLeaderFailoverMid2PC(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	authCtx, err := serviceauthz.WithAuthority(context.Background(), h.userAuth)
	if err != nil {
		t.Fatal(err)
	}
	clk := hlc.NewClock(nil, 0)
	readTS := clk.Now()
	commitTS := readTS.Next()
	keyLeft := EncodeDistributedKey("messages", h.leftKey)
	keyRight := EncodeDistributedKey("messages", h.rightKey)

	// Phase 1: Stage durable intents on BOTH shard "left" and shard "right".
	if err := h.participants.StageIntents(authCtx, h.leftGroup, 8101, readTS, commitTS, []distributedtxn.WriteIntent{{
		Op:    distributedtxn.WriteOpPut,
		Key:   keyLeft,
		Value: []byte(fmt.Sprintf(`{"id":%q,"n":401}`, h.leftKey)),
	}}); err != nil {
		t.Fatalf("StageIntents(left): %v", err)
	}
	if err := h.participants.StageIntents(authCtx, h.rightGroup, 8101, readTS, commitTS, []distributedtxn.WriteIntent{{
		Op:    distributedtxn.WriteOpPut,
		Key:   keyRight,
		Value: []byte(fmt.Sprintf(`{"id":%q,"n":402}`, h.rightKey)),
	}}); err != nil {
		t.Fatalf("StageIntents(right): %v", err)
	}

	// This test drives the participant API directly. Choose the decision
	// clock from both durable votes as the coordinator would.
	for _, group := range []uint64{h.leftGroup, h.rightGroup} {
		ts, err := h.participants.PreparedTimestamp(group, 8101)
		if err != nil {
			t.Fatal(err)
		}
		if commitTS.Less(ts) {
			commitTS = clk.Absorb(ts)
		}
	}

	// Identify and kill the current RF3 leader of shard "left" mid-2PC!
	var oldLeaderMember int = -1
	var oldLeaderID uint64
	probeCtx, probeCancel := context.WithTimeout(context.Background(), 5*time.Second)
	for m := 0; m < 3; m++ {
		st, pErr := h.left.owners[m].Probe(probeCtx, h.left.group)
		if pErr == nil && st.Status.LeaderID != 0 {
			oldLeaderID = st.Status.LeaderID
			oldLeaderMember = int(oldLeaderID) - 1
			break
		}
	}
	probeCancel()
	if oldLeaderMember < 0 || oldLeaderMember >= 3 {
		t.Fatalf("failed to identify current leader on shard left")
	}
	h.left.stopMember[oldLeaderMember]()

	// Wait for the surviving 2/3 RF3 quorum to elect a new leader on shard "left".
	electCtx, electCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer electCancel()
	newLeaderElected := false
	for electCtx.Err() == nil {
		var newLeader uint64
		agreed := 0
		for m := 0; m < 3; m++ {
			if m == oldLeaderMember {
				continue
			}
			st, pErr := h.left.owners[m].Probe(electCtx, h.left.group)
			if pErr == nil && st.Status.LeaderID != 0 && st.Status.LeaderID != oldLeaderID {
				if newLeader == 0 {
					newLeader = st.Status.LeaderID
				}
				if st.Status.LeaderID == newLeader {
					agreed++
				}
			}
		}
		if agreed == 2 && newLeader != 0 {
			newLeaderElected = true
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !newLeaderElected {
		t.Fatalf("surviving 2/3 quorum on shard left did not elect a new leader")
	}

	// Phase 3: Commit intents forward across BOTH shards (re-discovering the new
	// RF3 leader on shard "left" automatically).
	if err := h.participants.ResolveIntent(authCtx, h.leftGroup, 8101, commitTS, true); err != nil {
		t.Fatalf("ResolveIntent(left, commit) after leader failover: %v", err)
	}
	if err := h.participants.ResolveIntent(authCtx, h.rightGroup, 8101, commitTS, true); err != nil {
		t.Fatalf("ResolveIntent(right, commit): %v", err)
	}
	if h.participants.PendingIntentCount(h.leftGroup) != 0 || h.participants.PendingIntentCount(h.rightGroup) != 0 {
		t.Fatalf("leaked intents after failover commit: left=%d right=%d",
			h.participants.PendingIntentCount(h.leftGroup), h.participants.PendingIntentCount(h.rightGroup))
	}

	// Verify both rows are durably readable via pgwire from a fresh gateway stack.
	_, _, freshSrv := h.openGatewayStack(t)
	verify := openSQLDiagnosticWireSession(t, freshSrv)
	rows := wireRows(t, verify.query(t, `SELECT id, n FROM messages ORDER BY id`))
	if len(rows) != 2 {
		t.Fatalf("rows after mid-2PC leader failover = %v, want 2 rows", rows)
	}
	got := map[string]string{rows[0][0]: rows[0][1], rows[1][0]: rows[1][1]}
	if got[strconv.Quote(h.leftKey)] != "401" || got[strconv.Quote(h.rightKey)] != "402" {
		t.Fatalf("values after mid-2PC leader failover = %v, want {%q:401, %q:402}", got, h.leftKey, h.rightKey)
	}
}
