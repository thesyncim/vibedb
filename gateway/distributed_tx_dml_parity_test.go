package gateway

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/pkg/hlc"
	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibedb/shardservice"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
)

type liveRF3BundleShardSpec struct {
	readAuthority bool
	guest         *graphGuest
	dist          distribution.DistributionName
	shard         distribution.ShardID
	allocGen      uint64
	keyRange      distribution.KeyRange
	baseTable     string
	baseCreateSQL string
	globalIndexes []clusterdriver.ReplicatedGlobalIndexRelation
	localIndexSQL string
	nodeBase      byte
	groupSalt     byte
	endpointPref  string
}

func startLiveRF3BundleShardGroup(
	t testing.TB,
	tlsAuth *gatewayTLSAuthority,
	domain rafttransport.TrustDomain,
	gatewayNode rafttransport.NodeID,
	userNode rafttransport.NodeID,
	spec liveRF3BundleShardSpec,
) *liveRF3ShardGroup {
	t.Helper()
	g := &liveRF3ShardGroup{
		shard:    spec.shard,
		allocGen: spec.allocGen,
		keyRange: spec.keyRange,
	}

	// A WAL takes its full size on disk when it is created, three to a group,
	// and a materialized view starts a group each time it is filled.
	const spare = 8 << 20
	walOpts := raftstore.Options{
		MaxFileBytes: int64(raftstore.HeaderBytes+raftstore.MaxSnapshotBaseRecordBytes+
			raftstore.MinimumReadyRecordBytes) + raftstore.MinimumReadyLiveBytes + spare,
		MaxRecordBytes: raftstore.MinimumReadyRecordBytes, MaxRecords: 16384,
		MaxEntries: raftstore.MaxReadyEntries + 16384, MaxLiveBytes: raftstore.MinimumReadyLiveBytes + spare,
	}
	authority := clusterdriver.ReplicatedAuthorityProfile{
		ActivePolicyGeneration: 5, ProtectionEpoch: 7, OwnershipEpoch: 11,
		SchemaGeneration: 13, RoutingVersion: 17, RouteGeneration: 19,
	}

	var runtimes [3]*raftmember.Runtime
	var ids [3]raftmember.RuntimeIdentity
	local, count := 0, 3
	if spec.guest != nil {
		local, count = spec.guest.member, 1
	}
	var reads [3]*clusterdriver.ReplicatedApply
	for member := 0; member < 3; member++ {
		memberID := uint64(member + 1)
		identity := raftstore.Identity{
			Distribution: string(spec.dist), Shard: string(spec.shard),
			AllocationGeneration: spec.allocGen, MemberID: memberID,
		}
		identity.ClusterID = domain.ClusterID
		identity.ClusterIncarnation = domain.ClusterIncarnation
		for i := range identity.ShardIncarnation {
			identity.ShardIncarnation[i] = byte(i+41) ^ spec.groupSalt
			identity.GroupID[i] = byte(i+61) ^ spec.groupSalt
			identity.StoreID[i] = byte(i+81) ^ spec.groupSalt ^ byte(memberID)
		}
		ids[member].StoreID = identity.StoreID
		ids[member].NodeIncarnation = 1
		if !spec.local(member) {
			continue
		}
		key := raftstore.Key{ID: "live-rf3-parity-key", Wrapped: []byte("opaque-wrapped-key")}
		for i := range key.Material {
			key.Material[i] = byte(i + 1)
		}
		baseIndex, baseTerm := uint64(1), uint64(1)
		storageRoot := t.TempDir()
		wal, err := raftstore.Create(
			filepath.Join(storageRoot, "member.wal"), identity, key,
			raftstore.Bootstrap{TopologyRecoveryEpoch: 3, Snapshot: &pb.Snapshot{
				Data: []byte("live-rf3-parity-bootstrap"),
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
		database, err := clusterdriver.InitializeShardStore(
			filepath.Join(storageRoot, "member.vdb"), clusterdriver.ShardStoreBinding{
				Distribution:         spec.dist,
				Shard:                spec.shard,
				AllocationGeneration: distribution.ShardAllocationGeneration(spec.allocGen),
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
		execDDL := func(ddl string) error {
			prep, prepErr := sess.Prepare(context.Background(), ddl)
			if prepErr == nil {
				_, prepErr = prep.Exec(context.Background(), nil)
			}
			if prep != nil {
				prepErr = errors.Join(prepErr, prep.Close())
			}
			return prepErr
		}
		ddlErr := execDDL(spec.baseCreateSQL)
		if ddlErr == nil && spec.localIndexSQL != "" {
			ddlErr = execDDL(spec.localIndexSQL)
		}
		for _, gidx := range spec.globalIndexes {
			if ddlErr != nil {
				break
			}
			ddlErr = execDDL(fmt.Sprintf(`CREATE TABLE %s (PRIMARY KEY (key))`, gidx.Table))
		}
		if err := errors.Join(ddlErr, sess.Close()); err != nil {
			t.Fatal(err)
		}

		var base clusterdriver.ReplicatedShardStoreIdentity
		if len(spec.globalIndexes) == 0 {
			base, err = raftmember.BindPreparedSQL(wal, database, authority, spec.baseTable)
		} else {
			binding, bindErr := raftmember.BindingFromWAL(wal, authority)
			if bindErr != nil {
				t.Fatal(bindErr)
			}
			base, err = database.BindReplicatedShardStoreBundle(binding, spec.baseTable, spec.globalIndexes)
		}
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
			wal, database, authority, base, clusterdriver.ReplicatedApplyOptions{
				MaxSessions: 32, RetryWindow: 8,
				TxnLimits: durable.TxnLimits{MaxTables: 8, MaxDocuments: 2048, MaxBytes: 64 << 20},
				Placement: clusterdriver.ReplicatedPlacementProfile{
					Format:        clusterdriver.ReplicatedPlacementProfileFormat,
					ShardKeys:     base.UserPrimaryKeys,
					TupleVersion:  distribution.CurrentTupleVersion,
					MapperVersion: distribution.NativeMapperVersion,
					Range:         spec.keyRange,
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
		ids[member] = rt.Identity()
		if spec.guest != nil && ids[member].NodeIncarnation != 1 {
			t.Fatal("expected fresh WAL")
		}
		runtimes[member] = rt
		g.bases[member] = base
		reads[member] = apply
		g.applies[member] = apply
	}
	if spec.readAuthority {
		configureGraphAuthority(t, runtimes)
	}
	g.group = ids[local].Group

	members := make([]rafttransport.Member, 0, 3)
	var peerTLS [3]*rafttransport.PeerTLS
	var raftListeners [3]net.Listener
	var raftAddrs [3]string
	for member := 0; member < 3; member++ {
		g.nodes[member][0] = spec.nodeBase + byte(member)
		members = append(members, rafttransport.Member{
			Group: g.group, ReplicaSetVersion: 1,
			MemberID: uint64(member + 1), Node: g.nodes[member],
			Role: rafttransport.MemberVoter,
		})
		peerTLS[member] = tlsAuth.profile(t, rafttransport.PeerIdentity{
			TrustDomain: domain, Node: g.nodes[member],
		})
		raftAddrs[member] = spec.addr(member, 30000)
		if !spec.local(member) {
			continue
		}
		ln, err := net.Listen("tcp", raftAddrs[member])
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
		if !spec.local(member) {
			continue
		}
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
		if spec.guest != nil {
			spec.guest.metrics = append(spec.guest.metrics, metrics)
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
		if !spec.local(member) {
			continue
		}
		peerCtx, cancel := context.WithCancel(context.Background())
		peerCancels[member] = cancel
		go func(m int, c context.Context) {
			_ = g.peers[m].Run(c)
		}(member, peerCtx)
	}
	for member := 0; member < 3; member++ {
		if !spec.local(member) {
			continue
		}
		select {
		case <-g.peers[member].Started():
		case <-time.After(5 * time.Second):
			t.Fatalf("shard %s peer %d did not start", spec.shard, member)
		}
	}

	// Only the designated guest starts election ticks before the first
	// leader is visible. All voters run ordinary ticks throughout measurement.
	var electedGuest chan struct{}
	if spec.guest != nil && uint64(local+1) != spec.allocGen {
		electedGuest = make(chan struct{})
	}
	stopPulses := make(chan struct{})
	go func() {
		if electedGuest != nil {
			select {
			case <-stopPulses:
				return
			case <-electedGuest:
			}
		}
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
		g.rpcAddrs[member] = spec.addr(member, 31000)
		if !spec.local(member) {
			continue
		}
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
		ln, err := net.Listen("tcp", g.rpcAddrs[member])
		if err != nil {
			t.Fatal(err)
		}
		rpcListeners[member] = ln
		g.rpcAddrs[member] = ln.Addr().String()
		g.servers[member] = srv
		rpcCtx, cancel := context.WithCancel(context.Background())
		rpcCancels[member] = cancel
		go func(c context.Context, s *shardservice.ReplicatedServer, l net.Listener, stls *shardservice.ReplicatedServerTLS) {
			_ = s.ServeAuthenticated(c, l, stls, deadline, 64, 16)
		}(rpcCtx, srv, ln, srvTLS)
	}

	var stopOnce [3]sync.Once
	for member := 0; member < 3; member++ {
		m := member
		g.stopMember[m] = func() {
			stopOnce[m].Do(func() {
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
			g.stopMember[member]()
		}
	})

	waitLimit := 10 * time.Second
	if spec.guest != nil {
		waitLimit = time.Minute
	}
	waitCtx, waitCancel := context.WithTimeout(context.Background(), waitLimit)
	defer waitCancel()
	elected := false
	for waitCtx.Err() == nil {
		okCount := 0
		var leaderID, term uint64
		for member := 0; member < 3; member++ {
			if !spec.local(member) {
				continue
			}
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
		if okCount == count && leaderID != 0 {
			if spec.guest != nil {
				if leaderID != spec.allocGen {
					t.Fatalf("guest leader %d, want %d", leaderID, spec.allocGen)
				}
				t.Logf("group=%s leader=%d", spec.shard, leaderID)
				if electedGuest != nil {
					close(electedGuest)
				}
			}
			elected = true
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !elected {
		t.Fatalf("shard %s/%s did not elect RF3 leader within timeout", spec.dist, spec.shard)
	}

	rt0 := ids[local]
	auth0 := g.bases[local].Binding.Authority
	g.descriptor = ReplicatedShardDescriptor{
		Distribution:         spec.dist,
		Shard:                spec.shard,
		Group:                g.group,
		AllocationGeneration: distribution.ShardAllocationGeneration(spec.allocGen),
		RangeIdentity:        replication.Digest{0x71, spec.groupSalt},
		LineageDigest:        replication.Digest{0x72, spec.groupSalt},
		ForwardingRuleDigest: replication.Digest{0x73, spec.groupSalt},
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
				StoreID:         ids[0].StoreID,
				NodeIncarnation: ids[0].NodeIncarnation,
				Endpoint:        distribution.EndpointID(fmt.Sprintf("%s-a", spec.endpointPref)),
				NativeEndpoint:  distribution.EndpointID(fmt.Sprintf("%s-native-a", spec.endpointPref)),
				ControlEndpoint: distribution.EndpointID(fmt.Sprintf("%s-control-a", spec.endpointPref)),
			},
			{
				Member:          2,
				Node:            g.nodes[1],
				StoreID:         ids[1].StoreID,
				NodeIncarnation: ids[1].NodeIncarnation,
				Endpoint:        distribution.EndpointID(fmt.Sprintf("%s-b", spec.endpointPref)),
				NativeEndpoint:  distribution.EndpointID(fmt.Sprintf("%s-native-b", spec.endpointPref)),
				ControlEndpoint: distribution.EndpointID(fmt.Sprintf("%s-control-b", spec.endpointPref)),
			},
			{
				Member:          3,
				Node:            g.nodes[2],
				StoreID:         ids[2].StoreID,
				NodeIncarnation: ids[2].NodeIncarnation,
				Endpoint:        distribution.EndpointID(fmt.Sprintf("%s-c", spec.endpointPref)),
				NativeEndpoint:  distribution.EndpointID(fmt.Sprintf("%s-native-c", spec.endpointPref)),
				ControlEndpoint: distribution.EndpointID(fmt.Sprintf("%s-control-c", spec.endpointPref)),
			},
		},
	}
	g.profile = ReplicatedTableProfile{
		Table:               spec.baseTable,
		Relation:            1,
		PrimaryKeys:         g.bases[local].UserPrimaryKeys,
		SchemaGeneration:    auth0.SchemaGeneration,
		LogicalSchemaDigest: replication.Digest{10},
		MaxKeyBytes:         256,
		MaxDocumentBytes:    4 << 20,
	}
	return g
}

type liveRF3ParityHarness struct {
	tlsAuth     *gatewayTLSAuthority
	domain      rafttransport.TrustDomain
	gatewayNode rafttransport.NodeID
	userAuth    serviceauthz.Authority

	usersLeft    *liveRF3ShardGroup
	usersRight   *liveRF3ShardGroup
	stagingAll   *liveRF3ShardGroup
	snapshot     *Snapshot
	holder       *CatalogHolder
	replicated   *ReplicatedExecutor
	executor     *Executor
	participants *ReplicatedShardParticipantStore
	coord        *distributedtxn.InteractiveCoordinator
	server       *pgwire.Server

	leftIDs     []int
	rightIDs    []int
	leftEmails  []string
	rightEmails []string
}

func newLiveRF3ParityHarness(t *testing.T) *liveRF3ParityHarness {
	t.Helper()
	tlsAuth := newGatewayTLSAuthority(t)
	domain := rafttransport.TrustDomain{
		ClusterID:          [16]byte{11, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
		ClusterIncarnation: [16]byte{31, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36},
	}
	gatewayNode := rafttransport.NodeID{0x50}
	userNode := rafttransport.NodeID{0x60}
	userAuth := serviceauthz.Authority{Node: userNode, Generation: 1}

	boundary := distribution.KeyspacePoint{0x80}
	leftRange := distribution.KeyRange{End: distribution.KeyspaceEnd{Point: boundary}}
	rightRange := distribution.KeyRange{Start: boundary, End: distribution.KeyspaceEnd{Max: true}}
	fullRange := distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}}

	usersCreateSQL := `CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT, name TEXT DEFAULT 'anon', score INTEGER DEFAULT 0)`
	stagingCreateSQL := `CREATE TABLE staging (id INTEGER PRIMARY KEY, email TEXT, name TEXT, score INTEGER)`
	emailGlobalRel := []clusterdriver.ReplicatedGlobalIndexRelation{{
		Relation:      2,
		Table:         "users__users_email_key",
		IndexID:       1,
		Incarnation:   1,
		LocatorCount:  1,
		Unique:        true,
		KeyEncoding:   clusterdriver.ReplicatedRelationKeyCanonicalTuple,
		KeyArity:      1,
		TupleVersion:  distribution.CurrentTupleVersion,
		MapperVersion: distribution.NativeMapperVersion,
		BucketBits:    distribution.DefaultVirtualBucketBits,
	}}

	usersLeft := startLiveRF3BundleShardGroup(t, tlsAuth, domain, gatewayNode, userNode, liveRF3BundleShardSpec{
		dist:          "users-data",
		shard:         "left",
		allocGen:      1,
		keyRange:      leftRange,
		baseTable:     "users",
		baseCreateSQL: usersCreateSQL,
		globalIndexes: emailGlobalRel,
		nodeBase:      0x10,
		groupSalt:     0x11,
		endpointPref:  "uleft",
	})
	usersRight := startLiveRF3BundleShardGroup(t, tlsAuth, domain, gatewayNode, userNode, liveRF3BundleShardSpec{
		dist:          "users-data",
		shard:         "right",
		allocGen:      2,
		keyRange:      rightRange,
		baseTable:     "users",
		baseCreateSQL: usersCreateSQL,
		globalIndexes: emailGlobalRel,
		nodeBase:      0x20,
		groupSalt:     0x12,
		endpointPref:  "uright",
	})
	stagingAll := startLiveRF3BundleShardGroup(t, tlsAuth, domain, gatewayNode, userNode, liveRF3BundleShardSpec{
		dist:          "staging-data",
		shard:         "all",
		allocGen:      3,
		keyRange:      fullRange,
		baseTable:     "staging",
		baseCreateSQL: stagingCreateSQL,
		nodeBase:      0x30,
		groupSalt:     0x13,
		endpointPref:  "stag",
	})

	usersManifest, err := distribution.NewManifest("users-data", 17, []distribution.Shard{
		{
			ID: "left", AllocationGeneration: 1, Epoch: 11,
			Leaders: []distribution.EndpointID{"uleft-a", "uleft-b", "uleft-c"},
			Range:   leftRange,
		},
		{
			ID: "right", AllocationGeneration: 2, Epoch: 11,
			Leaders: []distribution.EndpointID{"uright-a", "uright-b", "uright-c"},
			Range:   rightRange,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	stagingManifest, err := distribution.NewManifest("staging-data", 17, []distribution.Shard{
		{
			ID: "all", AllocationGeneration: 3, Epoch: 11,
			Leaders: []distribution.EndpointID{"stag-a", "stag-b", "stag-c"},
			Range:   fullRange,
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	cfg := distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{
			{Name: "users-data", Arity: 1, MapperVersion: distribution.NativeMapperVersion},
			{Name: "staging-data", Arity: 1, MapperVersion: distribution.NativeMapperVersion},
		},
		Placements: []distribution.TablePlacement{
			{Table: "users", Distribution: "users-data", Columns: []string{"/id"}},
			{Table: "users__users_email_key", Distribution: "users-data", Columns: []string{"/email"}},
			{Table: "staging", Distribution: "staging-data", Columns: []string{"/id"}},
		},
		Manifests: []*distribution.Manifest{usersManifest, stagingManifest},
	}
	endpoints := map[distribution.EndpointID]string{
		"uleft-a":         "127.0.0.1:27001",
		"uleft-b":         "127.0.0.1:27002",
		"uleft-c":         "127.0.0.1:27003",
		"uleft-native-a":  usersLeft.rpcAddrs[0],
		"uleft-native-b":  usersLeft.rpcAddrs[1],
		"uleft-native-c":  usersLeft.rpcAddrs[2],
		"uleft-control-a": "127.0.0.1:27201",
		"uleft-control-b": "127.0.0.1:27202",
		"uleft-control-c": "127.0.0.1:27203",

		"uright-a":         "127.0.0.1:28001",
		"uright-b":         "127.0.0.1:28002",
		"uright-c":         "127.0.0.1:28003",
		"uright-native-a":  usersRight.rpcAddrs[0],
		"uright-native-b":  usersRight.rpcAddrs[1],
		"uright-native-c":  usersRight.rpcAddrs[2],
		"uright-control-a": "127.0.0.1:28201",
		"uright-control-b": "127.0.0.1:28202",
		"uright-control-c": "127.0.0.1:28203",

		"stag-a":         "127.0.0.1:29001",
		"stag-b":         "127.0.0.1:29002",
		"stag-c":         "127.0.0.1:29003",
		"stag-native-a":  stagingAll.rpcAddrs[0],
		"stag-native-b":  stagingAll.rpcAddrs[1],
		"stag-native-c":  stagingAll.rpcAddrs[2],
		"stag-control-a": "127.0.0.1:29201",
		"stag-control-b": "127.0.0.1:29202",
		"stag-control-c": "127.0.0.1:29203",
	}

	emailIdxProfile := usersLeft.profile
	emailIdxProfile.Table = "users__users_email_key"
	emailIdxProfile.Relation = 2
	emailIdxProfile.PrimaryKeys = []string{"/email"}

	indexes := []IndexDescriptor{{
		IndexID:      1,
		Incarnation:  1,
		Table:        "users",
		Name:         "users_email_key",
		Relation:     "users__users_email_key",
		Paths:        []string{"/email"},
		LocatorPaths: []string{"/id"},
		PrimaryPaths: []string{"/id"},
		Flags:        IndexGlobal | IndexUnique | IndexOrdered,
		Lifecycle:    IndexReady,
	}}
	decls := []ReplicatedTableDeclaration{
		{Table: "users", CreateTable: usersCreateSQL},
		{Table: "users__users_email_key", CreateTable: `CREATE TABLE users__users_email_key (email TEXT PRIMARY KEY)`},
		{Table: "staging", CreateTable: stagingCreateSQL},
	}

	snapshot, err := NewSnapshotWithReplicatedTableMetadata(
		cfg, endpoints, 5, indexes, nil,
		[]ReplicatedShardDescriptor{usersLeft.descriptor, usersRight.descriptor, stagingAll.descriptor},
		[]ReplicatedTableProfile{usersLeft.profile, emailIdxProfile, stagingAll.profile},
		decls,
	)
	if err != nil {
		t.Fatal(err)
	}

	h := &liveRF3ParityHarness{
		tlsAuth:     tlsAuth,
		domain:      domain,
		gatewayNode: gatewayNode,
		userAuth:    userAuth,
		usersLeft:   usersLeft,
		usersRight:  usersRight,
		stagingAll:  stagingAll,
		snapshot:    snapshot,
	}
	h.holder, h.replicated, h.executor, h.participants, h.coord, h.server = h.openGateway(t)

	// Precompute deterministic integer IDs and email strings hashing to left vs right
	// so tests can deliberately exercise BOTH 1PC (same shard) and 2PC (cross-shard).
	dtx, err := h.executor.BeginDistributedTxInto(context.Background(), h.coord, sqldriver.TxOptions{ReadOnly: true}, new(DistributedTxWorkspace))
	if err != nil {
		t.Fatalf("BeginDistributedTx: %v", err)
	}
	for id := 1; len(h.leftIDs) < 12 || len(h.rightIDs) < 12; id++ {
		numScalar, err := distribution.NewNumber(strconv.Itoa(id))
		if err != nil {
			t.Fatal(err)
		}
		_, shard, err := snapshot.routeTableScalar("users", numScalar)
		if err != nil {
			t.Fatal(err)
		}
		if shard == "left" && len(h.leftIDs) < 12 {
			h.leftIDs = append(h.leftIDs, id)
		} else if shard == "right" && len(h.rightIDs) < 12 {
			h.rightIDs = append(h.rightIDs, id)
		}
	}
	for i := 1; len(h.leftEmails) < 12 || len(h.rightEmails) < 12; i++ {
		email := fmt.Sprintf("u%03d@example.com", i)
		_, shard, err := snapshot.routeTableScalar("users__users_email_key", distribution.NewString(email))
		if err != nil {
			t.Fatal(err)
		}
		if shard == "left" && len(h.leftEmails) < 12 {
			h.leftEmails = append(h.leftEmails, email)
		} else if shard == "right" && len(h.rightEmails) < 12 {
			h.rightEmails = append(h.rightEmails, email)
		}
	}
	_ = dtx.Rollback(context.Background())
	return h
}

func (h *liveRF3ParityHarness) openGateway(
	t *testing.T,
) (*CatalogHolder, *ReplicatedExecutor, *Executor, *ReplicatedShardParticipantStore, *distributedtxn.InteractiveCoordinator, *pgwire.Server) {
	t.Helper()
	holder := NewCatalogHolder(h.snapshot)
	gatewayProfile := h.tlsAuth.profile(t, rafttransport.PeerIdentity{
		TrustDomain: h.domain, Node: h.gatewayNode,
	})
	dialer := &net.Dialer{}
	muxClient, err := NewAuthenticatedReplicatedClient(AuthenticatedReplicatedClientOptions{
		TLS:                      gatewayProfile,
		Dial:                     func(ctx context.Context, addr string) (net.Conn, error) { return dialer.DialContext(ctx, "tcp", addr) },
		HandshakeDeadline:        func() time.Time { return time.Now().Add(5 * time.Second) },
		MaxConnections:           16,
		MaxPerEndpoint:           2,
		MaxIdlePerEndpoint:       2,
		MaxHandshakes:            8,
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
	participants, err := NewReplicatedShardParticipantStore(ReplicatedShardParticipantStoreOptions{
		Catalog:           holder,
		Executor:          replicatedExec,
		Authority:         h.userAuth,
		RecoveryAuthority: serviceauthz.Authority{Node: liveRF3InternalNode, Generation: 1},
		Tenant:            []byte("parity-tenant"),
	})
	if err != nil {
		t.Fatal(err)
	}
	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock:        hlc.NewClock(nil, 0),
		Participants: participants,
		Decisions:    distributedtxn.NewMemoryDecisionStore(),
		Isolation:    distributedtxn.IsolationSerializable,
	})
	if err != nil {
		t.Fatal(err)
	}

	server, err := pgwire.NewServerWithBackend(
		&PostgreSQLBackend{
			Executor: exec,
			Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
				return h.userAuth, nil
			},
			DistributedTxn: coord,
		},
		pgwire.Options{Auth: pgwire.Trust(), Database: "app"},
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Close() })
	return holder, replicatedExec, exec, participants, coord, server
}

func TestDistributedTxDMLParityLiveRF3UniqueGlobalIndexLifecycle(t *testing.T) {
	h := newLiveRF3ParityHarness(t)
	client := openSQLDiagnosticWireSession(t, h.server)

	// 1. 1PC (leftID + leftEmail) AND 2PC (leftID + rightEmail, rightID + leftEmail)
	//    plus NULL unique values inside BEGIN ... COMMIT.
	wireRequireOK(t, client.query(t, `BEGIN`), 'T')
	wireRequireOK(t, client.query(t, fmt.Sprintf(`INSERT INTO users (id, email, name, score) VALUES (%d, '%s', 'alice', 10)`, h.leftIDs[0], h.leftEmails[0])), 'T')
	wireRequireOK(t, client.query(t, fmt.Sprintf(`INSERT INTO users (id, email, name, score) VALUES (%d, '%s', 'bob', 20)`, h.leftIDs[1], h.rightEmails[0])), 'T')
	wireRequireOK(t, client.query(t, fmt.Sprintf(`INSERT INTO users (id, email, name, score) VALUES (%d, NULL, 'null1', 1)`, h.rightIDs[0])), 'T')
	// Omitting nullable UNIQUE column email must also work!
	wireRequireOK(t, client.query(t, fmt.Sprintf(`INSERT INTO users (id, name, score) VALUES (%d, 'null2', 2)`, h.rightIDs[1])), 'T')

	// Duplicate email within SAME transaction -> SQLSTATE 23505 (using SAVEPOINT to recover).
	wireRequireOK(t, client.query(t, `SAVEPOINT dup_check`), 'T')
	dupMsg := client.query(t, fmt.Sprintf(`INSERT INTO users (id, email, name, score) VALUES (%d, '%s', 'dup-in-tx', 99)`, h.rightIDs[2], h.rightEmails[0]))
	if state := wireErrorSQLState(t, dupMsg); state != "23505" {
		t.Fatalf("in-tx duplicate UNIQUE email SQLSTATE = %q, want 23505: %q", state, dupMsg['E'])
	}
	wireRequireOK(t, client.query(t, `ROLLBACK TO SAVEPOINT dup_check`), 'T')

	// SAVEPOINT + ROLLBACK TO releases staged unique value so another row can claim it.
	wireRequireOK(t, client.query(t, `SAVEPOINT sp_email`), 'T')
	wireRequireOK(t, client.query(t, fmt.Sprintf(`INSERT INTO users (id, email, name, score) VALUES (%d, '%s', 'ephemeral', 5)`, h.rightIDs[2], h.rightEmails[1])), 'T')
	wireRequireOK(t, client.query(t, `ROLLBACK TO SAVEPOINT sp_email`), 'T')
	wireRequireOK(t, client.query(t, fmt.Sprintf(`INSERT INTO users (id, email, name, score) VALUES (%d, '%s', 'claimed', 30)`, h.leftIDs[2], h.rightEmails[1])), 'T')

	wireRequireOK(t, client.query(t, `COMMIT`), 'I')

	// 2. Duplicate against COMMITTED unique value -> SQLSTATE 23505.
	wireRequireOK(t, client.query(t, `BEGIN`), 'T')
	dupCommitted := client.query(t, fmt.Sprintf(`INSERT INTO users (id, email, name, score) VALUES (%d, '%s', 'dup-committed', 1)`, h.rightIDs[3], h.leftEmails[0]))
	if state := wireErrorSQLState(t, dupCommitted); state != "23505" {
		t.Fatalf("committed duplicate UNIQUE email SQLSTATE = %q, want 23505: %q", state, dupCommitted['E'])
	}
	wireRequireOK(t, client.query(t, `ROLLBACK`), 'I')

	// 3. UPDATE changing email releases old unique value AND blocks new unique value;
	//    UPDATE swapping two rows' emails in ONE statement fails row by row, as in
	//    PostgreSQL, and three statements swap them;
	//    DELETE releases unique value for immediate reuse in the same tx.
	wireRequireOK(t, client.query(t, `BEGIN`), 'T')
	// Move alice's email from leftEmails[0] -> leftEmails[1]; immediately reuse leftEmails[0] on a new row.
	wireRequireOK(t, client.query(t, fmt.Sprintf(`UPDATE users SET email = '%s' WHERE id = %d`, h.leftEmails[1], h.leftIDs[0])), 'T')
	wireRequireOK(t, client.query(t, fmt.Sprintf(`INSERT INTO users (id, email, name, score) VALUES (%d, '%s', 'reused', 40)`, h.rightIDs[3], h.leftEmails[0])), 'T')

	// Swap emails between leftIDs[0] (leftEmails[1]) and leftIDs[1] (rightEmails[0]) in ONE UPDATE statement!
	wireRequireOK(t, client.query(t, `SAVEPOINT swap`), 'T')
	swap := client.query(t, fmt.Sprintf(
		`UPDATE users SET email = CASE WHEN id = %d THEN '%s' ELSE '%s' END WHERE id IN (%d, %d)`,
		h.leftIDs[0], h.rightEmails[0], h.leftEmails[1], h.leftIDs[0], h.leftIDs[1],
	))
	if state := wireErrorSQLState(t, swap); state != "23505" {
		t.Fatalf("one-statement swap SQLSTATE = %q, want 23505: %q", state, swap['E'])
	}
	wireRequireOK(t, client.query(t, `ROLLBACK TO SAVEPOINT swap`), 'T')
	for _, step := range []struct {
		id    int
		email string
	}{{h.leftIDs[0], "spare@example.com"}, {h.leftIDs[1], h.leftEmails[1]}, {h.leftIDs[0], h.rightEmails[0]}} {
		wireRequireOK(t, client.query(t, fmt.Sprintf(`UPDATE users SET email = '%s' WHERE id = %d`, step.email, step.id)), 'T')
	}

	// Update NULL email -> non-NULL, and non-NULL -> NULL (releasing the old email!).
	wireRequireOK(t, client.query(t, fmt.Sprintf(`UPDATE users SET email = '%s' WHERE id = %d`, h.leftEmails[2], h.rightIDs[0])), 'T')
	wireRequireOK(t, client.query(t, fmt.Sprintf(`UPDATE users SET email = NULL WHERE id = %d`, h.rightIDs[0])), 'T')
	wireRequireOK(t, client.query(t, fmt.Sprintf(`UPDATE users SET email = '%s' WHERE id = %d`, h.leftEmails[2], h.rightIDs[1])), 'T')

	// DELETE leftIDs[2] (which holds rightEmails[1]) and immediately reuse rightEmails[1].
	wireRequireOK(t, client.query(t, fmt.Sprintf(`DELETE FROM users WHERE id = %d`, h.leftIDs[2])), 'T')
	wireRequireOK(t, client.query(t, fmt.Sprintf(`INSERT INTO users (id, email, name, score) VALUES (%d, '%s', 'after-del', 50)`, h.rightIDs[4], h.rightEmails[1])), 'T')
	wireRequireOK(t, client.query(t, `COMMIT`), 'I')

	// 4. Fresh independent gateway (zero cached MVCC state!) verifies durable RF3
	//    persistence of BOTH base rows AND global unique index entries.
	_, _, _, _, _, freshServer := h.openGateway(t)
	freshClient := openSQLDiagnosticWireSession(t, freshServer)
	wireRequireOK(t, freshClient.query(t, `BEGIN`), 'T')
	rows := wireRows(t, freshClient.query(t, fmt.Sprintf(`SELECT id, email, name FROM users WHERE id IN (%d, %d, %d, %d) ORDER BY id`, h.leftIDs[0], h.leftIDs[1], h.rightIDs[3], h.rightIDs[4])))
	wireRequireOK(t, freshClient.query(t, `ROLLBACK`), 'I')
	if len(rows) != 4 {
		t.Fatalf("fresh gateway saw %d rows, want 4: %v", len(rows), rows)
	}

	// Fresh gateway must enforce 23505 against durably committed unique index on RF3 shards.
	wireRequireOK(t, freshClient.query(t, `BEGIN`), 'T')
	freshDup := freshClient.query(t, fmt.Sprintf(`INSERT INTO users (id, email, name, score) VALUES (%d, '%s', 'fresh-dup', 1)`, h.rightIDs[5], h.rightEmails[1]))
	if state := wireErrorSQLState(t, freshDup); state != "23505" {
		t.Fatalf("fresh gateway duplicate UNIQUE SQLSTATE = %q, want 23505: %q", state, freshDup['E'])
	}
	wireRequireOK(t, freshClient.query(t, `ROLLBACK`), 'I')
}

func TestDistributedTxDMLParityLiveRF3UniqueConcurrentRace(t *testing.T) {
	h := newLiveRF3ParityHarness(t)

	// Subtest A: Same-gateway concurrent race (2PC cross-shard).
	t.Run("SameGateway", func(t *testing.T) {
		cA := openSQLDiagnosticWireSession(t, h.server)
		cB := openSQLDiagnosticWireSession(t, h.server)

		wireRequireOK(t, cA.query(t, `BEGIN`), 'T')
		wireRequireOK(t, cB.query(t, `BEGIN`), 'T')

		// Both insert different PKs on different shards with the SAME unique email.
		wireRequireOK(t, cA.query(t, fmt.Sprintf(`INSERT INTO users (id, email, name, score) VALUES (%d, '%s', 'raceA', 1)`, h.leftIDs[0], h.rightEmails[0])), 'T')
		wireRequireOK(t, cB.query(t, fmt.Sprintf(`INSERT INTO users (id, email, name, score) VALUES (%d, '%s', 'raceB', 2)`, h.rightIDs[0], h.rightEmails[0])), 'T')

		wireRequireOK(t, cA.query(t, `COMMIT`), 'I')
		commitB := cB.query(t, `COMMIT`)
		if state := wireErrorSQLState(t, commitB); state != "23505" {
			t.Fatalf("same-gateway concurrent UNIQUE race COMMIT SQLSTATE = %q, want 23505: %q", state, commitB['E'])
		}
	})

	// Subtest B: Cross-gateway concurrent race against the SAME live RF3 shards!
	t.Run("CrossGateway", func(t *testing.T) {
		_, _, _, _, _, server2 := h.openGateway(t)
		c1 := openSQLDiagnosticWireSession(t, h.server)
		c2 := openSQLDiagnosticWireSession(t, server2)

		wireRequireOK(t, c1.query(t, `BEGIN`), 'T')
		wireRequireOK(t, c2.query(t, `BEGIN`), 'T')

		wireRequireOK(t, c1.query(t, fmt.Sprintf(`INSERT INTO users (id, email, name, score) VALUES (%d, '%s', 'gw1', 10)`, h.leftIDs[1], h.leftEmails[1])), 'T')
		wireRequireOK(t, c2.query(t, fmt.Sprintf(`INSERT INTO users (id, email, name, score) VALUES (%d, '%s', 'gw2', 20)`, h.rightIDs[1], h.leftEmails[1])), 'T')

		wireRequireOK(t, c1.query(t, `COMMIT`), 'I')
		commit2 := c2.query(t, `COMMIT`)
		if state := wireErrorSQLState(t, commit2); state != "23505" {
			t.Fatalf("cross-gateway concurrent UNIQUE race COMMIT SQLSTATE = %q, want 23505: %q", state, commit2['E'])
		}

		// Verify only gw1's row committed on the shards.
		wireRequireOK(t, c1.query(t, `BEGIN`), 'T')
		rows := wireRows(t, c1.query(t, fmt.Sprintf(`SELECT id, name FROM users WHERE email = '%s'`, h.leftEmails[1])))
		wireRequireOK(t, c1.query(t, `ROLLBACK`), 'I')
		if len(rows) != 1 || rows[0][0] != strconv.Itoa(h.leftIDs[1]) {
			t.Fatalf("rows after cross-gateway race = %v, want single winner id=%d", rows, h.leftIDs[1])
		}
	})
}

func TestDistributedTxDMLParityLiveRF3CopyFromUnique(t *testing.T) {
	h := newLiveRF3ParityHarness(t)
	client := openSQLDiagnosticWireSession(t, h.server)

	// 1. Atomic multi-shard COPY FROM with UNIQUE email column succeeds.
	var batch strings.Builder
	fmt.Fprintf(&batch, "%d\t%s\talice\t10\n", h.leftIDs[0], h.rightEmails[0])
	fmt.Fprintf(&batch, "%d\t%s\tbob\t20\n", h.rightIDs[0], h.leftEmails[0])
	fmt.Fprintf(&batch, "%d\t\\N\tnull-copy\t30\n", h.leftIDs[1])
	wireRequireOK(t, copyIn(t, client, `COPY users (id, email, name, score) FROM STDIN`, batch.String()), 'I')

	// 2. COPY FROM omitting the nullable UNIQUE column email succeeds!
	wireRequireOK(t, copyIn(t, client, `COPY users (id, name, score) FROM STDIN`, fmt.Sprintf("%d\tomit-email\t40\n", h.rightIDs[1])), 'I')

	// 3. Duplicate email WITHIN the COPY stream fails with 23505 and rolls back atomically!
	var dupBatch strings.Builder
	fmt.Fprintf(&dupBatch, "%d\t%s\tfirst-ok\t1\n", h.leftIDs[2], h.leftEmails[2])
	fmt.Fprintf(&dupBatch, "%d\t%s\tsecond-dup\t2\n", h.rightIDs[2], h.leftEmails[2])
	dupRes := copyIn(t, client, `COPY users (id, email, name, score) FROM STDIN`, dupBatch.String())
	if state := wireErrorSQLState(t, dupRes); state != "23505" {
		t.Fatalf("COPY with in-stream duplicate UNIQUE SQLSTATE = %q, want 23505: %q", state, dupRes['E'])
	}
	// Verify leftIDs[2] was NOT leaked!
	wireRequireOK(t, client.query(t, `BEGIN`), 'T')
	leaked := wireRows(t, client.query(t, fmt.Sprintf(`SELECT id FROM users WHERE id = %d`, h.leftIDs[2])))
	wireRequireOK(t, client.query(t, `ROLLBACK`), 'I')
	if len(leaked) != 0 {
		t.Fatalf("failed atomic COPY leaked row id=%d: %v", h.leftIDs[2], leaked)
	}

	// 4. Duplicate email against ALREADY COMMITTED row fails with 23505.
	dupCommittedRes := copyIn(t, client, `COPY users (id, email, name, score) FROM STDIN`, fmt.Sprintf("%d\t%s\tdup-committed\t5\n", h.leftIDs[3], h.rightEmails[0]))
	if state := wireErrorSQLState(t, dupCommittedRes); state != "23505" {
		t.Fatalf("COPY colliding with committed UNIQUE SQLSTATE = %q, want 23505: %q", state, dupCommittedRes['E'])
	}

	// 5. Streaming chunked COPY (SET vibedb.copy_chunk_rows = 25) loads 80 rows with UNIQUE emails!
	wireRequireOK(t, client.query(t, `SET vibedb.copy_chunk_rows = 25`), 'I')
	const chunkRows = 80
	var streamData strings.Builder
	for i := 0; i < chunkRows; i++ {
		id := 1000 + i
		fmt.Fprintf(&streamData, "%d\tchunk-%04d@example.com\tuser-%d\t%d\n", id, i, i, i)
	}
	wireRequireOK(t, copyIn(t, client, `COPY users (id, email, name, score) FROM STDIN`, streamData.String()), 'I')

	// Verify via fresh gateway that all 4 + 80 rows persisted AND unique index enforces 23505.
	_, _, _, _, _, freshServer := h.openGateway(t)
	freshClient := openSQLDiagnosticWireSession(t, freshServer)
	wireRequireOK(t, freshClient.query(t, `BEGIN`), 'T')
	allRows := wireRows(t, freshClient.query(t, `SELECT id FROM users`))
	wireRequireOK(t, freshClient.query(t, `ROLLBACK`), 'I')
	if len(allRows) != 4+chunkRows {
		t.Fatalf("total rows after COPY = %d, want %d", len(allRows), 4+chunkRows)
	}
	wireRequireOK(t, freshClient.query(t, `BEGIN`), 'T')
	dupChunk := freshClient.query(t, `INSERT INTO users (id, email, name, score) VALUES (9999, 'chunk-0042@example.com', 'dup', 1)`)
	if state := wireErrorSQLState(t, dupChunk); state != "23505" {
		t.Fatalf("post-COPY duplicate UNIQUE SQLSTATE = %q, want 23505: %q", state, dupChunk['E'])
	}
	wireRequireOK(t, freshClient.query(t, `ROLLBACK`), 'I')
}

func TestDistributedTxDMLParityLiveRF3OnConflictDoUpdate(t *testing.T) {
	h := newLiveRF3ParityHarness(t)
	client := openSQLDiagnosticWireSession(t, h.server)

	wireRequireOK(t, client.query(t, `BEGIN`), 'T')

	// 1. Insert new row via ON CONFLICT (id) DO UPDATE ... RETURNING *.
	ins := client.query(t, fmt.Sprintf(
		`INSERT INTO users (id, email, name, score) VALUES (%d, '%s', 'alice', 10) ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name, score = users.score + EXCLUDED.score RETURNING id, email, name, score`,
		h.leftIDs[0], h.rightEmails[0],
	))
	wireRequireOK(t, ins, 'T')
	if rows := wireRows(t, ins); len(rows) != 1 || rows[0][3] != "10" {
		t.Fatalf("ON CONFLICT initial insert RETURNING = %v, want score 10", rows)
	}

	// 2. Hit conflict on uncommitted RYOW row with WHERE true -> updates email (releasing old!), score, and emits RETURNING!
	upd := client.query(t, fmt.Sprintf(
		`INSERT INTO users (id, email, name, score) VALUES (%d, '%s', 'alice-v2', 15) ON CONFLICT (id) DO UPDATE SET email = EXCLUDED.email, name = EXCLUDED.name, score = users.score + EXCLUDED.score WHERE users.score < 20 RETURNING id, email, name, score`,
		h.leftIDs[0], h.leftEmails[0],
	))
	wireRequireOK(t, upd, 'T')
	if rows := wireRows(t, upd); len(rows) != 1 || rows[0][1] != strconv.Quote(h.leftEmails[0]) || rows[0][2] != `"alice-v2"` || rows[0][3] != "25" {
		t.Fatalf("ON CONFLICT DO UPDATE WHERE true RETURNING = %v", rows)
	}

	// 3. Old email (rightEmails[0]) was released and can now be inserted on another row!
	wireRequireOK(t, client.query(t, fmt.Sprintf(
		`INSERT INTO users (id, email, name, score) VALUES (%d, '%s', 'bob', 50)`,
		h.rightIDs[0], h.rightEmails[0],
	)), 'T')

	// 4. Hit conflict with WHERE false -> skips update and returns 0 rows.
	skipped := client.query(t, fmt.Sprintf(
		`INSERT INTO users (id, email, name, score) VALUES (%d, '%s', 'ignored', 100) ON CONFLICT (id) DO UPDATE SET score = 999 WHERE users.score < 20 RETURNING id, score`,
		h.leftIDs[0], h.leftEmails[0],
	))
	wireRequireOK(t, skipped, 'T')
	if rows := wireRows(t, skipped); len(rows) != 0 {
		t.Fatalf("ON CONFLICT DO UPDATE WHERE false returned %v, want 0 rows", rows)
	}

	// 5. Conflict targeting UNIQUE global index column `email`!
	byEmail := client.query(t, fmt.Sprintf(
		`INSERT INTO users (id, email, name, score) VALUES (%d, '%s', 'bob-via-email', 7) ON CONFLICT (email) DO UPDATE SET name = EXCLUDED.name, score = users.score + EXCLUDED.score RETURNING id, email, name, score`,
		h.leftIDs[3], h.rightEmails[0],
	))
	wireRequireOK(t, byEmail, 'T')
	if rows := wireRows(t, byEmail); len(rows) != 1 || rows[0][0] != strconv.Itoa(h.rightIDs[0]) || rows[0][2] != `"bob-via-email"` || rows[0][3] != "57" {
		t.Fatalf("ON CONFLICT (email) DO UPDATE RETURNING = %v, want id=%d name=bob-via-email score=57", rows, h.rightIDs[0])
	}

	// 6. ON CONFLICT (email) DO NOTHING skips duplicate email cleanly.
	doNothing := client.query(t, fmt.Sprintf(
		`INSERT INTO users (id, email, name, score) VALUES (%d, '%s', 'nope', 1) ON CONFLICT (email) DO NOTHING RETURNING id`,
		h.leftIDs[4], h.rightEmails[0],
	))
	wireRequireOK(t, doNothing, 'T')
	if rows := wireRows(t, doNothing); len(rows) != 0 {
		t.Fatalf("ON CONFLICT (email) DO NOTHING returned %v, want 0 rows", rows)
	}

	// 7. Affecting the same row twice in one INSERT ... ON CONFLICT DO UPDATE -> SQLSTATE 21000!
	wireRequireOK(t, client.query(t, `SAVEPOINT card`), 'T')
	cardErr := client.query(t, fmt.Sprintf(
		`INSERT INTO users (id, email, name, score) VALUES (%d, '%s', 'a', 1), (%d, '%s', 'b', 2) ON CONFLICT (id) DO UPDATE SET score = EXCLUDED.score`,
		h.leftIDs[0], h.leftEmails[0], h.leftIDs[0], h.leftEmails[0],
	))
	if state := wireErrorSQLState(t, cardErr); state != "21000" {
		t.Fatalf("duplicate upsert row SQLSTATE = %q, want 21000: %q", state, cardErr['E'])
	}
	wireRequireOK(t, client.query(t, `ROLLBACK TO SAVEPOINT card`), 'T')

	// 8. ON CONFLICT (id) DO UPDATE setting email to another row's email -> SQLSTATE 23505!
	wireRequireOK(t, client.query(t, `SAVEPOINT uq_conflict`), 'T')
	uqErr := client.query(t, fmt.Sprintf(
		`INSERT INTO users (id, email, name, score) VALUES (%d, '%s', 'collide', 1) ON CONFLICT (id) DO UPDATE SET email = EXCLUDED.email`,
		h.leftIDs[0], h.rightEmails[0],
	))
	if state := wireErrorSQLState(t, uqErr); state != "23505" {
		t.Fatalf("ON CONFLICT DO UPDATE unique collision SQLSTATE = %q, want 23505: %q", state, uqErr['E'])
	}
	wireRequireOK(t, client.query(t, `ROLLBACK TO SAVEPOINT uq_conflict`), 'T')

	wireRequireOK(t, client.query(t, `COMMIT`), 'I')

	// Verify final committed state + verify a rolled-back ON CONFLICT DO UPDATE leaves no trace.
	wireRequireOK(t, client.query(t, `BEGIN`), 'T')
	wireRequireOK(t, client.query(t, fmt.Sprintf(
		`INSERT INTO users (id, email, name, score) VALUES (%d, '%s', 'rolled-back', 999) ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name, score = EXCLUDED.score`,
		h.leftIDs[0], h.leftEmails[5],
	)), 'T')
	wireRequireOK(t, client.query(t, `ROLLBACK`), 'I')

	wireRequireOK(t, client.query(t, `BEGIN`), 'T')
	finalRows := wireRows(t, client.query(t, `SELECT id, email, name, score FROM users ORDER BY id`))
	wireRequireOK(t, client.query(t, `ROLLBACK`), 'I')
	if len(finalRows) != 2 {
		t.Fatalf("final rows = %v, want 2", finalRows)
	}
	for _, r := range finalRows {
		if r[2] == `"rolled-back"` {
			t.Fatalf("rolled-back ON CONFLICT DO UPDATE leaked: %v", finalRows)
		}
	}
}

func TestDistributedTxDMLParityLiveRF3InsertSelectUpdateFromDeleteUsingSubqueryOrderLimit(t *testing.T) {
	h := newLiveRF3ParityHarness(t)
	client := openSQLDiagnosticWireSession(t, h.server)

	// Seed one committed row in staging before BEGIN so we test BOTH committed + uncommitted RYOW!
	wireRequireOK(t, client.query(t, `BEGIN`), 'T')
	wireRequireOK(t, client.query(t, fmt.Sprintf(`INSERT INTO staging (id, email, name, score) VALUES (%d, '%s', 'committed-src', 15)`, h.leftIDs[0], h.leftEmails[0])), 'T')
	wireRequireOK(t, client.query(t, `COMMIT`), 'I')

	// Main multi-statement interactive transaction exercising ALL DML parity features with RYOW!
	wireRequireOK(t, client.query(t, `BEGIN`), 'T')

	// Stage uncommitted rows in staging (including a low-score row filtered out by INSERT...SELECT).
	wireRequireOK(t, client.query(t, fmt.Sprintf(
		`INSERT INTO staging (id, email, name, score) VALUES (%d, '%s', 'uncommitted-1', 25), (%d, '%s', 'uncommitted-2', 35), (%d, '%s', 'uncommitted-3', 45), (%d, '%s', 'low-score', 5)`,
		h.rightIDs[0], h.rightEmails[0],
		h.leftIDs[1], h.rightEmails[1],
		h.rightIDs[1], h.leftEmails[1],
		h.leftIDs[2], h.leftEmails[2],
	)), 'T')

	// 1. INSERT INTO users ... SELECT ... FROM staging WHERE score >= 10 RETURNING id, email
	//    Must see BOTH committed-src AND uncommitted-1/2/3 from the same tx!
	insSel := client.query(t, `INSERT INTO users (id, email, name, score) SELECT id, email, name, score FROM staging WHERE score >= 10 RETURNING id, email`)
	wireRequireOK(t, insSel, 'T')
	if rows := wireRows(t, insSel); len(rows) != 4 {
		t.Fatalf("INSERT ... SELECT RETURNING got %d rows, want 4: %v", len(rows), rows)
	}

	// Verify INSERT ... SELECT ... ON CONFLICT (id) DO NOTHING skips the 4 existing rows and inserts only low-score!
	insSelNothing := client.query(t, `INSERT INTO users (id, email, name, score) SELECT id, email, name, score FROM staging ON CONFLICT (id) DO NOTHING RETURNING id`)
	wireRequireOK(t, insSelNothing, 'T')
	if rows := wireRows(t, insSelNothing); len(rows) != 1 || rows[0][0] != strconv.Itoa(h.leftIDs[2]) {
		t.Fatalf("INSERT ... SELECT ON CONFLICT DO NOTHING RETURNING = %v, want [[%d]]", rows, h.leftIDs[2])
	}

	// 2. UPDATE users ... FROM staging WHERE users.id = staging.id (updating email + score + name)!
	// First mutate staging inside the SAME tx so UPDATE...FROM must read uncommitted staging rows!
	wireRequireOK(t, client.query(t, fmt.Sprintf(`UPDATE staging SET email = '%s', name = 'vip', score = 100 WHERE id = %d`, h.rightEmails[2], h.leftIDs[0])), 'T')
	wireRequireOK(t, client.query(t, fmt.Sprintf(`UPDATE staging SET name = 'ban', score = -10 WHERE id = %d`, h.leftIDs[2])), 'T')

	updFrom := client.query(t, `UPDATE users SET email = staging.email, name = staging.name, score = users.score + staging.score FROM staging WHERE users.id = staging.id AND staging.score > 50 RETURNING id, email, name, score`)
	wireRequireOK(t, updFrom, 'T')
	if rows := wireRows(t, updFrom); len(rows) != 1 || rows[0][0] != strconv.Itoa(h.leftIDs[0]) || rows[0][1] != strconv.Quote(h.rightEmails[2]) || rows[0][3] != "115" {
		t.Fatalf("UPDATE ... FROM RETURNING = %v, want id=%d email=%q score=115", rows, h.leftIDs[0], h.rightEmails[2])
	}

	// 3. Subqueries in UPDATE WHERE: IN (SELECT ...) and scalar (SELECT MAX(...))!
	updIn := client.query(t, `UPDATE users SET score = score + 5 WHERE id IN (SELECT id FROM staging WHERE name = 'vip') RETURNING id, score`)
	wireRequireOK(t, updIn, 'T')
	if rows := wireRows(t, updIn); len(rows) != 1 || rows[0][0] != strconv.Itoa(h.leftIDs[0]) || rows[0][1] != "120" {
		t.Fatalf("UPDATE WHERE IN (SELECT ...) RETURNING = %v, want id=%d score=120", rows, h.leftIDs[0])
	}

	updScalar := client.query(t, `UPDATE users SET name = 'leader' WHERE score = (SELECT MAX(score) FROM users) RETURNING id, name`)
	wireRequireOK(t, updScalar, 'T')
	if rows := wireRows(t, updScalar); len(rows) != 1 || rows[0][0] != strconv.Itoa(h.leftIDs[0]) || rows[0][1] != `"leader"` {
		t.Fatalf("UPDATE WHERE scalar subquery RETURNING = %v, want id=%d name=leader", rows, h.leftIDs[0])
	}

	// 4. DELETE ... USING (and verify released unique email can be reused)!
	delUsing := client.query(t, `DELETE FROM users USING staging WHERE users.id = staging.id AND staging.score < 0 RETURNING id, email`)
	wireRequireOK(t, delUsing, 'T')
	if rows := wireRows(t, delUsing); len(rows) != 1 || rows[0][0] != strconv.Itoa(h.leftIDs[2]) {
		t.Fatalf("DELETE ... USING RETURNING = %v, want id=%d", rows, h.leftIDs[2])
	}
	// Email leftEmails[2] was released by DELETE...USING; reuse it immediately!
	wireRequireOK(t, client.query(t, fmt.Sprintf(`INSERT INTO users (id, email, name, score) VALUES (%d, '%s', 'reused-after-using', 1)`, h.rightIDs[2], h.leftEmails[2])), 'T')

	// 5. DELETE with WHERE EXISTS (SELECT ...)
	wireRequireOK(t, client.query(t, fmt.Sprintf(`INSERT INTO staging (id, email, name, score) VALUES (%d, '%s', 'drop-me', 0)`, h.rightIDs[2], h.leftEmails[2])), 'T')
	delExists := client.query(t, `DELETE FROM users WHERE EXISTS (SELECT 1 FROM staging s WHERE s.id = users.id AND s.name = 'drop-me') RETURNING id`)
	wireRequireOK(t, delExists, 'T')
	if rows := wireRows(t, delExists); len(rows) != 1 || rows[0][0] != strconv.Itoa(h.rightIDs[2]) {
		t.Fatalf("DELETE WHERE EXISTS RETURNING = %v, want id=%d", rows, h.rightIDs[2])
	}

	// 6. UPDATE ... ORDER BY ... LIMIT ... and DELETE ... ORDER BY ... LIMIT ...!
	// Remaining 4 rows in users have scores: rightIDs[0]=25, leftIDs[1]=35, rightIDs[1]=45, leftIDs[0]=120.
	updLim := client.query(t, `UPDATE users SET score = score + 1000 ORDER BY score ASC LIMIT 2 RETURNING id, score`)
	wireRequireOK(t, updLim, 'T')
	updLimRows := wireRows(t, updLim)
	if len(updLimRows) != 2 {
		t.Fatalf("UPDATE ORDER BY LIMIT 2 RETURNING = %v, want 2 rows", updLimRows)
	}
	// Scores are now: rightIDs[0]=1025, leftIDs[1]=1035, rightIDs[1]=45, leftIDs[0]=120.
	// DELETE highest score (leftIDs[1]=1035) via ORDER BY score DESC LIMIT 1!
	delLim := client.query(t, `DELETE FROM users ORDER BY score DESC LIMIT 1 RETURNING id, score`)
	wireRequireOK(t, delLim, 'T')
	if rows := wireRows(t, delLim); len(rows) != 1 || rows[0][0] != strconv.Itoa(h.leftIDs[1]) || rows[0][1] != "1035" {
		t.Fatalf("DELETE ORDER BY DESC LIMIT 1 RETURNING = %v, want id=%d score=1035", rows, h.leftIDs[1])
	}

	wireRequireOK(t, client.query(t, `COMMIT`), 'I')

	// Verify durable committed results from a fresh gateway!
	_, _, _, _, _, freshServer := h.openGateway(t)
	freshClient := openSQLDiagnosticWireSession(t, freshServer)
	wireRequireOK(t, freshClient.query(t, `BEGIN`), 'T')
	committed := wireRows(t, freshClient.query(t, `SELECT id, email, name, score FROM users ORDER BY score ASC`))
	wireRequireOK(t, freshClient.query(t, `ROLLBACK`), 'I')
	if len(committed) != 3 {
		t.Fatalf("committed rows = %v, want 3", committed)
	}
	// Expect scores 45 (rightIDs[1]), 120 (leftIDs[0], leader), 1025 (rightIDs[0]).
	if committed[0][0] != strconv.Itoa(h.rightIDs[1]) || committed[0][3] != "45" ||
		committed[1][0] != strconv.Itoa(h.leftIDs[0]) || committed[1][2] != `"leader"` || committed[1][3] != "120" ||
		committed[2][0] != strconv.Itoa(h.rightIDs[0]) || committed[2][3] != "1025" {
		t.Fatalf("unexpected committed final state: %v", committed)
	}

	// 7. Parameterized extended-query UPDATE ... WHERE IN (SELECT ...) ORDER BY ... LIMIT $3,
	//    parameterized DELETE ... ORDER BY ... LIMIT $1, duplicate join match in UPDATE ... FROM,
	//    and full ROLLBACK isolation!
	wireRequireOK(t, client.query(t, `BEGIN`), 'T')
	// Add two staging rows with the SAME name='dup-join' to force a duplicate join match on users.name='leader'.
	wireRequireOK(t, client.query(t, fmt.Sprintf(
		`INSERT INTO staging (id, email, name, score) VALUES (501, 'dup1@example.com', 'leader', 777), (502, 'dup2@example.com', 'leader', 888)`,
	)), 'T')
	dupJoin := client.query(t, `UPDATE users SET score = staging.score FROM staging WHERE users.name = staging.name AND staging.name = 'leader' RETURNING id, score`)
	wireRequireOK(t, dupJoin, 'T')
	if rows := wireRows(t, dupJoin); len(rows) != 1 || rows[0][0] != strconv.Itoa(h.leftIDs[0]) {
		t.Fatalf("UPDATE ... FROM duplicate join match RETURNING = %v, want exactly 1 deduplicated row id=%d", rows, h.leftIDs[0])
	}

	// Parameterized extended query with $1 in SET, $2 in subquery WHERE, $3 in LIMIT!
	paramUpd := client.extendedQuery(t,
		`UPDATE users SET score = $1 WHERE id IN (SELECT id FROM staging WHERE score >= $2) ORDER BY score ASC LIMIT $3 RETURNING id, score`,
		"4242", "10", "1",
	)
	wireRequireOK(t, paramUpd, 'T')
	if rows := wireRows(t, paramUpd); len(rows) != 1 || rows[0][1] != "4242" {
		t.Fatalf("parameterized UPDATE subquery ORDER BY LIMIT RETURNING = %v, want 1 row with score 4242", rows)
	}

	// Parameterized DELETE ... ORDER BY ... LIMIT $1!
	paramDel := client.extendedQuery(t,
		`DELETE FROM users ORDER BY score DESC LIMIT $1 RETURNING id, score`,
		"1",
	)
	wireRequireOK(t, paramDel, 'T')
	if rows := wireRows(t, paramDel); len(rows) != 1 || rows[0][1] != "4242" {
		t.Fatalf("parameterized DELETE ORDER BY LIMIT RETURNING = %v, want 1 row with score 4242", rows)
	}
	// Roll back all of step 7 and verify zero changes leaked and zero intents remain!
	wireRequireOK(t, client.query(t, `ROLLBACK`), 'I')

	wireRequireOK(t, client.query(t, `BEGIN`), 'T')
	afterRollback := wireRows(t, client.query(t, `SELECT id, score FROM users ORDER BY score ASC`))
	wireRequireOK(t, client.query(t, `ROLLBACK`), 'I')
	if len(afterRollback) != 3 || afterRollback[0][1] != "45" || afterRollback[1][1] != "120" || afterRollback[2][1] != "1025" {
		t.Fatalf("after ROLLBACK of complex DML, rows = %v, want scores [45, 120, 1025]", afterRollback)
	}

	// 8. Standalone autocommit ON CONFLICT (email) DO UPDATE ... RETURNING and
	//    COPY with omitted nullable UNIQUE column route through DistributedTxn
	//    even when PostgreSQLBackend.Write is configured alongside DistributedTxn,
	//    while plain INSERT omitting a nullable UNIQUE column (SQL-standard NULL
	//    uniqueness) plans cleanly on the fast direct autocommit Write path.
	autocommitWriteCalls := 0
	mixedSrv, err := pgwire.NewServerWithBackend(
		&PostgreSQLBackend{
			Executor: h.executor,
			Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
				return h.userAuth, nil
			},
			Write: func(ctx context.Context, _ serviceauthz.Authority, q Query) (*Result, error) {
				if strings.Contains(q.SQL, "'omit-standalone'") {
					autocommitWriteCalls++
					dtx, err := h.executor.BeginDistributedTx(ctx, h.coord, sqldriver.TxOptions{})
					if err != nil {
						return nil, err
					}
					res, _, err := dtx.ExecSQLWithReturning(ctx, q.SQL, nil)
					if err != nil {
						_ = dtx.Rollback(ctx)
						return nil, err
					}
					if _, err := dtx.Commit(ctx); err != nil {
						return nil, err
					}
					return &Result{Kind: shardservice.ResponseCompletion, RowsAffected: res.RowsAffected}, nil
				}
				autocommitWriteCalls++
				return nil, fmt.Errorf("unexpected direct autocommit Write call for %s", q.SQL)
			},
			DistributedTxn: h.coord,
		},
		pgwire.Options{Auth: pgwire.Trust(), Database: "app"},
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mixedSrv.Close() })
	mixedClient := openSQLDiagnosticWireSession(t, mixedSrv)

	standaloneUpsert := mixedClient.query(t, fmt.Sprintf(
		`INSERT INTO users (id, email, name, score) VALUES (%d, '%s', 'via-standalone', 5) ON CONFLICT (email) DO UPDATE SET name = EXCLUDED.name, score = users.score + EXCLUDED.score RETURNING id, email, name, score`,
		h.rightIDs[7], h.rightEmails[2],
	))
	wireRequireOK(t, standaloneUpsert, 'I')
	if rows := wireRows(t, standaloneUpsert); len(rows) != 1 || rows[0][0] != strconv.Itoa(h.leftIDs[0]) || rows[0][2] != `"via-standalone"` || rows[0][3] != "125" {
		t.Fatalf("standalone ON CONFLICT (email) DO UPDATE RETURNING = %v, want id=%d score=125", rows, h.leftIDs[0])
	}

	wireRequireOK(t, copyIn(t, mixedClient, `COPY users (id, name, score) FROM STDIN`, fmt.Sprintf("%d\tcopy-omit-mixed\t9\n", h.rightIDs[8])), 'I')
	if autocommitWriteCalls != 0 {
		t.Fatalf("ON CONFLICT / COPY unexpectedly invoked direct autocommit Write %d times", autocommitWriteCalls)
	}

	standaloneOmit := mixedClient.query(t, fmt.Sprintf(`INSERT INTO users (id, name, score) VALUES (%d, 'omit-standalone', 7)`, h.leftIDs[7]))
	wireRequireOK(t, standaloneOmit, 'I')
	if autocommitWriteCalls != 1 {
		t.Fatalf("omitted nullable UNIQUE INSERT autocommit Write calls = %d, want 1", autocommitWriteCalls)
	}
	omitCheck := wireRows(t, client.query(t, fmt.Sprintf(`SELECT id, email, name, score FROM users WHERE id = %d`, h.leftIDs[7])))
	if len(omitCheck) != 1 || omitCheck[0][0] != strconv.Itoa(h.leftIDs[7]) || omitCheck[0][1] != "<NULL>" || omitCheck[0][2] != `"omit-standalone"` || omitCheck[0][3] != "7" {
		t.Fatalf("omitted nullable UNIQUE INSERT row = %v, want [[%d <NULL> \"omit-standalone\" 7]]", omitCheck, h.leftIDs[7])
	}

	// 9. Autocommit DELETE ... USING runs in its own transaction, and a row
	//    that two source rows match is deleted and counted once.
	wireRequireOK(t, client.query(t, `INSERT INTO staging (id, email, name, score) VALUES (601, 'del1@example.com', 'omit-standalone', 1), (602, 'del2@example.com', 'omit-standalone', 2)`), 'I')
	joinedDelete := mixedClient.query(t, `DELETE FROM users u USING staging s WHERE u.name = s.name AND s.id > 600`)
	wireRequireOK(t, joinedDelete, 'I')
	if tag := strings.TrimRight(string(joinedDelete['C'][0]), "\x00"); tag != "DELETE 1" {
		t.Fatalf("autocommit DELETE ... USING = %q, want DELETE 1", tag)
	}
	if rows := wireRows(t, client.query(t, fmt.Sprintf(`SELECT id FROM users WHERE id = %d`, h.leftIDs[7]))); len(rows) != 0 {
		t.Fatalf("row left after DELETE ... USING: %v", rows)
	}
}

func TestDistributedTxDMLParityLiveRF3UniqueAtomicSSI(t *testing.T) {
	h := newLiveRF3ParityHarness(t)

	// 1. 1PC same-shard concurrent UNIQUE race under IsolationSerializable
	//    (both same-gateway and cross-gateway) must return SQLSTATE 23505, not 40001.
	t.Run("1PCSameShardSameGatewayReturns23505", func(t *testing.T) {
		cA := openSQLDiagnosticWireSession(t, h.server)
		cB := openSQLDiagnosticWireSession(t, h.server)

		wireRequireOK(t, cA.query(t, `BEGIN`), 'T')
		wireRequireOK(t, cB.query(t, `BEGIN`), 'T')
		// Both PKs and the shared email hash to shard "left" -> 1PC CommitSingleGroup.
		wireRequireOK(t, cA.query(t, fmt.Sprintf(`INSERT INTO users (id, email, name, score) VALUES (%d, '%s', 'ssi1pcA', 1)`, h.leftIDs[0], h.leftEmails[0])), 'T')
		wireRequireOK(t, cB.query(t, fmt.Sprintf(`INSERT INTO users (id, email, name, score) VALUES (%d, '%s', 'ssi1pcB', 2)`, h.leftIDs[1], h.leftEmails[0])), 'T')

		wireRequireOK(t, cA.query(t, `COMMIT`), 'I')
		commitB := cB.query(t, `COMMIT`)
		if state := wireErrorSQLState(t, commitB); state != "23505" {
			t.Fatalf("1PC same-gateway UNIQUE race under SSI SQLSTATE = %q, want 23505: %q", state, commitB['E'])
		}
	})

	t.Run("1PCSameShardCrossGatewayReturns23505", func(t *testing.T) {
		_, _, _, _, _, server2 := h.openGateway(t)
		c1 := openSQLDiagnosticWireSession(t, h.server)
		c2 := openSQLDiagnosticWireSession(t, server2)

		wireRequireOK(t, c1.query(t, `BEGIN`), 'T')
		wireRequireOK(t, c2.query(t, `BEGIN`), 'T')
		wireRequireOK(t, c1.query(t, fmt.Sprintf(`INSERT INTO users (id, email, name, score) VALUES (%d, '%s', 'ssi1pcGW1', 1)`, h.leftIDs[2], h.leftEmails[1])), 'T')
		wireRequireOK(t, c2.query(t, fmt.Sprintf(`INSERT INTO users (id, email, name, score) VALUES (%d, '%s', 'ssi1pcGW2', 2)`, h.leftIDs[3], h.leftEmails[1])), 'T')

		wireRequireOK(t, c1.query(t, `COMMIT`), 'I')
		commit2 := c2.query(t, `COMMIT`)
		if state := wireErrorSQLState(t, commit2); state != "23505" {
			t.Fatalf("1PC cross-gateway UNIQUE race under SSI SQLSTATE = %q, want 23505: %q", state, commit2['E'])
		}
	})

	// 2. Atomic shard-side SSI read-set validation on a read-only UNIQUE global
	//    index key across two gateways:
	//    - Seed (leftIDs[4], rightEmails[2]) so email lives on shard "right".
	//    - Tx1 on gw1 observes rightEmails[2] exists via ON CONFLICT (email) DO NOTHING
	//      (read-only on shard "right"), then inserts an audit row in staging.
	//    - Tx2 on gw2 concurrently deletes leftIDs[4] (removing rightEmails[2]).
	//    - Tx1's COMMIT must fail with SQLSTATE 40001 via atomic shard-side
	//      ValidateReads (MutationCheckDigestEqual on RelationGlobalIndex) and
	//      abort its staging insert!
	t.Run("CrossGatewayReadOnlyGlobalIndexSSIWriteSkewReturns40001", func(t *testing.T) {
		_, _, _, _, _, server2 := h.openGateway(t)
		c1 := openSQLDiagnosticWireSession(t, h.server)
		c2 := openSQLDiagnosticWireSession(t, server2)

		wireRequireOK(t, c1.query(t, `BEGIN`), 'T')
		wireRequireOK(t, c1.query(t, fmt.Sprintf(`INSERT INTO users (id, email, name, score) VALUES (%d, '%s', 'seed-ssi', 10)`, h.leftIDs[4], h.rightEmails[2])), 'T')
		wireRequireOK(t, c1.query(t, `COMMIT`), 'I')

		// Tx1 on gw1: read-only check on rightEmails[2] (ON CONFLICT (email) DO NOTHING skips),
		// then writes to staging (different shard group).
		wireRequireOK(t, c1.query(t, `BEGIN`), 'T')
		wireRequireOK(t, c1.query(t, fmt.Sprintf(`INSERT INTO users (id, email, name, score) VALUES (%d, '%s', 'skipped', 1) ON CONFLICT (email) DO NOTHING`, h.leftIDs[5], h.rightEmails[2])), 'T')
		wireRequireOK(t, c1.query(t, `INSERT INTO staging (id, email, name, score) VALUES (7001, 'audit@example.com', 'saw-email', 1)`), 'T')

		// Tx2 on gw2 concurrently deletes the user holding rightEmails[2] and commits!
		wireRequireOK(t, c2.query(t, `BEGIN`), 'T')
		wireRequireOK(t, c2.query(t, fmt.Sprintf(`DELETE FROM users WHERE id = %d`, h.leftIDs[4])), 'T')
		wireRequireOK(t, c2.query(t, `COMMIT`), 'I')

		// Tx1's COMMIT must fail with 40001 (serialization failure) because its
		// read-only global index observation on rightEmails[2] was invalidated!
		commit1 := c1.query(t, `COMMIT`)
		if state := wireErrorSQLState(t, commit1); state != "40001" {
			t.Fatalf("read-only global index SSI conflict COMMIT SQLSTATE = %q, want 40001: %q", state, commit1['E'])
		}

		// Verify Tx1's staging insert was atomically aborted!
		wireRequireOK(t, c2.query(t, `BEGIN`), 'T')
		leaked := wireRows(t, c2.query(t, `SELECT id FROM staging WHERE id = 7001`))
		wireRequireOK(t, c2.query(t, `ROLLBACK`), 'I')
		if len(leaked) != 0 {
			t.Fatalf("aborted SSI transaction leaked staging row: %v", leaked)
		}
	})
}
