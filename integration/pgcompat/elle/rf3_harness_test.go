package elle_test

import (
	"context"
	"encoding/asn1"
	"fmt"
	"net"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/rf3testfixture"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/internal/servicetls"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/pkg/hlc"
	"github.com/thesyncim/vibedb/shardservice"
	"github.com/thesyncim/vibedb/store/durable"
)

var (
	elleIdentityOID  = asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 32473, 1, 1}
	elleInternalNode = rafttransport.NodeID{0x70}
)

type rf3ShardGroup struct {
	shard      distribution.ShardID
	allocGen   uint64
	keyRange   distribution.KeyRange
	group      raftmember.GroupKey
	nodes      [3]rafttransport.NodeID
	owners     [3]*raftservice.Owner
	peers      [3]*raftservice.AuthenticatedPeerRuntime
	servers    [3]*shardservice.ReplicatedServer
	rpcAddrs   [3]string
	descriptor gateway.ReplicatedShardDescriptor
	profile    gateway.ReplicatedTableProfile
	stopMember [3]func()
}

type rf3ClusterHarness struct {
	left         *rf3ShardGroup
	right        *rf3ShardGroup
	holder       *gateway.CatalogHolder
	replicated   *gateway.ReplicatedExecutor
	executor     *gateway.Executor
	userAuth     serviceauthz.Authority
	internalAuth serviceauthz.Authority

	leftKeys  []int
	rightKeys []int
}

func newRF3ClusterHarness(t *testing.T) *rf3ClusterHarness {
	t.Helper()
	domain := rafttransport.TrustDomain{
		ClusterID:          [16]byte{10, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
		ClusterIncarnation: [16]byte{20, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36},
	}
	gatewayNode := rafttransport.NodeID{0x50}
	userNode := rafttransport.NodeID{0x60}

	leftNodes := [3]rafttransport.NodeID{{0x10}, {0x11}, {0x12}}
	rightNodes := [3]rafttransport.NodeID{{0x20}, {0x21}, {0x22}}
	allNodes := []rafttransport.NodeID{
		leftNodes[0], leftNodes[1], leftNodes[2],
		rightNodes[0], rightNodes[1], rightNodes[2],
		gatewayNode,
	}

	credDir := t.TempDir()
	creds, roots, err := rf3testfixture.WriteCredentials(credDir, elleIdentityOID, domain, allNodes)
	if err != nil {
		t.Fatalf("WriteCredentials: %v", err)
	}
	loadProfile := func(idx int) *rafttransport.PeerTLS {
		p, err := servicetls.LoadProfile(creds[idx].Certificate, creds[idx].Key, roots, elleIdentityOID.String(), time.Now)
		if err != nil {
			t.Fatalf("LoadProfile(%d): %v", idx, err)
		}
		return p
	}
	var leftTLS, rightTLS [3]*rafttransport.PeerTLS
	for i := 0; i < 3; i++ {
		leftTLS[i] = loadProfile(i)
		rightTLS[i] = loadProfile(3 + i)
	}
	gatewayProfile := loadProfile(6)

	boundary := distribution.KeyspacePoint{0x80}
	leftRange := distribution.KeyRange{End: distribution.KeyspaceEnd{Point: boundary}}
	rightRange := distribution.KeyRange{Start: boundary, End: distribution.KeyspaceEnd{Max: true}}

	left := bootRF3ShardGroup(t, domain, gatewayNode, userNode, "left", 1, leftRange, leftNodes, leftTLS, 0x01)
	right := bootRF3ShardGroup(t, domain, gatewayNode, userNode, "right", 2, rightRange, rightNodes, rightTLS, 0x02)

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
		t.Fatalf("NewManifest: %v", err)
	}
	cfg := distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{{
			Name: "data", Arity: 1, MapperVersion: distribution.NativeMapperVersion,
		}},
		Placements: []distribution.TablePlacement{{
			Table: "elle_kv", Distribution: "data", Columns: []string{"/id"},
		}},
		Manifests: []*distribution.Manifest{manifest},
	}
	endpoints := map[distribution.EndpointID]string{
		"left-a":          "127.0.0.1:27001",
		"left-b":          "127.0.0.1:27002",
		"left-c":          "127.0.0.1:27003",
		"left-native-a":   left.rpcAddrs[0],
		"left-native-b":   left.rpcAddrs[1],
		"left-native-c":   left.rpcAddrs[2],
		"left-control-a":  "127.0.0.1:27201",
		"left-control-b":  "127.0.0.1:27202",
		"left-control-c":  "127.0.0.1:27203",
		"right-a":         "127.0.0.1:28001",
		"right-b":         "127.0.0.1:28002",
		"right-c":         "127.0.0.1:28003",
		"right-native-a":  right.rpcAddrs[0],
		"right-native-b":  right.rpcAddrs[1],
		"right-native-c":  right.rpcAddrs[2],
		"right-control-a": "127.0.0.1:28201",
		"right-control-b": "127.0.0.1:28202",
		"right-control-c": "127.0.0.1:28203",
	}
	snapshot, err := gateway.NewSnapshotWithReplicatedTableMetadata(
		cfg, endpoints, 5, nil, nil,
		[]gateway.ReplicatedShardDescriptor{left.descriptor, right.descriptor},
		[]gateway.ReplicatedTableProfile{left.profile},
		[]gateway.ReplicatedTableDeclaration{{
			Table:       "elle_kv",
			CreateTable: `CREATE TABLE elle_kv (id INTEGER PRIMARY KEY, vals TEXT NOT NULL)`,
		}},
	)
	if err != nil {
		t.Fatalf("NewSnapshotWithReplicatedTableMetadata: %v", err)
	}
	holder := gateway.NewCatalogHolder(snapshot)

	dialer := &net.Dialer{}
	muxClient, err := gateway.NewAuthenticatedReplicatedClient(gateway.AuthenticatedReplicatedClientOptions{
		TLS:                      gatewayProfile,
		Dial:                     func(ctx context.Context, addr string) (net.Conn, error) { return dialer.DialContext(ctx, "tcp", addr) },
		HandshakeDeadline:        func() time.Time { return time.Now().Add(5 * time.Second) },
		MaxConnections:           16,
		MaxPerEndpoint:           4,
		MaxIdlePerEndpoint:       4,
		MaxHandshakes:            8,
		MaxWaiters:               64,
		MaxIdleAge:               time.Minute,
		MaxLifetime:              time.Hour,
		MaxInFlightPerConnection: 128,
	})
	if err != nil {
		t.Fatalf("NewAuthenticatedReplicatedClient: %v", err)
	}
	t.Cleanup(func() { _ = muxClient.Close() })

	replicatedExec, err := gateway.NewReplicatedExecutor(muxClient, 5, 5*time.Second)
	if err != nil {
		t.Fatalf("NewReplicatedExecutor: %v", err)
	}
	exec := gateway.NewExecutor(&gateway.ReplicatedSQLTransport{Executor: replicatedExec}, holder, gateway.Options{})

	h := &rf3ClusterHarness{
		left:         left,
		right:        right,
		holder:       holder,
		replicated:   replicatedExec,
		executor:     exec,
		userAuth:     serviceauthz.Authority{Node: userNode, Generation: 1},
		internalAuth: serviceauthz.Authority{Node: elleInternalNode, Generation: 1},
	}

	// Discover integer keys that deterministically route to "left" and "right" shards.
	mapper := distribution.NewNativeMapper(1)
	for i := 1; i <= 500 && (len(h.leftKeys) < 4 || len(h.rightKeys) < 4); i++ {
		var tuple [1]distribution.Scalar
		num, err := distribution.NewNumber(strconv.Itoa(i))
		if err != nil {
			t.Fatalf("NewNumber(%d): %v", i, err)
		}
		tuple[0] = num
		pt, err := mapper.PointFor(tuple[:])
		if err != nil {
			t.Fatalf("PointFor(%d): %v", i, err)
		}
		target, ok := manifest.ResolvePointTarget(pt)
		if !ok {
			t.Fatalf("key %d did not resolve", i)
		}
		if target.Shard == "left" && len(h.leftKeys) < 4 {
			h.leftKeys = append(h.leftKeys, i)
		} else if target.Shard == "right" && len(h.rightKeys) < 4 {
			h.rightKeys = append(h.rightKeys, i)
		}
	}
	if len(h.leftKeys) < 2 || len(h.rightKeys) < 2 {
		t.Fatalf("failed to discover distinct shard keys: left=%v right=%v", h.leftKeys, h.rightKeys)
	}
	return h
}

func (h *rf3ClusterHarness) openGatewayDSN(t *testing.T) string {
	t.Helper()
	store, err := gateway.NewReplicatedShardParticipantStore(gateway.ReplicatedShardParticipantStoreOptions{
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
		&gateway.PostgreSQLBackend{
			Executor: h.executor,
			Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
				return h.userAuth, nil
			},
			DistributedTxn: coord,
		},
		pgwire.Options{
			Auth:                pgwire.Trust(),
			Database:            "app",
			DefaultTypedResults: true,
		},
	)
	if err != nil {
		t.Fatalf("NewServerWithBackend: %v", err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = srv.Close()
		t.Fatalf("listen loopback: %v", err)
	}
	done := make(chan error, 1)
	go func() {
		done <- srv.Serve(ln)
	}()
	t.Cleanup(func() {
		_ = srv.Close()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
		}
	})
	return fmt.Sprintf("postgres://local@%s/app?sslmode=disable", ln.Addr().String())
}

func (h *rf3ClusterHarness) currentLeader(ctx context.Context, g *rf3ShardGroup, exclude int, minTerm uint64) (int, uint64, error) {
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if ctx.Err() != nil {
			return -1, 0, ctx.Err()
		}
		for m := 0; m < 3; m++ {
			if m == exclude {
				continue
			}
			pctx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
			st, err := g.owners[m].Probe(pctx, g.group)
			cancel()
			if err == nil && st.Status.LeaderID == uint64(m+1) && st.Status.Term >= minTerm {
				return m, st.Status.Term, nil
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	return -1, 0, fmt.Errorf("timed out waiting for shard %s leader (exclude=%d minTerm=%d)", g.shard, exclude, minTerm)
}

// failoverLeader stops the current Raft leader of shard group g (keeping 2/3
// quorum alive) and waits for the surviving replicas to elect a successor in a
// strictly higher term.
func (h *rf3ClusterHarness) failoverLeader(ctx context.Context, g *rf3ShardGroup) (oldLeader, newLeader int, oldTerm, newTerm uint64, err error) {
	oldLeader, oldTerm, err = h.currentLeader(ctx, g, -1, 0)
	if err != nil {
		return 0, 0, 0, 0, err
	}
	if g.stopMember[oldLeader] != nil {
		g.stopMember[oldLeader]()
	}
	newLeader, newTerm, err = h.currentLeader(ctx, g, oldLeader, oldTerm+1)
	return oldLeader, newLeader, oldTerm, newTerm, err
}

func bootRF3ShardGroup(
	t *testing.T,
	domain rafttransport.TrustDomain,
	gatewayNode rafttransport.NodeID,
	userNode rafttransport.NodeID,
	shard distribution.ShardID,
	allocGen uint64,
	keyRange distribution.KeyRange,
	nodes [3]rafttransport.NodeID,
	peerTLS [3]*rafttransport.PeerTLS,
	groupSalt byte,
) *rf3ShardGroup {
	t.Helper()
	g := &rf3ShardGroup{
		shard:    shard,
		allocGen: allocGen,
		keyRange: keyRange,
		nodes:    nodes,
	}

	walOpts := raftstore.Options{
		MaxFileBytes:   256 << 20,
		MaxRecordBytes: raftstore.DefaultMaxRecordBytes,
		MaxRecords:     4096,
		MaxEntries:     16384,
		MaxLiveBytes:   raftstore.DefaultMaxLiveBytes,
	}
	authority := clusterdriver.ReplicatedAuthorityProfile{
		ActivePolicyGeneration: 5,
		ProtectionEpoch:        7,
		OwnershipEpoch:         11,
		SchemaGeneration:       13,
		RoutingVersion:         17,
		RouteGeneration:        19,
	}

	var runtimes [3]*raftmember.Runtime
	var reads [3]*clusterdriver.ReplicatedApply
	var bases [3]clusterdriver.ReplicatedShardStoreIdentity
	for member := 0; member < 3; member++ {
		memberID := uint64(member + 1)
		identity := raftstore.Identity{
			Distribution:         "data",
			Shard:                string(shard),
			AllocationGeneration: allocGen,
			MemberID:             memberID,
			ClusterID:            domain.ClusterID,
			ClusterIncarnation:   domain.ClusterIncarnation,
		}
		for i := range identity.ShardIncarnation {
			identity.ShardIncarnation[i] = byte(i+41) ^ groupSalt
			identity.GroupID[i] = byte(i+61) ^ groupSalt
			identity.StoreID[i] = byte(i+81) ^ groupSalt ^ byte(memberID)
		}
		key := raftstore.Key{ID: "elle-rf3-key", Wrapped: []byte("opaque-wrapped-key")}
		for i := range key.Material {
			key.Material[i] = byte(i + 1)
		}
		prepared, err := rf3testfixture.PrepareMember(rf3testfixture.MemberOptions{
			Root:        t.TempDir(),
			Table:       "elle_kv",
			CreateTable: `CREATE TABLE elle_kv (id INTEGER PRIMARY KEY, vals TEXT NOT NULL)`,
			Identity:    identity,
			Key:         key,
			WAL:         walOpts,
			Bootstrap:   rf3testfixture.InitialBootstrap([]uint64{1, 2, 3}),
			Authority:   authority,
			Apply: clusterdriver.ReplicatedApplyOptions{
				MaxSessions: 32,
				RetryWindow: 8,
				WALBacked:   true,
				TxnLimits:   durable.TxnLimits{MaxTables: 8, MaxDocuments: 1024, MaxBytes: 64 << 20},
				Placement: clusterdriver.ReplicatedPlacementProfile{
					Format:        clusterdriver.ReplicatedPlacementProfileFormat,
					ShardKeys:     []string{"/id"},
					TupleVersion:  distribution.CurrentTupleVersion,
					MapperVersion: distribution.NativeMapperVersion,
					Range:         keyRange,
				},
			},
		})
		if err != nil {
			if os.Getenv("VIBEDB_RF3_QUORUM_QUALIFICATION") == "1" {
				t.Fatalf("PrepareMember(%s, %d): %v", shard, memberID, err)
			}
			t.Skipf("PrepareMember(%s, %d): %v", shard, memberID, err)
		}
		rt, err := raftmember.AdoptPipelinedRuntime(prepared.WAL, prepared.Database, prepared.Apply)
		if err != nil {
			_ = prepared.Close()
			t.Fatalf("AdoptPipelinedRuntime(%s, %d): %v", shard, memberID, err)
		}
		t.Cleanup(func() {
			_ = prepared.Database.Close()
			_ = prepared.WAL.Close()
		})
		runtimes[member] = rt
		bases[member] = prepared.Base
		reads[member] = prepared.Apply
	}
	g.group = runtimes[0].Identity().Group

	members := make([]rafttransport.Member, 0, 3)
	var raftListeners [3]net.Listener
	var raftAddrs [3]string
	for member := 0; member < 3; member++ {
		members = append(members, rafttransport.Member{
			Group:             g.group,
			ReplicaSetVersion: 1,
			MemberID:          uint64(member + 1),
			Node:              g.nodes[member],
			Role:              rafttransport.MemberVoter,
		})
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen raft: %v", err)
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
			t.Fatalf("NewStaticRegistryWithDirectory: %v", err)
		}
		serving, err := raftserve.NewRegistry(raftserve.Limits{
			MaxGroups:                  1,
			MaxOutstandingIdentities:   64,
			MaxOutstandingAttempts:     128,
			MaxWaiters:                 128,
			MaxAttemptsPerIdentity:     4,
			MaxRetainedCompletionBytes: 64 * int64(replicatedstate.MaxCompletionEnvelopeBytes),
		})
		if err != nil {
			t.Fatalf("raftserve.NewRegistry: %v", err)
		}
		host, err := serving.NewHost(multiraft.Limits{
			MaxGroups:       1,
			MaxQueueItems:   256,
			MaxQueueBytes:   64 << 20,
			MaxGroupItems:   128,
			MaxGroupBytes:   32 << 20,
			MaxOutboxItems:  256,
			MaxOutboxBytes:  64 << 20,
			MaxPendingTicks: 16,
		})
		if err != nil {
			t.Fatalf("NewHost: %v", err)
		}
		rt := runtimes[member]
		if err := host.Add(rt); err != nil {
			t.Fatalf("host.Add: %v", err)
		}
		identities := []raftmember.RuntimeIdentity{rt.Identity()}
		auth := bases[member].Binding.Authority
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
			t.Fatalf("ConfigureGroups: %v", err)
		}
		remoteNodes := make([]rafttransport.NodeID, 0, 2)
		for remote := 0; remote < 3; remote++ {
			if remote != member {
				remoteNodes = append(remoteNodes, g.nodes[remote])
			}
		}
		peer, err := raftservice.NewAuthenticatedPeerRuntime(raftservice.AuthenticatedPeerOptions{
			Registry: registry,
			TLS:      peerTLS[member],
			Dial: func(ctx context.Context, node rafttransport.NodeID) (net.Conn, error) {
				for remote := range g.nodes {
					if g.nodes[remote] == node {
						return (&net.Dialer{}).DialContext(ctx, "tcp", raftAddrs[remote])
					}
				}
				return nil, rafttransport.ErrNodeNotFound
			},
			Listener:          raftListeners[member],
			HandshakeDeadline: deadline,
			MaxInboundStreams: 8,
			Owner: raftservice.Options{
				Registry:                   serving,
				Host:                       host,
				Members:                    identities,
				CommandFences:              fences,
				ReadSources:                []raftservice.ReadSource{reads[member]},
				TransactionRecoverySources: []raftservice.TransactionRecoverySource{reads[member]},
				Pulse:                      pulses[member],
				ProgressMetrics:            metrics,
				Limits: raftservice.Limits{
					MaxIngressItems:         128,
					MaxIngressBytes:         64 << 20,
					MaxPendingProposalItems: 64,
					MaxPendingProposalBytes: 64 << 20,
					MaxPendingReadItems:     64,
					MaxPendingReadBytes:     64 << 20,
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
			t.Fatalf("NewAuthenticatedPeerRuntime: %v", err)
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

	policy, err := serviceauthz.NewPolicy(1, []serviceauthz.Entry{
		{Node: gatewayNode, Capabilities: serviceauthz.CapabilityDelegate},
		{Node: userNode, Capabilities: serviceauthz.CapabilityDataRead | serviceauthz.CapabilityDataWrite},
		{Node: elleInternalNode, Capabilities: serviceauthz.CapabilityDataRead | serviceauthz.CapabilityDataWrite |
			serviceauthz.CapabilityTransactionRecovery},
	})
	if err != nil {
		t.Fatalf("NewPolicy: %v", err)
	}
	gate, err := serviceauthz.NewGate(policy)
	if err != nil {
		t.Fatalf("NewGate: %v", err)
	}
	var rpcListeners [3]net.Listener
	var rpcCancels [3]context.CancelFunc
	for member := 0; member < 3; member++ {
		srvTLS, err := shardservice.NewReplicatedServerTLS(peerTLS[member], []rafttransport.NodeID{gatewayNode})
		if err != nil {
			t.Fatalf("NewReplicatedServerTLS: %v", err)
		}
		srv, err := shardservice.NewReplicatedServer(g.owners[member], shardservice.DefaultReplicatedInFlightFrameBytes, 10*time.Second)
		if err != nil {
			t.Fatalf("NewReplicatedServer: %v", err)
		}
		if err := srv.BindAuthorization(gate, nil); err != nil {
			t.Fatalf("BindAuthorization: %v", err)
		}
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen rpc: %v", err)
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
	auth0 := bases[0].Binding.Authority
	g.descriptor = gateway.ReplicatedShardDescriptor{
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
		Replicas: []gateway.ReplicatedReplicaDescriptor{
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
	g.profile = gateway.ReplicatedTableProfile{
		Table:               "elle_kv",
		Relation:            1,
		PrimaryKeys:         []string{"/id"},
		SchemaGeneration:    auth0.SchemaGeneration,
		LogicalSchemaDigest: replication.Digest{10},
		MaxKeyBytes:         256,
		MaxDocumentBytes:    4 << 20,
	}
	return g
}
