package main

import (
	"context"
	"crypto/sha256"
	"encoding/asn1"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/rf3testfixture"
	"github.com/thesyncim/vibedb/internal/servicetls"
	pb "go.etcd.io/raft/v3/raftpb"
)

type rf3RosterTestDialer struct{}

func (rf3RosterTestDialer) DialOrdinary(context.Context, rafttransport.NodeID) (rafttransport.PeerConnection, error) {
	return nil, rafttransport.ErrNodeNotFound
}

func TestRF3TransportBoundsCoverEnrolledAndMaximumGroupRosters(t *testing.T) {
	maxQueuedPeers := rafttransport.AbsoluteMaxQueuedFrames / 32
	for _, count := range []int{2, 3, 128, 256, min(maxRF3ManifestGroups*rf3ManifestMembers, maxQueuedPeers)} {
		t.Run(fmt.Sprintf("remote_nodes_%d", count), func(t *testing.T) {
			local := rafttransport.NodeID{0xff, 0xff}
			var members []rafttransport.Member
			var peers []rafttransport.NodeID
			groupCount := (count + rf3ManifestMembers - 1) / rf3ManifestMembers
			for index := 0; index < groupCount; index++ {
				id := uint16(index + 1)
				group := raftmember.GroupKey{
					ClusterID: [16]byte{1}, ClusterIncarnation: [16]byte{2},
					TopologyRecoveryEpoch: 1, ShardIncarnation: [16]byte{3},
					GroupID: [16]byte{byte(id >> 8), byte(id)},
				}
				members = append(members, rafttransport.Member{
					Group: group, ReplicaSetVersion: 1, MemberID: 1, Node: local,
					Role: rafttransport.MemberVoter,
				})
				for ordinal := 0; ordinal < rf3ManifestMembers && len(peers) < count; ordinal++ {
					node := rafttransport.NodeID{byte(id >> 8), byte(id), byte(ordinal + 1)}
					role := rafttransport.MemberVoter
					if ordinal == rf3ManifestMembers-1 {
						role = rafttransport.MemberEnrolled
					}
					members = append(members, rafttransport.Member{
						Group: group, ReplicaSetVersion: 1, MemberID: uint64(ordinal + 2),
						Node: node, Role: role,
					})
					peers = append(peers, node)
				}
			}
			registry, err := rafttransport.NewStaticRegistry(local, members,
				rafttransport.Limits{MaxGroups: groupCount, MaxMembers: len(members)})
			if err != nil {
				t.Fatal(err)
			}
			options := rf3TransportOptions(peers, func() time.Time { return time.Now().Add(time.Second) })
			options.Registry, options.Dialer = registry, rf3RosterTestDialer{}
			options.BootIncarnation = 0x5eed
			transport, err := rafttransport.NewOrdinaryTransport(options)
			if err != nil {
				t.Fatalf("valid %d-node roster rejected: %v", count, err)
			}
			t.Cleanup(func() { _ = transport.Close() })
			if len(options.Peers) != 0 {
				t.Fatal("bootstrap identities must not allocate queues before durable role recovery")
			}
			wantGlobalFrames := min(rafttransport.AbsoluteMaxQueuedFrames, max(rf3MinTransportGlobalFrames, count*32))
			if options.Queue.PerPeerFrames != 32 || options.Queue.GlobalFrames != wantGlobalFrames ||
				options.Queue.PerPeerBytes != 32<<20 || options.Queue.GlobalBytes != 64<<20 {
				t.Fatalf("roster changed byte admission or underfunded frame slots: %+v (want GlobalFrames=%d)",
					options.Queue, wantGlobalFrames)
			}
			if options.Queue.GlobalFrames > rafttransport.AbsoluteMaxQueuedFrames ||
				options.Queue.GlobalBytes > rafttransport.AbsoluteMaxQueuedBytes ||
				options.RetainedFrameBytes != rafttransport.DefaultRetainedFrameBytes ||
				options.Coalesce.RetainedBytes != rafttransport.DefaultRetainedFrameBytes {
				t.Fatal("roster exceeded global or retained scratch bounds")
			}
		})
	}
}

func TestRF3DynamicScaleOutBeyondLegacyPeerAndStreamCeilings(t *testing.T) {
	// Part 1: Start from a 3-node cluster (2 initial remote peers) and scale
	// dynamically to 20 remote peers without tripping peerCapacityAvailableLocked.
	local := rafttransport.NodeID{0xff, 0x01}
	initialPeers := []rafttransport.NodeID{{0x01, 0x01}, {0x01, 0x02}}
	group0 := raftmember.GroupKey{
		ClusterID: [16]byte{1}, ClusterIncarnation: [16]byte{2},
		TopologyRecoveryEpoch: 1, ShardIncarnation: [16]byte{3},
		GroupID: [16]byte{0, 1},
	}
	initialMembers := []rafttransport.Member{
		{Group: group0, ReplicaSetVersion: 1, MemberID: 1, Node: local, Role: rafttransport.MemberVoter},
		{Group: group0, ReplicaSetVersion: 1, MemberID: 2, Node: initialPeers[0], Role: rafttransport.MemberVoter},
		{Group: group0, ReplicaSetVersion: 1, MemberID: 3, Node: initialPeers[1], Role: rafttransport.MemberVoter},
	}
	registry, err := rafttransport.NewStaticRegistry(local, initialMembers, rf3TransportRegistryLimits())
	if err != nil {
		t.Fatalf("NewStaticRegistry: %v", err)
	}
	deadline := func() time.Time { return time.Now().Add(time.Second) }
	options := rf3TransportOptions(initialPeers, deadline)
	options.Registry, options.Dialer = registry, rf3RosterTestDialer{}
	options.BootIncarnation = 0x5eed
	transport, err := rafttransport.NewOrdinaryTransport(options)
	if err != nil {
		t.Fatalf("NewOrdinaryTransport: %v", err)
	}
	transportCtx, cancelTransport := context.WithCancel(t.Context())
	transportDone := make(chan error, 1)
	go func() { transportDone <- transport.Run(transportCtx) }()
	<-transport.Started()
	t.Cleanup(func() {
		cancelTransport()
		<-transportDone
		_ = transport.Close()
	})

	// Dynamically add 9 new groups with 2 brand-new remote peers each (total = 20 remote peers).
	const extraGroups = 9
	allTargets := make([]struct {
		group  raftmember.GroupKey
		member uint64
	}, 0, 2+extraGroups*2)
	allTargets = append(allTargets,
		struct {
			group  raftmember.GroupKey
			member uint64
		}{group0, 2},
		struct {
			group  raftmember.GroupKey
			member uint64
		}{group0, 3},
	)
	allowEnroll := rafttransport.EnrollmentVerifierFunc(func(rafttransport.EnrollmentIntent) error { return nil })
	for g := 1; g <= extraGroups; g++ {
		group := raftmember.GroupKey{
			ClusterID: [16]byte{1}, ClusterIncarnation: [16]byte{2},
			TopologyRecoveryEpoch: 1, ShardIncarnation: [16]byte{3},
			GroupID: [16]byte{0, byte(g + 1)},
		}
		peerA := rafttransport.NodeID{byte(g + 1), 0x01}
		peerB := rafttransport.NodeID{byte(g + 1), 0x02}
		for ordinal, peer := range []rafttransport.NodeID{peerA, peerB} {
			tag := fmt.Sprintf("scale-out-g%d-p%d", g, ordinal)
			intent := rafttransport.EnrollmentIntent{
				Digest: sha256.Sum256([]byte(tag)),
				Domain: registry.TrustDomain(),
				Peer: rafttransport.PhysicalPeer{
					NodeID:           peer,
					TrustDomain:      registry.TrustDomain(),
					Incarnation:      1,
					Revision:         1,
					ServiceKeyDigest: sha256.Sum256([]byte("key-" + tag)),
					Endpoint:         fmt.Sprintf("127.0.0.1:%d", 26000+g*2+ordinal),
					State:            rafttransport.PeerEnrolled,
				},
				DirectoryRevision: registry.PeerDirectoryRevision(),
			}
			if err := registry.EnrollPeer(intent, allowEnroll); err != nil {
				t.Fatalf("EnrollPeer(%s): %v", tag, err)
			}
		}
		if err := registry.InstallGroup([]rafttransport.Member{
			{Group: group, ReplicaSetVersion: 1, MemberID: 1, Node: local, Role: rafttransport.MemberVoter},
			{Group: group, ReplicaSetVersion: 1, MemberID: 2, Node: peerA, Role: rafttransport.MemberVoter},
			{Group: group, ReplicaSetVersion: 1, MemberID: 3, Node: peerB, Role: rafttransport.MemberVoter},
		}, func(publish func()) error { publish(); return nil }); err != nil {
			t.Fatalf("InstallGroup(%d): %v", g, err)
		}
		allTargets = append(allTargets,
			struct {
				group  raftmember.GroupKey
				member uint64
			}{group, 2},
			struct {
				group  raftmember.GroupKey
				member uint64
			}{group, 3},
		)
	}
	// Sending one ordinary message to every one of the 20 distinct remote peers
	// allocates a per-peer queue and exercises peerCapacityAvailableLocked().
	for idx, target := range allTargets {
		msgType := pb.MsgHeartbeat
		fromID := uint64(1)
		toID := target.member
		term := uint64(1)
		if err := transport.Send(raftmember.OutboundMessage{
			Group: target.group, From: fromID, To: toID,
			Message: &pb.Message{
				Type: &msgType, From: &fromID, To: &toID, Term: &term,
			},
		}); err != nil {
			t.Fatalf("Send to dynamic peer %d/%d rejected: %v", idx+1, len(allTargets), err)
		}
	}

	// Part 2: Verify rf3MaxInboundStreams allows 16+ simultaneous inbound peer
	// connections without rejecting the 9th+ stream.
	maxStreams := rf3MaxInboundStreams(len(initialPeers))
	if maxStreams < 256 {
		t.Fatalf("rf3MaxInboundStreams(2) = %d, want >= 256", maxStreams)
	}
	oid := asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 32473, 1, 1}
	trustDomain := rafttransport.TrustDomain{ClusterID: [16]byte{1}, ClusterIncarnation: [16]byte{2}}
	creds, rootsPath, err := rf3testfixture.WriteCredentials(t.TempDir(), oid, trustDomain, []rafttransport.NodeID{local})
	if err != nil {
		t.Fatalf("WriteCredentials: %v", err)
	}
	profile, err := servicetls.LoadProfile(
		creds[0].Certificate, creds[0].Key, rootsPath, oid.String(), time.Now,
	)
	if err != nil {
		t.Fatalf("servicetls.LoadProfile: %v", err)
	}
	receiver, err := rafttransport.NewOrdinaryReceiver(rafttransport.OrdinaryReceiverOptions{
		Registry: registry,
		Handle: func(context.Context, rafttransport.Inbound) error {
			return nil
		},
		ReadDeadline:       deadline,
		RetainedFrameBytes: rafttransport.DefaultRetainedFrameBytes,
	})
	if err != nil {
		t.Fatalf("NewOrdinaryReceiver: %v", err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	server, err := raftservice.NewPeerServer(raftservice.PeerServerOptions{
		Listener: listener, TLS: profile, Receiver: receiver,
		HandshakeDeadline: func() time.Time { return time.Now().Add(2 * time.Second) },
		MaxStreams:        maxStreams,
	})
	if err != nil {
		_ = listener.Close()
		t.Fatalf("NewPeerServer: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- server.Run(ctx) }()
	<-server.Started()

	const concurrentStreams = 20
	conns := make([]net.Conn, 0, concurrentStreams)
	for i := 0; i < concurrentStreams; i++ {
		conn, dialErr := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
		if dialErr != nil {
			t.Fatalf("dial %d: %v", i, dialErr)
		}
		conns = append(conns, conn)
	}
	// Wait briefly until all 20 streams are accepted concurrently (holding
	// connections open before TLS handshake completes).
	waitDeadline := time.Now().Add(2 * time.Second)
	for server.Stats().Accepted < concurrentStreams && time.Now().Before(waitDeadline) {
		time.Sleep(5 * time.Millisecond)
	}
	stats := server.Stats()
	if stats.Accepted < concurrentStreams || stats.Rejected != 0 {
		t.Fatalf("inbound peer stream stats = %+v, want Accepted >= %d and Rejected == 0", stats, concurrentStreams)
	}
	var closeWG sync.WaitGroup
	for _, conn := range conns {
		closeWG.Add(1)
		go func(c net.Conn) {
			defer closeWG.Done()
			_ = c.Close()
		}(conn)
	}
	closeWG.Wait()
	cancel()
	<-done
}
