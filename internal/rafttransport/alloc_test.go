package rafttransport

import (
	"context"
	"io"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/raftmember"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

var allocationFrameSink []byte
var allocationInboundSink Inbound

func TestEncodeOutboundAndPreflightAllocateNothingWithCallerBuffer(t *testing.T) {
	group := testGroup(91)
	sender, _, from, to := frameTestRegistries(t, 2, group)
	message := frameTestMessage(pb.MsgHeartbeat, from, to)
	payload, err := (proto.MarshalOptions{Deterministic: true}).Marshal(message)
	if err != nil {
		t.Fatal(err)
	}
	buffer := make([]byte, 0, FrameHeaderBytes+len(payload))
	outbound := raftmember.OutboundMessage{
		Group: group, From: from, To: to, Message: message,
	}
	if got := testing.AllocsPerRun(1000, func() {
		var encodeErr error
		allocationFrameSink, _, encodeErr = sender.EncodeOutbound(buffer[:0], outbound)
		if encodeErr != nil {
			panic(encodeErr)
		}
	}); got != 0 {
		t.Fatalf("EncodeOutbound allocations = %v, want 0", got)
	}
	if got := testing.AllocsPerRun(1000, func() {
		plan, preflightErr := sender.preflightOutbound(outbound)
		if preflightErr != nil || plan.destination == (NodeID{}) || plan.frameSize == 0 {
			panic(preflightErr)
		}
	}); got != 0 {
		t.Fatalf("outbound preflight allocations = %v, want 0", got)
	}
	var slab InboundDecodeSlab
	var hb *heartbeatSlot
	if got := testing.AllocsPerRun(1000, func() {
		if _, preflightErr := decodeCanonicalOrdinaryMessage(payload, outbound.From, outbound.To, &slab, nil, &hb); preflightErr != nil {
			panic(preflightErr)
		}
	}); got != 0 {
		t.Fatalf("preflight allocations = %v, want 0", got)
	}
}

func TestOrdinaryTransportWarmSendQueueRoundTripAllocatesNothing(t *testing.T) {
	fixture := newTransportTestFixture(t)
	dialer := ordinaryDialFunc(func(context.Context, NodeID) (PeerConnection, error) {
		return nil, io.ErrClosedPipe
	})
	transport, err := NewOrdinaryTransport(transportTestOptions(fixture, dialer))
	if err != nil {
		t.Fatal(err)
	}
	transport.state.Store(transportRunning)
	peer := transport.lookupPeer(fixture.remote[0].Node)
	outbound := fixture.outbound(0, 1)
	if err := transport.Send(outbound); err != nil {
		t.Fatal(err)
	}
	transport.commitPeerBatch(peer, 1)

	if got := testing.AllocsPerRun(1000, func() {
		if sendErr := transport.Send(outbound); sendErr != nil {
			panic(sendErr)
		}
		transport.commitPeerBatch(peer, 1)
	}); got != 0 {
		t.Fatalf("warm Send queue round trip allocations = %v, want 0", got)
	}
	if got := testing.AllocsPerRun(1000, func() {
		if _, statsErr := transport.Stats(peer.node); statsErr != nil {
			panic(statsErr)
		}
		transport.GlobalQueueStats()
	}); got != 0 {
		t.Fatalf("transport stats allocations = %v, want 0", got)
	}
}

func BenchmarkOrdinaryTransportWarmSendQueueRoundTrip(b *testing.B) {
	fixture := newTransportTestFixture(b)
	dialer := ordinaryDialFunc(func(context.Context, NodeID) (PeerConnection, error) {
		return nil, io.ErrClosedPipe
	})
	transport, err := NewOrdinaryTransport(transportTestOptions(fixture, dialer))
	if err != nil {
		b.Fatal(err)
	}
	transport.state.Store(transportRunning)
	peer := transport.lookupPeer(fixture.remote[0].Node)
	outbound := fixture.outbound(0, 1)
	if err := transport.Send(outbound); err != nil {
		b.Fatal(err)
	}
	queuedBytes := peer.bytes
	transport.commitPeerBatch(peer, 1)

	b.ReportAllocs()
	b.SetBytes(queuedBytes)
	b.ResetTimer()
	for b.Loop() {
		if err := transport.Send(outbound); err != nil {
			b.Fatal(err)
		}
		transport.commitPeerBatch(peer, 1)
	}
}

// BenchmarkOrdinaryTransportFullWritePathSingleton includes preflight, encode,
// queue publication, stream framing, write, and queue commit. Keeping the
// connection writer allocation-free makes the framing cost visible.
func BenchmarkOrdinaryTransportFullWritePathSingleton(b *testing.B) {
	fixture := newTransportTestFixture(b)
	connection := newTransportBenchmarkConnection(fixture.registry, fixture.remote[0].Node)
	dialer := ordinaryDialFunc(func(context.Context, NodeID) (PeerConnection, error) {
		return connection, nil
	})
	transport, err := NewOrdinaryTransport(transportTestOptions(fixture, dialer))
	if err != nil {
		b.Fatal(err)
	}
	transport.state.Store(transportRunning)
	peer := transport.lookupPeer(fixture.remote[0].Node)
	outbound := fixture.outbound(0, 1)
	planned, err := fixture.registry.preflightOutbound(outbound)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.SetBytes(int64(planned.frameSize + StreamRecordHeaderBytes))
	b.ResetTimer()
	for b.Loop() {
		if err := transport.Send(outbound); err != nil {
			b.Fatal(err)
		}
		batch, frames := transport.buildPeerBatch(peer)
		if frames != 1 || writeFull(connection, batch) != nil {
			b.Fatal("singleton write failed")
		}
		transport.releasePeerBatch(peer)
		transport.commitPeerBatch(peer, frames)
	}
}

func BenchmarkOrdinaryTransportFullWritePathSingleton32KiB(b *testing.B) {
	fixture := newTransportTestFixture(b)
	connection := newTransportBenchmarkConnection(fixture.registry, fixture.remote[0].Node)
	dialer := ordinaryDialFunc(func(context.Context, NodeID) (PeerConnection, error) {
		return connection, nil
	})
	transport, err := NewOrdinaryTransport(transportTestOptions(fixture, dialer))
	if err != nil {
		b.Fatal(err)
	}
	transport.state.Store(transportRunning)
	peer := transport.lookupPeer(fixture.remote[0].Node)
	outbound := fixture.outbound(0, 1)
	outbound.Message.Type = pb.MsgApp.Enum()
	outbound.Message.Context = nil
	outbound.Message.Entries = []*pb.Entry{{
		Type: pb.EntryNormal.Enum(), Term: frameU64(5), Index: frameU64(2),
		Data: make([]byte, 32<<10),
	}}
	planned, err := fixture.registry.preflightOutbound(outbound)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.SetBytes(int64(planned.frameSize + StreamRecordHeaderBytes))
	b.ResetTimer()
	for b.Loop() {
		if err := transport.Send(outbound); err != nil {
			b.Fatal(err)
		}
		batch, frames := transport.buildPeerBatch(peer)
		if frames != 1 || writeFull(connection, batch) != nil {
			b.Fatal("singleton write failed")
		}
		transport.releasePeerBatch(peer)
		transport.commitPeerBatch(peer, frames)
	}
}

// BenchmarkOrdinaryTransportFullWritePathCoalesced4 covers the multi-frame
// path, which remains a contiguous TLS-friendly write.
func BenchmarkOrdinaryTransportFullWritePathCoalesced4(b *testing.B) {
	fixture := newTransportTestFixture(b)
	connection := newTransportBenchmarkConnection(fixture.registry, fixture.remote[0].Node)
	dialer := ordinaryDialFunc(func(context.Context, NodeID) (PeerConnection, error) {
		return connection, nil
	})
	transport, err := NewOrdinaryTransport(transportTestOptions(fixture, dialer))
	if err != nil {
		b.Fatal(err)
	}
	transport.state.Store(transportRunning)
	peer := transport.lookupPeer(fixture.remote[0].Node)
	outbound := fixture.outbound(0, 1)
	planned, err := fixture.registry.preflightOutbound(outbound)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.SetBytes(int64(4 * (planned.frameSize + StreamRecordHeaderBytes)))
	b.ResetTimer()
	for b.Loop() {
		for range 4 {
			if err := transport.Send(outbound); err != nil {
				b.Fatal(err)
			}
		}
		batch, frames := transport.buildPeerBatch(peer)
		if frames != 4 || writeFull(connection, batch) != nil {
			b.Fatal("coalesced write failed")
		}
		transport.releasePeerBatch(peer)
		transport.commitPeerBatch(peer, frames)
	}
}

func BenchmarkOrdinaryTransportFrameReturnWithConcurrentStats(b *testing.B) {
	fixture := newTransportTestFixture(b)
	dialer := ordinaryDialFunc(func(context.Context, NodeID) (PeerConnection, error) {
		return nil, io.ErrClosedPipe
	})
	transport, err := NewOrdinaryTransport(transportTestOptions(fixture, dialer))
	if err != nil {
		b.Fatal(err)
	}
	transport.state.Store(transportRunning)
	peer := transport.lookupPeer(fixture.remote[0].Node)
	outbound := fixture.outbound(0, 1)
	if err := transport.Send(outbound); err != nil {
		b.Fatal(err)
	}
	transport.commitPeerBatch(peer, 1)

	var stop atomic.Bool
	var readers sync.WaitGroup
	for range max(1, runtime.GOMAXPROCS(0)-1) {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for !stop.Load() {
				_, _ = transport.Stats(peer.node)
				transport.GlobalQueueStats()
			}
		}()
	}
	b.Cleanup(func() {
		stop.Store(true)
		readers.Wait()
	})
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := transport.Send(outbound); err != nil {
			b.Fatal(err)
		}
		transport.commitPeerBatch(peer, 1)
	}
	b.StopTimer()
	stop.Store(true)
	readers.Wait()
}

func BenchmarkBoundedFrameBufferCacheParallelHeartbeat(b *testing.B) {
	workers := max(1, runtime.GOMAXPROCS(0))
	const size = FrameHeaderBytes + 19
	capacity, _, _ := frameBufferCapacity(size, DefaultRetainedFrameBytes)
	cache := newBoundedFrameBufferCache(
		workers, int64(workers*capacity), DefaultRetainedFrameBytes,
	)
	buffers := make([]*pooledFrameBuffer, workers)
	for index := range buffers {
		buffer, err := cache.get(size)
		if err != nil {
			b.Fatal(err)
		}
		buffers[index] = buffer
	}
	for _, buffer := range buffers {
		cache.put(buffer)
	}
	b.ReportAllocs()
	b.SetBytes(size)
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			buffer, err := cache.get(size)
			if err != nil {
				b.Fatal(err)
			}
			buffer.bytes[len(buffer.bytes)-1] = 1
			cache.put(buffer)
		}
	})
}

func BenchmarkBoundedFrameBufferCacheParallelMixed64KiBHeartbeat(b *testing.B) {
	workers := max(1, runtime.GOMAXPROCS(0))
	const heartbeat = FrameHeaderBytes + 19
	heartbeatCapacity, _, _ := frameBufferCapacity(heartbeat, DefaultRetainedFrameBytes)
	cache := newBoundedFrameBufferCache(
		workers*2,
		int64(workers*(DefaultRetainedFrameBytes+heartbeatCapacity)),
		DefaultRetainedFrameBytes,
	)
	buffers := make([]*pooledFrameBuffer, workers*2)
	for index := range buffers {
		size := heartbeat
		if index%2 == 0 {
			size = DefaultRetainedFrameBytes
		}
		buffer, err := cache.get(size)
		if err != nil {
			b.Fatal(err)
		}
		buffers[index] = buffer
	}
	for _, buffer := range buffers {
		cache.put(buffer)
	}
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		ordinal := 0
		for pb.Next() {
			size := heartbeat
			if ordinal&15 == 0 {
				size = DefaultRetainedFrameBytes
			}
			buffer, err := cache.get(size)
			if err != nil {
				b.Fatal(err)
			}
			buffer.bytes[len(buffer.bytes)-1] = 1
			cache.put(buffer)
			ordinal++
		}
	})
}

func BenchmarkStaticRegistryDecodeInboundCanonical(b *testing.B) {
	group := testGroup(92)
	sender, receiver, from, to := frameTestRegistries(b, 3, group)
	message := frameTestMessage(pb.MsgHeartbeat, from, to)
	frame, _, err := sender.EncodeOutbound(nil, raftmember.OutboundMessage{
		Group: group, From: from, To: to, Message: message,
	})
	if err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.SetBytes(int64(len(frame)))
	b.ResetTimer()
	for b.Loop() {
		allocationInboundSink, err = receiver.DecodeInbound(testPeerIdentity(receiver, sender.LocalNode()), frame)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkFrameBufferPoolHeartbeatAfterRetained64KiB(b *testing.B) {
	pool := frameBufferPool{retain: DefaultRetainedFrameBytes}
	large := pool.get(DefaultRetainedFrameBytes)
	pool.put(large)

	b.ReportAllocs()
	b.SetBytes(FrameHeaderBytes + 19)
	b.ResetTimer()
	for b.Loop() {
		buffer := pool.get(FrameHeaderBytes + 19)
		buffer.bytes[len(buffer.bytes)-1] = 1
		pool.put(buffer)
	}
}

type transportBenchmarkConnection struct {
	*transportTestConnection
}

func newTransportBenchmarkConnection(
	registry *StaticRegistry,
	node NodeID,
) *transportBenchmarkConnection {
	return &transportBenchmarkConnection{
		transportTestConnection: newTransportTestConnection(registry, node),
	}
}

func (connection *transportBenchmarkConnection) Write(buffer []byte) (int, error) {
	return len(buffer), nil
}

// BenchmarkOrdinaryTransportMultiPeerFanout measures parallel Send + batch
// build + write + commit across 16 independent peers. Run with -cpu=1,4,16
// to observe multi-core scaling under per-peer sharded locking.
func BenchmarkOrdinaryTransportMultiPeerFanout(b *testing.B) {
	const numPeers = 16
	group := testGroup(199)
	local := testNode(1)
	members := make([]Member, 0, numPeers+1)
	members = append(members, Member{
		Group: group, ReplicaSetVersion: 1, MemberID: 1, Node: local, Role: MemberVoter,
	})
	remoteNodes := make([]NodeID, numPeers)
	for i := range numPeers {
		node := testNode(byte(i + 2))
		remoteNodes[i] = node
		members = append(members, Member{
			Group: group, ReplicaSetVersion: 1, MemberID: uint64(i + 2), Node: node, Role: MemberVoter,
		})
	}
	registry, err := NewStaticRegistry(local, members, Limits{MaxGroups: 1, MaxMembers: len(members)})
	if err != nil {
		b.Fatal(err)
	}
	conns := make([]*transportBenchmarkConnection, numPeers)
	for i, node := range remoteNodes {
		conns[i] = newTransportBenchmarkConnection(registry, node)
	}
	dialer := ordinaryDialFunc(func(_ context.Context, node NodeID) (PeerConnection, error) {
		for i, n := range remoteNodes {
			if n == node {
				return conns[i], nil
			}
		}
		return nil, io.ErrClosedPipe
	})
	options := OrdinaryTransportOptions{
		BootIncarnation: testBootIncarnation,
		Registry:        registry,
		Peers:           remoteNodes,
		Dialer:          dialer,
		Queue: QueueLimits{
			PerPeerFrames: 64,
			PerPeerBytes:  4 << 20,
			GlobalFrames:  numPeers * 64,
			GlobalBytes:   int64(numPeers) * (4 << 20),
		},
		Coalesce: CoalesceLimits{
			MaxFrames:     16,
			MaxBytes:      256 << 10,
			RetainedBytes: 64 << 10,
		},
		Wait:              WaitWithTimer,
		Backoff:           func(uint32) time.Duration { return 0 },
		MaxReconnectDelay: time.Second,
		WriteDeadline:     func() time.Time { return time.Now().Add(time.Second) },
	}
	transport, err := NewOrdinaryTransport(options)
	if err != nil {
		b.Fatal(err)
	}
	transport.state.Store(transportRunning)

	peers := make([]*ordinaryPeer, numPeers)
	outbounds := make([]raftmember.OutboundMessage, numPeers)
	for i, node := range remoteNodes {
		peers[i] = transport.lookupPeer(node)
		outbounds[i] = raftmember.OutboundMessage{
			Group:   group,
			From:    1,
			To:      uint64(i + 2),
			Message: frameTestMessage(pb.MsgHeartbeat, 1, uint64(i+2)),
		}
		if err := transport.Send(outbounds[i]); err != nil {
			b.Fatal(err)
		}
		transport.commitPeerBatch(peers[i], 1)
	}
	planned, err := registry.preflightOutbound(outbounds[0])
	if err != nil {
		b.Fatal(err)
	}
	var workerSeq atomic.Uint64
	b.ReportAllocs()
	b.SetBytes(int64(planned.frameSize + StreamRecordHeaderBytes))
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		idx := int(workerSeq.Add(1)-1) % numPeers
		peer := peers[idx]
		outbound := outbounds[idx]
		conn := conns[idx]
		for pb.Next() {
			if err := transport.Send(outbound); err != nil {
				b.Fatal(err)
			}
			batch, frames := transport.buildPeerBatch(peer)
			if frames == 0 || writeFull(conn, batch) != nil {
				b.Fatal("fanout write failed")
			}
			transport.releasePeerBatch(peer)
			transport.commitPeerBatch(peer, frames)
		}
	})
}
