package rafttransport

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/raftmember"
	pb "go.etcd.io/raft/v3/raftpb"
)

func TestOrdinaryReceiverReadsShortIOAndAdmitsBeforeOwnedDelivery(t *testing.T) {
	group := testGroup(111)
	sender, registry, from, to := frameTestRegistries(t, 2, group)
	stream := append(make([]byte, 0, 1024), helloStreamRecord(t)...)
	for index := uint64(1); index <= 3; index++ {
		message := frameTestMessage(pb.MsgHeartbeat, from, to)
		message.Index = frameU64(index)
		frame := frameTestEncode(t, sender, group, message)
		var err error
		stream, err = appendStreamRecord(stream, frame)
		if err != nil {
			t.Fatal(err)
		}
	}
	connection := newStreamTestConnection(testPeerIdentity(registry, sender.LocalNode()), stream)
	connection.maxRead = 1
	var deadlineCalls atomic.Uint32
	var delivered []Inbound
	receiver, err := NewOrdinaryReceiver(OrdinaryReceiverOptions{
		Registry: registry,
		ReadDeadline: func() time.Time {
			deadlineCalls.Add(1)
			return time.Now().Add(time.Minute)
		},
		Handle: func(_ context.Context, inbound Inbound) error {
			if inbound.Ping != 0 {
				if inbound.Ping != testBootIncarnation || len(delivered) != 0 {
					t.Errorf("hello = %+v after %d deliveries", inbound, len(delivered))
				}
				return nil
			}
			delivered = append(delivered, inbound)
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := receiver.Serve(context.Background(), connection); err != nil {
		t.Fatal(err)
	}
	clear(stream)
	if len(delivered) != 3 {
		t.Fatalf("deliveries = %d", len(delivered))
	}
	for index, inbound := range delivered {
		if inbound.Group != group || inbound.Message.GetIndex() != uint64(index+1) {
			t.Fatalf("delivery %d = %+v", index, inbound)
		}
	}
	if deadlineCalls.Load() != 5 {
		t.Fatalf("read deadline calls = %d, want 5", deadlineCalls.Load())
	}
}

func TestOrdinaryReceiverServeTLSAuthenticatesBeforeDelivery(t *testing.T) {
	group := testGroup(115)
	sender, registry, from, to := frameTestRegistries(t, 2, group)
	domain := TrustDomain{
		ClusterID: group.ClusterID, ClusterIncarnation: group.ClusterIncarnation,
	}
	authority := newPeerTLSTestAuthority(t, 20)
	clientIdentity := PeerIdentity{TrustDomain: domain, Node: sender.LocalNode()}
	serverIdentity := PeerIdentity{TrustDomain: domain, Node: registry.LocalNode()}
	clientTLS := newPeerTLSTestProfile(t, authority, clientIdentity)
	serverTLS := newPeerTLSTestProfile(t, authority, serverIdentity)
	// The legacy static test roster starts with logical principals only. Bind
	// those records to the actual leaf keys before exercising TLS admission.
	registry.physical.set(sender.LocalNode(), PhysicalPeer{
		NodeID: sender.LocalNode(), Node: sender.LocalNode(),
		TrustDomain: registry.TrustDomain(), Incarnation: 1, Revision: 1,
		ServiceKeyDigest: clientTLS.LocalPeerKeyDigest(), State: PeerEnrolled,
	}, nodeIDKeyHash)
	registry.peerDigest = physicalPeerDigest(registry.physical)
	registry.publishDynamic(registry.dynamic.Load())
	message := frameTestMessage(pb.MsgHeartbeat, from, to)
	frame := frameTestEncode(t, sender, group, message)
	stream, err := appendStreamRecord(helloStreamRecord(t), frame)
	if err != nil {
		t.Fatal(err)
	}
	delivered := make(chan Inbound, 1)
	receiver := newStreamTestReceiver(t, registry, func(_ context.Context, inbound Inbound) error {
		if inbound.Ping == 0 {
			delivered <- inbound
		}
		return nil
	})
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	deadline := func() time.Time { return time.Now().Add(5 * time.Second) }
	serverDone := make(chan error, 1)
	go func() {
		raw, acceptErr := listener.Accept()
		if acceptErr != nil {
			serverDone <- acceptErr
			return
		}
		serverDone <- receiver.ServeTLS(ctx, raw, serverTLS, deadline)
	}()
	raw, err := (&net.Dialer{}).DialContext(ctx, "tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	connection, err := clientTLS.Client(
		ctx, raw, serverIdentity.Node, TrafficOrdinary, deadline,
	)
	if err != nil {
		t.Fatal(err)
	}
	if err := writeFull(connection, stream); err != nil {
		t.Fatal(err)
	}
	if err := connection.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case inbound := <-delivered:
		if inbound.Group != group || inbound.Message.GetFrom() != from {
			t.Fatalf("TLS delivery = %+v", inbound)
		}
	case <-ctx.Done():
		t.Fatal("authenticated frame was not delivered")
	}
	select {
	case err := <-serverDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("TLS receiver leaked")
	}
}

func TestOrdinaryReceiverRejectsStaticFrameBeforeDelivery(t *testing.T) {
	group := testGroup(112)
	sender, registry, from, to := frameTestRegistries(t, 2, group)
	frame := frameTestEncode(t, sender, group, frameTestMessage(pb.MsgHeartbeat, from, to))
	frame[frameTestRosterOffset] ^= 0xff
	stream, err := appendStreamRecord(nil, frame)
	if err != nil {
		t.Fatal(err)
	}
	connection := newStreamTestConnection(testPeerIdentity(registry, sender.LocalNode()), stream)
	deliveries := 0
	receiver := newStreamTestReceiver(t, registry, func(context.Context, Inbound) error {
		deliveries++
		return nil
	})
	if err := receiver.Serve(context.Background(), connection); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("error = %v, want ErrUnauthorized", err)
	}
	if deliveries != 0 {
		t.Fatalf("invalid frame deliveries = %d", deliveries)
	}
}

func TestOrdinaryReceiverRejectsCrossDomainConnectionBeforeRead(t *testing.T) {
	group := testGroup(116)
	sender, registry, _, _ := frameTestRegistries(t, 2, group)
	identity := testPeerIdentity(registry, sender.LocalNode())
	identity.TrustDomain.ClusterIncarnation[0]++
	connection := newStreamTestConnection(identity, nil)
	receiver := newStreamTestReceiver(t, registry, func(context.Context, Inbound) error {
		t.Fatal("cross-domain connection reached handler")
		return nil
	})
	if err := receiver.Serve(context.Background(), connection); !errors.Is(err, ErrInvalidTransport) {
		t.Fatalf("error = %v, want ErrInvalidTransport", err)
	}
	connection.mu.Lock()
	closed := connection.closed
	connection.mu.Unlock()
	if !closed {
		t.Fatal("cross-domain connection was not closed")
	}
}

func TestOrdinaryReceiverRechecksPeerKeyOnEveryPooledFrame(t *testing.T) {
	group := testGroup(116)
	sender, registry, from, to := frameTestRegistries(t, 2, group)
	key := sha256.Sum256([]byte("stream-key-v1"))
	rotated := sha256.Sum256([]byte("stream-key-v2"))
	remote := sender.LocalNode()
	registry.physical.set(remote, PhysicalPeer{
		NodeID: remote, Node: remote, TrustDomain: registry.TrustDomain(),
		Incarnation: 1, Revision: 1, ServiceKeyDigest: key, State: PeerEnrolled,
	}, nodeIDKeyHash)
	registry.peerDigest = physicalPeerDigest(registry.physical)
	registry.publishDynamic(registry.dynamic.Load())
	message := frameTestMessage(pb.MsgHeartbeat, from, to)
	frame := frameTestEncode(t, sender, group, message)
	stream, err := appendStreamRecord(helloStreamRecord(t), frame)
	if err != nil {
		t.Fatal(err)
	}
	stream, err = appendStreamRecord(stream, frame)
	if err != nil {
		t.Fatal(err)
	}
	var delivered atomic.Uint32
	receiver := newStreamTestReceiver(t, registry, func(_ context.Context, inbound Inbound) error {
		if inbound.Ping != 0 {
			return nil
		}
		if delivered.Add(1) == 1 {
			peer := registry.physical.getOrZero(remote, nodeIDKeyHash)
			peer.ServiceKeyDigest = rotated
			registry.physical.set(remote, peer, nodeIDKeyHash)
			registry.peerDigest = physicalPeerDigest(registry.physical)
			registry.publishDynamic(registry.dynamic.Load())
		}
		return nil
	})
	connection := newStreamTestConnection(testPeerIdentity(registry, remote), stream)
	connection.keyDigest = key
	if err := receiver.Serve(context.Background(), connection); !errors.Is(err, ErrPeerKeyMismatch) {
		t.Fatalf("second frame error = %v, want ErrPeerKeyMismatch", err)
	}
	if delivered.Load() != 1 {
		t.Fatalf("delivered frames = %d, want 1", delivered.Load())
	}
}

func TestOrdinaryReceiverRejectsWrongPeerClassAndPartialRecords(t *testing.T) {
	group := testGroup(113)
	sender, registry, from, to := frameTestRegistries(t, 2, group)
	frame := frameTestEncode(t, sender, group, frameTestMessage(pb.MsgHeartbeat, from, to))
	valid, err := appendStreamRecord(nil, frame)
	if err != nil {
		t.Fatal(err)
	}
	tooLarge := make([]byte, StreamRecordHeaderBytes)
	binary.BigEndian.PutUint32(tooLarge, uint32(MaxFrameBytes+1))
	tests := []struct {
		name   string
		stream []byte
		node   NodeID
		class  TrafficClass
		want   error
	}{
		{name: "partial header", stream: valid[:3], node: sender.LocalNode(), class: TrafficOrdinary, want: ErrInvalidFrame},
		{name: "partial body", stream: valid[:len(valid)-1], node: sender.LocalNode(), class: TrafficOrdinary, want: ErrInvalidFrame},
		{name: "declared too large", stream: tooLarge, node: sender.LocalNode(), class: TrafficOrdinary, want: ErrFrameTooLarge},
		{name: "wrong authenticated node", stream: valid, node: testNode(99), class: TrafficOrdinary, want: ErrUnauthorized},
		{name: "snapshot class", stream: valid, node: sender.LocalNode(), class: TrafficSnapshot, want: ErrInvalidTransport},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			connection := newStreamTestConnection(testPeerIdentity(registry, test.node), test.stream)
			connection.class = test.class
			receiver := newStreamTestReceiver(t, registry, func(context.Context, Inbound) error {
				t.Fatal("invalid stream reached handler")
				return nil
			})
			if err := receiver.Serve(context.Background(), connection); !errors.Is(err, test.want) {
				t.Fatalf("error = %v, want %v", err, test.want)
			}
		})
	}
}

func TestOrdinaryReceiverCancellationClosesBlockedReadWithoutLeak(t *testing.T) {
	group := testGroup(114)
	sender, registry, _, _ := frameTestRegistries(t, 2, group)
	local, remote := net.Pipe()
	connection := &streamAuthenticatedConnection{
		Conn: local, identity: testPeerIdentity(registry, sender.LocalNode()), class: TrafficOrdinary,
	}
	receiver := newStreamTestReceiver(t, registry, func(context.Context, Inbound) error {
		t.Fatal("blocked stream delivered a frame")
		return nil
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- receiver.Serve(ctx, connection) }()
	time.Sleep(10 * time.Millisecond)
	cancel()
	defer remote.Close()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled receiver error = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("canceled receiver leaked")
	}
}

func TestStreamRecordAndWriteFullRejectInvalidOrZeroProgress(t *testing.T) {
	if _, err := appendStreamRecord(nil, make([]byte, FrameHeaderBytes-1)); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("short frame error = %v", err)
	}
	if err := writeFull(zeroProgressWriter{}, []byte("frame")); !errors.Is(err, io.ErrNoProgress) {
		t.Fatalf("zero-progress error = %v", err)
	}
	writer := &shortStreamWriter{maximum: 1}
	if err := writeFull(writer, []byte("complete")); err != nil {
		t.Fatal(err)
	}
	if writer.buffer.String() != "complete" || writer.calls != len("complete") {
		t.Fatalf("short writer = %q in %d calls", writer.buffer.String(), writer.calls)
	}
}

func TestWaitAndRawDialFailureCloseContracts(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := WaitWithTimer(ctx, 0, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("zero-delay canceled wait error = %v", err)
	}
	if err := WaitWithTimer(nil, time.Second, nil); !errors.Is(err, ErrInvalidTransport) {
		t.Fatalf("nil-context wait error = %v", err)
	}

	raw := newStreamTestConnection(PeerIdentity{Node: testNode(1)}, nil)
	dialer := TLSOrdinaryDialer{
		TLS: &PeerTLS{},
		Dial: func(context.Context, NodeID) (net.Conn, error) {
			return raw, io.ErrUnexpectedEOF
		},
	}
	if _, err := dialer.DialOrdinary(context.Background(), testNode(2)); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("raw dial error = %v", err)
	}
	raw.mu.Lock()
	closed := raw.closed
	raw.mu.Unlock()
	if !closed {
		t.Fatal("raw connection was not closed after dial error")
	}
}

func TestFrameBufferPoolReslicesWithoutClearingAndDropsOversized(t *testing.T) {
	pool := frameBufferPool{retain: DefaultRetainedFrameBytes}
	buffer := &pooledFrameBuffer{
		bytes:  make([]byte, FrameHeaderBytes, DefaultRetainedFrameBytes),
		record: []byte{1},
		framed: true,
		shard:  2,
		next:   &pooledFrameBuffer{},
	}
	for index := range buffer.bytes {
		buffer.bytes[index] = 0xff
	}
	retained := buffer.bytes[:cap(buffer.bytes)]
	retained[len(retained)-1] = 0x7f
	pool.put(buffer)

	if buffer.record != nil || buffer.next != nil || buffer.framed || buffer.shard != 0 {
		t.Fatal("returned buffer retained a record or queue state")
	}
	if len(buffer.bytes) != 0 || cap(buffer.bytes) != DefaultRetainedFrameBytes {
		t.Fatalf("retained len=%d cap=%d, want 0/%d", len(buffer.bytes), cap(buffer.bytes), DefaultRetainedFrameBytes)
	}
	if buffer.bytes[:cap(buffer.bytes)][0] != 0xff || buffer.bytes[:cap(buffer.bytes)][DefaultRetainedFrameBytes-1] != 0x7f {
		t.Fatal("put unexpectedly cleared pure non-pointer frame bytes")
	}

	oversized := &pooledFrameBuffer{
		bytes: make([]byte, DefaultRetainedFrameBytes+1),
	}
	pool.put(oversized)
	if oversized.bytes != nil {
		t.Fatalf("oversized buffer was retained with cap=%d", cap(oversized.bytes))
	}
}

func TestDecodeInboundPopulatesExactPayloadBytes(t *testing.T) {
	group := testGroup(121)
	sender, receiver, from, to := frameTestRegistries(t, 3, group)
	identity := testPeerIdentity(receiver, sender.LocalNode())

	// Ordinary heartbeat and append frames carry exact MeasureOrdinaryMessage size.
	for _, msgType := range []pb.MessageType{pb.MsgHeartbeat, pb.MsgApp} {
		message := frameTestMessage(msgType, from, to)
		frame := frameTestEncode(t, sender, group, message)
		inbound, err := receiver.DecodeInbound(identity, frame)
		if err != nil {
			t.Fatalf("%s DecodeInbound: %v", msgType, err)
		}
		want, err := raftmember.MeasureOrdinaryMessage(inbound.Message)
		if err != nil {
			t.Fatalf("%s MeasureOrdinaryMessage: %v", msgType, err)
		}
		if inbound.PayloadBytes() != want || want <= 0 {
			t.Fatalf("%s PayloadBytes = %d, want %d", msgType, inbound.PayloadBytes(), want)
		}
	}

	// Stripping a committed prefix updates PayloadBytes to match the stripped message.
	replayGroup := testGroup(122)
	const replayVersion = 10
	replayMembers := []Member{
		{Group: replayGroup, ReplicaSetVersion: replayVersion, MemberID: 11, Node: testNode(1), Role: MemberVoter},
		{Group: replayGroup, ReplicaSetVersion: replayVersion, MemberID: 12, Node: testNode(2), Role: MemberVoter},
		{Group: replayGroup, ReplicaSetVersion: replayVersion, MemberID: 13, Node: testNode(3), Role: MemberVoter},
	}
	replayReceiver, err := NewStaticRegistry(testNode(1), replayMembers, Limits{MaxGroups: 1, MaxMembers: 3})
	if err != nil {
		t.Fatalf("NewStaticRegistry receiver: %v", err)
	}
	replaySender, err := NewStaticRegistry(testNode(3), replayMembers, Limits{MaxGroups: 1, MaxMembers: 3})
	if err != nil {
		t.Fatalf("NewStaticRegistry sender: %v", err)
	}
	if err := replayReceiver.PublishCommittedAuthorityWithReplay(
		replayGroup, replayVersion, &pb.ConfState{Voters: []uint64{11, 12, 13}}, nonComparableConfigurationReplay{},
	); err != nil {
		t.Fatalf("PublishCommittedAuthorityWithReplay: %v", err)
	}
	app := frameTestMessage(pb.MsgApp, 13, 11)
	app.Index = frameU64(5)
	app.Entries = []*pb.Entry{{
		Type: pb.EntryNormal.Enum(), Term: frameU64(5), Index: frameU64(6),
		Data: bytes.Repeat([]byte("z"), 256),
	}}
	appFrame := frameTestEncode(t, replaySender, replayGroup, app)
	stripped, err := replayReceiver.DecodeInbound(testPeerIdentity(replayReceiver, replaySender.LocalNode()), appFrame)
	if err != nil {
		t.Fatalf("stripped DecodeInbound: %v", err)
	}
	if len(stripped.Message.GetEntries()) != 0 {
		t.Fatalf("expected committed prefix entries to be stripped, got %d", len(stripped.Message.GetEntries()))
	}
	wantStripped, err := raftmember.MeasureOrdinaryMessage(stripped.Message)
	if err != nil {
		t.Fatalf("stripped MeasureOrdinaryMessage: %v", err)
	}
	if stripped.PayloadBytes() != wantStripped {
		t.Fatalf("stripped PayloadBytes = %d, want %d", stripped.PayloadBytes(), wantStripped)
	}

	// Authority frame carries CanonicalMessageBytes.
	authorityMsg := readAuthorityFrameMessage(group, raftauthority.MessageRequest, from, to)
	authorityFrame, _, err := sender.EncodeOutbound(nil, raftmember.OutboundMessage{
		Group: group, From: from, To: to, Authority: &authorityMsg,
	})
	if err != nil {
		t.Fatalf("EncodeOutbound authority: %v", err)
	}
	authorityInbound, err := receiver.DecodeInbound(identity, authorityFrame)
	if err != nil {
		t.Fatalf("DecodeInbound authority: %v", err)
	}
	if authorityInbound.PayloadBytes() != raftauthority.CanonicalMessageBytes {
		t.Fatalf("authority PayloadBytes = %d, want %d", authorityInbound.PayloadBytes(), raftauthority.CanonicalMessageBytes)
	}

	// Ping frame carries PingPayloadBytes.
	pingFrame, err := AppendPing(nil, testBootIncarnation)
	if err != nil {
		t.Fatalf("AppendPing: %v", err)
	}
	pingInbound, err := receiver.DecodeInbound(identity, pingFrame)
	if err != nil {
		t.Fatalf("DecodeInbound ping: %v", err)
	}
	if pingInbound.PayloadBytes() != PingPayloadBytes {
		t.Fatalf("ping PayloadBytes = %d, want %d", pingInbound.PayloadBytes(), PingPayloadBytes)
	}
}

func TestOrdinaryReceiverAsyncDispatchConcurrentBufferPoolReuseNoRace(t *testing.T) {
	group := testGroup(123)
	sender, registry, from, to := frameTestRegistries(t, 3, group)
	identity := testPeerIdentity(registry, sender.LocalNode())

	const streams = 4
	const framesPerStream = 64
	streamPayloads := make([][]byte, streams)
	for s := range streams {
		stream := append(make([]byte, 0, 64<<10), helloStreamRecord(t)...)
		for i := range framesPerStream {
			var frame []byte
			if i%3 == 0 {
				msg := frameTestMessage(pb.MsgApp, from, to)
				msg.Index = frameU64(uint64(s*1000 + i + 1))
				msg.Context = nil
				fill := byte((s*31 + i) | 1)
				size := 64 + (i%8)*1024
				msg.Entries = []*pb.Entry{{
					Type:  pb.EntryNormal.Enum(),
					Term:  frameU64(5),
					Index: frameU64(uint64(s*1000 + i + 2)),
					Data:  bytes.Repeat([]byte{fill}, size),
				}}
				frame = frameTestEncode(t, sender, group, msg)
			} else if i%3 == 1 {
				msg := frameTestMessage(pb.MsgHeartbeat, from, to)
				msg.Index = frameU64(uint64(s*1000 + i + 1))
				msg.Context = bytes.Repeat([]byte{byte((s*17 + i) | 1)}, 16)
				frame = frameTestEncode(t, sender, group, msg)
			} else {
				auth := readAuthorityFrameMessage(group, raftauthority.MessageRequest, from, to)
				auth.Request.Nonce = uint64(s*1000 + i + 1)
				var err error
				frame, _, err = sender.EncodeOutbound(nil, raftmember.OutboundMessage{
					Group: group, From: from, To: to, Authority: &auth,
				})
				if err != nil {
					t.Fatalf("EncodeOutbound authority: %v", err)
				}
			}
			var err error
			stream, err = appendStreamRecord(stream, frame)
			if err != nil {
				t.Fatalf("appendStreamRecord: %v", err)
			}
		}
		streamPayloads[s] = stream
	}

	queue := make(chan Inbound, streams*framesPerStream)
	receiver, err := NewOrdinaryReceiver(OrdinaryReceiverOptions{
		Registry:           registry,
		ReadDeadline:       func() time.Time { return time.Now().Add(time.Minute) },
		RetainedFrameBytes: DefaultRetainedFrameBytes,
		Handle: func(_ context.Context, inbound Inbound) error {
			if inbound.Ping != 0 {
				return nil
			}
			// Non-blocking handoff to async consumers while Serve immediately
			// recycles its frame buffer into receiver.frames.
			queue <- inbound
			return nil
		},
	})
	if err != nil {
		t.Fatalf("NewOrdinaryReceiver: %v", err)
	}

	var consumers sync.WaitGroup
	var verified atomic.Uint64
	consumerErr := make(chan error, streams)
	for range streams {
		consumers.Add(1)
		go func() {
			defer consumers.Done()
			for inbound := range queue {
				if inbound.Message != nil {
					if inbound.PayloadBytes() <= 0 {
						consumerErr <- errors.New("missing measured PayloadBytes")
						return
					}
					idx := int(inbound.Message.GetIndex()) - 1
					s, i := idx/1000, idx%1000
					if inbound.Message.GetType() == pb.MsgApp {
						fill := byte((s*31 + i) | 1)
						wantLen := 64 + (i%8)*1024
						data := inbound.Message.GetEntries()[0].GetData()
						if len(data) != wantLen {
							consumerErr <- errors.New("corrupted entry length")
							return
						}
						for _, b := range data {
							if b != fill {
								consumerErr <- errors.New("buffer aliasing corrupted entry payload")
								return
							}
						}
						// Mutate received slice in consumer to catch any aliasing with frame pool under -race.
						data[0] ^= 0xff
					} else {
						fill := byte((s*17 + i) | 1)
						ctxBytes := inbound.Message.GetContext()
						if len(ctxBytes) != 16 {
							consumerErr <- errors.New("corrupted context length")
							return
						}
						for _, b := range ctxBytes {
							if b != fill {
								consumerErr <- errors.New("buffer aliasing corrupted context payload")
								return
							}
						}
						ctxBytes[0] ^= 0xff
					}
				} else if inbound.Authority != nil {
					if inbound.PayloadBytes() != raftauthority.CanonicalMessageBytes {
						consumerErr <- errors.New("bad authority PayloadBytes")
						return
					}
					if inbound.Authority.Request.Nonce == 0 {
						consumerErr <- errors.New("zero authority nonce")
						return
					}
				}
				verified.Add(1)
			}
		}()
	}

	var producers sync.WaitGroup
	producerErr := make(chan error, streams)
	for s := range streams {
		producers.Add(1)
		go func(payload []byte) {
			defer producers.Done()
			conn := newStreamTestConnection(identity, payload)
			if serveErr := receiver.Serve(context.Background(), conn); serveErr != nil {
				producerErr <- serveErr
			}
		}(streamPayloads[s])
	}
	producers.Wait()
	close(queue)
	consumers.Wait()

	select {
	case err := <-producerErr:
		t.Fatalf("Serve failed: %v", err)
	case err := <-consumerErr:
		t.Fatalf("consumer verification failed: %v", err)
	default:
	}
	if got, want := verified.Load(), uint64(streams*framesPerStream); got != want {
		t.Fatalf("verified = %d, want %d", got, want)
	}
}

func newStreamTestReceiver(
	t testing.TB,
	registry *StaticRegistry,
	handler InboundHandler,
) *OrdinaryReceiver {
	t.Helper()
	receiver, err := NewOrdinaryReceiver(OrdinaryReceiverOptions{
		Registry: registry,
		ReadDeadline: func() time.Time {
			return time.Now().Add(time.Minute)
		},
		Handle: handler,
	})
	if err != nil {
		t.Fatal(err)
	}
	return receiver
}

type streamTestConnection struct {
	identity  PeerIdentity
	keyDigest [sha256.Size]byte
	class     TrafficClass
	reader    *bytes.Reader
	maxRead   int

	mu        sync.Mutex
	closed    bool
	deadlines int
}

func newStreamTestConnection(identity PeerIdentity, stream []byte) *streamTestConnection {
	return &streamTestConnection{
		identity: identity, class: TrafficOrdinary,
		reader: bytes.NewReader(bytes.Clone(stream)),
	}
}

func (connection *streamTestConnection) PeerIdentity() PeerIdentity {
	return connection.identity
}
func (connection *streamTestConnection) PeerKeyDigest() [sha256.Size]byte {
	return connection.keyDigest
}
func (connection *streamTestConnection) TrafficClass() TrafficClass {
	return connection.class
}
func (connection *streamTestConnection) Read(buffer []byte) (int, error) {
	if connection.maxRead > 0 && len(buffer) > connection.maxRead {
		buffer = buffer[:connection.maxRead]
	}
	return connection.reader.Read(buffer)
}
func (connection *streamTestConnection) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }
func (connection *streamTestConnection) Close() error {
	connection.mu.Lock()
	connection.closed = true
	connection.mu.Unlock()
	return nil
}
func (connection *streamTestConnection) LocalAddr() net.Addr         { return transportTestAddr("local") }
func (connection *streamTestConnection) RemoteAddr() net.Addr        { return transportTestAddr("remote") }
func (connection *streamTestConnection) SetDeadline(time.Time) error { return nil }
func (connection *streamTestConnection) SetReadDeadline(time.Time) error {
	connection.mu.Lock()
	connection.deadlines++
	connection.mu.Unlock()
	return nil
}
func (connection *streamTestConnection) SetWriteDeadline(time.Time) error { return nil }

type streamAuthenticatedConnection struct {
	net.Conn
	identity PeerIdentity
	class    TrafficClass
}

func (connection *streamAuthenticatedConnection) PeerIdentity() PeerIdentity {
	return connection.identity
}
func (connection *streamAuthenticatedConnection) PeerKeyDigest() [sha256.Size]byte {
	return [sha256.Size]byte{}
}
func (connection *streamAuthenticatedConnection) TrafficClass() TrafficClass {
	return connection.class
}

type zeroProgressWriter struct{}

func (zeroProgressWriter) Write([]byte) (int, error) { return 0, nil }

type shortStreamWriter struct {
	buffer  bytes.Buffer
	maximum int
	calls   int
}

func (writer *shortStreamWriter) Write(buffer []byte) (int, error) {
	writer.calls++
	if len(buffer) > writer.maximum {
		buffer = buffer[:writer.maximum]
	}
	return writer.buffer.Write(buffer)
}

func TestOrdinaryReceiverOnPeerDisconnectFiresOnPeerCloseAndSkipsLocalCancel(t *testing.T) {
	group := testGroup(119)
	sender, registry, _, _ := frameTestRegistries(t, 2, group)
	senderIdentity := testPeerIdentity(registry, sender.LocalNode())
	var disconnected []NodeID
	receiver, err := NewOrdinaryReceiver(OrdinaryReceiverOptions{
		Registry:     registry,
		ReadDeadline: func() time.Time { return time.Now().Add(time.Second) },
		Handle:       func(context.Context, Inbound) error { return nil },
		OnPeerDisconnect: func(node NodeID) {
			disconnected = append(disconnected, node)
		},
	})
	if err != nil {
		t.Fatalf("NewOrdinaryReceiver: %v", err)
	}

	// Clean EOF from peer while receiver ctx is live fires OnPeerDisconnect.
	eofConn := newStreamTestConnection(senderIdentity, nil)
	if err := receiver.Serve(context.Background(), eofConn); err != nil {
		t.Fatalf("Serve EOF: %v", err)
	}
	if len(disconnected) != 1 || disconnected[0] != senderIdentity.Node {
		t.Fatalf("disconnected=%v, want [%v]", disconnected, senderIdentity.Node)
	}

	// Local receiver context cancellation does NOT fire OnPeerDisconnect.
	disconnected = nil
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	cancelledConn := newStreamTestConnection(senderIdentity, nil)
	if err := receiver.Serve(ctx, cancelledConn); err == nil {
		t.Fatal("Serve with cancelled ctx unexpectedly returned nil")
	}
	if len(disconnected) != 0 {
		t.Fatalf("OnPeerDisconnect unexpectedly fired on local cancel: %v", disconnected)
	}
}

// Keep the stream open for all b.N heartbeats so connection setup, hello and
// shutdown costs are charged once. Bound the input buffer independently of b.N.
type heartbeatStream struct {
	*streamTestConnection
	record    []byte
	remaining int
}

func (s *heartbeatStream) Read(dst []byte) (int, error) {
	if s.reader.Len() == 0 && s.remaining > 0 {
		s.remaining--
		s.reader.Reset(s.record)
	}
	return s.reader.Read(dst)
}

func BenchmarkOrdinaryReceiverHeartbeat(b *testing.B) {
	group := testGroup(137)
	sender, registry, from, to := frameTestRegistries(b, 2, group)
	frame := frameTestEncode(b, sender, group, quiescenceTestHeartbeat(pb.MsgHeartbeat, from, to))
	record, err := appendStreamRecord(nil, frame)
	if err != nil {
		b.Fatal(err)
	}
	for _, name := range []string{"Owned", "Recycle"} {
		b.Run(name, func(b *testing.B) {
			connection := &heartbeatStream{newStreamTestConnection(testPeerIdentity(registry, sender.LocalNode()), helloStreamRecord(b)), record, b.N}
			count := 0
			deadline := time.Now().Add(time.Hour)
			receiver, err := NewOrdinaryReceiver(OrdinaryReceiverOptions{
				Registry: registry, RecycleHeartbeats: name == "Recycle", ReadDeadline: func() time.Time { return deadline },
				Handle: func(_ context.Context, in Inbound) error {
					if in.Ping != 0 {
						return nil
					}
					count++
					if release := in.HeartbeatRelease(); release != nil {
						release()
					}
					return nil
				},
			})
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.SetBytes(int64(len(record)))
			b.ResetTimer()
			if err := receiver.Serve(b.Context(), connection); err != nil || count != b.N {
				b.Fatal(count, err)
			}
		})
	}
}
