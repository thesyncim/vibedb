package rafttransport

import (
	"bytes"
	"context"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/raftmember"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func TestCanonicalOrdinaryProtobufParity(t *testing.T) {
	group := testGroup(181)
	sender, receiver, from, to := frameTestRegistries(t, 3, group)
	identity := testPeerIdentity(receiver, sender.LocalNode())

	u64 := func(v uint64) *uint64 { return &v }
	boolPtr := func(v bool) *bool { return &v }
	msgTypePtr := func(v pb.MessageType) *pb.MessageType { return &v }
	entryTypePtr := func(v pb.EntryType) *pb.EntryType { return &v }

	cases := []struct {
		name string
		msg  *pb.Message
	}{
		{
			name: "heartbeat_nil_context",
			msg: &pb.Message{
				Type: msgTypePtr(pb.MsgHeartbeat),
				To:   u64(to), From: u64(from),
				Term: u64(9), Commit: u64(42),
			},
		},
		{
			name: "heartbeat_non_nil_empty_context",
			msg: &pb.Message{
				Type: msgTypePtr(pb.MsgHeartbeat),
				To:   u64(to), From: u64(from),
				Term: u64(9), Commit: u64(42),
				Context: []byte{},
			},
		},
		{
			name: "heartbeat_marked_context",
			msg: &pb.Message{
				Type: msgTypePtr(pb.MsgHeartbeat),
				To:   u64(to), From: u64(from),
				Term: u64(11), Commit: u64(100),
				Context: []byte("read-barrier-token-0123456789abcdef"),
			},
		},
		{
			name: "heartbeat_resp_reject_false_present",
			msg: &pb.Message{
				Type: msgTypePtr(pb.MsgHeartbeatResp),
				To:   u64(to), From: u64(from),
				Term: u64(11), Reject: boolPtr(false),
				Context: []byte("token"),
			},
		},
		{
			name: "app_resp_reject_true_hint",
			msg: &pb.Message{
				Type: msgTypePtr(pb.MsgAppResp),
				To:   u64(to), From: u64(from),
				Term: u64(12), Index: u64(77),
				Reject: boolPtr(true), RejectHint: u64(55),
			},
		},
		{
			name: "vote_and_prevote",
			msg: &pb.Message{
				Type: msgTypePtr(pb.MsgPreVote),
				To:   u64(to), From: u64(from),
				Term: u64(13), LogTerm: u64(12), Index: u64(900),
			},
		},
		{
			name: "timeout_now",
			msg: &pb.Message{
				Type: msgTypePtr(pb.MsgTimeoutNow),
				To:   u64(to), From: u64(from),
				Term: u64(14),
			},
		},
		{
			name: "app_multi_entry_nil_empty_and_payload",
			msg: &pb.Message{
				Type: msgTypePtr(pb.MsgApp),
				To:   u64(to), From: u64(from),
				Term: u64(15), LogTerm: u64(15), Index: u64(200), Commit: u64(199),
				Entries: []*pb.Entry{
					{Term: u64(15), Index: u64(201), Type: entryTypePtr(pb.EntryNormal)},
					{Term: u64(15), Index: u64(202), Type: entryTypePtr(pb.EntryNormal), Data: []byte{}},
					{Term: u64(15), Index: u64(203), Type: entryTypePtr(pb.EntryNormal), Data: []byte("ordinary-payload-bytes")},
					{Term: u64(15), Index: u64(204), Type: entryTypePtr(pb.EntryNormal), Data: []byte{1, 2, 3, 4}},
				},
			},
		},
	}

	var slab InboundDecodeSlab
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			wantPayload, err := (proto.MarshalOptions{Deterministic: true}).Marshal(tc.msg)
			if err != nil {
				t.Fatalf("proto.Marshal: %v", err)
			}
			frame, _, err := sender.EncodeOutbound(nil, raftmember.OutboundMessage{
				Group: group, From: from, To: to, Message: tc.msg,
			})
			if err != nil {
				t.Fatalf("EncodeOutbound: %v", err)
			}
			gotPayload := frame[FrameHeaderBytes:]
			if !bytes.Equal(gotPayload, wantPayload) {
				t.Fatalf("canonical payload mismatch:\n got=%x\nwant=%x", gotPayload, wantPayload)
			}

			// Verify owned DecodeInbound parity.
			inbound, err := receiver.DecodeInbound(identity, frame)
			if err != nil {
				t.Fatalf("DecodeInbound: %v", err)
			}
			if !proto.Equal(inbound.Message, tc.msg) {
				t.Fatalf("DecodeInbound message mismatch: got=%v want=%v", inbound.Message, tc.msg)
			}
			if (inbound.Message.Context == nil) != (tc.msg.Context == nil) {
				t.Fatalf("DecodeInbound Context nil-ness mismatch: gotNil=%t wantNil=%t",
					inbound.Message.Context == nil, tc.msg.Context == nil)
			}
			if inbound.PayloadBytes() != len(wantPayload) {
				t.Fatalf("DecodeInbound PayloadBytes = %d, want %d", inbound.PayloadBytes(), len(wantPayload))
			}

			// Verify zero-alloc DecodeInboundInto parity.
			slab.Reset()
			inboundInto, err := receiver.DecodeInboundInto(identity, frame, &slab)
			if err != nil {
				t.Fatalf("DecodeInboundInto: %v", err)
			}
			if !proto.Equal(inboundInto.Message, tc.msg) {
				t.Fatalf("DecodeInboundInto message mismatch: got=%v want=%v", inboundInto.Message, tc.msg)
			}
			if (inboundInto.Message.Context == nil) != (tc.msg.Context == nil) {
				t.Fatalf("DecodeInboundInto Context nil-ness mismatch: gotNil=%t wantNil=%t",
					inboundInto.Message.Context == nil, tc.msg.Context == nil)
			}
			for i := range tc.msg.Entries {
				if (inboundInto.Message.Entries[i].Data == nil) != (tc.msg.Entries[i].Data == nil) {
					t.Fatalf("entry %d Data nil-ness mismatch: gotNil=%t wantNil=%t",
						i, inboundInto.Message.Entries[i].Data == nil, tc.msg.Entries[i].Data == nil)
				}
			}
		})
	}
}

func TestDecodeInboundIntoZeroAlloc(t *testing.T) {
	group := testGroup(182)
	sender, receiver, from, to := frameTestRegistries(t, 3, group)
	identity := testPeerIdentity(receiver, sender.LocalNode())

	hbFrame, _, err := sender.EncodeOutbound(nil, raftmember.OutboundMessage{
		Group: group, From: from, To: to,
		Message: frameTestMessage(pb.MsgHeartbeat, from, to),
	})
	if err != nil {
		t.Fatal(err)
	}
	marked := frameTestMessage(pb.MsgHeartbeat, from, to)
	marked.Context = []byte("marked-read-index-barrier-ctx")
	markedFrame, _, err := sender.EncodeOutbound(nil, raftmember.OutboundMessage{
		Group: group, From: from, To: to, Message: marked,
	})
	if err != nil {
		t.Fatal(err)
	}
	appMsg := frameTestMessage(pb.MsgApp, from, to)
	entryTerm := appMsg.GetTerm()
	baseIdx := appMsg.GetIndex()
	entryType := pb.EntryNormal
	appMsg.Entries = make([]*pb.Entry, 4)
	for i := range appMsg.Entries {
		idx := baseIdx + uint64(1+i)
		appMsg.Entries[i] = &pb.Entry{
			Term:  &entryTerm,
			Index: &idx,
			Type:  &entryType,
			Data:  bytes.Repeat([]byte{byte('a' + i)}, 128),
		}
	}
	appFrame, _, err := sender.EncodeOutbound(nil, raftmember.OutboundMessage{
		Group: group, From: from, To: to, Message: appMsg,
	})
	if err != nil {
		t.Fatal(err)
	}
	pingFrame, err := AppendPing(nil, 42)
	if err != nil {
		t.Fatal(err)
	}
	authMsg := readAuthorityFrameMessage(group, raftauthority.MessageGrant, from, to)
	authFrame, _, err := sender.EncodeOutbound(nil, raftmember.OutboundMessage{
		Group: group, From: from, To: to, Authority: &authMsg,
	})
	if err != nil {
		t.Fatal(err)
	}

	var slab InboundDecodeSlab
	for _, tc := range []struct {
		name  string
		frame []byte
	}{
		{name: "heartbeat", frame: hbFrame},
		{name: "marked_heartbeat", frame: markedFrame},
		{name: "append_4_entries", frame: appFrame},
		{name: "ping", frame: pingFrame},
		{name: "authority", frame: authFrame},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Warm slab backing arrays once.
			if _, err := receiver.DecodeInboundInto(identity, tc.frame, &slab); err != nil {
				t.Fatalf("warmup DecodeInboundInto: %v", err)
			}
			allocs := testing.AllocsPerRun(1000, func() {
				var decErr error
				allocationInboundSink, decErr = receiver.DecodeInboundInto(identity, tc.frame, &slab)
				if decErr != nil {
					panic(decErr)
				}
			})
			if allocs != 0 {
				t.Fatalf("DecodeInboundInto(%s) allocs/op = %.1f, want 0", tc.name, allocs)
			}
		})
	}
}

func BenchmarkDecodeInboundInto(b *testing.B) {
	group := testGroup(183)
	sender, receiver, from, to := frameTestRegistries(b, 3, group)
	identity := testPeerIdentity(receiver, sender.LocalNode())

	hbFrame, _, err := sender.EncodeOutbound(nil, raftmember.OutboundMessage{
		Group: group, From: from, To: to,
		Message: frameTestMessage(pb.MsgHeartbeat, from, to),
	})
	if err != nil {
		b.Fatal(err)
	}
	marked := frameTestMessage(pb.MsgHeartbeat, from, to)
	marked.Context = []byte("marked-read-index-barrier-ctx")
	markedFrame, _, err := sender.EncodeOutbound(nil, raftmember.OutboundMessage{
		Group: group, From: from, To: to, Message: marked,
	})
	if err != nil {
		b.Fatal(err)
	}
	appMsg := frameTestMessage(pb.MsgApp, from, to)
	entryTerm := appMsg.GetTerm()
	baseIdx := appMsg.GetIndex()
	entryType := pb.EntryNormal
	appMsg.Entries = make([]*pb.Entry, 4)
	for i := range appMsg.Entries {
		idx := baseIdx + uint64(1+i)
		appMsg.Entries[i] = &pb.Entry{
			Term:  &entryTerm,
			Index: &idx,
			Type:  &entryType,
			Data:  bytes.Repeat([]byte{byte('a' + i)}, 128),
		}
	}
	appFrame, _, err := sender.EncodeOutbound(nil, raftmember.OutboundMessage{
		Group: group, From: from, To: to, Message: appMsg,
	})
	if err != nil {
		b.Fatal(err)
	}

	for _, tc := range []struct {
		name  string
		frame []byte
	}{
		{name: "Heartbeat", frame: hbFrame},
		{name: "MarkedHeartbeat", frame: markedFrame},
		{name: "AppendEntries4", frame: appFrame},
	} {
		b.Run(tc.name, func(b *testing.B) {
			var slab InboundDecodeSlab
			if _, err := receiver.DecodeInboundInto(identity, tc.frame, &slab); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				var decErr error
				allocationInboundSink, decErr = receiver.DecodeInboundInto(identity, tc.frame, &slab)
				if decErr != nil {
					b.Fatal(decErr)
				}
			}
		})
	}
}

func TestInboundDecodeSlabAndFramePoolBoundedRetention(t *testing.T) {
	group := testGroup(184)
	sender, receiver, from, to := frameTestRegistries(t, 3, group)
	identity := testPeerIdentity(receiver, sender.LocalNode())

	// Oversized append: 128 entries (> 64 retain cap) totaling 128 KiB (> 64 KiB
	// retain cap), plus a marked heartbeat with oversized context (> 1 KiB cap).
	bigMsg := frameTestMessage(pb.MsgApp, from, to)
	entryTerm := bigMsg.GetTerm()
	baseIdx := bigMsg.GetIndex()
	entryType := pb.EntryNormal
	bigMsg.Entries = make([]*pb.Entry, 128)
	for i := range bigMsg.Entries {
		idx := baseIdx + uint64(1+i)
		bigMsg.Entries[i] = &pb.Entry{
			Term:  &entryTerm,
			Index: &idx,
			Type:  &entryType,
			Data:  bytes.Repeat([]byte{'x'}, 1024),
		}
	}
	bigFrame, _, err := sender.EncodeOutbound(nil, raftmember.OutboundMessage{
		Group: group, From: from, To: to, Message: bigMsg,
	})
	if err != nil {
		t.Fatalf("EncodeOutbound big: %v", err)
	}

	var slab InboundDecodeSlab
	got, err := receiver.DecodeInboundInto(identity, bigFrame, &slab)
	if err != nil {
		t.Fatalf("DecodeInboundInto big: %v", err)
	}
	if len(got.Message.Entries) != 128 {
		t.Fatalf("entries = %d, want 128", len(got.Message.Entries))
	}

	// Oversized contextOverflow (> maxRetainedSlabContextBytes) must also be released on Reset.
	slab.contextOverflow = make([]byte, maxRetainedSlabContextBytes*2)

	// Reset must release oversized backing arrays rather than pinning them.
	slab.Reset()
	if cap(slab.entries) > maxRetainedSlabEntries {
		t.Fatalf("slab.entries cap = %d, want <= %d", cap(slab.entries), maxRetainedSlabEntries)
	}
	if cap(slab.entryPtrs) > maxRetainedSlabEntries {
		t.Fatalf("slab.entryPtrs cap = %d, want <= %d", cap(slab.entryPtrs), maxRetainedSlabEntries)
	}
	if cap(slab.entryData) > maxRetainedSlabDataBytes {
		t.Fatalf("slab.entryData cap = %d, want <= %d", cap(slab.entryData), maxRetainedSlabDataBytes)
	}
	if cap(slab.contextOverflow) > maxRetainedSlabContextBytes {
		t.Fatalf("slab.contextOverflow cap = %d, want <= %d", cap(slab.contextOverflow), maxRetainedSlabContextBytes)
	}

	// frameBufferPool must drop buffers exceeding retain cap on put.
	pool := frameBufferPool{retain: DefaultRetainedFrameBytes}
	bigBuf := pool.get(DefaultRetainedFrameBytes * 4)
	if len(bigBuf.bytes) != DefaultRetainedFrameBytes*4 {
		t.Fatalf("bigBuf len = %d, want %d", len(bigBuf.bytes), DefaultRetainedFrameBytes*4)
	}
	pool.put(bigBuf)
	if bigBuf.bytes != nil {
		t.Fatalf("oversized frameBufferPool entry retained cap=%d after put", cap(bigBuf.bytes))
	}
	smallBuf := pool.get(128)
	if cap(smallBuf.bytes) > DefaultRetainedFrameBytes || cap(smallBuf.bytes) < 256 {
		t.Fatalf("smallBuf cap = %d, want in [256, %d]", cap(smallBuf.bytes), DefaultRetainedFrameBytes)
	}
	pool.put(smallBuf)
}

func TestOrdinaryTransportOverloadSlowPeerIsolationAndReconnectZeroLeaks(t *testing.T) {
	fixture := newTransportTestFixture(t)
	peerA := fixture.remote[0].Node
	peerB := fixture.remote[1].Node

	var (
		mu         sync.Mutex
		peerAConn1 *transportTestConnection
		peerADials atomic.Int32
		peerBConn  *transportTestConnection
		gateA      = make(chan struct{})
	)
	dialer := ordinaryDialFunc(func(_ context.Context, node NodeID) (PeerConnection, error) {
		conn := newTransportTestConnection(fixture.registry, node)
		mu.Lock()
		defer mu.Unlock()
		if node == peerA {
			if peerADials.Add(1) == 1 {
				// First connection stalls on data writes (after hello).
				conn.writeGate = gateA
				peerAConn1 = conn
			}
		} else if node == peerB {
			peerBConn = conn
		}
		return conn, nil
	})
	opts := transportTestOptions(fixture, dialer)
	opts.Queue.PerPeerFrames = 4
	opts.Queue.GlobalFrames = 16
	opts.Backoff = func(uint32) time.Duration { return time.Millisecond }
	opts.MaxReconnectDelay = 10 * time.Millisecond

	transport, err := NewOrdinaryTransport(opts)
	if err != nil {
		t.Fatal(err)
	}

	baseGoroutines := runtime.NumGoroutine()
	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- transport.Run(ctx) }()
	<-transport.Started()

	// Stall peer A's write after it connects, then fill peer A's queue until
	// ErrBackpressure fast-fails.
	if err := transport.Send(fixture.outbound(0, 1)); err != nil {
		t.Fatalf("initial peer A send: %v", err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		mu.Lock()
		connected := peerAConn1 != nil
		mu.Unlock()
		if connected {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for peer A initial dial")
		}
		time.Sleep(time.Millisecond)
	}
	// Saturate peer A's bounded queue; must return ErrBackpressure without blocking.
	sawBackpressure := false
	for i := uint64(2); i <= 16; i++ {
		if sendErr := transport.Send(fixture.outbound(0, i)); errors.Is(sendErr, ErrBackpressure) {
			sawBackpressure = true
			break
		} else if sendErr != nil {
			t.Fatalf("unexpected peer A send err: %v", sendErr)
		}
	}
	if !sawBackpressure {
		t.Fatal("expected ErrBackpressure on stalled peer A")
	}

	// Healthy sibling peer B must remain completely unblocked while peer A is stalled.
	for i := uint64(1); i <= 20; i++ {
		if sendErr := transport.Send(fixture.outbound(1, i)); sendErr != nil {
			t.Fatalf("healthy peer B send %d failed while peer A overloaded: %v", i, sendErr)
		}
		waitPeerB := time.Now().Add(2 * time.Second)
		for {
			stats, statsErr := transport.Stats(peerB)
			if statsErr != nil {
				t.Fatal(statsErr)
			}
			if stats.SentFrames >= i {
				break
			}
			if time.Now().After(waitPeerB) {
				t.Fatalf("healthy peer B stalled at sent=%d want=%d", stats.SentFrames, i)
			}
			time.Sleep(time.Millisecond)
		}
	}

	// Simulate half-open drop of peer A's stalled connection; transport must tear
	// down cleanly, reconnect on a fresh dial, and drain queued frames.
	mu.Lock()
	conn1 := peerAConn1
	mu.Unlock()
	_ = conn1.Close()

	waitReconnect := time.Now().Add(3 * time.Second)
	for {
		stats, statsErr := transport.Stats(peerA)
		if statsErr != nil {
			t.Fatal(statsErr)
		}
		if peerADials.Load() >= 2 && stats.SentFrames >= 4 && stats.QueuedFrames == 0 {
			break
		}
		if time.Now().After(waitReconnect) {
			t.Fatalf("peer A did not recover after reconnect: dials=%d stats=%+v", peerADials.Load(), stats)
		}
		time.Sleep(2 * time.Millisecond)
	}

	cancel()
	select {
	case <-runDone:
	case <-time.After(3 * time.Second):
		t.Fatal("transport did not exit promptly on cancel")
	}
	_ = peerBConn

	// Allow runtime goroutines to settle and assert zero leaked peer workers/readers.
	settle := time.Now().Add(2 * time.Second)
	for runtime.NumGoroutine() > baseGoroutines+4 && time.Now().Before(settle) {
		runtime.Gosched()
		time.Sleep(5 * time.Millisecond)
	}
	if leaked := runtime.NumGoroutine() - baseGoroutines; leaked > 4 {
		t.Fatalf("goroutine count after shutdown grew by %d (base=%d now=%d)",
			leaked, baseGoroutines, runtime.NumGoroutine())
	}
}
