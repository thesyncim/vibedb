package raftservice

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	pb "go.etcd.io/raft/v3/raftpb"
)

type bestEffortTestHost struct {
	ownerHost

	mu             sync.Mutex
	adoptErr       error
	adoptAuthErr   error
	adopted        []*pb.Message
	adoptedAuth    []*raftauthority.Message
	adoptCh        chan *pb.Message
	adoptAuthCh    chan *raftauthority.Message
	blockRunOne    chan struct{}
	runOneEntered  chan struct{}
	runOneOnce     sync.Once
	validateEntry  func(*pb.Message) error
	validationErrs atomic.Int64
	campaigns      atomic.Uint64
}

func (h *bestEffortTestHost) AdoptMessage(_ raftmember.GroupKey, message *pb.Message) error {
	if h.validateEntry != nil {
		if err := h.validateEntry(message); err != nil {
			h.validationErrs.Add(1)
			return err
		}
	}
	h.mu.Lock()
	err := h.adoptErr
	if err == nil {
		h.adopted = append(h.adopted, message)
	}
	ch := h.adoptCh
	h.mu.Unlock()
	if err == nil && ch != nil {
		select {
		case ch <- message:
		default:
		}
	}
	return err
}

func (h *bestEffortTestHost) AdoptAuthenticatedAuthorityMessage(
	_ raftmember.GroupKey, _ uint64, message *raftauthority.Message,
) error {
	h.mu.Lock()
	err := h.adoptAuthErr
	if err == nil {
		copied := *message
		h.adoptedAuth = append(h.adoptedAuth, &copied)
	}
	ch := h.adoptAuthCh
	h.mu.Unlock()
	if err == nil && ch != nil {
		copied := *message
		select {
		case ch <- &copied:
		default:
		}
	}
	return err
}

func (h *bestEffortTestHost) PopOutbound() (raftmember.OutboundMessage, bool) {
	return raftmember.OutboundMessage{}, false
}

func (h *bestEffortTestHost) RunOne() (multiraft.Progress, bool, error) {
	if h.blockRunOne != nil {
		h.runOneOnce.Do(func() {
			if h.runOneEntered != nil {
				close(h.runOneEntered)
			}
		})
		<-h.blockRunOne
	}
	return multiraft.Progress{}, false, nil
}

func (h *bestEffortTestHost) RequestCampaign(raftmember.GroupKey) error {
	h.campaigns.Add(1)
	return nil
}

func (h *bestEffortTestHost) Status(raftmember.GroupKey) (raftmember.RuntimeStatus, error) {
	return raftmember.RuntimeStatus{MemberID: 2, LeaderID: 2, Term: 3}, nil
}

func (h *bestEffortTestHost) Publication(raftmember.GroupKey) (raftmodel.Publication, error) {
	return raftmodel.Publication{}, nil
}

func (h *bestEffortTestHost) Close() error { return nil }

func newBestEffortTestOwner(host ownerHost, group raftmember.GroupKey, limits Limits) *Owner {
	if limits.MaxIngressItems == 0 {
		limits.MaxIngressItems = 8
	}
	if limits.MaxIngressBytes == 0 {
		limits.MaxIngressBytes = 64 << 10
	}
	if limits.MaxPendingOutboundBytes == 0 {
		limits.MaxPendingOutboundBytes = 64 << 10
	}
	return &Owner{
		host:    host,
		groups:  []raftmember.GroupKey{group},
		ingress: make(chan ownerRequest, limits.MaxIngressItems),
		ready:   make(chan struct{}),
		done:    make(chan struct{}),
		limits:  limits,
	}
}

func bestEffortTestMessage(msgType pb.MessageType, from, to, term, index uint64) *pb.Message {
	msg := &pb.Message{
		Type: msgType.Enum(),
		From: peerServerU64(from),
		To:   peerServerU64(to),
		Term: peerServerU64(term),
	}
	if index != 0 {
		msg.Index = peerServerU64(index)
	}
	if msgType == pb.MsgApp {
		msg.LogTerm = peerServerU64(term)
		msg.Commit = peerServerU64(index)
	}
	return msg
}

func bestEffortTestAuthorityMessage(group raftmember.GroupKey, from uint64) *raftauthority.Message {
	return &raftauthority.Message{
		Kind: raftauthority.MessageRequest,
		Request: raftauthority.AuthorityRequest{
			Group: raftauthority.GroupIdentity{
				ClusterID:             group.ClusterID,
				ClusterIncarnation:    group.ClusterIncarnation,
				TopologyRecoveryEpoch: group.TopologyRecoveryEpoch,
				ShardIncarnation:      group.ShardIncarnation,
				GroupID:               group.GroupID,
			},
			Term:              3,
			Holder:            from,
			HolderIncarnation: 1,
			Config: raftauthority.ConfigIdentity{
				AppliedVersion: 1,
				Digest:         [32]byte{1},
			},
			PolicyVersion: 1,
			PolicyDigest:  [32]byte{2},
			Nonce:         7,
			StartAt:       10,
		},
	}
}

func appendTestStreamRecord(dst, frame []byte) []byte {
	dst = binary.BigEndian.AppendUint32(dst, uint32(len(frame)))
	return append(dst, frame...)
}

func waitBestEffortDropped(t *testing.T, ctx context.Context, get func() uint64, want uint64) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if get() >= want {
			return
		}
		if ctx.Err() != nil {
			t.Fatalf("context ended waiting for drops=%d (got %d): %v", want, get(), ctx.Err())
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("timed out waiting for drops >= %d, got %d", want, get())
}

// TestExecutionOwnersStalledLaneDoesNotBlockHealthySiblingOnSharedStream proves
// that a single stalled/full execution lane never head-of-line blocks inbound
// delivery to sibling lanes sharing the same peer OrdinaryReceiver mTLS stream,
// and overflowing the stalled lane drops cleanly without killing the stream.
func TestExecutionOwnersStalledLaneDoesNotBlockHealthySiblingOnSharedStream(t *testing.T) {
	groupStalled := peerServerTestGroup()
	groupHealthy := groupStalled
	groupHealthy.GroupID[0]++

	senderNode := peerServerTestNode(1)
	receiverNode := peerServerTestNode(2)
	members := []rafttransport.Member{
		{Group: groupStalled, ReplicaSetVersion: 1, MemberID: 1, Node: senderNode, Role: rafttransport.MemberVoter},
		{Group: groupStalled, ReplicaSetVersion: 1, MemberID: 2, Node: receiverNode, Role: rafttransport.MemberVoter},
		{Group: groupHealthy, ReplicaSetVersion: 1, MemberID: 1, Node: senderNode, Role: rafttransport.MemberVoter},
		{Group: groupHealthy, ReplicaSetVersion: 1, MemberID: 2, Node: receiverNode, Role: rafttransport.MemberVoter},
	}
	authority := newPeerServerTestAuthority(t)
	domain := rafttransport.TrustDomain{
		ClusterID:          groupStalled.ClusterID,
		ClusterIncarnation: groupStalled.ClusterIncarnation,
	}
	senderTLS := newPeerServerTestTLS(t, authority, rafttransport.PeerIdentity{TrustDomain: domain, Node: senderNode})
	receiverTLS := newPeerServerTestTLS(t, authority, rafttransport.PeerIdentity{TrustDomain: domain, Node: receiverNode})
	profiles := []*rafttransport.PeerTLS{senderTLS, receiverTLS}
	limits := rafttransport.Limits{MaxGroups: 4, MaxMembers: len(members)}
	senderRegistry := pinnedPeerTestRegistry(t, senderNode, members, limits, profiles)
	receiverRegistry := pinnedPeerTestRegistry(t, receiverNode, members, limits, profiles)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	// Lane 0 is stalled inside RunOne and has a tiny 2-item ingress queue.
	unblockStalled := make(chan struct{})
	stalledEntered := make(chan struct{})
	stalledHost := &bestEffortTestHost{
		adoptCh:       make(chan *pb.Message, 16),
		blockRunOne:   unblockStalled,
		runOneEntered: stalledEntered,
	}
	healthyHost := &bestEffortTestHost{
		adoptCh: make(chan *pb.Message, 32),
	}
	stalledOwner := newBestEffortTestOwner(stalledHost, groupStalled, Limits{
		MaxIngressItems: 2, MaxIngressBytes: 4096, MaxPendingOutboundBytes: 4096,
	})
	healthyOwner := newBestEffortTestOwner(healthyHost, groupHealthy, Limits{
		MaxIngressItems: 32, MaxIngressBytes: 64 << 10, MaxPendingOutboundBytes: 64 << 10,
	})

	owners := &ExecutionOwners{
		owners:  []*Owner{stalledOwner, healthyOwner},
		started: make(chan struct{}),
		done:    make(chan struct{}),
	}
	owners.state.Store(executionOwnersRunning)
	owners.byGroup.Store(newExecutionOwnerGroups([]executionOwnerEntry{
		{group: groupStalled, route: executionOwnerRoute{owner: stalledOwner}},
		{group: groupHealthy, route: executionOwnerRoute{owner: healthyOwner}},
	}))

	stalledDone := make(chan error, 1)
	healthyDone := make(chan error, 1)
	go func() { stalledDone <- stalledOwner.Run(ctx) }()
	go func() { healthyDone <- healthyOwner.Run(ctx) }()
	<-stalledOwner.Started()
	<-healthyOwner.Started()
	// Wait until Lane 0 is actively stalled inside RunOne.
	select {
	case <-stalledEntered:
	case <-ctx.Done():
		t.Fatal("stalled lane never entered RunOne")
	}

	deadline := func() time.Time { return time.Now().Add(5 * time.Second) }
	var disconnected atomic.Uint32
	receiver, err := rafttransport.NewOrdinaryReceiver(rafttransport.OrdinaryReceiverOptions{
		Registry:     receiverRegistry,
		ReadDeadline: deadline,
		Handle:       owners.TryInboundBestEffort,
		OnPeerDisconnect: func(rafttransport.NodeID) {
			disconnected.Add(1)
		},
	})
	if err != nil {
		t.Fatalf("NewOrdinaryReceiver: %v", err)
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	serveDone := make(chan error, 1)
	go func() {
		raw, acceptErr := listener.Accept()
		if acceptErr != nil {
			serveDone <- acceptErr
			return
		}
		serveDone <- receiver.ServeTLS(ctx, raw, receiverTLS, deadline)
	}()

	rawClient, err := (&net.Dialer{}).DialContext(ctx, "tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	clientConn, err := senderTLS.Client(ctx, rawClient, receiverNode, rafttransport.TrafficOrdinary, deadline)
	if err != nil {
		t.Fatal(err)
	}
	defer clientConn.Close()

	hello, err := rafttransport.AppendPing(nil, 1)
	if err != nil {
		t.Fatal(err)
	}
	wire := appendTestStreamRecord(nil, hello)

	// Send 8 frames to the stalled lane (cap=2, 75% best-effort ceiling=1 -> at least 7 dropped immediately)
	// interleaved with 8 heartbeats/votes to the healthy sibling lane on the SAME stream.
	const stalledCount = 8
	const healthyCount = 8
	for i := range stalledCount {
		stalledFrame, _, encodeErr := senderRegistry.EncodeOutbound(nil, raftmember.OutboundMessage{
			Group:   groupStalled,
			From:    1,
			To:      2,
			Message: bestEffortTestMessage(pb.MsgHeartbeat, 1, 2, 3, uint64(100+i)),
		})
		if encodeErr != nil {
			t.Fatal(encodeErr)
		}
		wire = appendTestStreamRecord(wire, stalledFrame)

		msgType := pb.MsgHeartbeat
		if i%2 == 1 {
			msgType = pb.MsgVote
		}
		healthyFrame, _, encodeErr := senderRegistry.EncodeOutbound(nil, raftmember.OutboundMessage{
			Group:   groupHealthy,
			From:    1,
			To:      2,
			Message: bestEffortTestMessage(msgType, 1, 2, 4, uint64(200+i)),
		})
		if encodeErr != nil {
			t.Fatal(encodeErr)
		}
		wire = appendTestStreamRecord(wire, healthyFrame)
	}
	if _, err := io.Copy(clientConn, bytes.NewReader(wire)); err != nil {
		t.Fatalf("write burst: %v", err)
	}

	// EVERY healthy sibling frame MUST be adopted while Lane 0 is STILL completely blocked!
	for i := range healthyCount {
		select {
		case msg := <-healthyHost.adoptCh:
			if msg.GetIndex() != uint64(200+i) {
				t.Fatalf("healthy delivery %d index=%d, want %d", i, msg.GetIndex(), 200+i)
			}
		case err := <-serveDone:
			t.Fatalf("shared peer stream died prematurely: %v", err)
		case <-ctx.Done():
			t.Fatalf("healthy sibling lane head-of-line blocked after %d/%d deliveries", i, healthyCount)
		}
	}

	// Verify stalled lane dropped the overflow packets while keeping the stream alive.
	if got := owners.InboundDropped(); got < stalledCount-1 {
		t.Fatalf("owners.InboundDropped() = %d, want >= %d", got, stalledCount-1)
	}
	if got := stalledOwner.InboundDropped(); got != owners.InboundDropped() {
		t.Fatalf("stalledOwner.InboundDropped()=%d != owners.InboundDropped()=%d", got, owners.InboundDropped())
	}

	// Send one more frame on the SAME already-open mTLS stream to prove it stayed alive.
	followUp, _, err := senderRegistry.EncodeOutbound(nil, raftmember.OutboundMessage{
		Group:   groupHealthy,
		From:    1,
		To:      2,
		Message: bestEffortTestMessage(pb.MsgAppResp, 1, 2, 4, 999),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.Write(appendTestStreamRecord(nil, followUp)); err != nil {
		t.Fatalf("write follow-up on shared stream: %v", err)
	}
	select {
	case msg := <-healthyHost.adoptCh:
		if msg.GetIndex() != 999 {
			t.Fatalf("follow-up index=%d, want 999", msg.GetIndex())
		}
	case err := <-serveDone:
		t.Fatalf("shared peer stream failed before follow-up: %v", err)
	case <-ctx.Done():
		t.Fatal("follow-up on shared peer stream did not arrive")
	}

	// Cleanly close client side -> ServeTLS must exit with nil (no stream error).
	if err := clientConn.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-serveDone:
		if err != nil {
			t.Fatalf("ServeTLS exited with error after transient drops: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("ServeTLS did not finish after clean EOF")
	}

	// Unblock Lane 0 and verify it drains its 1 queued frame (the 75% ceiling of cap=2) cleanly and stays alive.
	close(unblockStalled)
	select {
	case <-stalledHost.adoptCh:
	case err := <-stalledDone:
		t.Fatalf("stalled lane stopped after unblocking: %v", err)
	case <-ctx.Done():
		t.Fatal("stalled lane did not drain queued frame after unblocking")
	}

	cancel()
	if err := <-stalledDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("stalledOwner shutdown = %v", err)
	}
	if err := <-healthyDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("healthyOwner shutdown = %v", err)
	}
}

// TestOwnerTryInboundBestEffortDropsExactTransientSentinelsAndPreservesFatalErrors
// validates drop classification on both Host adoption and ingress backpressure,
// ensures wrapped/fatal errors still stop Owner, and confirms HandleInbound's
// synchronous error contract is preserved.
func TestOwnerTryInboundBestEffortDropsExactTransientSentinelsAndPreservesFatalErrors(t *testing.T) {
	group := peerServerTestGroup()

	t.Run("transient host adopt errors drop without stopping owner", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		host := &bestEffortTestHost{
			adoptCh:     make(chan *pb.Message, 8),
			adoptAuthCh: make(chan *raftauthority.Message, 8),
		}
		owner := newBestEffortTestOwner(host, group, Limits{
			MaxIngressItems: 8, MaxIngressBytes: 64 << 10, MaxPendingOutboundBytes: 64 << 10,
		})
		done := make(chan error, 1)
		go func() { done <- owner.Run(ctx) }()
		<-owner.Started()

		transients := []error{
			multiraft.ErrQueueFull,
			multiraft.ErrGroupBusy,
			multiraft.ErrGroupNotFound,
			ErrExecutionGroup,
		}
		var wantDrops uint64
		for index, transient := range transients {
			host.mu.Lock()
			host.adoptErr = transient
			host.adoptAuthErr = transient
			host.mu.Unlock()

			// Ordinary Raft message drop.
			if err := owner.TryInboundBestEffort(ctx, rafttransport.Inbound{
				Group:   group,
				From:    1,
				Message: bestEffortTestMessage(pb.MsgHeartbeat, 1, 2, 3, uint64(index+1)),
			}); err != nil {
				t.Fatalf("ordinary %v: TryInboundBestEffort err = %v", transient, err)
			}
			wantDrops++
			waitBestEffortDropped(t, ctx, owner.InboundDropped, wantDrops)

			// Authority message drop.
			if err := owner.TryInboundBestEffort(ctx, rafttransport.Inbound{
				Group:     group,
				From:      1,
				Authority: bestEffortTestAuthorityMessage(group, 1),
			}); err != nil {
				t.Fatalf("authority %v: TryInboundBestEffort err = %v", transient, err)
			}
			wantDrops++
			waitBestEffortDropped(t, ctx, owner.InboundDropped, wantDrops)
		}

		// Synchronous HandleInbound still returns the exact transient sentinel.
		host.mu.Lock()
		host.adoptErr = multiraft.ErrQueueFull
		host.mu.Unlock()
		if err := owner.HandleInbound(ctx, rafttransport.Inbound{
			Group:   group,
			From:    1,
			Message: bestEffortTestMessage(pb.MsgHeartbeat, 1, 2, 3, 99),
		}); err != multiraft.ErrQueueFull {
			t.Fatalf("synchronous HandleInbound err = %v, want ErrQueueFull", err)
		}
		if owner.InboundDropped() != wantDrops {
			t.Fatalf("synchronous HandleInbound mutated InboundDropped: got %d, want %d", owner.InboundDropped(), wantDrops)
		}

		// Clear refusal and prove Owner is still healthy and ingress accounting leaked nothing.
		host.mu.Lock()
		host.adoptErr = nil
		host.adoptAuthErr = nil
		host.mu.Unlock()
		if err := owner.TryInboundBestEffort(ctx, rafttransport.Inbound{
			Group:   group,
			From:    1,
			Message: bestEffortTestMessage(pb.MsgHeartbeat, 1, 2, 3, 555),
		}); err != nil {
			t.Fatalf("post-transient TryInboundBestEffort: %v", err)
		}
		select {
		case msg := <-host.adoptCh:
			if msg.GetIndex() != 555 {
				t.Fatalf("adopted index=%d, want 555", msg.GetIndex())
			}
		case err := <-done:
			t.Fatalf("owner stopped on transient errors: %v", err)
		case <-ctx.Done():
			t.Fatal("owner did not process post-transient message")
		}
		// The owner releases a message's charge only after the host returns.
		for owner.ingressItems.Load() != 0 || owner.ingressBytes.Load() != 0 {
			select {
			case <-ctx.Done():
				t.Fatalf("leaked ingress accounting items=%d bytes=%d", owner.ingressItems.Load(), owner.ingressBytes.Load())
			case <-time.After(time.Millisecond):
			}
		}

		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("owner shutdown = %v", err)
		}
	})

	t.Run("ingress byte and item caps drop cleanly", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		unblock := make(chan struct{})
		entered := make(chan struct{})
		host := &bestEffortTestHost{blockRunOne: unblock, runOneEntered: entered}
		owner := newBestEffortTestOwner(host, group, Limits{
			MaxIngressItems: 1, MaxIngressBytes: 64, MaxPendingOutboundBytes: 64 << 10,
		})
		done := make(chan error, 1)
		go func() { done <- owner.Run(ctx) }()
		<-owner.Started()
		<-entered

		// Oversized relative to MaxIngressBytes drops via ErrIngressFull.
		big := bestEffortTestMessage(pb.MsgApp, 1, 2, 3, 1)
		big.Entries = []*pb.Entry{{
			Type: pb.EntryNormal.Enum(), Term: peerServerU64(3), Index: peerServerU64(2),
			Data: bytes.Repeat([]byte("a"), 128),
		}}
		if err := owner.TryInboundBestEffort(ctx, rafttransport.Inbound{Group: group, From: 1, Message: big}); err != nil {
			t.Fatalf("byte-budget overflow err = %v, want nil", err)
		}
		if owner.InboundDropped() != 1 {
			t.Fatalf("InboundDropped after byte overflow = %d, want 1", owner.InboundDropped())
		}

		// Fill the 1-item ingress queue, then overflow item cap.
		small := bestEffortTestMessage(pb.MsgHeartbeat, 1, 2, 3, 2)
		if err := owner.TryInboundBestEffort(ctx, rafttransport.Inbound{Group: group, From: 1, Message: small}); err != nil {
			t.Fatalf("first item err = %v", err)
		}
		if err := owner.TryInboundBestEffort(ctx, rafttransport.Inbound{Group: group, From: 1, Message: small}); err != nil {
			t.Fatalf("item-budget overflow err = %v, want nil", err)
		}
		if owner.InboundDropped() != 2 {
			t.Fatalf("InboundDropped after item overflow = %d, want 2", owner.InboundDropped())
		}

		// Synchronous HandleInbound still reports ErrIngressFull directly.
		if err := owner.HandleInbound(ctx, rafttransport.Inbound{Group: group, From: 1, Message: small}); !errors.Is(err, ErrIngressFull) {
			t.Fatalf("HandleInbound at full ingress = %v, want ErrIngressFull", err)
		}

		close(unblock)
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("owner shutdown = %v", err)
		}
	})

	t.Run("fatal and wrapped errors stop owner", func(t *testing.T) {
		fatals := []error{
			multiraft.ErrHostClosed,
			multiraft.ErrExecutionLane,
			errors.Join(multiraft.ErrGroupFaulted, multiraft.ErrQueueFull),
			errors.Join(multiraft.ErrGroupFaulted, multiraft.ErrGroupBusy),
			errors.Join(multiraft.ErrGroupFaulted, multiraft.ErrGroupNotFound),
		}
		for _, fatal := range fatals {
			t.Run(fatal.Error(), func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				host := &bestEffortTestHost{adoptErr: fatal}
				owner := newBestEffortTestOwner(host, group, Limits{})
				done := make(chan error, 1)
				go func() { done <- owner.Run(ctx) }()
				<-owner.Started()

				if err := owner.TryInboundBestEffort(ctx, rafttransport.Inbound{
					Group:   group,
					From:    1,
					Message: bestEffortTestMessage(pb.MsgHeartbeat, 1, 2, 3, 1),
				}); err != nil {
					t.Fatalf("TryInboundBestEffort publish err = %v", err)
				}
				select {
				case err := <-done:
					if !errors.Is(err, fatal) {
						t.Fatalf("owner stop err = %v, want %v", err, fatal)
					}
				case <-ctx.Done():
					t.Fatalf("fatal error %v did not stop owner", fatal)
				}
				if owner.InboundDropped() != 0 {
					t.Fatalf("fatal error incremented InboundDropped = %d", owner.InboundDropped())
				}
			})
		}
	})

	t.Run("closed owner and canceled context propagate errors", func(t *testing.T) {
		host := &bestEffortTestHost{}
		owner := newBestEffortTestOwner(host, group, Limits{
			MaxIngressItems: 1, MaxIngressBytes: 32, MaxPendingOutboundBytes: 64,
		})
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- owner.Run(ctx) }()
		<-owner.Started()

		// Nil context and malformed inbound fail immediately.
		if err := owner.TryInboundBestEffort(nil, rafttransport.Inbound{
			Group: group, From: 1, Message: bestEffortTestMessage(pb.MsgHeartbeat, 1, 2, 3, 1),
		}); !errors.Is(err, ErrInvalidOwner) {
			t.Fatalf("nil ctx err = %v, want ErrInvalidOwner", err)
		}
		if err := owner.TryInboundBestEffort(ctx, rafttransport.Inbound{Group: group}); !errors.Is(err, ErrInvalidOwner) {
			t.Fatalf("empty inbound err = %v, want ErrInvalidOwner", err)
		}

		// Canceled context propagates cause.
		canceledCtx, cancelReq := context.WithCancelCause(t.Context())
		sentinel := errors.New("stream canceled")
		cancelReq(sentinel)
		if err := owner.TryInboundBestEffort(canceledCtx, rafttransport.Inbound{
			Group: group, From: 1, Message: bestEffortTestMessage(pb.MsgHeartbeat, 1, 2, 3, 1),
		}); !errors.Is(err, sentinel) {
			t.Fatalf("canceled ctx err = %v, want %v", err, sentinel)
		}

		// Stop Owner and verify ErrOwnerClosed propagates even for oversized messages and pings.
		cancel()
		<-done
		big := bestEffortTestMessage(pb.MsgApp, 1, 2, 3, 1)
		big.Entries = []*pb.Entry{{
			Type: pb.EntryNormal.Enum(), Term: peerServerU64(3), Index: peerServerU64(2),
			Data: bytes.Repeat([]byte("x"), 128),
		}}
		if err := owner.TryInboundBestEffort(t.Context(), rafttransport.Inbound{Group: group, From: 1, Message: big}); !errors.Is(err, ErrOwnerClosed) {
			t.Fatalf("closed owner oversized err = %v, want ErrOwnerClosed", err)
		}
		if err := owner.TryInboundBestEffort(t.Context(), rafttransport.Inbound{Ping: 1}); !errors.Is(err, ErrOwnerClosed) {
			t.Fatalf("closed owner ping err = %v, want ErrOwnerClosed", err)
		}
		if owner.InboundDropped() != 0 {
			t.Fatalf("closed/canceled calls incremented InboundDropped = %d", owner.InboundDropped())
		}
	})
}

// TestExecutionOwnersTryInboundBestEffortDropsUnknownGroupWithoutKillingStream
// models an in-flight frame decoded just as removeGroup withdraws the execution
// route (ErrExecutionGroup): the packet is dropped cleanly, InboundDropped
// increments, and the shared peer stream continues delivering live-group traffic.
func TestExecutionOwnersTryInboundBestEffortDropsUnknownGroupWithoutKillingStream(t *testing.T) {
	liveGroup := peerServerTestGroup()
	removedGroup := liveGroup
	removedGroup.GroupID[0]++

	senderNode := peerServerTestNode(1)
	receiverNode := peerServerTestNode(2)
	members := []rafttransport.Member{
		{Group: liveGroup, ReplicaSetVersion: 1, MemberID: 1, Node: senderNode, Role: rafttransport.MemberVoter},
		{Group: liveGroup, ReplicaSetVersion: 1, MemberID: 2, Node: receiverNode, Role: rafttransport.MemberVoter},
		{Group: removedGroup, ReplicaSetVersion: 1, MemberID: 1, Node: senderNode, Role: rafttransport.MemberVoter},
		{Group: removedGroup, ReplicaSetVersion: 1, MemberID: 2, Node: receiverNode, Role: rafttransport.MemberVoter},
	}
	authority := newPeerServerTestAuthority(t)
	domain := rafttransport.TrustDomain{
		ClusterID:          liveGroup.ClusterID,
		ClusterIncarnation: liveGroup.ClusterIncarnation,
	}
	senderTLS := newPeerServerTestTLS(t, authority, rafttransport.PeerIdentity{TrustDomain: domain, Node: senderNode})
	receiverTLS := newPeerServerTestTLS(t, authority, rafttransport.PeerIdentity{TrustDomain: domain, Node: receiverNode})
	profiles := []*rafttransport.PeerTLS{senderTLS, receiverTLS}
	limits := rafttransport.Limits{MaxGroups: 4, MaxMembers: len(members)}
	senderRegistry := pinnedPeerTestRegistry(t, senderNode, members, limits, profiles)
	receiverRegistry := pinnedPeerTestRegistry(t, receiverNode, members, limits, profiles)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	liveHost := &bestEffortTestHost{adoptCh: make(chan *pb.Message, 8)}
	liveOwner := newBestEffortTestOwner(liveHost, liveGroup, Limits{})
	done := make(chan error, 1)
	go func() { done <- liveOwner.Run(ctx) }()
	<-liveOwner.Started()

	// ExecutionOwners only has liveGroup routed (removedGroup already withdrawn).
	owners := &ExecutionOwners{
		owners:  []*Owner{liveOwner},
		started: make(chan struct{}),
		done:    make(chan struct{}),
	}
	owners.state.Store(executionOwnersRunning)
	owners.byGroup.Store(newExecutionOwnerGroups([]executionOwnerEntry{
		{group: liveGroup, route: executionOwnerRoute{owner: liveOwner}},
	}))

	deadline := func() time.Time { return time.Now().Add(5 * time.Second) }
	receiver, err := rafttransport.NewOrdinaryReceiver(rafttransport.OrdinaryReceiverOptions{
		Registry:     receiverRegistry,
		ReadDeadline: deadline,
		Handle:       owners.TryInboundBestEffort,
	})
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	serveDone := make(chan error, 1)
	go func() {
		raw, acceptErr := listener.Accept()
		if acceptErr != nil {
			serveDone <- acceptErr
			return
		}
		serveDone <- receiver.ServeTLS(ctx, raw, receiverTLS, deadline)
	}()

	rawClient, err := (&net.Dialer{}).DialContext(ctx, "tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	clientConn, err := senderTLS.Client(ctx, rawClient, receiverNode, rafttransport.TrafficOrdinary, deadline)
	if err != nil {
		t.Fatal(err)
	}

	hello, err := rafttransport.AppendPing(nil, 1)
	if err != nil {
		t.Fatal(err)
	}
	removedFrame, _, err := senderRegistry.EncodeOutbound(nil, raftmember.OutboundMessage{
		Group:   removedGroup,
		From:    1,
		To:      2,
		Message: bestEffortTestMessage(pb.MsgHeartbeat, 1, 2, 3, 10),
	})
	if err != nil {
		t.Fatal(err)
	}
	liveFrame, _, err := senderRegistry.EncodeOutbound(nil, raftmember.OutboundMessage{
		Group:   liveGroup,
		From:    1,
		To:      2,
		Message: bestEffortTestMessage(pb.MsgHeartbeat, 1, 2, 3, 20),
	})
	if err != nil {
		t.Fatal(err)
	}
	wire := appendTestStreamRecord(nil, hello)
	wire = appendTestStreamRecord(wire, removedFrame)
	wire = appendTestStreamRecord(wire, liveFrame)
	if _, err := io.Copy(clientConn, bytes.NewReader(wire)); err != nil {
		t.Fatal(err)
	}
	if err := clientConn.Close(); err != nil {
		t.Fatal(err)
	}

	select {
	case msg := <-liveHost.adoptCh:
		if msg.GetIndex() != 20 {
			t.Fatalf("live delivery index=%d, want 20", msg.GetIndex())
		}
	case <-ctx.Done():
		t.Fatal("live group frame after removed-group frame was not delivered")
	}
	select {
	case err := <-serveDone:
		if err != nil {
			t.Fatalf("ServeTLS killed stream on removed group: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("ServeTLS did not exit on clean EOF")
	}
	if got := owners.InboundDropped(); got != 1 {
		t.Fatalf("owners.InboundDropped() = %d, want 1", got)
	}

	// Closed ExecutionOwners propagates ErrOwnerClosed instead of dropping as ErrExecutionGroup.
	owners.state.Store(executionOwnersClosed)
	if err := owners.TryInboundBestEffort(ctx, rafttransport.Inbound{
		Group:   removedGroup,
		From:    1,
		Message: bestEffortTestMessage(pb.MsgHeartbeat, 1, 2, 3, 30),
	}); !errors.Is(err, ErrOwnerClosed) {
		t.Fatalf("closed owners err = %v, want ErrOwnerClosed", err)
	}

	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("liveOwner shutdown = %v", err)
	}
}

// TestOrdinaryReceiverBestEffortConcurrentStreamsNoBufferAliasingRace blasts
// concurrent mTLS peer streams into one shared OrdinaryReceiver (reusing its
// frameBufferPool on every frame) wired to multi-lane ExecutionOwners under
// -race, verifying zero buffer aliasing / use-after-recycle corruption.
func TestOrdinaryReceiverBestEffortConcurrentStreamsNoBufferAliasingRace(t *testing.T) {
	const numPeers = 4
	const framesPerPeer = 40
	group0 := peerServerTestGroup()
	group1 := group0
	group1.GroupID[0]++

	receiverNode := peerServerTestNode(10)
	peerNodes := make([]rafttransport.NodeID, numPeers)
	members := []rafttransport.Member{
		{Group: group0, ReplicaSetVersion: 1, MemberID: 1, Node: receiverNode, Role: rafttransport.MemberVoter},
		{Group: group1, ReplicaSetVersion: 1, MemberID: 1, Node: receiverNode, Role: rafttransport.MemberVoter},
	}
	for i := range numPeers {
		peerNodes[i] = peerServerTestNode(byte(20 + i))
		memberID := uint64(i + 2)
		members = append(members,
			rafttransport.Member{Group: group0, ReplicaSetVersion: 1, MemberID: memberID, Node: peerNodes[i], Role: rafttransport.MemberVoter},
			rafttransport.Member{Group: group1, ReplicaSetVersion: 1, MemberID: memberID, Node: peerNodes[i], Role: rafttransport.MemberVoter},
		)
	}

	authority := newPeerServerTestAuthority(t)
	domain := rafttransport.TrustDomain{
		ClusterID:          group0.ClusterID,
		ClusterIncarnation: group0.ClusterIncarnation,
	}
	receiverTLS := newPeerServerTestTLS(t, authority, rafttransport.PeerIdentity{TrustDomain: domain, Node: receiverNode})
	peerTLS := make([]*rafttransport.PeerTLS, numPeers)
	profiles := []*rafttransport.PeerTLS{receiverTLS}
	for i := range numPeers {
		peerTLS[i] = newPeerServerTestTLS(t, authority, rafttransport.PeerIdentity{TrustDomain: domain, Node: peerNodes[i]})
		profiles = append(profiles, peerTLS[i])
	}
	regLimits := rafttransport.Limits{MaxGroups: 4, MaxMembers: len(members)}
	receiverRegistry := pinnedPeerTestRegistry(t, receiverNode, members, regLimits, profiles)
	senderRegistries := make([]*rafttransport.StaticRegistry, numPeers)
	for i := range numPeers {
		senderRegistries[i] = pinnedPeerTestRegistry(t, peerNodes[i], members, regLimits, profiles)
	}

	verifyMessage := func(msg *pb.Message) error {
		if msg.GetType() != pb.MsgApp || len(msg.GetEntries()) != 1 {
			return errors.New("unexpected message shape")
		}
		expectedByte := byte((msg.GetFrom()*13 + msg.GetIndex()) | 1)
		data := msg.GetEntries()[0].GetData()
		if len(data) == 0 {
			return errors.New("empty entry data")
		}
		for _, b := range data {
			if b != expectedByte {
				return errors.New("entry payload corrupted by buffer reuse")
			}
		}
		// Mutate payload in Owner goroutine to trip -race on any frameBufferPool alias.
		data[0] ^= 0xff
		return nil
	}

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	var adoptedCount atomic.Uint64
	host0 := &bestEffortTestHost{validateEntry: func(m *pb.Message) error {
		if err := verifyMessage(m); err != nil {
			return err
		}
		adoptedCount.Add(1)
		return nil
	}}
	host1 := &bestEffortTestHost{validateEntry: func(m *pb.Message) error {
		if err := verifyMessage(m); err != nil {
			return err
		}
		adoptedCount.Add(1)
		return nil
	}}
	// Tight ingress on lane 0 forces occasional drops alongside healthy lane 1.
	owner0 := newBestEffortTestOwner(host0, group0, Limits{
		MaxIngressItems: 4, MaxIngressBytes: 32 << 10, MaxPendingOutboundBytes: 64 << 10,
	})
	owner1 := newBestEffortTestOwner(host1, group1, Limits{
		MaxIngressItems: 64, MaxIngressBytes: 1 << 20, MaxPendingOutboundBytes: 64 << 10,
	})
	owners := &ExecutionOwners{
		owners:  []*Owner{owner0, owner1},
		started: make(chan struct{}),
		done:    make(chan struct{}),
	}
	owners.state.Store(executionOwnersRunning)
	owners.byGroup.Store(newExecutionOwnerGroups([]executionOwnerEntry{
		{group: group0, route: executionOwnerRoute{owner: owner0}},
		{group: group1, route: executionOwnerRoute{owner: owner1}},
	}))
	done0 := make(chan error, 1)
	done1 := make(chan error, 1)
	go func() { done0 <- owner0.Run(ctx) }()
	go func() { done1 <- owner1.Run(ctx) }()
	<-owner0.Started()
	<-owner1.Started()

	deadline := func() time.Time { return time.Now().Add(10 * time.Second) }
	receiver, err := rafttransport.NewOrdinaryReceiver(rafttransport.OrdinaryReceiverOptions{
		Registry:           receiverRegistry,
		ReadDeadline:       deadline,
		Handle:             owners.TryInboundBestEffort,
		RetainedFrameBytes: rafttransport.DefaultRetainedFrameBytes,
	})
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server, err := NewPeerServer(PeerServerOptions{
		Listener: listener, TLS: receiverTLS, Receiver: receiver,
		HandshakeDeadline: deadline, MaxStreams: numPeers,
	})
	if err != nil {
		t.Fatal(err)
	}
	serverDone := make(chan error, 1)
	go func() { serverDone <- server.Run(ctx) }()
	<-server.Started()

	var wg sync.WaitGroup
	sendErrs := make(chan error, numPeers)
	for p := range numPeers {
		wg.Add(1)
		go func(peerIndex int) {
			defer wg.Done()
			raw, dialErr := (&net.Dialer{}).DialContext(ctx, "tcp", listener.Addr().String())
			if dialErr != nil {
				sendErrs <- dialErr
				return
			}
			conn, tlsErr := peerTLS[peerIndex].Client(ctx, raw, receiverNode, rafttransport.TrafficOrdinary, deadline)
			if tlsErr != nil {
				sendErrs <- tlsErr
				return
			}
			defer conn.Close()

			hello, pingErr := rafttransport.AppendPing(nil, uint64(peerIndex+1))
			if pingErr != nil {
				sendErrs <- pingErr
				return
			}
			wire := appendTestStreamRecord(nil, hello)
			fromID := uint64(peerIndex + 2)
			for i := range framesPerPeer {
				group := group0
				if i%2 == 1 {
					group = group1
				}
				idx := uint64(i + 1)
				msg := bestEffortTestMessage(pb.MsgApp, fromID, 1, 5, idx)
				fill := byte((fromID*13 + idx) | 1)
				msg.Entries = []*pb.Entry{{
					Type:  pb.EntryNormal.Enum(),
					Term:  peerServerU64(5),
					Index: peerServerU64(idx + 1),
					Data:  bytes.Repeat([]byte{fill}, 256+(i%6)*1024),
				}}
				frame, _, encErr := senderRegistries[peerIndex].EncodeOutbound(nil, raftmember.OutboundMessage{
					Group: group, From: fromID, To: 1, Message: msg,
				})
				if encErr != nil {
					sendErrs <- encErr
					return
				}
				wire = appendTestStreamRecord(wire, frame)
			}
			if _, copyErr := io.Copy(conn, bytes.NewReader(wire)); copyErr != nil {
				sendErrs <- copyErr
				return
			}
		}(p)
	}
	wg.Wait()
	select {
	case err := <-sendErrs:
		t.Fatalf("peer sender failed: %v", err)
	default:
	}

	// Wait for all streams to finish and all queued frames to settle.
	totalSent := uint64(numPeers * framesPerPeer)
	deadlineAt := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadlineAt) {
		stats := server.Stats()
		if stats.Active == 0 && stats.Accepted == numPeers &&
			adoptedCount.Load()+owners.InboundDropped() == totalSent {
			break
		}
		time.Sleep(time.Millisecond)
	}
	stats := server.Stats()
	if stats.Failed != 0 {
		t.Fatalf("peer server failed streams = %d, want 0 (stats=%+v)", stats.Failed, stats)
	}
	if host0.validationErrs.Load() != 0 || host1.validationErrs.Load() != 0 {
		t.Fatalf("payload validation errors host0=%d host1=%d", host0.validationErrs.Load(), host1.validationErrs.Load())
	}
	if got := adoptedCount.Load() + owners.InboundDropped(); got != totalSent {
		t.Fatalf("adopted(%d) + dropped(%d) = %d, want %d", adoptedCount.Load(), owners.InboundDropped(), got, totalSent)
	}

	cancel()
	if err := <-serverDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("server shutdown = %v", err)
	}
	if err := <-done0; !errors.Is(err, context.Canceled) {
		t.Fatalf("owner0 shutdown = %v", err)
	}
	if err := <-done1; !errors.Is(err, context.Canceled) {
		t.Fatalf("owner1 shutdown = %v", err)
	}
}

func TestOwnerInboundPayloadBytesUsesMeasuredDecodeAndRejectsInvalidSynthetic(t *testing.T) {
	group := peerServerTestGroup()
	senderNode := peerServerTestNode(1)
	receiverNode := peerServerTestNode(2)
	members := []rafttransport.Member{
		{Group: group, ReplicaSetVersion: 1, MemberID: 1, Node: senderNode, Role: rafttransport.MemberVoter},
		{Group: group, ReplicaSetVersion: 1, MemberID: 2, Node: receiverNode, Role: rafttransport.MemberVoter},
	}
	senderReg, err := rafttransport.NewStaticRegistry(senderNode, members, rafttransport.Limits{MaxGroups: 1, MaxMembers: 2})
	if err != nil {
		t.Fatal(err)
	}
	receiverReg, err := rafttransport.NewStaticRegistry(receiverNode, members, rafttransport.Limits{MaxGroups: 1, MaxMembers: 2})
	if err != nil {
		t.Fatal(err)
	}
	msg := bestEffortTestMessage(pb.MsgHeartbeat, 1, 2, 3, 4)
	frame, _, err := senderReg.EncodeOutbound(nil, raftmember.OutboundMessage{
		Group: group, From: 1, To: 2, Message: msg,
	})
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := receiverReg.DecodeInbound(rafttransport.PeerIdentity{
		TrustDomain: receiverReg.TrustDomain(), Node: senderNode,
	}, frame)
	if err != nil {
		t.Fatal(err)
	}
	measured, err := inboundPayloadBytes(decoded)
	if err != nil || measured != decoded.PayloadBytes() || measured <= 0 {
		t.Fatalf("inboundPayloadBytes(decoded) = (%d, %v), want (%d, nil)", measured, err, decoded.PayloadBytes())
	}

	// Synthetic unmeasured snapshot message must still be rejected.
	snap := &pb.Message{
		Type: pb.MsgSnap.Enum(), From: peerServerU64(1), To: peerServerU64(2), Term: peerServerU64(3),
	}
	if _, err := inboundPayloadBytes(rafttransport.Inbound{Group: group, From: 1, Message: snap}); err == nil {
		t.Fatal("synthetic MsgSnap was unexpectedly accepted")
	}
}

// TestOwnerTryInboundBestEffortReservesSyncIngressHeadroom proves that a
// best-effort inbound Raft flood drops at the 75% item/byte ceiling while
// synchronous local callers (Probe/Status, Campaign, HandleInbound) still
// succeed using the reserved 25% headroom.
func TestOwnerTryInboundBestEffortReservesSyncIngressHeadroom(t *testing.T) {
	group := peerServerTestGroup()

	t.Run("item headroom reserved for sync callers", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		unblock := make(chan struct{})
		entered := make(chan struct{})
		host := &bestEffortTestHost{
			adoptCh:       make(chan *pb.Message, 16),
			blockRunOne:   unblock,
			runOneEntered: entered,
		}
		// MaxIngressItems=8 -> best-effort ceiling is 6, leaving 2 slots for sync callers.
		owner := newBestEffortTestOwner(host, group, Limits{
			MaxIngressItems: 8, MaxIngressBytes: 64 << 10, MaxPendingOutboundBytes: 64 << 10,
		})
		owner.members = map[raftmember.GroupKey]ownerMember{
			group: {identity: raftmember.RuntimeIdentity{Group: group, MemberID: 2}},
		}
		done := make(chan error, 1)
		go func() { done <- owner.Run(ctx) }()
		<-owner.Started()
		<-entered

		// Flood 12 best-effort inbound messages while RunOne is stalled:
		// exactly 6 are queued (75%) and 6 are dropped cleanly.
		for i := range 12 {
			if err := owner.TryInboundBestEffort(ctx, rafttransport.Inbound{
				Group:   group,
				From:    1,
				Message: bestEffortTestMessage(pb.MsgHeartbeat, 1, 2, 3, uint64(i+1)),
			}); err != nil {
				t.Fatalf("flood %d err = %v", i, err)
			}
		}
		if got := owner.ingressItems.Load(); got != 6 {
			t.Fatalf("ingressItems after best-effort flood = %d, want 6", got)
		}
		if got := owner.InboundDropped(); got != 6 {
			t.Fatalf("InboundDropped after best-effort flood = %d, want 6", got)
		}

		// Launch synchronous Probe (Status) and Campaign concurrently while
		// ingress is held at the 75% best-effort ceiling: both MUST enqueue into
		// the 2 reserved sync slots without returning ErrIngressFull!
		probeErrCh := make(chan error, 1)
		campaignErrCh := make(chan error, 1)
		go func() {
			_, err := owner.Probe(ctx, group)
			probeErrCh <- err
		}()
		go func() {
			campaignErrCh <- owner.Campaign(ctx, group)
		}()

		// Wait until both sync requests are enqueued (filling the 2 reserved slots to 8/8).
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if owner.ingressItems.Load() == 8 {
				break
			}
			time.Sleep(time.Millisecond)
		}
		if got := owner.ingressItems.Load(); got != 8 {
			t.Fatalf("sync callers did not enqueue into reserved headroom: ingressItems=%d, want 8", got)
		}

		// A 9th synchronous caller hits the real 100% cap cleanly.
		if err := owner.HandleInbound(ctx, rafttransport.Inbound{
			Group:   group,
			From:    1,
			Message: bestEffortTestMessage(pb.MsgHeartbeat, 1, 2, 3, 99),
		}); !errors.Is(err, ErrIngressFull) {
			t.Fatalf("sync caller above 100%% cap err = %v, want ErrIngressFull", err)
		}

		// Unblock RunOne and confirm both reserved synchronous calls succeed cleanly.
		close(unblock)
		if err := <-probeErrCh; err != nil {
			t.Fatalf("Probe in reserved headroom failed: %v", err)
		}
		if err := <-campaignErrCh; err != nil {
			t.Fatalf("Campaign in reserved headroom failed: %v", err)
		}
		if host.campaigns.Load() != 1 {
			t.Fatalf("campaigns = %d, want 1", host.campaigns.Load())
		}

		// Drain all 6 queued inbound messages and verify clean shutdown.
		for i := range 6 {
			select {
			case <-host.adoptCh:
			case <-ctx.Done():
				t.Fatalf("did not adopt queued inbound %d", i)
			}
		}
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("owner shutdown = %v", err)
		}
	})

	t.Run("byte headroom reserved for sync callers", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		unblock := make(chan struct{})
		entered := make(chan struct{})
		host := &bestEffortTestHost{
			adoptCh:       make(chan *pb.Message, 16),
			blockRunOne:   unblock,
			runOneEntered: entered,
		}
		// MaxIngressBytes=400 -> best-effort byte ceiling is 300, leaving 100 bytes for sync callers.
		owner := newBestEffortTestOwner(host, group, Limits{
			MaxIngressItems: 16, MaxIngressBytes: 400, MaxPendingOutboundBytes: 64 << 10,
		})
		done := make(chan error, 1)
		go func() { done <- owner.Run(ctx) }()
		<-owner.Started()
		<-entered

		makeEntryMsg := func(index uint64, payloadLen int) *pb.Message {
			msg := bestEffortTestMessage(pb.MsgApp, 1, 2, 3, index)
			msg.Entries = []*pb.Entry{{
				Type:  pb.EntryNormal.Enum(),
				Term:  peerServerU64(3),
				Index: peerServerU64(index + 1),
				Data:  bytes.Repeat([]byte("b"), payloadLen),
			}}
			return msg
		}
		// Each ~110-byte message fits twice under the 300-byte ceiling (~220 bytes);
		// a 3rd (~330 > 300) MUST drop via best-effort byte headroom.
		for i := range 5 {
			if err := owner.TryInboundBestEffort(ctx, rafttransport.Inbound{
				Group:   group,
				From:    1,
				Message: makeEntryMsg(uint64(i+1), 90),
			}); err != nil {
				t.Fatalf("byte flood %d err = %v", i, err)
			}
		}
		if got := owner.ingressBytes.Load(); got == 0 || got > 300 {
			t.Fatalf("best-effort ingressBytes = %d, want (0, 300]", got)
		}
		if owner.InboundDropped() == 0 {
			t.Fatal("expected best-effort drops at 75% byte ceiling")
		}

		// Synchronous HandleInbound with a ~110-byte message exceeds 300 bytes
		// total (~330 bytes) but fits under MaxIngressBytes=400!
		syncErrCh := make(chan error, 1)
		go func() {
			syncErrCh <- owner.HandleInbound(ctx, rafttransport.Inbound{
				Group:   group,
				From:    1,
				Message: makeEntryMsg(99, 90),
			})
		}()
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if owner.ingressBytes.Load() > 300 {
				break
			}
			time.Sleep(time.Millisecond)
		}
		if got := owner.ingressBytes.Load(); got <= 300 || got > 400 {
			t.Fatalf("sync HandleInbound did not use reserved byte headroom: ingressBytes=%d, want (300, 400]", got)
		}

		close(unblock)
		if err := <-syncErrCh; err != nil {
			t.Fatalf("sync HandleInbound in reserved byte headroom failed: %v", err)
		}
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("owner shutdown = %v", err)
		}
	})
}
