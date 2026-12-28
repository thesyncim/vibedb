package raftservice

import (
	"context"
	"errors"

	"github.com/thesyncim/vibedb/internal/cpuwait"
	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/rafttransport"
)

const (
	publishGateShards = 16
	publishClosedBit  = uint64(1) << 63
)

func (owner *Owner) enterPublish(shard *publishGateShard) bool {
	for {
		v := shard.state.Load()
		if v&publishClosedBit != 0 {
			return false
		}
		if shard.state.CompareAndSwap(v, v+1) {
			return true
		}
	}
}

func (owner *Owner) leavePublish(shard *publishGateShard) {
	shard.state.Add(^uint64(0))
}

func (owner *Owner) closePublishGate() {
	for i := range owner.publishGate {
		owner.publishGate[i].state.Or(publishClosedBit)
	}
	var backoff cpuwait.Backoff
	for i := range owner.publishGate {
		backoff.Reset()
		for owner.publishGate[i].state.Load()&^publishClosedBit != 0 {
			backoff.Spin()
		}
	}
}

func (owner *Owner) closedError() error {
	owner.mu.Lock()
	failure := owner.failure
	owner.mu.Unlock()
	return errors.Join(ErrOwnerClosed, failure)
}

func bestEffortIngressLimit(limit int64) int64 {
	if limit <= 1 {
		return limit
	}
	return max(int64(1), (limit/4)*3+((limit%4)*3)/4)
}

// publish reserves and enqueues atomically under the publish gate. Because
// channel capacity equals the item budget, a successful reservation always has
// one immediate slot. This prevents a producer that raced stop from publishing
// after the final drain and waiting forever for a reply.
func (owner *Owner) publish(request ownerRequest) error {
	bytes := request.bytes
	if owner == nil || (!request.async && request.reply == nil) || bytes < 0 || bytes > owner.limits.MaxIngressBytes {
		return ErrIngressFull
	}
	itemLimit := int64(owner.limits.MaxIngressItems)
	byteLimit := owner.limits.MaxIngressBytes
	if request.dropTransient {
		// Reserve 25% of the ingress item and byte budgets for local
		// synchronous callers (catalog genesis, Campaign, Submit, ReadIndex)
		// so a best-effort inbound Raft burst cannot starve local operations.
		itemLimit = bestEffortIngressLimit(itemLimit)
		byteLimit = bestEffortIngressLimit(byteLimit)
	}
	shard := owner.publishShard(&request)
	if !owner.enterPublish(shard) {
		return owner.closedError()
	}
	if owner.stateAtomic.Load() != uint32(ownerRunning) {
		owner.mu.Lock()
		running := owner.state == ownerRunning
		failure := owner.failure
		owner.mu.Unlock()
		if !running {
			owner.leavePublish(shard)
			return errors.Join(ErrOwnerClosed, failure)
		}
	}
	if owner.ingressItems.Add(1) > itemLimit {
		owner.ingressItems.Add(-1)
		owner.leavePublish(shard)
		return ErrIngressFull
	}
	if bytes > 0 {
		for {
			cur := owner.ingressBytes.Load()
			if cur >= byteLimit || bytes > byteLimit-cur {
				owner.ingressItems.Add(-1)
				owner.leavePublish(shard)
				return ErrIngressFull
			}
			if owner.ingressBytes.CompareAndSwap(cur, cur+bytes) {
				break
			}
		}
	}
	if request.read.delivery != nil {
		for {
			cur := owner.readAdmissionSequence.Load()
			if cur == ^uint64(0) {
				if bytes > 0 {
					owner.ingressBytes.Add(-bytes)
				}
				owner.ingressItems.Add(-1)
				owner.leavePublish(shard)
				return ErrIngressFull
			}
			if owner.readAdmissionSequence.CompareAndSwap(cur, cur+1) {
				request.read.delivery.admission = cur + 1
				break
			}
		}
	}
	select {
	case owner.ingress <- request:
		owner.leavePublish(shard)
		return nil
	default:
		if bytes > 0 {
			owner.ingressBytes.Add(-bytes)
		}
		owner.ingressItems.Add(-1)
		owner.leavePublish(shard)
		return errors.Join(ErrInvalidOwner, ErrIngressFull)
	}
}

func (owner *Owner) release(bytes int64) {
	if bytes > 0 {
		owner.ingressBytes.Add(-bytes)
	}
	owner.ingressItems.Add(-1)
}

func (owner *Owner) releaseBatch(items int, bytes int64) {
	if bytes > 0 {
		owner.ingressBytes.Add(-bytes)
	}
	owner.ingressItems.Add(-int64(items))
}

func (owner *Owner) notifyTransfer() {
	if owner == nil || owner.transferNotify == nil {
		return
	}
	select {
	case owner.transferNotify <- struct{}{}:
	default:
	}
}

// enqueueDefinite honors cancellation before admission, then waits for the
// serialized owner's result. Local control operations that close or adopt SQL
// handles must not return an unknown outcome after changing handle ownership.
func (owner *Owner) enqueueDefinite(ctx context.Context, request ownerRequest) error {
	if ctx == nil {
		return ErrInvalidOwner
	}
	if cause := context.Cause(ctx); cause != nil {
		return cause
	}
	slot := owner.acquireReplySlot()
	request.reply = slot
	if err := owner.publish(request); err != nil {
		owner.releaseReplySlot(slot)
		return err
	}
	result := slot.recv()
	owner.releaseReplySlot(slot)
	return result.err
}

func (owner *Owner) takeReply(slot *ownerReplySlot, pooled bool) (ownerReply, error) {
	reply := slot.reply
	if pooled {
		owner.releaseReplySlot(slot)
	}
	return reply, reply.err
}

// enqueueProposal borrows one pooled ownerReplySlot along with its embedded
// proposalDelivery so steady-state writes avoid a separate heap allocation.
// The slot is returned on every exit path except when cancellation wins the
// Pending->Abandoned transition (leaving the Owner lane as the sole remaining
// reference until GC).
func (owner *Owner) enqueueProposal(ctx context.Context, request ownerRequest) (ownerReply, error) {
	if ctx == nil {
		return ownerReply{}, ErrInvalidOwner
	}
	if cause := context.Cause(ctx); cause != nil {
		return ownerReply{}, cause
	}
	slot := owner.acquireReplySlot()
	slot.delivery.state.Store(proposalDeliveryPending)
	request.reply = slot
	request.delivery = &slot.delivery
	if err := owner.publish(request); err != nil {
		owner.releaseReplySlot(slot)
		return ownerReply{}, err
	}
	select {
	case <-slot.done:
		return owner.takeReply(slot, true)
	default:
	}
	select {
	case <-slot.done:
		return owner.takeReply(slot, true)
	case <-ctx.Done():
		if slot.delivery.state.CompareAndSwap(
			proposalDeliveryPending, proposalDeliveryAbandoned,
		) {
			return ownerReply{}, errors.Join(ErrOutcomeUnknown, context.Cause(ctx))
		}
		// Owner won the handoff CAS and publishes to the buffered channel
		// immediately afterward. This receive cannot wait on Raft or storage.
		reply := slot.recv()
		owner.releaseReplySlot(slot)
		return reply, reply.err
	}
}

func (owner *Owner) enqueue(ctx context.Context, request ownerRequest) (ownerReply, error) {
	if ctx == nil {
		return ownerReply{}, ErrInvalidOwner
	}
	if cause := context.Cause(ctx); cause != nil {
		return ownerReply{}, cause
	}
	pooled := false
	if request.reply == nil {
		request.reply = owner.acquireReplySlot()
		pooled = true
	}
	if err := owner.publish(request); err != nil {
		if pooled {
			owner.releaseReplySlot(request.reply)
		}
		return ownerReply{}, err
	}
	if request.delivery == nil {
		if request.transferDelivery != nil {
			select {
			case <-request.reply.done:
				return owner.takeReply(request.reply, pooled)
			case <-ctx.Done():
				if request.transferDelivery.state.CompareAndSwap(
					transferDeliveryPending, transferDeliveryCanceled,
				) {
					owner.transferCancelWake.Store(1)
					owner.notifyTransfer()
					cause := context.Cause(ctx)
					return ownerReply{}, errors.Join(errOwnerTransferCanceled, cause)
				}
				// Dispatching is one-way. The owner completes the synchronous
				// Host admission and the transfer's bounded outcome before
				// publishing this buffered result.
				reply := request.reply.recv()
				if pooled {
					owner.releaseReplySlot(request.reply)
				}
				return reply, reply.err
			}
		}
		select {
		case <-request.reply.done:
			return owner.takeReply(request.reply, pooled)
		case <-ctx.Done():
			return ownerReply{}, context.Cause(ctx)
		}
	}
	select {
	case <-request.reply.done:
		return owner.takeReply(request.reply, pooled)
	default:
	}
	select {
	case <-request.reply.done:
		return owner.takeReply(request.reply, pooled)
	case <-ctx.Done():
		if request.delivery.state.CompareAndSwap(
			proposalDeliveryPending, proposalDeliveryAbandoned,
		) {
			return ownerReply{}, errors.Join(ErrOutcomeUnknown, context.Cause(ctx))
		}
		// Owner won the handoff CAS and publishes to the buffered channel
		// immediately afterward. This receive cannot wait on Raft or storage.
		reply := request.reply.recv()
		if pooled {
			owner.releaseReplySlot(request.reply)
		}
		return reply, reply.err
	}
}

// inboundPayloadCount counts the carried alternatives; exactly one is valid.
func inboundPayloadCount(inbound rafttransport.Inbound) int {
	count := 0
	if inbound.Message != nil {
		count++
	}
	if inbound.Authority != nil {
		count++
	}
	return count
}

// inboundFixedPayloadBytes is the ingress charge of a fixed-width payload; an
// ordinary message is measured instead.
func inboundFixedPayloadBytes(inbound rafttransport.Inbound) int {
	return raftauthority.CanonicalMessageBytes
}

func inboundPayloadBytes(inbound rafttransport.Inbound) (int, error) {
	if inbound.Message != nil {
		if measured := inbound.PayloadBytes(); measured > 0 && measured <= raftmodel.MaxInboundMessageBytes {
			return measured, nil
		}
		return raftmember.MeasureOrdinaryMessage(inbound.Message)
	}
	return inboundFixedPayloadBytes(inbound), nil
}

// isTransientInboundAdoptError matches only exact drop-safe local backpressure
// and group-lifecycle sentinels during best-effort inbound Raft delivery.
// Wrapped faults (such as ErrGroupFaulted joined with ErrQueueFull) and closed
// host errors remain fatal.
func isTransientInboundAdoptError(err error) bool {
	switch err {
	case multiraft.ErrQueueFull, multiraft.ErrGroupBusy, multiraft.ErrGroupNotFound, ErrExecutionGroup:
		return true
	default:
		return false
	}
}

// InboundDropped returns the cumulative number of authenticated inbound Raft
// packets dropped on transient backpressure or group-lifecycle races via
// TryInboundBestEffort. Raft retransmits lost ordinary packets.
func (owner *Owner) InboundDropped() uint64 {
	if owner == nil {
		return 0
	}
	return owner.inboundDropped.Load()
}

// HandleInbound is the synchronous authenticated rafttransport callback.
// Inbound already owns its protobuf message, so ingress transfers it without a
// clone and waits for Host adoption.
func (owner *Owner) HandleInbound(ctx context.Context, inbound rafttransport.Inbound) error {
	if inbound.Ping != 0 {
		// A node-pair ping carries no group; only node liveness reads it.
		return nil
	}
	if inboundPayloadCount(inbound) != 1 {
		return ErrInvalidOwner
	}
	size, err := inboundPayloadBytes(inbound)
	if err != nil {
		return err
	}
	_, err = owner.enqueue(ctx, ownerRequest{
		kind: requestInbound, group: inbound.Group, inbound: inbound,
		bytes: int64(size),
	})
	return err
}

// TryInbound transfers one authenticated inbound message into the fixed owner
// queue without waiting for Host adoption. It is the transport-style contract:
// acceptance means bounded local ownership, not Raft processing. A later Host
// refusal is a lane invariant failure and stops the Owner.
func (owner *Owner) TryInbound(inbound rafttransport.Inbound) error {
	if inbound.Ping != 0 {
		// A node-pair ping carries no group; only node liveness reads it.
		return nil
	}
	if inboundPayloadCount(inbound) != 1 {
		return ErrInvalidOwner
	}
	size, err := inboundPayloadBytes(inbound)
	if err != nil {
		return err
	}
	request := ownerRequest{
		kind: requestInbound, group: inbound.Group, inbound: inbound,
		bytes: int64(size), async: true,
	}
	return owner.publish(request)
}

// TryInboundBestEffort transfers one authenticated inbound message into the
// fixed owner queue without waiting for Host adoption. Transient backpressure
// and group-lifecycle races (ErrIngressFull, multiraft.ErrQueueFull,
// multiraft.ErrGroupBusy, multiraft.ErrGroupNotFound, ErrExecutionGroup) drop
// the ordinary Raft packet cleanly and increment InboundDropped instead of
// blocking the shared peer stream, tearing it down, or stopping the Owner.
// Genuine closed, cancellation, and protocol errors are still propagated.
func (owner *Owner) TryInboundBestEffort(ctx context.Context, inbound rafttransport.Inbound) error {
	if ctx == nil {
		return ErrInvalidOwner
	}
	if cause := context.Cause(ctx); cause != nil {
		return cause
	}
	if owner == nil {
		return ErrOwnerClosed
	}
	state := owner.stateAtomic.Load()
	if state == uint32(ownerClosed) {
		return owner.closedError()
	}
	if inbound.Ping != 0 {
		// A node-pair ping carries no group; only node liveness reads it.
		return nil
	}
	if inboundPayloadCount(inbound) != 1 {
		return ErrInvalidOwner
	}
	size, err := inboundPayloadBytes(inbound)
	if err != nil {
		return err
	}
	if state != uint32(ownerRunning) {
		owner.mu.Lock()
		running := owner.state == ownerRunning
		failure := owner.failure
		owner.mu.Unlock()
		if !running {
			return errors.Join(ErrOwnerClosed, failure)
		}
	}
	request := ownerRequest{
		kind: requestInbound, group: inbound.Group, inbound: inbound,
		bytes: int64(size), async: true, dropTransient: true,
	}
	if err := owner.publish(request); err != nil {
		if err == ErrIngressFull {
			if release := inbound.ControlRelease(); release != nil {
				release()
			}
			owner.inboundDropped.Add(1)
			return nil
		}
		return err
	}
	return nil
}
