package raftservice

import (
	"context"
	"encoding/binary"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
)

func (owner *Owner) acquireReadDelivery() *readDelivery {
	if owner != nil {
		if d := owner.spareRead.Swap(nil); d != nil {
			d.state.Store(readDeliveryPending)
			return d
		}
		if pooled := owner.readDeliveryPool.Get(); pooled != nil {
			delivery := pooled.(*readDelivery)
			delivery.state.Store(readDeliveryPending)
			return delivery
		}
	}
	return &readDelivery{reply: newOwnerReplySlot()}
}

func (owner *Owner) releaseReadDelivery(delivery *readDelivery) {
	if owner == nil || delivery == nil {
		return
	}
	reply := delivery.reply
	if reply != nil {
		reply.reply = ownerReply{}
		select {
		case <-reply.done:
		default:
		}
	}
	*delivery = readDelivery{reply: reply}
	if !owner.spareRead.CompareAndSwap(nil, delivery) {
		owner.readDeliveryPool.Put(delivery)
	}
}

type readRequest struct {
	fence                ServingFence
	minimumApplied       uint64
	delivery             *readDelivery
	authorize            ProposalAuthorization
	authorityEligible    bool
	forceReadIndex       bool
	authorityFallback    bool
	checkClosedTimestamp bool
	// waitApplied parks a follower read whose applied floor is still ahead
	// of the local replica until apply reaches it (see parkFollowerRead).
	waitApplied bool
	readCut     hlc.Timestamp
	// staleReadDemand marks a leader barrier issued because a ReadStale read
	// found the group's closed timestamp behind its cut; see
	// noteStaleReadDemand.
	staleReadDemand bool
}

type readAuthorization struct {
	source          ReadSource
	recovery        TransactionRecoverySource
	requestLedger   RequestLedgerSource
	executionPin    ExecutionPinSource
	routeGate       RouteGateSource
	minimumApplied  uint64
	generation      *ownerGeneration
	authorityToken  raftauthority.AuthorityToken
	authorityFast   bool
	authorityPermit *servingFencePermit
	state           ServingState
}

type readDelivery struct {
	// Assigned under owner.mu before publication; zero means not shareable.
	admission      uint64
	state          atomic.Uint32
	reply          *ownerReplySlot
	nextShared     *readDelivery
	context        [16]byte
	contextSet     bool
	serving        ServingState
	source         ReadSource
	recovery       TransactionRecoverySource
	requestLedger  RequestLedgerSource
	executionPin   ExecutionPinSource
	routeGate      RouteGateSource
	minimumApplied uint64
	generation     *ownerGeneration
}

type pendingReadVal struct {
	delivery    *readDelivery
	waitersHead *readDelivery
}

type readContextHasher struct{}

func (readContextHasher) hash(key [16]byte) uint64 { return hashReadContext64(key) }

// pendingReadTable is a zero-unsafe open-addressed table keyed by 16-byte
// ReadIndex context with intrusive waiter lists and backward-shift deletion.
type pendingReadTable struct {
	openTable[[16]byte, pendingReadVal, readContextHasher]
}

func hashReadContext64(key [16]byte) uint64 {
	h := binary.LittleEndian.Uint64(key[8:]) ^ (binary.LittleEndian.Uint64(key[:8]) * 0x9e3779b97f4a7c15)
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	h *= 0x94d049bb133111eb
	return h ^ (h >> 31)
}

func newPendingReadTable(hint int) pendingReadTable {
	var t pendingReadTable
	if hint > 0 {
		t.grow(hint * 2)
	}
	return t
}

func (t *pendingReadTable) put(key [16]byte, delivery *readDelivery) {
	if slot, ok := t.getPtr(key); ok {
		slot.delivery = delivery
		return
	}
	t.openTable.put(key, pendingReadVal{delivery: delivery})
}

func (t *pendingReadTable) addWaiter(key [16]byte, waiter *readDelivery) bool {
	slot, ok := t.getPtr(key)
	if !ok {
		return false
	}
	waiter.nextShared = slot.waitersHead
	slot.waitersHead = waiter
	return true
}

func (t *pendingReadTable) take(key [16]byte) (*readDelivery, *readDelivery, bool) {
	v, ok := t.openTable.take(key)
	return v.delivery, v.waitersHead, ok
}

func (t *pendingReadTable) drainAll(fn func(key [16]byte, delivery, waiters *readDelivery)) {
	for i := range t.slots {
		if !t.slots[i].occupied {
			continue
		}
		slot := t.slots[i]
		t.slots[i] = openSlot[[16]byte, pendingReadVal]{}
		fn(slot.key, slot.val.delivery, slot.val.waitersHead)
	}
	t.len = 0
}

// sharedReadBarrier freezes eligibility before ReadIndex is invoked. Only
// requests published at or before cutoff can share this proof. A matching
// serving generation alone says nothing about when a read was invoked.
type sharedReadBarrier struct {
	context    [16]byte
	generation *ownerGeneration
	cutoff     uint64
	term       uint64
}

const (
	readDeliveryPending uint32 = iota
	readDeliveryAbandoned
	readDeliveryReady
)

func (owner *Owner) sharedReadBarrierFor(group raftmember.GroupKey, generation *ownerGeneration, admission, term uint64) ([16]byte, bool) {
	member, ok := owner.members.getPtr(group)
	if !ok {
		return [16]byte{}, false
	}
	shared := member.inflightBarrier
	if shared.context == ([16]byte{}) || shared.generation != generation || shared.term != term || admission == 0 || admission > shared.cutoff {
		return [16]byte{}, false
	}
	if !owner.pendingReads.has(shared.context) {
		member.inflightBarrier = sharedReadBarrier{}
		return [16]byte{}, false
	}
	return shared.context, true
}

func (owner *Owner) setSharedReadBarrier(group raftmember.GroupKey, context [16]byte, generation *ownerGeneration, cutoff, term uint64) {
	if member, ok := owner.members.getPtr(group); ok {
		member.inflightBarrier = sharedReadBarrier{context: context, generation: generation, cutoff: cutoff, term: term}
	}
}

func (owner *Owner) clearSharedReadBarrier(group raftmember.GroupKey, context [16]byte) {
	if member, ok := owner.members.getPtr(group); ok && member.inflightBarrier.context == context {
		member.inflightBarrier = sharedReadBarrier{}
	}
}

func (owner *Owner) drainSharedWaiters(waiters *readDelivery, fn func(*readDelivery)) {
	for w := waiters; w != nil; {
		next := w.nextShared
		w.nextShared = nil
		fn(w)
		owner.sharedReadWaiterCount--
		w = next
	}
}

func (owner *Owner) nextReadContext(incarnation uint64) ([16]byte, error) {
	if owner.readSequence == ^uint64(0) || owner.pendingReads.len >= owner.limits.MaxPendingReadItems {
		return [16]byte{}, ErrIngressFull
	}
	owner.readSequence++
	var context [16]byte
	putReadContext(&context, incarnation, owner.readSequence)
	return context, nil
}

// putReadContext encodes one ReadIndex context. Every owner barrier draws its
// sequence from the one readSequence, so contexts never collide within a node
// incarnation.
func putReadContext(context *[16]byte, incarnation, sequence uint64) {
	binary.LittleEndian.PutUint64(context[:8], incarnation)
	binary.LittleEndian.PutUint64(context[8:], sequence)
}

func (owner *Owner) finishReadOutcomes(outcomes []raftmodel.ReadOutcome) {
	for index := range outcomes {
		outcome := outcomes[index]
		if len(outcome.Barrier.Context) != 16 {
			continue
		}
		var key [16]byte
		copy(key[:], outcome.Barrier.Context)
		delivery, waiters, found := owner.pendingReads.take(key)
		if !found {
			continue
		}
		group := delivery.serving.Identity.Group
		owner.settleReadBarrierDelivery(delivery, outcome)
		owner.drainSharedWaiters(waiters, func(w *readDelivery) {
			owner.settleReadBarrierDelivery(w, outcome)
		})
		owner.clearSharedReadBarrier(group, key)
	}
}

// settleReadBarrierDelivery settles one waiter of a completed quorum barrier:
// the primary first, then every read that joined it. Each waiter keeps its
// own applied floor, source, and generation pin, so sharing the barrier
// changes how many ReadIndex rounds run, never what any waiter observes.
func (owner *Owner) settleReadBarrierDelivery(delivery *readDelivery, outcome raftmodel.ReadOutcome) {
	if delivery.state.Load() != readDeliveryPending {
		return
	}
	reply := ownerReply{err: outcome.Err}
	if outcome.Err == nil && !delivery.generation.acquire() {
		reply.err = ErrServingFence
	}
	if reply.err == nil {
		reply.read.minimumApplied = max(delivery.minimumApplied, outcome.Barrier.Index)
		// Source was authenticated at admission and remains bound to the
		// immutable owner member for this allocation.
		reply.read.source = delivery.source
		reply.read.recovery = delivery.recovery
		reply.read.requestLedger = delivery.requestLedger
		reply.read.generation = delivery.generation
		reply.read.executionPin = delivery.executionPin
		reply.read.routeGate = delivery.routeGate
		reply.read.state = delivery.serving
	}
	if !owner.settleReadDelivery(delivery, reply) && reply.read.generation != nil {
		reply.read.generation.release()
	}
}

func (owner *Owner) settleReadDelivery(delivery *readDelivery, reply ownerReply) bool {
	if delivery != nil && delivery.state.CompareAndSwap(readDeliveryPending, readDeliveryReady) {
		delivery.reply.send(reply)
		return true
	}
	return false
}

func (owner *Owner) enqueueRead(
	ctx context.Context,
	request ownerRequest,
	delivery *readDelivery,
) (ownerReply, error) {
	if cause := context.Cause(ctx); cause != nil {
		owner.releaseReadDelivery(delivery)
		return ownerReply{}, cause
	}
	if err := owner.publish(request); err != nil {
		owner.releaseReadDelivery(delivery)
		return ownerReply{}, err
	}
	select {
	case <-delivery.reply.done:
		reply := delivery.reply.reply
		owner.releaseReadDelivery(delivery)
		return reply, reply.err
	case <-ctx.Done():
		if delivery.state.CompareAndSwap(readDeliveryPending, readDeliveryAbandoned) {
			return ownerReply{}, context.Cause(ctx)
		}
		reply := delivery.reply.recv()
		owner.releaseReadDelivery(delivery)
		return reply, reply.err
	}
}

// controlRead holds a quorum read pin and the response budget on the caller's
// stack. Defer finish before begin so every failure releases what was acquired.
// A successful read transfers just the budget to the response lease.
type controlRead struct {
	readAuthorization
	charge int64
}

func (read *controlRead) begin(
	ctx context.Context, owner *Owner, kind requestKind, fence ServingFence,
	minimumApplied uint64, authorize ProposalAuthorization, charge int64,
) error {
	if err := owner.reservePendingRead(charge); err != nil {
		return err
	}
	read.charge = charge
	delivery := owner.acquireReadDelivery()
	reply, err := owner.enqueueRead(ctx, ownerRequest{
		kind: kind, group: fence.Group, reply: delivery.reply,
		read: readRequest{
			fence: fence, minimumApplied: minimumApplied, delivery: delivery, authorize: authorize,
		},
	}, delivery)
	if err != nil {
		return err
	}
	read.readAuthorization = reply.read
	return nil
}

func (read *controlRead) finish(owner *Owner) {
	read.generation.release()
	if read.charge != 0 {
		owner.releasePendingRead(read.charge)
	}
}

func (read *controlRead) lease(owner *Owner) *pointReadLease {
	charge := read.charge
	read.charge = 0
	return &pointReadLease{owner: owner, bytes: charge}
}
