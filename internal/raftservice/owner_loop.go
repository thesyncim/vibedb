package raftservice

import (
	"context"
	"errors"
	"time"

	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
)

// ownerLoop holds the mutable state confined strictly to the single Owner.Run
// goroutine so event-loop helpers stay flat without closure capture overhead.
type ownerLoop struct {
	owner                 *Owner
	pending               raftmember.OutboundMessage
	readyBlocked          bool
	deferredReads         deferredReadIngress
	retryDeferredReads    bool
	ingressBarrier        ownerRequest
	ingressBarrierPending bool
	collector             proposalIngressCollector
	proposalWaves         proposalWaveTracker
	readWaves             readWaveTracker
	asyncNotify           <-chan struct{}
	asyncHost             asyncOwnerHost
	activeHost            activeTickHost
	hasActiveTick         bool
	wakeAllHost           wakeAllHost
	hasWakeAll            bool
}

func (loop *ownerLoop) handleRequest(request ownerRequest) error {
	err := loop.owner.handle(request)
	if errors.Is(err, errOwnerReadDeferred) {
		// ReadIndex is direct protocol input and cannot cross an uncaptured
		// Ready boundary. Keep the exact request, delivery, and ingress charge
		// alive; the event loop retries it after draining the Host.
		return err
	}
	if errors.Is(err, errOwnerTransferDeferred) {
		// The retained request, delivery, and ingress charge are owned by
		// pendingTransfers until cancellation or the one-way dispatch CAS.
		return nil
	}
	loop.owner.release(request.bytes)
	if request.kind == requestProposal && err == nil {
		loop.proposalWaves.stateFor(request.group).inFlight++
	}
	if request.async && err != nil {
		return err
	}
	return nil
}

func (loop *ownerLoop) failCollected(cause error) {
	for _, request := range loop.collector.requests {
		request.reply.send(ownerReply{err: cause})
		loop.owner.release(request.bytes)
	}
	loop.collector.reset()
}

func (loop *ownerLoop) flushCollected() error {
	for index, request := range loop.collector.requests {
		if err := loop.handleRequest(request); err != nil {
			closedErr := errors.Join(ErrOwnerClosed, err)
			for _, retained := range loop.collector.requests[index+1:] {
				retained.reply.send(ownerReply{err: closedErr})
				loop.owner.release(retained.bytes)
			}
			loop.collector.reset()
			return err
		}
	}
	loop.collector.reset()
	return nil
}

// evaluateProposalWave decides whether the buffered proposal wave in
// collector should flush immediately or stay open (non-blocking) for more
// concurrent clients to join. Single-client traffic (pending < 2 and
// state.concurrentUntil zero) always flushes immediately with zero wait.
func (loop *ownerLoop) evaluateProposalWave(now time.Time) bool {
	return loop.proposalWaves.evaluate(
		loop.owner, &loop.collector, loop.ingressBarrierPending, loop.asyncNotify != nil, now,
	)
}

// flushProposalWave flushes the currently collected proposal prefix.
// drainIngress must be false whenever the caller already holds a dequeued
// request or ordering barrier from owner.ingress; draining past a held
// request would reorder later ingress ahead of it or overwrite
// ingressBarrier.
func (loop *ownerLoop) dispatchOrBarrier(next ownerRequest) error {
	if next.kind == requestProposal {
		return loop.ingestProposal(next)
	}
	if leaderTransferRequest(next) {
		return loop.handleRequest(next)
	}
	if loop.collector.active() {
		if err := loop.flushProposalWave(false, false); err != nil {
			return err
		}
	}
	loop.ingressBarrier, loop.ingressBarrierPending = next, true
	return nil
}

func (loop *ownerLoop) flushProposalWave(timedOut, drainIngress bool) error {
	loop.proposalWaves.stopTimer()
	if !loop.collector.active() {
		return nil
	}
	var barrier ownerRequest
	barrierPresent := false
	var drainErr error
	if drainIngress && !loop.ingressBarrierPending && !loop.collector.full() {
		barrier, barrierPresent, drainErr = loop.collector.drain(loop.owner.ingress, loop.handleRequest)
	}
	if drainErr != nil && !errors.Is(drainErr, errOwnerReadDeferred) {
		loop.failCollected(errors.Join(ErrOwnerClosed, drainErr))
		return drainErr
	}
	if errors.Is(drainErr, errOwnerReadDeferred) {
		loop.deferredReads.retain(barrier)
	}
	loop.proposalWaves.recordFlush(loop.owner, loop.collector.group, len(loop.collector.requests), timedOut)
	if err := loop.flushCollected(); err != nil {
		return err
	}
	if errors.Is(drainErr, errOwnerReadDeferred) {
		return nil
	}
	if barrierPresent {
		if barrier.kind == requestProposal && proposalIngressCandidate(barrier) {
			loop.collector.start(barrier)
		} else if barrier.kind == requestProposal || leaderTransferRequest(barrier) {
			if err := loop.handleRequest(barrier); err != nil {
				return err
			}
		} else {
			loop.ingressBarrier, loop.ingressBarrierPending = barrier, true
		}
	}
	return nil
}

func (loop *ownerLoop) ingestProposal(request ownerRequest) error {
	for {
		if !proposalIngressCandidate(request) {
			if loop.collector.active() {
				if err := loop.flushProposalWave(false, false); err != nil {
					return err
				}
			}
			return loop.handleRequest(request)
		}
		if loop.collector.active() && !loop.collector.accepts(request) {
			if err := loop.flushProposalWave(false, false); err != nil {
				return err
			}
		}
		if loop.collector.active() {
			loop.collector.append(request)
		} else {
			loop.collector.start(request)
		}
		barrier, barrierPresent, drainErr := loop.collector.drain(loop.owner.ingress, loop.handleRequest)
		if drainErr != nil && !errors.Is(drainErr, errOwnerReadDeferred) {
			loop.failCollected(errors.Join(ErrOwnerClosed, drainErr))
			return drainErr
		}
		if errors.Is(drainErr, errOwnerReadDeferred) {
			loop.deferredReads.retain(barrier)
			return loop.flushProposalWave(false, false)
		}
		if barrierPresent {
			if err := loop.flushProposalWave(false, false); err != nil {
				return err
			}
			if barrier.kind == requestProposal {
				request = barrier
				continue
			}
			if leaderTransferRequest(barrier) {
				return loop.handleRequest(barrier)
			}
			loop.ingressBarrier, loop.ingressBarrierPending = barrier, true
			return nil
		}
		if loop.evaluateProposalWave(time.Now()) {
			return loop.flushProposalWave(false, false)
		}
		return nil
	}
}

// admitIngressTurn performs one nonblocking, bounded admission quantum after
// Host admits a proposal prefix or reaches its progress quantum. It exposes
// queued reads and peer traffic without waiting for the Host to become idle,
// and queued proposals to the Runtime's bounded late-join opportunity.
func (loop *ownerLoop) admitIngressTurn() error {
	if loop.ingressBarrierPending {
		return nil
	}
	select {
	case request := <-loop.owner.ingress:
		loop.readyBlocked = false
		if readIngressCandidate(request) || request.kind == requestReadAuthorityValidate || request.kind == requestInbound {
			if err := loop.handleRequest(request); err != nil {
				if errors.Is(err, errOwnerReadDeferred) {
					loop.deferredReads.retain(request)
					return nil
				}
				return err
			}
			return nil
		}
		if leaderTransferRequest(request) {
			// Transfer preparation is retained in its own bounded table.
			// Holding it outside ingressBarrier keeps ticks and peer messages
			// flowing while the election promise or Ready boundary drains.
			return loop.handleRequest(request)
		}
		if request.kind != requestProposal {
			if loop.collector.active() {
				if err := loop.flushProposalWave(false, false); err != nil {
					return err
				}
			}
			// Retain the first control request as an exact ordering barrier
			// until Host has drained Ready; campaign, membership, and schema
			// controls must not be attempted between capture and its durability
			// boundary.
			loop.ingressBarrier, loop.ingressBarrierPending = request, true
			return nil
		}
		return loop.ingestProposal(request)
	default:
	}
	return nil
}

func (loop *ownerLoop) offerTicks() error {
	// A logical pulse reclaims context-abandoned parked reads even on a
	// group whose apply never advances again, and re-checks the rest. It
	// never bounds a wait: only the caller's context does.
	if loop.owner.parkedReadItems.Load() != 0 {
		loop.owner.sweepParkedReads()
	}
	if loop.hasActiveTick {
		_, _, err := loop.activeHost.RequestTickActive()
		return err
	}
	for _, group := range loop.owner.groups {
		switch err := loop.owner.host.RequestTick(group); err {
		case nil:
		case multiraft.ErrQueueFull, multiraft.ErrGroupBusy:
			// A pulse is an offer. Existing admitted work remains owned by
			// Host, and a later pulse may offer another tick.
		default:
			return err
		}
	}
	return nil
}

func (loop *ownerLoop) flushReadWave() {
	loop.readWaves.flush(loop.owner, &loop.deferredReads)
}

func (loop *ownerLoop) drainOutbound(ctx context.Context) error {
	owner := loop.owner
	for outboundTurns := 0; outboundTurns < ownerProgressQuantum; outboundTurns++ {
		if loop.pending.Message == nil && loop.pending.Authority == nil {
			outbound, ok := owner.host.PopOutbound()
			if !ok {
				break
			}
			size := raftauthority.CanonicalMessageBytes
			var err error
			if (outbound.Message == nil) == (outbound.Authority == nil) {
				err = ErrInvalidOwner
			} else if outbound.Message != nil {
				size, err = raftmember.MeasureOrdinaryMessage(outbound.Message)
			}
			if err != nil || int64(size) > owner.limits.MaxPendingOutboundBytes {
				return errors.Join(ErrInvalidOwner, err)
			}
			loop.pending = outbound
		}
		if owner.outbound == nil {
			return errors.New("raftservice: outbound message has no transport")
		}
		err := owner.outbound.Send(loop.pending)
		if slot := loop.pending.AuthoritySlot; slot != nil && (err == nil || err == rafttransport.ErrBackpressure) {
			slot.Release()
		}
		if slot := loop.pending.HeartbeatSlot; slot != nil && (err == nil || err == rafttransport.ErrBackpressure) {
			slot.Release()
		}
		switch err {
		case nil:
			loop.pending = raftmember.OutboundMessage{}
		case rafttransport.ErrBackpressure:
			// Send refused ownership of this ordinary network packet. Raft
			// repairs packet loss; retaining it here would block unrelated
			// peers and all Host progress behind one isolated destination.
			// Accepted transport frames, durable Ready, ingress and results
			// remain owned by their existing queues. MeasureOrdinaryMessage
			// excludes snapshots before Send. Wrapped/mixed faults stay fatal.
			loop.pending = raftmember.OutboundMessage{}
		case rafttransport.ErrTransportClosed:
			// The shared transport may observe shutdown before this owner.
			// Only that exact cancellation race is expected; an independently
			// closed transport remains a fatal component failure.
			if cause := context.Cause(ctx); cause != nil {
				return cause
			}
			return err
		default:
			return err
		}
	}
	return nil
}

func (loop *ownerLoop) handleInboundOrReadBurst(request ownerRequest) error {
	owner := loop.owner
	var releasedItems int
	var releasedBytes int64
	cur := request
	for burst := 0; ; burst++ {
		err := owner.handle(cur)
		if errors.Is(err, errOwnerReadDeferred) {
			loop.deferredReads.retain(cur)
		} else if !errors.Is(err, errOwnerTransferDeferred) {
			releasedItems++
			releasedBytes += cur.bytes
			if cur.async && err != nil {
				owner.releaseBatch(releasedItems, releasedBytes)
				return err
			}
		}
		if burst >= 31 {
			break
		}
		select {
		case next := <-owner.ingress:
			if next.kind == requestInbound || next.kind == requestReadAuthorityValidate {
				cur = next
				continue
			}
			if next.kind == requestReadLinear && !next.read.forceReadIndex && next.read.delivery != nil {
				if owner.pendingReads.len > 0 || len(loop.readWaves.pending) > 0 {
					loop.readWaves.pending = append(loop.readWaves.pending, next)
					loop.readWaves.armTimer(time.Now(), 35*time.Microsecond)
					break
				}
				cur = next
				continue
			}
			if readIngressCandidate(next) {
				cur = next
				continue
			}
			owner.releaseBatch(releasedItems, releasedBytes)
			releasedItems, releasedBytes = 0, 0
			if len(loop.readWaves.pending) > 0 {
				loop.flushReadWave()
			}
			if err := loop.dispatchOrBarrier(next); err != nil {
				return err
			}
		default:
		}
		break
	}
	if releasedItems > 0 {
		owner.releaseBatch(releasedItems, releasedBytes)
	}
	return nil
}

func (owner *Owner) settleOrSend(request ownerRequest, reply ownerReply) {
	if request.read.delivery != nil {
		owner.settleReadDelivery(request.read.delivery, reply)
	} else {
		request.reply.send(reply)
	}
}

func (loop *ownerLoop) cleanup(runErr error) {
	loop.proposalWaves.close()
	loop.readWaves.close()
	closedErr := errors.Join(ErrOwnerClosed, runErr)
	if loop.collector.active() {
		loop.failCollected(closedErr)
	}
	loop.owner.finishPendingLeaderTransfers(closedErr)
	reply := ownerReply{err: closedErr}
	for _, request := range loop.readWaves.pending {
		loop.owner.settleReadDelivery(request.read.delivery, reply)
		loop.owner.release(request.bytes)
	}
	clear(loop.readWaves.pending)
	loop.readWaves.pending = nil
	for _, request := range loop.deferredReads.requests {
		loop.owner.settleReadDelivery(request.read.delivery, reply)
		loop.owner.release(request.bytes)
	}
	if loop.ingressBarrierPending {
		loop.owner.settleOrSend(loop.ingressBarrier, reply)
		loop.owner.release(loop.ingressBarrier.bytes)
		loop.ingressBarrier = ownerRequest{}
		loop.ingressBarrierPending = false
	}
}

// quiescenceEntries reports how many times any group on this owner's Host
// entered quiescence. Without a counting Host it returns a value that differs
// on every call, so liveness keeps re-reporting a standing lapse.
func (owner *Owner) quiescenceEntries() uint64 {
	if counter, ok := owner.host.(quiescenceEntriesHost); ok {
		return counter.QuiescenceEntries()
	}
	return owner.uncountedEntries.Add(1)
}

// applyNodeWakes runs on the owner goroutine and wakes the quiesced groups
// the pending node events select.
//
// Liveness reports a standing lapse again only after the Host's entry count
// moved (peerLiveness.check). A lapse reported again with the count unchanged
// since this owner's last scan for that node, as on a renewed lapse edge, is
// skipped too: after one scan woke every group that peer leads, none of them
// can be quiesced again without a new entry into quiescence.
func (owner *Owner) applyNodeWakes() {
	led, member, resolver := owner.nodeWakes.take()
	entries, counted := uint64(0), false
	if counter, ok := owner.host.(quiescenceEntriesHost); ok {
		entries, counted = counter.QuiescenceEntries(), true
	}
	if counted {
		kept := led[:0]
		for i := range led {
			node := led[i]
			if scanned, ok := owner.scannedLed.Get(node[:]); ok && scanned == entries {
				continue
			}
			kept = append(kept, node)
		}
		led = kept
	}
	if len(led) != 0 || len(member) != 0 {
		if host, ok := owner.host.(quiescentWakeHost); ok {
			host.WakeQuiescentGroups(nodeWakeMatch(resolver, led, member))
		} else if all, ok := owner.host.(wakeAllHost); ok {
			all.WakeAll()
		}
		if counted {
			for i := range led {
				node := led[i]
				owner.scannedLed.Put(node[:], entries)
			}
		}
	}
	owner.nodeWakes.release(led, member)
}
