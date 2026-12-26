package raftservice

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/nodemem"
	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/rafttransport"
)

const (
	ownerGenStateShift = 62
	ownerGenPinMask    = (uint64(1) << ownerGenStateShift) - 1

	ownerGenActive          uint64 = 0 << ownerGenStateShift
	ownerGenFenced          uint64 = 1 << ownerGenStateShift
	ownerGenQuiescing       uint64 = 2 << ownerGenStateShift
	ownerGenFencedQuiescing uint64 = 3 << ownerGenStateShift
	ownerGenStateMask       uint64 = 3 << ownerGenStateShift
)

// ownerGeneration packs its 4-state lifecycle (Active, Fenced, Quiescing,
// FencedQuiescing) in the top 2 bits and its active pin count in the low 62
// bits of a single atomic.Uint64. This makes acquire/quiesce/fence/resume
// single-word atomic transitions with zero spurious cross-atomic failures.
type ownerGeneration struct {
	state atomic.Uint64
}

func (generation *ownerGeneration) active() bool {
	return generation != nil && generation.state.Load()&ownerGenStateMask == ownerGenActive
}

func (generation *ownerGeneration) isQuiescing() bool {
	return generation != nil && generation.state.Load() >= ownerGenQuiescing
}

func (generation *ownerGeneration) pinCount() uint64 {
	if generation == nil {
		return 0
	}
	return generation.state.Load() & ownerGenPinMask
}

func (generation *ownerGeneration) acquire() bool {
	if generation == nil {
		return false
	}
	for {
		cur := generation.state.Load()
		if cur&ownerGenStateMask != ownerGenActive {
			return false
		}
		if generation.state.CompareAndSwap(cur, cur+1) {
			return true
		}
	}
}

func (generation *ownerGeneration) release() {
	if generation != nil {
		generation.state.Add(^uint64(0))
	}
}

func (generation *ownerGeneration) fence() {
	if generation == nil {
		return
	}
	for {
		cur := generation.state.Load()
		state := cur & ownerGenStateMask
		if state == ownerGenFenced || state == ownerGenFencedQuiescing {
			return
		}
		nextState := ownerGenFenced
		if state == ownerGenQuiescing {
			nextState = ownerGenFencedQuiescing
		}
		if generation.state.CompareAndSwap(cur, nextState|(cur&ownerGenPinMask)) {
			return
		}
	}
}

func (generation *ownerGeneration) quiesce() bool {
	if generation == nil {
		return false
	}
	for {
		cur := generation.state.Load()
		if cur&ownerGenPinMask != 0 {
			return false
		}
		switch cur & ownerGenStateMask {
		case ownerGenActive:
			if generation.state.CompareAndSwap(cur, ownerGenQuiescing) {
				return true
			}
		case ownerGenFenced:
			if generation.state.CompareAndSwap(cur, ownerGenFencedQuiescing) {
				return true
			}
		default:
			return false
		}
	}
}

func (generation *ownerGeneration) resume() {
	if generation != nil {
		generation.state.CompareAndSwap(ownerGenQuiescing, ownerGenActive)
	}
}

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
				if len(owner.pendingReads) > 0 || len(loop.readWaves.pending) > 0 {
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
			if next.kind == requestProposal {
				if err := loop.ingestProposal(next); err != nil {
					return err
				}
			} else if leaderTransferRequest(next) {
				if err := loop.handleRequest(next); err != nil {
					return err
				}
			} else {
				if loop.collector.active() {
					if err := loop.flushProposalWave(false, false); err != nil {
						return err
					}
				}
				loop.ingressBarrier, loop.ingressBarrierPending = next, true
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
		if loop.ingressBarrier.read.delivery != nil {
			loop.owner.settleReadDelivery(loop.ingressBarrier.read.delivery, reply)
		} else {
			loop.ingressBarrier.reply.send(reply)
		}
		loop.owner.release(loop.ingressBarrier.bytes)
		loop.ingressBarrier = ownerRequest{}
		loop.ingressBarrierPending = false
	}
}

// Run becomes the sole Host owner until ctx is canceled or a terminal lane
// failure occurs. It may be called exactly once.
func (owner *Owner) Run(ctx context.Context) (runErr error) {
	if owner == nil || ctx == nil {
		return ErrInvalidOwner
	}
	owner.mu.Lock()
	if owner.state != ownerReady {
		owner.mu.Unlock()
		return ErrOwnerClosed
	}
	owner.state = ownerRunning
	owner.stateAtomic.Store(uint32(ownerRunning))
	if owner.transferNotify == nil {
		owner.transferNotify = make(chan struct{}, 1)
	}
	close(owner.ready)
	owner.mu.Unlock()
	if err := owner.syncMembershipAuthorities(); err != nil {
		return owner.stop(err)
	}

	loop := ownerLoop{
		owner:         owner,
		deferredReads: newDeferredReadIngress(owner.limits.MaxIngressItems),
		collector:     newProposalIngressCollector(owner.limits.MaxIngressItems),
	}
	if host, ok := owner.host.(asyncOwnerHost); ok {
		loop.asyncHost = host
		loop.asyncNotify = host.AsyncNotify()
	}
	loop.activeHost, loop.hasActiveTick = owner.host.(activeTickHost)
	loop.wakeAllHost, loop.hasWakeAll = owner.host.(wakeAllHost)
	defer func() {
		loop.cleanup(runErr)
	}()

	busyTurns := 0
	for {
		if cause := context.Cause(ctx); cause != nil {
			return owner.stop(cause)
		}
		if owner.wakeAllPending.Swap(false) {
			if loop.hasWakeAll {
				loop.wakeAllHost.WakeAll()
			}
			loop.readyBlocked = false
		}
		if owner.nodeWakePending.Swap(false) {
			owner.applyNodeWakes()
			loop.readyBlocked = false
		}
		if err := owner.advancePendingLeaderTransfers(); err != nil {
			return owner.stop(err)
		}
		// A continuously runnable Host or outbound queue must not starve SQL
		// admission, authority validation, deferred reads, ticks, or async
		// completions. Control requests retain their existing Ready barrier.
		if busyTurns == ownerProgressQuantum {
			busyTurns = 0
			if _, err := loop.deferredReads.retry(loop.handleRequest); err != nil {
				return owner.stop(err)
			}
			if err := loop.admitIngressTurn(); err != nil {
				return owner.stop(err)
			}
			select {
			case _, ok := <-loop.asyncNotify:
				if !ok {
					loop.asyncNotify, loop.asyncHost = nil, nil
				} else {
					loop.readyBlocked = false
					loop.asyncHost.WakePipelined()
				}
			default:
			}
			// Service both sources once. A permanently ready async channel
			// must not compete with a pending tick for the fairness turn.
			// A control barrier must drain a finite prefix of Host work. Keep
			// the pulse pending until that barrier runs: adding fresh timer work
			// here can prevent the drain forever while peer ingress is fenced.
			if !loop.ingressBarrierPending {
				select {
				case _, ok := <-owner.pulse:
					if !ok {
						owner.pulse = nil
					} else {
						loop.readyBlocked = false
						if err := loop.offerTicks(); err != nil {
							return owner.stop(err)
						}
					}
				default:
				}
			}
		}
		busyTurns++
		if err := loop.drainOutbound(ctx); err != nil {
			return owner.stop(err)
		}

		if !loop.readyBlocked {
			progress, done, err := owner.host.RunOne()
			owner.metrics.observeProgress(progress, done, err)
			switch {
			case errors.Is(err, multiraft.ErrOutboxFull):
				// The next loop transfers one Host-owned message into the retained
				// slot before entering RunOne again.
				continue
			case errors.Is(err, nodemem.ErrRaftMemory):
				// ShareRaft proposal refusal rejects only the over-budget
				// proposal and must not stall Ready or sibling groups.
				continue
			case errors.Is(err, raftmember.ErrRuntimeFailed),
				errors.Is(err, raftmember.ErrRuntimeClosed),
				errors.Is(err, multiraft.ErrHostClosed):
				return owner.stop(err)
			case err != nil:
				// Runtime persistence and retryable result-settlement boundaries
				// retain the exact Ready phase. Do not spin on a failed device or
				// sink: the next bounded ingress event or logical pulse retries it.
				loop.readyBlocked = true
			case done:
				loop.retryDeferredReads = true
				if err := owner.syncMembershipAuthority(progress.Group); err != nil {
					return owner.stop(err)
				}
				owner.finishReadOutcomes(progress.ReadOutcomes)
				raftmodel.ReleaseReadOutcomes(progress.ReadOutcomes)
				if len(loop.readWaves.pending) > 0 && len(owner.pendingReads) == 0 {
					loop.flushReadWave()
				}
				// Published apply and term changes are only observable after a
				// completed Host turn for that group, so every such turn (not
				// only those reporting applied entries) re-evaluates its parked
				// applied-floor reads.
				if owner.parkedReadItems.Load() != 0 {
					owner.settleParkedReads(progress.Group)
				}
				// The same turn boundary retires an applied clock tick.
				if owner.closedTimestampWork != 0 {
					owner.observeClosedTimestampTurn(progress.Group)
				}
				if owner.metrics != nil && owner.metrics.Leaders.active() {
					if status, err := owner.host.Status(progress.Group); err == nil {
						owner.metrics.Leaders.observe(status, progress.Group)
					}
				}
				if progress.AppliedCount > 0 {
					state := loop.proposalWaves.stateFor(progress.Group)
					if progress.AppliedCount >= state.inFlight {
						state.inFlight = 0
					} else {
						state.inFlight -= progress.AppliedCount
					}
					if loop.collector.active() && loop.collector.group == progress.Group && loop.evaluateProposalWave(time.Now()) {
						if err := loop.flushProposalWave(false, true); err != nil {
							return owner.stop(err)
						}
					}
				}
				if progress.Kind == multiraft.ProgressProposal {
					if err := loop.admitIngressTurn(); err != nil {
						return owner.stop(err)
					}
				}
				continue
			}
		}

		if loop.collector.active() {
			now := time.Now()
			if loop.proposalWaves.expired(now) {
				if err := loop.flushProposalWave(true, true); err != nil {
					return owner.stop(err)
				}
				continue
			}
			if loop.evaluateProposalWave(now) {
				if err := loop.flushProposalWave(false, true); err != nil {
					return owner.stop(err)
				}
				continue
			}
		}

		if loop.readWaves.readyToFlush(len(owner.pendingReads)) {
			loop.flushReadWave()
			continue
		}

		if loop.retryDeferredReads && !loop.readyBlocked {
			loop.retryDeferredReads = false
			progressed, err := loop.deferredReads.retry(loop.handleRequest)
			if err != nil {
				return owner.stop(err)
			}
			if progressed {
				continue
			}
		}

		if loop.ingressBarrierPending {
			if loop.collector.active() {
				if err := loop.flushProposalWave(false, false); err != nil {
					return owner.stop(err)
				}
			}
			if len(loop.readWaves.pending) > 0 {
				loop.flushReadWave()
			}
			request := loop.ingressBarrier
			loop.ingressBarrier = ownerRequest{}
			loop.ingressBarrierPending = false
			loop.readyBlocked = false
			if err := loop.handleRequest(request); err != nil {
				if errors.Is(err, errOwnerReadDeferred) {
					loop.deferredReads.retain(request)
					loop.retryDeferredReads = true
					continue
				}
				return owner.stop(err)
			}
			continue
		}

		select {
		case <-ctx.Done():
			return owner.stop(context.Cause(ctx))
		case <-loop.proposalWaves.timerC:
			loop.proposalWaves.timerC = nil
			loop.proposalWaves.deadline = time.Time{}
			loop.readyBlocked = false
			loop.retryDeferredReads = true
			if err := loop.flushProposalWave(true, true); err != nil {
				return owner.stop(err)
			}
			continue
		case <-loop.readWaves.timerC:
			loop.readWaves.timerC = nil
			loop.readyBlocked = false
			loop.retryDeferredReads = true
			loop.flushReadWave()
			continue
		case <-owner.wakeAllNotify:
			if owner.wakeAllPending.Swap(false) && loop.hasWakeAll {
				loop.wakeAllHost.WakeAll()
			}
			if owner.nodeWakePending.Swap(false) {
				owner.applyNodeWakes()
			}
			loop.readyBlocked = false
			continue
		case <-owner.transferNotify:
			// A retained transfer needs another bounded visit. Give any already
			// queued ingress the same turn before returning to Host: the wake is
			// advisory, and selecting it ahead of ingress must not turn the finite
			// transfer sweep into an ingress starvation point.
			loop.readyBlocked = false
			loop.retryDeferredReads = true
			if err := loop.admitIngressTurn(); err != nil {
				return owner.stop(err)
			}
			continue
		case _, ok := <-loop.asyncNotify:
			if !ok {
				loop.asyncNotify = nil
				loop.asyncHost = nil
				continue
			}
			loop.readyBlocked = false
			loop.retryDeferredReads = true
			loop.asyncHost.WakePipelined()
		case request := <-owner.ingress:
			loop.readyBlocked = false
			loop.retryDeferredReads = true
			if !proposalIngressCandidate(request) {
				if request.kind == requestReadLinear && !request.read.forceReadIndex && request.read.delivery != nil {
					trailing, hasTrailing := loop.readWaves.collect(owner, request)
					if loop.readWaves.shouldFlush(owner, trailing, hasTrailing) {
						loop.flushReadWave()
					}
					if hasTrailing {
						if trailing.kind == requestProposal {
							if err := loop.ingestProposal(trailing); err != nil {
								return owner.stop(err)
							}
						} else if trailing.kind == requestInbound || trailing.kind == requestReadAuthorityValidate ||
							leaderTransferRequest(trailing) || readIngressCandidate(trailing) {
							if err := loop.handleRequest(trailing); err != nil {
								if errors.Is(err, errOwnerReadDeferred) {
									loop.deferredReads.retain(trailing)
									continue
								}
								return owner.stop(err)
							}
						} else {
							if loop.collector.active() {
								if err := loop.flushProposalWave(false, false); err != nil {
									return owner.stop(err)
								}
							}
							loop.ingressBarrier, loop.ingressBarrierPending = trailing, true
						}
					}
					continue
				}
				if request.kind == requestInbound || readIngressCandidate(request) || request.kind == requestReadAuthorityValidate {
					if err := loop.handleInboundOrReadBurst(request); err != nil {
						return owner.stop(err)
					}
					continue
				}
				if loop.collector.active() {
					if err := loop.flushProposalWave(false, false); err != nil {
						return owner.stop(err)
					}
				}
				if len(loop.readWaves.pending) > 0 {
					loop.flushReadWave()
				}
				if err := loop.handleRequest(request); err != nil {
					if errors.Is(err, errOwnerReadDeferred) {
						loop.deferredReads.retain(request)
						continue
					}
					return owner.stop(err)
				}
				continue
			}
			if len(loop.readWaves.pending) > 0 {
				loop.flushReadWave()
			}
			if err := loop.ingestProposal(request); err != nil {
				return owner.stop(err)
			}
		case _, ok := <-owner.pulse:
			loop.readyBlocked = false
			loop.retryDeferredReads = true
			if !ok {
				owner.pulse = nil
				continue
			}
			if err := loop.offerTicks(); err != nil {
				return owner.stop(err)
			}
		}
	}
}

func (owner *Owner) stop(cause error) error {
	if cause == nil {
		cause = ErrOwnerClosed
	}
	// Invalidate all serving capabilities before transfer cleanup or Host.Close;
	// those paths may release lower-level Runtime state but must never leave a
	// caller with a usable permit during shutdown.
	owner.revokeAllServingFencePermits()
	// Resolve retained pre-admission transfers while the Host is still live so
	// their exact guards can be canceled. A dispatched transfer is already
	// synchronous and therefore cannot remain in this table.
	owner.finishPendingLeaderTransfers(errors.Join(ErrOwnerClosed, cause))
	// Close is serialized with every earlier Host call. Its serving lifecycle
	// callbacks resolve queued proposals and terminate admitted attempts that
	// can no longer apply locally before Done becomes observable.
	cause = errors.Join(cause, owner.host.Close())
	owner.mu.Lock()
	if owner.state != ownerClosed {
		owner.state = ownerClosed
		owner.stateAtomic.Store(uint32(ownerClosed))
		owner.failure = cause
		close(owner.done)
	}
	owner.mu.Unlock()
	// Mark every publish stripe closed and wait for in-flight non-blocking
	// enqueues to exit before draining owner.ingress.
	owner.closePublishGate()
	closedErr := ownerReply{err: errors.Join(ErrOwnerClosed, cause)}
	for key, delivery := range owner.pendingReads {
		delete(owner.pendingReads, key)
		group := delivery.serving.Identity.Group
		owner.settleReadDelivery(delivery, closedErr)
		if waiters := owner.sharedBarrierWaiters[key]; len(waiters) != 0 {
			for _, waiter := range waiters {
				owner.settleReadDelivery(waiter, closedErr)
			}
			owner.sharedReadWaiterCount -= len(waiters)
			delete(owner.sharedBarrierWaiters, key)
			owner.releaseSharedBarrierSlice(waiters)
		}
		if shared, ok := owner.inflightBarrier[group]; ok && shared.context == key {
			delete(owner.inflightBarrier, group)
		}
	}
	for group := range owner.parkedReads {
		owner.failParkedReads(group, closedErr.err)
	}
	for {
		select {
		case request := <-owner.ingress:
			if request.read.delivery != nil {
				owner.settleReadDelivery(request.read.delivery, closedErr)
			} else {
				request.reply.send(closedErr)
			}
			owner.release(request.bytes)
		default:
			return cause
		}
	}
}

// Campaign requests an election through the serialized lane.
func (owner *Owner) Campaign(ctx context.Context, group raftmember.GroupKey) error {
	_, err := owner.enqueue(ctx, ownerRequest{
		kind: requestCampaign, group: group,
	})
	return err
}

// WakeGroup immediately un-quiesces one idle group through the serialized lane
// so periodic ticking and Ready progress resume on the very next cycle.
func (owner *Owner) WakeGroup(ctx context.Context, group raftmember.GroupKey) error {
	_, err := owner.enqueue(ctx, ownerRequest{
		kind: requestWakeGroup, group: group,
	})
	return err
}

// NotifyPeerDisconnect signals the owner without blocking to wake all live
// groups and reset idle quiescence counters after a peer transport disconnect.
func (owner *Owner) NotifyPeerDisconnect() {
	if owner == nil {
		return
	}
	owner.wakeAllPending.Store(true)
	if owner.wakeAllNotify != nil {
		select {
		case owner.wakeAllNotify <- struct{}{}:
		default:
		}
	}
}

// notifyNodeWake records one node-scoped liveness wake and signals the owner
// without blocking. The pending set is level-triggered: a coalesced signal
// never loses a node.
func (owner *Owner) notifyNodeWake(node rafttransport.NodeID, kind nodeWakeKind) {
	if owner == nil {
		return
	}
	owner.nodeWakes.add(node, kind)
	owner.nodeWakePending.Store(true)
	if owner.wakeAllNotify != nil {
		select {
		case owner.wakeAllNotify <- struct{}{}:
		default:
		}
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
		for node := range led {
			if scanned, ok := owner.scannedLed.Get(node[:]); ok && scanned == entries {
				delete(led, node)
			}
		}
	}
	if len(led) != 0 || len(member) != 0 {
		if host, ok := owner.host.(quiescentWakeHost); ok {
			host.WakeQuiescentGroups(nodeWakeMatch(resolver, led, member))
		} else if all, ok := owner.host.(wakeAllHost); ok {
			all.WakeAll()
		}
		if counted {
			for node := range led {
				owner.scannedLed.Put(node[:], entries)
			}
		}
	}
	owner.nodeWakes.release(led, member)
}
