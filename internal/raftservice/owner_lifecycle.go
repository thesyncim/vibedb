package raftservice

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/nodemem"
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
	for len(owner.parkedReads) > 0 {
		owner.failParkedReads(owner.parkedReads[len(owner.parkedReads)-1].group, closedErr.err)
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
