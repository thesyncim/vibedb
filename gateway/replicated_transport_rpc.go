package gateway

import (
	"context"
	"time"

	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
)

func (client *AuthenticatedReplicatedClient) acquireMuxConn(
	ctx context.Context,
	endpoint ReplicatedEndpoint,
	control bool,
) (*pooledMuxReplicatedConn, error) {
	if client == nil || ctx == nil || !validAuthenticatedEndpoint(endpoint) {
		return nil, ErrReplicatedTLSProfile
	}
	physical := replicatedTransportEndpoint{node: endpoint.Node, address: endpoint.Address}
	for {
		now := time.Now()
		if client.closed.Load() {
			return nil, ErrReplicatedTLSProfile
		}

		// Fast path: pick a healthy multiplexed connection without client.mu.
		if ep := client.lookupEndpoint(physical); ep != nil {
			mc, expiredConns, closedErr, expired, becameEmpty := client.tryPickMuxConn(ep, now, control, false)
			closeExpiredMuxConns(expiredConns)
			if expired > 0 {
				if becameEmpty {
					client.maybePruneEmptyEndpoint(ep)
				}
				if client.waiters.Load() > 0 {
					client.signalWaiters()
				}
			}
			if closedErr != nil {
				return nil, closedErr
			}
			if mc != nil {
				return mc, nil
			}
		}

		// Slow path: coordinate dial/handshake, eviction, or fall back to least-loaded conn.
		client.mu.Lock()
		if client.closed.Load() {
			client.mu.Unlock()
			return nil, ErrReplicatedTLSProfile
		}
		var expiredConns []*pooledMuxReplicatedConn
		ep := client.lookupEndpoint(physical)
		if ep != nil {
			mc, exp, closedErr, expired, becameEmpty := client.tryPickMuxConn(ep, now, control, false)
			expiredConns = append(expiredConns, exp...)
			if expired > 0 {
				if becameEmpty {
					client.pruneEmptyEndpointLocked(ep)
					ep = nil
				}
				client.signalLocked()
			}
			if closedErr != nil {
				client.mu.Unlock()
				closeExpiredMuxConns(expiredConns)
				return nil, closedErr
			}
			if mc != nil {
				client.mu.Unlock()
				closeExpiredMuxConns(expiredConns)
				return mc, nil
			}
		}

		epCount := 0
		if ep != nil {
			ep.mu.Lock()
			epCount = ep.count
			ep.mu.Unlock()
		}

		// If this endpoint already reached maxPerEndpoint, queue directly on
		// the least-loaded existing multiplexed connection (its freeSlots
		// channel enforces strict MaxInFlight backpressure + ctx cancellation).
		// If all epCount slots are currently dialing or draining (none live yet),
		// fall through to the bounded waiter block instead of spin-looping.
		if ep != nil && epCount >= client.maxPerEndpoint {
			mc, exp, closedErr, expired, becameEmpty := client.tryPickMuxConn(ep, now, control, true)
			expiredConns = append(expiredConns, exp...)
			if expired > 0 {
				if becameEmpty {
					client.pruneEmptyEndpointLocked(ep)
				}
				client.signalLocked()
			}
			if closedErr != nil {
				client.mu.Unlock()
				closeExpiredMuxConns(expiredConns)
				return nil, closedErr
			}
			if mc != nil {
				client.mu.Unlock()
				closeExpiredMuxConns(expiredConns)
				return mc, nil
			}
			if expired > 0 {
				client.mu.Unlock()
				closeExpiredMuxConns(expiredConns)
				continue
			}
		} else {
			dataRoom := control || client.dataActiveConns.Load() < int64(client.maxConnections-client.controlReserve)
			handshakeRoom := (control || client.dataHandshakes < client.maxHandshakes-client.handshakeReserve) &&
				client.handshakes < client.maxHandshakes
			canCreate := dataRoom && handshakeRoom
			if canCreate && client.total.Load() >= int64(client.maxConnections) {
				client.evictOldestIdleLocked()
			}
			if canCreate && client.total.Load() < int64(client.maxConnections) {
				ep = client.getOrCreateEndpointLocked(physical)
				client.total.Add(1)
				ep.mu.Lock()
				ep.count++
				ep.mu.Unlock()
				client.handshakes++
				if !control {
					client.dataHandshakes++
					client.dataActiveConns.Add(1)
				}
				if client.handshakes > client.peakHandshakes {
					client.peakHandshakes = client.handshakes
				}
				authenticate, generation := client.authenticate, client.generation.Load()
				client.mu.Unlock()
				closeExpiredMuxConns(expiredConns)

				raw, err := client.dial(ctx, endpoint.Address)
				if err == nil && raw == nil {
					err = ErrReplicatedTLSProfile
				}
				if err != nil {
					if raw != nil {
						_ = raw.Close()
					}
					client.mu.Lock()
					client.releaseHandshakeReservationLocked(ep, control)
					client.mu.Unlock()
					client.handshakeFailures.Add(1)
					return nil, err
				}
				authenticated, err := authenticate(ctx, raw, endpoint.Node, rafttransport.TrafficShardNative, client.handshakeDeadline)
				if err == nil && (authenticated == nil || authenticated.PeerIdentity().Node != endpoint.Node ||
					authenticated.TrafficClass() != rafttransport.TrafficShardNative) {
					if authenticated != nil {
						_ = authenticated.Close()
					}
					err = ErrReplicatedTLSProfile
				}
				if err != nil {
					client.mu.Lock()
					client.releaseHandshakeReservationLocked(ep, control)
					client.mu.Unlock()
					client.handshakeFailures.Add(1)
					return nil, err
				}

				mux, muxErr := shardservice.NewReplicatedMuxConn(authenticated, shardservice.ReplicatedMuxOptions{
					MaxInFlight:        client.effectiveMaxInFlight(),
					DisableRouteHandle: client.disableRouteHandle,
					ReadBufferBytes:    replicatedTransportReadBufferBytes,
				})
				if muxErr != nil {
					_ = authenticated.Close()
					client.mu.Lock()
					client.releaseHandshakeReservationLocked(ep, control)
					client.mu.Unlock()
					client.handshakeFailures.Add(1)
					return nil, muxErr
				}

				client.mu.Lock()
				client.handshakes--
				if !control {
					client.dataHandshakes--
				}
				if client.closed.Load() || generation != client.generation.Load() {
					if !control {
						client.dataActiveConns.Add(-1)
					}
					client.total.Add(-1)
					var reuses uint64
					ep.mu.Lock()
					ep.count--
					empty := ep.count == 0 && !ep.removed
					if empty {
						ep.removed = true
						reuses = ep.reuses
						ep.reuses = 0
					}
					ep.mu.Unlock()
					if reuses != 0 {
						client.retiredReuses.Add(reuses)
					}
					if empty {
						client.unlinkRingLocked(ep)
						client.deleteEndpointFromShard(ep)
					}
					client.signalLocked()
					client.mu.Unlock()
					_ = mux.Close()
					return nil, ErrReplicatedTLSProfile
				}

				mc := &pooledMuxReplicatedConn{
					conn:       authenticated,
					mux:        mux,
					endpoint:   physical,
					pool:       ep,
					created:    now,
					generation: generation,
				}
				mc.lastUsed.Store(now.UnixNano())
				mc.inFlight.Store(1)
				if !control {
					mc.dataInFlight.Store(1)
				}

				ep.mu.Lock()
				ep.muxConns = append(ep.muxConns, mc)
				ep.mu.Unlock()
				client.signalLocked()
				client.mu.Unlock()
				client.dials.Add(1)
				return mc, nil
			}

			// Cannot dial right now (global handshake or connection bound reached):
			// if an existing mux conn is available on this endpoint, share it.
			if ep != nil {
				mc, exp, closedErr, expired, becameEmpty := client.tryPickMuxConn(ep, now, control, true)
				expiredConns = append(expiredConns, exp...)
				if expired > 0 {
					if becameEmpty {
						client.pruneEmptyEndpointLocked(ep)
					}
					client.signalLocked()
				}
				if closedErr != nil {
					client.mu.Unlock()
					closeExpiredMuxConns(expiredConns)
					return nil, closedErr
				}
				if mc != nil {
					client.mu.Unlock()
					closeExpiredMuxConns(expiredConns)
					return mc, nil
				}
				if expired > 0 {
					client.mu.Unlock()
					closeExpiredMuxConns(expiredConns)
					continue
				}
			}
		}

		curWaiters := int(client.waiters.Load())
		if curWaiters >= client.maxWaiters ||
			!control && client.dataWaiters >= client.maxWaiters-client.waiterReserve {
			client.rejected.Add(1)
			client.mu.Unlock()
			closeExpiredMuxConns(expiredConns)
			return nil, ErrReplicatedTransportBound
		}
		wake := client.ensureWakeLocked()
		client.waiters.Add(1)
		if control {
			client.controlWaiters++
		} else {
			client.dataWaiters++
		}
		client.mu.Unlock()
		closeExpiredMuxConns(expiredConns)

		select {
		case <-ctx.Done():
			client.decrementWaiter(control)
			return nil, context.Cause(ctx)
		case <-wake:
			client.decrementWaiter(control)
		}
	}
}

func (client *AuthenticatedReplicatedClient) releaseHandshakeReservationLocked(
	ep *replicatedEndpointPool, control bool,
) {
	client.handshakes--
	if !control {
		client.dataHandshakes--
		client.dataActiveConns.Add(-1)
	}
	client.total.Add(-1)
	var reuses uint64
	ep.mu.Lock()
	ep.count--
	empty := ep.count == 0 && !ep.removed
	if empty {
		ep.removed = true
		reuses = ep.reuses
		ep.reuses = 0
	}
	ep.mu.Unlock()
	if reuses != 0 {
		client.retiredReuses.Add(reuses)
	}
	if empty {
		client.unlinkRingLocked(ep)
		client.deleteEndpointFromShard(ep)
	}
	client.signalLocked()
}

func (client *AuthenticatedReplicatedClient) retireMuxConn(mc *pooledMuxReplicatedConn, poisoned bool) {
	if mc == nil || !mc.dead.CompareAndSwap(false, true) {
		return
	}
	ep := mc.pool
	var becameEmpty bool
	if ep != nil {
		ep.mu.Lock()
		for i, c := range ep.muxConns {
			if c == mc {
				last := len(ep.muxConns) - 1
				ep.muxConns[i] = ep.muxConns[last]
				ep.muxConns[last] = nil
				ep.muxConns = ep.muxConns[:last]
				break
			}
		}
		ep.count--
		becameEmpty = ep.count == 0 && !ep.removed
		ep.mu.Unlock()
		client.total.Add(-1)
	}
	if mc.mux != nil {
		_ = mc.mux.Close()
	} else if mc.conn != nil {
		_ = mc.conn.Close()
	}
	if poisoned {
		client.poisoned.Add(1)
	}
	if becameEmpty && ep != nil {
		client.maybePruneEmptyEndpoint(ep)
	}
	if client.waiters.Load() > 0 {
		client.signalWaiters()
	}
}

func (client *AuthenticatedReplicatedClient) trimIdleMuxConn(mc *pooledMuxReplicatedConn) bool {
	ep := mc.pool
	if ep == nil {
		return false
	}
	ep.mu.Lock()
	if mc.dead.Load() || mc.inFlight.Load() != 0 {
		ep.mu.Unlock()
		return false
	}
	idleCount := 0
	for _, c := range ep.muxConns {
		if c.inFlight.Load() == 0 && !c.dead.Load() {
			idleCount++
		}
	}
	if idleCount <= client.maxIdlePerEndpoint {
		ep.mu.Unlock()
		return false
	}
	if !mc.dead.CompareAndSwap(false, true) {
		ep.mu.Unlock()
		return false
	}
	for i, c := range ep.muxConns {
		if c == mc {
			last := len(ep.muxConns) - 1
			ep.muxConns[i] = ep.muxConns[last]
			ep.muxConns[last] = nil
			ep.muxConns = ep.muxConns[:last]
			break
		}
	}
	ep.count--
	becameEmpty := ep.count == 0 && !ep.removed
	ep.mu.Unlock()
	client.total.Add(-1)
	if mc.mux != nil {
		_ = mc.mux.Close()
	} else if mc.conn != nil {
		_ = mc.conn.Close()
	}
	if becameEmpty {
		client.maybePruneEmptyEndpoint(ep)
	}
	if client.waiters.Load() > 0 {
		client.signalWaiters()
	}
	return true
}

func (client *AuthenticatedReplicatedClient) releaseMuxConn(mc *pooledMuxReplicatedConn, control bool, poison bool) {
	if mc == nil {
		return
	}
	remaining := mc.inFlight.Add(-1)
	dataFreed := !control && mc.dataInFlight.Add(-1) == 0
	if dataFreed {
		client.dataActiveConns.Add(-1)
	}
	mc.lastUsed.Store(time.Now().UnixNano())
	if poison || (mc.mux != nil && mc.mux.Closed()) {
		client.retireMuxConn(mc, true)
		return
	}
	if remaining == 0 {
		if mc.draining.Load() || mc.generation != client.generation.Load() || client.closed.Load() {
			client.retireMuxConn(mc, false)
			return
		}
		if client.maxIdlePerEndpoint < client.maxPerEndpoint && client.trimIdleMuxConn(mc) {
			return
		}
	}
	if (remaining == 0 || dataFreed) && client.waiters.Load() > 0 {
		client.signalWaiters()
	}
}

func (client *AuthenticatedReplicatedClient) DoReplicated(
	ctx context.Context,
	endpoint ReplicatedEndpoint,
	request *shardservice.ReplicatedRequest,
) (*shardservice.ReplicatedResponse, error) {
	dst := new(shardservice.ReplicatedResponse)
	if err := client.DoReplicatedInto(ctx, endpoint, request, dst, nil); err != nil {
		return nil, err
	}
	return dst, nil
}

// DoReplicatedInto sends request over a pooled multiplexed connection and
// populates dst in place. When payloadBuf is non-nil, response payload bytes
// are copied into (*payloadBuf)[:0] with zero heap allocations once warmed.
func (client *AuthenticatedReplicatedClient) DoReplicatedInto(
	ctx context.Context,
	endpoint ReplicatedEndpoint,
	request *shardservice.ReplicatedRequest,
	dst *shardservice.ReplicatedResponse,
	payloadBuf *[]byte,
) error {
	control := request != nil && replicatedCapabilityUsesControlReserve(request.Capability)
	mc, err := client.acquireMuxConn(ctx, endpoint, control)
	if err != nil {
		return err
	}
	err = mc.mux.RoundTripInto(ctx, request, dst, payloadBuf)
	identityMismatch := err == nil && dst != nil && dst.HasState &&
		(dst.State.Fence.MemberID != endpoint.Member || dst.State.Fence.StoreID != endpoint.StoreID ||
			dst.State.Fence.NodeIncarnation != endpoint.NodeIncarnation)
	client.releaseMuxConn(mc, control, identityMismatch)
	if identityMismatch {
		return ErrReplicatedRoute
	}
	return err
}

func replicatedCapabilityUsesControlReserve(capability serviceauthz.Capability) bool {
	return capability&(serviceauthz.CapabilitySchema|serviceauthz.CapabilityMembership|
		serviceauthz.CapabilityTopology|serviceauthz.CapabilityTransactionRecovery|
		serviceauthz.CapabilityRequestLedger|serviceauthz.CapabilityExecutionPin) != 0
}

func (client *AuthenticatedReplicatedClient) drainAllEndpointsLocked() {
	for ep := client.idleRingHead; ep != nil; {
		next := ep.ringNext
		ep.mu.Lock()
		var closedMux int
		var toCloseMux []*pooledMuxReplicatedConn
		for i, mc := range ep.muxConns {
			if mc.dead.CompareAndSwap(false, true) {
				closedMux++
				toCloseMux = append(toCloseMux, mc)
			}
			ep.muxConns[i] = nil
		}
		ep.muxConns = ep.muxConns[:0]
		ep.count -= closedMux
		empty := ep.count == 0
		var reuses uint64
		if empty {
			ep.removed = true
			reuses = ep.reuses
			ep.reuses = 0
		}
		ep.mu.Unlock()
		for _, mc := range toCloseMux {
			if mc.mux != nil {
				_ = mc.mux.Close()
			} else if mc.conn != nil {
				_ = mc.conn.Close()
			}
		}
		if closedMux > 0 {
			client.total.Add(-int64(closedMux))
		}
		if reuses != 0 {
			client.retiredReuses.Add(reuses)
		}
		if empty {
			client.unlinkRingLocked(ep)
			client.deleteEndpointFromShard(ep)
		}
		ep = next
	}
}

// RotateTLS atomically publishes a new profile and closes every old-generation
// multiplexed connection.
func (client *AuthenticatedReplicatedClient) RotateTLS(profile *rafttransport.PeerTLS) error {
	if client == nil || profile == nil || profile.LocalIdentity().Node == (rafttransport.NodeID{}) {
		return ErrReplicatedTLSProfile
	}
	client.mu.Lock()
	if client.closed.Load() || client.tls == nil {
		client.mu.Unlock()
		return ErrReplicatedTLSProfile
	}
	if profile.LocalIdentity() != client.tls.LocalIdentity() {
		client.mu.Unlock()
		return ErrReplicatedTLSProfile
	}
	client.tls = profile
	client.authenticate = profile.Client
	client.generation.Add(1)
	client.drainAllEndpointsLocked()
	client.signalLocked()
	client.mu.Unlock()
	return nil
}

// Close refuses new acquisitions, wakes bounded waiters, and closes every
// multiplexed connection.
func (client *AuthenticatedReplicatedClient) Close() error {
	if client == nil {
		return ErrReplicatedTLSProfile
	}
	client.mu.Lock()
	if client.closed.Load() {
		client.mu.Unlock()
		return nil
	}
	client.closed.Store(true)
	client.generation.Add(1)
	client.drainAllEndpointsLocked()
	client.signalLocked()
	client.mu.Unlock()
	return nil
}

func (client *AuthenticatedReplicatedClient) Stats() AuthenticatedReplicatedClientStats {
	if client == nil {
		return AuthenticatedReplicatedClientStats{}
	}
	client.mu.Lock()
	var idle int
	reuses := client.retiredReuses.Load()
	for ep := client.idleRingHead; ep != nil; ep = ep.ringNext {
		ep.mu.Lock()
		for _, mc := range ep.muxConns {
			if mc.inFlight.Load() == 0 && !mc.dead.Load() {
				idle++
			}
		}
		reuses += ep.reuses
		ep.mu.Unlock()
	}
	stats := AuthenticatedReplicatedClientStats{
		Connections:                int(client.total.Load()),
		Idle:                       idle,
		Waiters:                    int(client.waiters.Load()),
		Handshakes:                 client.handshakes,
		ControlWaiters:             client.controlWaiters,
		DataWaiters:                client.dataWaiters,
		DataInUse:                  int(client.dataActiveConns.Load()),
		ReservedControlConnections: client.controlReserve,
		ReservedControlHandshakes:  client.handshakeReserve,
		ReservedControlWaiters:     client.waiterReserve,
		PeakHandshakes:             client.peakHandshakes,
		MaxHandshakes:              client.maxHandshakes,
		Generation:                 client.generation.Load(),
		Reuses:                     reuses,
	}
	client.mu.Unlock()
	stats.Dials = client.dials.Load()
	stats.Poisoned, stats.Rejected = client.poisoned.Load(), client.rejected.Load()
	stats.HandshakeFailures = client.handshakeFailures.Load()
	stats.IdleEvictions = client.idleEvictions.Load()
	return stats
}
