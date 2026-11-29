package gateway

import (
	"context"
	"time"

	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/shardservice"
)

func (client *AuthenticatedReplicatedClient) tryPickMuxConn(
	ep *replicatedEndpointPool,
	now time.Time,
	allowFull bool,
) (picked *pooledMuxReplicatedConn, expiredConns []*pooledMuxReplicatedConn, closedErr error, expired int, becameEmpty bool) {
	ep.mu.Lock()
	if client.closed.Load() {
		ep.mu.Unlock()
		return nil, nil, ErrReplicatedTLSProfile, 0, false
	}
	if ep.removed {
		ep.mu.Unlock()
		return nil, nil, nil, 0, false
	}
	curGen := client.generation.Load()
	nowNano := now.UnixNano()
	maxIdleNano := client.maxIdleAge.Nanoseconds()

	// Prune dead, expired, or old-generation connections in-place.
	live := ep.muxConns[:0]
	for _, mc := range ep.muxConns {
		if mc.dead.Load() || mc.mux.Closed() {
			if mc.dead.CompareAndSwap(false, true) {
				ep.count--
				expired++
				expiredConns = append(expiredConns, mc)
			}
			continue
		}
		lastNano := mc.lastUsed.Load()
		idleTooLong := mc.inFlight.Load() == 0 && lastNano != 0 && (nowNano-lastNano) > maxIdleNano
		if mc.generation != curGen || now.Sub(mc.created) > client.maxLifetime || idleTooLong {
			// Do not abort active in-flight RPCs on lifetime expiry; mark as
			// draining and let the last in-flight RPC retire it cleanly.
			mc.draining.Store(true)
			if mc.inFlight.Load() == 0 && mc.dead.CompareAndSwap(false, true) {
				ep.count--
				expired++
				expiredConns = append(expiredConns, mc)
			}
			continue
		}
		live = append(live, mc)
	}
	for i := len(live); i < len(ep.muxConns); i++ {
		ep.muxConns[i] = nil
	}
	ep.muxConns = live

	if len(live) > 0 {
		start := int(ep.muxRR % uint64(len(live)))
		var best *pooledMuxReplicatedConn
		var bestLoad int64 = 1<<62 - 1
		for i := 0; i < len(live); i++ {
			cand := live[(start+i)%len(live)]
			load := cand.inFlight.Load()
			if load < int64(client.maxInFlightPerConn) {
				best = cand
				break
			}
			if allowFull && load < bestLoad {
				best = cand
				bestLoad = load
			}
		}
		if best != nil {
			best.inFlight.Add(1)
			best.lastUsed.Store(nowNano)
			ep.muxRR++
			ep.reuses++
			ep.reusedSinceRing = true
			picked = best
		}
	}
	if expired > 0 {
		client.total.Add(-int64(expired))
		becameEmpty = ep.count == 0 && !ep.removed
	}
	ep.mu.Unlock()

	return picked, expiredConns, nil, expired, becameEmpty
}

func closeExpiredMuxConns(conns []*pooledMuxReplicatedConn) {
	for _, mc := range conns {
		_ = mc.mux.Close()
	}
}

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
			mc, expiredConns, closedErr, expired, becameEmpty := client.tryPickMuxConn(ep, now, false)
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

		// Slow path: coordinate dial/handshake or fall back to least-loaded conn.
		client.mu.Lock()
		if client.closed.Load() {
			client.mu.Unlock()
			return nil, ErrReplicatedTLSProfile
		}
		var expiredConns []*pooledMuxReplicatedConn
		ep := client.lookupEndpoint(physical)
		if ep != nil {
			mc, exp, closedErr, expired, becameEmpty := client.tryPickMuxConn(ep, now, false)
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
			mc, exp, closedErr, _, _ := client.tryPickMuxConn(ep, now, true)
			expiredConns = append(expiredConns, exp...)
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
		} else {
			handshakeRoom := (control || client.dataHandshakes < client.maxHandshakes-client.handshakeReserve) &&
				client.handshakes < client.maxHandshakes
			if handshakeRoom && client.total.Load() >= int64(client.maxConnections) {
				client.evictOldestIdleLocked()
			}
			if handshakeRoom && client.total.Load() < int64(client.maxConnections) {
				ep = client.getOrCreateEndpointLocked(physical)
				client.total.Add(1)
				ep.mu.Lock()
				ep.count++
				ep.mu.Unlock()
				client.handshakes++
				if !control {
					client.dataHandshakes++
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
					client.releaseMuxHandshakeReservationLocked(ep, control)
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
					client.releaseMuxHandshakeReservationLocked(ep, control)
					client.mu.Unlock()
					client.handshakeFailures.Add(1)
					return nil, err
				}

				mux, muxErr := shardservice.NewReplicatedMuxConn(authenticated, shardservice.ReplicatedMuxOptions{
					MaxInFlight:        client.maxInFlightPerConn,
					DisableRouteHandle: client.disableRouteHandle,
					ReadBufferBytes:    replicatedTransportReadBufferBytes,
				})
				if muxErr != nil {
					_ = authenticated.Close()
					client.mu.Lock()
					client.releaseMuxHandshakeReservationLocked(ep, control)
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
				mc, exp, closedErr, _, _ := client.tryPickMuxConn(ep, now, true)
				expiredConns = append(expiredConns, exp...)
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

func (client *AuthenticatedReplicatedClient) releaseMuxHandshakeReservationLocked(
	ep *replicatedEndpointPool, control bool,
) {
	client.handshakes--
	if !control {
		client.dataHandshakes--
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
	_ = mc.mux.Close()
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

func (client *AuthenticatedReplicatedClient) doReplicatedMux(
	ctx context.Context,
	endpoint ReplicatedEndpoint,
	request *shardservice.ReplicatedRequest,
) (*shardservice.ReplicatedResponse, error) {
	control := request != nil && replicatedCapabilityUsesControlReserve(request.Capability)
	mc, err := client.acquireMuxConn(ctx, endpoint, control)
	if err != nil {
		return nil, err
	}
	response, err := mc.mux.RoundTrip(ctx, request)
	remaining := mc.inFlight.Add(-1)
	mc.lastUsed.Store(time.Now().UnixNano())

	identityMismatch := err == nil && response != nil && response.HasState &&
		(response.State.Fence.MemberID != endpoint.Member || response.State.Fence.StoreID != endpoint.StoreID ||
			response.State.Fence.NodeIncarnation != endpoint.NodeIncarnation)
	if identityMismatch || mc.mux.Closed() {
		client.retireMuxConn(mc, true)
	} else if remaining == 0 {
		if mc.draining.Load() || mc.generation != client.generation.Load() || client.closed.Load() {
			client.retireMuxConn(mc, false)
		} else if client.waiters.Load() > 0 {
			client.signalWaiters()
		}
	}
	if identityMismatch {
		return nil, ErrReplicatedRoute
	}
	return response, err
}
