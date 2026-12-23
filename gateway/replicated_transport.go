package gateway

import (
	"context"
	"encoding/binary"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
)

var (
	ErrReplicatedTransportBound = errors.New("gateway: replicated transport bound exceeded")
	ErrReplicatedTLSProfile     = errors.New("gateway: invalid replicated TLS profile")
)

const (
	AbsoluteMaxReplicatedPoolConnections = 65536
	AbsoluteMaxReplicatedPoolWaiters     = 65536
	AbsoluteMaxReplicatedHandshakes      = 65536
	AbsoluteMaxReplicatedConnectionAge   = 24 * time.Hour

	// DefaultReplicatedMaxPerEndpoint and DefaultReplicatedMaxIdlePerEndpoint
	// provide recommended per-endpoint stream budgets for high-fanout clusters.
	DefaultReplicatedMaxPerEndpoint     = 64
	DefaultReplicatedMaxIdlePerEndpoint = 32
)

// RawReplicatedDial opens one owned TCP-like stream. Authentication is always
// performed by AuthenticatedReplicatedClient before the stream enters its pool.
type RawReplicatedDial func(context.Context, string) (net.Conn, error)

type AuthenticatedReplicatedClientOptions struct {
	TLS                *rafttransport.PeerTLS
	Dial               RawReplicatedDial
	HandshakeDeadline  rafttransport.DeadlineFunc
	MaxConnections     int
	MaxPerEndpoint     int
	MaxIdlePerEndpoint int
	// MaxHandshakes independently bounds concurrent dial-plus-TLS work. Zero
	// preserves source compatibility by selecting MaxConnections; production
	// callers should set the smaller admission budget they intend to own.
	MaxHandshakes int
	// ReservedControlConnections keeps this many active connection slots
	// available to schema, membership, topology, and transaction-recovery
	// traffic. Zero selects one when the pool has more than one connection.
	ReservedControlConnections int
	// ReservedControlHandshakes similarly prevents data dial/TLS work from
	// consuming every handshake slot. Zero selects one when MaxHandshakes is
	// greater than one.
	ReservedControlHandshakes int
	// ReservedControlWaiters prevents data requests from occupying every bounded
	// waiter slot while a transaction-recovery or topology operation is waiting
	// for its reserved connection. Zero selects one when MaxWaiters is greater
	// than one.
	ReservedControlWaiters int
	MaxWaiters             int
	MaxIdleAge             time.Duration
	MaxLifetime            time.Duration
	// MaxInFlightPerConnection bounds concurrent in-flight RPCs on each
	// multiplexed connection. Zero selects shardservice.DefaultReplicatedMuxMaxInFlight.
	MaxInFlightPerConnection int
	// DisableRouteHandle disables session-bound RouteHandle compression on
	// multiplexed connections.
	DisableRouteHandle bool
}

const (
	replicatedTransportReadBufferBytes = 32 << 10
	replicatedEndpointShards           = 128
)

// replicatedTransportEndpoint is the physical authenticated pool key. Shard
// membership and store-incarnation fences are checked per response and do not
// fragment transport reuse across shards served by the same node endpoint.
type replicatedTransportEndpoint struct {
	node    rafttransport.NodeID
	address string
}

type pooledMuxReplicatedConn struct {
	// 64-bit atomics first for 32-bit (GOARCH=386) alignment safety.
	lastUsed     atomic.Int64
	inFlight     atomic.Int64
	dataInFlight atomic.Int64
	conn         rafttransport.PeerConnection
	mux          *shardservice.ReplicatedMuxConn
	endpoint     replicatedTransportEndpoint
	pool         *replicatedEndpointPool
	created      time.Time
	generation   uint64
	draining     atomic.Bool
	dead         atomic.Bool
}

type replicatedEndpointPool struct {
	mu              sync.Mutex
	endpoint        replicatedTransportEndpoint
	count           int
	muxConns        []*pooledMuxReplicatedConn
	muxRR           uint64
	removed         bool
	reusedSinceRing bool
	reuses          uint64

	// Intrusive doubly-linked list links for client.idleRing (protected by client.mu).
	ringPrev *replicatedEndpointPool
	ringNext *replicatedEndpointPool
	inRing   bool
	_        [64]byte
}

type replicatedEndpointShard struct {
	snap atomic.Pointer[map[replicatedTransportEndpoint]*replicatedEndpointPool]
	mu   sync.Mutex
	m    map[replicatedTransportEndpoint]*replicatedEndpointPool
	_    [104]byte
}

func replicatedEndpointHash(ep replicatedTransportEndpoint) uint64 {
	h := binary.LittleEndian.Uint64(ep.node[0:8]) ^ (binary.LittleEndian.Uint64(ep.node[8:16]) * 0x9e3779b97f4a7c15)
	h ^= uint64(len(ep.address)) * 0xbf58476d1ce4e5b9
	for i := 0; i < len(ep.address); i++ {
		h ^= uint64(ep.address[i])
		h *= 0x100000001b3
	}
	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	h ^= h >> 33
	return h
}

// AuthenticatedReplicatedClient owns a bounded multiplexed connection pool
// sharded per physical endpoint. Every persistent connection carries concurrent
// pipelined RPCs using StreamID framing and session-bound RouteHandle header
// compression. Any transport, framing, or identity-mismatch error retires and
// poisons the connection.
type AuthenticatedReplicatedClient struct {
	// 64-bit atomics first for 32-bit (GOARCH=386) alignment safety.
	total             atomic.Int64
	dataActiveConns   atomic.Int64
	generation        atomic.Uint64
	waiters           atomic.Int64
	dials             atomic.Uint64
	retiredReuses     atomic.Uint64
	poisoned          atomic.Uint64
	rejected          atomic.Uint64
	handshakeFailures atomic.Uint64
	idleEvictions     atomic.Uint64

	// Read-mostly configuration and control state.
	maxConnections     int
	maxPerEndpoint     int
	maxIdlePerEndpoint int
	maxHandshakes      int
	maxWaiters         int
	controlReserve     int
	handshakeReserve   int
	waiterReserve      int
	maxIdleAge         time.Duration
	maxLifetime        time.Duration
	maxInFlightPerConn int
	disableRouteHandle bool
	dial               RawReplicatedDial
	handshakeDeadline  rafttransport.DeadlineFunc
	closed             atomic.Bool

	_ [64]byte

	// Per-endpoint pool directory sharded across fixed RCU-published buckets.
	shards [replicatedEndpointShards]replicatedEndpointShard

	// Global slow-path mutex: endpoint creation/pruning/eviction, handshakes,
	// waiter registration/wakeup, RotateTLS, Close, and Stats.
	// Lock order is strictly: client.mu -> (shard.mu | ep.mu).
	mu             sync.Mutex
	tls            *rafttransport.PeerTLS
	authenticate   func(context.Context, net.Conn, rafttransport.NodeID, rafttransport.TrafficClass, rafttransport.DeadlineFunc) (rafttransport.PeerConnection, error)
	handshakes     int
	dataHandshakes int
	peakHandshakes int
	controlWaiters int
	dataWaiters    int
	endpointCount  int
	idleRingHead   *replicatedEndpointPool
	idleRingTail   *replicatedEndpointPool
	wake           chan struct{}
}

type AuthenticatedReplicatedClientStats struct {
	Dials, Reuses, Poisoned, Rejected         uint64
	HandshakeFailures                         uint64
	IdleEvictions                             uint64
	Connections, Idle, Waiters                int
	ControlWaiters, DataWaiters, DataInUse    int
	ReservedControlConnections                int
	ReservedControlHandshakes                 int
	ReservedControlWaiters                    int
	Handshakes, PeakHandshakes, MaxHandshakes int
	Generation                                uint64
}

func NewAuthenticatedReplicatedClient(options AuthenticatedReplicatedClientOptions) (*AuthenticatedReplicatedClient, error) {
	maxHandshakes := options.MaxHandshakes
	if maxHandshakes == 0 {
		maxHandshakes = options.MaxConnections
	}
	controlReserve := options.ReservedControlConnections
	if controlReserve == 0 && options.MaxConnections > 1 {
		controlReserve = 1
	}
	handshakeReserve := options.ReservedControlHandshakes
	if handshakeReserve == 0 && maxHandshakes > 1 {
		handshakeReserve = 1
	}
	waiterReserve := options.ReservedControlWaiters
	if waiterReserve == 0 && options.MaxWaiters > 1 {
		waiterReserve = 1
	}
	if options.TLS == nil || options.TLS.LocalIdentity().Node == (rafttransport.NodeID{}) ||
		options.Dial == nil || options.HandshakeDeadline == nil ||
		options.MaxConnections <= 0 || options.MaxConnections > AbsoluteMaxReplicatedPoolConnections ||
		options.MaxPerEndpoint <= 0 || options.MaxPerEndpoint > options.MaxConnections ||
		options.MaxIdlePerEndpoint < 0 || options.MaxIdlePerEndpoint > options.MaxPerEndpoint ||
		maxHandshakes <= 0 || maxHandshakes > options.MaxConnections ||
		maxHandshakes > AbsoluteMaxReplicatedHandshakes ||
		options.ReservedControlConnections < 0 || controlReserve >= options.MaxConnections ||
		options.ReservedControlHandshakes < 0 || handshakeReserve >= maxHandshakes ||
		options.ReservedControlWaiters < 0 ||
		(options.MaxWaiters != 0 && waiterReserve >= options.MaxWaiters) ||
		options.MaxWaiters < 0 || options.MaxWaiters > AbsoluteMaxReplicatedPoolWaiters ||
		options.MaxIdleAge <= 0 || options.MaxIdleAge > AbsoluteMaxReplicatedConnectionAge ||
		options.MaxLifetime <= 0 || options.MaxLifetime > AbsoluteMaxReplicatedConnectionAge ||
		options.MaxIdleAge > options.MaxLifetime ||
		options.MaxInFlightPerConnection < 0 || options.MaxInFlightPerConnection > shardservice.MaxReplicatedMuxInFlight {
		return nil, ErrReplicatedTLSProfile
	}
	maxInFlightPerConn := options.MaxInFlightPerConnection
	if maxInFlightPerConn == 0 {
		maxInFlightPerConn = shardservice.DefaultReplicatedMuxMaxInFlight
	}
	client := &AuthenticatedReplicatedClient{
		tls:                options.TLS,
		dial:               options.Dial,
		handshakeDeadline:  options.HandshakeDeadline,
		authenticate:       options.TLS.Client,
		maxConnections:     options.MaxConnections,
		maxPerEndpoint:     options.MaxPerEndpoint,
		maxIdlePerEndpoint: options.MaxIdlePerEndpoint,
		maxHandshakes:      maxHandshakes,
		controlReserve:     controlReserve,
		handshakeReserve:   handshakeReserve,
		waiterReserve:      waiterReserve,
		maxWaiters:         options.MaxWaiters,
		maxIdleAge:         options.MaxIdleAge,
		maxLifetime:        options.MaxLifetime,
		maxInFlightPerConn: maxInFlightPerConn,
		disableRouteHandle: options.DisableRouteHandle,
		wake:               make(chan struct{}),
	}
	client.generation.Store(1)
	return client, nil
}

func (client *AuthenticatedReplicatedClient) effectiveMaxInFlight() int {
	if client.maxInFlightPerConn > 0 {
		return client.maxInFlightPerConn
	}
	return shardservice.DefaultReplicatedMuxMaxInFlight
}

func validAuthenticatedEndpoint(endpoint ReplicatedEndpoint) bool {
	return endpoint.Member != 0 && endpoint.Node != (rafttransport.NodeID{}) &&
		endpoint.StoreID != ([16]byte{}) && endpoint.NodeIncarnation != 0 && endpoint.Address != ""
}

func (client *AuthenticatedReplicatedClient) shardFor(physical replicatedTransportEndpoint) *replicatedEndpointShard {
	return &client.shards[replicatedEndpointHash(physical)&(replicatedEndpointShards-1)]
}

func (client *AuthenticatedReplicatedClient) lookupEndpoint(physical replicatedTransportEndpoint) *replicatedEndpointPool {
	shard := client.shardFor(physical)
	snap := shard.snap.Load()
	if snap == nil {
		return nil
	}
	return (*snap)[physical]
}

func (shard *replicatedEndpointShard) publishLocked() {
	if len(shard.m) == 0 {
		shard.snap.Store(nil)
		return
	}
	clone := make(map[replicatedTransportEndpoint]*replicatedEndpointPool, len(shard.m))
	for k, v := range shard.m {
		clone[k] = v
	}
	shard.snap.Store(&clone)
}

func (client *AuthenticatedReplicatedClient) getOrCreateEndpointLocked(physical replicatedTransportEndpoint) *replicatedEndpointPool {
	shard := client.shardFor(physical)
	if ep := client.lookupEndpoint(physical); ep != nil {
		return ep
	}
	ep := &replicatedEndpointPool{endpoint: physical}
	shard.mu.Lock()
	if existing := shard.m[physical]; existing != nil {
		shard.mu.Unlock()
		return existing
	}
	if shard.m == nil {
		shard.m = make(map[replicatedTransportEndpoint]*replicatedEndpointPool)
	}
	shard.m[physical] = ep
	shard.publishLocked()
	shard.mu.Unlock()
	client.appendRingLocked(ep)
	return ep
}

func (client *AuthenticatedReplicatedClient) deleteEndpointFromShard(ep *replicatedEndpointPool) {
	shard := client.shardFor(ep.endpoint)
	shard.mu.Lock()
	if shard.m[ep.endpoint] == ep {
		delete(shard.m, ep.endpoint)
		shard.publishLocked()
	}
	shard.mu.Unlock()
}

func (client *AuthenticatedReplicatedClient) appendRingLocked(ep *replicatedEndpointPool) {
	if ep == nil || ep.inRing {
		return
	}
	ep.ringPrev = client.idleRingTail
	ep.ringNext = nil
	if client.idleRingTail == nil {
		client.idleRingHead = ep
	} else {
		client.idleRingTail.ringNext = ep
	}
	client.idleRingTail = ep
	ep.inRing = true
	client.endpointCount++
}

func (client *AuthenticatedReplicatedClient) unlinkRingLocked(ep *replicatedEndpointPool) {
	if ep == nil || !ep.inRing {
		return
	}
	if ep.ringPrev == nil {
		client.idleRingHead = ep.ringNext
	} else {
		ep.ringPrev.ringNext = ep.ringNext
	}
	if ep.ringNext == nil {
		client.idleRingTail = ep.ringPrev
	} else {
		ep.ringNext.ringPrev = ep.ringPrev
	}
	ep.ringPrev, ep.ringNext = nil, nil
	ep.inRing = false
	client.endpointCount--
}

func (client *AuthenticatedReplicatedClient) ensureWakeLocked() chan struct{} {
	if client.wake == nil {
		client.wake = make(chan struct{})
	}
	return client.wake
}

func (client *AuthenticatedReplicatedClient) signalLocked() {
	if client.waiters.Load() == 0 {
		return
	}
	if client.wake != nil {
		close(client.wake)
		client.wake = make(chan struct{})
	}
}

func (client *AuthenticatedReplicatedClient) signalWaiters() {
	client.mu.Lock()
	client.signalLocked()
	client.mu.Unlock()
}

func (client *AuthenticatedReplicatedClient) decrementWaiter(control bool) {
	client.mu.Lock()
	client.waiters.Add(-1)
	if control {
		client.controlWaiters--
	} else {
		client.dataWaiters--
	}
	client.mu.Unlock()
}

func (client *AuthenticatedReplicatedClient) maybePruneEmptyEndpoint(ep *replicatedEndpointPool) {
	client.mu.Lock()
	client.pruneEmptyEndpointLocked(ep)
	client.mu.Unlock()
}

func (client *AuthenticatedReplicatedClient) pruneEmptyEndpointLocked(ep *replicatedEndpointPool) {
	ep.mu.Lock()
	if ep.count != 0 || ep.removed {
		ep.mu.Unlock()
		return
	}
	ep.removed = true
	reuses := ep.reuses
	ep.reuses = 0
	ep.mu.Unlock()
	if reuses != 0 {
		client.retiredReuses.Add(reuses)
	}
	client.unlinkRingLocked(ep)
	client.deleteEndpointFromShard(ep)
}

func (client *AuthenticatedReplicatedClient) seedIdleMuxConnLocked(mc *pooledMuxReplicatedConn) {
	ep := client.getOrCreateEndpointLocked(mc.endpoint)
	mc.pool = ep
	ep.mu.Lock()
	ep.count++
	ep.muxConns = append(ep.muxConns, mc)
	ep.mu.Unlock()
	client.total.Add(1)
}

func (client *AuthenticatedReplicatedClient) evictOldestIdleLocked() bool {
	if client.idleRingHead == nil {
		return false
	}
	maxSteps := client.endpointCount * 2
	if maxSteps < 1 {
		maxSteps = 1
	}
	for steps := 0; steps < maxSteps && client.idleRingHead != nil; steps++ {
		ep := client.idleRingHead
		client.unlinkRingLocked(ep)
		ep.mu.Lock()
		idleMuxIdx := -1
		for i, mc := range ep.muxConns {
			if mc.inFlight.Load() == 0 && !mc.dead.Load() {
				idleMuxIdx = i
				break
			}
		}
		if idleMuxIdx >= 0 {
			if ep.reusedSinceRing && steps < client.endpointCount {
				ep.reusedSinceRing = false
				ep.mu.Unlock()
				client.appendRingLocked(ep)
				continue
			}
			victim := ep.muxConns[idleMuxIdx]
			if victim.dead.CompareAndSwap(false, true) {
				last := len(ep.muxConns) - 1
				ep.muxConns[idleMuxIdx] = ep.muxConns[last]
				ep.muxConns[last] = nil
				ep.muxConns = ep.muxConns[:last]
				ep.count--
				empty := ep.count == 0
				var reuses uint64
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
					client.deleteEndpointFromShard(ep)
				} else {
					client.appendRingLocked(ep)
				}
				if victim.mux != nil {
					_ = victim.mux.Close()
				} else if victim.conn != nil {
					_ = victim.conn.Close()
				}
				client.total.Add(-1)
				client.idleEvictions.Add(1)
				client.signalLocked()
				return true
			}
		}
		if ep.count == 0 {
			ep.removed = true
			reuses := ep.reuses
			ep.reuses = 0
			ep.mu.Unlock()
			if reuses != 0 {
				client.retiredReuses.Add(reuses)
			}
			client.deleteEndpointFromShard(ep)
			continue
		}
		ep.mu.Unlock()
		client.appendRingLocked(ep)
	}
	return false
}

func (client *AuthenticatedReplicatedClient) tryPickMuxConn(
	ep *replicatedEndpointPool,
	now time.Time,
	control bool,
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
	maxInFlight := int64(client.effectiveMaxInFlight())
	dataLimit := int64(client.maxConnections - client.controlReserve)

	// Prune dead, expired, or old-generation connections in-place.
	live := ep.muxConns[:0]
	for _, mc := range ep.muxConns {
		if mc.dead.Load() || (mc.mux != nil && mc.mux.Closed()) {
			if mc.dead.CompareAndSwap(false, true) {
				ep.count--
				expired++
				expiredConns = append(expiredConns, mc)
				client.poisoned.Add(1)
			}
			continue
		}
		lastNano := mc.lastUsed.Load()
		idleTooLong := mc.inFlight.Load() == 0 && lastNano != 0 && (nowNano-lastNano) > maxIdleNano
		if mc.draining.Load() || mc.generation != curGen || now.Sub(mc.created) > client.maxLifetime || idleTooLong {
			// Do not abort active in-flight RPCs on lifetime expiry; mark as
			// draining and let the last in-flight RPC retire it cleanly.
			mc.draining.Store(true)
			if mc.inFlight.Load() == 0 && mc.dead.CompareAndSwap(false, true) {
				ep.count--
				expired++
				expiredConns = append(expiredConns, mc)
				continue
			}
			// Keep draining connections in ep.muxConns while inFlight > 0 so
			// Close() and RotateTLS() still find and close them immediately.
			live = append(live, mc)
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
			if cand.draining.Load() {
				continue
			}
			if !control && cand.dataInFlight.Load() == 0 && client.dataActiveConns.Load() >= dataLimit {
				continue
			}
			load := cand.inFlight.Load()
			if load < maxInFlight {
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
			if !control && best.dataInFlight.Add(1) == 1 {
				client.dataActiveConns.Add(1)
			}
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
		if mc.mux != nil {
			_ = mc.mux.Close()
		} else if mc.conn != nil {
			_ = mc.conn.Close()
		}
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
