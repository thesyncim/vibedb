package gateway

import (
	"bufio"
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
	// ReservedControlConnections keeps this many checkout slots available to
	// schema, membership, topology, and transaction-recovery traffic. Zero
	// selects one when the pool has more than one connection. The reservation
	// limits active data checkouts, not physical stream reuse, so an idle stream
	// remains reusable by every capability.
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
	// Multiplexed enables concurrent pipelined RPCs per persistent connection
	// using StreamID framing and session-bound RouteHandle header compression.
	// When false (default), each connection uses the legacy exclusive checkout pool.
	Multiplexed bool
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

var replicatedDeadlineDirtySentinel = time.Unix(0, 1)

type pooledReplicatedConn struct {
	conn            rafttransport.PeerConnection
	reader          *bufio.Reader
	encoder         shardservice.FrameEncoder
	endpoint        replicatedTransportEndpoint
	pool            *replicatedEndpointPool
	created         time.Time
	lastUsed        time.Time
	deadline        time.Time
	generation      uint64
	activeIdx       int
	control         bool
	deadlineUnknown bool
}

// replicatedTransportEndpoint is the physical authenticated pool key. Shard
// membership and store-incarnation fences are checked per response and do not
// fragment transport reuse across shards served by the same node endpoint.
type replicatedTransportEndpoint struct {
	node    rafttransport.NodeID
	address string
}

type pooledMuxReplicatedConn struct {
	// 64-bit atomics first for 32-bit (GOARCH=386) alignment safety.
	lastUsed   atomic.Int64
	inFlight   atomic.Int64
	conn       rafttransport.PeerConnection
	mux        *shardservice.ReplicatedMuxConn
	endpoint   replicatedTransportEndpoint
	pool       *replicatedEndpointPool
	created    time.Time
	generation uint64
	draining   atomic.Bool
	dead       atomic.Bool
}

type replicatedEndpointPool struct {
	mu              sync.Mutex
	endpoint        replicatedTransportEndpoint
	count           int
	dataInUse       int
	idle            []*pooledReplicatedConn
	active          []*pooledReplicatedConn
	muxConns        []*pooledMuxReplicatedConn
	muxRR           uint64
	removed         bool
	strictDataQuota bool
	reusedSinceRing bool
	reuses          uint64
	idleLen         atomic.Int64

	// Intrusive doubly-linked list links for client.idleRing (protected by client.mu).
	ringPrev *replicatedEndpointPool
	ringNext *replicatedEndpointPool
	inRing   bool
	_        [64]byte
}

type replicatedEndpointShard struct {
	mu sync.RWMutex
	m  map[replicatedTransportEndpoint]*replicatedEndpointPool
	_  [96]byte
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

// AuthenticatedReplicatedClient owns a bounded exclusive LIFO connection pool
// sharded per physical endpoint. One checked-out stream carries exactly one
// request at a time. Any transport, framing, deadline, cancellation, identity,
// or deadline-reset error poisons it.
type AuthenticatedReplicatedClient struct {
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
	multiplexed        bool
	maxInFlightPerConn int
	disableRouteHandle bool
	dial               RawReplicatedDial
	handshakeDeadline  rafttransport.DeadlineFunc
	closed             atomic.Bool
	strictDataQuota    atomic.Bool
	generation         atomic.Uint64
	waiters            atomic.Int64

	_ [64]byte

	// Hot atomic counter enforcing global data checkout quota.
	dataInUse atomic.Int64

	_ [56]byte

	// Per-endpoint pool directory sharded across fixed RWMutex buckets.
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

	total             atomic.Int64
	dials             atomic.Uint64
	retiredReuses     atomic.Uint64
	poisoned          atomic.Uint64
	rejected          atomic.Uint64
	handshakeFailures atomic.Uint64
	idleEvictions     atomic.Uint64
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
		multiplexed:        options.Multiplexed,
		maxInFlightPerConn: maxInFlightPerConn,
		disableRouteHandle: options.DisableRouteHandle,
		wake:               make(chan struct{}),
	}
	client.generation.Store(1)
	return client, nil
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
	shard.mu.RLock()
	ep := shard.m[physical]
	shard.mu.RUnlock()
	return ep
}

func (client *AuthenticatedReplicatedClient) getOrCreateEndpointLocked(physical replicatedTransportEndpoint) *replicatedEndpointPool {
	shard := client.shardFor(physical)
	shard.mu.RLock()
	ep := shard.m[physical]
	shard.mu.RUnlock()
	if ep != nil {
		return ep
	}
	ep = &replicatedEndpointPool{
		endpoint:        physical,
		strictDataQuota: client.strictDataQuota.Load(),
	}
	shard.mu.Lock()
	if existing := shard.m[physical]; existing != nil {
		shard.mu.Unlock()
		return existing
	}
	if shard.m == nil {
		shard.m = make(map[replicatedTransportEndpoint]*replicatedEndpointPool)
	}
	shard.m[physical] = ep
	shard.mu.Unlock()
	client.appendRingLocked(ep)
	return ep
}

func (client *AuthenticatedReplicatedClient) deleteEndpointFromShard(ep *replicatedEndpointPool) {
	shard := client.shardFor(ep.endpoint)
	shard.mu.Lock()
	if shard.m[ep.endpoint] == ep {
		delete(shard.m, ep.endpoint)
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

func (client *AuthenticatedReplicatedClient) tryAcquireDataSlot() bool {
	limit := int64(client.maxConnections - client.controlReserve)
	if limit <= 0 {
		return false
	}
	for {
		cur := client.dataInUse.Load()
		if cur >= limit {
			return false
		}
		if client.dataInUse.CompareAndSwap(cur, cur+1) {
			return true
		}
	}
}

func (client *AuthenticatedReplicatedClient) enterStrictDataQuotaLocked() {
	if client.strictDataQuota.Load() {
		return
	}
	client.strictDataQuota.Store(true)
	for ep := client.idleRingHead; ep != nil; ep = ep.ringNext {
		ep.mu.Lock()
		if !ep.strictDataQuota {
			ep.strictDataQuota = true
			if ep.dataInUse != 0 {
				client.dataInUse.Add(int64(ep.dataInUse))
			}
		}
		ep.mu.Unlock()
	}
}

func (client *AuthenticatedReplicatedClient) releaseHandshakeReservationLocked(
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
	var decGlobal bool
	if !control {
		ep.dataInUse--
		decGlobal = ep.strictDataQuota
	}
	empty := ep.count == 0 && !ep.removed
	if empty {
		ep.removed = true
		reuses = ep.reuses
		ep.reuses = 0
	}
	ep.mu.Unlock()
	if decGlobal {
		client.dataInUse.Add(-1)
	}
	if reuses != 0 {
		client.retiredReuses.Add(reuses)
	}
	if empty {
		client.unlinkRingLocked(ep)
		client.deleteEndpointFromShard(ep)
	}
	client.signalLocked()
}

func (client *AuthenticatedReplicatedClient) acquire(ctx context.Context, endpoint ReplicatedEndpoint) (*pooledReplicatedConn, error) {
	return client.acquireClass(ctx, endpoint, false)
}

func (client *AuthenticatedReplicatedClient) seedIdleConnLocked(connection *pooledReplicatedConn) {
	ep := client.getOrCreateEndpointLocked(connection.endpoint)
	connection.pool = ep
	connection.activeIdx = -1
	ep.mu.Lock()
	ep.count++
	ep.idle = append(ep.idle, connection)
	ep.idleLen.Add(1)
	ep.mu.Unlock()
	if client.total.Add(1) > int64(client.maxConnections-client.controlReserve) {
		client.enterStrictDataQuotaLocked()
	}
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
		if len(ep.idle) == 0 {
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
					_ = victim.mux.Close()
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
			continue
		}
		if ep.reusedSinceRing && steps < client.endpointCount {
			ep.reusedSinceRing = false
			ep.mu.Unlock()
			client.appendRingLocked(ep)
			continue
		}
		victim := ep.idle[0]
		copy(ep.idle, ep.idle[1:])
		ep.idle[len(ep.idle)-1] = nil
		ep.idle = ep.idle[:len(ep.idle)-1]
		ep.idleLen.Add(-1)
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
		_ = victim.conn.Close()
		client.total.Add(-1)
		client.idleEvictions.Add(1)
		client.signalLocked()
		return true
	}
	return false
}

func (client *AuthenticatedReplicatedClient) hasAnyIdle() bool {
	client.mu.Lock()
	for ep := client.idleRingHead; ep != nil; ep = ep.ringNext {
		if ep.idleLen.Load() > 0 {
			client.mu.Unlock()
			return true
		}
	}
	client.mu.Unlock()
	return false
}

func (client *AuthenticatedReplicatedClient) tryAcquireIdleFromEndpoint(
	ep *replicatedEndpointPool, now time.Time, control bool,
) (conn *pooledReplicatedConn, closedErr error, expiredCount int, becameEmpty bool) {
	var firstExpired *pooledReplicatedConn
	var moreExpired []*pooledReplicatedConn

	ep.mu.Lock()
	if client.closed.Load() {
		ep.mu.Unlock()
		return nil, ErrReplicatedTLSProfile, 0, false
	}
	if ep.removed {
		ep.mu.Unlock()
		return nil, nil, 0, false
	}
	curGen := client.generation.Load()
	for len(ep.idle) > 0 {
		last := len(ep.idle) - 1
		candidate := ep.idle[last]
		ep.idle[last] = nil
		ep.idle = ep.idle[:last]
		ep.idleLen.Add(-1)
		if candidate.generation != curGen ||
			now.Sub(candidate.lastUsed) > client.maxIdleAge ||
			now.Sub(candidate.created) > client.maxLifetime {
			ep.count--
			expiredCount++
			if firstExpired == nil {
				firstExpired = candidate
			} else {
				moreExpired = append(moreExpired, candidate)
			}
			continue
		}
		if !control {
			if ep.strictDataQuota && !client.tryAcquireDataSlot() {
				ep.idle = append(ep.idle, candidate)
				ep.idleLen.Add(1)
				break
			}
			ep.dataInUse++
		}
		candidate.control = control
		candidate.activeIdx = len(ep.active)
		ep.active = append(ep.active, candidate)
		ep.reusedSinceRing = true
		ep.reuses++
		conn = candidate
		break
	}
	if expiredCount > 0 {
		client.total.Add(-int64(expiredCount))
		becameEmpty = ep.count == 0 && !ep.removed
	}
	ep.mu.Unlock()

	if firstExpired != nil {
		_ = firstExpired.conn.Close()
		for _, c := range moreExpired {
			_ = c.conn.Close()
		}
	}
	return conn, nil, expiredCount, becameEmpty
}

func (client *AuthenticatedReplicatedClient) acquireClass(
	ctx context.Context, endpoint ReplicatedEndpoint, control bool,
) (*pooledReplicatedConn, error) {
	return client.acquireClassInternal(ctx, endpoint, control, false)
}

func (client *AuthenticatedReplicatedClient) acquireClassInternal(
	ctx context.Context, endpoint ReplicatedEndpoint, control bool, manageDeadline bool,
) (*pooledReplicatedConn, error) {
	if client == nil || ctx == nil || !validAuthenticatedEndpoint(endpoint) {
		return nil, ErrReplicatedTLSProfile
	}
	physical := replicatedTransportEndpoint{node: endpoint.Node, address: endpoint.Address}
	for {
		now := time.Now()
		if client.closed.Load() {
			return nil, ErrReplicatedTLSProfile
		}

		// Fast path: check per-endpoint idle stack without touching client.mu.
		if ep := client.lookupEndpoint(physical); ep != nil {
			conn, closedErr, expiredCount, becameEmpty := client.tryAcquireIdleFromEndpoint(ep, now, control)
			if expiredCount > 0 {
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
			if conn != nil {
				if !client.prepareAcquiredDeadline(conn, manageDeadline) {
					continue
				}
				return conn, nil
			}
		}

		// Slow path: coordinate global admission, eviction, dial/handshake, or waiting.
		client.mu.Lock()
		if client.closed.Load() {
			client.mu.Unlock()
			return nil, ErrReplicatedTLSProfile
		}
		ep := client.lookupEndpoint(physical)
		if ep != nil {
			conn, closedErr, expiredCount, becameEmpty := client.tryAcquireIdleFromEndpoint(ep, now, control)
			if expiredCount > 0 {
				if becameEmpty {
					client.pruneEmptyEndpointLocked(ep)
					ep = nil
				}
				client.signalLocked()
			}
			if closedErr != nil {
				client.mu.Unlock()
				return nil, closedErr
			}
			if conn != nil {
				client.mu.Unlock()
				if !client.prepareAcquiredDeadline(conn, manageDeadline) {
					continue
				}
				return conn, nil
			}
		}
		if !client.strictDataQuota.Load() && client.total.Load() >= int64(client.maxConnections-client.controlReserve) {
			client.enterStrictDataQuotaLocked()
		}
		epCount := 0
		if ep != nil {
			ep.mu.Lock()
			epCount = ep.count
			ep.mu.Unlock()
		}
		dataCheckoutAvailable := control || !client.strictDataQuota.Load() ||
			client.dataInUse.Load() < int64(client.maxConnections-client.controlReserve)
		handshakeRoom := (control || client.dataHandshakes < client.maxHandshakes-client.handshakeReserve) &&
			client.handshakes < client.maxHandshakes
		epRoom := epCount < client.maxPerEndpoint
		canCreate := dataCheckoutAvailable && handshakeRoom && epRoom
		if canCreate && client.total.Load() >= int64(client.maxConnections) {
			client.evictOldestIdleLocked()
		}
		if canCreate && client.total.Load() < int64(client.maxConnections) {
			strict := client.strictDataQuota.Load()
			if !control && strict && !client.tryAcquireDataSlot() {
				canCreate = false
			}
			if canCreate {
				ep = client.getOrCreateEndpointLocked(physical)
				client.total.Add(1)
				ep.mu.Lock()
				ep.count++
				if !control {
					ep.dataInUse++
				}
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
				client.mu.Lock()
				client.handshakes--
				if !control {
					client.dataHandshakes--
				}
				client.signalLocked()
				if client.closed.Load() || generation != client.generation.Load() {
					_ = authenticated.Close()
					client.total.Add(-1)
					var reuses uint64
					var decGlobal bool
					ep.mu.Lock()
					ep.count--
					if !control {
						ep.dataInUse--
						decGlobal = ep.strictDataQuota
					}
					empty := ep.count == 0 && !ep.removed
					if empty {
						ep.removed = true
						reuses = ep.reuses
						ep.reuses = 0
					}
					ep.mu.Unlock()
					if decGlobal {
						client.dataInUse.Add(-1)
					}
					if reuses != 0 {
						client.retiredReuses.Add(reuses)
					}
					if empty {
						client.unlinkRingLocked(ep)
						client.deleteEndpointFromShard(ep)
					}
					client.signalLocked()
					client.mu.Unlock()
					return nil, ErrReplicatedTLSProfile
				}
				connection := &pooledReplicatedConn{
					conn:            authenticated,
					reader:          bufio.NewReaderSize(authenticated, replicatedTransportReadBufferBytes),
					endpoint:        physical,
					pool:            ep,
					created:         now,
					lastUsed:        now,
					deadline:        replicatedDeadlineDirtySentinel,
					generation:      generation,
					control:         control,
					deadlineUnknown: !manageDeadline,
				}
				ep.mu.Lock()
				connection.activeIdx = len(ep.active)
				ep.active = append(ep.active, connection)
				ep.mu.Unlock()
				client.mu.Unlock()
				client.dials.Add(1)
				return connection, nil
			}
		}

		curWaiters := int(client.waiters.Load())
		if curWaiters >= client.maxWaiters ||
			!control && client.dataWaiters >= client.maxWaiters-client.waiterReserve {
			client.rejected.Add(1)
			client.mu.Unlock()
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

		// Re-check after publishing waiters++ to prevent missed wakeups from
		// concurrent lock-free fast-path releases or expirations.
		if client.closed.Load() {
			client.decrementWaiter(control)
			return nil, ErrReplicatedTLSProfile
		}
		dataRoom := control || !client.strictDataQuota.Load() ||
			client.dataInUse.Load() < int64(client.maxConnections-client.controlReserve)
		if dataRoom {
			curEp := client.lookupEndpoint(physical)
			var curEpIdle, curEpCount int
			if curEp != nil {
				curEp.mu.Lock()
				curEpIdle = len(curEp.idle)
				curEpCount = curEp.count
				curEp.mu.Unlock()
			}
			if curEpIdle > 0 {
				client.decrementWaiter(control)
				continue
			}
			if handshakeRoom && curEpCount < client.maxPerEndpoint &&
				(client.total.Load() < int64(client.maxConnections) || client.hasAnyIdle()) {
				client.decrementWaiter(control)
				continue
			}
		}

		select {
		case <-ctx.Done():
			client.decrementWaiter(control)
			return nil, context.Cause(ctx)
		case <-wake:
			client.decrementWaiter(control)
		}
	}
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

func (client *AuthenticatedReplicatedClient) prepareAcquiredDeadline(conn *pooledReplicatedConn, manageDeadline bool) bool {
	if manageDeadline {
		conn.deadlineUnknown = false
		return true
	}
	if !conn.deadline.IsZero() {
		if err := conn.conn.SetDeadline(time.Time{}); err != nil {
			client.releaseWithDeadlineState(conn, false, false)
			return false
		}
		conn.deadline = time.Time{}
	}
	conn.deadlineUnknown = true
	return true
}

func (client *AuthenticatedReplicatedClient) release(connection *pooledReplicatedConn, healthy bool) {
	client.releaseWithDeadlineState(connection, healthy, true)
}

func (client *AuthenticatedReplicatedClient) releaseWithDeadlineState(
	connection *pooledReplicatedConn, healthy bool, clearDeadline bool,
) {
	if connection == nil {
		return
	}
	if healthy && (clearDeadline || connection.deadlineUnknown) {
		if !connection.deadline.IsZero() || connection.deadlineUnknown {
			healthy = connection.conn.SetDeadline(time.Time{}) == nil
			if healthy {
				connection.deadline = time.Time{}
				connection.deadlineUnknown = false
			}
		}
	}
	now := time.Now()
	ep := connection.pool
	if ep == nil {
		_ = connection.conn.Close()
		return
	}
	ep.mu.Lock()
	if idx := connection.activeIdx; idx >= 0 && idx < len(ep.active) && ep.active[idx] == connection {
		last := len(ep.active) - 1
		if idx != last {
			moved := ep.active[last]
			ep.active[idx] = moved
			moved.activeIdx = idx
		}
		ep.active[last] = nil
		ep.active = ep.active[:last]
		connection.activeIdx = -1
	}
	wasControl := connection.control
	connection.control = false
	var decGlobal bool
	if !wasControl {
		ep.dataInUse--
		decGlobal = ep.strictDataQuota
	}
	keep := healthy && !client.closed.Load() &&
		connection.generation == client.generation.Load() &&
		now.Sub(connection.created) <= client.maxLifetime &&
		len(ep.idle) < client.maxIdlePerEndpoint
	if keep {
		connection.lastUsed = now
		ep.idle = append(ep.idle, connection)
		ep.idleLen.Add(1)
		if decGlobal {
			client.dataInUse.Add(-1)
		}
		ep.mu.Unlock()
		if client.waiters.Load() > 0 {
			client.signalWaiters()
		}
		return
	}
	ep.count--
	becameEmpty := ep.count == 0 && !ep.removed
	if decGlobal {
		client.dataInUse.Add(-1)
	}
	client.total.Add(-1)
	ep.mu.Unlock()
	_ = connection.conn.Close()
	if !healthy {
		client.poisoned.Add(1)
	}
	if becameEmpty {
		client.maybePruneEmptyEndpoint(ep)
	}
	if client.waiters.Load() > 0 {
		client.signalWaiters()
	}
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

func (client *AuthenticatedReplicatedClient) DoReplicated(ctx context.Context, endpoint ReplicatedEndpoint, request *shardservice.ReplicatedRequest) (*shardservice.ReplicatedResponse, error) {
	if client != nil && client.multiplexed {
		return client.doReplicatedMux(ctx, endpoint, request)
	}
	control := request != nil && replicatedCapabilityUsesControlReserve(request.Capability)
	connection, err := client.acquireClassInternal(ctx, endpoint, control, true)
	if err != nil {
		return nil, err
	}
	response, err := connection.encoder.RoundTripReplicatedReaderCachedDeadline(
		ctx, connection.conn, connection.reader, request, &connection.deadline,
	)
	identityMismatch := err == nil && response != nil && response.HasState &&
		(response.State.Fence.MemberID != endpoint.Member || response.State.Fence.StoreID != endpoint.StoreID ||
			response.State.Fence.NodeIncarnation != endpoint.NodeIncarnation)
	healthy := err == nil && !identityMismatch && context.Cause(ctx) == nil && connection.reader.Buffered() == 0
	client.releaseWithDeadlineState(connection, healthy, false)
	if identityMismatch {
		return nil, ErrReplicatedRoute
	}
	return response, err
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
		for _, conn := range ep.active {
			_ = conn.conn.Close()
		}
		closedIdle := len(ep.idle)
		for i, conn := range ep.idle {
			_ = conn.conn.Close()
			ep.idle[i] = nil
		}
		ep.idle = ep.idle[:0]
		if closedIdle > 0 {
			ep.idleLen.Add(-int64(closedIdle))
			ep.count -= closedIdle
		}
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
			_ = mc.mux.Close()
		}
		if closedIdle+closedMux > 0 {
			client.total.Add(-int64(closedIdle + closedMux))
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

// RotateTLS atomically publishes a new profile and drains every idle stream.
// Checked-out old-generation streams are closed when returned.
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

// Close refuses new checkouts, wakes bounded waiters, and closes every idle
// connection. Checked-out streams are poisoned when their owner returns them.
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
	var idle, dataInUse int
	reuses := client.retiredReuses.Load()
	for ep := client.idleRingHead; ep != nil; ep = ep.ringNext {
		ep.mu.Lock()
		idle += len(ep.idle)
		for _, mc := range ep.muxConns {
			if mc.inFlight.Load() == 0 && !mc.dead.Load() {
				idle++
			}
		}
		dataInUse += ep.dataInUse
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
		DataInUse:                  dataInUse,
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
