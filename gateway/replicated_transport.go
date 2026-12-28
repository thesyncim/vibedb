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

type replicatedEndpointSlot struct {
	ep   replicatedTransportEndpoint
	pool *replicatedEndpointPool
}

type replicatedEndpointTable struct {
	slots []replicatedEndpointSlot
}

func (t *replicatedEndpointTable) lookup(ep replicatedTransportEndpoint) *replicatedEndpointPool {
	if t == nil || len(t.slots) == 0 {
		return nil
	}
	mask := uint64(len(t.slots) - 1)
	for at := replicatedEndpointHash(ep) & mask; ; at = (at + 1) & mask {
		s := t.slots[at]
		if s.pool == nil {
			return nil
		}
		if s.ep == ep {
			return s.pool
		}
	}
}

func buildReplicatedEndpointTable(entries []replicatedEndpointSlot) *replicatedEndpointTable {
	if len(entries) == 0 {
		return nil
	}
	size := 16
	for size < len(entries)*2 {
		size <<= 1
	}
	slots := make([]replicatedEndpointSlot, size)
	mask := uint64(size - 1)
	for _, e := range entries {
		at := replicatedEndpointHash(e.ep) & mask
		for slots[at].pool != nil {
			at = (at + 1) & mask
		}
		slots[at] = e
	}
	return &replicatedEndpointTable{slots: slots}
}

type replicatedEndpointShard struct {
	snap    atomic.Pointer[replicatedEndpointTable]
	mu      sync.Mutex
	entries []replicatedEndpointSlot
	_       [88]byte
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
	return client.shardFor(physical).snap.Load().lookup(physical)
}

func (shard *replicatedEndpointShard) publishLocked() {
	shard.snap.Store(buildReplicatedEndpointTable(shard.entries))
}

func (client *AuthenticatedReplicatedClient) getOrCreateEndpointLocked(physical replicatedTransportEndpoint) *replicatedEndpointPool {
	shard := client.shardFor(physical)
	if ep := client.lookupEndpoint(physical); ep != nil {
		return ep
	}
	ep := &replicatedEndpointPool{endpoint: physical}
	shard.mu.Lock()
	for i := range shard.entries {
		if shard.entries[i].ep == physical {
			existing := shard.entries[i].pool
			shard.mu.Unlock()
			return existing
		}
	}
	shard.entries = append(shard.entries, replicatedEndpointSlot{ep: physical, pool: ep})
	shard.publishLocked()
	shard.mu.Unlock()
	client.appendRingLocked(ep)
	return ep
}

func (client *AuthenticatedReplicatedClient) deleteEndpointFromShard(ep *replicatedEndpointPool) {
	shard := client.shardFor(ep.endpoint)
	shard.mu.Lock()
	for i := range shard.entries {
		if shard.entries[i].ep == ep.endpoint && shard.entries[i].pool == ep {
			last := len(shard.entries) - 1
			shard.entries[i] = shard.entries[last]
			shard.entries[last] = replicatedEndpointSlot{}
			shard.entries = shard.entries[:last]
			shard.publishLocked()
			break
		}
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
