package shardservice

import (
	"bytes"
	"context"
	"errors"
	"net"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/rafttransport"
)

var ErrReplicatedAuthentication = errors.New("shardservice: replicated peer authentication failed")

// replicatedServerTLSSnapshot is the immutable copy-on-write state published on
// construction and Rotate so hot-path readers (snapshot, LocalIdentity, Stats,
// and fail-fast admission checks) never contend on ReplicatedServerTLS.mu.
type replicatedServerTLSSnapshot struct {
	tls           *rafttransport.PeerTLS
	allow         []rafttransport.NodeID // sorted, pointer-free
	localIdentity rafttransport.PeerIdentity
	generation    uint64
}

// ReplicatedServerTLS is the mandatory mTLS capability for a native RF3
// listener. Its allowlist is an immutable sorted slice of certificate-bound
// gateway NodeIDs; no subject strings or unauthenticated connection fallback exists.
type ReplicatedServerTLS struct {
	state            atomic.Pointer[replicatedServerTLSSnapshot]
	generationAtomic atomic.Uint64
	activeCount      atomic.Int64
	_                [40]byte // isolate read-mostly atomics from mu

	mu            sync.Mutex
	tls           *rafttransport.PeerTLS
	allow         []rafttransport.NodeID
	generation    uint64
	active        map[net.Conn]uint64
	localBindings []*replicatedLocalBinding

	_                 [64]byte // isolate hot atomic counters from write-side mu
	authenticated     atomic.Uint64
	authRejected      atomic.Uint64
	handshakeRejected atomic.Uint64
}

type ReplicatedServerTLSStats struct {
	Authenticated, AuthenticationRejected, HandshakeRejected uint64
	Generation                                               uint64
	Active                                                   int
}

func NewReplicatedServerTLS(profile *rafttransport.PeerTLS, allowed []rafttransport.NodeID) (*ReplicatedServerTLS, error) {
	allow, err := replicatedGatewayAllowlist(allowed)
	if profile == nil || profile.LocalIdentity().Node == (rafttransport.NodeID{}) || err != nil {
		return nil, ErrReplicatedAuthentication
	}
	capability := &ReplicatedServerTLS{
		tls: profile, allow: allow, generation: 1,
		active: make(map[net.Conn]uint64),
	}
	capability.state.Store(&replicatedServerTLSSnapshot{
		tls:           profile,
		allow:         allow,
		localIdentity: profile.LocalIdentity(),
		generation:    1,
	})
	capability.generationAtomic.Store(1)
	return capability, nil
}

func replicatedGatewayAllowlist(nodes []rafttransport.NodeID) ([]rafttransport.NodeID, error) {
	if len(nodes) == 0 || len(nodes) > AbsoluteMaxReplicatedConnections {
		return nil, ErrReplicatedAuthentication
	}
	result := slices.Clone(nodes)
	slices.SortFunc(result, func(a, b rafttransport.NodeID) int {
		return bytes.Compare(a[:], b[:])
	})
	for i := range result {
		if result[i] == (rafttransport.NodeID{}) {
			return nil, ErrReplicatedAuthentication
		}
		if i > 0 && result[i] == result[i-1] {
			return nil, ErrReplicatedAuthentication
		}
	}
	return result, nil
}

func allowlistContains(allow []rafttransport.NodeID, node rafttransport.NodeID) bool {
	if len(allow) <= 16 {
		for i := range allow {
			if allow[i] == node {
				return true
			}
		}
		return false
	}
	_, ok := slices.BinarySearchFunc(allow, node, func(a, b rafttransport.NodeID) int {
		return bytes.Compare(a[:], b[:])
	})
	return ok
}

func (capability *ReplicatedServerTLS) snapshot() (*rafttransport.PeerTLS, uint64) {
	if capability == nil {
		return nil, 0
	}
	snap := capability.state.Load()
	if snap == nil {
		return nil, 0
	}
	return snap.tls, snap.generation
}

// LocalIdentity returns the certificate-bound identity of the storage service
// profile. It is used only when composing an embedded gateway so the local
// destination NodeID remains distinct from the gateway principal.
func (capability *ReplicatedServerTLS) LocalIdentity() rafttransport.PeerIdentity {
	if capability == nil {
		return rafttransport.PeerIdentity{}
	}
	snap := capability.state.Load()
	if snap == nil {
		return rafttransport.PeerIdentity{}
	}
	return snap.localIdentity
}

func (capability *ReplicatedServerTLS) admit(connection rafttransport.PeerConnection, generation uint64) bool {
	if connection == nil || connection.TrafficClass() != rafttransport.TrafficShardNative {
		return false
	}
	identity := connection.PeerIdentity()
	// Lock-free fail-fast check against the immutable COW snapshot before
	// acquiring mu to register the active connection.
	snap := capability.state.Load()
	if snap == nil || generation != snap.generation {
		return false
	}
	if !allowlistContains(snap.allow, identity.Node) {
		return false
	}
	capability.mu.Lock()
	defer capability.mu.Unlock()
	if generation != capability.generation {
		return false
	}
	if !allowlistContains(capability.allow, identity.Node) {
		return false
	}
	capability.active[connection] = generation
	capability.activeCount.Store(int64(len(capability.active)))
	return true
}

func (capability *ReplicatedServerTLS) release(connection net.Conn) {
	capability.mu.Lock()
	delete(capability.active, connection)
	capability.activeCount.Store(int64(len(capability.active)))
	capability.mu.Unlock()
}

func (capability *ReplicatedServerTLS) closeActive() {
	capability.mu.Lock()
	for _, binding := range capability.localBindings {
		binding.cancel()
	}
	clear(capability.localBindings)
	capability.localBindings = capability.localBindings[:0]
	for connection := range capability.active {
		_ = connection.Close()
		delete(capability.active, connection)
	}
	capability.activeCount.Store(0)
	capability.mu.Unlock()
}

// Rotate publishes a new TLS profile and allowlist, then closes every stream
// authenticated under the old generation. In-flight proposals consequently
// retain the protocol's conservative outcome-unknown semantics.
func (capability *ReplicatedServerTLS) Rotate(profile *rafttransport.PeerTLS, allowed []rafttransport.NodeID) error {
	allow, err := replicatedGatewayAllowlist(allowed)
	if capability == nil || profile == nil || profile.LocalIdentity().Node == (rafttransport.NodeID{}) || err != nil {
		return ErrReplicatedAuthentication
	}
	localIdentity := profile.LocalIdentity()
	capability.mu.Lock()
	if localIdentity != capability.tls.LocalIdentity() {
		capability.mu.Unlock()
		return ErrReplicatedAuthentication
	}
	capability.tls, capability.allow = profile, allow
	capability.generation++
	capability.state.Store(&replicatedServerTLSSnapshot{
		tls:           profile,
		allow:         allow,
		localIdentity: localIdentity,
		generation:    capability.generation,
	})
	capability.generationAtomic.Store(capability.generation)
	for _, binding := range capability.localBindings {
		binding.cancel()
	}
	clear(capability.localBindings)
	capability.localBindings = capability.localBindings[:0]
	for connection := range capability.active {
		_ = connection.Close()
		delete(capability.active, connection)
	}
	capability.activeCount.Store(0)
	capability.mu.Unlock()
	return nil
}

func (capability *ReplicatedServerTLS) Stats() ReplicatedServerTLSStats {
	if capability == nil {
		return ReplicatedServerTLSStats{}
	}
	var generation uint64
	if snap := capability.state.Load(); snap != nil {
		generation = snap.generation
	}
	return ReplicatedServerTLSStats{
		Authenticated:          capability.authenticated.Load(),
		AuthenticationRejected: capability.authRejected.Load(),
		HandshakeRejected:      capability.handshakeRejected.Load(),
		Generation:             generation,
		Active:                 int(capability.activeCount.Load()),
	}
}

// ServeAuthenticated is the production RF3 listener. Raw connection and TLS
// handshake slots are both immediate hard bounds; excess sockets are closed.
func (server *ReplicatedServer) ServeAuthenticated(ctx context.Context, listener net.Listener, capability *ReplicatedServerTLS, handshakeDeadline rafttransport.DeadlineFunc, maxConnections, maxHandshakes int) error {
	if server != nil {
		if local := server.local.Load(); local != nil && local.storage != capability {
			return ErrReplicatedAuthentication
		}
	}
	if server == nil || server.owner == nil || server.authorization == nil || ctx == nil || listener == nil || capability == nil || handshakeDeadline == nil ||
		maxConnections <= 0 || maxConnections > AbsoluteMaxReplicatedConnections || maxHandshakes <= 0 || maxHandshakes > maxConnections ||
		!server.state.CompareAndSwap(replicatedServerReady, replicatedServerRunning) {
		return ErrReplicatedWire
	}
	stop := context.AfterFunc(ctx, func() { _ = listener.Close() })
	defer stop()
	defer server.state.Store(replicatedServerClosed)
	defer server.CloseSQLCursors()
	connectionSlots := make(chan struct{}, maxConnections)
	handshakeSlots := make(chan struct{}, maxHandshakes)
	var workers sync.WaitGroup
	defer func() {
		server.state.Store(replicatedServerClosed)
		if local := server.local.Load(); local != nil {
			local.cancel()
		}
		_ = listener.Close()
		capability.closeActive()
		workers.Wait()
	}()
	for {
		raw, err := listener.Accept()
		if err != nil {
			if cause := context.Cause(ctx); cause != nil {
				return cause
			}
			return err
		}
		select {
		case connectionSlots <- struct{}{}:
		default:
			server.rejected.Add(1)
			_ = raw.Close()
			continue
		}
		select {
		case handshakeSlots <- struct{}{}:
		default:
			<-connectionSlots
			capability.handshakeRejected.Add(1)
			_ = raw.Close()
			continue
		}
		server.accepted.Add(1)
		server.active.Add(1)
		workers.Add(1)
		go func(raw net.Conn) {
			defer workers.Done()
			defer func() { <-connectionSlots; server.active.Add(^uint64(0)) }()
			profile, generation := capability.snapshot()
			connection, err := profile.Server(ctx, raw, rafttransport.TrafficShardNative, handshakeDeadline)
			<-handshakeSlots
			if err != nil {
				capability.authRejected.Add(1)
				server.failed.Add(1)
				return
			}
			if !capability.admit(connection, generation) {
				capability.authRejected.Add(1)
				_ = connection.Close()
				return
			}
			capability.authenticated.Add(1)
			defer capability.release(connection)
			defer connection.Close()
			if err := server.serveReplicatedConn(ctx, connection,
				connection.PeerIdentity().Node, true, servicePeerFromConnection(connection)); err != nil && context.Cause(ctx) == nil {
				server.failed.Add(1)
			}
		}(raw)
	}
}
