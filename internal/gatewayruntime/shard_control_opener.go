package gatewayruntime

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/rafttransport"
)

// gatewayShardControlOpener is the one authenticated stream boundary shared by
// the fixed replica-control grammars. The endpoint directory is detached at
// construction and the semaphore is held until the authenticated stream is
// closed, so stalled peers cannot evade the configured connection bound.
type gatewayShardControlOpener struct {
	emptyBucket        []gatewayIdleShardControlConn // one cleared bucket reused across single-stream checks
	mu                 sync.RWMutex
	tls                *rafttransport.PeerTLS
	tlsGeneration      uint64
	deadline           rafttransport.DeadlineFunc
	dial               func(context.Context, string) (net.Conn, error)
	addresses          map[rafttransport.NodeID]string
	members            map[gatewayReplicaControlIdentity]string
	current            map[rafttransport.NodeID]uint64
	revision           uint64
	slots              chan struct{}
	pool               map[gatewayShardControlPoolKey][]gatewayIdleShardControlConn
	idleCount          int
	maxIdlePerEndpoint int
	idleTimeout        time.Duration
	now                func() time.Time
	closed             bool
	closeCtx           context.Context
	closeCancel        context.CancelFunc
	handshakes         atomic.Uint64
}

type gatewayReplicaControlIdentity struct {
	node        rafttransport.NodeID
	incarnation uint64
}

func newGatewayShardControlOpener(
	tls *rafttransport.PeerTLS,
	deadline rafttransport.DeadlineFunc,
	dial func(context.Context, string) (net.Conn, error),
	endpoints []gateway.ReplicatedEndpoint,
	maxConnections int,
) (*gatewayShardControlOpener, error) {
	if tls == nil || deadline == nil || dial == nil || maxConnections <= 0 ||
		maxConnections > 4096 || len(endpoints) == 0 {
		return nil, errGatewayReplicaControl
	}
	addresses := make(map[rafttransport.NodeID]string, len(endpoints))
	members := make(map[gatewayReplicaControlIdentity]string, len(endpoints))
	current := make(map[rafttransport.NodeID]uint64, len(endpoints))
	for _, endpoint := range endpoints {
		if endpoint.Node == (rafttransport.NodeID{}) || endpoint.ControlAddress == "" {
			return nil, errGatewayReplicaControl
		}
		if prior, found := addresses[endpoint.Node]; found && prior != endpoint.ControlAddress {
			return nil, errGatewayReplicaControl
		}
		addresses[endpoint.Node] = endpoint.ControlAddress
		if endpoint.NodeIncarnation == 0 {
			continue
		}
		identity := gatewayReplicaControlIdentity{node: endpoint.Node, incarnation: endpoint.NodeIncarnation}
		if prior, found := members[identity]; found && prior != endpoint.ControlAddress {
			return nil, errGatewayReplicaControl
		}
		members[identity] = endpoint.ControlAddress
		current[endpoint.Node] = endpoint.NodeIncarnation
	}
	closeCtx, closeCancel := context.WithCancel(context.Background())
	return &gatewayShardControlOpener{
		tls:                tls,
		tlsGeneration:      1,
		deadline:           deadline,
		dial:               dial,
		addresses:          addresses,
		members:            members,
		current:            current,
		revision:           1,
		slots:              make(chan struct{}, maxConnections),
		pool:               make(map[gatewayShardControlPoolKey][]gatewayIdleShardControlConn),
		maxIdlePerEndpoint: min(defaultShardControlMaxIdlePerEndpoint, maxConnections),
		idleTimeout:        defaultShardControlIdleTimeout,
		now:                time.Now,
		closeCtx:           closeCtx,
		closeCancel:        closeCancel,
	}, nil
}

// Update installs a newer certified shard-control directory. Endpoint
// identities are keyed by node incarnation and old addresses are retained so
// an in-flight drain or replay can still reach its captured participant. A
// changed address for an existing identity is rejected rather than silently
// retargeting an authenticated command.
func (opener *gatewayShardControlOpener) Update(
	revision uint64, endpoints []gateway.ReplicatedEndpoint,
) error {
	if opener == nil || revision == 0 || len(endpoints) == 0 {
		return errGatewayReplicaControl
	}
	var toClose []rafttransport.PeerConnection
	opener.mu.Lock()
	if revision < opener.revision {
		opener.mu.Unlock()
		return errGatewayReplicaControl
	}
	if revision == opener.revision {
		for _, endpoint := range endpoints {
			if endpoint.NodeIncarnation == 0 {
				if address, found := opener.addresses[endpoint.Node]; !found || address != endpoint.ControlAddress {
					opener.mu.Unlock()
					return errGatewayReplicaControl
				}
				continue
			}
			identity := gatewayReplicaControlIdentity{node: endpoint.Node, incarnation: endpoint.NodeIncarnation}
			if address, found := opener.members[identity]; !found || address != endpoint.ControlAddress {
				opener.mu.Unlock()
				return errGatewayReplicaControl
			}
		}
		opener.mu.Unlock()
		return nil
	}
	// Validate the entire update before mutating maps or evicting idle connections.
	for _, endpoint := range endpoints {
		if endpoint.Node == (rafttransport.NodeID{}) || endpoint.ControlAddress == "" {
			opener.mu.Unlock()
			return errGatewayReplicaControl
		}
		if endpoint.NodeIncarnation == 0 {
			if address, found := opener.addresses[endpoint.Node]; found && address != endpoint.ControlAddress {
				opener.mu.Unlock()
				return errGatewayReplicaControl
			}
			continue
		}
		identity := gatewayReplicaControlIdentity{node: endpoint.Node, incarnation: endpoint.NodeIncarnation}
		if prior, found := opener.members[identity]; found && prior != endpoint.ControlAddress {
			opener.mu.Unlock()
			return errGatewayReplicaControl
		}
	}
	for _, endpoint := range endpoints {
		if endpoint.NodeIncarnation == 0 {
			continue
		}
		identity := gatewayReplicaControlIdentity{node: endpoint.Node, incarnation: endpoint.NodeIncarnation}
		opener.members[identity] = endpoint.ControlAddress
		if current, found := opener.current[endpoint.Node]; !found || endpoint.NodeIncarnation >= current {
			// The exact identity map above is authoritative. The node map is a
			// fallback for older control clients and follows the newest
			// incarnation monotonically.
			if oldAddress := opener.addresses[endpoint.Node]; oldAddress != "" && oldAddress != endpoint.ControlAddress {
				toClose = opener.evictKeyLocked(gatewayShardControlPoolKey{
					node:    endpoint.Node,
					address: oldAddress,
				}, toClose)
			}
			opener.addresses[endpoint.Node] = endpoint.ControlAddress
			opener.current[endpoint.Node] = endpoint.NodeIncarnation
		}
	}
	opener.revision = revision
	opener.mu.Unlock()
	closePeerConnections(toClose)
	return nil
}

func (opener *gatewayShardControlOpener) DirectoryRevision() uint64 {
	if opener == nil {
		return 0
	}
	opener.mu.RLock()
	defer opener.mu.RUnlock()
	return opener.revision
}

func (opener *gatewayShardControlOpener) OpenShardControl(
	ctx context.Context, node rafttransport.NodeID,
) (rafttransport.PeerConnection, error) {
	if opener == nil || ctx == nil || node == (rafttransport.NodeID{}) {
		return nil, errGatewayReplicaControl
	}
	opener.mu.RLock()
	closed := opener.closed
	address, found := opener.addresses[node]
	opener.mu.RUnlock()
	if closed {
		return nil, net.ErrClosed
	}
	if !found {
		return nil, errGatewayReplicaControl
	}
	return opener.openShardControlAt(ctx, node, address)
}

func (opener *gatewayShardControlOpener) OpenShardControlEndpoint(
	ctx context.Context, endpoint gateway.ReplicatedEndpoint,
) (rafttransport.PeerConnection, error) {
	return opener.openControlEndpointUntil(ctx, endpoint, time.Time{})
}

func (opener *gatewayShardControlOpener) openControlEndpointUntil(ctx context.Context, endpoint gateway.ReplicatedEndpoint, until time.Time) (rafttransport.PeerConnection, error) {
	if opener == nil || endpoint.Node == (rafttransport.NodeID{}) || endpoint.NodeIncarnation == 0 || ctx == nil {
		return nil, errGatewayReplicaControl
	}
	opener.mu.RLock()
	closed := opener.closed
	address, found := opener.members[gatewayReplicaControlIdentity{
		node: endpoint.Node, incarnation: endpoint.NodeIncarnation,
	}]
	opener.mu.RUnlock()
	if closed {
		return nil, net.ErrClosed
	}
	if !found || address != endpoint.ControlAddress {
		return nil, errGatewayReplicaControl
	}
	// The common receipt lookup borrows an already-authenticated stream
	// without a timer. Only waiting for a slot or dialing needs a timed context.
	if !until.IsZero() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !time.Now().Before(until) {
			return nil, context.DeadlineExceeded
		}
		select {
		case opener.slots <- struct{}{}:
			key := gatewayShardControlPoolKey{node: endpoint.Node, address: address}
			if idle, ok, closed := opener.popIdle(key); ok {
				return borrowReceiptConnection(opener, key, idle), nil
			} else if closed {
				<-opener.slots
				return nil, net.ErrClosed
			}
			<-opener.slots
		default:
		}
		if deadline, ok := ctx.Deadline(); !ok || until.Before(deadline) {
			var cancel context.CancelFunc
			ctx, cancel = context.WithDeadline(ctx, until)
			defer cancel()
		}
	}
	return opener.openShardControlAt(ctx, endpoint.Node, address)
}

func (opener *gatewayShardControlOpener) openShardControlAt(
	ctx context.Context, node rafttransport.NodeID, address string,
) (rafttransport.PeerConnection, error) {
	select {
	case opener.slots <- struct{}{}:
	case <-ctx.Done():
		return nil, context.Cause(ctx)
	case <-opener.closeCtx.Done():
		return nil, net.ErrClosed
	}
	release := func() { <-opener.slots }
	key := gatewayShardControlPoolKey{node: node, address: address}
	if idle, ok, closed := opener.popIdle(key); closed {
		release()
		return nil, net.ErrClosed
	} else if ok {
		return newGatewayPooledPeerConnection(opener, key, idle.conn, idle.tlsGen, true, release), nil
	}
	connection, tlsGen, err := opener.dialFresh(ctx, node, address)
	if err != nil {
		release()
		return nil, err
	}
	return newGatewayPooledPeerConnection(opener, key, connection, tlsGen, false, release), nil
}
