package gatewayruntime

import (
	"bytes"
	"context"
	"errors"
	"net"
	"slices"
	"sync"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/rafttransport"
)

type gatewayBoundedPeerConnection struct {
	rafttransport.PeerConnection
	once    sync.Once
	release func()
}

type gatewayControlEndpoint struct {
	Member  gateway.ClusterCatalogDrainMember
	Address string
}

type gatewayClusterControlOpener struct {
	mu        sync.RWMutex
	tls       *rafttransport.PeerTLS
	deadline  rafttransport.DeadlineFunc
	dial      func(context.Context, string) (net.Conn, error)
	addresses map[rafttransport.NodeID]string
	members   map[gateway.ClusterCatalogDrainMember]string
	current   map[rafttransport.NodeID]uint64
	revision  uint64
	slots     chan struct{}
}

func newGatewayClusterControlOpener(
	tls *rafttransport.PeerTLS,
	deadline rafttransport.DeadlineFunc,
	dial func(context.Context, string) (net.Conn, error),
	endpoints []gatewayControlEndpoint,
	maxConnections int,
) (*gatewayClusterControlOpener, error) {
	if tls == nil || deadline == nil || dial == nil || len(endpoints) == 0 ||
		maxConnections <= 0 || maxConnections > gateway.AbsoluteMaxCatalogDrainConcurrency {
		return nil, errGatewayReplicaControl
	}
	addresses := make(map[rafttransport.NodeID]string, len(endpoints))
	members := make(map[gateway.ClusterCatalogDrainMember]string, len(endpoints))
	current := make(map[rafttransport.NodeID]uint64, len(endpoints))
	for _, endpoint := range endpoints {
		if endpoint.Member.Node == (rafttransport.NodeID{}) || endpoint.Member.Incarnation == 0 ||
			endpoint.Address == "" {
			return nil, errGatewayReplicaControl
		}
		if prior, found := addresses[endpoint.Member.Node]; found && prior != endpoint.Address {
			return nil, errGatewayReplicaControl
		}
		addresses[endpoint.Member.Node] = endpoint.Address
		members[endpoint.Member] = endpoint.Address
		current[endpoint.Member.Node] = endpoint.Member.Incarnation
	}
	return &gatewayClusterControlOpener{tls: tls.WithLocalGatewayControlConnections(), deadline: deadline, dial: dial,
		addresses: addresses, members: members, current: current, revision: 1,
		slots: make(chan struct{}, maxConnections)}, nil
}

// Update installs a newer gateway-control directory. Historical member
// identities remain addressable for an immutable drain fence even when they
// disappear from the latest catalog cut. Address substitution for an existing
// incarnation is rejected.
func (opener *gatewayClusterControlOpener) Update(
	revision uint64, endpoints []gatewayControlEndpoint,
) error {
	if opener == nil || revision == 0 || len(endpoints) == 0 {
		return errGatewayReplicaControl
	}
	opener.mu.Lock()
	defer opener.mu.Unlock()
	if revision < opener.revision {
		return errGatewayReplicaControl
	}
	for _, endpoint := range endpoints {
		if endpoint.Member.Node == (rafttransport.NodeID{}) || endpoint.Member.Incarnation == 0 || endpoint.Address == "" {
			return errGatewayReplicaControl
		}
		prior, found := opener.members[endpoint.Member]
		if (found && prior != endpoint.Address) || (!found && revision == opener.revision) {
			return errGatewayReplicaControl
		}
	}
	if revision == opener.revision {
		return nil
	}
	for _, endpoint := range endpoints {
		opener.members[endpoint.Member] = endpoint.Address
		if current, found := opener.current[endpoint.Member.Node]; !found || endpoint.Member.Incarnation >= current {
			opener.addresses[endpoint.Member.Node] = endpoint.Address
			opener.current[endpoint.Member.Node] = endpoint.Member.Incarnation
		}
	}
	opener.revision = revision
	return nil
}

func (opener *gatewayClusterControlOpener) DirectoryRevision() uint64 {
	if opener == nil {
		return 0
	}
	opener.mu.RLock()
	defer opener.mu.RUnlock()
	return opener.revision
}

func (opener *gatewayClusterControlOpener) peerNodes(exclude rafttransport.NodeID) []rafttransport.NodeID {
	if opener == nil {
		return nil
	}
	opener.mu.RLock()
	nodes := make([]rafttransport.NodeID, 0, len(opener.addresses))
	for node := range opener.addresses {
		if node == (rafttransport.NodeID{}) || node == exclude {
			continue
		}
		nodes = append(nodes, node)
	}
	opener.mu.RUnlock()
	slices.SortFunc(nodes, compareNodeIDs)
	return nodes
}

func (opener *gatewayClusterControlOpener) dialGatewayControl(
	ctx context.Context, node rafttransport.NodeID, address string,
) (rafttransport.PeerConnection, error) {
	select {
	case opener.slots <- struct{}{}:
	case <-ctx.Done():
		return nil, context.Cause(ctx)
	}
	raw, err := opener.dial(ctx, address)
	if err != nil || raw == nil {
		<-opener.slots
		if raw != nil {
			_ = raw.Close()
		}
		return nil, errors.Join(err, errGatewayReplicaControl)
	}
	connection, err := opener.tls.Client(
		ctx, raw, node, rafttransport.TrafficGatewayControl, opener.deadline,
	)
	if err != nil {
		_ = raw.Close()
		<-opener.slots
		return nil, err
	}
	return &gatewayBoundedPeerConnection{PeerConnection: connection, release: func() {
		<-opener.slots
	}}, nil
}

func (opener *gatewayClusterControlOpener) OpenGatewayControl(
	ctx context.Context, node rafttransport.NodeID,
) (rafttransport.PeerConnection, error) {
	if opener == nil || ctx == nil || node == (rafttransport.NodeID{}) {
		return nil, errGatewayReplicaControl
	}
	opener.mu.RLock()
	address, found := opener.addresses[node]
	opener.mu.RUnlock()
	if !found {
		return nil, errGatewayReplicaControl
	}
	return opener.dialGatewayControl(ctx, node, address)
}

// OpenGatewayControlMember selects the exact node incarnation captured by a
// drain fence. It is intentionally an additive seam beside the legacy node
// lookup used by older control clients.
func (opener *gatewayClusterControlOpener) OpenGatewayControlMember(
	ctx context.Context, member gateway.ClusterCatalogDrainMember,
) (rafttransport.PeerConnection, error) {
	if opener == nil || ctx == nil || member.Node == (rafttransport.NodeID{}) || member.Incarnation == 0 {
		return nil, errGatewayReplicaControl
	}
	opener.mu.RLock()
	address, found := opener.members[member]
	opener.mu.RUnlock()
	if !found {
		return nil, errGatewayReplicaControl
	}
	return opener.dialGatewayControl(ctx, member.Node, address)
}

func compareNodeIDs(a, b rafttransport.NodeID) int {
	return bytes.Compare(a[:], b[:])
}

func newGatewayClusterDrainCertifier(
	trust rafttransport.TrustDomain,
	tls *rafttransport.PeerTLS,
	handshake, readDeadline, writeDeadline rafttransport.DeadlineFunc,
	dial func(context.Context, string) (net.Conn, error),
	endpoints []gatewayControlEndpoint,
	maxConcurrent int,
) (*gateway.ClusterCatalogDrainCoordinator, *gatewayClusterControlOpener, error) {
	opener, err := newGatewayClusterControlOpener(
		tls, handshake, dial, endpoints, maxConcurrent,
	)
	if err != nil {
		return nil, nil, err
	}
	client, err := gateway.NewClusterCatalogDrainClient(gateway.ClusterCatalogDrainClientOptions{
		Opener: opener, ReadDeadline: readDeadline, WriteDeadline: writeDeadline,
		MaxConcurrent: maxConcurrent,
	})
	if err != nil {
		return nil, nil, err
	}
	members := make([]gateway.ClusterCatalogDrainMember, len(endpoints))
	for index := range endpoints {
		members[index] = endpoints[index].Member
	}
	coordinator, err := gateway.NewClusterCatalogDrainCoordinator(trust, members, client)
	return coordinator, opener, err
}

func (connection *gatewayBoundedPeerConnection) Close() error {
	err := connection.PeerConnection.Close()
	connection.once.Do(connection.release)
	return err
}
