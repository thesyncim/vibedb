package servicetls

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/rafttransport"
)

type RawDial func(context.Context, string) (net.Conn, error)

type Endpoint struct {
	Address string
	Node    rafttransport.NodeID
}

type ClientOptions struct {
	TLS               *rafttransport.PeerTLS
	Class             rafttransport.TrafficClass
	Endpoints         []Endpoint
	Dial              RawDial
	HandshakeDeadline rafttransport.DeadlineFunc
	MaxConnections    int
	MaxHandshakes     int
}

type clientConnection struct {
	rafttransport.PeerConnection
	owner *Client
	once  sync.Once
}

func (connection *clientConnection) Close() error {
	if connection == nil {
		return nil
	}
	err := connection.PeerConnection.Close()
	connection.once.Do(func() { connection.owner.release(connection) })
	return err
}

type endpointTable struct {
	index bytemap.Table[uint32]
	nodes []rafttransport.NodeID
}

func (t *endpointTable) lookup(address string) (rafttransport.NodeID, bool) {
	idx, ok := t.index.GetString(address)
	if !ok {
		return rafttransport.NodeID{}, false
	}
	return t.nodes[idx], true
}

type clientSnap struct {
	tls        *rafttransport.PeerTLS
	endpoints  endpointTable
	generation uint64
	closed     bool
}

// Client is a bounded, rotation-safe authenticated dial capability. Returned
// streams retain a connection slot until Close, so an outer protocol pool may
// reuse them without weakening the global bound.
type Client struct {
	class       rafttransport.TrafficClass
	dial        RawDial
	deadline    rafttransport.DeadlineFunc
	connections chan struct{}
	handshakes  chan struct{}
	snap        atomic.Pointer[clientSnap]

	mu     sync.Mutex
	active map[*clientConnection]struct{}

	authenticated atomic.Uint64
	rejected      atomic.Uint64
}

type ClientStats struct {
	Authenticated, Rejected uint64
	Generation              uint64
	Active                  int
}

func buildEndpointTable(endpoints []Endpoint) (endpointTable, error) {
	if len(endpoints) == 0 || len(endpoints) > AbsoluteMaxIdentities {
		return endpointTable{}, ErrInvalidProfile
	}
	result := endpointTable{
		nodes: make([]rafttransport.NodeID, 0, len(endpoints)),
	}
	result.index.Reserve(len(endpoints))
	for _, endpoint := range endpoints {
		if endpoint.Address == "" || endpoint.Node == (rafttransport.NodeID{}) {
			return endpointTable{}, ErrInvalidProfile
		}
		if result.index.HasString(endpoint.Address) {
			return endpointTable{}, ErrInvalidProfile
		}
		result.index.PutString(endpoint.Address, uint32(len(result.nodes)))
		result.nodes = append(result.nodes, endpoint.Node)
	}
	return result, nil
}

func NewClient(options ClientOptions) (*Client, error) {
	endpoints, err := buildEndpointTable(options.Endpoints)
	if options.TLS == nil || options.TLS.LocalIdentity().Node == (rafttransport.NodeID{}) ||
		options.Dial == nil || options.HandshakeDeadline == nil ||
		options.MaxConnections <= 0 || options.MaxConnections > AbsoluteMaxConnections ||
		options.MaxHandshakes <= 0 || options.MaxHandshakes > options.MaxConnections || err != nil {
		return nil, errors.Join(ErrInvalidProfile, err)
	}
	// An arbitrary/unsupported ALPN is rejected before publication.
	if _, err = options.TLS.ClientConfig(options.Endpoints[0].Node, options.Class); err != nil {
		return nil, errors.Join(ErrInvalidProfile, err)
	}
	client := &Client{
		class:       options.Class,
		dial:        options.Dial,
		deadline:    options.HandshakeDeadline,
		active:      make(map[*clientConnection]struct{}),
		connections: make(chan struct{}, options.MaxConnections),
		handshakes:  make(chan struct{}, options.MaxHandshakes),
	}
	client.snap.Store(&clientSnap{
		tls:        options.TLS,
		endpoints:  endpoints,
		generation: 1,
	})
	return client, nil
}

func (client *Client) release(connection *clientConnection) {
	client.mu.Lock()
	if _, exists := client.active[connection]; exists {
		delete(client.active, connection)
		<-client.connections
	}
	client.mu.Unlock()
}

// Dial authenticates exactly the configured endpoint identity. Endpoint lookup
// happens only on a cold physical dial; pooled protocol round trips retain no
// identity strings.
func (client *Client) Dial(ctx context.Context, address string) (net.Conn, error) {
	if client == nil || ctx == nil {
		return nil, ErrInvalidProfile
	}
	s := client.snap.Load()
	expected, found := s.endpoints.lookup(address)
	if s.closed || !found {
		return nil, ErrUnauthorized
	}
	profile, generation := s.tls, s.generation
	select {
	case client.connections <- struct{}{}:
	default:
		client.rejected.Add(1)
		return nil, ErrBound
	}
	owned := false
	defer func() {
		if !owned {
			<-client.connections
		}
	}()
	select {
	case client.handshakes <- struct{}{}:
	default:
		client.rejected.Add(1)
		return nil, ErrBound
	}
	raw, err := client.dial(ctx, address)
	if err == nil && raw == nil {
		err = ErrInvalidProfile
	}
	if err != nil {
		<-client.handshakes
		return nil, err
	}
	connection, err := profile.Client(ctx, raw, expected, client.class, client.deadline)
	<-client.handshakes
	if err != nil {
		return nil, err
	}
	tracked := &clientConnection{PeerConnection: connection, owner: client}
	client.mu.Lock()
	cur := client.snap.Load()
	curExpected, curFound := cur.endpoints.lookup(address)
	if cur.closed || cur.generation != generation || !curFound || curExpected != expected {
		client.mu.Unlock()
		_ = connection.Close()
		return nil, ErrUnauthorized
	}
	client.active[tracked] = struct{}{}
	client.authenticated.Add(1)
	client.mu.Unlock()
	owned = true
	return tracked, nil
}

// Rotate publishes credentials and endpoint identities as one generation and
// revokes every pooled or checked-out old-generation stream.
func (client *Client) Rotate(profile *rafttransport.PeerTLS, endpoints []Endpoint) error {
	next, err := buildEndpointTable(endpoints)
	if client == nil || profile == nil || err != nil {
		return ErrInvalidProfile
	}
	if _, err = profile.ClientConfig(endpoints[0].Node, client.class); err != nil {
		return errors.Join(ErrInvalidProfile, err)
	}
	client.mu.Lock()
	cur := client.snap.Load()
	if cur.closed || profile.LocalIdentity() != cur.tls.LocalIdentity() {
		client.mu.Unlock()
		return ErrInvalidProfile
	}
	client.snap.Store(&clientSnap{
		tls:        profile,
		endpoints:  next,
		generation: cur.generation + 1,
	})
	retired := make([]*clientConnection, 0, len(client.active))
	for connection := range client.active {
		retired = append(retired, connection)
	}
	client.mu.Unlock()
	for _, connection := range retired {
		_ = connection.Close()
	}
	return nil
}

func (client *Client) Close() error {
	if client == nil {
		return ErrInvalidProfile
	}
	client.mu.Lock()
	cur := client.snap.Load()
	if cur.closed {
		client.mu.Unlock()
		return nil
	}
	client.snap.Store(&clientSnap{
		tls:        cur.tls,
		endpoints:  cur.endpoints,
		generation: cur.generation + 1,
		closed:     true,
	})
	retired := make([]*clientConnection, 0, len(client.active))
	for connection := range client.active {
		retired = append(retired, connection)
	}
	client.mu.Unlock()
	for _, connection := range retired {
		_ = connection.Close()
	}
	return nil
}

func (client *Client) Stats() ClientStats {
	if client == nil {
		return ClientStats{}
	}
	generation := client.snap.Load().generation
	client.mu.Lock()
	active := len(client.active)
	client.mu.Unlock()
	return ClientStats{Authenticated: client.authenticated.Load(), Rejected: client.rejected.Load(),
		Generation: generation, Active: active}
}
