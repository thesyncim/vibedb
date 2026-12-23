// Package servicetls turns the certificate-bound rafttransport identity
// foundation into a bounded application-service listener. It deliberately
// carries only fixed binary principals; protocol payloads and authorization
// metadata never enter this layer.
package servicetls

import (
	"bytes"
	"context"
	"errors"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

var (
	ErrInvalidProfile = errors.New("servicetls: invalid profile")
	ErrUnauthorized   = errors.New("servicetls: peer is not authorized")
	ErrBound          = errors.New("servicetls: connection bound exceeded")
)

const (
	AbsoluteMaxConnections = 65536
	AbsoluteMaxIdentities  = 65536
)

// NodeAuthorizer is a compact allowlist of exact certificate Node identities.
// Sorting makes lookup allocation-free and avoids a hash table's per-entry
// space overhead. Updates replace or merge one complete directory under a
// short lock; existing authenticated streams are never revoked by a
// directory update. The trust domain is already verified by PeerTLS.
type NodeAuthorizer struct {
	nodes atomic.Pointer[[]rafttransport.NodeID]
	mu    sync.Mutex
}

func NewNodeAuthorizer(nodes []rafttransport.NodeID) (*NodeAuthorizer, error) {
	if len(nodes) == 0 || len(nodes) > AbsoluteMaxIdentities {
		return nil, ErrInvalidProfile
	}
	owned := slices.Clone(nodes)
	for _, node := range owned {
		if node == (rafttransport.NodeID{}) {
			return nil, ErrInvalidProfile
		}
	}
	slices.SortFunc(owned, compareNode)
	for index := 1; index < len(owned); index++ {
		if owned[index] == owned[index-1] {
			return nil, ErrInvalidProfile
		}
	}
	a := &NodeAuthorizer{}
	a.nodes.Store(&owned)
	return a, nil
}

func compareNode(left, right rafttransport.NodeID) int {
	return bytes.Compare(left[:], right[:])
}

func (authorizer *NodeAuthorizer) allows(identity rafttransport.PeerIdentity) bool {
	if authorizer == nil {
		return false
	}
	snap := authorizer.nodes.Load()
	if snap == nil {
		return false
	}
	_, found := slices.BinarySearchFunc(*snap, identity.Node, compareNode)
	return found
}

// Nodes returns a detached, sorted copy of the currently admitted identities.
// It is a point-in-time directory cut and is safe to use while Serve admits
// new streams.
func (authorizer *NodeAuthorizer) Nodes() []rafttransport.NodeID {
	if authorizer == nil {
		return nil
	}
	snap := authorizer.nodes.Load()
	if snap == nil {
		return nil
	}
	return slices.Clone(*snap)
}

// Update replaces the complete allowlist at one directory revision. The
// revision is checked by the caller's directory authority; this primitive is
// deliberately revision agnostic so it can also serve tests and local
// certificate rotation. Existing streams continue until their handler
// returns.
func (authorizer *NodeAuthorizer) Update(nodes []rafttransport.NodeID) error {
	if authorizer == nil || len(nodes) == 0 || len(nodes) > AbsoluteMaxIdentities {
		return ErrInvalidProfile
	}
	owned := slices.Clone(nodes)
	for _, node := range owned {
		if node == (rafttransport.NodeID{}) {
			return ErrInvalidProfile
		}
	}
	slices.SortFunc(owned, compareNode)
	for index := 1; index < len(owned); index++ {
		if owned[index] == owned[index-1] {
			return ErrInvalidProfile
		}
	}
	authorizer.mu.Lock()
	authorizer.nodes.Store(&owned)
	authorizer.mu.Unlock()
	return nil
}

// Replace publishes the current directory allowlist and permits an empty
// cut. An empty cut rejects new TLS admissions while already authenticated
// streams continue under their captured generation; this is required when the
// last current gateway leaves but an older drain fence is still settling.
func (authorizer *NodeAuthorizer) Replace(nodes []rafttransport.NodeID) error {
	if authorizer == nil || len(nodes) > AbsoluteMaxIdentities {
		return ErrInvalidProfile
	}
	owned := slices.Clone(nodes)
	for _, node := range owned {
		if node == (rafttransport.NodeID{}) {
			return ErrInvalidProfile
		}
	}
	slices.SortFunc(owned, compareNode)
	for index := 1; index < len(owned); index++ {
		if owned[index] == owned[index-1] {
			return ErrInvalidProfile
		}
	}
	authorizer.mu.Lock()
	authorizer.nodes.Store(&owned)
	authorizer.mu.Unlock()
	return nil
}

// Merge adds identities from a newer authenticated directory while retaining
// the prior cut. Retention is required for an in-flight catalog drain whose
// immutable fence still names a departing participant; callers may use Update
// after all such fences have settled.
func (authorizer *NodeAuthorizer) Merge(nodes []rafttransport.NodeID) error {
	if authorizer == nil || len(nodes) == 0 || len(nodes) > AbsoluteMaxIdentities {
		return ErrInvalidProfile
	}
	owned := slices.Clone(nodes)
	for _, node := range owned {
		if node == (rafttransport.NodeID{}) {
			return ErrInvalidProfile
		}
	}
	slices.SortFunc(owned, compareNode)
	for index := 1; index < len(owned); index++ {
		if owned[index] == owned[index-1] {
			return ErrInvalidProfile
		}
	}
	authorizer.mu.Lock()
	defer authorizer.mu.Unlock()
	var current []rafttransport.NodeID
	if snap := authorizer.nodes.Load(); snap != nil {
		current = *snap
	}
	// Bound the union, not the sum of the cuts: repeated or overlapping
	// directory publications must remain valid even at the identity limit.
	merged := make([]rafttransport.NodeID, 0, min(len(current)+len(owned), AbsoluteMaxIdentities))
	left, right := 0, 0
	for left < len(current) && right < len(owned) {
		if len(merged) == AbsoluteMaxIdentities {
			return ErrBound
		}
		switch compareNode(current[left], owned[right]) {
		case -1:
			merged = append(merged, current[left])
			left++
		case 1:
			merged = append(merged, owned[right])
			right++
		default:
			merged = append(merged, current[left])
			left++
			right++
		}
	}
	if len(current)-left+len(owned)-right > AbsoluteMaxIdentities-len(merged) {
		return ErrBound
	}
	merged = append(merged, current[left:]...)
	merged = append(merged, owned[right:]...)
	authorizer.nodes.Store(&merged)
	return nil
}

// Limits bound accepted sockets before a goroutine or TLS handshake can be
// retained. HandshakeDeadline must return a nonzero absolute deadline.
type Limits struct {
	MaxConnections    int
	MaxHandshakes     int
	HandshakeDeadline rafttransport.DeadlineFunc
}

func (limits Limits) valid() bool {
	return limits.MaxConnections > 0 && limits.MaxConnections <= AbsoluteMaxConnections &&
		limits.MaxHandshakes > 0 && limits.MaxHandshakes <= limits.MaxConnections &&
		limits.HandshakeDeadline != nil
}

// Handler synchronously owns one authenticated stream for the duration of the
// call. Serve closes it after return, including on rotation or shutdown.
type Handler func(context.Context, rafttransport.PeerConnection)

type trackedConnection struct {
	rafttransport.PeerConnection
	generation uint64
}

type admissionGenerationKey struct{}

// AdmissionGeneration returns the immutable TLS/allowlist generation that
// admitted this stream. Higher layers use it to bind adjacent policy state to
// the same publication and reject a stream retired between admission and handoff.
func AdmissionGeneration(ctx context.Context) (uint64, bool) {
	if ctx == nil {
		return 0, false
	}
	generation, ok := ctx.Value(admissionGenerationKey{}).(uint64)
	return generation, ok && generation != 0
}

type serverSnap struct {
	tls            *rafttransport.PeerTLS
	authorizer     *NodeAuthorizer
	peerAuthorizer func(rafttransport.PeerConnection) bool
	generation     uint64
}

// Server is a rotation-safe TLS capability. Rotate publishes credentials and
// authorization together and closes every stream from the retired generation.
type Server struct {
	class  rafttransport.TrafficClass
	snap   atomic.Pointer[serverSnap]
	mu     sync.Mutex
	active map[*trackedConnection]struct{}

	authenticated atomic.Uint64
	authRejected  atomic.Uint64
	overloaded    atomic.Uint64
}

type Stats struct {
	Authenticated, AuthenticationRejected, Overloaded uint64
	Generation                                        uint64
	Active                                            int
}

func NewServer(profile *rafttransport.PeerTLS, class rafttransport.TrafficClass, authorizer *NodeAuthorizer) (*Server, error) {
	return newServer(profile, class, authorizer, nil)
}

// NewPeerAuthorizedServer admits against a live authenticated directory instead
// of retaining a second node allowlist. The callback must be bounded and must
// validate the verified certificate identity/key; handlers still authorize the
// requested operation. TLS identity and ALPN checks precede this callback.
func NewPeerAuthorizedServer(profile *rafttransport.PeerTLS, class rafttransport.TrafficClass, authorize func(rafttransport.PeerConnection) bool) (*Server, error) {
	return newServer(profile, class, nil, authorize)
}

func newServer(profile *rafttransport.PeerTLS, class rafttransport.TrafficClass, authorizer *NodeAuthorizer, authorize func(rafttransport.PeerConnection) bool) (*Server, error) {
	if profile == nil || profile.LocalIdentity().Node == (rafttransport.NodeID{}) || authorizer == nil && authorize == nil {
		return nil, ErrInvalidProfile
	}
	// Constructing the config proves class is a supported, isolated ALPN before
	// the capability can be published. The detached config is then discarded.
	if _, err := profile.ServerConfig(class); err != nil {
		return nil, errors.Join(ErrInvalidProfile, err)
	}
	server := &Server{
		class:  class,
		active: make(map[*trackedConnection]struct{}),
	}
	server.snap.Store(&serverSnap{
		tls:            profile,
		authorizer:     authorizer,
		peerAuthorizer: authorize,
		generation:     1,
	})
	return server, nil
}

func (server *Server) snapshot() (*rafttransport.PeerTLS, *NodeAuthorizer, uint64, error) {
	if server == nil {
		return nil, nil, 0, ErrInvalidProfile
	}
	s := server.snap.Load()
	return s.tls, s.authorizer, s.generation, nil
}

// BindPeerAuthorizer installs the live certificate-binding fence used by a
// production service directory. It is separate from Rotate because rotating
// TLS credentials and publishing a catalog directory are independent durable
// revisions; both are checked at admission.
func (server *Server) BindPeerAuthorizer(authorize func(rafttransport.PeerConnection) bool) error {
	if server == nil || authorize == nil {
		return ErrInvalidProfile
	}
	server.mu.Lock()
	cur := server.snap.Load()
	server.snap.Store(&serverSnap{
		tls:            cur.tls,
		authorizer:     cur.authorizer,
		peerAuthorizer: authorize,
		generation:     cur.generation,
	})
	server.mu.Unlock()
	return nil
}

func (server *Server) admit(connection rafttransport.PeerConnection, authorizer *NodeAuthorizer, generation uint64) (*trackedConnection, error) {
	if connection == nil || connection.TrafficClass() != server.class ||
		authorizer != nil && !authorizer.allows(connection.PeerIdentity()) {
		return nil, ErrUnauthorized
	}
	s := server.snap.Load()
	if generation != s.generation || authorizer != s.authorizer {
		return nil, ErrUnauthorized
	}
	peerAuthorizer := s.peerAuthorizer
	if authorizer == nil && peerAuthorizer == nil || peerAuthorizer != nil && !peerAuthorizer(connection) {
		return nil, ErrUnauthorized
	}
	tracked := &trackedConnection{PeerConnection: connection, generation: generation}
	server.mu.Lock()
	defer server.mu.Unlock()
	// A directory publication or credential rotation can race the callback;
	// never retain a stream admitted under the old generation.
	cur := server.snap.Load()
	if generation != cur.generation || authorizer != cur.authorizer {
		return nil, ErrUnauthorized
	}
	server.active[tracked] = struct{}{}
	return tracked, nil
}

func (server *Server) release(connection *trackedConnection) {
	server.mu.Lock()
	delete(server.active, connection)
	server.mu.Unlock()
}

// Rotate atomically changes both credentials and authorization. The local
// binary identity is stable across certificate renewal; changing it requires a
// new listener capability. Existing generation streams are revoked eagerly.
func (server *Server) Rotate(profile *rafttransport.PeerTLS, authorizer *NodeAuthorizer) error {
	if server == nil || profile == nil || authorizer == nil ||
		profile.LocalIdentity().Node == (rafttransport.NodeID{}) {
		return ErrInvalidProfile
	}
	if _, err := profile.ServerConfig(server.class); err != nil {
		return errors.Join(ErrInvalidProfile, err)
	}
	server.mu.Lock()
	cur := server.snap.Load()
	if profile.LocalIdentity() != cur.tls.LocalIdentity() {
		server.mu.Unlock()
		return ErrInvalidProfile
	}
	server.snap.Store(&serverSnap{
		tls:            profile,
		authorizer:     authorizer,
		peerAuthorizer: cur.peerAuthorizer,
		generation:     cur.generation + 1,
	})
	retired := make([]*trackedConnection, 0, len(server.active))
	for connection := range server.active {
		retired = append(retired, connection)
		delete(server.active, connection)
	}
	server.mu.Unlock()
	for _, connection := range retired {
		_ = connection.Close()
	}
	return nil
}

func (server *Server) Stats() Stats {
	if server == nil {
		return Stats{}
	}
	generation := server.snap.Load().generation
	server.mu.Lock()
	active := len(server.active)
	server.mu.Unlock()
	return Stats{Authenticated: server.authenticated.Load(),
		AuthenticationRejected: server.authRejected.Load(), Overloaded: server.overloaded.Load(),
		Generation: generation, Active: active}
}

// Serve accepts, authenticates, authorizes, and synchronously hands bounded
// streams to handler. Raw sockets are bounded before goroutine creation, and
// TLS work has an independent smaller bound.
func (server *Server) Serve(ctx context.Context, listener net.Listener, limits Limits, handler Handler) error {
	if server == nil || ctx == nil || listener == nil || !limits.valid() || handler == nil {
		if listener != nil {
			_ = listener.Close()
		}
		return ErrInvalidProfile
	}
	// Listener failure is also a shutdown: cancel established handlers and
	// pending handshakes before waiting for them to release their slots.
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(ctx, func() { _ = listener.Close() })
	defer stop()
	connectionSlots := make(chan struct{}, limits.MaxConnections)
	handshakeSlots := make(chan struct{}, limits.MaxHandshakes)
	var workers sync.WaitGroup
	defer func() {
		cancel()
		_ = listener.Close()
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
			server.overloaded.Add(1)
			_ = raw.Close()
			continue
		}
		select {
		case handshakeSlots <- struct{}{}:
		default:
			<-connectionSlots
			server.overloaded.Add(1)
			_ = raw.Close()
			continue
		}
		workers.Add(1)
		go func(raw net.Conn) {
			defer workers.Done()
			defer func() { <-connectionSlots }()
			// A gateway frontend may attach a per-socket continuation token to
			// the raw admission connection. Preserve that context across the
			// TLS wrapper; the receiver still validates the committed grant and
			// scope before accepting a request from a Draining principal.
			handledContext := serviceauthz.FrontendConnectionContextFromConn(ctx, raw)
			profile, authorizer, generation, err := server.snapshot()
			if err != nil {
				<-handshakeSlots
				_ = raw.Close()
				return
			}
			connection, err := profile.Server(handledContext, raw, server.class, limits.HandshakeDeadline)
			<-handshakeSlots
			if err != nil {
				server.authRejected.Add(1)
				return
			}
			tracked, err := server.admit(connection, authorizer, generation)
			if err != nil {
				server.authRejected.Add(1)
				_ = connection.Close()
				return
			}
			server.authenticated.Add(1)
			defer server.release(tracked)
			defer tracked.Close()
			stopConnection := context.AfterFunc(ctx, func() { _ = tracked.Close() })
			defer stopConnection()
			handler(context.WithValue(handledContext, admissionGenerationKey{}, generation), tracked)
		}(raw)
	}
}

// FixedDeadline returns a nonzero absolute handshake deadline without putting
// duration arithmetic into callers' accept loops.
func FixedDeadline(timeout time.Duration) rafttransport.DeadlineFunc {
	if timeout <= 0 {
		return nil
	}
	return func() time.Time { return time.Now().Add(timeout) }
}
