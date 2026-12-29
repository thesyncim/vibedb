package raftservice

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/rafttransport"
)

var (
	// ErrInvalidPeerServer reports an incomplete or unbounded authenticated
	// listener/runtime composition.
	ErrInvalidPeerServer = errors.New("raftservice: invalid authenticated peer server")
	// ErrPeerServerClosed reports retirement of the authenticated peer listener.
	ErrPeerServerClosed = errors.New("raftservice: authenticated peer server is closed")
)

const AbsoluteMaxInboundPeerStreams = rafttransport.AbsoluteMaxTransportPeers * 2

const (
	peerServerReady uint32 = iota
	peerServerRunning
	peerServerClosed
)

// PeerServerOptions configures a TLS-only ordinary-Raft ingress listener.
// MaxStreams is an exact concurrency bound. Each stream owns at most one
// receiver frame at a time, so its frame memory is additionally bounded by
// MaxStreams*rafttransport.MaxFrameBytes.
type PeerServerOptions struct {
	Listener          net.Listener
	TLS               *rafttransport.PeerTLS
	Receiver          *rafttransport.OrdinaryReceiver
	HandshakeDeadline rafttransport.DeadlineFunc
	MaxStreams        int
}

// PeerServerStats is a detached snapshot of listener activity. Rejected is
// incremented when the exact active-stream bound is full. Failed counts only
// accepted streams that fail authentication, framing, admission, or handling.
type PeerServerStats struct {
	Accepted uint64
	Rejected uint64
	Failed   uint64
	Active   uint64
}

// PeerServer accepts only mutually authenticated ordinary-Raft streams. It
// does not queue connections in user space: an accepted connection either
// acquires one fixed slot or is closed immediately.
type PeerServer struct {
	listener          net.Listener
	peerTLS           *rafttransport.PeerTLS
	receiver          *rafttransport.OrdinaryReceiver
	handshakeDeadline rafttransport.DeadlineFunc
	slots             chan struct{}

	state   atomic.Uint32
	started chan struct{}
	ctx     context.Context
	cancel  context.CancelCauseFunc

	accepted atomic.Uint64
	rejected atomic.Uint64
	failed   atomic.Uint64
	active   atomic.Uint64
}

// NewPeerServer validates one owned authenticated listener. Ownership of the
// listener transfers only on success.
func NewPeerServer(options PeerServerOptions) (*PeerServer, error) {
	if options.Listener == nil || options.TLS == nil || options.Receiver == nil ||
		options.HandshakeDeadline == nil || options.MaxStreams <= 0 ||
		options.MaxStreams > AbsoluteMaxInboundPeerStreams {
		return nil, ErrInvalidPeerServer
	}
	ctx, cancel := context.WithCancelCause(context.Background())
	return &PeerServer{
		listener: options.Listener, peerTLS: options.TLS, receiver: options.Receiver,
		handshakeDeadline: options.HandshakeDeadline,
		slots:             make(chan struct{}, options.MaxStreams), started: make(chan struct{}),
		ctx: ctx, cancel: cancel,
	}, nil
}

// Run owns the accept loop until parent cancellation, Close, or a terminal
// listener failure. A bad authenticated stream is isolated to that stream.
func (server *PeerServer) Run(parent context.Context) error {
	if server == nil || parent == nil ||
		!server.state.CompareAndSwap(peerServerReady, peerServerRunning) {
		return ErrPeerServerClosed
	}
	close(server.started)
	stopParent := context.AfterFunc(parent, func() {
		cause := context.Cause(parent)
		if cause == nil {
			cause = context.Canceled
		}
		server.cancel(cause)
		_ = server.listener.Close()
	})
	defer stopParent()
	if cause := context.Cause(parent); cause != nil {
		server.cancel(cause)
		_ = server.listener.Close()
	}

	var streams sync.WaitGroup
	defer func() {
		server.state.Store(peerServerClosed)
		server.cancel(ErrPeerServerClosed)
		_ = server.listener.Close()
		streams.Wait()
	}()

	for {
		raw, err := server.listener.Accept()
		if err != nil {
			if cause := context.Cause(server.ctx); cause != nil {
				return cause
			}
			server.cancel(err)
			return err
		}
		select {
		case server.slots <- struct{}{}:
			server.accepted.Add(1)
			server.active.Add(1)
			streams.Add(1)
			go func(connection net.Conn) {
				defer streams.Done()
				defer func() {
					<-server.slots
					server.active.Add(^uint64(0))
				}()
				if serveErr := server.receiver.ServeTLS(
					server.ctx, connection, server.peerTLS, server.handshakeDeadline,
				); serveErr != nil && context.Cause(server.ctx) == nil {
					server.failed.Add(1)
				}
			}(raw)
		default:
			server.rejected.Add(1)
			_ = raw.Close()
		}
	}
}

// Close retires the listener and every active authenticated stream. It is
// idempotent; Run performs the bounded join of stream goroutines.
func (server *PeerServer) Close() error {
	if server == nil {
		return nil
	}
	for {
		state := server.state.Load()
		if state == peerServerClosed {
			return nil
		}
		if server.state.CompareAndSwap(state, peerServerClosed) {
			server.cancel(ErrPeerServerClosed)
			if state == peerServerReady {
				close(server.started)
			}
			return server.listener.Close()
		}
	}
}

// Started closes after Run acquires the listener or Close retires it first.
func (server *PeerServer) Started() <-chan struct{} {
	if server == nil {
		return nil
	}
	return server.started
}

// Running reports whether the listener currently owns its accept loop.
func (server *PeerServer) Running() bool {
	return server != nil && server.state.Load() == peerServerRunning &&
		context.Cause(server.ctx) == nil
}

// Stats returns an allocation-free detached counter snapshot.
func (server *PeerServer) Stats() PeerServerStats {
	if server == nil {
		return PeerServerStats{}
	}
	return PeerServerStats{
		Accepted: server.accepted.Load(), Rejected: server.rejected.Load(),
		Failed: server.failed.Load(), Active: server.active.Load(),
	}
}

const (
	peerRuntimeReady uint32 = iota
	peerRuntimeRunning
	peerRuntimeClosed
)

// AuthenticatedPeerOptions composes the only serving owner lane with both
// directions of the authenticated ordinary-message transport. Registry and
// handlers are injected by the constructor and therefore must be nil in the
// nested transport profiles.
type AuthenticatedPeerOptions struct {
	Registry          *rafttransport.StaticRegistry
	TLS               *rafttransport.PeerTLS
	Dial              rafttransport.RawPeerDialFunc
	Listener          net.Listener
	Owner             Options
	Transport         rafttransport.OrdinaryTransportOptions
	Receiver          rafttransport.OrdinaryReceiverOptions
	HandshakeDeadline rafttransport.DeadlineFunc
	MaxInboundStreams int
}

type peerLaneRunner interface {
	Run(context.Context) error
	Started() <-chan struct{}
	Running() bool
}

type authenticatedPeerCore struct {
	transport *rafttransport.OrdinaryTransport
	server    *PeerServer

	state   atomic.Uint32
	started chan struct{}
	done    chan struct{}
}

func newAuthenticatedPeerCore(
	dst *authenticatedPeerCore,
	registry *rafttransport.StaticRegistry,
	peerTLS *rafttransport.PeerTLS,
	dial rafttransport.RawPeerDialFunc,
	listener net.Listener,
	transportOptions rafttransport.OrdinaryTransportOptions,
	receiverOptions rafttransport.OrdinaryReceiverOptions,
	handshakeDeadline rafttransport.DeadlineFunc,
	maxInboundStreams int,
	bootIncarnation uint64,
	nestedOutboundSet, nestedAuthoritySet bool,
	onDisconnect func(rafttransport.NodeID),
	buildLane func(*rafttransport.OrdinaryTransport) (func(context.Context, rafttransport.Inbound) error, func(), error),
) error {
	if peerTLS == nil {
		return ErrInvalidPeerServer
	}
	identity := peerTLS.LocalIdentity()
	if registry == nil || dial == nil || listener == nil || handshakeDeadline == nil ||
		nestedOutboundSet || nestedAuthoritySet ||
		transportOptions.Registry != nil || transportOptions.Dialer != nil || transportOptions.BootIncarnation != 0 ||
		receiverOptions.Registry != nil || receiverOptions.Handle != nil ||
		identity.Node != registry.LocalNode() || identity.TrustDomain != registry.TrustDomain() {
		return ErrInvalidPeerServer
	}
	transportOptions.Registry = registry
	transportOptions.BootIncarnation = bootIncarnation
	transportOptions.Dialer = rafttransport.TLSOrdinaryDialer{
		TLS: peerTLS, Dial: dial, HandshakeDeadline: handshakeDeadline,
	}
	userTransportDisconnect := transportOptions.OnPeerDisconnect
	transportOptions.OnPeerDisconnect = func(node rafttransport.NodeID) {
		onDisconnect(node)
		if userTransportDisconnect != nil {
			userTransportDisconnect(node)
		}
	}
	transport, err := rafttransport.NewOrdinaryTransport(transportOptions)
	if err != nil {
		return err
	}
	handle, cleanupLane, err := buildLane(transport)
	if err != nil {
		_ = transport.Close()
		return err
	}
	fail := func(err error) error {
		_ = transport.Close()
		if cleanupLane != nil {
			cleanupLane()
		}
		return err
	}
	receiverOptions.Registry = registry
	receiverOptions.RecycleHeartbeats = true
	receiverOptions.Handle = handle
	userReceiverDisconnect := receiverOptions.OnPeerDisconnect
	receiverOptions.OnPeerDisconnect = func(node rafttransport.NodeID) {
		onDisconnect(node)
		if userReceiverDisconnect != nil {
			userReceiverDisconnect(node)
		}
	}
	receiver, err := rafttransport.NewOrdinaryReceiver(receiverOptions)
	if err != nil {
		return fail(err)
	}
	server, err := NewPeerServer(PeerServerOptions{
		Listener: listener, TLS: peerTLS, Receiver: receiver,
		HandshakeDeadline: handshakeDeadline, MaxStreams: maxInboundStreams,
	})
	if err != nil {
		return fail(err)
	}
	dst.transport = transport
	dst.server = server
	dst.started = make(chan struct{})
	dst.done = make(chan struct{})
	return nil
}

// run starts the outbound workers before publishing the lane and listener.
// The first component exit cancels and joins the complete composition.
func (core *authenticatedPeerCore) run(parent context.Context, lane peerLaneRunner) error {
	if core == nil || parent == nil ||
		!core.state.CompareAndSwap(peerRuntimeReady, peerRuntimeRunning) {
		return ErrPeerServerClosed
	}
	ctx, cancel := context.WithCancelCause(parent)
	defer cancel(ErrPeerServerClosed)
	defer close(core.done)
	defer core.state.Store(peerRuntimeClosed)

	results := make(chan peerComponentResult, 3)
	go func() { results <- peerComponentResult{kind: 1, err: core.transport.Run(ctx)} }()
	select {
	case <-core.transport.Started():
	case <-ctx.Done():
	}
	if !core.transport.Running() {
		cause := context.Cause(ctx)
		if cause == nil {
			cause = ErrPeerServerClosed
		}
		cancel(cause)
	}

	// Lane and listener are always started, even if outbound startup failed.
	// Their canceled startup path deterministically closes adopted resources;
	// returning early here would leak both owned capabilities.
	go func() { results <- peerComponentResult{kind: 2, err: lane.Run(ctx)} }()
	go func() { results <- peerComponentResult{kind: 3, err: core.server.Run(ctx)} }()
	select {
	case <-lane.Started():
	case <-ctx.Done():
	}
	select {
	case <-core.server.Started():
	case <-ctx.Done():
	}
	close(core.started)
	if !lane.Running() || !core.server.Running() {
		cancel(ErrPeerServerClosed)
	}

	first := <-results
	cause := first.err
	if cause == nil {
		cause = ErrPeerServerClosed
	}
	cancel(cause)
	// Cancellation closes both components with this exact cause. A concurrent
	// explicit Close would race it with an unrelated "closed" sentinel.
	joined := cause
	for completed := 1; completed < 3; completed++ {
		result := <-results
		if result.err != nil && !errors.Is(result.err, cause) {
			joined = errors.Join(joined, result.err)
		}
	}
	return joined
}

func (core *authenticatedPeerCore) TransportStats(node rafttransport.NodeID) (rafttransport.PeerStats, error) {
	if core == nil || core.transport == nil {
		return rafttransport.PeerStats{}, rafttransport.ErrNodeNotFound
	}
	return core.transport.Stats(node)
}

func (core *authenticatedPeerCore) InboundStats() PeerServerStats {
	if core == nil || core.server == nil {
		return PeerServerStats{}
	}
	return core.server.Stats()
}

func (core *authenticatedPeerCore) Started() <-chan struct{} {
	if core == nil {
		return nil
	}
	return core.started
}

func (core *authenticatedPeerCore) Done() <-chan struct{} {
	if core == nil {
		return nil
	}
	return core.done
}

func (core *authenticatedPeerCore) runningBase() bool {
	return core != nil && core.state.Load() == peerRuntimeRunning &&
		core.transport.Running() && core.server.Running()
}

// AuthenticatedPeerRuntime owns one Host lane, a bounded authenticated outbox,
// and a bounded authenticated listener. It deliberately has no snapshot or
// learner path; those require a separately budgeted traffic capability.
type AuthenticatedPeerRuntime struct {
	authenticatedPeerCore
	owner *Owner
}

// NewAuthenticatedPeerRuntime constructs one fail-closed serving composition.
func NewAuthenticatedPeerRuntime(options AuthenticatedPeerOptions) (*AuthenticatedPeerRuntime, error) {
	boot := multiraft.NewBootIncarnation()
	if options.Owner.Host != nil {
		boot = options.Owner.Host.BootIncarnation()
	}
	var peerOwner atomic.Pointer[Owner]
	runtime := &AuthenticatedPeerRuntime{}
	err := newAuthenticatedPeerCore(
		&runtime.authenticatedPeerCore,
		options.Registry, options.TLS, options.Dial, options.Listener,
		options.Transport, options.Receiver, options.HandshakeDeadline,
		options.MaxInboundStreams, boot,
		options.Owner.Outbound != nil, options.Owner.MembershipAuthority != nil,
		func(rafttransport.NodeID) {
			if active := peerOwner.Load(); active != nil {
				active.NotifyPeerDisconnect()
			}
		},
		func(transport *rafttransport.OrdinaryTransport) (func(context.Context, rafttransport.Inbound) error, func(), error) {
			ownerOptions := options.Owner
			ownerOptions.Outbound = transport
			ownerOptions.MembershipAuthority = options.Registry
			owner, err := NewOwner(ownerOptions)
			if err != nil {
				return nil, nil, err
			}
			peerOwner.Store(owner)
			return owner.TryInboundBestEffort, nil, nil
		},
	)
	if err != nil {
		return nil, err
	}
	runtime.owner = peerOwner.Load()
	return runtime, nil
}

type peerComponentResult struct {
	kind uint8
	err  error
}

// Run starts the outbound workers before publishing the Owner and listener.
// The first component exit cancels and joins the complete composition.
func (runtime *AuthenticatedPeerRuntime) Run(parent context.Context) error {
	if runtime == nil {
		return ErrPeerServerClosed
	}
	return runtime.run(parent, runtime.owner)
}

// Owner returns the sole serialized serving capability. Request listeners may
// call its queueing methods; they never receive the underlying Host.
func (runtime *AuthenticatedPeerRuntime) Owner() *Owner {
	if runtime == nil {
		return nil
	}
	return runtime.owner
}

// Running reports whether the complete runtime is currently serving.
func (runtime *AuthenticatedPeerRuntime) Running() bool {
	return runtime != nil && runtime.runningBase()
}
