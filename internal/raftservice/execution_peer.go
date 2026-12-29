package raftservice

import (
	"context"
	"net"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/membershipgrant"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
)

// AuthenticatedExecutionPeerOptions composes all execution-lane owners with a
// single per-peer transport and authenticated listener. Nested transport
// injection points must be nil; this constructor owns the complete wiring.
type AuthenticatedExecutionPeerOptions struct {
	Registry          *rafttransport.StaticRegistry
	TLS               *rafttransport.PeerTLS
	Dial              rafttransport.RawPeerDialFunc
	Listener          net.Listener
	Execution         ExecutionOptions
	Transport         rafttransport.OrdinaryTransportOptions
	Receiver          rafttransport.OrdinaryReceiverOptions
	HandshakeDeadline rafttransport.DeadlineFunc
	MaxInboundStreams int
	// TickInterval is the wall time of one Pulse. When nonzero it enables
	// node-pair liveness: pings after LivenessBounds' idle interval, and a
	// lapse or disconnect wakes only the quiesced groups the peer leads.
	// Zero keeps the fallback of waking every group on a disconnect.
	TickInterval time.Duration
}

type AuthenticatedExecutionPeerRuntime struct {
	authenticatedPeerCore
	owners   *ExecutionOwners
	registry *rafttransport.StaticRegistry
}

func NewAuthenticatedExecutionPeerRuntime(options AuthenticatedExecutionPeerOptions) (*AuthenticatedExecutionPeerRuntime, error) {
	if options.Execution.Lanes == nil {
		return nil, ErrInvalidPeerServer
	}
	var peerOwners atomic.Pointer[ExecutionOwners]
	runtime := &AuthenticatedExecutionPeerRuntime{registry: options.Registry}
	err := newAuthenticatedPeerCore(
		&runtime.authenticatedPeerCore,
		options.Registry, options.TLS, options.Dial, options.Listener,
		options.Transport, options.Receiver, options.HandshakeDeadline,
		options.MaxInboundStreams, options.Execution.Lanes.BootIncarnation(),
		options.Execution.Outbound != nil, options.Execution.MembershipAuthority != nil,
		func(node rafttransport.NodeID) {
			if active := peerOwners.Load(); active != nil {
				active.peerDisconnected(node)
			}
		},
		func(transport *rafttransport.OrdinaryTransport) (func(context.Context, rafttransport.Inbound) error, func(), error) {
			executionOptions := options.Execution
			executionOptions.Outbound = transport
			executionOptions.MembershipAuthority = options.Registry
			owners, err := NewExecutionOwners(executionOptions)
			if err != nil {
				return nil, nil, err
			}
			owners.installLiveness(
				options.Registry.LocalNode(), options.TickInterval, options.Transport.Peers,
				options.Registry, transport,
			)
			peerOwners.Store(owners)
			return owners.TryInboundBestEffort, func() { _ = executionOptions.Lanes.Close() }, nil
		},
	)
	if err != nil {
		return nil, err
	}
	runtime.owners = peerOwners.Load()
	return runtime, nil
}

// Transport exposes the peer's shared ordinary transport. A control-plane
// service that must be constructed before this runtime exists (its routes
// are wired ahead of the peer so the control listener can start) attaches to
// it here once built, rather than through the constructor.
func (runtime *AuthenticatedExecutionPeerRuntime) Transport() *rafttransport.OrdinaryTransport {
	if runtime == nil {
		return nil
	}
	return runtime.transport
}

// RegisterExecutionGroup atomically makes one adopted Runtime visible to the
// deterministic execution lane and ordinary transport. The transport roster
// is published from inside the serialized lane after Host ownership and
// serving metadata are installed, so no authenticated request can observe a
// transport-only or owner-only group. Failure leaves Runtime with the caller.
func (runtime *AuthenticatedExecutionPeerRuntime) RegisterExecutionGroup(
	roster []rafttransport.Member,
	group ExecutionGroup,
) error {
	return runtime.registerExecutionGroup(roster, group, membershipgrant.Grant{})
}

// RegisterExecutionGroupWithGrant atomically restores one retained transition
// grant with its execution group, before the owning lane can process Ready.
func (runtime *AuthenticatedExecutionPeerRuntime) RegisterExecutionGroupWithGrant(
	roster []rafttransport.Member,
	group ExecutionGroup,
	grant membershipgrant.Grant,
) error {
	if !grant.Valid() {
		return ErrInvalidOwner
	}
	return runtime.registerExecutionGroup(roster, group, grant)
}

func (runtime *AuthenticatedExecutionPeerRuntime) registerExecutionGroup(
	roster []rafttransport.Member,
	group ExecutionGroup,
	grant membershipgrant.Grant,
) error {
	if runtime == nil || runtime.registry == nil || runtime.owners == nil ||
		!validExecutionGroup(group) || len(roster) == 0 {
		return ErrInvalidOwner
	}
	local := runtime.registry.LocalNode()
	found := false
	for index := range roster {
		member := roster[index]
		if member.Group != group.Identity.Group {
			return ErrInvalidOwner
		}
		if member.Node == local {
			if found || member.MemberID != group.Identity.MemberID {
				return ErrInvalidOwner
			}
			found = true
		}
	}
	if !found {
		return ErrInvalidOwner
	}
	return runtime.owners.installGroup(group, func(install func(func()) error) error {
		if grant != (membershipgrant.Grant{}) {
			return runtime.registry.InstallGroupWithTransitionGrant(roster, grant, install)
		}
		return runtime.registry.InstallGroup(roster, install)
	})
}

// UnregisterExecutionGroup closes one quiescent dynamically adopted Runtime
// and withdraws its transport identity in the same serialized owner step.
// The full RuntimeIdentity fences stale child-lifecycle retries.
func (runtime *AuthenticatedExecutionPeerRuntime) UnregisterExecutionGroup(
	identity raftmember.RuntimeIdentity,
) error {
	if runtime == nil || runtime.registry == nil || runtime.owners == nil ||
		identity.Group == (raftmember.GroupKey{}) {
		return ErrInvalidOwner
	}
	return runtime.owners.removeGroup(identity, func(remove func(func()) error) error {
		return runtime.registry.RemoveGroup(identity.Group, remove)
	})
}

// Run starts the one shared transport before every owner loop and the shared
// listener. Any component failure cancels and joins the whole composition.
func (runtime *AuthenticatedExecutionPeerRuntime) Run(parent context.Context) error {
	if runtime == nil {
		return ErrPeerServerClosed
	}
	return runtime.run(parent, runtime.owners)
}

func (runtime *AuthenticatedExecutionPeerRuntime) Owners() *ExecutionOwners {
	if runtime == nil {
		return nil
	}
	return runtime.owners
}

func (runtime *AuthenticatedExecutionPeerRuntime) Running() bool {
	return runtime != nil && runtime.runningBase() && runtime.owners.Running()
}
