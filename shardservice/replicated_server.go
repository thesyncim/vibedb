package shardservice

import (
	"context"
	"crypto/sha256"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/frontenddrain"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/resourceguard"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

type replicatedOwner interface {
	Probe(context.Context, raftmember.GroupKey) (raftservice.ServingState, error)
	SubmitOwned(context.Context, raftservice.ServingFence, []byte) (raftservice.Result, error)
	ApplyMembership(context.Context, raftservice.MembershipRequest) error
	ReadPoint(context.Context, raftservice.PointReadRequest) (raftservice.PointReadResult, raftservice.PointReadLease, error)
	ReadTransaction(context.Context, raftservice.TransactionReadRequest) (raftservice.TransactionReadResult, raftservice.TransactionReadLease, error)
	ReadRequestLedger(context.Context, raftservice.RequestLedgerReadRequest) (raftservice.RequestLedgerReadResult, raftservice.RequestLedgerReadLease, error)
	ReadExecutionPin(context.Context, raftservice.ExecutionPinReadRequest) (raftservice.ExecutionPinReadResult, raftservice.ExecutionPinReadLease, error)
	ReadRouteGate(context.Context, raftservice.RouteGateReadRequest) (raftservice.RouteGateReadResult, raftservice.RouteGateReadLease, error)
}

type replicatedAuthorizedOwner interface {
	SubmitOwnedAuthorized(
		context.Context,
		raftservice.ServingFence,
		[]byte,
		raftservice.ProposalAuthorization,
	) (raftservice.Result, error)
}

func replicatedRequestDigest(command []byte) [sha256.Size]byte {
	return sha256.Sum256(command)
}

// ReplicatedServer is the native RF3 shard endpoint, including fenced SQL reads. Serve owns bounded
// connection admission; connection authentication remains an explicit outer
// listener capability.
type ReplicatedServer struct {
	owner                              replicatedOwner
	state                              atomic.Uint32
	requestTimeout                     time.Duration
	frames                             replicatedFrameByteBudget
	sqlHints                           replicatedSQLBudgetHints
	cursors                            sqlCursorRegistry
	hlcClock                           atomic.Pointer[hlc.Clock]
	authorization                      *serviceauthz.Gate
	directory                          atomic.Pointer[serviceauthz.ServiceDirectoryGate]
	serviceDirectoryRequired           atomic.Bool
	directoryCutMu                     sync.Mutex
	directoryCoordinates               frontenddrain.PreparedAckCutReadFloor
	directoryCoordinatesSet            bool
	serviceDirectoryRefreshMu          sync.Mutex
	serviceDirectoryRefreshFlight      chan struct{}
	serviceDirectoryRefreshWaiters     atomic.Int64
	serviceDirectoryRefreshReader      FrontendDrainServiceCutReader
	serviceDirectoryRefreshNode        rafttransport.NodeID
	serviceDirectoryRefreshIncarnation uint64
	serviceDirectoryRefreshKey         [sha256.Size]byte
	audit                              serviceauthz.AuditSink
	serving                            func(raftservice.ServingState) bool
	transition                         func(raftservice.ServingState, *ReplicatedRequest) bool
	concurrentServing                  raftservice.ConcurrentReadAuthorization
	concurrentTransition               func(raftservice.ServingState, *ReplicatedRequest) bool
	local                              atomic.Pointer[replicatedLocalBinding]

	accepted      atomic.Uint64
	rejected      atomic.Uint64
	failed        atomic.Uint64
	active        atomic.Uint64
	frameRejected atomic.Uint64

	proposalUnknownSubmit               atomic.Uint64
	proposalUnknownAbandoned            atomic.Uint64
	proposalInvalidCompletion           atomic.Uint64
	proposalInvalidDeterministic        atomic.Uint64
	proposalInvalidCompletionReasons    atomic.Uint64
	proposalInvalidDeterministicReasons atomic.Uint64
	proposalInvalidDeterministicCode    atomic.Uint32
	proposalInvalidDeterministicApplied atomic.Uint64
	proposalInvalidDeterministicState   atomic.Uint64
	semanticDispatch                    atomic.Uint64

	resources        ReplicatedResourceAdmission
	resourceRejected atomic.Uint64
	rowLocks         *RowLockManager
}

// RowLocks returns the server's shard-leader row-lock manager.
func (server *ReplicatedServer) RowLocks() *RowLockManager {
	if server == nil {
		return nil
	}
	return server.rowLocks
}

// ReplicatedResourceAdmission is a hard process resource watermark consulted
// before a native request does any owner work. Admit calls must be lock-free
// and allocation-free when admitting; a non-nil error rejects the request.
type ReplicatedResourceAdmission interface {
	AdmitRead() error
	AdmitWrite() error
}

// BindResourceAdmission installs the resource watermark before the listener
// starts. It applies to network callers (sequential and mux streams) and to
// in-process semantic dispatch from an embedded gateway (DispatchReplicated)
// alike. Only client data traffic is gated: proposals carrying DataWrite (or
// the unscoped capability 0) are checked with AdmitWrite, and point, batch and
// SQL reads carrying DataRead (or 0) with AdmitRead. A rejection is the
// definite pre-admission, state-free ReplicatedRefusalUnavailable that
// gateways already retry with backoff (proposals) or redirect to another
// replica (reads), so nothing is ever admitted to Raft. Never gated: Probe,
// Membership, the transaction, request-ledger, execution-pin
// and route-gate reads, and Topology, TransactionRecovery, RequestLedger and
// ExecutionPin proposals and reads. They discover leaders, publish catalog
// and controller state, repair membership, and resolve in-flight work
// (including transactions whose DataWrite commit was refused); blocking them
// under pressure would pin intents or stall repair. Raft replication and
// snapshot traffic use separate services and are unaffected. Schema changes
// do not pass here: the schema build service admits a consuming DDL against
// the same disk tier at its RPC entry (schemainstall.BuildControlOptions).
func (server *ReplicatedServer) BindResourceAdmission(admission ReplicatedResourceAdmission) error {
	if server == nil || admission == nil || server.state.Load() != replicatedServerReady {
		return ErrReplicatedWire
	}
	server.resources = admission
	return nil
}

// admitReplicatedResources applies the bound watermark to the operations
// documented on BindResourceAdmission. It returns ReplicatedRefusalNone to
// admit, else the typed resource refusal to send.
func (server *ReplicatedServer) admitReplicatedResources(request *ReplicatedRequest) ReplicatedRefusalCode {
	return server.admitReplicatedCall(request, nil)
}

func (server *ReplicatedServer) admitReplicatedCall(request *ReplicatedRequest, semantic *ShardRequest) ReplicatedRefusalCode {
	if server.resources == nil {
		return ReplicatedRefusalNone
	}
	var err error
	switch request.Operation {
	case ReplicatedPropose:
		if request.Capability == 0 || request.Capability == serviceauthz.CapabilityDataWrite {
			err = server.resources.AdmitWrite()
		}
	case ReplicatedReadLeader, ReplicatedReadFollower, ReplicatedReadBatchLeader, ReplicatedQueryLeader:
		if request.Capability == 0 || request.Capability == serviceauthz.CapabilityDataRead {
			err = server.resources.AdmitRead()
		}
	}
	if err == nil {
		return ReplicatedRefusalNone
	}
	server.resourceRejected.Add(1)
	if request.Operation == ReplicatedQueryLeader {
		server.cursors.refusedStep(request, semantic)
	}
	if errors.Is(err, resourceguard.ErrDiskWatermarkExceeded) {
		return ReplicatedRefusalDiskPressure
	}
	return ReplicatedRefusalMemoryPressure
}

// BindHLCClock installs the Hybrid Logical Clock used by replicated SQL
// session reads and multi-group ReadCut observation.
func (server *ReplicatedServer) BindHLCClock(clock *hlc.Clock) {
	if server == nil {
		return
	}
	server.hlcClock.Store(clock)
}

// HLCClock returns the currently bound HLC clock, or nil if none is bound.
func (server *ReplicatedServer) HLCClock() *hlc.Clock {
	if server == nil {
		return nil
	}
	return server.hlcClock.Load()
}

func (server *ReplicatedServer) ensureHLCClock() *hlc.Clock {
	if c := server.hlcClock.Load(); c != nil {
		return c
	}
	fresh := hlc.NewClock(nil, hlc.DefaultMaxOffset)
	if server.hlcClock.CompareAndSwap(nil, fresh) {
		return fresh
	}
	return server.hlcClock.Load()
}

// BindAuthorization installs the sole production authorization gate before
// the listener starts. Policy rotation occurs atomically through Gate.Rotate;
// every subsequent request observes one complete generation.
func (server *ReplicatedServer) BindAuthorization(
	gate *serviceauthz.Gate,
	audit serviceauthz.AuditSink,
) error {
	if server == nil || gate == nil || server.state.Load() != replicatedServerReady {
		return ErrReplicatedWire
	}
	server.authorization, server.audit = gate, audit
	return nil
}

// SetRequireServiceDirectory makes native and local semantic requests wait
// for a complete catalog-derived service cut. Production fused receivers set
// this before starting their listener; an absent directory then fails closed
// instead of falling back to the static Policy delegate roster.
func (server *ReplicatedServer) SetRequireServiceDirectory(required bool) error {
	if server == nil || server.state.Load() != replicatedServerReady {
		return ErrReplicatedWire
	}
	server.serviceDirectoryRequired.Store(required)
	return nil
}

// BindServiceDirectoryGate installs the committed service-identity fence in
// addition to the existing operator/user Policy gate. Applying a directory
// cut never mutates Policy.Generation.
func (server *ReplicatedServer) BindServiceDirectoryGate(
	directory *serviceauthz.ServiceDirectoryGate,
) error {
	if server == nil || directory == nil || server.state.Load() == replicatedServerClosed {
		return ErrReplicatedWire
	}
	server.directoryCutMu.Lock()
	defer server.directoryCutMu.Unlock()
	return server.bindServiceDirectoryGateLocked(directory)
}

func (server *ReplicatedServer) bindServiceDirectoryGateLocked(
	directory *serviceauthz.ServiceDirectoryGate,
) error {
	cut, ok := directory.Cut()
	if !ok {
		return ErrReplicatedWire
	}
	// A receiver keeps one gate instance for its entire lifetime. Once the
	// first certified cut is published, every subsequent source proof is
	// applied through ServiceDirectoryGate's monotonic CAS instead of swapping
	// a fresh pointer over an in-flight request. This preserves the transition
	// and tombstone history that ApplyCommittedCut uses to reject rollback.
	for {
		current := server.directory.Load()
		if current == nil {
			if server.directory.CompareAndSwap(nil, directory) {
				return nil
			}
			continue
		}
		return current.ApplyCommittedCut(cut)
	}
}

// ServiceDirectoryGate returns the currently installed immutable gate. The
// pointer is stable after the first bind; callers that need a point-in-time
// value should use ServiceDirectoryRevision or the gate's Cut method.
func (server *ReplicatedServer) ServiceDirectoryGate() *serviceauthz.ServiceDirectoryGate {
	if server == nil {
		return nil
	}
	return server.directory.Load()
}

// ServiceDirectoryRevision reports the revision of the gate retained by this
// receiver after a committed-cut install.
func (server *ReplicatedServer) ServiceDirectoryRevision() uint64 {
	gate := server.ServiceDirectoryGate()
	if gate == nil {
		return 0
	}
	return gate.Revision()
}

// BindLocalGatewayPeerTLS binds a validated gateway credential to the local
// storage service. Storage and gateway identities are intentionally distinct:
// storageTLS supplies the exact physical NodeID used for local endpoint
// selection, while gatewayProfile supplies the authenticated delegate
// principal checked by every semantic call. Both profiles must have been
// constructed by rafttransport.NewPeerTLS and must share the same trust
// domain. The binding must be installed before the server starts and after its
// authorization gate has been installed. Rebinding the same two identities is
// permitted during rotation and cancels calls admitted under the old binding.
func (server *ReplicatedServer) BindLocalGatewayPeerTLS(
	storageTLS *ReplicatedServerTLS,
	gatewayProfile *rafttransport.PeerTLS,
) error {
	if server == nil || storageTLS == nil || gatewayProfile == nil ||
		server.authorization == nil || server.state.Load() == replicatedServerClosed {
		return ErrReplicatedWire
	}
	storageProfile, storageGeneration := storageTLS.snapshot()
	storage := storageProfile.LocalIdentity()
	principal := gatewayProfile.LocalIdentity()
	if !validReplicatedPeerIdentity(storage) || !validReplicatedPeerIdentity(principal) ||
		storage.Node == principal.Node || storage.TrustDomain != principal.TrustDomain {
		return ErrReplicatedAuthentication
	}
	gatewayProof, err := storageProfile.AuthorizePeerProfile(gatewayProfile)
	if err != nil {
		return err
	}
	storageProof, err := gatewayProfile.AuthorizePeerProfile(storageProfile)
	if err != nil {
		return err
	}
	old := server.local.Load()
	if old == nil && server.state.Load() != replicatedServerReady {
		return ErrReplicatedWire
	}
	if old != nil && (old.storage != storageTLS || old.principal != principal || old.node != storage.Node) {
		return ErrReplicatedAuthentication
	}
	bindingCtx, cancel := context.WithCancel(context.Background())
	binding := &replicatedLocalBinding{
		principal:   principal,
		servicePeer: serviceauthz.AuthenticatedPeer{Identity: principal, KeyDigest: gatewayProfile.LocalPeerKeyDigest()},
		node:        storage.Node, storage: storageTLS, generation: storageGeneration,
		gatewayProof: gatewayProof, storageProof: storageProof, ctx: bindingCtx, cancel: cancel,
	}
	storageTLS.mu.Lock()
	defer storageTLS.mu.Unlock()
	allowed := allowlistContains(storageTLS.allow, principal.Node)
	if !allowed || storageTLS.generation != storageGeneration ||
		server.state.Load() == replicatedServerClosed || !server.local.CompareAndSwap(old, binding) {
		cancel()
		return ErrReplicatedAuthentication
	}
	if old != nil {
		for i := range storageTLS.localBindings {
			if storageTLS.localBindings[i] == old {
				last := len(storageTLS.localBindings) - 1
				storageTLS.localBindings[i] = storageTLS.localBindings[last]
				storageTLS.localBindings[last] = nil
				storageTLS.localBindings = storageTLS.localBindings[:last]
				break
			}
		}
		old.cancel()
	}
	storageTLS.localBindings = append(storageTLS.localBindings, binding)
	return nil
}

// BindServingAuthority installs an additional live committed-state gate for
// runtimes whose client-serving role can change after startup. The predicate
// is immutable once serving starts and observes the same serialized Owner cut
// used to execute the request.
func (server *ReplicatedServer) BindServingAuthority(
	serving func(raftservice.ServingState) bool,
) error {
	if server == nil || serving == nil || server.state.Load() != replicatedServerReady {
		return ErrReplicatedWire
	}
	server.serving = serving
	// A legacy rebind has no concurrency contract. Disable the warm callback
	// until the caller explicitly installs the matching concurrent predicate.
	server.concurrentServing = nil
	return nil
}

// BindConcurrentServingAuthority opts the warm ExecutionOwners point-read
// lane into the same serving predicate. The callback must be immutable after
// binding, pure, nonblocking, and safe for concurrent calls; callers that
// cannot provide that contract retain the serialized Owner admission.
func (server *ReplicatedServer) BindConcurrentServingAuthority(
	serving raftservice.ConcurrentReadAuthorization,
) error {
	if server == nil || serving == nil || server.state.Load() != replicatedServerReady {
		return ErrReplicatedWire
	}
	server.serving = serving
	server.concurrentServing = serving
	return nil
}

// BindTransitionalServingAuthority installs a narrow authenticated-request
// exception to the serving gate. It is intended for membership-only control
// on a pre-bound replacement voter before that replica enters the final RF3.
func (server *ReplicatedServer) BindTransitionalServingAuthority(
	transition func(raftservice.ServingState, *ReplicatedRequest) bool,
) error {
	if server == nil || transition == nil || server.state.Load() != replicatedServerReady {
		return ErrReplicatedWire
	}
	server.transition = transition
	server.concurrentTransition = nil
	return nil
}

// BindConcurrentTransitionalServingAuthority supplies the matching concurrent
// contract for the narrow transitional exception. Without this binding an
// authenticated request whose serialized predicate includes transition remains
// on the legacy Owner path.
func (server *ReplicatedServer) BindConcurrentTransitionalServingAuthority(
	transition func(raftservice.ServingState, *ReplicatedRequest) bool,
) error {
	if server == nil || transition == nil || server.state.Load() != replicatedServerReady {
		return ErrReplicatedWire
	}
	server.transition = transition
	server.concurrentTransition = transition
	return nil
}

const (
	AbsoluteMaxReplicatedConnections        = 65536
	AbsoluteMaxReplicatedInFlightFrameBytes = int64(1 << 30)
	AbsoluteMaxReplicatedRequestTimeout     = 5 * time.Minute

	defaultReplicatedSQLConcurrency      = int64(2)
	defaultReplicatedNativeFrameHeadroom = int64(32 << 20)
	// DefaultReplicatedInFlightFrameBytes admits two maximum 40 MiB fenced SQL
	// reservations plus both maximum 1 MiB SQL request bodies. The remaining
	// nearly 30 MiB leaves room for ordinary native traffic. SQL execution has
	// a separate 80 MiB quota so small workspaces cannot consume this headroom. It is a
	// process-wide bound shared by every RF3 group hosted by one shard process.
	DefaultReplicatedInFlightFrameBytes = defaultReplicatedSQLConcurrency*replicatedSQLMaximumReservationBytes +
		defaultReplicatedNativeFrameHeadroom
)

type replicatedFrameByteBudget struct {
	limit   int64
	_       [56]byte
	used    atomic.Int64
	_       [56]byte
	sqlUsed atomic.Int64 // subset of used; lock-free when waiters == 0
	_       [56]byte
	waiters atomic.Int32
	waitMu  sync.Mutex
	changed chan struct{}
}

func (budget *replicatedFrameByteBudget) reserve(bytes int64) bool {
	if budget == nil || bytes <= 0 || bytes > budget.limit {
		return false
	}
	if next := budget.used.Add(bytes); next >= bytes && next <= budget.limit {
		return true
	}
	budget.used.Add(-bytes)
	return false
}

func (budget *replicatedFrameByteBudget) release(bytes int64) {
	if budget == nil || bytes <= 0 {
		return
	}
	budget.used.Add(-bytes)
	if budget.waiters.Load() != 0 {
		budget.waitMu.Lock()
		if budget.changed != nil {
			close(budget.changed)
			budget.changed = nil
		}
		budget.waitMu.Unlock()
	}
}

const (
	replicatedServerReady uint32 = iota
	replicatedServerRunning
	replicatedServerClosed
)

// ReplicatedServerStats is an allocation-free detached listener snapshot.
type ReplicatedServerStats struct {
	Accepted           uint64
	Rejected           uint64
	Failed             uint64
	Active             uint64
	FrameRejected      uint64
	InFlightFrameBytes int64

	ProposalUnknownSubmit               uint64
	ProposalUnknownAbandoned            uint64
	ProposalInvalidCompletion           uint64
	ProposalInvalidDeterministic        uint64
	ProposalInvalidCompletionReasons    ReplicatedCompletionInvalidReason
	ProposalInvalidDeterministicReasons ReplicatedDeterministicInvalidReason
	ProposalInvalidDeterministicCode    raftserve.OutcomeCode
	ProposalInvalidDeterministicApplied uint64
	ProposalInvalidDeterministicState   uint64
	SemanticDispatch                    uint64
	// ResourceRejected counts requests refused by BindResourceAdmission.
	ResourceRejected uint64
}

// ReplicatedDeterministicInvalidReason identifies the exact canonical-response
// predicate that rejected a deterministic applied outcome. The serving path
// records bits and numeric witnesses only; it does not allocate diagnostic
// strings or retain command bytes.
type ReplicatedDeterministicInvalidReason uint64

const (
	ReplicatedDeterministicInvalidState ReplicatedDeterministicInvalidReason = 1 << iota
	ReplicatedDeterministicInvalidCode
	ReplicatedDeterministicInvalidAppliedIndex
	ReplicatedDeterministicInvalidStateBehind
	ReplicatedDeterministicInvalidCompletionSequence
	ReplicatedDeterministicInvalidCompletionBytes
)

// ReplicatedCompletionInvalidReason is an allocation-free diagnostic bit set
// for a completed proposal that could not be represented by the canonical
// completion response. Multiple bits may be present. These values describe
// only server-side invariant failures; ordinary unknown outcomes have separate
// counters in ReplicatedServerStats.
type ReplicatedCompletionInvalidReason uint64

const (
	ReplicatedCompletionInvalidNil ReplicatedCompletionInvalidReason = 1 << iota
	ReplicatedCompletionInvalidState
	ReplicatedCompletionInvalidCompletionBound
	ReplicatedCompletionInvalidCompletionBytes
	ReplicatedCompletionInvalidValueBound
	ReplicatedCompletionInvalidEnvelope
	ReplicatedCompletionInvalidSequence
	ReplicatedCompletionInvalidClusterID
	ReplicatedCompletionInvalidClusterIncarnation
	ReplicatedCompletionInvalidTopologyRecoveryEpoch
	ReplicatedCompletionInvalidShardIncarnation
	ReplicatedCompletionInvalidGroupID
	ReplicatedCompletionInvalidAllocationGeneration
	ReplicatedCompletionInvalidReplicaSetVersion
	ReplicatedCompletionInvalidActivePolicyGeneration
	ReplicatedCompletionInvalidProtectionEpoch
	ReplicatedCompletionInvalidRoutingVersion
	ReplicatedCompletionInvalidRouteGeneration
	ReplicatedCompletionInvalidKind
	ReplicatedCompletionInvalidRefusal
	ReplicatedCompletionInvalidRequestDigest
	ReplicatedCompletionInvalidOutcomeCode
	ReplicatedCompletionInvalidAppliedIndex
	ReplicatedCompletionInvalidEmptyCompletion
	ReplicatedCompletionInvalidReadApplied
	ReplicatedCompletionInvalidValue
	ReplicatedCompletionInvalidStateBehind
	ReplicatedCompletionInvalidResult
)

// NewReplicatedServer binds the native RF3 protocol to a group-keyed serving
// capability. Command construction must still explicitly supply authenticated
// client and peer listeners before this becomes a public serving boundary.
func NewReplicatedServer(
	owner replicatedOwner,
	maxInFlightFrameBytes int64,
	requestTimeout time.Duration,
) (*ReplicatedServer, error) {
	if owner == nil || maxInFlightFrameBytes <= 0 ||
		maxInFlightFrameBytes > AbsoluteMaxReplicatedInFlightFrameBytes ||
		requestTimeout <= 0 || requestTimeout > AbsoluteMaxReplicatedRequestTimeout {
		return nil, ErrReplicatedWire
	}
	return &ReplicatedServer{owner: owner, requestTimeout: requestTimeout,
		frames:   replicatedFrameByteBudget{limit: maxInFlightFrameBytes},
		rowLocks: NewRowLockManager()}, nil
}

// ServeLoopbackDevelopment accepts a bounded number of unauthenticated native
// connections only on an explicit loopback listener. Production serving uses
// ServeAuthenticated. There is no
// user-space accept queue: a connection above maxConnections is closed
// immediately. Each admitted connection decodes at most one bounded frame at a
// time and submits through the sole Owner lane. The caller must provide either
// an authenticated listener or a loopback-only development listener.

func (server *ReplicatedServer) Stats() ReplicatedServerStats {
	if server == nil {
		return ReplicatedServerStats{}
	}
	return ReplicatedServerStats{
		Accepted: server.accepted.Load(), Rejected: server.rejected.Load(),
		Failed: server.failed.Load(), Active: server.active.Load(),
		FrameRejected:                server.frameRejected.Load(),
		InFlightFrameBytes:           server.frames.used.Load(),
		ProposalUnknownSubmit:        server.proposalUnknownSubmit.Load(),
		ProposalUnknownAbandoned:     server.proposalUnknownAbandoned.Load(),
		ProposalInvalidCompletion:    server.proposalInvalidCompletion.Load(),
		ProposalInvalidDeterministic: server.proposalInvalidDeterministic.Load(),
		ProposalInvalidCompletionReasons: ReplicatedCompletionInvalidReason(
			server.proposalInvalidCompletionReasons.Load()),
		ProposalInvalidDeterministicReasons: ReplicatedDeterministicInvalidReason(
			server.proposalInvalidDeterministicReasons.Load()),
		ProposalInvalidDeterministicCode: raftserve.OutcomeCode(
			server.proposalInvalidDeterministicCode.Load()),
		ProposalInvalidDeterministicApplied: server.proposalInvalidDeterministicApplied.Load(),
		ProposalInvalidDeterministicState:   server.proposalInvalidDeterministicState.Load(),
		SemanticDispatch:                    server.semanticDispatch.Load(),
		ResourceRejected:                    server.resourceRejected.Load(),
	}
}

// ServeReplicatedConn serves sequential native requests until EOF or the first
// framing/transport error. The caller owns authentication and closes conn.
