package shardservice

import (
	"bufio"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/frontenddrain"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/nodemem"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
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
	_, allowed := storageTLS.allow[principal.Node]
	if !allowed || storageTLS.generation != storageGeneration ||
		server.state.Load() == replicatedServerClosed || !server.local.CompareAndSwap(old, binding) {
		cancel()
		return ErrReplicatedAuthentication
	}
	if old != nil {
		delete(storageTLS.localBindings, old)
		old.cancel()
	}
	if storageTLS.localBindings == nil {
		storageTLS.localBindings = make(map[*replicatedLocalBinding]struct{})
	}
	storageTLS.localBindings[binding] = struct{}{}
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
func (server *ReplicatedServer) ServeLoopbackDevelopment(
	ctx context.Context,
	listener net.Listener,
	maxConnections int,
) error {
	if server == nil || server.owner == nil || ctx == nil || listener == nil ||
		maxConnections <= 0 || maxConnections > AbsoluteMaxReplicatedConnections ||
		!replicatedLoopbackListener(listener) ||
		!server.state.CompareAndSwap(replicatedServerReady, replicatedServerRunning) {
		return ErrReplicatedWire
	}
	stop := context.AfterFunc(ctx, func() { _ = listener.Close() })
	defer stop()
	defer server.state.Store(replicatedServerClosed)
	defer server.CloseSQLCursors()
	if context.Cause(ctx) != nil {
		_ = listener.Close()
	}

	slots := make(chan struct{}, maxConnections)
	var connections sync.WaitGroup
	defer func() {
		_ = listener.Close()
		connections.Wait()
	}()
	for {
		connection, err := listener.Accept()
		if err != nil {
			if cause := context.Cause(ctx); cause != nil {
				return cause
			}
			return err
		}
		select {
		case slots <- struct{}{}:
			server.accepted.Add(1)
			server.active.Add(1)
			connections.Add(1)
			go func(connection net.Conn) {
				defer connections.Done()
				defer func() {
					<-slots
					server.active.Add(^uint64(0))
				}()
				defer connection.Close()
				if err := server.ServeReplicatedConn(ctx, connection); err != nil &&
					context.Cause(ctx) == nil {
					server.failed.Add(1)
				}
			}(connection)
		default:
			server.rejected.Add(1)
			_ = connection.Close()
		}
	}
}

func replicatedLoopbackListener(listener net.Listener) bool {
	address, ok := listener.Addr().(*net.TCPAddr)
	return ok && address.IP != nil && address.IP.IsLoopback()
}

// Stats returns listener counters without touching the Owner lane.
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
func (server *ReplicatedServer) ServeReplicatedConn(
	ctx context.Context,
	conn net.Conn,
) error {
	return server.serveReplicatedConn(ctx, conn, rafttransport.NodeID{}, false, serviceauthz.AuthenticatedPeer{})
}

const replicatedServerReadBufferBytes = 32 << 10

func (server *ReplicatedServer) serveReplicatedConn(
	ctx context.Context,
	conn net.Conn,
	peer rafttransport.NodeID,
	authenticated bool,
	directoryPeer serviceauthz.AuthenticatedPeer,
) error {
	if server == nil || server.owner == nil || ctx == nil || conn == nil ||
		server.requestTimeout <= 0 || server.frames.limit <= 0 {
		return ErrReplicatedWire
	}
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	// One encoder, one reusable read buffer, and one buffered reader serve the
	// whole stream: every request coalesces header+body TLS reads into the
	// connection's read buffer (detaching ownership-transferred proposal
	// commands) and every response reuses one arena.
	var enc FrameEncoder
	readBufPtr := replicatedReadScratchPool.Get().(*[]byte)
	readBuf := (*readBufPtr)[:0]
	defer func() {
		if cap(readBuf) > 0 && cap(readBuf) <= replicatedReadScratchMaxPoolCap {
			clear(readBuf[:cap(readBuf)])
			*readBufPtr = readBuf[:0]
			replicatedReadScratchPool.Put(readBufPtr)
		} else if orig := *readBufPtr; cap(orig) > 0 && cap(orig) <= replicatedReadScratchMaxPoolCap {
			clear(orig[:cap(orig)])
			*readBufPtr = orig[:0]
			replicatedReadScratchPool.Put(readBufPtr)
		}
	}()
	reader := bufio.NewReaderSize(conn, replicatedServerReadBufferBytes)
	if err := conn.SetReadDeadline(time.Now().Add(server.requestTimeout)); err != nil {
		return err
	}
	peeked, peekErr := reader.Peek(1)
	if peekErr != nil {
		if errors.Is(peekErr, io.EOF) {
			return nil
		}
		return peekErr
	}
	if isReplicatedMuxRequestTag(peeked[0]) {
		return server.serveReplicatedMuxConn(ctx, conn, reader, peer, authenticated, directoryPeer)
	}
	for {
		err := server.serveReplicatedRequestAuthorizedReader(ctx, conn, reader, peer, authenticated, directoryPeer, &enc, &readBuf)
		if err != nil {
			if errors.Is(err, errFrameBudget) {
				server.frameRejected.Add(1)
			}
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
	}
}

func (server *ReplicatedServer) serveReplicatedRequest(
	ctx context.Context,
	conn net.Conn,

) error {
	var enc FrameEncoder
	return server.serveReplicatedRequestAuthorizedReader(ctx, conn, conn, rafttransport.NodeID{}, false,
		serviceauthz.AuthenticatedPeer{}, &enc, nil)
}

func (server *ReplicatedServer) serveReplicatedRequestAuthorized(
	ctx context.Context,
	conn net.Conn,
	peer rafttransport.NodeID,
	authenticated bool,
	directoryPeer serviceauthz.AuthenticatedPeer,
	enc *FrameEncoder,
) error {
	return server.serveReplicatedRequestAuthorizedReader(ctx, conn, conn, peer, authenticated, directoryPeer, enc, nil)
}

func (server *ReplicatedServer) serveReplicatedRequestAuthorizedReader(
	ctx context.Context,
	conn net.Conn,
	reader io.Reader,
	peer rafttransport.NodeID,
	authenticated bool,
	directoryPeer serviceauthz.AuthenticatedPeer,
	enc *FrameEncoder,
	readBuf *[]byte,
) error {
	requestCtx, cancel := context.WithTimeout(ctx, server.requestTimeout)
	defer cancel()
	deadline, _ := requestCtx.Deadline()
	if err := conn.SetDeadline(deadline); err != nil {
		return err
	}
	var scratch []byte
	if readBuf != nil {
		scratch = *readBuf
	}
	request, body, _, charged, err := decodeReplicatedRequestInto(reader, &server.frames, scratch, readBuf != nil)
	if errors.Is(err, errFrameBudget) {
		// The refused body was discarded unparsed; answer it and keep serving.
		server.frameRejected.Add(1)
		return enc.EncodeReplicatedResponse(conn, &ReplicatedResponse{
			Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalFrameBudget,
		})
	}
	if err != nil {
		if readBuf != nil && len(body) > 0 {
			clear(body)
			if cap(body) <= maxFrameArenaBytes {
				*readBuf = body[:0]
			}
		}
		return err
	}
	defer server.frames.release(charged)
	if readBuf != nil {
		defer func() {
			clear(body)
			if cap(body) <= maxFrameArenaBytes {
				*readBuf = body[:0]
			}
		}()
	}
	if authenticated {
		directory := server.directory.Load()
		if server.serviceDirectoryRequired.Load() && directory == nil {
			// A mandatory committed gate may still be installing during startup.
			// This is an authenticated, no-state availability response: callers may
			// probe another physical source, while an installed gate that rejects the
			// peer remains an explicit Unauthorized response below.
			return enc.EncodeReplicatedResponse(conn, &ReplicatedResponse{
				Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalUnavailable,
			})
		}
		if directory != nil {
			if !server.authorizeReplicatedPeerWithDirectoryRefresh(requestCtx, directoryPeer, request) {
				return enc.EncodeReplicatedResponse(conn, &ReplicatedResponse{
					Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalUnauthorized,
				})
			}
		} else if !server.authorizeReplicated(peer, request) {
			return enc.EncodeReplicatedResponse(conn, &ReplicatedResponse{
				Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalUnauthorized,
			})
		}
	}
	response := server.executeReplicatedAuthenticated(requestCtx, request, authenticated)
	if response.readLease != nil {
		defer response.readLease.Release()
	}
	return enc.EncodeReplicatedResponse(conn, response)
}

func (server *ReplicatedServer) authorizeReplicated(
	peer rafttransport.NodeID,
	request *ReplicatedRequest,
) bool {
	if server == nil || server.authorization == nil || request == nil ||
		peer == (rafttransport.NodeID{}) {
		return false
	}
	generation := request.Authority.Generation
	if serviceauthz.CheckAndAudit(server.authorization, server.audit, peer, generation,
		serviceauthz.CapabilityDelegate) != serviceauthz.DecisionAllow {
		return false
	}
	if request.Capability == serviceauthz.CapabilityRequestLedger &&
		request.Authority.Node != peer {
		// Internal ledger control is never a twice-forwarded capability. The
		// authenticated gateway service exercises its own narrow authority while
		// the end-user issuer remains sealed inside the inner Head.
		return false
	}
	return serviceauthz.CheckAndAudit(server.authorization, server.audit,
		request.Authority.Node, generation, request.Capability) == serviceauthz.DecisionAllow
}

// authorizeReplicatedPeer consumes the verified TLS leaf binding when a
// committed service directory is installed. The dynamic gate replaces only
// the authenticated service Delegate lookup; forwarded user authority still
// goes through the unchanged static Policy gate below.

func (server *ReplicatedServer) authorizeReplicatedPeerWithDirectory(
	directory *serviceauthz.ServiceDirectoryGate,
	peer serviceauthz.AuthenticatedPeer,
	request *ReplicatedRequest,
) bool {
	if server == nil || request == nil || !peer.Valid() || server.authorization == nil {
		return false
	}
	if directory == nil {
		return server.authorizeReplicated(peer.Identity.Node, request)
	}
	scope, scoped := FrontendContinuationScopeForReplicatedRequest(request)
	if scoped && request.Continuation != nil {
		var scopeOK bool
		scope, scopeOK = FrontendContinuationScopeForReplicatedRequestWithProtocol(request,
			request.Continuation.Scope.Protocol)
		if !scopeOK {
			return false
		}
	}
	if request.Continuation != nil {
		if !scoped || directory.CheckFrontendContinuation(peer, request.Authority.Generation,
			*request.Continuation, scope) != serviceauthz.DecisionAllow {
			return false
		}
		if scope.Action != serviceauthz.FrontendActionForwardedData {
			return directory.CheckInternalFrontendContinuation(peer, request.Authority,
				*request.Continuation, scope) == serviceauthz.DecisionAllow
		}
	} else if scoped && scope.Action != serviceauthz.FrontendActionForwardedData &&
		request.Authority.Node == peer.Identity.Node {
		// A draining gateway must finish its own catalog, ledger, pin, and
		// recovery work under the exact committed internal resource fence. This
		// is not frontend delegation: it has no connection token and cannot
		// authorize forwarded user data. Check it before CheckDelegate, whose
		// empty legacy service fence intentionally denies a Draining principal.
		if directory.CheckInternalScope(peer, request.Authority, scope) != serviceauthz.DecisionAllow {
			return false
		}
		return true
	} else if directory.CheckDelegate(peer, request.Authority.Generation,
		serviceFenceForReplicatedRequest(request)) != serviceauthz.DecisionAllow {
		return false
	}
	if scoped && scope.Action != serviceauthz.FrontendActionForwardedData {
		return false
	}
	if !scoped && replicatedRequestRequiresServiceScope(request) {
		return false
	}
	if request.Authority.Node != peer.Identity.Node && directory.ManagedPrincipal(request.Authority.Node) {
		// A directory-managed service authority must be admitted by its own
		// current authenticated binding. The legacy Policy remains the user and
		// operator authority, but cannot resurrect a retired service principal.
		return false
	}
	if request.Capability == serviceauthz.CapabilityRequestLedger && request.Authority.Node != peer.Identity.Node {
		return false
	}
	return serviceauthz.CheckAndAudit(server.authorization, server.audit,
		request.Authority.Node, request.Authority.Generation, request.Capability) == serviceauthz.DecisionAllow
}

func (server *ReplicatedServer) executeReplicated(
	ctx context.Context,
	request *ReplicatedRequest,
) *ReplicatedResponse {
	return server.executeReplicatedAuthenticated(ctx, request, false)
}

// executeReplicatedAuthenticated and executeReplicatedAuthenticatedInto are
// the network entries (sequential stream and mux). They apply the resource
// watermark exactly as DispatchReplicated does for in-process callers.
func (server *ReplicatedServer) executeReplicatedAuthenticated(
	ctx context.Context,
	request *ReplicatedRequest,
	authenticated bool,
) *ReplicatedResponse {
	if code := server.admitReplicatedResources(request); code != ReplicatedRefusalNone {
		return replicatedResourceRefusal(code)
	}
	return server.executeReplicatedAuthenticatedCallDirectInto(ctx, request, authenticated, nil, false, nil, nil)
}

func (server *ReplicatedServer) executeReplicatedAuthenticatedInto(
	ctx context.Context,
	request *ReplicatedRequest,
	authenticated bool,
	dst *ReplicatedResponse,
) *ReplicatedResponse {
	if code := server.admitReplicatedResources(request); code != ReplicatedRefusalNone {
		return replicatedResourceRefusalInto(dst, code)
	}
	return server.executeReplicatedAuthenticatedCallDirectInto(ctx, request, authenticated, nil, false, nil, dst)
}

// replicatedResourceRefusal is returned before Probe or proposal submission,
// so provably nothing was admitted. It is state-free and typed by the
// tripped watermark, so the caller reports a resource condition rather than
// an unreachable leader.
func replicatedResourceRefusal(code ReplicatedRefusalCode) *ReplicatedResponse {
	return &ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: code}
}

func replicatedResourceRefusalInto(dst *ReplicatedResponse, code ReplicatedRefusalCode) *ReplicatedResponse {
	response := ensureReplicatedResponse(dst)
	*response = ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: code}
	return response
}

func allowAllServingState(raftservice.ServingState) bool {
	return true
}

func ensureReplicatedResponse(dst *ReplicatedResponse) *ReplicatedResponse {
	if dst != nil {
		return dst
	}
	return new(ReplicatedResponse)
}

// executeReplicatedAuthenticatedCallValidated is the internal semantic
// dispatch path. DispatchReplicated has already run the complete call grammar
// and frame-size check before admission, so a typed SQL read can skip repeating
// that immutable validation while legacy/direct callers retain the checked
// wrapper above.
func (server *ReplicatedServer) executeReplicatedAuthenticatedCallValidated(
	ctx context.Context,
	request *ReplicatedRequest,
	authenticated bool,
	sql *ShardRequest,
	semanticValidated bool,
) *ReplicatedResponse {
	return server.executeReplicatedAuthenticatedCallDirectInto(ctx, request, authenticated, sql, semanticValidated, nil, nil)
}

func (server *ReplicatedServer) executeReplicatedAuthenticatedCallDirect(
	ctx context.Context,
	request *ReplicatedRequest,
	authenticated bool,
	sql *ShardRequest,
	semanticValidated bool,
	directSQL *DirectSQLTarget,
) *ReplicatedResponse {
	return server.executeReplicatedAuthenticatedCallDirectInto(ctx, request, authenticated, sql, semanticValidated, directSQL, nil)
}

func (server *ReplicatedServer) executeReplicatedAuthenticatedCallDirectInto(
	ctx context.Context,
	request *ReplicatedRequest,
	authenticated bool,
	sql *ShardRequest,
	semanticValidated bool,
	directSQL *DirectSQLTarget,
	dst *ReplicatedResponse,
) *ReplicatedResponse {
	authorizedOwner, fusedProposal := server.owner.(replicatedAuthorizedOwner)
	fusedProposal = fusedProposal && request.Operation == ReplicatedPropose
	// QueryLeader normally starts with a status probe so the SQL identity can
	// be checked before taking a read cut. A canonical single-key request can
	// establish that same identity from the serialized point cut, avoiding the
	// duplicate owner-lane barrier. Decode a remote nested SQL frame once here;
	// local semantic callers already supplied the typed request.
	query := sql
	queryValidated := semanticValidated
	var pooledQuery *ShardRequest
	if request.Operation == ReplicatedQueryLeader {
		if query == nil {
			pooled := acquirePooledShardRequest()
			if decodeErr := decodeReplicatedSQLRequestInto(request.Query, pooled); decodeErr == nil {
				pooledQuery = pooled
				defer releasePooledShardRequest(pooledQuery)
				query, queryValidated = pooled, true
			} else {
				releasePooledShardRequest(pooled)
			}
		} else if !queryValidated && ValidateRequest(query) == nil {
			queryValidated = true
		}
	}
	fusedPoint := request.Operation == ReplicatedQueryLeader && query != nil &&
		queryValidated && replicatedSQLPointReadEligible(query)
	if fusedPoint {
		_, fusedPoint = server.owner.(replicatedSQLPointReadOwner)
	}
	fusedData := false
	if request.Operation == ReplicatedQueryLeader && query != nil && queryValidated && !fusedPoint {
		if query.ReadPolicy == ReadStale {
			_, hasLegacyFollower := server.owner.(ReplicatedSQLFollowerReadOwner)
			_, hasFollowerInto := server.owner.(replicatedSQLFollowerReadIntoOwner)
			fusedData = !hasLegacyFollower && hasFollowerInto
		} else if query.ReadPolicy == ReadFollower {
			_, fusedData = server.owner.(replicatedSQLFollowerReadIntoOwner)
		} else {
			_, hasRead := server.owner.(replicatedSQLReadOwner)
			_, hasPoint := server.owner.(replicatedSQLPointReadOwner)
			fusedData = hasRead && hasPoint
		}
	}
	fusedQuery := fusedPoint || fusedData
	fusedRead := replicatedReadOperation(request.Operation) || fusedQuery
	var readAuthorize raftservice.ProposalAuthorization
	if fusedRead || request.Operation == ReplicatedQueryLeader {
		if authenticated && server.transition != nil {
			readAuthorize = func(candidate raftservice.ServingState) bool {
				return server.serving == nil || server.serving(candidate) ||
					server.transition(candidate, request)
			}
		} else if server.serving != nil {
			readAuthorize = server.serving
		}
	}
	var concurrentReadAuthorize raftservice.ConcurrentReadAuthorization
	if fusedQuery && (query == nil || (query.ReadPolicy != ReadStale && query.ReadPolicy != ReadFollower)) &&
		server.serving != nil && server.concurrentServing != nil &&
		(!authenticated || server.transition == nil || server.concurrentTransition != nil) {
		if authenticated && server.concurrentTransition != nil {
			concurrentReadAuthorize = func(candidate raftservice.ServingState) bool {
				return server.concurrentServing(candidate) ||
					server.concurrentTransition(candidate, request)
			}
		} else {
			concurrentReadAuthorize = server.concurrentServing
		}
	}
	var state raftservice.ServingState
	var wireState ReplicatedMemberState
	if !fusedProposal && !fusedRead {
		var stateErr error
		state, stateErr = server.owner.Probe(ctx, request.Fence.Group)
		wireState = replicatedWireState(state)
		if stateErr != nil {
			response := ensureReplicatedResponse(dst)
			*response = ReplicatedResponse{
				Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalUnavailable,
			}
			return response
		}
		if server.serving != nil && !server.serving(state) &&
			(!authenticated || server.transition == nil || !server.transition(state, request)) {
			response := ensureReplicatedResponse(dst)
			*response = ReplicatedResponse{
				Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalUnavailable,
				HasState: true, State: wireState,
			}
			return response
		}
		if request.Fence.AllocationGeneration != state.Identity.AllocationGeneration {
			response := ensureReplicatedResponse(dst)
			*response = ReplicatedResponse{
				Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalStaleFence,
				HasState: true, State: wireState,
			}
			return response
		}
	}
	if request.Operation == ReplicatedProbe {
		response := ensureReplicatedResponse(dst)
		*response = ReplicatedResponse{Kind: ReplicatedHandshake, HasState: true, State: wireState}
		return response
	}
	if request.Operation == ReplicatedMembership {
		err := server.owner.ApplyMembership(ctx, raftservice.MembershipRequest{
			Fence: raftservice.ServingFence{
				Group: request.Fence.Group, AllocationGeneration: request.Fence.AllocationGeneration,
				Command: request.Fence.Command, MemberID: request.Fence.MemberID,
				StoreID: request.Fence.StoreID, NodeIncarnation: request.Fence.NodeIncarnation,
				Term: request.Fence.Term,
			},
			Kind: request.Membership.Kind, TransitionID: request.Membership.TransitionID,
			MetadataEpoch:             request.Membership.MetadataEpoch,
			CatalogGeneration:         request.Membership.CatalogGeneration,
			ExpectedReplicaSetVersion: request.Membership.ExpectedReplicaSetVersion,
			SourceMember:              request.Membership.SourceMember,
			TargetMember:              request.Membership.TargetMember,
		})
		if refreshed, refreshErr := server.owner.Probe(ctx, request.Fence.Group); refreshErr == nil {
			wireState = replicatedWireState(refreshed)
		}
		if err == nil {
			return &ReplicatedResponse{Kind: ReplicatedMembershipAccepted, HasState: true, State: wireState}
		}
		switch {
		case errors.Is(err, raftservice.ErrOutcomeUnknown), errors.Is(err, context.Canceled),
			errors.Is(err, context.DeadlineExceeded):
			return &ReplicatedResponse{Kind: ReplicatedOutcomeUnknown, HasState: true, State: wireState}
		case errors.Is(err, raftmodel.ErrNotLeader):
			return &ReplicatedResponse{Kind: ReplicatedNotLeader, HasState: true, State: wireState}
		case errors.Is(err, raftservice.ErrMembershipUnauthorized):
			return membershipRefusal(wireState, ReplicatedRefusalMembershipUnauthorized)
		case errors.Is(err, raftservice.ErrMembershipStale), errors.Is(err, raftservice.ErrServingFence):
			return membershipRefusal(wireState, ReplicatedRefusalMembershipStale)
		case errors.Is(err, raftservice.ErrMembershipMalformed):
			return membershipRefusal(wireState, ReplicatedRefusalMembershipMalformed)
		case errors.Is(err, raftservice.ErrMembershipNotCaughtUp):
			return membershipRefusal(wireState, ReplicatedRefusalMembershipNotCaughtUp)
		case errors.Is(err, raftmodel.ErrAdmissionBound), errors.Is(err, raftmodel.ErrConfChangePending),
			errors.Is(err, raftmodel.ErrLeaderTransferPending):
			return membershipRefusal(wireState, ReplicatedRefusalAdmissionBound)
		default:
			return membershipRefusal(wireState, ReplicatedRefusalUnavailable)
		}
	}
	if request.Operation == ReplicatedQueryLeader {
		return server.executeReplicatedQueryCallDirectInto(ctx, request, state, query, readAuthorize, queryValidated, sql != nil, fusedQuery, directSQL, concurrentReadAuthorize, dst)
	}
	if request.Operation == ReplicatedReadBarrier || request.Operation == ReplicatedReadBarrierStaleDemand {
		return server.readLinearizableBarrier(ctx, request, wireState, readAuthorize, dst)
	}
	if request.Operation == ReplicatedRowLock {
		return server.handleReplicatedRowLock(ctx, request, wireState, readAuthorize, dst)
	}
	if request.Operation == ReplicatedReadBatchLeader {
		batchOwner, ok := server.owner.(interface {
			ReadPointBatch(context.Context, raftservice.PointReadBatchRequest) (raftservice.PointReadBatchResult, raftservice.PointReadLease, error)
		})
		if !ok {
			return &ReplicatedResponse{Kind: ReplicatedRefusal,
				Refusal: ReplicatedRefusalUnavailable, HasState: true, State: wireState}
		}
		result, readLease, readErr := batchOwner.ReadPointBatch(ctx, raftservice.PointReadBatchRequest{
			Fence: raftservice.ServingFence{
				Group: request.Fence.Group, AllocationGeneration: request.Fence.AllocationGeneration,
				Command: request.Fence.Command, MemberID: request.Fence.MemberID,
				StoreID: request.Fence.StoreID, NodeIncarnation: request.Fence.NodeIncarnation,
				Term: request.Fence.Term,
			},
			Packed: request.BatchRead, MinimumApplied: request.MinimumApplied,
			MaxResultBytes: int(request.MaxValueBytes), Authorize: readAuthorize,
		})
		if readErr != nil && readLease != nil {
			readLease.Release()
			readLease = nil
		}
		if readErr == nil {
			wireState = replicatedWireState(result.State)
			wireState = replicatedReadState(wireState, request.Fence, result.Applied)
			response := ensureReplicatedResponse(dst)
			*response = ReplicatedResponse{Kind: ReplicatedReadBatchResult,
				HasState: true, State: wireState, ReadApplied: result.Applied,
				Value: result.Data, readLease: readLease}
			if validReplicatedResponse(response) {
				return response
			}
			if readLease != nil {
				readLease.Release()
			}
			return &ReplicatedResponse{Kind: ReplicatedRefusal,
				Refusal: ReplicatedRefusalUnavailable, HasState: true, State: wireState}
		}
		if refreshed, refreshErr := server.owner.Probe(ctx, request.Fence.Group); refreshErr == nil {
			wireState = replicatedWireState(refreshed)
		}
		switch {
		case errors.Is(readErr, raftmodel.ErrNotLeader),
			errors.Is(readErr, raftmodel.ErrReadLeadershipLost):
			return &ReplicatedResponse{Kind: ReplicatedNotLeader, HasState: true, State: wireState}
		case errors.Is(readErr, raftservice.ErrServingFence):
			return &ReplicatedResponse{Kind: ReplicatedRefusal,
				Refusal: ReplicatedRefusalStaleFence, HasState: true, State: wireState}
		case errors.Is(readErr, raftservice.ErrServingAuthorization):
			return &ReplicatedResponse{Kind: ReplicatedRefusal,
				Refusal: ReplicatedRefusalUnavailable, HasState: true, State: wireState}
		case errors.Is(readErr, replicatedstate.ErrReadBehind):
			return &ReplicatedResponse{Kind: ReplicatedRefusal,
				Refusal: ReplicatedRefusalReadBehind, HasState: true, State: wireState}
		case errors.Is(readErr, replicatedstate.ErrReadBufferBound):
			return &ReplicatedResponse{Kind: ReplicatedRefusal,
				Refusal: ReplicatedRefusalReadBufferBound, HasState: true, State: wireState}
		case errors.Is(readErr, replicatedstate.ErrTransactionIntentActive):
			return replicatedIntentRefusal(readErr, wireState)
		case errors.Is(readErr, raftservice.ErrIngressFull),
			errors.Is(readErr, raftservice.ErrPendingReadsFull):
			return &ReplicatedResponse{Kind: ReplicatedRefusal,
				Refusal: ReplicatedRefusalAdmissionBound, HasState: true, State: wireState}
		default:
			return &ReplicatedResponse{Kind: ReplicatedRefusal,
				Refusal: ReplicatedRefusalUnavailable, HasState: true, State: wireState}
		}
	}
	if request.Operation == ReplicatedReadLeader || request.Operation == ReplicatedReadFollower {
		result, readLease, readErr := server.owner.ReadPoint(ctx, raftservice.PointReadRequest{
			Fence: raftservice.ServingFence{
				Group: request.Fence.Group, AllocationGeneration: request.Fence.AllocationGeneration,
				Command: request.Fence.Command, MemberID: request.Fence.MemberID,
				StoreID: request.Fence.StoreID, NodeIncarnation: request.Fence.NodeIncarnation,
				Term: request.Fence.Term,
			},
			Relation: request.Relation, Key: request.Key,
			MinimumApplied: request.MinimumApplied, MaxValueBytes: int(request.MaxValueBytes),
			Linearizable: request.Operation == ReplicatedReadLeader, Authorize: readAuthorize,
		})
		if readErr != nil && readLease != nil {
			readLease.Release()
			readLease = nil
		}
		if readErr == nil {
			wireState = replicatedWireState(result.State)
			wireState = replicatedReadState(wireState, request.Fence, result.Applied)
			kind := ReplicatedReadMissing
			if result.Found {
				kind = ReplicatedReadFound
			}
			response := ensureReplicatedResponse(dst)
			*response = ReplicatedResponse{Kind: kind, HasState: true, State: wireState,
				ReadApplied: result.Applied, Value: result.Value, readLease: readLease}
			if validReplicatedResponse(response) {
				return response
			}
			if readLease != nil {
				readLease.Release()
			}
			return &ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalUnavailable,
				HasState: true, State: wireState}
		}
		if refreshed, refreshErr := server.owner.Probe(ctx, request.Fence.Group); refreshErr == nil {
			wireState = replicatedWireState(refreshed)
		}
		switch {
		case errors.Is(readErr, raftmodel.ErrNotLeader),
			errors.Is(readErr, raftmodel.ErrReadLeadershipLost):
			return &ReplicatedResponse{Kind: ReplicatedNotLeader, HasState: true, State: wireState}
		case errors.Is(readErr, raftservice.ErrServingFence):
			return &ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalStaleFence,
				HasState: true, State: wireState}
		case errors.Is(readErr, raftservice.ErrServingAuthorization):
			return &ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalUnavailable,
				HasState: true, State: wireState}
		case errors.Is(readErr, replicatedstate.ErrReadBehind):
			return &ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalReadBehind,
				HasState: true, State: wireState}
		case errors.Is(readErr, replicatedstate.ErrReadBufferBound):
			return &ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalReadBufferBound,
				HasState: true, State: wireState}
		case errors.Is(readErr, replicatedstate.ErrTransactionIntentActive):
			return replicatedIntentRefusal(readErr, wireState)
		case errors.Is(readErr, raftservice.ErrIngressFull),
			errors.Is(readErr, raftservice.ErrPendingReadsFull):
			return &ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalAdmissionBound,
				HasState: true, State: wireState}
		default:
			return &ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalUnavailable,
				HasState: true, State: wireState}
		}
	}
	if request.Operation == ReplicatedTransactionRead {
		read, ok := replicatedTransactionRecoveryRead(request.TransactionRead)
		if !ok {
			return &ReplicatedResponse{Kind: ReplicatedRefusal,
				Refusal: ReplicatedRefusalUnavailable, HasState: true, State: wireState}
		}
		result, readLease, readErr := server.owner.ReadTransaction(ctx, raftservice.TransactionReadRequest{
			Fence: raftservice.ServingFence{
				Group: request.Fence.Group, AllocationGeneration: request.Fence.AllocationGeneration,
				Command: request.Fence.Command, MemberID: request.Fence.MemberID,
				StoreID: request.Fence.StoreID, NodeIncarnation: request.Fence.NodeIncarnation,
				Term: request.Fence.Term,
			},
			Capability: request.Capability, Read: read, Authorize: readAuthorize,
		})
		if readErr != nil && readLease != nil {
			readLease.Release()
			readLease = nil
		}
		if readErr == nil {
			wireState = replicatedWireState(result.State)
			wireState = replicatedReadState(wireState, request.Fence, result.Applied)
			value, encodeErr := AppendReplicatedTransactionReadValue(nil,
				ReplicatedTransactionReadValue{
					Kind: request.TransactionRead.Kind, Complete: result.Complete,
					Records: result.Records,
				})
			logicalBytes := len(value) - replicatedTransactionReadValueHeaderBytes
			response := &ReplicatedResponse{
				Kind: ReplicatedTransactionReadResult, HasState: true, State: wireState,
				ReadApplied: result.Applied, Value: value, readLease: readLease,
			}
			if encodeErr == nil && logicalBytes >= 0 &&
				logicalBytes <= int(request.TransactionRead.MaxBytes) &&
				result.Applied >= request.TransactionRead.MinimumApplied &&
				validReplicatedResponse(response) {
				return response
			}
			if readLease != nil {
				readLease.Release()
			}
			return &ReplicatedResponse{Kind: ReplicatedRefusal,
				Refusal: ReplicatedRefusalUnavailable, HasState: true, State: wireState}
		}
		if refreshed, refreshErr := server.owner.Probe(ctx, request.Fence.Group); refreshErr == nil {
			wireState = replicatedWireState(refreshed)
		}
		switch {
		case errors.Is(readErr, raftmodel.ErrNotLeader),
			errors.Is(readErr, raftmodel.ErrReadLeadershipLost):
			return &ReplicatedResponse{Kind: ReplicatedNotLeader, HasState: true, State: wireState}
		case errors.Is(readErr, raftservice.ErrServingFence):
			return &ReplicatedResponse{Kind: ReplicatedRefusal,
				Refusal: ReplicatedRefusalStaleFence, HasState: true, State: wireState}
		case errors.Is(readErr, raftservice.ErrServingAuthorization):
			return &ReplicatedResponse{Kind: ReplicatedRefusal,
				Refusal: ReplicatedRefusalUnavailable, HasState: true, State: wireState}
		case errors.Is(readErr, replicatedstate.ErrReadBehind):
			return &ReplicatedResponse{Kind: ReplicatedRefusal,
				Refusal: ReplicatedRefusalReadBehind, HasState: true, State: wireState}
		case errors.Is(readErr, replicatedstate.ErrReadBufferBound):
			return &ReplicatedResponse{Kind: ReplicatedRefusal,
				Refusal: ReplicatedRefusalReadBufferBound, HasState: true, State: wireState}
		case errors.Is(readErr, replicatedstate.ErrTransactionRecoveryRead):
			return &ReplicatedResponse{Kind: ReplicatedRefusal,
				Refusal: ReplicatedRefusalTransactionReadMalformed, HasState: true, State: wireState}
		case errors.Is(readErr, raftservice.ErrTransactionRecoveryUnauthorized):
			return &ReplicatedResponse{Kind: ReplicatedRefusal,
				Refusal: ReplicatedRefusalUnauthorized, HasState: true, State: wireState}
		case errors.Is(readErr, raftservice.ErrIngressFull),
			errors.Is(readErr, raftservice.ErrPendingReadsFull):
			return &ReplicatedResponse{Kind: ReplicatedRefusal,
				Refusal: ReplicatedRefusalAdmissionBound, HasState: true, State: wireState}
		default:
			return &ReplicatedResponse{Kind: ReplicatedRefusal,
				Refusal: ReplicatedRefusalUnavailable, HasState: true, State: wireState}
		}
	}
	if request.Operation == ReplicatedRequestLedgerRead {
		wireRead := request.RequestLedgerRead
		read := replicatedstate.RequestLedgerReadRequest{
			Key: wireRead.Key, ExpectedRangeIdentity: wireRead.ExpectedRangeIdentity,
			Kind: wireRead.Kind, Ordinal: wireRead.Ordinal, ContentRoot: wireRead.ContentRoot,
			MinimumApplied: wireRead.MinimumApplied, MaxBytes: wireRead.MaxBytes,
		}
		result, readLease, readErr := server.owner.ReadRequestLedger(ctx,
			raftservice.RequestLedgerReadRequest{
				Fence: raftservice.ServingFence{
					Group: request.Fence.Group, AllocationGeneration: request.Fence.AllocationGeneration,
					Command: request.Fence.Command, MemberID: request.Fence.MemberID,
					StoreID: request.Fence.StoreID, NodeIncarnation: request.Fence.NodeIncarnation,
					Term: request.Fence.Term,
				},
				Capability: request.Capability, Read: read, Authorize: readAuthorize,
			})
		if readErr != nil && readLease != nil {
			readLease.Release()
			readLease = nil
		}
		if readErr == nil {
			wireState = replicatedWireState(result.State)
			wireState = replicatedReadState(wireState, request.Fence, result.Applied)
			value, encodeErr := AppendReplicatedRequestLedgerReadValue(nil,
				ReplicatedRequestLedgerReadValue{
					Found: result.Found, AuthoritativeKind: result.AuthoritativeKind,
					Value: result.Value,
				})
			response := &ReplicatedResponse{
				Kind: ReplicatedRequestLedgerReadResult, HasState: true, State: wireState,
				ReadApplied: result.Applied, Value: value, readLease: readLease,
			}
			if encodeErr == nil && len(result.Value) <= int(wireRead.MaxBytes) &&
				result.Applied >= wireRead.MinimumApplied && validReplicatedResponse(response) {
				return response
			}
			if readLease != nil {
				readLease.Release()
			}
			return &ReplicatedResponse{Kind: ReplicatedRefusal,
				Refusal: ReplicatedRefusalUnavailable, HasState: true, State: wireState}
		}
		if refreshed, refreshErr := server.owner.Probe(ctx, request.Fence.Group); refreshErr == nil {
			wireState = replicatedWireState(refreshed)
		}
		switch {
		case errors.Is(readErr, raftmodel.ErrNotLeader),
			errors.Is(readErr, raftmodel.ErrReadLeadershipLost):
			return &ReplicatedResponse{Kind: ReplicatedNotLeader, HasState: true, State: wireState}
		case errors.Is(readErr, raftservice.ErrServingFence):
			return &ReplicatedResponse{Kind: ReplicatedRefusal,
				Refusal: ReplicatedRefusalStaleFence, HasState: true, State: wireState}
		case errors.Is(readErr, raftservice.ErrServingAuthorization):
			return &ReplicatedResponse{Kind: ReplicatedRefusal,
				Refusal: ReplicatedRefusalUnavailable, HasState: true, State: wireState}
		case errors.Is(readErr, replicatedstate.ErrReadBehind):
			return &ReplicatedResponse{Kind: ReplicatedRefusal,
				Refusal: ReplicatedRefusalReadBehind, HasState: true, State: wireState}
		case errors.Is(readErr, replicatedstate.ErrReadBufferBound):
			return &ReplicatedResponse{Kind: ReplicatedRefusal,
				Refusal: ReplicatedRefusalReadBufferBound, HasState: true, State: wireState}
		case errors.Is(readErr, replicatedstate.ErrRequestLedgerRead):
			return &ReplicatedResponse{Kind: ReplicatedRefusal,
				Refusal: ReplicatedRefusalRequestLedgerReadMalformed, HasState: true, State: wireState}
		case errors.Is(readErr, raftservice.ErrRequestLedgerUnauthorized):
			return &ReplicatedResponse{Kind: ReplicatedRefusal,
				Refusal: ReplicatedRefusalUnauthorized, HasState: true, State: wireState}
		case errors.Is(readErr, raftservice.ErrIngressFull),
			errors.Is(readErr, raftservice.ErrPendingReadsFull):
			return &ReplicatedResponse{Kind: ReplicatedRefusal,
				Refusal: ReplicatedRefusalAdmissionBound, HasState: true, State: wireState}
		default:
			return &ReplicatedResponse{Kind: ReplicatedRefusal,
				Refusal: ReplicatedRefusalUnavailable, HasState: true, State: wireState}
		}
	}
	if request.Operation == ReplicatedRouteGateRead {
		return server.readRouteGate(ctx, request, wireState, readAuthorize, dst)
	}
	if request.Operation == ReplicatedExecutionPinScan {
		return server.scanExecutionPins(ctx, request, wireState, readAuthorize)
	}
	if request.Operation == ReplicatedOpenRequestScan {
		return server.scanOpenRequests(ctx, request, wireState, readAuthorize)
	}
	if request.Operation == ReplicatedExecutionPinRead {
		wireRead := request.ExecutionPinRead
		result, readLease, readErr := server.owner.ReadExecutionPin(ctx,
			raftservice.ExecutionPinReadRequest{
				Fence: raftservice.ServingFence{
					Group: request.Fence.Group, AllocationGeneration: request.Fence.AllocationGeneration,
					Command: request.Fence.Command, MemberID: request.Fence.MemberID,
					StoreID: request.Fence.StoreID, NodeIncarnation: request.Fence.NodeIncarnation,
					Term: request.Fence.Term,
				},
				Capability: request.Capability, Pin: wireRead.Pin,
				MinimumApplied: wireRead.MinimumApplied, Authorize: readAuthorize,
			})
		if readErr != nil && readLease != nil {
			readLease.Release()
			readLease = nil
		}
		if readErr == nil {
			wireState = replicatedWireState(result.State)
			wireState = replicatedReadState(wireState, request.Fence, result.Applied)
			value, encodeErr := AppendReplicatedExecutionPinReadValue(nil,
				ReplicatedExecutionPinReadValue{
					Found: result.Found, Record: result.Record, CommitClock: result.CommitClock,
				})
			response := &ReplicatedResponse{
				Kind: ReplicatedExecutionPinReadResult, HasState: true, State: wireState,
				ReadApplied: result.Applied, Value: value, readLease: readLease,
			}
			if encodeErr == nil && result.Applied >= wireRead.MinimumApplied &&
				validReplicatedResponse(response) {
				return response
			}
			if readLease != nil {
				readLease.Release()
			}
			return &ReplicatedResponse{Kind: ReplicatedRefusal,
				Refusal: ReplicatedRefusalUnavailable, HasState: true, State: wireState}
		}
		if refreshed, refreshErr := server.owner.Probe(ctx, request.Fence.Group); refreshErr == nil {
			wireState = replicatedWireState(refreshed)
		}
		switch {
		case errors.Is(readErr, raftmodel.ErrNotLeader),
			errors.Is(readErr, raftmodel.ErrReadLeadershipLost):
			return &ReplicatedResponse{Kind: ReplicatedNotLeader, HasState: true, State: wireState}
		case errors.Is(readErr, raftservice.ErrServingFence):
			return &ReplicatedResponse{Kind: ReplicatedRefusal,
				Refusal: ReplicatedRefusalStaleFence, HasState: true, State: wireState}
		case errors.Is(readErr, raftservice.ErrServingAuthorization):
			return &ReplicatedResponse{Kind: ReplicatedRefusal,
				Refusal: ReplicatedRefusalUnavailable, HasState: true, State: wireState}
		case errors.Is(readErr, replicatedstate.ErrReadBehind):
			return &ReplicatedResponse{Kind: ReplicatedRefusal,
				Refusal: ReplicatedRefusalReadBehind, HasState: true, State: wireState}
		case errors.Is(readErr, replicatedstate.ErrExecutionPinStateCorrupt):
			return &ReplicatedResponse{Kind: ReplicatedRefusal,
				Refusal: ReplicatedRefusalExecutionPinReadMalformed, HasState: true, State: wireState}
		case errors.Is(readErr, raftservice.ErrExecutionPinUnauthorized):
			return &ReplicatedResponse{Kind: ReplicatedRefusal,
				Refusal: ReplicatedRefusalUnauthorized, HasState: true, State: wireState}
		case errors.Is(readErr, raftservice.ErrIngressFull),
			errors.Is(readErr, raftservice.ErrPendingReadsFull):
			return &ReplicatedResponse{Kind: ReplicatedRefusal,
				Refusal: ReplicatedRefusalAdmissionBound, HasState: true, State: wireState}
		default:
			return &ReplicatedResponse{Kind: ReplicatedRefusal,
				Refusal: ReplicatedRefusalUnavailable, HasState: true, State: wireState}
		}
	}

	proposalState := wireState
	// SubmitOwned revalidates this complete fence immediately before registry
	// admission. A settled result therefore authenticates the request fence
	// even if an unrelated owner-lane transition followed the initial probe.
	proposalState.Fence = request.Fence
	servingFence := raftservice.ServingFence{
		Group:                request.Fence.Group,
		AllocationGeneration: request.Fence.AllocationGeneration,
		Command:              request.Fence.Command,
		MemberID:             request.Fence.MemberID, StoreID: request.Fence.StoreID,
		NodeIncarnation: request.Fence.NodeIncarnation, Term: request.Fence.Term,
	}
	var (
		postApplyReleaseGroup raftmember.GroupKey
		postApplyReleaseTerm  uint64
		postApplyReleaseOwner RowLockOwnerID
	)
	// Fast zero-alloc check: skips OpenCommand entirely when no row locks are active.
	if server.rowLocks != nil && server.rowLocks.ActiveCount() > 0 {
		if cmdView, cmdErr := replication.OpenCommand(request.Command); cmdErr == nil {
			var (
				gateNeeded bool
				ownerID    RowLockOwnerID
			)
			switch cmdView.Kind() {
			case replication.CommandMutationBatch:
				gateNeeded = cmdView.RelationCount() > 0
			case replication.CommandTransaction:
				ownerID = RowLockOwnerID(cmdView.ClientID)
				gateNeeded = cmdView.RelationCount() > 0
				if _, txOp, ok := cmdView.TransactionIdentity(); ok {
					if txOp == distributedtxn.ReplicatedApplySingleTarget ||
						txOp == distributedtxn.ReplicatedApplyReleaseTarget ||
						txOp == distributedtxn.ReplicatedAbortReleaseTarget {
						postApplyReleaseGroup = request.Fence.Group
						postApplyReleaseTerm = request.Fence.Term
						postApplyReleaseOwner = ownerID
					}
				}
			}
			if gateNeeded {
				if gateErr := server.rowLocks.GateWrite(
					ctx, request.Fence.Group, request.Fence.Term, ownerID, cmdView, server.requestTimeout,
				); gateErr != nil {
					probeCtx, cancelProbe := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
					if refreshed, refreshErr := server.owner.Probe(probeCtx, request.Fence.Group); refreshErr == nil {
						wireState = replicatedWireState(refreshed)
					} else if validReplicatedMemberState(proposalState) {
						wireState = proposalState
					}
					cancelProbe()
					hasState := validReplicatedMemberState(wireState)
					switch {
					case errors.Is(gateErr, ErrRowLockDeadlock):
						return &ReplicatedResponse{
							Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalDeadlock,
							HasState: hasState, State: wireState,
						}
					case errors.Is(gateErr, ErrRowLocked), errors.Is(gateErr, context.DeadlineExceeded):
						return &ReplicatedResponse{
							Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalRowLocked,
							HasState: hasState, State: wireState,
						}
					case errors.Is(gateErr, ErrRowLockStaleTerm):
						return &ReplicatedResponse{
							Kind:     ReplicatedNotLeader,
							HasState: hasState, State: wireState,
						}
					default:
						return &ReplicatedResponse{
							Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalUnavailable,
							HasState: hasState, State: wireState,
						}
					}
				}
			}
		}
	}
	var result raftservice.Result
	var err error
	if fusedProposal {
		var proposalAuthorize raftservice.ProposalAuthorization
		if authenticated && server.transition != nil {
			proposalAuthorize = func(candidate raftservice.ServingState) bool {
				return server.serving == nil || server.serving(candidate) ||
					server.transition(candidate, request)
			}
		} else if server.serving != nil {
			proposalAuthorize = server.serving
		} else {
			proposalAuthorize = allowAllServingState
		}
		result, err = authorizedOwner.SubmitOwnedAuthorized(
			ctx, servingFence, request.Command, proposalAuthorize,
		)
		proposalState = replicatedWireState(result.State)
		proposalState.Fence = request.Fence
	} else {
		result, err = server.owner.SubmitOwned(ctx, servingFence, request.Command)
	}
	if err == nil {
		if postApplyReleaseOwner != (RowLockOwnerID{}) && server.rowLocks != nil {
			server.rowLocks.ReleaseAll(postApplyReleaseGroup, postApplyReleaseTerm, postApplyReleaseOwner)
		}
		// Settlement is a stronger witness than a second status probe: the
		// exact command has already been observed in a published applied batch.
		// Preserve the fence that SubmitOwned accepted and advance only its
		// monotonic Raft watermarks. Besides avoiding a serialized lane RTT,
		// this cannot accidentally pair the completion with a later fence.
		wireState = replicatedStateAtApplied(proposalState, result.Outcome.AppliedIndex)
		response := ensureReplicatedResponse(dst)
		*response = ReplicatedResponse{
			Kind: ReplicatedCompletion, HasState: true, State: wireState,
			Outcome: result.Outcome, RequestDigest: replicatedRequestDigest(request.Command),
			Completion: result.Completion,
		}
		if validReplicatedResponse(response) {
			return response
		}
		server.proposalInvalidCompletion.Add(1)
		server.proposalInvalidCompletionReasons.Or(
			uint64(replicatedCompletionInvalidReasons(response)))
		return &ReplicatedResponse{Kind: ReplicatedOutcomeUnknown, HasState: true, State: wireState}
	}
	// Refresh the leader hint after a definite owner-lane refusal. The refresh
	// cannot turn an admitted unknown result into a definite claim.
	if refreshed, refreshErr := server.owner.Probe(ctx, request.Fence.Group); refreshErr == nil {
		wireState = replicatedWireState(refreshed)
	}
	switch {
	case result.Outcome.Code == raftserve.OutcomeProposalAbandoned ||
		errors.Is(err, raftserve.ErrProposalAbandoned):
		server.proposalUnknownAbandoned.Add(1)
		return &ReplicatedResponse{Kind: ReplicatedOutcomeUnknown, HasState: true, State: wireState}
	case result.Outcome.Code == raftserve.OutcomeNotLeader:
		server.proposalUnknownSubmit.Add(1)
		return &ReplicatedResponse{Kind: ReplicatedOutcomeUnknown, HasState: true, State: wireState}
	case errors.Is(err, raftservice.ErrOutcomeUnknown),
		errors.Is(err, context.Canceled),
		errors.Is(err, context.DeadlineExceeded):
		// SubmitOwned was entered with a complete canonical proposal. A local
		// deadline cannot prove whether admission won the cancellation race.
		server.proposalUnknownSubmit.Add(1)
		return &ReplicatedResponse{Kind: ReplicatedOutcomeUnknown, HasState: true, State: wireState}
	case isTypedPreAdmissionNotLeader(err):
		return &ReplicatedResponse{Kind: ReplicatedNotLeader, HasState: true, State: wireState}
	case errors.Is(err, raftmodel.ErrNotLeader):
		// A bare sentinel does not distinguish a refusal before registry
		// admission from a settled or otherwise uncertain admitted result.
		server.proposalUnknownSubmit.Add(1)
		return &ReplicatedResponse{Kind: ReplicatedOutcomeUnknown, HasState: true, State: wireState}
	case errors.Is(err, raftservice.ErrServingFence):
		return &ReplicatedResponse{
			Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalStaleFence,
			HasState: true, State: wireState,
		}
	case errors.Is(err, raftservice.ErrServingAuthorization):
		return &ReplicatedResponse{
			Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalUnavailable,
			HasState: true, State: wireState,
		}
	case result.Outcome.Code == raftserve.OutcomeMemoryPressure ||
		errors.Is(err, nodemem.ErrRaftMemory):
		server.resourceRejected.Add(1)
		return &ReplicatedResponse{
			Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalMemoryPressure,
		}
	case result.Outcome.Code == raftserve.OutcomeRouteGateDraining ||
		errors.Is(err, replicatedstate.ErrRouteGateDraining):
		// The leader refused the direct apply at admission because its route
		// gate is draining: nothing entered Raft. Naming it apart from a
		// generic proposal refusal keeps the proposer's leader hint and tells
		// it to wait for the drain rather than for a catalog publication.
		return &ReplicatedResponse{
			Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalRouteGateDraining,
			HasState: true, State: wireState,
		}
	case result.Outcome.Code == raftserve.OutcomeTransactionLive ||
		errors.Is(err, replicatedstate.ErrTransactionLive):
		// The push-abort met a live interactive coordinator lease at
		// admission: nothing entered Raft and the leader still leads.
		return &ReplicatedResponse{
			Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalTransactionLive,
			HasState: true, State: wireState,
		}
	case result.Outcome.Code == raftserve.OutcomeProposalRefused ||
		errors.Is(err, raftserve.ErrProposalRefused):
		return &ReplicatedResponse{
			Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalProposalRefused,
			HasState: true, State: wireState,
		}
	case result.Outcome == (raftserve.Outcome{Code: raftserve.OutcomeAdmissionBound}) &&
		len(result.Completion) == 0 && errors.Is(err, replicatedstate.ErrAdmissionBound):
		// The registry can observe a bounded local-core refusal through its
		// proposal-admission callback. AppliedIndex==0 is the proof that this
		// exact command never entered Raft, so expose a definite pre-admission
		// refusal instead of misclassifying it as an invalid applied result. The
		// caller decides whether its cause is transient; malformed or oversized
		// commands can reach the same bounded refusal and must not be spun on.
		return &ReplicatedResponse{
			Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalAdmissionBound,
			HasState: true, State: wireState,
		}
	case result.Outcome == (raftserve.Outcome{Code: raftserve.OutcomeExecutionPinRefused}) &&
		len(result.Completion) == 0 && errors.Is(err, replicatedstate.ErrExecutionPinRefused):
		// The pin's replicated state refused the transition at admission:
		// nothing entered Raft. It is named apart from an admission bound so
		// the proposer re-reads the pin instead of treating it as overload.
		return &ReplicatedResponse{
			Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalExecutionPinRefused,
			HasState: true, State: wireState,
		}
	case result.Outcome == (raftserve.Outcome{Code: raftserve.OutcomeRetryRetired}) &&
		len(result.Completion) == 0 && errors.Is(err, replicatedstate.ErrRetryRetired):
		// Admission observed the durable session retirement floor, so this
		// exact request cannot execute again. No new Raft entry was applied:
		// preserve that distinction instead of manufacturing an apply witness.
		return &ReplicatedResponse{
			Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalRetryRetired,
			HasState: true, State: proposalState, Outcome: result.Outcome,
			RequestDigest: replicatedRequestDigest(request.Command),
		}
	case result.Outcome.Code > raftserve.OutcomeCompletion &&
		result.Outcome.Code < raftserve.OutcomeProposalRefused:
		wireState = replicatedStateAtApplied(proposalState, result.Outcome.AppliedIndex)
		response := &ReplicatedResponse{
			Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalDeterministic,
			HasState: true, State: wireState, Outcome: result.Outcome,
			RequestDigest: replicatedRequestDigest(request.Command),
		}
		if validReplicatedResponse(response) {
			return response
		}
		server.proposalInvalidDeterministic.Add(1)
		server.proposalInvalidDeterministicReasons.Or(
			uint64(replicatedDeterministicInvalidReasons(response)))
		server.proposalInvalidDeterministicCode.Store(uint32(response.Outcome.Code))
		server.proposalInvalidDeterministicApplied.Store(response.Outcome.AppliedIndex)
		server.proposalInvalidDeterministicState.Store(response.State.Applied)
		return &ReplicatedResponse{Kind: ReplicatedOutcomeUnknown, HasState: true, State: wireState}
	case errors.Is(err, raftservice.ErrIngressFull),
		errors.Is(err, raftservice.ErrPendingProposalsFull):
		return &ReplicatedResponse{
			Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalAdmissionBound,
			HasState: true, State: wireState,
		}
	default:
		return &ReplicatedResponse{
			Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalUnavailable,
			HasState: true, State: wireState,
		}
	}
}

func replicatedReadOperation(operation ReplicatedOperation) bool {
	switch operation {
	case ReplicatedReadLeader, ReplicatedReadFollower, ReplicatedReadBatchLeader,
		ReplicatedTransactionRead, ReplicatedRequestLedgerRead,
		ReplicatedExecutionPinRead, ReplicatedRouteGateRead,
		ReplicatedReadBarrier, ReplicatedReadBarrierStaleDemand, ReplicatedExecutionPinScan,
		ReplicatedOpenRequestScan, ReplicatedRowLock:
		return true
	default:
		return false
	}
}

func replicatedStateAtApplied(
	state ReplicatedMemberState,
	applied uint64,
) ReplicatedMemberState {
	if state.Applied < applied {
		state.Applied = applied
	}
	if state.Commit < applied {
		state.Commit = applied
	}
	return state
}

func replicatedReadState(
	state ReplicatedMemberState,
	fence ReplicatedFence,
	applied uint64,
) ReplicatedMemberState {
	// Every successful read path revalidates this complete fence at the exact
	// data cut it returns. Preserve that evidence and advance only monotonic
	// Raft watermarks, rather than pairing the read with a later status probe.
	state.Fence = fence
	return replicatedStateAtApplied(state, applied)
}

func replicatedDeterministicInvalidReasons(
	response *ReplicatedResponse,
) ReplicatedDeterministicInvalidReason {
	if response == nil {
		return ReplicatedDeterministicInvalidState | ReplicatedDeterministicInvalidCode |
			ReplicatedDeterministicInvalidAppliedIndex
	}
	reasons := ReplicatedDeterministicInvalidReason(0)
	if !response.HasState || !validReplicatedMemberState(response.State) {
		reasons |= ReplicatedDeterministicInvalidState
	}
	if response.Outcome.Code <= raftserve.OutcomeCompletion ||
		response.Outcome.Code >= raftserve.OutcomeProposalRefused {
		reasons |= ReplicatedDeterministicInvalidCode
	}
	if response.Outcome.AppliedIndex == 0 {
		reasons |= ReplicatedDeterministicInvalidAppliedIndex
	}
	if response.HasState && response.Outcome.AppliedIndex != 0 &&
		response.State.Applied < response.Outcome.AppliedIndex {
		reasons |= ReplicatedDeterministicInvalidStateBehind
	}
	if response.Outcome.CompletionAppliedSequence != 0 {
		reasons |= ReplicatedDeterministicInvalidCompletionSequence
	}
	if response.Outcome.CompletionBytes != 0 {
		reasons |= ReplicatedDeterministicInvalidCompletionBytes
	}
	return reasons
}

func replicatedCompletionInvalidReasons(
	response *ReplicatedResponse,
) ReplicatedCompletionInvalidReason {
	if response == nil {
		return ReplicatedCompletionInvalidNil
	}
	reasons := ReplicatedCompletionInvalidReason(0)
	if !response.HasState || !validReplicatedMemberState(response.State) {
		reasons |= ReplicatedCompletionInvalidState
	}
	if len(response.Completion) > replicatedstate.MaxCompletionEnvelopeBytes {
		reasons |= ReplicatedCompletionInvalidCompletionBound
	}
	if response.Outcome.CompletionBytes != len(response.Completion) {
		reasons |= ReplicatedCompletionInvalidCompletionBytes
	}
	if len(response.Value) > replication.MaxMutationValueBytes {
		reasons |= ReplicatedCompletionInvalidValueBound
	}
	completion, err := replication.OpenCompletion(response.Completion)
	if err != nil {
		reasons |= ReplicatedCompletionInvalidEnvelope
	} else {
		if !validReplicatedCompletionResult(completion) {
			reasons |= ReplicatedCompletionInvalidResult
		}
		if completion.AppliedSequence != response.Outcome.CompletionAppliedSequence {
			reasons |= ReplicatedCompletionInvalidSequence
		}
		if completion.ClusterID != response.State.Fence.Group.ClusterID {
			reasons |= ReplicatedCompletionInvalidClusterID
		}
		if completion.ClusterIncarnation != response.State.Fence.Group.ClusterIncarnation {
			reasons |= ReplicatedCompletionInvalidClusterIncarnation
		}
		if completion.TopologyRecoveryEpoch != response.State.Fence.Group.TopologyRecoveryEpoch {
			reasons |= ReplicatedCompletionInvalidTopologyRecoveryEpoch
		}
		if completion.ShardIncarnation != response.State.Fence.Group.ShardIncarnation {
			reasons |= ReplicatedCompletionInvalidShardIncarnation
		}
		if completion.GroupID != response.State.Fence.Group.GroupID {
			reasons |= ReplicatedCompletionInvalidGroupID
		}
		if completion.AllocationGeneration != response.State.Fence.AllocationGeneration {
			reasons |= ReplicatedCompletionInvalidAllocationGeneration
		}
		if completion.ReplicaSetVersion > response.State.Fence.Command.ReplicaSetVersion {
			reasons |= ReplicatedCompletionInvalidReplicaSetVersion
		}
		if completion.ActivePolicyGeneration != response.State.Fence.Command.ActivePolicyGeneration {
			reasons |= ReplicatedCompletionInvalidActivePolicyGeneration
		}
		if completion.ProtectionEpoch != response.State.Fence.Command.ProtectionEpoch {
			reasons |= ReplicatedCompletionInvalidProtectionEpoch
		}
		if !replicatedCompletionRoutingMatches(completion, response.State.Fence.Command) {
			if completion.RoutingVersion != response.State.Fence.Command.RoutingVersion {
				reasons |= ReplicatedCompletionInvalidRoutingVersion
			}
			if completion.RouteGeneration != response.State.Fence.Command.RouteGeneration {
				reasons |= ReplicatedCompletionInvalidRouteGeneration
			}
		}
	}
	if response.Kind != ReplicatedCompletion {
		reasons |= ReplicatedCompletionInvalidKind
	}
	if response.Refusal != ReplicatedRefusalNone {
		reasons |= ReplicatedCompletionInvalidRefusal
	}
	if response.RequestDigest == ([sha256.Size]byte{}) {
		reasons |= ReplicatedCompletionInvalidRequestDigest
	}
	if response.Outcome.Code != raftserve.OutcomeCompletion {
		reasons |= ReplicatedCompletionInvalidOutcomeCode
	}
	if response.Outcome.AppliedIndex == 0 {
		reasons |= ReplicatedCompletionInvalidAppliedIndex
	}
	if len(response.Completion) == 0 {
		reasons |= ReplicatedCompletionInvalidEmptyCompletion
	}
	if response.ReadApplied != 0 {
		reasons |= ReplicatedCompletionInvalidReadApplied
	}
	if len(response.Value) != 0 {
		reasons |= ReplicatedCompletionInvalidValue
	}
	if response.HasState && response.Outcome.AppliedIndex != 0 &&
		response.State.Applied < response.Outcome.AppliedIndex {
		reasons |= ReplicatedCompletionInvalidStateBehind
	}
	return reasons
}

func membershipRefusal(state ReplicatedMemberState, code ReplicatedRefusalCode) *ReplicatedResponse {
	return &ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: code, HasState: true, State: state}
}

func isTypedPreAdmissionNotLeader(err error) bool {
	var notLeader *raftservice.NotLeaderError
	return errors.As(err, &notLeader)
}

func replicatedServingFence(fence ReplicatedFence) raftservice.ServingFence {
	return raftservice.ServingFence{
		Group:                fence.Group,
		AllocationGeneration: fence.AllocationGeneration,
		Command:              fence.Command,
		MemberID:             fence.MemberID,
		StoreID:              fence.StoreID,
		NodeIncarnation:      fence.NodeIncarnation,
		Term:                 fence.Term,
	}
}

func replicatedWireState(state raftservice.ServingState) ReplicatedMemberState {
	return ReplicatedMemberState{
		Fence: ReplicatedFence{
			Group:                state.Identity.Group,
			AllocationGeneration: state.Identity.AllocationGeneration,
			Command:              state.Command,
			MemberID:             state.Identity.MemberID, StoreID: state.Identity.StoreID,
			NodeIncarnation: state.Identity.NodeIncarnation, Term: state.Status.Term,
		},
		LeaderID: state.Status.LeaderID, Commit: state.Status.Commit,
		Applied: state.Status.Applied, CheckpointApplied: state.Status.CheckpointApplied,
	}
}

// RoundTripReplicated performs one exact request/response exchange. Any
// Propose transport error is outcome-unknown because the peer may have admitted
// the complete frame before the connection failed. The request prefix encodes
// with a fresh arena; holders of a persistent native stream should use the
// same exchange with the stream's owned encoder instead.
func RoundTripReplicated(
	ctx context.Context,
	conn net.Conn,
	request *ReplicatedRequest,
) (*ReplicatedResponse, error) {
	var enc FrameEncoder
	return roundTripReplicated(ctx, conn, conn, request, &enc, nil)
}

// RoundTripReplicated performs one exact request/response exchange using this
// encoder's owned request arena. The encoder must be exclusively held for the
// call; persistent authenticated streams keep one alongside their connection.
func (f *FrameEncoder) RoundTripReplicated(
	ctx context.Context,
	conn net.Conn,
	request *ReplicatedRequest,
) (*ReplicatedResponse, error) {
	if f == nil {
		return nil, ErrReplicatedWire
	}
	return roundTripReplicated(ctx, conn, conn, request, f, nil)
}

// RoundTripReplicatedReader is RoundTripReplicated reading responses from r
// (typically a per-connection bufio.Reader wrapping conn so header and body
// coalesce into one TLS read). The caller exclusively holds conn, r, and f.
func (f *FrameEncoder) RoundTripReplicatedReader(
	ctx context.Context,
	conn net.Conn,
	r io.Reader,
	request *ReplicatedRequest,
) (*ReplicatedResponse, error) {
	if f == nil || r == nil {
		return nil, ErrReplicatedWire
	}
	return roundTripReplicated(ctx, conn, r, request, f, nil)
}

// RoundTripReplicatedReaderCachedDeadline is RoundTripReplicatedReader that
// tracks the deadline currently installed on conn in *installedDeadline so
// consecutive round trips sharing the same deadline (or no deadline) avoid
// redundant SetDeadline calls. The caller exclusively holds conn, r, f, and
// installedDeadline.
func (f *FrameEncoder) RoundTripReplicatedReaderCachedDeadline(
	ctx context.Context,
	conn net.Conn,
	r io.Reader,
	request *ReplicatedRequest,
	installedDeadline *time.Time,
) (*ReplicatedResponse, error) {
	if f == nil || r == nil {
		return nil, ErrReplicatedWire
	}
	return roundTripReplicated(ctx, conn, r, request, f, installedDeadline)
}

// roundTripReplicated is RoundTripReplicated with an explicit encoder for the
// request prefix and response reader. enc and r must be exclusively held.
func roundTripReplicated(
	ctx context.Context,
	conn net.Conn,
	r io.Reader,
	request *ReplicatedRequest,
	enc *FrameEncoder,
	installedDeadline *time.Time,
) (*ReplicatedResponse, error) {
	if ctx == nil || conn == nil || r == nil || request == nil {
		return nil, ErrReplicatedWire
	}
	if deadline, ok := ctx.Deadline(); ok {
		if installedDeadline == nil || !installedDeadline.Equal(deadline) {
			if err := conn.SetDeadline(deadline); err != nil {
				return nil, err
			}
			if installedDeadline != nil {
				*installedDeadline = deadline
			}
		}
	} else if installedDeadline != nil && !installedDeadline.IsZero() {
		if err := conn.SetDeadline(time.Time{}); err != nil {
			return nil, err
		}
		*installedDeadline = time.Time{}
	}
	// Uncancellable contexts need no trip arm: the callback could never fire.
	if ctx.Done() != nil {
		cancelDone := make(chan struct{})
		stop := context.AfterFunc(ctx, func() {
			_ = conn.SetDeadline(time.Now())
			close(cancelDone)
		})
		defer func() {
			if !stop() {
				<-cancelDone
				if installedDeadline != nil {
					*installedDeadline = time.Unix(0, 1)
				}
			}
		}()
	}
	if err := enc.EncodeReplicatedRequestBorrowed(conn, request); err != nil {
		if request.Operation == ReplicatedPropose {
			return nil, &raftservice.UnknownOutcomeError{
				Command: append([]byte(nil), request.Command...), Cause: err,
			}
		}
		if request.Operation == ReplicatedMembership {
			return nil, errors.Join(raftservice.ErrOutcomeUnknown, err)
		}
		return nil, err
	}
	maximumResponse, boundErr := maximumReplicatedResponseBodyValidated(request)
	if boundErr != nil {
		return nil, boundErr
	}
	response, err := decodeReplicatedResponseLimit(r, maximumResponse)
	if err != nil && request.Operation == ReplicatedPropose {
		return nil, &raftservice.UnknownOutcomeError{
			Command: append([]byte(nil), request.Command...), Cause: err,
		}
	}
	if err != nil && request.Operation == ReplicatedMembership {
		return nil, errors.Join(raftservice.ErrOutcomeUnknown, err)
	}
	return response, err
}

// replicatedIntentRefusal refuses a read that met an active intent, naming
// the intent's owner when the read knows it.
func replicatedIntentRefusal(err error, state ReplicatedMemberState) *ReplicatedResponse {
	response := &ReplicatedResponse{Kind: ReplicatedRefusal,
		Refusal: ReplicatedRefusalReadIntentActive, HasState: true, State: state}
	if owner, ok := replicatedstate.TransactionIntentOwner(err); ok {
		response.IntentOwner = owner
	}
	return response
}
