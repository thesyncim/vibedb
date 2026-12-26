package shardservice

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"sync"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

const (
	replicatedWireVersion          = 1
	tagReplicatedRequest           = 'P'
	tagReplicatedMembershipRequest = 'M'
	tagReplicatedTransactionRead   = 'T'
	tagReplicatedRequestLedgerRead = 'L'
	tagReplicatedExecutionPinRead  = 'E'
	tagReplicatedRouteGateRead     = 'G'
	tagReplicatedExecutionPinScan  = 'N'
	tagReplicatedOpenRequestScan   = 'O'
	tagReplicatedResponse          = 'A'
	// A response with state has a 297-byte body before a completion. The fixed
	// request digest is zero for nonterminal responses and binds terminal
	// proposal outcomes to the exact canonical command. Read
	// responses add an applied index and value length. These exact ceilings let
	// the client reject a hostile frame header before allocating its body.
	replicatedResponseFixedBodyBytes     = 297
	replicatedReadResponseFixedBodyBytes = replicatedResponseFixedBodyBytes + 12
	// replicatedIntentOwnerBytes trail an intent-active refusal: the owner's
	// 16-byte transaction ID.
	replicatedIntentOwnerBytes = 16
	// replicatedIntentRefusalBodyBytes is the body of an intent-active
	// refusal, which every read-shaped response bound admits.
	replicatedIntentRefusalBodyBytes = replicatedResponseFixedBodyBytes + replicatedIntentOwnerBytes
	// Small native requests are common on persistent authenticated streams.
	// Coalesce only complete frames up to this bound; larger borrowed payloads
	// retain the zero-copy scatter path.
	replicatedBorrowedCoalesceBytes = 16 << 10
)

// Membership is fixed-width: the original 279-byte control body plus the
// forwarded 16-byte node identity, 8-byte authorization generation, and the
// 8-byte exact requested capability.
const replicatedMembershipRequestBodyBytes = 303

// Transaction recovery reads are fixed-width: the common 242-byte native
// prefix followed by a one-byte closed read kind, one exact transaction ID,
// an applied floor, a manifest-page ordinal, a scan item limit, and a response
// byte ceiling. For a scan ID is the exclusive after-ID cursor. The dedicated
// tag lets the decoder reject a hostile frame length before allocating its body.
const replicatedTransactionReadRequestBodyBytes = 277

// Request-ledger recovery reads carry the common 242-byte authenticated RF3
// prefix plus one complete fixed-width RequestKey and exact hidden-row
// selector. Digest-only lookups are deliberately not representable.
const replicatedRequestLedgerReadRequestBodyBytes = 416
const replicatedExecutionPinReadRequestBodyBytes = 282
const replicatedRouteGateReadRequestBodyBytes = 250

const (
	MaxReplicatedTransactionReadBytes = replicatedstate.MaxTransactionRecoveryReadBytes
	MaxReplicatedTransactionScanItems = replicatedstate.MaxTransactionRecoveryScanRows
	MaxReplicatedTransactionScanBytes = replicatedstate.MaxTransactionRecoveryScanBytes
)

var ErrReplicatedWire = errors.New("shardservice: invalid replicated native frame")

type replicatedBorrowedScratch struct {
	bytes [replicatedBorrowedCoalesceBytes]byte
}

var replicatedBorrowedScratchPool = sync.Pool{
	New: func() any { return new(replicatedBorrowedScratch) },
}

func releaseReplicatedBorrowedScratch(scratch *replicatedBorrowedScratch, used int) {
	releaseReplicatedBorrowedScratchTo(scratch, used, &replicatedBorrowedScratchPool)
}

func releaseReplicatedBorrowedScratchTo(scratch *replicatedBorrowedScratch, used int, pool *sync.Pool) {
	if scratch == nil {
		return
	}
	clear(scratch.bytes[:min(max(used, 0), len(scratch.bytes))])
	pool.Put(scratch)
}

// DecodeReplicatedSQLRequest validates the complete nested frame length against
// its admitted outer payload before the general SQL decoder allocates a body.
func DecodeReplicatedSQLRequest(frame []byte) (*ShardRequest, error) {
	if !validReplicatedSQLFrame(frame, tagRequest, MaxReplicatedSQLRequestBytes) {
		return nil, ErrReplicatedWire
	}
	req := &ShardRequest{}
	if err := decodeRequestBody(frame[5:], req); err != nil {
		return nil, err
	}
	return req, nil
}

func decodeReplicatedSQLRequestInto(frame []byte, req *ShardRequest) error {
	if !validReplicatedSQLFrame(frame, tagRequest, MaxReplicatedSQLRequestBytes) {
		return ErrReplicatedWire
	}
	return decodeRequestBody(frame[5:], req)
}

// DecodeReplicatedSQLResponse bounds nested SQL result allocation by the exact
// authenticated native payload, rather than trusting a second length prefix.
func DecodeReplicatedSQLResponse(frame []byte) (*ShardResponse, error) {
	return DecodeReplicatedSQLResponseInto(frame, nil)
}

// DecodeReplicatedSQLResponseInto decodes a nested SQL response frame into ws
// when non-nil, reusing ws's backing slices to avoid per-call allocations.
func DecodeReplicatedSQLResponseInto(frame []byte, ws *ResponseDecodeWorkspace) (*ShardResponse, error) {
	return DecodeReplicatedSQLResponseUpTo(frame, 0, ws)
}

// DecodeReplicatedSQLResponseUpTo is DecodeReplicatedSQLResponseInto for a
// request that asked for at most maxRows rows, any number when zero.
func DecodeReplicatedSQLResponseUpTo(frame []byte, maxRows uint64, ws *ResponseDecodeWorkspace) (*ShardResponse, error) {
	if !validReplicatedSQLFrame(frame, tagResponse, MaxReplicatedSQLResultBytes) {
		return nil, ErrReplicatedWire
	}
	return decodeResponseBodyInto(frame[5:], ws, replyLimits(maxRows, resultWindowFactor*MaxReplicatedSQLResultBytes))
}

func validReplicatedSQLFrame(frame []byte, tag byte, limit int) bool {
	return len(frame) >= 5 && len(frame) <= limit && frame[0] == tag &&
		binary.BigEndian.Uint32(frame[1:5]) == uint32(len(frame)-1)
}

// ReplicatedOperation is the closed byte-native serving operation set. Writes
// remain canonical commands; SQL queries execute only on quorum-fenced cuts.
type ReplicatedOperation uint8

const (
	ReplicatedProbe ReplicatedOperation = iota + 1
	ReplicatedPropose
	ReplicatedMembership
	ReplicatedReadLeader
	ReplicatedReadFollower
	ReplicatedTransactionRead
	ReplicatedReadBatchLeader
	_ // wire operation 8 is reserved; never reuse a published operation byte.
	ReplicatedRequestLedgerRead
	ReplicatedExecutionPinRead
	ReplicatedRouteGateRead
	ReplicatedQueryLeader
	_ // wire operation 13 is reserved; never reuse a published operation byte.
	// ReplicatedReadBarrier runs the leader's linearizable read admission and
	// returns only its applied floor (ReadApplied), never data. The body is
	// the bare authenticated prefix with an exact serving fence.
	ReplicatedReadBarrier
	// ReplicatedReadBarrierStaleDemand is ReplicatedReadBarrier issued for a
	// ReadStale read whose cut the group's closed timestamp had not reached.
	// It returns the same floor and additionally has the leader append one
	// clock tick, so an idle group appends nothing until a stale read
	// actually needs it. The body is the same bare prefix.
	ReplicatedReadBarrierStaleDemand
	// ReplicatedExecutionPinScan pages the active execution-pin index of the
	// serving ledger-home group after a leader ReadIndex barrier. It is a
	// transaction-recovery read under CapabilityTransactionRecovery.
	ReplicatedExecutionPinScan
	// ReplicatedOpenRequestScan pages the open-request index of the serving
	// ledger group after a leader ReadIndex barrier. It is a
	// transaction-recovery read under CapabilityTransactionRecovery.
	ReplicatedOpenRequestScan
	// ReplicatedRowLock acquires, releases, renews, or verifies shard-leader
	// pessimistic row locks (SELECT ... FOR UPDATE/SHARE) under a leader
	// linearizability fence.
	ReplicatedRowLock
)

// ReplicatedTransactionReadKind is the complete RF3 recovery-read surface.
// These operations inspect only the replicated hidden system table; they
// never consult the legacy process-local transaction journal.
type ReplicatedTransactionReadKind uint8

const (
	ReplicatedTransactionLookupCoordinator ReplicatedTransactionReadKind = iota + 1
	ReplicatedTransactionLookupTarget
	ReplicatedTransactionReadManifestPage
	ReplicatedTransactionScanCoordinators
)

// ReplicatedTransactionReadRequest is fixed-size on the wire. ID is the exact
// identity for point/page reads and the exclusive after-ID cursor for an
// ordered coordinator scan. MaxRows is exactly one for a point/page read and
// explicitly bounds a scan. MaxBytes bounds the detached canonical response.
type ReplicatedTransactionReadRequest struct {
	Kind           ReplicatedTransactionReadKind
	ID             distributedtxn.ID
	MinimumApplied uint64
	SegmentIndex   uint32
	MaxRows        uint16
	MaxBytes       uint32
}

type ReplicatedRequestLedgerReadRequest struct {
	Key                   requestledger.RequestKey
	ExpectedRangeIdentity requestledger.Digest
	Kind                  replicatedstate.RequestLedgerReadKind
	Ordinal               uint64
	ContentRoot           requestledger.Digest
	MinimumApplied        uint64
	MaxBytes              uint32
}

type ReplicatedExecutionPinReadRequest struct {
	Pin            executionpin.PinID
	MinimumApplied uint64
}

// ReplicatedFence identifies one exact live Runtime and leadership term. Probe
// carries the catalog command contract plus Group and AllocationGeneration;
// MemberID, StoreID, NodeIncarnation, and Term are learned from the response.
type ReplicatedFence struct {
	Group                raftmember.GroupKey
	AllocationGeneration uint64
	Command              raftservice.CommandFence
	MemberID             uint64
	StoreID              [16]byte
	NodeIncarnation      uint64
	Term                 uint64
}

// ReplicatedRequest carries an exact canonical command or asks for a live
// serving handshake. Command aliases the decoded frame and is capacity-clamped.
type ReplicatedRequest struct {
	Operation      ReplicatedOperation
	Authority      serviceauthz.Authority
	Capability     serviceauthz.Capability
	Fence          ReplicatedFence
	Command        []byte
	Membership     ReplicatedMembershipRequest
	Relation       replication.RelationID
	Key            []byte
	MinimumApplied uint64
	MaxValueBytes  uint32
	BatchRead      []byte
	Query          []byte
	RowLock        []byte
	// Continuation is an outer, connection-bound drain proof. It never
	// changes the inner command/query bytes and is omitted on the ordinary
	// Active path.
	Continuation      *serviceauthz.FrontendContinuationEnvelope
	TransactionRead   ReplicatedTransactionReadRequest
	RequestLedgerRead ReplicatedRequestLedgerReadRequest
	ExecutionPinRead  ReplicatedExecutionPinReadRequest
	ExecutionPinScan  ReplicatedExecutionPinScanRequest
	OpenRequestScan   ReplicatedOpenRequestScanRequest
}

// ReplicatedMembershipRequest is a fixed-width control envelope. It contains
// no protobuf and no peer-sized repeated field.
type ReplicatedMembershipRequest struct {
	Kind                      raftservice.MembershipKind
	TransitionID              [16]byte
	MetadataEpoch             uint64
	CatalogGeneration         uint64
	ExpectedReplicaSetVersion uint64
	SourceMember              uint64
	TargetMember              uint64
}

// ReplicatedResponseKind separates definite pre-admission refusals from an
// admitted outcome whose terminal result could not be returned.
type ReplicatedResponseKind uint8

const (
	ReplicatedHandshake ReplicatedResponseKind = iota + 1
	ReplicatedCompletion
	ReplicatedNotLeader
	ReplicatedOutcomeUnknown
	ReplicatedRefusal
	ReplicatedMembershipAccepted
	ReplicatedReadFound
	ReplicatedReadMissing
	ReplicatedTransactionReadResult
	ReplicatedRequestLedgerReadResult
	ReplicatedReadBatchResult
	ReplicatedExecutionPinReadResult
	ReplicatedRouteGateReadResult
	ReplicatedQueryResult
	_ // response kind 15 is reserved; never reuse a published response byte.
	// ReplicatedReadBarrierResult carries a leader barrier's floor in
	// ReadApplied with no value. The floor is a commit-domain index: it may
	// exceed the leader's applied index but never its commit index.
	ReplicatedReadBarrierResult
	ReplicatedExecutionPinScanResult
	ReplicatedOpenRequestScanResult
	ReplicatedRowLockResult
)

// ReplicatedRefusalCode is a closed diagnostic class. Deterministic state-
// machine refusals retain their exact raftserve Outcome in Outcome.
type ReplicatedRefusalCode uint8

const (
	ReplicatedRefusalNone ReplicatedRefusalCode = iota
	ReplicatedRefusalStaleFence
	ReplicatedRefusalAdmissionBound
	ReplicatedRefusalProposalRefused
	ReplicatedRefusalDeterministic
	ReplicatedRefusalUnavailable
	ReplicatedRefusalMembershipUnauthorized
	ReplicatedRefusalMembershipStale
	ReplicatedRefusalMembershipMalformed
	ReplicatedRefusalMembershipNotCaughtUp
	ReplicatedRefusalReadBehind
	ReplicatedRefusalReadBufferBound
	ReplicatedRefusalUnauthorized
	ReplicatedRefusalTransactionReadMalformed
	ReplicatedRefusalRequestLedgerReadMalformed
	ReplicatedRefusalReadIntentActive
	ReplicatedRefusalExecutionPinReadMalformed
	// ReplicatedRefusalRetryRetired is a durable session-window refusal before
	// proposal admission. It binds the exact request but claims no new apply.
	ReplicatedRefusalRetryRetired
	// ReplicatedRefusalMemoryPressure and ReplicatedRefusalDiskPressure are the
	// state-free, pre-admission refusals of a server whose process memory or
	// free-disk watermark is tripped. Nothing was admitted. They are resource
	// conditions of that node, not routing or leadership signals: a gateway
	// reports them to the client and neither rediscovers a leader nor
	// invalidates its hints.
	ReplicatedRefusalMemoryPressure
	ReplicatedRefusalDiskPressure
	// ReplicatedRefusalFrameBudget is the state-free refusal of a request
	// frame the server's aggregate in-flight frame budget could not hold. The
	// body was read and discarded unparsed, so nothing was admitted and the
	// connection stays usable; the request can be sent again later.
	ReplicatedRefusalFrameBudget
	// ReplicatedRefusalExecutionPinRefused is the pre-admission refusal of an
	// execution-pin transition the pin's replicated state refuses: the pin
	// is absent and no Sealed request names its binding, or the record no
	// longer matches the transition's expectations. Nothing was proposed.
	// It is distinct from ReplicatedRefusalAdmissionBound, which is
	// backpressure: the proposer re-reads the pin instead of waiting.
	ReplicatedRefusalExecutionPinRefused
	// ReplicatedRefusalRowLocked is the pre-admission refusal of a NOWAIT or
	// lock-timeout-expired row lock acquisition or proposal write gate
	// (PostgreSQL SQLSTATE 55P03). Nothing entered Raft.
	ReplicatedRefusalRowLocked
	// ReplicatedRefusalDeadlock is the pre-admission refusal of a row lock
	// acquisition or proposal write gate aborted by local cycle detection or
	// cross-shard Wait-Die deadlock prevention (PostgreSQL SQLSTATE 40P01).
	ReplicatedRefusalDeadlock
	// ReplicatedRefusalRouteGateDraining is the pre-admission refusal of a
	// direct apply while the group's route gate is draining for a schema or
	// topology step. Nothing entered Raft and the answering leader still
	// leads: the proposer keeps its leader hint and waits for the drain.
	ReplicatedRefusalRouteGateDraining
	// ReplicatedRefusalTransactionLive is the pre-admission refusal of a
	// push-abort whose interactive coordinator lease is still live at the
	// leader's clock. Nothing entered Raft and the answering leader still
	// leads: the pusher retries after the coordinator's expiry.
	ReplicatedRefusalTransactionLive
)

// ResourcePressure reports whether code is a state-free resource refusal:
// a tripped memory or free-disk watermark, or a full frame budget. Nothing
// was admitted, and the code is neither a routing nor a leadership signal.
func (code ReplicatedRefusalCode) ResourcePressure() bool {
	return code == ReplicatedRefusalMemoryPressure || code == ReplicatedRefusalDiskPressure ||
		code == ReplicatedRefusalFrameBudget
}

// ReplicatedMemberState is the fixed-width handshake and leader hint returned
// on every valid native request. It contains no formatted identifiers.
type ReplicatedMemberState struct {
	Fence             ReplicatedFence
	LeaderID          uint64
	Commit            uint64
	Applied           uint64
	CheckpointApplied uint64
}

// ReplicatedResponse owns Completion and returns only typed fixed-width error
// classes. RequestDigest is SHA-256 over the exact canonical proposal and is
// required only for a completion or applied deterministic refusal. It is zero
// for probes, reads, retryable outcomes, and pre-admission refusals. No remote
// diagnostic string is admitted to the hot wire.
type ReplicatedResponse struct {
	Kind          ReplicatedResponseKind
	Refusal       ReplicatedRefusalCode
	HasState      bool
	State         ReplicatedMemberState
	Outcome       raftserve.Outcome
	RequestDigest [sha256.Size]byte
	Completion    []byte
	ReadApplied   uint64
	Value         []byte
	// MutationRefusal holds the optional encoded replicatedstate.MutationRefusal
	// trailer returned on a data-refused ReplicatedCompletion (0 bytes when absent).
	MutationRefusal []byte
	// ReturnDocs holds the optional encoded raftmodel ReturnDocs trailer returned
	// on an applied ReplicatedCompletion whose mutation requested ReturnDoc
	// (0 bytes when absent; mutually exclusive with MutationRefusal).
	ReturnDocs []byte
	// IntentOwner is the transaction ID of the intent that refused a read,
	// carried only by ReplicatedRefusalReadIntentActive. Zero means the
	// refusal names no single owner (a whole-relation scan met some intent).
	// A row-lock or deadlock refusal carries the blocking holder's owner ID
	// here, and LockHolderTag carries that holder's owner tag; zero means
	// the refusal names no holder.
	IntentOwner   [replicatedIntentOwnerBytes]byte
	LockHolderTag uint64
	readLease     interface{ Release() }
	// sqlResult is populated only for an in-process semantic query. It is kept
	// out of the wire grammar; remote callers receive Value encoded by the
	// authenticated adapter instead.
	sqlResult *ShardResponse
	sqlOwned  bool
}

// EncodeReplicatedRequest emits one canonical native request frame with a
// fresh arena. Holders of a persistent native stream should use the
// FrameEncoder method to reuse one arena across the stream's lifetime.
