package shardservice

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/routegate"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/query"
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
	if !validReplicatedSQLFrame(frame, tagResponse, MaxReplicatedSQLResultBytes) {
		return nil, ErrReplicatedWire
	}
	return decodeResponseBodyInto(frame[5:], ws)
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
	sqlResult  *ShardResponse
	typedCells []query.Cell
	sqlOwned   bool
}

// EncodeReplicatedRequest emits one canonical native request frame with a
// fresh arena. Holders of a persistent native stream should use the
// FrameEncoder method to reuse one arena across the stream's lifetime.
func EncodeReplicatedRequest(w io.Writer, request *ReplicatedRequest) error {
	return (&FrameEncoder{}).EncodeReplicatedRequest(w, request)
}

// EncodeReplicatedRequest emits one canonical native request frame into the
// encoder's owned arena, retaining it for the next call.
func (f *FrameEncoder) EncodeReplicatedRequest(w io.Writer, request *ReplicatedRequest) error {
	if w == nil || !validReplicatedRequest(request) {
		return ErrReplicatedWire
	}
	payloadHint := len(request.Command) + len(request.Key) + len(request.BatchRead) + len(request.Query) + len(request.RowLock) + 16
	if request.Operation == ReplicatedMembership {
		payloadHint += 65
	}
	e := newFrameEncoder(f.arena, payloadHint)
	defer func() { f.arena = keepFrameArena(e.b) }()
	e.u8(replicatedWireVersion)
	e.u8(uint8(request.Operation))
	e.b = append(e.b, request.Authority.Node[:]...)
	e.u64(request.Authority.Generation)
	e.u64(uint64(request.Capability))
	encodeReplicatedFence(&e, request.Fence)
	switch request.Operation {
	case ReplicatedPropose:
		e.bytes(request.Command)
	case ReplicatedMembership:
		e.bytes(request.Command)
		encodeReplicatedMembership(&e, request.Membership)
	case ReplicatedReadLeader, ReplicatedReadFollower:
		e.u8(uint8(request.Relation))
		e.u64(request.MinimumApplied)
		e.u32(request.MaxValueBytes)
		e.bytes(request.Key)
	case ReplicatedReadBatchLeader:
		e.u64(request.MinimumApplied)
		e.u32(request.MaxValueBytes)
		e.bytes(request.BatchRead)
	case ReplicatedQueryLeader:
		e.u32(request.MaxValueBytes)
		e.bytes(request.Query)
	case ReplicatedTransactionRead:
		encodeReplicatedTransactionRead(&e, request.TransactionRead)
	case ReplicatedRequestLedgerRead:
		encodeReplicatedRequestLedgerRead(&e, request.RequestLedgerRead)
	case ReplicatedRouteGateRead:
		e.u64(request.MinimumApplied)
	case ReplicatedExecutionPinRead:
		encodeReplicatedExecutionPinRead(&e, request.ExecutionPinRead)
	case ReplicatedExecutionPinScan:
		encodeReplicatedExecutionPinScan(&e, request.ExecutionPinScan)
	case ReplicatedOpenRequestScan:
		encodeReplicatedOpenRequestScan(&e, request.OpenRequestScan)
	case ReplicatedRowLock:
		e.bytes(request.RowLock)
	}
	if request.Continuation != nil {
		encodeFrontendContinuation(&e, request.Continuation)
	}
	if e.err != nil {
		return e.err
	}
	tag := byte(tagReplicatedRequest)
	if request.Operation == ReplicatedExecutionPinScan {
		tag = tagReplicatedExecutionPinScan
	} else if request.Operation == ReplicatedOpenRequestScan {
		tag = tagReplicatedOpenRequestScan
	} else if request.Operation == ReplicatedMembership {
		tag = tagReplicatedMembershipRequest
	} else if request.Operation == ReplicatedTransactionRead {
		tag = tagReplicatedTransactionRead
	} else if request.Operation == ReplicatedRequestLedgerRead {
		tag = tagReplicatedRequestLedgerRead
	} else if request.Operation == ReplicatedRouteGateRead {
		tag = tagReplicatedRouteGateRead
	} else if request.Operation == ReplicatedExecutionPinRead {
		tag = tagReplicatedExecutionPinRead
	}
	return writeEncodedFrame(w, tag, e.b)
}

// ReplicatedRequestFrameBytes returns the exact encoded native request size,
// including its five-byte frame header, without allocating a frame. Semantic
// local dispatch uses this for the same aggregate byte admission charged by a
// remote request.
func ReplicatedRequestFrameBytes(request *ReplicatedRequest) (int, error) {
	if !validReplicatedRequest(request) {
		return 0, ErrReplicatedWire
	}
	total := 242 // common prefix through the complete ServingFence
	add := func(n int) error {
		if n < 0 || n > maxFrameBody-total {
			return errFrameTooLarge
		}
		total += n
		return nil
	}
	addBytes := func(value []byte) error {
		return add(4 + len(value))
	}
	switch request.Operation {
	case ReplicatedPropose:
		if err := addBytes(request.Command); err != nil {
			return 0, err
		}
	case ReplicatedMembership:
		if err := add(4 + len(request.Command) + 57); err != nil {
			return 0, err
		}
	case ReplicatedReadLeader, ReplicatedReadFollower:
		if err := add(1 + 8 + 4); err != nil {
			return 0, err
		}
		if err := addBytes(request.Key); err != nil {
			return 0, err
		}
	case ReplicatedReadBatchLeader:
		if err := add(8 + 4); err != nil {
			return 0, err
		}
		if err := addBytes(request.BatchRead); err != nil {
			return 0, err
		}
	case ReplicatedQueryLeader:
		if err := add(4); err != nil {
			return 0, err
		}
		if err := addBytes(request.Query); err != nil {
			return 0, err
		}
	case ReplicatedTransactionRead:
		if err := add(1 + 16 + 8 + 4 + 2 + 4); err != nil {
			return 0, err
		}
	case ReplicatedRequestLedgerRead:
		if err := add(174); err != nil {
			return 0, err
		}
	case ReplicatedExecutionPinRead:
		if err := add(32 + 8); err != nil {
			return 0, err
		}
	case ReplicatedExecutionPinScan:
		if err := add(replicatedExecutionPinScanRequestBodyBytes - 242); err != nil {
			return 0, err
		}
	case ReplicatedOpenRequestScan:
		if err := add(replicatedOpenRequestScanRequestBodyBytes - 242); err != nil {
			return 0, err
		}
	case ReplicatedRouteGateRead:
		if err := add(8); err != nil {
			return 0, err
		}
	case ReplicatedRowLock:
		if err := addBytes(request.RowLock); err != nil {
			return 0, err
		}
	}
	if err := add(frontendContinuationTailBytes(request)); err != nil {
		return 0, err
	}
	return total + 5, nil
}

// ValidateReplicatedRequest exposes the exact native request grammar to
// transport-neutral callers without exposing the wire encoder's internals.
func ValidateReplicatedRequest(request *ReplicatedRequest) error {
	if !validReplicatedRequest(request) {
		return ErrReplicatedWire
	}
	if _, err := ReplicatedRequestFrameBytes(request); err != nil {
		return err
	}
	return nil
}

// ValidateReplicatedResponse exposes the same canonical response checks used
// by DecodeReplicatedResponse. A response with a retained read lease remains
// valid; ownership is released only by the corresponding reply lease.
func ValidateReplicatedResponse(response *ReplicatedResponse) error {
	if !validReplicatedResponse(response) {
		return ErrReplicatedWire
	}
	return nil
}

// EncodeReplicatedRequestBorrowed emits the fixed request prefix and borrows
// the immutable command or point key as a second buffer. Small payload-bearing
// frames use a bounded cleared scratch so a TLS stream sees one Write; larger
// frames retain the scatter/writev path without a payload-sized userspace copy.
// Payload-free frames instead reuse a per-connection FrameEncoder arena,
// cleared before every reuse so no prior request's bytes linger in it.
func EncodeReplicatedRequestBorrowed(w io.Writer, request *ReplicatedRequest) error {
	return (&FrameEncoder{}).EncodeReplicatedRequestBorrowed(w, request)
}

// EncodeReplicatedRequestBorrowed emits the fixed request prefix into the
// encoder's owned arena. Complete frames up to replicatedBorrowedCoalesceBytes
// copy their payload into that arena for one Write; larger frames borrow the
// immutable payload as a second write buffer, retaining only the cleared arena
// for the next call.
func (f *FrameEncoder) EncodeReplicatedRequestBorrowed(w io.Writer, request *ReplicatedRequest) error {
	if w == nil || !validReplicatedRequest(request) {
		return ErrReplicatedWire
	}
	var payload []byte
	switch request.Operation {
	case ReplicatedPropose:
		payload = request.Command
	case ReplicatedReadLeader, ReplicatedReadFollower:
		payload = request.Key
	case ReplicatedReadBatchLeader:
		payload = request.BatchRead
	case ReplicatedQueryLeader:
		payload = request.Query
	case ReplicatedRowLock:
		payload = request.RowLock
	}
	var scratch *replicatedBorrowedScratch
	var e encbuf
	if len(payload) != 0 {
		scratch = replicatedBorrowedScratchPool.Get().(*replicatedBorrowedScratch)
		e = encbuf{b: scratch.bytes[:5]}
	} else {
		payloadHint := 0
		if request.Operation == ReplicatedMembership {
			payloadHint = 65
		}
		e = newFrameEncoder(f.arena, payloadHint)
		defer func() {
			clear(e.b)
			f.arena = keepFrameArena(e.b)
		}()
	}
	e.u8(replicatedWireVersion)
	e.u8(uint8(request.Operation))
	e.b = append(e.b, request.Authority.Node[:]...)
	e.u64(request.Authority.Generation)
	e.u64(uint64(request.Capability))
	encodeReplicatedFence(&e, request.Fence)
	tag := byte(tagReplicatedRequest)
	switch request.Operation {
	case ReplicatedProbe, ReplicatedReadBarrier, ReplicatedReadBarrierStaleDemand:
	case ReplicatedPropose:
		e.u32(uint32(len(payload)))
	case ReplicatedMembership:
		e.u32(0)
		encodeReplicatedMembership(&e, request.Membership)
		tag = tagReplicatedMembershipRequest
	case ReplicatedReadLeader, ReplicatedReadFollower:
		e.u8(uint8(request.Relation))
		e.u64(request.MinimumApplied)
		e.u32(request.MaxValueBytes)
		e.u32(uint32(len(payload)))
	case ReplicatedReadBatchLeader:
		e.u64(request.MinimumApplied)
		e.u32(request.MaxValueBytes)
		e.u32(uint32(len(payload)))
	case ReplicatedQueryLeader:
		e.u32(request.MaxValueBytes)
		e.u32(uint32(len(payload)))
	case ReplicatedTransactionRead:
		encodeReplicatedTransactionRead(&e, request.TransactionRead)
		tag = tagReplicatedTransactionRead
	case ReplicatedRequestLedgerRead:
		encodeReplicatedRequestLedgerRead(&e, request.RequestLedgerRead)
		tag = tagReplicatedRequestLedgerRead
	case ReplicatedRouteGateRead:
		e.u64(request.MinimumApplied)
		tag = tagReplicatedRouteGateRead
	case ReplicatedExecutionPinRead:
		encodeReplicatedExecutionPinRead(&e, request.ExecutionPinRead)
		tag = tagReplicatedExecutionPinRead
	case ReplicatedExecutionPinScan:
		encodeReplicatedExecutionPinScan(&e, request.ExecutionPinScan)
		tag = tagReplicatedExecutionPinScan
	case ReplicatedOpenRequestScan:
		encodeReplicatedOpenRequestScan(&e, request.OpenRequestScan)
		tag = tagReplicatedOpenRequestScan
	case ReplicatedRowLock:
		e.u32(uint32(len(payload)))
	}
	var continuation encbuf
	if request.Continuation != nil {
		encodeFrontendContinuation(&continuation, request.Continuation)
	}
	if e.err != nil || continuation.err != nil || len(e.b)+len(payload)+len(continuation.b)-5 > maxFrameBody {
		releaseReplicatedBorrowedScratch(scratch, len(e.b))
		return errFrameTooLarge
	}
	e.b[0] = tag
	binary.BigEndian.PutUint32(e.b[1:5], uint32(len(e.b)+len(payload)+len(continuation.b)-1))
	if scratch == nil {
		if len(continuation.b) != 0 {
			e.b = append(e.b, continuation.b...)
		}
		written, err := w.Write(e.b)
		if err == nil && written != len(e.b) {
			return io.ErrShortWrite
		}
		return err
	}
	if len(e.b)+len(payload)+len(continuation.b) <= replicatedBorrowedCoalesceBytes {
		e.b = append(e.b, payload...)
		e.b = append(e.b, continuation.b...)
		written, err := w.Write(e.b)
		releaseReplicatedBorrowedScratch(scratch, len(e.b))
		if err == nil && written != len(e.b) {
			return io.ErrShortWrite
		}
		return err
	}
	buffers := net.Buffers{e.b}
	if len(payload) != 0 {
		buffers = append(buffers, payload)
	}
	if len(continuation.b) != 0 {
		buffers = append(buffers, continuation.b)
	}
	written, err := buffers.WriteTo(w)
	releaseReplicatedBorrowedScratch(scratch, len(e.b))
	if err == nil && written != int64(len(e.b)+len(payload)+len(continuation.b)) {
		return io.ErrShortWrite
	}
	return err
}

const (
	replicatedReadScratchInitialCap = 4 << 10
	replicatedReadScratchMaxPoolCap = maxFrameArenaBytes
)

var replicatedReadScratchPool = sync.Pool{
	New: func() any {
		buf := make([]byte, 0, replicatedReadScratchInitialCap)
		return &buf
	},
}

func allocReplicatedReadBody(scratch []byte, size int, grow bool) ([]byte, bool) {
	if cap(scratch) >= size {
		return scratch[:size], true
	}
	if grow && size <= replicatedReadScratchMaxPoolCap {
		nextCap := max(size, min(replicatedReadScratchMaxPoolCap, max(replicatedReadScratchInitialCap, cap(scratch)*2)))
		return make([]byte, size, nextCap), false
	}
	return make([]byte, size), false
}

func clipReplicatedPayload(p []byte) []byte {
	if len(p) == 0 {
		return nil
	}
	return p[:len(p):len(p)]
}

func detachReplicatedPayload(p []byte) []byte {
	if len(p) == 0 {
		return nil
	}
	out := make([]byte, len(p))
	copy(out, p)
	return out
}

func replicatedRequestHasPayload(request *ReplicatedRequest) bool {
	return len(request.Command) != 0 ||
		len(request.Key) != 0 ||
		len(request.BatchRead) != 0 ||
		len(request.Query) != 0 ||
		len(request.RowLock) != 0
}

func detachReplicatedRequestPayloads(request *ReplicatedRequest) {
	if len(request.Command) != 0 {
		request.Command = detachReplicatedPayload(request.Command)
	}
	if len(request.Key) != 0 {
		request.Key = detachReplicatedPayload(request.Key)
	}
	if len(request.BatchRead) != 0 {
		request.BatchRead = detachReplicatedPayload(request.BatchRead)
	}
	if len(request.Query) != 0 {
		request.Query = detachReplicatedPayload(request.Query)
	}
	if len(request.RowLock) != 0 {
		request.RowLock = detachReplicatedPayload(request.RowLock)
	}
}

// DecodeReplicatedRequest decodes and validates one bounded native request.
func DecodeReplicatedRequest(r io.Reader) (*ReplicatedRequest, error) {
	bufPtr := replicatedReadScratchPool.Get().(*[]byte)
	scratch := *bufPtr
	request, body, fromScratch, _, err := decodeReplicatedRequestInto(r, nil, scratch, false)
	if err != nil {
		if fromScratch {
			clear(body)
			replicatedReadScratchPool.Put(bufPtr)
		} else if len(body) == 0 || cap(body) > replicatedReadScratchMaxPoolCap {
			replicatedReadScratchPool.Put(bufPtr)
		} else {
			clear(body)
			*bufPtr = body[:0]
			replicatedReadScratchPool.Put(bufPtr)
		}
		return nil, err
	}
	if !replicatedRequestHasPayload(request) {
		if fromScratch {
			clear(body)
			replicatedReadScratchPool.Put(bufPtr)
		} else if len(body) == 0 || cap(body) > replicatedReadScratchMaxPoolCap {
			replicatedReadScratchPool.Put(bufPtr)
		} else {
			clear(body)
			*bufPtr = body[:0]
			replicatedReadScratchPool.Put(bufPtr)
		}
		return request, nil
	}
	if fromScratch {
		detachReplicatedRequestPayloads(request)
		clear(body)
	}
	// If !fromScratch, body was freshly allocated and is now owned by request,
	// while scratch (*bufPtr) was untouched and can be returned immediately.
	replicatedReadScratchPool.Put(bufPtr)
	return request, nil
}

func decodeReplicatedRequest(
	r io.Reader,
	budget *replicatedFrameByteBudget,
) (*ReplicatedRequest, int64, error) {
	request, _, _, charged, err := decodeReplicatedRequestInto(r, budget, nil, false)
	return request, charged, err
}

// decodeReplicatedRequestInto reads and decodes one native request, reusing
// scratch when it has enough capacity. When reuseReadBuf is true, the caller
// intends to scrub and reuse body after handling the request, so ownership-
// transferred proposal commands (SubmitOwned) are detached into exact-sized
// slices while synchronous read payloads stay zero-copy in body.
func decodeReplicatedRequestInto(
	r io.Reader,
	budget *replicatedFrameByteBudget,
	scratch []byte,
	reuseReadBuf bool,
) (*ReplicatedRequest, []byte, bool, int64, error) {
	body, fromScratch, charged, tag, err := readReplicatedRequestFrameInto(r, budget, scratch, reuseReadBuf)
	if err != nil {
		return nil, nil, false, 0, err
	}
	d := deccur{b: body}
	if d.u8() != replicatedWireVersion {
		if budget != nil {
			budget.release(charged)
		}
		return nil, body, fromScratch, 0, errBadVersion
	}
	request := &ReplicatedRequest{Operation: ReplicatedOperation(d.u8())}
	if !replicatedRequestTagMatches(request.Operation, tag) {
		if budget != nil {
			budget.release(charged)
		}
		return nil, body, fromScratch, 0, ErrReplicatedWire
	}
	request.Authority.Node = d.fixed16()
	request.Authority.Generation = d.u64()
	request.Capability = serviceauthz.Capability(d.u64())
	request.Fence = decodeReplicatedFence(&d)
	switch request.Operation {
	case ReplicatedPropose:
		request.Command = d.slice()
	case ReplicatedMembership:
		request.Command = d.slice()
		request.Membership = decodeReplicatedMembership(&d)
	case ReplicatedReadLeader, ReplicatedReadFollower:
		request.Relation = replication.RelationID(d.u8())
		request.MinimumApplied = d.u64()
		request.MaxValueBytes = d.u32()
		request.Key = d.slice()
	case ReplicatedReadBatchLeader:
		request.MinimumApplied = d.u64()
		request.MaxValueBytes = d.u32()
		request.BatchRead = d.slice()
	case ReplicatedQueryLeader:
		request.MaxValueBytes = d.u32()
		request.Query = d.slice()
	case ReplicatedTransactionRead:
		request.TransactionRead = decodeReplicatedTransactionRead(&d)
	case ReplicatedRequestLedgerRead:
		request.RequestLedgerRead = decodeReplicatedRequestLedgerRead(&d)
	case ReplicatedRouteGateRead:
		request.MinimumApplied = d.u64()
	case ReplicatedExecutionPinRead:
		request.ExecutionPinRead = decodeReplicatedExecutionPinRead(&d)
	case ReplicatedExecutionPinScan:
		request.ExecutionPinScan = decodeReplicatedExecutionPinScan(&d)
	case ReplicatedOpenRequestScan:
		request.OpenRequestScan = decodeReplicatedOpenRequestScan(&d)
	case ReplicatedRowLock:
		request.RowLock = d.slice()
	}
	if len(d.b) != 0 {
		if len(d.b) != continuationEnvelopeBytes {
			d.fail(ErrInvalidFrontendContinuationEnvelope)
		} else {
			request.Continuation = decodeFrontendContinuation(&d)
		}
	}
	if err := d.end(); err != nil {
		if budget != nil {
			budget.release(charged)
		}
		return nil, body, fromScratch, 0, err
	}
	request.Command = clipReplicatedPayload(request.Command)
	request.Key = clipReplicatedPayload(request.Key)
	request.BatchRead = clipReplicatedPayload(request.BatchRead)
	request.Query = clipReplicatedPayload(request.Query)
	request.RowLock = clipReplicatedPayload(request.RowLock)
	if !validReplicatedRequest(request) {
		if budget != nil {
			budget.release(charged)
		}
		return nil, body, fromScratch, 0, ErrReplicatedWire
	}
	if reuseReadBuf && request.Operation == ReplicatedPropose && len(request.Command) != 0 {
		// SubmitOwned transfers command ownership into Raft with cap == len, so
		// it must never alias a connection-reused read buffer.
		request.Command = detachReplicatedPayload(request.Command)
	}
	return request, body, fromScratch, charged, nil
}

// readReplicatedRequestFrame validates the tag and the membership operation's
// exact fixed body size from a stack header before any peer-sized allocation.
func readReplicatedRequestFrame(
	r io.Reader,
	budget *replicatedFrameByteBudget,
) (body []byte, charged int64, tag byte, err error) {
	body, _, charged, tag, err = readReplicatedRequestFrameInto(r, budget, nil, false)
	return body, charged, tag, err
}

func readReplicatedRequestFrameInto(
	r io.Reader,
	budget *replicatedFrameByteBudget,
	scratch []byte,
	grow bool,
) (body []byte, fromScratch bool, charged int64, tag byte, err error) {
	var header []byte
	usedScratchHeader := cap(scratch) >= 5
	if usedScratchHeader {
		header = scratch[:5]
	} else {
		var stackHeader [5]byte
		header = stackHeader[:]
	}
	if _, err := io.ReadFull(r, header); err != nil {
		if usedScratchHeader {
			clear(header)
		}
		return nil, false, 0, 0, err
	}
	tag = header[0]
	length := int32(binary.BigEndian.Uint32(header[1:]))
	if usedScratchHeader {
		clear(header)
	}
	if length < 4 {
		return nil, false, 0, tag, errBadLength
	}
	size := int(length) - 4
	switch tag {
	case tagReplicatedMembershipRequest:
		if !validContinuationBodySize(size, replicatedMembershipRequestBodyBytes) {
			return nil, false, 0, tag, ErrReplicatedWire
		}
		return readPrefixedReplicatedRequestBody(r, budget, scratch, grow, tag, size, ReplicatedMembership)
	case tagReplicatedTransactionRead:
		if !validContinuationBodySize(size, replicatedTransactionReadRequestBodyBytes) {
			return nil, false, 0, tag, ErrReplicatedWire
		}
		return readPrefixedReplicatedRequestBody(r, budget, scratch, grow, tag, size, ReplicatedTransactionRead)
	case tagReplicatedRequestLedgerRead:
		if !validContinuationBodySize(size, replicatedRequestLedgerReadRequestBodyBytes) {
			return nil, false, 0, tag, ErrReplicatedWire
		}
		return readPrefixedReplicatedRequestBody(r, budget, scratch, grow, tag, size, ReplicatedRequestLedgerRead)
	case tagReplicatedRouteGateRead:
		if !validContinuationBodySize(size, replicatedRouteGateReadRequestBodyBytes) {
			return nil, false, 0, tag, ErrReplicatedWire
		}
		return readPrefixedReplicatedRequestBody(r, budget, scratch, grow, tag, size, ReplicatedRouteGateRead)
	case tagReplicatedExecutionPinRead:
		if !validContinuationBodySize(size, replicatedExecutionPinReadRequestBodyBytes) {
			return nil, false, 0, tag, ErrReplicatedWire
		}
		return readPrefixedReplicatedRequestBody(r, budget, scratch, grow, tag, size, ReplicatedExecutionPinRead)
	case tagReplicatedExecutionPinScan:
		if !validContinuationBodySize(size, replicatedExecutionPinScanRequestBodyBytes) {
			return nil, false, 0, tag, ErrReplicatedWire
		}
		return readPrefixedReplicatedRequestBody(r, budget, scratch, grow, tag, size, ReplicatedExecutionPinScan)
	case tagReplicatedOpenRequestScan:
		if !validContinuationBodySize(size, replicatedOpenRequestScanRequestBodyBytes) {
			return nil, false, 0, tag, ErrReplicatedWire
		}
		return readPrefixedReplicatedRequestBody(r, budget, scratch, grow, tag, size, ReplicatedOpenRequestScan)
	case tagReplicatedRequest:
		if size > maxFrameBody {
			return nil, false, 0, tag, errFrameTooLarge
		}
	default:
		return nil, false, 0, tag, errBadTag
	}
	if size == 0 {
		return nil, false, 0, tag, nil
	}
	charged = int64(size)
	if budget != nil && !budget.reserve(charged) {
		return nil, false, 0, tag, discardRefusedFrameBody(r, int64(size))
	}
	body, fromScratch = allocReplicatedReadBody(scratch, size, grow)
	if _, err := io.ReadFull(r, body); err != nil {
		if fromScratch {
			clear(body)
		}
		if budget != nil {
			budget.release(charged)
		}
		return nil, false, 0, tag, err
	}
	return body, fromScratch, charged, tag, nil
}

func readPrefixedReplicatedRequestBody(
	r io.Reader,
	budget *replicatedFrameByteBudget,
	scratch []byte,
	grow bool,
	tag byte,
	size int,
	wantOp ReplicatedOperation,
) (body []byte, fromScratch bool, charged int64, outTag byte, err error) {
	var prefix []byte
	usedScratchPrefix := cap(scratch) >= 2
	if usedScratchPrefix {
		prefix = scratch[:2]
	} else {
		var stackPrefix [2]byte
		prefix = stackPrefix[:]
	}
	if _, err := io.ReadFull(r, prefix); err != nil {
		if usedScratchPrefix {
			clear(prefix)
		}
		return nil, false, 0, tag, err
	}
	p0, p1 := prefix[0], prefix[1]
	if p0 != replicatedWireVersion || ReplicatedOperation(p1) != wantOp {
		if usedScratchPrefix {
			clear(prefix)
		}
		return nil, false, 0, tag, ErrReplicatedWire
	}
	charged = int64(size)
	if budget != nil && !budget.reserve(charged) {
		if usedScratchPrefix {
			clear(prefix)
		}
		return nil, false, 0, tag, discardRefusedFrameBody(r, int64(size-len(prefix)))
	}
	body, fromScratch = allocReplicatedReadBody(scratch, size, grow)
	body[0], body[1] = p0, p1
	if !fromScratch && usedScratchPrefix {
		clear(prefix)
	}
	if _, err := io.ReadFull(r, body[2:]); err != nil {
		if fromScratch {
			clear(body)
		}
		if budget != nil {
			budget.release(charged)
		}
		return nil, false, 0, tag, err
	}
	return body, fromScratch, charged, tag, nil
}

func validContinuationBodySize(size, base int) bool {
	return size == base || size == base+continuationEnvelopeBytes
}

// EncodeReplicatedResponse emits one canonical typed native response.
func EncodeReplicatedResponse(w io.Writer, response *ReplicatedResponse) error {
	return (&FrameEncoder{}).EncodeReplicatedResponse(w, response)
}

// EncodeReplicatedResponse emits one canonical native response frame. When
// response.sqlResult is nil, small frames (<= replicatedBorrowedCoalesceBytes)
// coalesce into a pooled scratch buffer for a single Write, while large
// payloads (> replicatedBorrowedCoalesceBytes) scatter-write the fixed header
// and borrowed payload without allocating or copying megabytes. Any in-process
// semantic SQL result is encoded directly into the encoder's owned arena before
// a single Write.
func (f *FrameEncoder) EncodeReplicatedResponse(w io.Writer, response *ReplicatedResponse) error {
	if w == nil || !validReplicatedResponse(response) {
		return ErrReplicatedWire
	}
	isReadResponse := isReplicatedReadResponseKind(response.Kind)
	if response.sqlResult == nil {
		var payload []byte
		if isReadResponse {
			payload = response.Value
		} else {
			payload = response.Completion
		}
		scratch := replicatedBorrowedScratchPool.Get().(*replicatedBorrowedScratch)
		e := encbuf{b: scratch.bytes[:5]}
		e.u8(replicatedWireVersion)
		e.u8(uint8(response.Kind))
		e.u8(uint8(response.Refusal))
		e.u8(uint8(response.Outcome.Code))
		if response.HasState {
			e.u8(1)
			encodeReplicatedMemberState(&e, response.State)
		} else {
			e.u8(0)
		}
		e.u64(response.Outcome.AppliedIndex)
		e.u64(response.Outcome.CompletionAppliedSequence)
		encodeReplicatedDigest(&e, response.RequestDigest)
		if isReadResponse {
			// validReplicatedResponse guarantees len(response.Completion) == 0.
			e.u32(0)
			e.u64(response.ReadApplied)
		}
		e.u32(uint32(len(payload)))
		if replicatedResponseCarriesIntentOwner(response) {
			// A refusal has no payload, so the owner directly follows its
			// empty length.
			e.b = append(e.b, response.IntentOwner[:]...)
		}
		if replicatedResponseCarriesLockHolder(response) {
			e.u64(response.LockHolderTag)
		}
		totalLen := len(e.b) + len(payload)
		if e.err != nil || totalLen-5 > maxFrameBody {
			releaseReplicatedBorrowedScratch(scratch, len(e.b))
			if e.err != nil {
				return e.err
			}
			return errFrameTooLarge
		}
		e.b[0] = tagReplicatedResponse
		binary.BigEndian.PutUint32(e.b[1:5], uint32(totalLen-1))
		if totalLen <= replicatedBorrowedCoalesceBytes {
			e.b = append(e.b, payload...)
			written, err := w.Write(e.b)
			releaseReplicatedBorrowedScratch(scratch, len(e.b))
			if err == nil && written != len(e.b) {
				return io.ErrShortWrite
			}
			return err
		}
		var err error
		if _, isConn := w.(net.Conn); isConn {
			var bufsArr [2][]byte
			bufsArr[0] = e.b
			bufsArr[1] = payload
			buffers := net.Buffers(bufsArr[:2])
			var written int64
			written, err = buffers.WriteTo(w)
			if err == nil && written != int64(totalLen) {
				err = io.ErrShortWrite
			}
		} else {
			var n int
			n, err = w.Write(e.b)
			if err == nil && n != len(e.b) {
				err = io.ErrShortWrite
			}
			if err == nil {
				n, err = w.Write(payload)
				if err == nil && n != len(payload) {
					err = io.ErrShortWrite
				}
			}
		}
		releaseReplicatedBorrowedScratch(scratch, len(e.b))
		return err
	}
	bodyHint := replicatedReadResponseFixedBodyBytes + estimateShardResponseWireBytes(response.sqlResult)
	e := newFrameEncoder(f.arena, bodyHint)
	defer func() { f.arena = keepFrameArena(e.b) }()
	e.u8(replicatedWireVersion)
	e.u8(uint8(response.Kind))
	e.u8(uint8(response.Refusal))
	e.u8(uint8(response.Outcome.Code))
	if response.HasState {
		e.u8(1)
		encodeReplicatedMemberState(&e, response.State)
	} else {
		e.u8(0)
	}
	e.u64(response.Outcome.AppliedIndex)
	e.u64(response.Outcome.CompletionAppliedSequence)
	encodeReplicatedDigest(&e, response.RequestDigest)
	e.bytes(response.Completion)
	if isReadResponse {
		e.u64(response.ReadApplied)
		// This is the only response encoding boundary. The caller retains the
		// reply lease through encoding and writing, including a slow socket writer.
		valueLenAt := len(e.b)
		e.u32(0)
		innerStart := len(e.b)
		if err := appendEncodedShardResponseFrame(&e, response.sqlResult); err != nil {
			return err
		}
		innerLen := len(e.b) - innerStart
		if innerLen > maxFrameBody {
			return errFieldTooLarge
		}
		binary.BigEndian.PutUint32(e.b[valueLenAt:valueLenAt+4], uint32(innerLen))
	}
	if e.err != nil {
		return e.err
	}
	return writeEncodedFrame(w, tagReplicatedResponse, e.b)
}

func estimateShardResponseWireBytes(resp *ShardResponse) int {
	if resp == nil {
		return 0
	}
	switch resp.Kind {
	case ResponseError:
		return 16 + len(resp.ErrorMessage)
	case ResponseRows:
		hint := 16
		for i := range resp.Columns {
			hint += 8 + len(resp.Columns[i].Name)
		}
		for i := range resp.Rows {
			for j := range resp.Rows[i] {
				if resp.Rows[i][j].Null {
					hint++
				} else {
					hint += 5 + len(resp.Rows[i][j].Bytes)
				}
			}
		}
		return hint
	default:
		return 32 + len(resp.Exchange.Batch.Data)
	}
}

// appendEncodedShardResponseFrame encodes resp directly as one canonical
// tagResponse frame into e.b without an intermediate bytes.Buffer or arena.
func appendEncodedShardResponseFrame(e *encbuf, resp *ShardResponse) error {
	if resp == nil {
		return errors.New("shardservice: EncodeResponse requires a non-nil response")
	}
	if !resp.Kind.valid() {
		return errBadEnum
	}
	if resp.HasReadPosition && resp.Kind != ResponseRows &&
		(resp.Kind != ResponseRowBatch || !resp.RowBatch.Final) {
		return errUnexpectedReadPosition
	}
	if err := validateTransactionReply(resp.Transaction); err != nil {
		return err
	}
	if resp.Kind == ResponseRowBatch && resp.Transaction.Role != TransactionRoleNone {
		return errBadRowBatch
	}
	if !resp.DocumentScan.canonical() ||
		(resp.DocumentScan.Present && resp.Kind != ResponseRows) {
		return errBadDocumentScan
	}
	if !resp.Exchange.canonical() {
		return errBadExchange
	}
	if resp.Exchange.present() && (resp.Kind != ResponseCompletion || resp.RowsAffected != 0 ||
		resp.HasReadPosition || resp.DocumentScan.Present ||
		resp.Transaction.Role != TransactionRoleNone || len(resp.Columns) != 0 || len(resp.Rows) != 0) {
		return errBadExchange
	}

	frameStart := len(e.b)
	e.b = append(e.b, tagResponse, 0, 0, 0, 0)
	e.u8(wireVersion)
	e.u8(uint8(resp.Kind))
	switch resp.Kind {
	case ResponseRows:
		if len(resp.Columns) > maxColumns {
			return errFieldTooLarge
		}
		if len(resp.Rows) > maxRows {
			return errFieldTooLarge
		}
		e.u32(uint32(len(resp.Columns)))
		for i := range resp.Columns {
			e.str(resp.Columns[i].Name)
			e.u32(uint32(resp.Columns[i].TypeOID))
		}
		e.u32(uint32(len(resp.Rows)))
		for i := range resp.Rows {
			if len(resp.Rows[i]) != len(resp.Columns) {
				return errRowArity
			}
			for j := range resp.Rows[i] {
				c := resp.Rows[i][j]
				if c.Null {
					e.u8(1)
				} else {
					e.u8(0)
					e.bytes(c.Bytes)
				}
			}
		}
	case ResponseRowBatch:
		batch := resp.RowBatch
		if batch.ColumnCount == 0 || batch.ColumnCount > maxColumns ||
			len(resp.Rows) > int(MaxRowBatchRows) ||
			uint64(len(resp.Rows))*uint64(batch.ColumnCount) > uint64(MaxRowBatchCells) ||
			(!batch.Final && len(resp.Rows) == 0) {
			return errBadRowBatch
		}
		if batch.Sequence == 0 {
			if len(resp.Columns) != int(batch.ColumnCount) {
				return errBadRowBatch
			}
		} else if len(resp.Columns) != 0 {
			return errBadRowBatch
		}
		e.u32(batch.Sequence)
		if batch.Final {
			e.u8(1)
		} else {
			e.u8(0)
		}
		e.u32(batch.ColumnCount)
		if batch.Sequence == 0 {
			for i := range resp.Columns {
				e.str(resp.Columns[i].Name)
				e.u32(uint32(resp.Columns[i].TypeOID))
			}
		}
		e.u32(uint32(len(resp.Rows)))
		for i := range resp.Rows {
			if len(resp.Rows[i]) != int(batch.ColumnCount) {
				return errRowArity
			}
			for j := range resp.Rows[i] {
				c := resp.Rows[i][j]
				if c.Null {
					e.u8(1)
				} else {
					e.u8(0)
					e.bytes(c.Bytes)
				}
			}
		}
	case ResponseCompletion:
		e.u64(uint64(resp.RowsAffected))
	case ResponseError:
		if !resp.ErrorKind.valid() {
			return errBadEnum
		}
		e.u8(uint8(resp.ErrorKind))
		e.str(resp.ErrorMessage)
	}
	if err := e.position(resp.HasReadPosition, resp.ReadPosition); err != nil {
		return err
	}
	if resp.DocumentScan.Present {
		e.u8(documentScanMarker)
		if resp.DocumentScan.Complete {
			e.u8(1)
		} else {
			e.u8(0)
		}
		e.bytes(resp.DocumentScan.Next)
	}
	if resp.Exchange.present() {
		e.u8(exchangeMarker)
		encodeExchangeReply(e, resp.Exchange)
	}
	if resp.Transaction.Role != TransactionRoleNone {
		e.u8(transactionMarker)
		encodeTransactionReply(e, resp.Transaction)
	}
	if e.err != nil {
		return e.err
	}
	frameLen := len(e.b) - frameStart
	if frameLen < 5 || frameLen-5 > maxFrameBody {
		return errFrameTooLarge
	}
	binary.BigEndian.PutUint32(e.b[frameStart+1:frameStart+5], uint32(frameLen-1))
	return nil
}

// DecodeReplicatedResponse decodes and validates one bounded native response.
func DecodeReplicatedResponse(r io.Reader) (*ReplicatedResponse, error) {
	return decodeReplicatedResponseLimit(r, maxFrameBody)
}

func decodeReplicatedResponseLimit(r io.Reader, maxBody int) (*ReplicatedResponse, error) {
	body, _, err := readFrameBudgetedLimit(r, tagReplicatedResponse, nil, maxBody)
	if err != nil {
		return nil, err
	}
	d := deccur{b: body}
	if d.u8() != replicatedWireVersion {
		return nil, errBadVersion
	}
	response := &ReplicatedResponse{
		Kind:    ReplicatedResponseKind(d.u8()),
		Refusal: ReplicatedRefusalCode(d.u8()),
	}
	response.Outcome.Code = raftserve.OutcomeCode(d.u8())
	stateMarker := d.u8()
	if stateMarker > 1 {
		return nil, errBadPresence
	}
	response.HasState = stateMarker == 1
	if response.HasState {
		response.State = decodeReplicatedMemberState(&d)
	}
	response.Outcome.AppliedIndex = d.u64()
	response.Outcome.CompletionAppliedSequence = d.u64()
	response.RequestDigest = decodeReplicatedDigest(&d)
	response.Completion = d.slice()
	response.Completion = response.Completion[:len(response.Completion):len(response.Completion)]
	response.Outcome.CompletionBytes = len(response.Completion)
	if isReplicatedReadResponseKind(response.Kind) {
		response.ReadApplied = d.u64()
		response.Value = d.slice()
		response.Value = response.Value[:len(response.Value):len(response.Value)]
	}
	if replicatedResponseCarriesIntentOwner(response) {
		response.IntentOwner = d.fixed16()
	}
	if replicatedResponseCarriesLockHolder(response) {
		response.LockHolderTag = d.u64()
	}
	if err := d.end(); err != nil {
		return nil, err
	}
	if !validReplicatedResponse(response) {
		return nil, ErrReplicatedWire
	}
	return response, nil
}

func maximumReplicatedResponseBody(request *ReplicatedRequest) (int, error) {
	if !validReplicatedRequest(request) {
		return 0, ErrReplicatedWire
	}
	return maximumReplicatedResponseBodyValidated(request)
}

func maximumReplicatedResponseBodyValidated(request *ReplicatedRequest) (int, error) {
	if request == nil {
		return 0, ErrReplicatedWire
	}
	switch request.Operation {
	case ReplicatedProbe:
		return replicatedResponseFixedBodyBytes, nil
	case ReplicatedReadBarrier, ReplicatedReadBarrierStaleDemand:
		return replicatedReadResponseFixedBodyBytes, nil
	case ReplicatedPropose:
		return replicatedResponseFixedBodyBytes +
			replicatedstate.MaxCompletionEnvelopeBytes, nil
	case ReplicatedMembership:
		return replicatedResponseFixedBodyBytes, nil
	case ReplicatedReadLeader, ReplicatedReadFollower,
		ReplicatedReadBatchLeader, ReplicatedQueryLeader:
		// These reads may be refused by an intent, whose owner must fit.
		return max(replicatedReadResponseFixedBodyBytes+int(request.MaxValueBytes),
			replicatedIntentRefusalBodyBytes), nil
	case ReplicatedTransactionRead:
		return replicatedReadResponseFixedBodyBytes +
			replicatedTransactionReadValueHeaderBytes + int(request.TransactionRead.MaxBytes), nil
	case ReplicatedRequestLedgerRead:
		return replicatedReadResponseFixedBodyBytes +
			replicatedRequestLedgerReadValueHeaderBytes + int(request.RequestLedgerRead.MaxBytes), nil
	case ReplicatedRouteGateRead:
		return replicatedReadResponseFixedBodyBytes + routegate.StatusBytes, nil
	case ReplicatedExecutionPinRead:
		return replicatedReadResponseFixedBodyBytes + replicatedExecutionPinReadValueBytes, nil
	case ReplicatedExecutionPinScan:
		return replicatedReadResponseFixedBodyBytes + ReplicatedExecutionPinScanValueHeaderBytes +
			int(request.ExecutionPinScan.Limit)*executionpin.RecordBytes, nil
	case ReplicatedOpenRequestScan:
		return replicatedReadResponseFixedBodyBytes + ReplicatedOpenRequestScanValueHeaderBytes +
			int(request.OpenRequestScan.Limit)*requestledger.OpenRequestBytes, nil
	case ReplicatedRowLock:
		return replicatedReadResponseFixedBodyBytes + MaxReplicatedRowLockResultBytes, nil
	default:
		return 0, ErrReplicatedWire
	}
}

func replicatedRequestTagMatches(operation ReplicatedOperation, tag byte) bool {
	switch operation {
	case ReplicatedMembership:
		return tag == tagReplicatedMembershipRequest
	case ReplicatedTransactionRead:
		return tag == tagReplicatedTransactionRead
	case ReplicatedRequestLedgerRead:
		return tag == tagReplicatedRequestLedgerRead
	case ReplicatedRouteGateRead:
		return tag == tagReplicatedRouteGateRead
	case ReplicatedExecutionPinRead:
		return tag == tagReplicatedExecutionPinRead
	case ReplicatedExecutionPinScan:
		return tag == tagReplicatedExecutionPinScan
	case ReplicatedOpenRequestScan:
		return tag == tagReplicatedOpenRequestScan
	default:
		return tag == tagReplicatedRequest
	}
}

func encodeReplicatedTransactionRead(
	e *encbuf,
	request ReplicatedTransactionReadRequest,
) {
	e.u8(uint8(request.Kind))
	e.b = append(e.b, request.ID[:]...)
	e.u64(request.MinimumApplied)
	e.u32(request.SegmentIndex)
	e.b = binary.BigEndian.AppendUint16(e.b, request.MaxRows)
	e.u32(request.MaxBytes)
}

func decodeReplicatedTransactionRead(d *deccur) ReplicatedTransactionReadRequest {
	request := ReplicatedTransactionReadRequest{Kind: ReplicatedTransactionReadKind(d.u8())}
	request.ID = distributedtxn.ID(d.fixed16())
	request.MinimumApplied = d.u64()
	request.SegmentIndex = d.u32()
	if len(d.b) < 2 {
		d.fail(errTruncated)
	} else {
		request.MaxRows = binary.BigEndian.Uint16(d.b[:2])
		d.b = d.b[2:]
	}
	request.MaxBytes = d.u32()
	return request
}

func encodeReplicatedRequestLedgerRead(
	e *encbuf,
	request ReplicatedRequestLedgerReadRequest,
) {
	e.b = requestledger.AppendRequestKeyFields(e.b, request.Key)
	e.b = append(e.b, request.ExpectedRangeIdentity[:]...)
	e.u8(uint8(request.Kind))
	e.u64(request.Ordinal)
	e.b = append(e.b, request.ContentRoot[:]...)
	e.u64(request.MinimumApplied)
	e.u32(request.MaxBytes)
}

func decodeReplicatedRequestLedgerRead(d *deccur) ReplicatedRequestLedgerReadRequest {
	request := ReplicatedRequestLedgerReadRequest{Key: decodeReplicatedRequestKey(d)}
	request.ExpectedRangeIdentity = requestledger.Digest(d.fixed32())
	request.Kind = replicatedstate.RequestLedgerReadKind(d.u8())
	request.Ordinal = d.u64()
	request.ContentRoot = requestledger.Digest(d.fixed32())
	request.MinimumApplied = d.u64()
	request.MaxBytes = d.u32()
	return request
}

// decodeReplicatedRequestKey consumes one canonical requestledger key. The
// state machine validates it; the codec only bounds and copies it.
func decodeReplicatedRequestKey(d *deccur) requestledger.RequestKey {
	if len(d.b) < requestledger.RequestKeyBytes {
		d.fail(errTruncated)
		return requestledger.RequestKey{}
	}
	key, _ := requestledger.OpenRequestKeyFields(d.b[:requestledger.RequestKeyBytes])
	d.b = d.b[requestledger.RequestKeyBytes:]
	return key
}

func encodeReplicatedExecutionPinRead(e *encbuf, request ReplicatedExecutionPinReadRequest) {
	e.b = append(e.b, request.Pin[:]...)
	e.u64(request.MinimumApplied)
}

func decodeReplicatedExecutionPinRead(d *deccur) ReplicatedExecutionPinReadRequest {
	return ReplicatedExecutionPinReadRequest{
		Pin: executionpin.PinID(d.fixed32()), MinimumApplied: d.u64(),
	}
}

func encodeReplicatedFence(e *encbuf, fence ReplicatedFence) {
	e.fixed16(fence.Group.ClusterID)
	e.fixed16(fence.Group.ClusterIncarnation)
	e.u64(fence.Group.TopologyRecoveryEpoch)
	e.fixed16(fence.Group.ShardIncarnation)
	e.fixed16(fence.Group.GroupID)
	e.u64(fence.AllocationGeneration)
	e.u64(fence.Command.ReplicaSetVersion)
	e.u64(fence.Command.ActivePolicyGeneration)
	e.u64(fence.Command.ProtectionEpoch)
	e.u64(fence.Command.OwnershipEpoch)
	e.u64(fence.Command.SchemaGeneration)
	encodeReplicatedDigest(e, fence.Command.RelationManifestDigest)
	e.u64(fence.Command.RoutingVersion)
	e.u64(fence.Command.RouteGeneration)
	e.u64(fence.MemberID)
	e.fixed16(fence.StoreID)
	e.u64(fence.NodeIncarnation)
	e.u64(fence.Term)
}

func decodeReplicatedFence(d *deccur) ReplicatedFence {
	return ReplicatedFence{
		Group: raftmember.GroupKey{
			ClusterID: d.fixed16(), ClusterIncarnation: d.fixed16(),
			TopologyRecoveryEpoch: d.u64(), ShardIncarnation: d.fixed16(),
			GroupID: d.fixed16(),
		},
		AllocationGeneration: d.u64(),
		Command: raftservice.CommandFence{
			ReplicaSetVersion: d.u64(), ActivePolicyGeneration: d.u64(),
			ProtectionEpoch: d.u64(), OwnershipEpoch: d.u64(),
			SchemaGeneration: d.u64(), RelationManifestDigest: decodeReplicatedDigest(d),
			RoutingVersion: d.u64(), RouteGeneration: d.u64(),
		},
		MemberID: d.u64(), StoreID: d.fixed16(),
		NodeIncarnation: d.u64(), Term: d.u64(),
	}
}

// replicatedResponseCarriesIntentOwner reports whether response's grammar
// ends with the 16-byte intent owner.
func replicatedResponseCarriesIntentOwner(response *ReplicatedResponse) bool {
	return response.Kind == ReplicatedRefusal && (response.Refusal == ReplicatedRefusalReadIntentActive ||
		replicatedResponseCarriesLockHolder(response))
}

// replicatedResponseCarriesLockHolder reports whether response's grammar
// ends with a row-lock holder: the 16-byte owner, then its 8-byte tag.
func replicatedResponseCarriesLockHolder(response *ReplicatedResponse) bool {
	return response.Kind == ReplicatedRefusal && (response.Refusal == ReplicatedRefusalRowLocked ||
		response.Refusal == ReplicatedRefusalDeadlock)
}

func encodeReplicatedDigest(e *encbuf, digest [32]byte) {
	e.b = append(e.b, digest[:]...)
}

func decodeReplicatedDigest(d *deccur) (digest [32]byte) {
	if len(d.b) < len(digest) {
		d.fail(errTruncated)
		return digest
	}
	copy(digest[:], d.b[:len(digest)])
	d.b = d.b[len(digest):]
	return digest
}

func encodeReplicatedMembership(e *encbuf, request ReplicatedMembershipRequest) {
	e.u8(uint8(request.Kind))
	e.fixed16(request.TransitionID)
	e.u64(request.MetadataEpoch)
	e.u64(request.CatalogGeneration)
	e.u64(request.ExpectedReplicaSetVersion)
	e.u64(request.SourceMember)
	e.u64(request.TargetMember)
}

func decodeReplicatedMembership(d *deccur) ReplicatedMembershipRequest {
	return ReplicatedMembershipRequest{
		Kind: raftservice.MembershipKind(d.u8()), TransitionID: d.fixed16(),
		MetadataEpoch: d.u64(), CatalogGeneration: d.u64(),
		ExpectedReplicaSetVersion: d.u64(), SourceMember: d.u64(), TargetMember: d.u64(),
	}
}

func encodeReplicatedMemberState(e *encbuf, state ReplicatedMemberState) {
	encodeReplicatedFence(e, state.Fence)
	e.u64(state.LeaderID)
	e.u64(state.Commit)
	e.u64(state.Applied)
	e.u64(state.CheckpointApplied)
}

func decodeReplicatedMemberState(d *deccur) ReplicatedMemberState {
	return ReplicatedMemberState{
		Fence: decodeReplicatedFence(d), LeaderID: d.u64(), Commit: d.u64(),
		Applied: d.u64(), CheckpointApplied: d.u64(),
	}
}

func validReplicatedGroup(group raftmember.GroupKey) bool {
	return group.ClusterID != ([16]byte{}) &&
		group.ClusterIncarnation != ([16]byte{}) &&
		group.TopologyRecoveryEpoch != 0 && group.ShardIncarnation != ([16]byte{}) &&
		group.GroupID != ([16]byte{})
}

func validReplicatedFence(fence ReplicatedFence, exact bool) bool {
	if !validReplicatedGroup(fence.Group) || fence.AllocationGeneration == 0 {
		return false
	}
	present := fence.MemberID != 0 || fence.StoreID != ([16]byte{}) ||
		fence.NodeIncarnation != 0 || fence.Term != 0 || fence.Command != (raftservice.CommandFence{})
	if !exact {
		return !present
	}
	return fence.Command.Valid() && fence.MemberID != 0 && fence.StoreID != ([16]byte{}) &&
		fence.NodeIncarnation != 0 && fence.Term != 0
}

// validReplicatedProbeFence is the discovery grammar. A probe must carry the
// caller's exact catalog-authorized command contract so the receiver can
// derive internal owner scopes while it is Draining, but it cannot assert a
// member, store, node incarnation, or term that only the response may prove.
// Keep this separate from validReplicatedFence: actual operations still
// require the complete observed serving fence.
func validReplicatedProbeFence(fence ReplicatedFence) bool {
	return validReplicatedGroup(fence.Group) && fence.AllocationGeneration != 0 &&
		fence.Command.Valid() && fence.MemberID == 0 && fence.StoreID == ([16]byte{}) &&
		fence.NodeIncarnation == 0 && fence.Term == 0
}

func validReplicatedRequest(request *ReplicatedRequest) bool {
	if request == nil {
		return false
	}
	if request.Continuation != nil {
		if !request.Continuation.Valid() {
			return false
		}
		scope, ok := FrontendContinuationScopeForReplicatedRequestWithProtocol(request,
			request.Continuation.Scope.Protocol)
		if !ok || !sameFrontendContinuationScope(scope, request.Continuation.Scope) {
			return false
		}
	}
	if request.Operation != ReplicatedQueryLeader && len(request.Query) != 0 {
		return false
	}
	if request.Operation != ReplicatedReadBatchLeader && len(request.BatchRead) != 0 {
		return false
	}
	if request.Operation != ReplicatedRowLock && len(request.RowLock) != 0 {
		return false
	}
	if request.Operation != ReplicatedExecutionPinRead &&
		request.ExecutionPinRead != (ReplicatedExecutionPinReadRequest{}) {
		return false
	}
	if request.Operation != ReplicatedExecutionPinScan &&
		request.ExecutionPinScan != (ReplicatedExecutionPinScanRequest{}) {
		return false
	}
	if request.Operation != ReplicatedOpenRequestScan &&
		request.OpenRequestScan != (ReplicatedOpenRequestScanRequest{}) {
		return false
	}
	authorityPresent := request.Authority.Node != (rafttransport.NodeID{}) ||
		request.Authority.Generation != 0
	if authorityPresent && (request.Authority.Node == (rafttransport.NodeID{}) ||
		request.Authority.Generation == 0) {
		return false
	}
	if authorityPresent != (request.Capability != 0) ||
		(request.Capability != 0 && !request.Capability.Valid()) {
		return false
	}
	switch request.Operation {
	case ReplicatedProbe:
		return validReplicatedProbeCapability(request.Capability) &&
			validReplicatedProbeFence(request.Fence) && len(request.Command) == 0 &&
			request.Membership == (ReplicatedMembershipRequest{}) &&
			request.Relation == 0 && len(request.Key) == 0 && request.MinimumApplied == 0 &&
			request.MaxValueBytes == 0 &&
			request.TransactionRead == (ReplicatedTransactionReadRequest{}) &&
			request.RequestLedgerRead == (ReplicatedRequestLedgerReadRequest{})
	case ReplicatedPropose:
		if !validReplicatedProposalCapability(request.Capability) ||
			request.Membership != (ReplicatedMembershipRequest{}) || request.Relation != 0 ||
			len(request.Key) != 0 || request.MinimumApplied != 0 || request.MaxValueBytes != 0 ||
			request.TransactionRead != (ReplicatedTransactionReadRequest{}) ||
			request.RequestLedgerRead != (ReplicatedRequestLedgerReadRequest{}) {
			return false
		}
		if !validReplicatedFence(request.Fence, true) || len(request.Command) == 0 ||
			len(request.Command) > replication.MaxCommandBytes {
			return false
		}
		command, err := replication.OpenCommand(request.Command)
		if err != nil || !replicatedCommandCapabilityMatches(
			request.Capability, command.Kind(), command.AuthorityClass,
		) || !validReplicatedRequestLedgerPrincipal(request, command) ||
			!replicatedExecutionPinAuthorityMatches(request, command) {
			return false
		}
		// The catalog coordinates its own placement. An unknown journal write
		// must keep its original bytes while settling under the current serving
		// fence; owner admission permits only its exact retained completion.
		if request.Capability == serviceauthz.CapabilityTopology &&
			raftservice.CatalogCommandReplayMatchesFence(command, raftservice.ServingFence{
				Group: request.Fence.Group, AllocationGeneration: request.Fence.AllocationGeneration,
				Command: request.Fence.Command,
			}) {
			return true
		}
		return command.ClusterID == request.Fence.Group.ClusterID &&
			command.ClusterIncarnation == request.Fence.Group.ClusterIncarnation &&
			command.TopologyRecoveryEpoch == request.Fence.Group.TopologyRecoveryEpoch &&
			command.ShardIncarnation == request.Fence.Group.ShardIncarnation &&
			command.GroupID == request.Fence.Group.GroupID &&
			command.AllocationGeneration == request.Fence.AllocationGeneration &&
			replication.CommandMembershipMatches(command.AuthorityClass, command.ReplicaSetVersion, request.Fence.Command.ReplicaSetVersion) &&
			command.ActivePolicyGeneration == request.Fence.Command.ActivePolicyGeneration &&
			command.ProtectionEpoch == request.Fence.Command.ProtectionEpoch &&
			command.OwnershipEpoch == request.Fence.Command.OwnershipEpoch &&
			command.SchemaGeneration == request.Fence.Command.SchemaGeneration &&
			command.RoutingVersion == request.Fence.Command.RoutingVersion &&
			command.RouteGeneration == request.Fence.Command.RouteGeneration
	case ReplicatedMembership:
		// Semantic validation is deliberately performed by the serialized owner
		// so malformed control requests receive a deterministic refusal class.
		return (request.Capability == 0 || request.Capability == serviceauthz.CapabilityMembership) &&
			validReplicatedFence(request.Fence, true) && len(request.Command) == 0 &&
			request.Relation == 0 && len(request.Key) == 0 && request.MinimumApplied == 0 &&
			request.MaxValueBytes == 0 &&
			request.TransactionRead == (ReplicatedTransactionReadRequest{}) &&
			request.RequestLedgerRead == (ReplicatedRequestLedgerReadRequest{})
	case ReplicatedReadLeader, ReplicatedReadFollower:
		return validReplicatedReadCapability(request.Capability) &&
			validReplicatedFence(request.Fence, true) && len(request.Command) == 0 &&
			request.Membership == (ReplicatedMembershipRequest{}) &&
			request.Relation != 0 && request.Relation <= replication.MaxRelationID &&
			len(request.Key) != 0 && len(request.Key) <= replication.MaxMutationKeyBytes &&
			request.MinimumApplied != 0 && request.MaxValueBytes != 0 &&
			request.MaxValueBytes <= replication.MaxMutationValueBytes &&
			request.TransactionRead == (ReplicatedTransactionReadRequest{}) &&
			request.RequestLedgerRead == (ReplicatedRequestLedgerReadRequest{})
	case ReplicatedReadBatchLeader:
		_, batchErr := replicatedstate.OpenPointReadBatch(request.BatchRead)
		return validReplicatedReadCapability(request.Capability) &&
			validReplicatedFence(request.Fence, true) && len(request.Command) == 0 &&
			request.Membership == (ReplicatedMembershipRequest{}) && request.Relation == 0 &&
			len(request.Key) == 0 && request.MinimumApplied != 0 &&
			request.MaxValueBytes != 0 &&
			request.MaxValueBytes <= replicatedstate.MaxPointReadBatchBytes && batchErr == nil &&
			request.TransactionRead == (ReplicatedTransactionReadRequest{}) &&
			request.RequestLedgerRead == (ReplicatedRequestLedgerReadRequest{})
	case ReplicatedQueryLeader:
		return request.Capability == serviceauthz.CapabilityDataRead &&
			validReplicatedFence(request.Fence, true) && len(request.Command) == 0 &&
			request.Membership == (ReplicatedMembershipRequest{}) && request.Relation == 0 &&
			len(request.Key) == 0 && request.MinimumApplied == 0 && len(request.BatchRead) == 0 &&
			request.MaxValueBytes > 0 && request.MaxValueBytes <= MaxReplicatedSQLResultBytes &&
			len(request.Query) > 0 && len(request.Query) <= MaxReplicatedSQLRequestBytes &&
			request.TransactionRead == (ReplicatedTransactionReadRequest{}) &&
			request.RequestLedgerRead == (ReplicatedRequestLedgerReadRequest{})
	case ReplicatedTransactionRead:
		return request.Capability == serviceauthz.CapabilityTransactionRecovery &&
			validReplicatedFence(request.Fence, true) && len(request.Command) == 0 &&
			request.Membership == (ReplicatedMembershipRequest{}) &&
			request.Relation == 0 && len(request.Key) == 0 && request.MinimumApplied == 0 &&
			request.MaxValueBytes == 0 && validReplicatedTransactionRead(request.TransactionRead) &&
			request.RequestLedgerRead == (ReplicatedRequestLedgerReadRequest{})
	case ReplicatedRequestLedgerRead:
		return request.Capability == serviceauthz.CapabilityRequestLedger &&
			validReplicatedFence(request.Fence, true) && len(request.Command) == 0 &&
			request.Membership == (ReplicatedMembershipRequest{}) && request.Relation == 0 &&
			len(request.Key) == 0 && request.MinimumApplied == 0 && request.MaxValueBytes == 0 &&
			request.TransactionRead == (ReplicatedTransactionReadRequest{}) &&
			validReplicatedRequestLedgerRead(request.RequestLedgerRead)
	case ReplicatedExecutionPinRead:
		return request.Capability == serviceauthz.CapabilityExecutionPin &&
			validReplicatedFence(request.Fence, true) && len(request.Command) == 0 &&
			request.Membership == (ReplicatedMembershipRequest{}) && request.Relation == 0 &&
			len(request.Key) == 0 && len(request.BatchRead) == 0 && request.MinimumApplied == 0 &&
			request.MaxValueBytes == 0 &&
			request.TransactionRead == (ReplicatedTransactionReadRequest{}) &&
			request.RequestLedgerRead == (ReplicatedRequestLedgerReadRequest{}) &&
			request.ExecutionPinRead.Pin != (executionpin.PinID{}) &&
			request.ExecutionPinRead.MinimumApplied != 0
	case ReplicatedExecutionPinScan:
		return request.Capability == serviceauthz.CapabilityTransactionRecovery &&
			validReplicatedFence(request.Fence, true) && len(request.Command) == 0 &&
			request.Membership == (ReplicatedMembershipRequest{}) && request.Relation == 0 &&
			len(request.Key) == 0 && len(request.BatchRead) == 0 && request.MinimumApplied == 0 &&
			request.MaxValueBytes == 0 &&
			request.TransactionRead == (ReplicatedTransactionReadRequest{}) &&
			request.RequestLedgerRead == (ReplicatedRequestLedgerReadRequest{}) &&
			request.ExecutionPinScan.valid()
	case ReplicatedOpenRequestScan:
		return request.Capability == serviceauthz.CapabilityTransactionRecovery &&
			validReplicatedFence(request.Fence, true) && len(request.Command) == 0 &&
			request.Membership == (ReplicatedMembershipRequest{}) && request.Relation == 0 &&
			len(request.Key) == 0 && len(request.BatchRead) == 0 && request.MinimumApplied == 0 &&
			request.MaxValueBytes == 0 &&
			request.TransactionRead == (ReplicatedTransactionReadRequest{}) &&
			request.RequestLedgerRead == (ReplicatedRequestLedgerReadRequest{}) &&
			request.ExecutionPinRead == (ReplicatedExecutionPinReadRequest{}) &&
			request.OpenRequestScan.valid()
	case ReplicatedRouteGateRead:
		return request.Capability == serviceauthz.CapabilityDataWrite &&
			validReplicatedFence(request.Fence, true) && len(request.Command) == 0 &&
			request.Membership == (ReplicatedMembershipRequest{}) && request.Relation == 0 &&
			len(request.Key) == 0 && len(request.BatchRead) == 0 && request.MinimumApplied != 0 &&
			request.MaxValueBytes == 0 &&
			request.TransactionRead == (ReplicatedTransactionReadRequest{}) &&
			request.RequestLedgerRead == (ReplicatedRequestLedgerReadRequest{})
	case ReplicatedReadBarrier, ReplicatedReadBarrierStaleDemand:
		// A data-read capability over one exact leader fence and nothing else:
		// the leader returns only the floor, so no payload is representable.
		return request.Capability == serviceauthz.CapabilityDataRead &&
			validReplicatedFence(request.Fence, true) && len(request.Command) == 0 &&
			request.Membership == (ReplicatedMembershipRequest{}) && request.Relation == 0 &&
			len(request.Key) == 0 && len(request.BatchRead) == 0 && request.MinimumApplied == 0 &&
			request.MaxValueBytes == 0 &&
			request.TransactionRead == (ReplicatedTransactionReadRequest{}) &&
			request.RequestLedgerRead == (ReplicatedRequestLedgerReadRequest{})
	case ReplicatedRowLock:
		_, lockErr := OpenReplicatedRowLockRequest(request.RowLock)
		return (request.Capability == 0 || request.Capability == serviceauthz.CapabilityDataWrite ||
			request.Capability == serviceauthz.CapabilityDataRead) &&
			validReplicatedFence(request.Fence, true) && len(request.Command) == 0 &&
			request.Membership == (ReplicatedMembershipRequest{}) && request.Relation == 0 &&
			len(request.Key) == 0 && len(request.BatchRead) == 0 && request.MinimumApplied == 0 &&
			request.MaxValueBytes == 0 &&
			request.TransactionRead == (ReplicatedTransactionReadRequest{}) &&
			request.RequestLedgerRead == (ReplicatedRequestLedgerReadRequest{}) &&
			lockErr == nil
	default:
		return false
	}
}

// validReplicatedRequestLedgerPrincipal keeps local-install identities off the
// authenticated RF3 wire. The outer authority is the trusted gateway service
// (Delegate+RequestLedger); the immutable end-user issuer stays inside Head
// and is not required to equal that service. Later operations carry only the
// key digest, which the state machine binds to retained state.
func validReplicatedRequestLedgerPrincipal(
	request *ReplicatedRequest,
	command replication.CommandView,
) bool {
	if request.Capability != serviceauthz.CapabilityRequestLedger {
		return true
	}
	if request.Authority.Node == (rafttransport.NodeID{}) {
		return false
	}
	if command.ClientID != replication.ID128(request.Authority.Node) {
		return false
	}
	// Nil scratch validates pending bytes without a 256-entry StepRef array
	// on every shard-wire request stack.
	inner, err := command.OpenRequestLedgerInto(nil)
	if err != nil {
		return false
	}
	if release, releases := inner.SchemaPinRelease(); releases {
		nested, err := executionpin.OpenCommand(release.Command)
		return err == nil && nested.AuthorityNode == executionpin.ID(request.Authority.Node) &&
			nested.AuthorityGeneration == request.Authority.Generation
	}
	head, creates := inner.Head()
	if !creates {
		return true
	}
	return head.Key.Scope == requestledger.ScopeAuthenticated
}

func replicatedExecutionPinAuthorityMatches(
	request *ReplicatedRequest,
	command replication.CommandView,
) bool {
	if command.Kind() != replication.CommandExecutionPin {
		return true
	}
	if request == nil || request.Capability != serviceauthz.CapabilityExecutionPin {
		return false
	}
	nested, err := command.OpenExecutionPin()
	return err == nil && nested.AuthorityNode == executionpin.ID(request.Authority.Node) &&
		nested.AuthorityGeneration == request.Authority.Generation
}

func replicatedCommandCapabilityMatches(capability serviceauthz.Capability,
	kind replication.CommandKind,
	class replication.CommandAuthorityClass) bool {
	if capability == serviceauthz.CapabilityTopology {
		return class == replication.CommandAuthorityTopology
	}
	if capability == serviceauthz.CapabilityExecutionPin {
		return replication.IsExecutionPinAuthority(class) &&
			(kind == replication.CommandExecutionPin || kind == replication.CommandSessionOpen ||
				kind == replication.CommandSessionRenew || kind == replication.CommandSessionRevoke ||
				kind == replication.CommandSessionRetire || kind == replication.CommandSessionRelease)
	}
	if capability == serviceauthz.CapabilityTransactionRecovery {
		return kind == replication.CommandTransaction &&
			replication.IsDataAuthority(class)
	}
	if capability == serviceauthz.CapabilityRequestLedger {
		return kind == replication.CommandRequestLedger &&
			class == replication.CommandAuthorityRequestLedger
	}
	return (capability == 0 || capability == serviceauthz.CapabilityDataWrite) &&
		replication.IsDataAuthority(class)
}

func validReplicatedProbeCapability(capability serviceauthz.Capability) bool {
	return capability == 0 || capability == serviceauthz.CapabilityDataRead ||
		capability == serviceauthz.CapabilityDataWrite ||
		capability == serviceauthz.CapabilityMembership ||
		capability == serviceauthz.CapabilityTopology ||
		capability == serviceauthz.CapabilityTransactionRecovery ||
		capability == serviceauthz.CapabilityRequestLedger ||
		capability == serviceauthz.CapabilityExecutionPin
}

func validReplicatedProposalCapability(capability serviceauthz.Capability) bool {
	return capability == 0 || capability == serviceauthz.CapabilityDataWrite ||
		capability == serviceauthz.CapabilityTopology ||
		capability == serviceauthz.CapabilityTransactionRecovery ||
		capability == serviceauthz.CapabilityRequestLedger ||
		capability == serviceauthz.CapabilityExecutionPin
}

func validReplicatedReadCapability(capability serviceauthz.Capability) bool {
	return capability == 0 || capability == serviceauthz.CapabilityDataRead ||
		capability == serviceauthz.CapabilityTopology
}

func validReplicatedTransactionRead(request ReplicatedTransactionReadRequest) bool {
	_, ok := replicatedTransactionRecoveryRead(request)
	return ok
}

func validReplicatedRequestLedgerRead(request ReplicatedRequestLedgerReadRequest) bool {
	return replicatedstate.ValidateRequestLedgerReadRequest(replicatedstate.RequestLedgerReadRequest{
		Key: request.Key, ExpectedRangeIdentity: request.ExpectedRangeIdentity,
		Kind: request.Kind, Ordinal: request.Ordinal, ContentRoot: request.ContentRoot,
		MinimumApplied: request.MinimumApplied, MaxBytes: request.MaxBytes,
	}) == nil
}

func validReplicatedMemberState(state ReplicatedMemberState) bool {
	return validReplicatedFence(state.Fence, true) &&
		state.Commit >= state.Applied && state.Applied >= state.CheckpointApplied
}

func validReplicatedResponse(response *ReplicatedResponse) bool {
	if response == nil || response.HasState != (response.State != ReplicatedMemberState{}) ||
		(response.HasState && !validReplicatedMemberState(response.State)) ||
		(response.IntentOwner != [replicatedIntentOwnerBytes]byte{} &&
			!replicatedResponseCarriesIntentOwner(response)) ||
		(response.LockHolderTag != 0 && !replicatedResponseCarriesLockHolder(response)) ||
		len(response.Completion) > replicatedstate.MaxCompletionEnvelopeBytes ||
		response.Outcome.CompletionBytes != len(response.Completion) ||
		(response.sqlResult != nil && response.Kind != ReplicatedQueryResult) ||
		len(response.Value) > max(replication.MaxMutationValueBytes,
			replicatedstate.MaxRequestLedgerTerminalReadBytes+
				replicatedRequestLedgerReadValueHeaderBytes) {
		return false
	}
	switch response.Kind {
	case ReplicatedHandshake:
		return response.HasState && response.Refusal == ReplicatedRefusalNone &&
			response.RequestDigest == ([sha256.Size]byte{}) &&
			response.Outcome == (raftserve.Outcome{}) && len(response.Completion) == 0 &&
			response.ReadApplied == 0 && len(response.Value) == 0
	case ReplicatedCompletion:
		completion, err := replication.OpenCompletion(response.Completion)
		return err == nil && validReplicatedCompletionResult(completion) &&
			completion.AppliedSequence == response.Outcome.CompletionAppliedSequence &&
			completion.ClusterID == response.State.Fence.Group.ClusterID &&
			completion.ClusterIncarnation == response.State.Fence.Group.ClusterIncarnation &&
			completion.TopologyRecoveryEpoch == response.State.Fence.Group.TopologyRecoveryEpoch &&
			completion.ShardIncarnation == response.State.Fence.Group.ShardIncarnation &&
			completion.GroupID == response.State.Fence.Group.GroupID &&
			completion.AllocationGeneration == response.State.Fence.AllocationGeneration &&
			// Completion metadata belongs to the original command, not the
			// current serving membership. Consumers still require an exact
			// request digest and command/completion identity match. This permits
			// retained outcomes, never a future membership or a stale proposal.
			completion.ReplicaSetVersion <= response.State.Fence.Command.ReplicaSetVersion &&
			completion.ActivePolicyGeneration == response.State.Fence.Command.ActivePolicyGeneration &&
			completion.ProtectionEpoch == response.State.Fence.Command.ProtectionEpoch &&
			replicatedCompletionRoutingMatches(completion, response.State.Fence.Command) &&
			response.HasState && response.Refusal == ReplicatedRefusalNone &&
			response.RequestDigest != ([sha256.Size]byte{}) &&
			response.Outcome.Code == raftserve.OutcomeCompletion &&
			response.Outcome.AppliedIndex != 0 &&
			response.State.Applied >= response.Outcome.AppliedIndex &&
			len(response.Completion) != 0 && response.ReadApplied == 0 && len(response.Value) == 0
	case ReplicatedNotLeader, ReplicatedOutcomeUnknown:
		return response.HasState && response.Refusal == ReplicatedRefusalNone &&
			response.RequestDigest == ([sha256.Size]byte{}) &&
			response.Outcome == (raftserve.Outcome{}) && len(response.Completion) == 0 &&
			response.ReadApplied == 0 && len(response.Value) == 0
	case ReplicatedMembershipAccepted:
		return response.HasState && response.Refusal == ReplicatedRefusalNone &&
			response.Outcome == (raftserve.Outcome{}) && len(response.Completion) == 0 &&
			response.ReadApplied == 0 && len(response.Value) == 0
	case ReplicatedRefusal:
		if response.Refusal == ReplicatedRefusalNone || len(response.Completion) != 0 ||
			response.ReadApplied != 0 || len(response.Value) != 0 {
			return false
		}
		if response.Refusal == ReplicatedRefusalDeterministic {
			return response.HasState && response.Outcome.Code > raftserve.OutcomeCompletion &&
				response.RequestDigest != ([sha256.Size]byte{}) &&
				response.Outcome.Code < raftserve.OutcomeProposalRefused &&
				response.Outcome.AppliedIndex != 0 &&
				response.State.Applied >= response.Outcome.AppliedIndex &&
				response.Outcome.CompletionAppliedSequence == 0 &&
				response.Outcome.CompletionBytes == 0
		}
		if response.Refusal == ReplicatedRefusalRetryRetired {
			return response.HasState && response.RequestDigest != ([sha256.Size]byte{}) &&
				response.Outcome == (raftserve.Outcome{Code: raftserve.OutcomeRetryRetired})
		}
		if response.Refusal == ReplicatedRefusalExecutionPinRefused ||
			response.Refusal == ReplicatedRefusalRowLocked ||
			response.Refusal == ReplicatedRefusalDeadlock ||
			response.Refusal == ReplicatedRefusalRouteGateDraining ||
			response.Refusal == ReplicatedRefusalTransactionLive {
			return response.HasState && response.RequestDigest == ([sha256.Size]byte{}) &&
				response.Outcome == (raftserve.Outcome{})
		}
		if response.Refusal.ResourcePressure() {
			return !response.HasState && response.State == (ReplicatedMemberState{}) &&
				response.RequestDigest == ([sha256.Size]byte{}) &&
				response.Outcome == (raftserve.Outcome{})
		}
		return response.RequestDigest == ([sha256.Size]byte{}) &&
			response.Outcome == (raftserve.Outcome{}) &&
			(response.HasState || response.Refusal == ReplicatedRefusalUnavailable ||
				response.Refusal == ReplicatedRefusalUnauthorized) &&
			response.Refusal <= ReplicatedRefusalReadIntentActive
	case ReplicatedReadFound:
		return response.HasState && response.Refusal == ReplicatedRefusalNone &&
			response.RequestDigest == ([sha256.Size]byte{}) &&
			response.Outcome == (raftserve.Outcome{}) && len(response.Completion) == 0 &&
			response.ReadApplied != 0 && response.State.Applied >= response.ReadApplied
	case ReplicatedReadMissing:
		return response.HasState && response.Refusal == ReplicatedRefusalNone &&
			response.RequestDigest == ([sha256.Size]byte{}) &&
			response.Outcome == (raftserve.Outcome{}) && len(response.Completion) == 0 &&
			response.ReadApplied != 0 && response.State.Applied >= response.ReadApplied &&
			len(response.Value) == 0
	case ReplicatedReadBatchResult:
		_, err := replicatedstate.OpenPointReadBatchValue(response.Value)
		return err == nil && response.HasState && response.Refusal == ReplicatedRefusalNone &&
			response.RequestDigest == ([sha256.Size]byte{}) &&
			response.Outcome == (raftserve.Outcome{}) && len(response.Completion) == 0 &&
			response.ReadApplied != 0 && response.State.Applied >= response.ReadApplied
	case ReplicatedQueryResult:
		if response.sqlResult != nil {
			return response.HasState && response.Refusal == ReplicatedRefusalNone &&
				response.RequestDigest == ([sha256.Size]byte{}) &&
				response.Outcome == (raftserve.Outcome{}) && len(response.Completion) == 0 &&
				response.ReadApplied != 0 && response.State.Applied >= response.ReadApplied &&
				len(response.Value) == 0 && replicatedSemanticSQLResultValid(response.sqlResult)
		}
		return response.HasState && response.Refusal == ReplicatedRefusalNone &&
			response.RequestDigest == ([sha256.Size]byte{}) &&
			response.Outcome == (raftserve.Outcome{}) && len(response.Completion) == 0 &&
			response.ReadApplied != 0 && response.State.Applied >= response.ReadApplied &&
			len(response.Value) >= 5 && len(response.Value) <= MaxReplicatedSQLResultBytes
	case ReplicatedTransactionReadResult:
		return response.HasState && response.Refusal == ReplicatedRefusalNone &&
			response.RequestDigest == ([sha256.Size]byte{}) &&
			response.Outcome == (raftserve.Outcome{}) && len(response.Completion) == 0 &&
			response.ReadApplied != 0 && response.State.Applied >= response.ReadApplied &&
			validReplicatedTransactionReadValue(response.Value)
	case ReplicatedRequestLedgerReadResult:
		return response.HasState && response.Refusal == ReplicatedRefusalNone &&
			response.RequestDigest == ([sha256.Size]byte{}) &&
			response.Outcome == (raftserve.Outcome{}) && len(response.Completion) == 0 &&
			response.ReadApplied != 0 && response.State.Applied >= response.ReadApplied &&
			validReplicatedRequestLedgerReadValue(response.Value)
	case ReplicatedExecutionPinReadResult:
		return response.HasState && response.Refusal == ReplicatedRefusalNone &&
			response.RequestDigest == ([sha256.Size]byte{}) &&
			response.Outcome == (raftserve.Outcome{}) && len(response.Completion) == 0 &&
			response.ReadApplied != 0 && response.State.Applied >= response.ReadApplied &&
			validReplicatedExecutionPinReadValue(response.Value)
	case ReplicatedExecutionPinScanResult:
		return response.HasState && response.Refusal == ReplicatedRefusalNone &&
			response.RequestDigest == ([sha256.Size]byte{}) &&
			response.Outcome == (raftserve.Outcome{}) && len(response.Completion) == 0 &&
			response.ReadApplied != 0 && response.State.Applied >= response.ReadApplied &&
			validReplicatedExecutionPinScanValue(response.Value)
	case ReplicatedOpenRequestScanResult:
		return response.HasState && response.Refusal == ReplicatedRefusalNone &&
			response.RequestDigest == ([sha256.Size]byte{}) &&
			response.Outcome == (raftserve.Outcome{}) && len(response.Completion) == 0 &&
			response.ReadApplied != 0 && response.State.Applied >= response.ReadApplied &&
			validReplicatedOpenRequestScanValue(response.Value)
	case ReplicatedRouteGateReadResult:
		return response.HasState && response.Refusal == ReplicatedRefusalNone &&
			response.RequestDigest == ([sha256.Size]byte{}) &&
			response.Outcome == (raftserve.Outcome{}) && len(response.Completion) == 0 &&
			response.ReadApplied != 0 && response.State.Applied >= response.ReadApplied &&
			validReplicatedRouteGateReadValue(response.Value)
	case ReplicatedReadBarrierResult:
		// The floor is bounded by the leader's commit, not its applied index.
		return response.HasState && response.Refusal == ReplicatedRefusalNone &&
			response.RequestDigest == ([sha256.Size]byte{}) &&
			response.Outcome == (raftserve.Outcome{}) && len(response.Completion) == 0 &&
			response.ReadApplied != 0 && response.State.Commit >= response.ReadApplied &&
			response.State.LeaderID == response.State.Fence.MemberID && len(response.Value) == 0
	case ReplicatedRowLockResult:
		return response.HasState && response.Refusal == ReplicatedRefusalNone &&
			response.RequestDigest == ([sha256.Size]byte{}) &&
			response.Outcome == (raftserve.Outcome{}) && len(response.Completion) == 0 &&
			response.ReadApplied != 0 && response.State.Commit >= response.ReadApplied &&
			validReplicatedRowLockResultValue(response.Value)
	default:
		return false
	}
}

// replicatedCompletionRoutingMatches allows exact routing matches for every
// group, plus retained catalog mutation completions settled after the catalog
// advances its own RoutingVersion/RouteGeneration during self-placement
// (matching raftservice.CatalogCommandReplayMatchesFence).
func replicatedCompletionRoutingMatches(
	completion replication.CompletionView,
	command raftservice.CommandFence,
) bool {
	if completion.RoutingVersion == command.RoutingVersion &&
		completion.RouteGeneration == command.RouteGeneration {
		return true
	}
	return bytes.Equal(completion.Distribution, []byte("catalog")) &&
		bytes.Equal(completion.Shard, []byte("controlplane")) &&
		completion.ResultFormat == replicatedstate.ResultFormatMutation &&
		completion.RoutingVersion <= command.RoutingVersion &&
		completion.RouteGeneration <= command.RouteGeneration
}

// validReplicatedCompletionResult closes the wire result grammar over the
// shipped state-machine formats. The generic completion envelope authenticates
// arbitrary result metadata, so opening it alone is insufficient: accepting a
// malformed fixed result here would turn a committed invariant failure into a
// peer-visible success and defer detection to a downstream consumer. Both
// decoders borrow the inline result and allocate nothing on the valid path.
func validReplicatedCompletionResult(completion replication.CompletionView) bool {
	if completion.Storage != replication.CompletionInline ||
		completion.ResultLength != uint64(len(completion.InlineResult)) {
		return false
	}
	switch completion.ResultFormat {
	case replicatedstate.ResultFormatMutation:
		_, err := replicatedstate.OpenMutationCompletionResult(
			completion.ResultCode, completion.InlineResult,
		)
		return err == nil
	case replicatedstate.ResultFormatTransaction:
		_, err := replicatedstate.OpenTransactionCompletionResult(
			completion.ResultCode, completion.InlineResult,
		)
		return err == nil
	case replicatedstate.ResultFormatRequestLedger:
		_, err := replicatedstate.OpenRequestLedgerCompletionResult(
			completion.ResultCode, completion.InlineResult,
		)
		return err == nil
	case replicatedstate.ResultFormatRouteGate:
		if completion.ResultCode != replicatedstate.ResultRouteGate {
			return false
		}
		_, err := routegate.OpenOutcome(completion.InlineResult)
		return err == nil
	case replicatedstate.ResultFormatExecutionPin:
		proof, err := executionpin.OpenCompletion(completion.InlineResult)
		if err != nil {
			return false
		}
		switch completion.ResultCode {
		case replicatedstate.ResultApplied:
			if !proof.Found {
				return false
			}
			switch proof.Operation {
			case executionpin.OperationAcquire, executionpin.OperationRenew, executionpin.OperationRecover:
				return proof.Status == executionpin.StatusActive &&
					proof.Lease.Applied == completion.AppliedSequence
			case executionpin.OperationRelease:
				return proof.Status == executionpin.StatusReleased &&
					proof.Terminal.Applied == completion.AppliedSequence
			case executionpin.OperationExpire:
				return proof.Status == executionpin.StatusExpired &&
					proof.Terminal.Applied == completion.AppliedSequence
			}
		case replicatedstate.ResultIndexConflict, replicatedstate.ResultIntentBusy,
			replicatedstate.ResultTargetBound, replicatedstate.ResultStaleFence:
			return !proof.Found
		}
		return false
	default:
		return false
	}
}
