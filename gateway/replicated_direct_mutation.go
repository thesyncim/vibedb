package gateway

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"hash"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

const directMutationIdentityDomain = "vibedb/direct-mutation/request\x00"
const directMutationAuthorityDomain = "vibedb/direct-mutation/authority\x00"
const directMutationFingerprintDomain = "vibedb/direct-mutation/fingerprint\x00"

// ReplicatedDirectMutation is the single-group write contract. The caller has
// already routed and lowered its complete logical operation to canonical native
// relation batches. RequestKey carries a serialized issuer-lane sequence and,
// in its request ID, the begin wall stamped when the request was first issued
// (see requestledger.RequestID); RequestDigest binds that sequence to the
// exact caller request.
type ReplicatedDirectMutation struct {
	Key           requestledger.RequestKey
	RequestDigest replication.Digest
	Tenant        []byte
	Target        ReplicatedTransactionTarget
}

// ReplicatedDirectMutationResult is the exact retained terminal result from the
// target group. One successful invocation consumes one Raft proposal; an
// exact retry of the lane's latest request returns the original Applied index
// and affected-row count.
type ReplicatedDirectMutationResult struct {
	ID           distributedtxn.ID
	Applied      uint64
	Commit       uint64
	Checkpoint   uint64
	Committed    bool
	AffectedRows int64
	ResultCode   uint32
	Refusal      replicatedstate.MutationRefusal
	HasRefusal   bool
	// ReturnDocs carries the optional encoded raftmodel ReturnDocs frame when
	// any mutation in the applied request set ReturnDoc.
	ReturnDocs []byte
	Retries    int
	Duplicate  bool
	// ReclaimFloor is the group's reclaim floor when it refused the request
	// with ResultTransactionReclaimed, and zero otherwise.
	ReclaimFloor int64
}

// ErrReplicatedRequestReclaimed reports that a group refused an issuer-lane
// request because its begin is below the group's reclaim floor. Joined with
// ErrReplicatedTransactionConflict the refusal is definite and the work may be
// reissued under a new request ID; joined with ErrCommitOutcomeUnknown an
// earlier attempt may have applied.
var ErrReplicatedRequestReclaimed = errors.New("gateway: issuer-lane request begins below the group's reclaim floor")

const (
	directMutationFingerprintHeaderBytes = len(directMutationFingerprintDomain) + sha256.Size + sha256.Size
	directMutationFingerprintStackBytes  = 512
)

// directMutationEncodeWorkspace owns every bounded temporary needed to build
// one direct command. It is deliberately caller-owned and not concurrency-safe:
// request lanes reserve one workspace before entering the hot path.
type directMutationEncodeWorkspace struct {
	control           [distributedtxn.MaxSingleTargetControlBytes]byte
	digester          replication.TransactionMutationDigester
	fingerprintHasher hash.Hash
	fingerprintHeader [directMutationFingerprintHeaderBytes]byte
	fingerprintDigest replication.Digest
	compactEnc        replication.CompactBatchEncoder
}

const directMutationMaxPoolCommandBytes = 64 << 10

type directMutationPoolWorkspace struct {
	cmdBuf        []byte
	completionBuf []byte
	encode        directMutationEncodeWorkspace
}

func (ws *directMutationPoolWorkspace) resetForPool() bool {
	// The columnar encoder keeps private views of mutation keys and values.
	ws.encode.compactEnc = replication.CompactBatchEncoder{}
	ws.cmdBuf = memlife.ReuseBytes(ws.cmdBuf, directMutationMaxPoolCommandBytes)
	ws.completionBuf = memlife.ReuseBytes(ws.completionBuf, directMutationMaxPoolCommandBytes)
	return true
}

var directMutationWorkspacePool = memlife.NewPool(func() *directMutationPoolWorkspace {
	return &directMutationPoolWorkspace{cmdBuf: make([]byte, 0, 1024), completionBuf: make([]byte, 0, 256)}
}, (*directMutationPoolWorkspace).resetForPool)

// DirectMutate applies and deduplicates one complete single-group mutation in
// one consensus entry. It deliberately has no request-ledger, execution-pin,
// route-gate, coordinator, intent, or session-open preflight.
func (executor *ReplicatedExecutor) DirectMutate(
	ctx context.Context,
	request ReplicatedDirectMutation,
) (ReplicatedDirectMutationResult, error) {
	return executor.directMutate(ctx, request, false)
}

// DirectMutateRecovering retries a retained direct request after the caller
// has rebound only its serving route to a certified newer fence. The request
// identity and canonical mutation remain unchanged; the replicated target's
// TransactionControl decides whether to return the stored outcome or apply it
// once if the prior command never reached the Raft order.
func (executor *ReplicatedExecutor) DirectMutateRecovering(
	ctx context.Context,
	request ReplicatedDirectMutation,
) (ReplicatedDirectMutationResult, error) {
	return executor.directMutate(ctx, request, true)
}

func (executor *ReplicatedExecutor) directMutate(
	ctx context.Context,
	request ReplicatedDirectMutation,
	priorUnknown bool,
) (ReplicatedDirectMutationResult, error) {
	ws := directMutationWorkspacePool.Get()
	command, control, err := appendReplicatedDirectMutationCommandPrepared(ws.cmdBuf[:0], &ws.encode, request)
	ws.cmdBuf = command
	defer directMutationWorkspacePool.Put(ws)
	if err != nil {
		return ReplicatedDirectMutationResult{}, err
	}
	// When priorUnknown is true, this is intentionally not RetryUnknown: the
	// certified route fence may have advanced, so the newly encoded envelope is
	// not byte-identical. The durable logical command and request identity are
	// unchanged. completionBuf is safe to reuse because proposal.Completion is
	// consumed synchronously by durableDistributedCompletion below.
	proposal, err := executor.proposeWithCompletionBuf(
		ctx, request.Target.Route, command, nil, priorUnknown,
		serviceauthz.CapabilityDataWrite, replicatedUnknownCommandClone, &ws.completionBuf,
	)
	if err != nil {
		return ReplicatedDirectMutationResult{}, err
	}
	code, completion, err := durableDistributedCompletion(command, control, proposal.Completion)
	if err == nil && code == replicatedstate.ResultTransactionReclaimed {
		// The request's begin is below the group's reclaim floor, so the group
		// refused it and wrote nothing. The next request this process issues
		// begins at or above that floor.
		observeRequestReclaimFloor(completion.Timestamp.WallTime)
		result := ReplicatedDirectMutationResult{
			ID: control.ID, Applied: proposal.Outcome.CompletionAppliedSequence,
			Commit: proposal.State.Commit, Checkpoint: proposal.State.CheckpointApplied,
			ResultCode: code, Retries: proposal.Retries, ReclaimFloor: completion.Timestamp.WallTime,
		}
		if priorUnknown || proposal.Retries > 0 {
			// An earlier attempt of this request may have applied and had its
			// lane control reclaimed since: the outcome is unknown, and the
			// request must not be reissued under a new identity.
			return result, errors.Join(ErrReplicatedRequestReclaimed, ErrCommitOutcomeUnknown)
		}
		// The only attempt was refused: nothing applied, and the caller may
		// reissue the work under a new request ID.
		return result, errors.Join(ErrReplicatedRequestReclaimed, ErrReplicatedTransactionConflict)
	}
	revisionMatches := completion.Revision == request.Key.IssuerSequence
	if code == replicatedstate.ResultTransactionConflict {
		revisionMatches = completion.Revision >= request.Key.IssuerSequence
	}
	if err != nil || !completion.RevisionValid || !revisionMatches {
		return ReplicatedDirectMutationResult{}, errors.Join(err, ErrReplicatedTransaction)
	}
	result := ReplicatedDirectMutationResult{
		ID: control.ID, Applied: proposal.Outcome.CompletionAppliedSequence,
		Commit: proposal.State.Commit, Checkpoint: proposal.State.CheckpointApplied,
		Committed:  code == replicatedstate.ResultApplied,
		ResultCode: code,
		Refusal:    proposal.Refusal,
		HasRefusal: proposal.HasRefusal,
		ReturnDocs: proposal.ReturnDocs,
		Retries:    proposal.Retries,
		Duplicate:  proposal.Outcome.AppliedIndex != proposal.Outcome.CompletionAppliedSequence,
	}
	if result.Committed {
		if !completion.AffectedRowsValid || completion.AffectedRows < 0 {
			return ReplicatedDirectMutationResult{}, ErrReplicatedTransaction
		}
		result.AffectedRows = completion.AffectedRows
		return result, nil
	}
	if code != replicatedstate.ResultIndexConflict && code != replicatedstate.ResultWrongShard &&
		code != replicatedstate.ResultIntentBusy && code != replicatedstate.ResultTransactionConflict &&
		!replicatedstate.ResultDataRefusal(code) {
		return ReplicatedDirectMutationResult{}, ErrReplicatedTransaction
	}
	return result, ErrReplicatedTransactionConflict
}

// decodeReturnDocsInto appends borrowed doc slices from a validated ReturnDocs
// frame into dst with zero allocations when cap(dst) suffices.
func decodeReturnDocsInto(dst [][]byte, frame []byte) ([][]byte, bool) {
	ok := raftmodel.ForEachReturnDoc(frame, func(_ uint16, _ uint32, doc []byte) bool {
		dst = append(dst, doc)
		return true
	})
	return dst, ok
}

func appendReplicatedDirectMutationCommand(
	dst []byte,
	request ReplicatedDirectMutation,
) ([]byte, distributedtxn.ReplicatedCommand, error) {
	ws := directMutationWorkspacePool.Get()
	out, control, err := appendReplicatedDirectMutationCommandPrepared(dst, &ws.encode, request)
	directMutationWorkspacePool.Put(ws)
	return out, control, err
}

// appendReplicatedDirectMutationCommandPrepared encodes one direct mutation
// using caller-owned output and fixed control storage. A warmed workspace and
// enough capacity in dst make the successful path allocation-free.
func appendReplicatedDirectMutationCommandPrepared(
	dst []byte,
	workspace *directMutationEncodeWorkspace,
	request ReplicatedDirectMutation,
) ([]byte, distributedtxn.ReplicatedCommand, error) {
	target := request.Target
	if !request.Key.Valid() || request.Key.IssuerEpoch == 0 ||
		request.Key.IssuerSequence == 0 || request.Key.IssuerLane == (requestledger.IssuerLane{}) ||
		request.Key.Request.BeginWall() <= 0 ||
		request.RequestDigest == (replication.Digest{}) ||
		len(request.Tenant) == 0 || len(request.Tenant) > replication.MaxIdentityBytes ||
		requestledger.Digest(sha256.Sum256(request.Tenant)) != request.Key.TenantDigest ||
		!validReplicatedRoute(target.Route) ||
		!distributedtxn.ValidateIntentScopes(target.IntentScopes, target.BucketBits) ||
		len(target.Batches) == 0 {
		return dst, distributedtxn.ReplicatedCommand{}, ErrReplicatedTransaction
	}
	keyDigest, err := requestledger.KeyDigest(request.Key)
	if err != nil {
		return dst, distributedtxn.ReplicatedCommand{}, errors.Join(err, ErrReplicatedTransaction)
	}
	laneHome, err := requestledger.Home(request.Key)
	if err != nil {
		return dst, distributedtxn.ReplicatedCommand{}, errors.Join(err, ErrReplicatedTransaction)
	}
	var mutationDigest distributedtxn.Digest
	if workspace == nil {
		mutationDigest, err = replication.TransactionMutationDigest(target.Batches)
	} else {
		mutationDigest, err = workspace.digester.Digest(target.Batches)
	}
	if err != nil {
		return dst, distributedtxn.ReplicatedCommand{}, errors.Join(err, ErrReplicatedTransaction)
	}
	id := directMutationTransactionID(requestledger.Digest(laneHome))
	control := distributedtxn.ReplicatedCommand{
		Role:      distributedtxn.ReplicatedRoleTarget,
		Operation: distributedtxn.ReplicatedApplySingleTarget,
		ID:        id, ExpectedRevision: request.Key.IssuerSequence,
		// The begin was stamped into the request ID at first issue, so every
		// rebuild of this request carries the same begin.
		BeginWall:          request.Key.Request.BeginWall(),
		PayloadKind:        distributedtxn.ReplicatedPayloadTargetStage,
		ControllerEpoch:    request.Key.IssuerEpoch,
		ExecutionPinDigest: directMutationAuthorityDigest(requestledger.Digest(laneHome)),
		Target: distributedtxn.TransactionTargetStage{
			CoordinatorGroup:            distributedtxn.ID(target.Route.Group.GroupID),
			CoordinatorShardIncarnation: distributedtxn.ID(target.Route.Group.ShardIncarnation),
			CoordinatorAllocation:       target.Route.AllocationGeneration,
			BucketBits:                  target.BucketBits, IntentScopes: target.IntentScopes,
			MutationDigest: mutationDigest,
		},
	}
	var controlDst []byte
	if workspace != nil {
		controlDst = workspace.control[:0]
	}
	controlBytes, err := distributedtxn.AppendReplicatedCommand(controlDst, control)
	if err != nil {
		return dst, distributedtxn.ReplicatedCommand{}, fmt.Errorf("gateway: encode direct control: %w", errors.Join(err, ErrReplicatedTransaction))
	}
	outer := replicatedTransactionCommandHeader(
		target.Route, request.Tenant,
		durableRequestRetryHome(replication.Digest(keyDigest), id),
		replication.ID128(id), uint64(control.Role), request.Key.IssuerSequence,
	)
	outer.Kind = replication.CommandTransaction
	outer.AuthorityClass = replication.CommandAuthorityMembershipStableData
	outer.Transaction = controlBytes
	outer.Batches = target.Batches
	if workspace != nil {
		outer.Fingerprint = workspace.fingerprint(keyDigest, request.RequestDigest, controlBytes)
	} else {
		outer.Fingerprint = directMutationFingerprint(keyDigest, request.RequestDigest, controlBytes)
	}
	if workspace != nil {
		dst, _, err = replication.AppendCommandCompact(dst, outer, &workspace.compactEnc)
	} else {
		dst, err = replication.AppendCommand(dst, outer)
	}
	if err != nil {
		return dst, distributedtxn.ReplicatedCommand{}, fmt.Errorf("gateway: encode direct command: %w", errors.Join(err, ErrReplicatedTransaction))
	}
	return dst, control, nil
}

func directMutationTransactionID(key requestledger.Digest) distributedtxn.ID {
	var framed [len(directMutationIdentityDomain) + sha256.Size]byte
	at := copy(framed[:], directMutationIdentityDomain)
	copy(framed[at:], key[:])
	sum := sha256.Sum256(framed[:])
	var id distributedtxn.ID
	copy(id[:], sum[:])
	return id
}

func directMutationAuthorityDigest(
	lane requestledger.Digest,
) distributedtxn.Digest {
	var framed [len(directMutationAuthorityDomain) + sha256.Size]byte
	at := copy(framed[:], directMutationAuthorityDomain)
	copy(framed[at:], lane[:])
	return distributedtxn.Digest(sha256.Sum256(framed[:]))
}

func (workspace *directMutationEncodeWorkspace) fingerprint(
	key requestledger.Digest,
	request replication.Digest,
	control []byte,
) replication.Digest {
	if len(control) <= directMutationFingerprintStackBytes-directMutationFingerprintHeaderBytes {
		return directMutationFingerprintStack(key, request, control)
	}
	if workspace.fingerprintHasher == nil {
		workspace.fingerprintHasher = sha256.New()
	} else {
		workspace.fingerprintHasher.Reset()
	}
	at := copy(workspace.fingerprintHeader[:], directMutationFingerprintDomain)
	at += copy(workspace.fingerprintHeader[at:], key[:])
	copy(workspace.fingerprintHeader[at:], request[:])
	h := workspace.fingerprintHasher
	_, _ = h.Write(workspace.fingerprintHeader[:])
	_, _ = h.Write(control)
	h.Sum(workspace.fingerprintDigest[:0])
	return workspace.fingerprintDigest
}

func directMutationFingerprintStack(
	key requestledger.Digest,
	request replication.Digest,
	control []byte,
) replication.Digest {
	var framed [directMutationFingerprintStackBytes]byte
	at := copy(framed[:], directMutationFingerprintDomain)
	at += copy(framed[at:], key[:])
	at += copy(framed[at:], request[:])
	at += copy(framed[at:], control)
	return replication.Digest(sha256.Sum256(framed[:at]))
}

func directMutationFingerprint(
	key requestledger.Digest,
	request replication.Digest,
	control []byte,
) replication.Digest {
	if len(control) <= directMutationFingerprintStackBytes-directMutationFingerprintHeaderBytes {
		return directMutationFingerprintStack(key, request, control)
	}
	ws := requestDigestStreamPool.Get()
	h := ws.hasher
	h.Reset()
	at := copy(ws.buf[:], directMutationFingerprintDomain)
	at += copy(ws.buf[at:], key[:])
	at += copy(ws.buf[at:], request[:])
	_, _ = h.Write(ws.buf[:at])
	_, _ = h.Write(control)
	h.Sum(ws.digest[:0])
	digest := ws.digest
	h.Reset()
	requestDigestStreamPool.Put(ws)
	return digest
}
