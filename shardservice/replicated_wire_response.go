package shardservice

import (
	"encoding/binary"
	"io"
	"net"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/routegate"
)

// EncodeReplicatedResponse emits one canonical native response frame.
func EncodeReplicatedResponse(w io.Writer, response *ReplicatedResponse) error {
	return (&FrameEncoder{}).EncodeReplicatedResponse(w, response)
}

func (e *encbuf) replicatedResponsePrefix(response *ReplicatedResponse) {
	e.u8(uint8(response.Kind))
	e.u8(uint8(response.Refusal))
	e.u8(uint8(response.Outcome.Code))
	if response.HasState {
		e.u8(1)
		e.memberState(response.State)
	} else {
		e.u8(0)
	}
	e.u64(response.Outcome.AppliedIndex)
	e.u64(response.Outcome.CompletionAppliedSequence)
	e.fixed32(response.RequestDigest)
}

// EncodeReplicatedResponse emits one canonical native response frame. When
// response.sqlResult is nil, small frames (<= replicatedBorrowedCoalesceBytes)
// coalesce into a pooled scratch buffer for a single Write, while large
// payloads (> replicatedBorrowedCoalesceBytes) scatter-write the fixed header
// and borrowed payload without allocating or copying megabytes. Any in-process
// semantic SQL result is encoded directly into the encoder's owned arena before
// a single Write.
func (f *FrameEncoder) EncodeReplicatedResponse(w io.Writer, response *ReplicatedResponse) error {
	if w == nil || !response.valid() {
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
		e.replicatedResponsePrefix(response)
		if isReadResponse {
			// A validated read has an empty completion.
			e.u32(0)
			e.u64(response.ReadApplied)
		}
		e.u32(uint32(len(payload)))
		// Refusals have no payload, so the owner follows its empty length.
		e.refusalHolder(response)
		trailer := response.completionTrailer()
		totalLen := len(e.b) + len(payload) + len(trailer)
		if e.err != nil || totalLen-5 > maxFrameBody {
			scratch.release(len(e.b))
			if e.err != nil {
				return e.err
			}
			return errFrameTooLarge
		}
		stampFrameLen(e.b, tagReplicatedResponse, totalLen)
		if totalLen <= replicatedBorrowedCoalesceBytes {
			e.b = append(e.b, payload...)
			e.b = append(e.b, trailer...)
			err := writeFullChecked(w, e.b)
			scratch.release(len(e.b))
			return err
		}
		var err error
		if _, isConn := w.(net.Conn); isConn {
			var bufsArr [3][]byte
			bufsArr[0] = e.b
			bufsArr[1] = payload
			count := 2
			if len(trailer) != 0 {
				bufsArr[2] = trailer
				count = 3
			}
			err = writeBuffersChecked(w, net.Buffers(bufsArr[:count]), totalLen)
		} else {
			if err = writeFullChecked(w, e.b); err == nil {
				if err = writeFullChecked(w, payload); err == nil && len(trailer) != 0 {
					err = writeFullChecked(w, trailer)
				}
			}
		}
		scratch.release(len(e.b))
		return err
	}
	bodyHint := replicatedReadResponseFixedBodyBytes + response.sqlResult.estimatedWireBytes()
	e := newFrameEncoder(f.arena, bodyHint)
	defer func() { f.arena = keepFrameArena(e.b) }()
	e.u8(replicatedWireVersion)
	e.replicatedResponsePrefix(response)
	e.bytes(response.Completion)
	if isReadResponse {
		e.u64(response.ReadApplied)
		if err := e.shardResponseValue(response.sqlResult); err != nil {
			return err
		}
	}
	if e.err != nil {
		return e.err
	}
	return writeEncodedFrame(w, tagReplicatedResponse, e.b)
}

func (e *encbuf) refusalHolder(response *ReplicatedResponse) {
	if response.carriesIntentOwner() {
		e.fixed16(response.IntentOwner)
	}
	if response.carriesLockHolder() {
		e.u64(response.LockHolderTag)
	}
}

// shardResponseValue writes the length-prefixed SQL frame in place while
// the caller still owns the reply lease.
func (e *encbuf) shardResponseValue(result *ShardResponse) error {
	lengthAt := len(e.b)
	e.u32(0)
	start := len(e.b)
	if err := e.shardResponseFrame(result); err != nil {
		return err
	}
	n := len(e.b) - start
	if n > maxFrameBody {
		return errFieldTooLarge
	}
	binary.BigEndian.PutUint32(e.b[lengthAt:lengthAt+4], uint32(n))
	return nil
}

func (resp *ShardResponse) estimatedWireBytes() int {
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
		return hint + int(resp.Rows.PayloadBytes())
	case ResponseRecords:
		hint := 16
		for i := range resp.Columns {
			hint += 8 + len(resp.Columns[i].Name)
		}
		for _, record := range resp.Records {
			for _, field := range record {
				hint += 5 + len(field.Bytes)
			}
		}
		return hint
	default:
		return 32 + len(resp.Exchange.Batch.Data)
	}
}

// shardResponseFrame encodes resp directly as one canonical
// tagResponse frame into e.b without an intermediate buffer.
func (e *encbuf) shardResponseFrame(resp *ShardResponse) error {
	frameStart := len(e.b)
	e.b = append(e.b, tagResponse, 0, 0, 0, 0)
	if err := e.shardResponse(resp); err != nil {
		return err
	}
	frameLen := len(e.b) - frameStart
	if frameLen-5 > maxFrameBody {
		return errFrameTooLarge
	}
	stampFrameLen(e.b[frameStart:], tagResponse, frameLen)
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
	response := new(ReplicatedResponse)
	if err := d.replicatedResponse(response, false); err != nil {
		return nil, err
	}
	return response, nil
}

// replicatedResponse decodes the common native and full multiplexed body.
// Multiplexed reads may need to outlive the reader's pooled frame.
func (d *deccur) replicatedResponse(response *ReplicatedResponse, detach bool) error {
	*response = ReplicatedResponse{
		Kind:    ReplicatedResponseKind(d.u8()),
		Refusal: ReplicatedRefusalCode(d.u8()),
	}
	response.Outcome.Code = raftserve.OutcomeCode(d.u8())
	stateMarker := d.u8()
	if stateMarker > 1 {
		return errBadPresence
	}
	response.HasState = stateMarker == 1
	if response.HasState {
		response.State = d.memberState()
	}
	response.Outcome.AppliedIndex = d.u64()
	response.Outcome.CompletionAppliedSequence = d.u64()
	response.RequestDigest = d.fixed32()
	response.Completion = d.sliceClipped()
	if detach {
		response.Completion = detachReplicatedPayload(response.Completion)
	}
	response.Outcome.CompletionBytes = len(response.Completion)
	if isReplicatedReadResponseKind(response.Kind) {
		response.ReadApplied = d.u64()
		response.Value = d.sliceClipped()
		if detach {
			response.Value = detachReplicatedPayload(response.Value)
		}
	}
	if response.carriesIntentOwner() {
		response.IntentOwner = d.fixed16()
	}
	if response.carriesLockHolder() {
		response.LockHolderTag = d.u64()
	}
	if response.Kind == ReplicatedCompletion && len(d.b) > 0 {
		trailer := d.b[:len(d.b):len(d.b)]
		if detach {
			trailer = detachReplicatedPayload(trailer)
		}
		d.b = d.b[len(d.b):]
		response.assignCompletionTrailer(trailer)
	}
	if err := d.end(); err != nil {
		return err
	}
	if !response.valid() {
		return ErrReplicatedWire
	}
	return nil
}

func (request *ReplicatedRequest) maxResponseBody() (int, error) {
	if !request.valid() {
		return 0, ErrReplicatedWire
	}
	return request.maxResponseBodyValidated()
}

func (request *ReplicatedRequest) maxResponseBodyValidated() (int, error) {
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
			replicatedstate.MaxCompletionEnvelopeBytes +
			max(replicatedstate.MaxMutationRefusalBytes, raftmodel.MaxNormalApplyReturnDocsBytes), nil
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

func (e *encbuf) transactionRead(
	request ReplicatedTransactionReadRequest,
) {
	e.u8(uint8(request.Kind))
	e.b = append(e.b, request.ID[:]...)
	e.u64(request.MinimumApplied)
	e.u32(request.SegmentIndex)
	e.u16(request.MaxRows)
	e.u32(request.MaxBytes)
}

func (d *deccur) transactionRead() ReplicatedTransactionReadRequest {
	request := ReplicatedTransactionReadRequest{Kind: ReplicatedTransactionReadKind(d.u8())}
	request.ID = distributedtxn.ID(d.fixed16())
	request.MinimumApplied = d.u64()
	request.SegmentIndex = d.u32()
	request.MaxRows = d.u16()
	request.MaxBytes = d.u32()
	return request
}

func (e *encbuf) requestLedgerRead(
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

func (d *deccur) requestLedgerRead() ReplicatedRequestLedgerReadRequest {
	request := ReplicatedRequestLedgerReadRequest{Key: d.requestKey()}
	request.ExpectedRangeIdentity = requestledger.Digest(d.fixed32())
	request.Kind = replicatedstate.RequestLedgerReadKind(d.u8())
	request.Ordinal = d.u64()
	request.ContentRoot = requestledger.Digest(d.fixed32())
	request.MinimumApplied = d.u64()
	request.MaxBytes = d.u32()
	return request
}

// requestKey consumes one canonical requestledger key. The
// state machine validates it; the codec only bounds and copies it.
func (d *deccur) requestKey() requestledger.RequestKey {
	if len(d.b) < requestledger.RequestKeyBytes {
		d.fail(errTruncated)
		return requestledger.RequestKey{}
	}
	key, _ := requestledger.OpenRequestKeyFields(d.b[:requestledger.RequestKeyBytes])
	d.b = d.b[requestledger.RequestKeyBytes:]
	return key
}

func (e *encbuf) executionPinRead(request ReplicatedExecutionPinReadRequest) {
	e.b = append(e.b, request.Pin[:]...)
	e.u64(request.MinimumApplied)
}

func (d *deccur) executionPinRead() ReplicatedExecutionPinReadRequest {
	return ReplicatedExecutionPinReadRequest{
		Pin: executionpin.PinID(d.fixed32()), MinimumApplied: d.u64(),
	}
}

func (e *encbuf) replicatedFence(fence ReplicatedFence) {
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
	e.fixed32(fence.Command.RelationManifestDigest)
	e.u64(fence.Command.RoutingVersion)
	e.u64(fence.Command.RouteGeneration)
	e.u64(fence.MemberID)
	e.fixed16(fence.StoreID)
	e.u64(fence.NodeIncarnation)
	e.u64(fence.Term)
}

func (d *deccur) replicatedFence() ReplicatedFence {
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
			SchemaGeneration: d.u64(), RelationManifestDigest: d.fixed32(),
			RoutingVersion: d.u64(), RouteGeneration: d.u64(),
		},
		MemberID: d.u64(), StoreID: d.fixed16(),
		NodeIncarnation: d.u64(), Term: d.u64(),
	}
}

// carriesIntentOwner reports whether response's grammar
// ends with the 16-byte intent owner.
func (response *ReplicatedResponse) carriesIntentOwner() bool {
	return response.Kind == ReplicatedRefusal && (response.Refusal == ReplicatedRefusalReadIntentActive ||
		response.carriesLockHolder())
}

// carriesLockHolder reports whether response's grammar
// ends with a row-lock holder: the 16-byte owner, then its 8-byte tag.
func (response *ReplicatedResponse) carriesLockHolder() bool {
	return response.Kind == ReplicatedRefusal && (response.Refusal == ReplicatedRefusalRowLocked ||
		response.Refusal == ReplicatedRefusalDeadlock)
}

func (e *encbuf) membership(request ReplicatedMembershipRequest) {
	e.u8(uint8(request.Kind))
	e.fixed16(request.TransitionID)
	e.u64(request.MetadataEpoch)
	e.u64(request.CatalogGeneration)
	e.u64(request.ExpectedReplicaSetVersion)
	e.u64(request.SourceMember)
	e.u64(request.TargetMember)
}

func (d *deccur) membership() ReplicatedMembershipRequest {
	return ReplicatedMembershipRequest{
		Kind: raftservice.MembershipKind(d.u8()), TransitionID: d.fixed16(),
		MetadataEpoch: d.u64(), CatalogGeneration: d.u64(),
		ExpectedReplicaSetVersion: d.u64(), SourceMember: d.u64(), TargetMember: d.u64(),
	}
}

func (e *encbuf) memberState(state ReplicatedMemberState) {
	e.replicatedFence(state.Fence)
	e.u64(state.LeaderID)
	e.u64(state.Commit)
	e.u64(state.Applied)
	e.u64(state.CheckpointApplied)
}

func (d *deccur) memberState() ReplicatedMemberState {
	return ReplicatedMemberState{
		Fence: d.replicatedFence(), LeaderID: d.u64(), Commit: d.u64(),
		Applied: d.u64(), CheckpointApplied: d.u64(),
	}
}
