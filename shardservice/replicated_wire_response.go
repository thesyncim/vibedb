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
func encodeReplicatedResponsePrefix(e *encbuf, response *ReplicatedResponse) {
	e.u8(replicatedWireVersion)
	e.u8(uint8(response.Kind))
	e.u8(uint8(response.Refusal))
	e.u8(uint8(response.Outcome.Code))
	if response.HasState {
		e.u8(1)
		encodeReplicatedMemberState(e, response.State)
	} else {
		e.u8(0)
	}
	e.u64(response.Outcome.AppliedIndex)
	e.u64(response.Outcome.CompletionAppliedSequence)
	e.fixed32(response.RequestDigest)
}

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
		encodeReplicatedResponsePrefix(&e, response)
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
		trailer := replicatedCompletionTrailer(response)
		totalLen := len(e.b) + len(payload) + len(trailer)
		if e.err != nil || totalLen-5 > maxFrameBody {
			releaseReplicatedBorrowedScratch(scratch, len(e.b))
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
			releaseReplicatedBorrowedScratch(scratch, len(e.b))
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
		releaseReplicatedBorrowedScratch(scratch, len(e.b))
		return err
	}
	bodyHint := replicatedReadResponseFixedBodyBytes + estimateShardResponseWireBytes(response.sqlResult)
	e := newFrameEncoder(f.arena, bodyHint)
	defer func() { f.arena = keepFrameArena(e.b) }()
	encodeReplicatedResponsePrefix(&e, response)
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

// appendEncodedShardResponseFrame encodes resp directly as one canonical
// tagResponse frame into e.b without an intermediate buffer.
func appendEncodedShardResponseFrame(e *encbuf, resp *ShardResponse) error {
	frameStart := len(e.b)
	e.b = append(e.b, tagResponse, 0, 0, 0, 0)
	if err := appendShardResponse(e, resp); err != nil {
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
	response.RequestDigest = d.fixed32()
	response.Completion = d.sliceClipped()
	response.Outcome.CompletionBytes = len(response.Completion)
	if isReplicatedReadResponseKind(response.Kind) {
		response.ReadApplied = d.u64()
		response.Value = d.sliceClipped()
	}
	if replicatedResponseCarriesIntentOwner(response) {
		response.IntentOwner = d.fixed16()
	}
	if replicatedResponseCarriesLockHolder(response) {
		response.LockHolderTag = d.u64()
	}
	if response.Kind == ReplicatedCompletion && len(d.b) > 0 {
		trailer := d.b[:len(d.b):len(d.b)]
		d.b = d.b[len(d.b):]
		assignReplicatedCompletionTrailer(response, trailer)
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

func decodeU16(d *deccur) uint16 {
	if len(d.b) < 2 {
		d.fail(errTruncated)
		return 0
	}
	v := binary.BigEndian.Uint16(d.b[:2])
	d.b = d.b[2:]
	return v
}

func decodeReplicatedTransactionRead(d *deccur) ReplicatedTransactionReadRequest {
	request := ReplicatedTransactionReadRequest{Kind: ReplicatedTransactionReadKind(d.u8())}
	request.ID = distributedtxn.ID(d.fixed16())
	request.MinimumApplied = d.u64()
	request.SegmentIndex = d.u32()
	request.MaxRows = decodeU16(d)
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
	e.fixed32(digest)
}

func decodeReplicatedDigest(d *deccur) [32]byte {
	return d.fixed32()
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
