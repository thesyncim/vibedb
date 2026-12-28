package shardservice

import (
	"encoding/binary"
	"io"
	"net"

	"github.com/thesyncim/vibedb/internal/replication"
)

// EncodeReplicatedMuxRequest encodes a full multiplexed request frame ('X')
// carrying streamID and an optional registerHandle (0 if not registering).
func (f *FrameEncoder) EncodeReplicatedMuxRequest(
	w io.Writer,
	streamID uint32,
	registerHandle uint32,
	request *ReplicatedRequest,
) error {
	if sw, ok := w.(*muxSliceWriter); ok {
		return sw.appendRequest(streamID, registerHandle, request)
	}
	if w == nil || streamID == 0 || !request.valid() {
		return ErrReplicatedWire
	}
	payload := request.payload()
	var scratch *replicatedBorrowedScratch
	var e encbuf
	if len(payload) != 0 {
		scratch = replicatedBorrowedScratchPool.Get()
		e = encbuf{b: scratch.bytes[:5]}
	} else {
		payloadHint := 16
		if request.Operation == ReplicatedMembership {
			payloadHint = 80
		}
		e = newFrameEncoder(f.arena, 260+payloadHint)
		defer func() {
			clear(e.b)
			f.arena = keepFrameArena(e.b)
		}()
	}
	e.muxRequestHeader(streamID, registerHandle, request, payload)
	var continuation encbuf
	if request.Continuation != nil {
		continuation.frontendContinuation(request.Continuation)
	}
	totalBody := len(e.b) + len(payload) + len(continuation.b) - 5
	if e.err != nil || continuation.err != nil || totalBody > maxFrameBody {
		scratch.release(len(e.b))
		return errFrameTooLarge
	}
	stampFrameLen(e.b, tagReplicatedMuxRequest, totalBody+5)
	if scratch == nil {
		if len(continuation.b) != 0 {
			e.b = append(e.b, continuation.b...)
		}
		return writeFullChecked(w, e.b)
	}
	if len(e.b)+len(payload)+len(continuation.b) <= replicatedBorrowedCoalesceBytes {
		e.b = append(e.b, payload...)
		e.b = append(e.b, continuation.b...)
		err := writeFullChecked(w, e.b)
		scratch.release(len(e.b))
		return err
	}
	buffers := net.Buffers{e.b}
	if len(payload) != 0 {
		buffers = append(buffers, payload)
	}
	if len(continuation.b) != 0 {
		buffers = append(buffers, continuation.b)
	}
	err := writeBuffersChecked(w, buffers, len(e.b)+len(payload)+len(continuation.b))
	scratch.release(len(e.b))
	return err
}

// EncodeReplicatedMuxCompactRequest encodes a compact multiplexed request frame
// ('C') referencing a previously registered session-bound routeHandle.
func (f *FrameEncoder) EncodeReplicatedMuxCompactRequest(
	w io.Writer,
	streamID uint32,
	routeHandle uint32,
	request *ReplicatedRequest,
) error {
	if sw, ok := w.(*muxSliceWriter); ok {
		return sw.appendCompactRequest(streamID, routeHandle, request)
	}
	if w == nil || streamID == 0 || routeHandle == 0 || !request.canUseRouteHandle() || !request.valid() {
		return ErrReplicatedWire
	}
	payload := request.payload()
	e := newFrameEncoder(f.arena, 48+min(len(payload), replicatedBorrowedCoalesceBytes))
	defer func() {
		clear(e.b)
		f.arena = keepFrameArena(e.b)
	}()
	if !e.muxCompactRequestHeader(streamID, routeHandle, request, payload) {
		return ErrReplicatedWire
	}
	totalBody := len(e.b) + len(payload) - 5
	if e.err != nil || totalBody > maxFrameBody {
		return errFrameTooLarge
	}
	stampFrameLen(e.b, tagReplicatedMuxCompact, totalBody+5)
	if len(payload) == 0 {
		return writeFullChecked(w, e.b)
	}
	if len(e.b)+len(payload) <= replicatedBorrowedCoalesceBytes {
		e.b = append(e.b, payload...)
		return writeFullChecked(w, e.b)
	}
	return writeBuffersChecked(w, net.Buffers{e.b, payload}, len(e.b)+len(payload))
}

// EncodeReplicatedMuxResponse encodes a full multiplexed response frame ('Y').
// When status == muxStatusUnknownRouteHandle, response may be nil.
func (f *FrameEncoder) EncodeReplicatedMuxResponse(
	w io.Writer,
	streamID uint32,
	status uint8,
	flags uint8,
	response *ReplicatedResponse,
) error {
	if sw, ok := w.(*muxSliceWriter); ok {
		return sw.appendResponse(streamID, status, flags, response)
	}
	if w == nil || streamID == 0 {
		return ErrReplicatedWire
	}
	if status == muxStatusUnknownRouteHandle {
		e := newFrameEncoder(f.arena, muxResponseHeaderBytes)
		defer func() { f.arena = keepFrameArena(e.b) }()
		e.u8(replicatedWireVersion)
		e.u32(streamID)
		e.u8(status)
		e.u8(flags)
		return writeEncodedFrame(w, tagReplicatedMuxResponse, e.b)
	}
	if status != muxStatusOK || !response.valid() {
		return ErrReplicatedWire
	}
	isReadResponse := isReplicatedReadResponseKind(response.Kind)
	bodyHint := muxResponseHeaderBytes + replicatedResponseFixedBodyBytes + len(response.Completion)
	if isReadResponse {
		bodyHint = muxResponseHeaderBytes + replicatedReadResponseFixedBodyBytes + len(response.Value)
		if response.sqlResult != nil {
			bodyHint += response.sqlResult.estimatedWireBytes()
		}
	}
	e := newFrameEncoder(f.arena, bodyHint)
	defer func() { f.arena = keepFrameArena(e.b) }()
	if err := e.muxResponseBody(streamID, flags, response, isReadResponse); err != nil {
		return err
	}
	if e.err != nil {
		return e.err
	}
	return writeEncodedFrame(w, tagReplicatedMuxResponse, e.b)
}

// EncodeReplicatedMuxCompactResponse encodes a compact read response ('Z')
// omitting the 208-byte ReplicatedFence when response.State.Fence equals fence.
func (f *FrameEncoder) EncodeReplicatedMuxCompactResponse(
	w io.Writer,
	streamID uint32,
	flags uint8,
	fence ReplicatedFence,
	response *ReplicatedResponse,
) error {
	if sw, ok := w.(*muxSliceWriter); ok {
		return sw.appendCompactResponse(streamID, flags, fence, response)
	}
	if w == nil || streamID == 0 || !response.canEncodeCompact(fence) || !response.valid() {
		return ErrReplicatedWire
	}
	customLeader := response.State.LeaderID != fence.MemberID
	if customLeader {
		flags |= muxFlagCustomLeader
	} else {
		flags &^= muxFlagCustomLeader
	}
	bodyHint := 48 + len(response.Value)
	if response.sqlResult != nil {
		bodyHint += response.sqlResult.estimatedWireBytes()
	}
	e := newFrameEncoder(f.arena, bodyHint)
	defer func() { f.arena = keepFrameArena(e.b) }()
	if err := e.muxCompactResponseBody(streamID, flags, response, customLeader); err != nil {
		return err
	}
	if e.err != nil {
		return e.err
	}
	return writeEncodedFrame(w, tagReplicatedMuxCompactResp, e.b)
}

func isReplicatedReadResponseKind(kind ReplicatedResponseKind) bool {
	return kind == ReplicatedReadFound || kind == ReplicatedReadMissing ||
		kind == ReplicatedReadBatchResult || kind == ReplicatedQueryResult ||
		kind == ReplicatedTransactionReadResult ||
		kind == ReplicatedRequestLedgerReadResult ||
		kind == ReplicatedExecutionPinReadResult || kind == ReplicatedRouteGateReadResult ||
		kind == ReplicatedReadBarrierResult ||
		kind == ReplicatedExecutionPinScanResult || kind == ReplicatedOpenRequestScanResult ||
		kind == ReplicatedRowLockResult
}

type decodedMuxRequest struct {
	streamID       uint32
	routeHandle    uint32 // nonzero for compact request
	registerHandle uint32 // nonzero for full request asking to register
	unknownHandle  bool   // true when compact request referenced unknown handle
	// frameBudget is true when the frame budget could not hold the body: it
	// was discarded unparsed and streamID must get ReplicatedRefusalFrameBudget.
	frameBudget bool
	request     *ReplicatedRequest
}

// decodeReplicatedMuxRequestInto reads and decodes one multiplexed request
// frame ('X' or 'C') using scratch. When unknownHandle is true, the caller must
// fail closed by returning muxStatusUnknownRouteHandle for streamID without
// executing any operation.
func decodeReplicatedMuxRequestInto(
	r io.Reader,
	budget *replicatedFrameByteBudget,
	routes *serverRouteTable,
	scratch []byte,
	reuseReadBuf bool,
) (decoded decodedMuxRequest, body []byte, fromScratch bool, charged int64, err error) {
	var header [5]byte
	return decodeReplicatedMuxRequestIntoReuse(r, budget, routes, scratch, reuseReadBuf, &header, nil)
}

func decodeReplicatedMuxRequestIntoReuse(
	r io.Reader,
	budget *replicatedFrameByteBudget,
	routes *serverRouteTable,
	scratch []byte,
	reuseReadBuf bool,
	header *[5]byte,
	dstReq *ReplicatedRequest,
) (decoded decodedMuxRequest, body []byte, fromScratch bool, charged int64, err error) {
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return decodedMuxRequest{}, nil, false, 0, err
	}
	tag := header[0]
	length := int32(binary.BigEndian.Uint32(header[1:]))
	if length < 4 {
		return decodedMuxRequest{}, nil, false, 0, errBadLength
	}
	size := int(length) - 4
	if tag != tagReplicatedMuxRequest && tag != tagReplicatedMuxCompact {
		return decodedMuxRequest{}, nil, false, 0, errBadTag
	}
	if size > maxFrameBody {
		return decodedMuxRequest{}, nil, false, 0, errFrameTooLarge
	}
	minSize := muxFullHeaderBytes
	if tag == tagReplicatedMuxCompact {
		minSize = muxCompactHeaderBytes
	}
	if size < minSize {
		return decodedMuxRequest{}, nil, false, 0, ErrReplicatedWire
	}
	charged = int64(size)
	if budget != nil && !budget.reserve(charged) {
		// Read only the version and stream ID, discard the rest unparsed, and
		// let the caller answer that stream with a typed refusal: the
		// connection stays in sync and usable.
		if _, err := io.ReadFull(r, header[:]); err != nil {
			return decodedMuxRequest{}, nil, false, 0, err
		}
		if _, err := io.CopyN(io.Discard, r, int64(size-len(header))); err != nil {
			return decodedMuxRequest{}, nil, false, 0, err
		}
		if header[0] != replicatedWireVersion {
			return decodedMuxRequest{}, nil, false, 0, errBadVersion
		}
		streamID := binary.BigEndian.Uint32(header[1:])
		if streamID == 0 {
			return decodedMuxRequest{}, nil, false, 0, ErrReplicatedWire
		}
		return decodedMuxRequest{streamID: streamID, frameBudget: true}, nil, false, 0, nil
	}
	body, fromScratch = allocReplicatedReadBody(scratch, size, reuseReadBuf)
	if _, err := io.ReadFull(r, body); err != nil {
		if fromScratch {
			clear(body)
		}
		if budget != nil {
			budget.release(charged)
		}
		return decodedMuxRequest{}, nil, false, 0, err
	}
	d := deccur{b: body}
	if d.u8() != replicatedWireVersion {
		if budget != nil {
			budget.release(charged)
		}
		return decodedMuxRequest{}, body, fromScratch, 0, errBadVersion
	}
	streamID := d.u32()
	if streamID == 0 {
		if budget != nil {
			budget.release(charged)
		}
		return decodedMuxRequest{}, body, fromScratch, 0, ErrReplicatedWire
	}
	if tag == tagReplicatedMuxCompact {
		handle := d.u32()
		if handle == 0 {
			if budget != nil {
				budget.release(charged)
			}
			return decodedMuxRequest{}, body, fromScratch, 0, ErrReplicatedWire
		}
		key, ok := routes.lookup(handle)
		if !ok {
			// Strictly fail closed: do not decode or execute. Keep streamID so
			// server can send an explicit muxStatusUnknownRouteHandle reply.
			return decodedMuxRequest{
				streamID:      streamID,
				routeHandle:   handle,
				unknownHandle: true,
			}, body, fromScratch, charged, nil
		}
		op := ReplicatedOperation(d.u8())
		req := dstReq
		if req == nil {
			req = &ReplicatedRequest{}
		} else {
			*req = ReplicatedRequest{}
		}
		req.Operation = op
		req.Authority = key.authority
		req.Capability = key.capability
		req.Fence = key.fence
		switch op {
		case ReplicatedReadLeader, ReplicatedReadFollower:
			req.Relation = replication.RelationID(d.u8())
			req.MinimumApplied = d.uvarint()
			maxVal := d.uvarint()
			if maxVal > replication.MaxMutationValueBytes {
				d.fail(ErrReplicatedWire)
			}
			req.MaxValueBytes = uint32(maxVal)
			req.Key = d.uvarintSlice(replication.MaxMutationKeyBytes)
		case ReplicatedReadBatchLeader:
			req.MinimumApplied = d.uvarint()
			maxVal := d.uvarint()
			if maxVal > maxFrameBody {
				d.fail(ErrReplicatedWire)
			}
			req.MaxValueBytes = uint32(maxVal)
			req.BatchRead = d.uvarintSlice(maxFrameBody)
		case ReplicatedQueryLeader:
			maxVal := d.uvarint()
			if maxVal > MaxReplicatedSQLResultBytes {
				d.fail(ErrReplicatedWire)
			}
			req.MaxValueBytes = uint32(maxVal)
			req.Query = d.uvarintSlice(MaxReplicatedSQLRequestBytes)
		case ReplicatedPropose:
			req.Command = d.uvarintSlice(replication.MaxCommandBytes)
		case ReplicatedRouteGateRead:
			req.MinimumApplied = d.uvarint()
		case ReplicatedRowLock:
			req.RowLock = d.uvarintSlice(MaxReplicatedRowLockRequestBytes)
		default:
			d.fail(ErrReplicatedWire)
		}
		if err := d.finishReplicatedRequest(req, reuseReadBuf); err != nil {
			if budget != nil {
				budget.release(charged)
			}
			return decodedMuxRequest{}, body, fromScratch, 0, err
		}
		return decodedMuxRequest{
			streamID:    streamID,
			routeHandle: handle,
			request:     req,
		}, body, fromScratch, charged, nil
	}

	// Full multiplexed request ('X').
	regHandle := d.u32()
	req := dstReq
	if req == nil {
		req = &ReplicatedRequest{}
	} else {
		*req = ReplicatedRequest{}
	}
	req.Operation = ReplicatedOperation(d.u8())
	d.replicatedRequestFields(req)
	if err := d.finishReplicatedRequest(req, reuseReadBuf); err != nil {
		if budget != nil {
			budget.release(charged)
		}
		return decodedMuxRequest{}, body, fromScratch, 0, err
	}
	return decodedMuxRequest{
		streamID:       streamID,
		registerHandle: regHandle,
		request:        req,
	}, body, fromScratch, charged, nil
}

func decodeReplicatedMuxResponsePayloadInto(
	body []byte,
	response *ReplicatedResponse,
	detachPayloads bool,
) (status uint8, flags uint8, hasResp bool, err error) {
	d := deccur{b: body}
	status = d.u8()
	flags = d.u8()
	if status == muxStatusUnknownRouteHandle {
		if err := d.end(); err != nil {
			return 0, 0, false, err
		}
		return status, flags, false, nil
	}
	if status != muxStatusOK {
		return 0, 0, false, ErrReplicatedWire
	}
	if err := d.replicatedResponse(response, detachPayloads); err != nil {
		return 0, 0, false, err
	}
	// Empty slices must not keep the multiplexer's read buffer alive.
	if !detachPayloads {
		response.Completion = clipReplicatedPayload(response.Completion)
		response.Value = clipReplicatedPayload(response.Value)
	}
	return status, flags, true, nil
}

// decodeReplicatedMuxCompactResponsePayload decodes a compact multiplexed read
// response ('Z') after the 5-byte (version+streamID) prefix and reconstructs
// the exact canonical ReplicatedResponse using the slot's known fence.
func decodeReplicatedMuxCompactResponsePayload(
	body []byte,
	fence ReplicatedFence,
	maxValueBytes int,
	detachPayloads bool,
) (flags uint8, resp *ReplicatedResponse, err error) {
	var dst ReplicatedResponse
	flags, err = decodeReplicatedMuxCompactResponsePayloadInto(body, fence, maxValueBytes, &dst, detachPayloads)
	if err != nil {
		return 0, nil, err
	}
	return flags, &dst, nil
}

func decodeReplicatedMuxCompactResponsePayloadInto(
	body []byte,
	fence ReplicatedFence,
	maxValueBytes int,
	response *ReplicatedResponse,
	detachPayloads bool,
) (flags uint8, err error) {
	d := deccur{b: body}
	flags = d.u8()
	kind := ReplicatedResponseKind(d.u8())
	leaderID := fence.MemberID
	if flags&muxFlagCustomLeader != 0 {
		leaderID = d.uvarint()
	}
	readApplied := d.uvarint()
	appliedDelta := d.uvarint()
	commitDelta := d.uvarint()
	checkpointDelta := d.uvarint()
	if d.why != nil {
		return 0, d.why
	}
	applied := readApplied + appliedDelta
	if applied < readApplied {
		return 0, ErrReplicatedWire
	}
	commit := applied + commitDelta
	if commit < applied {
		return 0, ErrReplicatedWire
	}
	if checkpointDelta > applied {
		return 0, ErrReplicatedWire
	}
	checkpointApplied := applied - checkpointDelta

	var value []byte
	if kind != ReplicatedReadMissing {
		value = d.uvarintSlice(maxValueBytes)
		if detachPayloads && len(value) != 0 {
			value = detachReplicatedPayload(value)
		} else {
			value = clipReplicatedPayload(value)
		}
	}
	if err := d.end(); err != nil {
		return 0, err
	}
	*response = ReplicatedResponse{
		Kind:     kind,
		HasState: true,
		State: ReplicatedMemberState{
			Fence:             fence,
			LeaderID:          leaderID,
			Commit:            commit,
			Applied:           applied,
			CheckpointApplied: checkpointApplied,
		},
		ReadApplied: readApplied,
		Value:       value,
	}
	if !response.valid() {
		return 0, ErrReplicatedWire
	}
	return flags, nil
}

// DecodeReplicatedMuxRequest decodes a single full multiplexed replicated
// request frame and returns its stream ID and request.
func DecodeReplicatedMuxRequest(r io.Reader) (uint32, *ReplicatedRequest, error) {
	var header [5]byte
	decoded, _, _, _, err := decodeReplicatedMuxRequestIntoReuse(r, nil, nil, nil, false, &header, nil)
	if err != nil {
		return 0, nil, err
	}
	if decoded.unknownHandle {
		return 0, nil, ErrReplicatedUnknownRouteHandle
	}
	if decoded.request == nil {
		return 0, nil, ErrReplicatedWire
	}
	return decoded.streamID, decoded.request, nil
}

// EncodeReplicatedMuxResponse encodes a single multiplexed replicated response
// frame with OK status and zero flags for the given stream ID.
func EncodeReplicatedMuxResponse(w io.Writer, streamID uint32, resp *ReplicatedResponse) error {
	var enc FrameEncoder
	return enc.EncodeReplicatedMuxResponse(w, streamID, muxStatusOK, 0, resp)
}
