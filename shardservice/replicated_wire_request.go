package shardservice

import (
	"encoding/binary"
	"io"
	"net"
	"sync"

	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

func EncodeReplicatedRequest(w io.Writer, request *ReplicatedRequest) error {
	return (&FrameEncoder{}).EncodeReplicatedRequest(w, request)
}

func appendReplicatedRequestBody(e *encbuf, request *ReplicatedRequest, payload []byte) byte {
	e.u8(uint8(request.Operation))
	e.b = append(e.b, request.Authority.Node[:]...)
	e.u64(request.Authority.Generation)
	e.u64(uint64(request.Capability))
	encodeReplicatedFence(e, request.Fence)
	tag := byte(tagReplicatedRequest)
	switch request.Operation {
	case ReplicatedProbe, ReplicatedReadBarrier, ReplicatedReadBarrierStaleDemand:
	case ReplicatedPropose, ReplicatedRowLock:
		e.u32(uint32(len(payload)))
	case ReplicatedMembership:
		e.u32(0)
		encodeReplicatedMembership(e, request.Membership)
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
		encodeReplicatedTransactionRead(e, request.TransactionRead)
		tag = tagReplicatedTransactionRead
	case ReplicatedRequestLedgerRead:
		encodeReplicatedRequestLedgerRead(e, request.RequestLedgerRead)
		tag = tagReplicatedRequestLedgerRead
	case ReplicatedRouteGateRead:
		e.u64(request.MinimumApplied)
		tag = tagReplicatedRouteGateRead
	case ReplicatedExecutionPinRead:
		encodeReplicatedExecutionPinRead(e, request.ExecutionPinRead)
		tag = tagReplicatedExecutionPinRead
	case ReplicatedExecutionPinScan:
		encodeReplicatedExecutionPinScan(e, request.ExecutionPinScan)
		tag = tagReplicatedExecutionPinScan
	case ReplicatedOpenRequestScan:
		encodeReplicatedOpenRequestScan(e, request.OpenRequestScan)
		tag = tagReplicatedOpenRequestScan
	}
	return tag
}

// EncodeReplicatedRequest emits one canonical native request frame into the
// encoder's owned arena, retaining it for the next call.
func (f *FrameEncoder) EncodeReplicatedRequest(w io.Writer, request *ReplicatedRequest) error {
	if w == nil || !validReplicatedRequest(request) {
		return ErrReplicatedWire
	}
	payload := replicatedRequestPayload(request)
	payloadHint := len(payload) + 16
	if request.Operation == ReplicatedMembership {
		payloadHint += 65
	}
	e := newFrameEncoder(f.arena, payloadHint)
	defer func() { f.arena = keepFrameArena(e.b) }()
	e.u8(replicatedWireVersion)
	tag := appendReplicatedRequestBody(&e, request, payload)
	if len(payload) != 0 {
		if len(payload) > maxFrameBody {
			e.latchFieldTooLarge()
		} else {
			e.b = append(e.b, payload...)
		}
	}
	if request.Continuation != nil {
		encodeFrontendContinuation(&e, request.Continuation)
	}
	if e.err != nil {
		return e.err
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
	fc := frameSizeCounter{total: 242} // common prefix through the complete ServingFence
	add := fc.add
	addBytes := func(value []byte) error {
		return fc.add(4 + len(value))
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
	return fc.total + 5, nil
}

// ValidateReplicatedRequest exposes the exact native request grammar to
// transport-neutral callers without exposing the wire encoder's internals.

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
	payload := replicatedRequestPayload(request)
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
	tag := appendReplicatedRequestBody(&e, request, payload)
	continuationBytes := 0
	if request.Continuation != nil {
		continuationBytes = continuationEnvelopeBytes
	}
	if e.err != nil || len(e.b)+len(payload)+continuationBytes-5 > maxFrameBody {
		releaseReplicatedBorrowedScratch(scratch, len(e.b))
		return errFrameTooLarge
	}
	totalLen := len(e.b) + len(payload) + continuationBytes
	stampFrameLen(e.b, tag, totalLen)
	if scratch == nil {
		if request.Continuation != nil {
			encodeFrontendContinuation(&e, request.Continuation)
			if e.err != nil {
				return e.err
			}
		}
		return writeFullChecked(w, e.b)
	}
	if totalLen <= replicatedBorrowedCoalesceBytes {
		e.b = append(e.b, payload...)
		if request.Continuation != nil {
			encodeFrontendContinuation(&e, request.Continuation)
			if e.err != nil {
				releaseReplicatedBorrowedScratch(scratch, len(e.b))
				return e.err
			}
		}
		err := writeFullChecked(w, e.b)
		releaseReplicatedBorrowedScratch(scratch, len(e.b))
		return err
	}
	var bufsArr [3][]byte
	bufsArr[0] = e.b
	count := 1
	if len(payload) != 0 {
		bufsArr[count] = payload
		count++
	}
	if request.Continuation != nil {
		var continuation encbuf
		encodeFrontendContinuation(&continuation, request.Continuation)
		if continuation.err != nil {
			releaseReplicatedBorrowedScratch(scratch, len(e.b))
			return continuation.err
		}
		bufsArr[count] = continuation.b
		count++
	}
	err := writeBuffersChecked(w, net.Buffers(bufsArr[:count]), totalLen)
	releaseReplicatedBorrowedScratch(scratch, len(e.b))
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

func returnReplicatedReadScratch(bufPtr *[]byte, body []byte, fromScratch bool) {
	if fromScratch {
		clear(body)
	} else if len(body) > 0 && cap(body) <= replicatedReadScratchMaxPoolCap {
		clear(body)
		*bufPtr = body[:0]
	}
	replicatedReadScratchPool.Put(bufPtr)
}

// DecodeReplicatedRequest decodes and validates one bounded native request.
func DecodeReplicatedRequest(r io.Reader) (*ReplicatedRequest, error) {
	bufPtr := replicatedReadScratchPool.Get().(*[]byte)
	scratch := *bufPtr
	request, body, fromScratch, _, err := decodeReplicatedRequestInto(r, nil, scratch, false)
	if err != nil {
		returnReplicatedReadScratch(bufPtr, body, fromScratch)
		return nil, err
	}
	if len(replicatedRequestPayload(request)) == 0 {
		returnReplicatedReadScratch(bufPtr, body, fromScratch)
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
	request := new(ReplicatedRequest)
	body, fromScratch, charged, err := decodeReplicatedRequestIntoValue(r, budget, scratch, reuseReadBuf, request)
	if err != nil {
		return nil, body, fromScratch, 0, err
	}
	return request, body, fromScratch, charged, nil
}

func decodeReplicatedRequestIntoValue(
	r io.Reader,
	budget *replicatedFrameByteBudget,
	scratch []byte,
	reuseReadBuf bool,
	request *ReplicatedRequest,
) ([]byte, bool, int64, error) {
	body, fromScratch, charged, tag, err := readReplicatedRequestFrameInto(r, budget, scratch, reuseReadBuf)
	if err != nil {
		return nil, false, 0, err
	}
	d := deccur{b: body}
	if d.u8() != replicatedWireVersion {
		if budget != nil {
			budget.release(charged)
		}
		return body, fromScratch, 0, errBadVersion
	}
	*request = ReplicatedRequest{Operation: ReplicatedOperation(d.u8())}
	if !replicatedRequestTagMatches(request.Operation, tag) {
		if budget != nil {
			budget.release(charged)
		}
		return body, fromScratch, 0, ErrReplicatedWire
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
		return body, fromScratch, 0, err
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
		return body, fromScratch, 0, ErrReplicatedWire
	}
	if reuseReadBuf && request.Operation == ReplicatedPropose && len(request.Command) != 0 {
		// SubmitOwned transfers command ownership into Raft with cap == len, so
		// it must never alias a connection-reused read buffer.
		request.Command = detachReplicatedPayload(request.Command)
	}
	return body, fromScratch, charged, nil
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
