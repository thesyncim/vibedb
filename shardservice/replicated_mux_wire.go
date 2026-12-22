package shardservice

import (
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

const (
	tagReplicatedMuxRequest     = 'X'
	tagReplicatedMuxCompact     = 'C'
	tagReplicatedMuxResponse    = 'Y'
	tagReplicatedMuxCompactResp = 'Z'

	muxStatusOK                 uint8 = 0
	muxStatusUnknownRouteHandle uint8 = 1

	muxFlagRouteRegistered uint8 = 1 << 0
	muxFlagRouteEvicted    uint8 = 1 << 1
	muxFlagCustomLeader    uint8 = 1 << 2

	// muxFullHeaderBytes is version(1) + streamID(4) + registerHandle(4).
	muxFullHeaderBytes = 9
	// muxCompactHeaderBytes is version(1) + streamID(4) + routeHandle(4) + operation(1).
	muxCompactHeaderBytes = 10
	// muxResponseHeaderBytes is version(1) + streamID(4) + status(1) + flags(1).
	muxResponseHeaderBytes = 7
	// muxCompactRespHeaderBytes is version(1) + streamID(4) + flags(1) + kind(1).
	muxCompactRespHeaderBytes = 7

	DefaultReplicatedMuxMaxInFlight     = 256
	MaxReplicatedMuxInFlight            = 4096
	DefaultReplicatedMuxMaxRouteHandles = 256
	MaxReplicatedMuxRouteHandles        = 4096
)

// ErrReplicatedUnknownRouteHandle is returned when a compact multiplexed
// request references a session-bound RouteHandle that is unknown or has been
// evicted on the server. Callers must treat this as strictly retryable with a
// full request and never assume execution occurred.
var ErrReplicatedUnknownRouteHandle = errors.New("shardservice: unknown or evicted replicated route handle")

// replicatedRouteKey is the exact comparable routing + authorization prefix
// interned into a session-bound uint32 RouteHandle. Every field is a fixed-size
// value type so map lookups allocate nothing.
type replicatedRouteKey struct {
	authority  serviceauthz.Authority
	capability serviceauthz.Capability
	fence      ReplicatedFence
}

func routeKeyFromRequest(req *ReplicatedRequest) replicatedRouteKey {
	return replicatedRouteKey{
		authority:  req.Authority,
		capability: req.Capability,
		fence:      req.Fence,
	}
}

func isReplicatedMuxRequestTag(tag byte) bool {
	return tag == tagReplicatedMuxRequest || tag == tagReplicatedMuxCompact
}

func canUseReplicatedRouteHandle(req *ReplicatedRequest) bool {
	if req == nil || req.Continuation != nil {
		return false
	}
	if !validReplicatedFence(req.Fence, true) {
		return false
	}
	switch req.Operation {
	case ReplicatedReadLeader, ReplicatedReadFollower,
		ReplicatedReadBatchLeader, ReplicatedQueryLeader,
		ReplicatedPropose, ReplicatedRouteGateRead, ReplicatedRowLock:
		return true
	default:
		return false
	}
}

func canEncodeReplicatedMuxCompactResponse(resp *ReplicatedResponse, fence ReplicatedFence) bool {
	if resp == nil || !resp.HasState {
		return false
	}
	if resp.Refusal != ReplicatedRefusalNone ||
		resp.Outcome != (raftserve.Outcome{}) ||
		resp.RequestDigest != ([32]byte{}) ||
		len(resp.Completion) != 0 {
		return false
	}
	if resp.State.Fence != fence {
		return false
	}
	switch resp.Kind {
	case ReplicatedReadFound, ReplicatedReadMissing,
		ReplicatedReadBatchResult, ReplicatedQueryResult,
		ReplicatedRouteGateReadResult:
		return true
	default:
		return false
	}
}

// serverRouteTable is a bounded, connection-local mapping from uint32
// RouteHandle to replicatedRouteKey. Reads are lock-free via a copy-on-write
// atomic snapshot; rare mutations (registration/eviction) serialize on mu.
type serverRouteTable struct {
	snap     atomic.Pointer[map[uint32]replicatedRouteKey]
	mu       sync.Mutex
	capacity int
	byHandle map[uint32]replicatedRouteKey
	order    []uint32
}

func newServerRouteTable(capacity int) *serverRouteTable {
	if capacity <= 0 {
		capacity = DefaultReplicatedMuxMaxRouteHandles
	}
	if capacity > MaxReplicatedMuxRouteHandles {
		capacity = MaxReplicatedMuxRouteHandles
	}
	t := &serverRouteTable{
		capacity: capacity,
		byHandle: make(map[uint32]replicatedRouteKey, min(capacity, 64)),
		order:    make([]uint32, 0, min(capacity, 64)),
	}
	empty := make(map[uint32]replicatedRouteKey)
	t.snap.Store(&empty)
	return t
}

func (t *serverRouteTable) publishLocked() {
	cp := make(map[uint32]replicatedRouteKey, len(t.byHandle))
	for k, v := range t.byHandle {
		cp[k] = v
	}
	t.snap.Store(&cp)
}

func (t *serverRouteTable) lookup(handle uint32) (replicatedRouteKey, bool) {
	if t == nil || handle == 0 {
		return replicatedRouteKey{}, false
	}
	m := t.snap.Load()
	if m == nil {
		return replicatedRouteKey{}, false
	}
	key, ok := (*m)[handle]
	return key, ok
}

func (t *serverRouteTable) register(handle uint32, key replicatedRouteKey) bool {
	if t == nil || handle == 0 {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if existing, ok := t.byHandle[handle]; ok {
		if existing == key {
			return true
		}
		t.byHandle[handle] = key
		t.publishLocked()
		return true
	}
	for len(t.byHandle) >= t.capacity && len(t.order) > 0 {
		oldest := t.order[0]
		copy(t.order, t.order[1:])
		t.order = t.order[:len(t.order)-1]
		delete(t.byHandle, oldest)
	}
	t.byHandle[handle] = key
	t.order = append(t.order, handle)
	t.publishLocked()
	return true
}

func (t *serverRouteTable) evict(handle uint32) {
	if t == nil || handle == 0 {
		return
	}
	t.mu.Lock()
	if _, ok := t.byHandle[handle]; ok {
		delete(t.byHandle, handle)
		for i, h := range t.order {
			if h == handle {
				copy(t.order[i:], t.order[i+1:])
				t.order = t.order[:len(t.order)-1]
				break
			}
		}
		t.publishLocked()
	}
	t.mu.Unlock()
}

func (e *encbuf) uvarint(v uint64) {
	e.b = binary.AppendUvarint(e.b, v)
}

func (d *deccur) uvarint() uint64 {
	if d.why != nil {
		return 0
	}
	v, n := binary.Uvarint(d.b)
	if n == 0 {
		d.fail(errTruncated)
		return 0
	}
	if n < 0 {
		d.fail(ErrReplicatedWire)
		return 0
	}
	d.b = d.b[n:]
	return v
}

func (d *deccur) uvarintSlice(maxLen int) []byte {
	n := d.uvarint()
	if d.why != nil {
		return nil
	}
	if n > uint64(maxLen) || n > uint64(len(d.b)) {
		d.fail(errTruncated)
		return nil
	}
	out := d.b[:n]
	d.b = d.b[n:]
	return out
}

func uvarintSize(v uint64) int {
	switch {
	case v < 1<<7:
		return 1
	case v < 1<<14:
		return 2
	case v < 1<<21:
		return 3
	case v < 1<<28:
		return 4
	default:
		return 5
	}
}

// appendReplicatedMuxRequestDirect appends a full multiplexed request frame ('X')
// directly into sw.buf in a single pass with zero intermediate copies or pool
// checkouts, enforcing sw.limit before growing sw.buf.
func appendReplicatedMuxRequestDirect(
	sw *muxSliceWriter,
	streamID uint32,
	registerHandle uint32,
	request *ReplicatedRequest,
) error {
	if sw == nil || streamID == 0 || !validReplicatedRequest(request) {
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
	contBytes := frontendContinuationTailBytes(request)
	// Upper bound check before touching sw.buf so an oversized frame under
	// backpressure never grows pending.buf.
	minFrameBytes := 5 + 250 + len(payload) + contBytes
	if sw.limit > 0 && minFrameBytes > sw.limit-len(sw.buf) {
		return ErrReplicatedMuxWriteBackpressure
	}
	frameStart := len(sw.buf)
	e := encbuf{b: append(sw.buf, tagReplicatedMuxRequest, 0, 0, 0, 0)}
	e.u8(replicatedWireVersion)
	e.u32(streamID)
	e.u32(registerHandle)
	e.u8(uint8(request.Operation))
	e.b = append(e.b, request.Authority.Node[:]...)
	e.u64(request.Authority.Generation)
	e.u64(uint64(request.Capability))
	encodeReplicatedFence(&e, request.Fence)
	switch request.Operation {
	case ReplicatedProbe, ReplicatedReadBarrier, ReplicatedReadBarrierStaleDemand:
	case ReplicatedPropose:
		e.u32(uint32(len(payload)))
	case ReplicatedMembership:
		e.u32(0)
		encodeReplicatedMembership(&e, request.Membership)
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
		e.u32(uint32(len(payload)))
	}
	totalFrame := (len(e.b) - frameStart) + len(payload) + contBytes
	totalBody := totalFrame - 5
	if e.err != nil || totalBody > maxFrameBody {
		clear(e.b[frameStart:])
		sw.buf = e.b[:frameStart]
		return errFrameTooLarge
	}
	if sw.limit > 0 && totalFrame > sw.limit-frameStart {
		clear(e.b[frameStart:])
		sw.buf = e.b[:frameStart]
		return ErrReplicatedMuxWriteBackpressure
	}
	if len(payload) != 0 {
		e.b = append(e.b, payload...)
	}
	if request.Continuation != nil {
		encodeFrontendContinuation(&e, request.Continuation)
	}
	if e.err != nil {
		clear(e.b[frameStart:])
		sw.buf = e.b[:frameStart]
		return errFrameTooLarge
	}
	binary.BigEndian.PutUint32(e.b[frameStart+1:frameStart+5], uint32(len(e.b)-frameStart-1))
	sw.buf = e.b
	return nil
}

// appendReplicatedMuxCompactRequestDirect appends a compact multiplexed request
// frame ('C') directly into sw.buf in a single pass.
func appendReplicatedMuxCompactRequestDirect(
	sw *muxSliceWriter,
	streamID uint32,
	routeHandle uint32,
	request *ReplicatedRequest,
) error {
	if sw == nil || streamID == 0 || routeHandle == 0 || !canUseReplicatedRouteHandle(request) || !validReplicatedRequest(request) {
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
	minFrameBytes := 5 + muxCompactHeaderBytes + len(payload)
	if sw.limit > 0 && minFrameBytes > sw.limit-len(sw.buf) {
		return ErrReplicatedMuxWriteBackpressure
	}
	frameStart := len(sw.buf)
	e := encbuf{b: append(sw.buf, tagReplicatedMuxCompact, 0, 0, 0, 0)}
	e.u8(replicatedWireVersion)
	e.u32(streamID)
	e.u32(routeHandle)
	e.u8(uint8(request.Operation))
	switch request.Operation {
	case ReplicatedReadLeader, ReplicatedReadFollower:
		e.u8(uint8(request.Relation))
		e.uvarint(request.MinimumApplied)
		e.uvarint(uint64(request.MaxValueBytes))
		e.uvarint(uint64(len(payload)))
	case ReplicatedReadBatchLeader:
		e.uvarint(request.MinimumApplied)
		e.uvarint(uint64(request.MaxValueBytes))
		e.uvarint(uint64(len(payload)))
	case ReplicatedQueryLeader:
		e.uvarint(uint64(request.MaxValueBytes))
		e.uvarint(uint64(len(payload)))
	case ReplicatedPropose:
		e.uvarint(uint64(len(payload)))
	case ReplicatedRouteGateRead:
		e.uvarint(request.MinimumApplied)
	case ReplicatedRowLock:
		e.uvarint(uint64(len(payload)))
	default:
		sw.buf = e.b[:frameStart]
		return ErrReplicatedWire
	}
	totalFrame := (len(e.b) - frameStart) + len(payload)
	totalBody := totalFrame - 5
	if e.err != nil || totalBody > maxFrameBody {
		clear(e.b[frameStart:])
		sw.buf = e.b[:frameStart]
		return errFrameTooLarge
	}
	if sw.limit > 0 && totalFrame > sw.limit-frameStart {
		clear(e.b[frameStart:])
		sw.buf = e.b[:frameStart]
		return ErrReplicatedMuxWriteBackpressure
	}
	if len(payload) != 0 {
		e.b = append(e.b, payload...)
	}
	binary.BigEndian.PutUint32(e.b[frameStart+1:frameStart+5], uint32(totalBody+4))
	sw.buf = e.b
	return nil
}

// appendReplicatedMuxResponseDirect appends a full multiplexed response frame ('Y')
// directly into sw.buf in a single pass with zero intermediate arena copies.
func appendReplicatedMuxResponseDirect(
	sw *muxSliceWriter,
	streamID uint32,
	status uint8,
	flags uint8,
	response *ReplicatedResponse,
) error {
	if sw == nil || streamID == 0 {
		return ErrReplicatedWire
	}
	frameStart := len(sw.buf)
	if status == muxStatusUnknownRouteHandle {
		const totalFrame = 5 + muxResponseHeaderBytes
		if sw.limit > 0 && totalFrame > sw.limit-frameStart {
			return ErrReplicatedMuxWriteBackpressure
		}
		e := encbuf{b: append(sw.buf, tagReplicatedMuxResponse, 0, 0, 0, 0)}
		e.u8(replicatedWireVersion)
		e.u32(streamID)
		e.u8(status)
		e.u8(flags)
		binary.BigEndian.PutUint32(e.b[frameStart+1:frameStart+5], uint32(totalFrame-1))
		sw.buf = e.b
		return nil
	}
	if status != muxStatusOK || !validReplicatedResponse(response) {
		return ErrReplicatedWire
	}
	isReadResponse := isReplicatedReadResponseKind(response.Kind)
	minFrameBytes := 5 + muxResponseHeaderBytes + 60 + len(response.Completion) + len(replicatedCompletionTrailer(response))
	if replicatedResponseCarriesIntentOwner(response) {
		minFrameBytes += replicatedIntentOwnerBytes
	}
	if replicatedResponseCarriesLockHolder(response) {
		minFrameBytes += 8
	}
	if response.HasState {
		minFrameBytes += 237
	}
	if isReadResponse {
		minFrameBytes += 12 + len(response.Value)
	}
	if sw.limit > 0 && minFrameBytes > sw.limit-frameStart {
		return ErrReplicatedMuxWriteBackpressure
	}
	e := encbuf{b: append(sw.buf, tagReplicatedMuxResponse, 0, 0, 0, 0)}
	e.u8(replicatedWireVersion)
	e.u32(streamID)
	e.u8(muxStatusOK)
	e.u8(flags)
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
		if response.sqlResult != nil {
			valueLenAt := len(e.b)
			e.u32(0)
			innerStart := len(e.b)
			if err := appendEncodedShardResponseFrame(&e, response.sqlResult); err != nil {
				clear(e.b[frameStart:])
				sw.buf = e.b[:frameStart]
				return err
			}
			innerLen := len(e.b) - innerStart
			if innerLen > maxFrameBody {
				clear(e.b[frameStart:])
				sw.buf = e.b[:frameStart]
				return errFieldTooLarge
			}
			binary.BigEndian.PutUint32(e.b[valueLenAt:valueLenAt+4], uint32(innerLen))
		} else {
			e.bytes(response.Value)
		}
	}
	if replicatedResponseCarriesIntentOwner(response) {
		e.b = append(e.b, response.IntentOwner[:]...)
	}
	if replicatedResponseCarriesLockHolder(response) {
		e.u64(response.LockHolderTag)
	}
	if trailer := replicatedCompletionTrailer(response); len(trailer) != 0 {
		e.b = append(e.b, trailer...)
	}
	totalFrame := len(e.b) - frameStart
	if e.err != nil || totalFrame < 5 || totalFrame-5 > maxFrameBody {
		err := e.err
		if err == nil {
			err = errFrameTooLarge
		}
		clear(e.b[frameStart:])
		sw.buf = e.b[:frameStart]
		return err
	}
	if sw.limit > 0 && totalFrame > sw.limit-frameStart {
		clear(e.b[frameStart:])
		sw.buf = e.b[:frameStart]
		return ErrReplicatedMuxWriteBackpressure
	}
	binary.BigEndian.PutUint32(e.b[frameStart+1:frameStart+5], uint32(totalFrame-1))
	sw.buf = e.b
	return nil
}

// appendReplicatedMuxCompactResponseDirect appends a compact read response ('Z')
// directly into sw.buf in a single pass with zero intermediate arena copies.
func appendReplicatedMuxCompactResponseDirect(
	sw *muxSliceWriter,
	streamID uint32,
	flags uint8,
	fence ReplicatedFence,
	response *ReplicatedResponse,
) error {
	if sw == nil || streamID == 0 || !canEncodeReplicatedMuxCompactResponse(response, fence) || !validReplicatedResponse(response) {
		return ErrReplicatedWire
	}
	customLeader := response.State.LeaderID != fence.MemberID
	if customLeader {
		flags |= muxFlagCustomLeader
	} else {
		flags &^= muxFlagCustomLeader
	}
	frameStart := len(sw.buf)
	minFrameBytes := 5 + muxCompactRespHeaderBytes + 4 + len(response.Value)
	if sw.limit > 0 && minFrameBytes > sw.limit-frameStart {
		return ErrReplicatedMuxWriteBackpressure
	}
	e := encbuf{b: append(sw.buf, tagReplicatedMuxCompactResp, 0, 0, 0, 0)}
	e.u8(replicatedWireVersion)
	e.u32(streamID)
	e.u8(flags)
	e.u8(uint8(response.Kind))
	if customLeader {
		e.uvarint(response.State.LeaderID)
	}
	e.uvarint(response.ReadApplied)
	e.uvarint(response.State.Applied - response.ReadApplied)
	e.uvarint(response.State.Commit - response.State.Applied)
	e.uvarint(response.State.Applied - response.State.CheckpointApplied)
	if response.Kind != ReplicatedReadMissing {
		if response.sqlResult != nil {
			est := estimateShardResponseWireBytes(response.sqlResult)
			predLen := uvarintSize(uint64(est))
			lenPos := len(e.b)
			for range predLen {
				e.b = append(e.b, 0)
			}
			innerStart := len(e.b)
			if err := appendEncodedShardResponseFrame(&e, response.sqlResult); err != nil {
				clear(e.b[frameStart:])
				sw.buf = e.b[:frameStart]
				return err
			}
			innerLen := len(e.b) - innerStart
			if innerLen > maxFrameBody {
				clear(e.b[frameStart:])
				sw.buf = e.b[:frameStart]
				return errFieldTooLarge
			}
			var lenBuf [binary.MaxVarintLen32]byte
			n := binary.PutUvarint(lenBuf[:], uint64(innerLen))
			if n == predLen {
				copy(e.b[lenPos:lenPos+n], lenBuf[:n])
			} else if n < predLen {
				copy(e.b[lenPos:lenPos+n], lenBuf[:n])
				copy(e.b[lenPos+n:], e.b[innerStart:])
				e.b = e.b[:len(e.b)-(predLen-n)]
			} else {
				diff := n - predLen
				for range diff {
					e.b = append(e.b, 0)
				}
				copy(e.b[lenPos+n:], e.b[innerStart:innerStart+innerLen])
				copy(e.b[lenPos:lenPos+n], lenBuf[:n])
			}
		} else {
			e.uvarint(uint64(len(response.Value)))
			e.b = append(e.b, response.Value...)
		}
	}
	totalFrame := len(e.b) - frameStart
	if e.err != nil || totalFrame < 5 || totalFrame-5 > maxFrameBody {
		err := e.err
		if err == nil {
			err = errFrameTooLarge
		}
		clear(e.b[frameStart:])
		sw.buf = e.b[:frameStart]
		return err
	}
	if sw.limit > 0 && totalFrame > sw.limit-frameStart {
		clear(e.b[frameStart:])
		sw.buf = e.b[:frameStart]
		return ErrReplicatedMuxWriteBackpressure
	}
	binary.BigEndian.PutUint32(e.b[frameStart+1:frameStart+5], uint32(totalFrame-1))
	sw.buf = e.b
	return nil
}

// EncodeReplicatedMuxRequest encodes a full multiplexed request frame ('X')
// carrying streamID and an optional registerHandle (0 if not registering).
func (f *FrameEncoder) EncodeReplicatedMuxRequest(
	w io.Writer,
	streamID uint32,
	registerHandle uint32,
	request *ReplicatedRequest,
) error {
	if sw, ok := w.(*muxSliceWriter); ok {
		return appendReplicatedMuxRequestDirect(sw, streamID, registerHandle, request)
	}
	if w == nil || streamID == 0 || !validReplicatedRequest(request) {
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
	e.u8(replicatedWireVersion)
	e.u32(streamID)
	e.u32(registerHandle)
	e.u8(uint8(request.Operation))
	e.b = append(e.b, request.Authority.Node[:]...)
	e.u64(request.Authority.Generation)
	e.u64(uint64(request.Capability))
	encodeReplicatedFence(&e, request.Fence)
	switch request.Operation {
	case ReplicatedProbe, ReplicatedReadBarrier, ReplicatedReadBarrierStaleDemand:
	case ReplicatedPropose:
		e.u32(uint32(len(payload)))
	case ReplicatedMembership:
		e.u32(0)
		encodeReplicatedMembership(&e, request.Membership)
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
		e.u32(uint32(len(payload)))
	}
	var continuation encbuf
	if request.Continuation != nil {
		encodeFrontendContinuation(&continuation, request.Continuation)
	}
	totalBody := len(e.b) + len(payload) + len(continuation.b) - 5
	if e.err != nil || continuation.err != nil || totalBody > maxFrameBody {
		releaseReplicatedBorrowedScratch(scratch, len(e.b))
		return errFrameTooLarge
	}
	e.b[0] = tagReplicatedMuxRequest
	binary.BigEndian.PutUint32(e.b[1:5], uint32(totalBody+4))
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

// EncodeReplicatedMuxCompactRequest encodes a compact multiplexed request frame
// ('C') referencing a previously registered session-bound routeHandle.
func (f *FrameEncoder) EncodeReplicatedMuxCompactRequest(
	w io.Writer,
	streamID uint32,
	routeHandle uint32,
	request *ReplicatedRequest,
) error {
	if sw, ok := w.(*muxSliceWriter); ok {
		return appendReplicatedMuxCompactRequestDirect(sw, streamID, routeHandle, request)
	}
	if w == nil || streamID == 0 || routeHandle == 0 || !canUseReplicatedRouteHandle(request) || !validReplicatedRequest(request) {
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
	// Use the encoder's owned arena for small frames (zero allocs, single Write),
	// falling back to scatter writev for large payloads.
	e := newFrameEncoder(f.arena, 48+min(len(payload), replicatedBorrowedCoalesceBytes))
	defer func() {
		clear(e.b)
		f.arena = keepFrameArena(e.b)
	}()
	e.u8(replicatedWireVersion)
	e.u32(streamID)
	e.u32(routeHandle)
	e.u8(uint8(request.Operation))
	switch request.Operation {
	case ReplicatedReadLeader, ReplicatedReadFollower:
		e.u8(uint8(request.Relation))
		e.uvarint(request.MinimumApplied)
		e.uvarint(uint64(request.MaxValueBytes))
		e.uvarint(uint64(len(payload)))
	case ReplicatedReadBatchLeader:
		e.uvarint(request.MinimumApplied)
		e.uvarint(uint64(request.MaxValueBytes))
		e.uvarint(uint64(len(payload)))
	case ReplicatedQueryLeader:
		e.uvarint(uint64(request.MaxValueBytes))
		e.uvarint(uint64(len(payload)))
	case ReplicatedPropose:
		e.uvarint(uint64(len(payload)))
	case ReplicatedRouteGateRead:
		e.uvarint(request.MinimumApplied)
	case ReplicatedRowLock:
		e.uvarint(uint64(len(payload)))
	default:
		return ErrReplicatedWire
	}
	totalBody := len(e.b) + len(payload) - 5
	if e.err != nil || totalBody > maxFrameBody {
		return errFrameTooLarge
	}
	e.b[0] = tagReplicatedMuxCompact
	binary.BigEndian.PutUint32(e.b[1:5], uint32(totalBody+4))
	if len(payload) == 0 {
		written, err := w.Write(e.b)
		if err == nil && written != len(e.b) {
			return io.ErrShortWrite
		}
		return err
	}
	if len(e.b)+len(payload) <= replicatedBorrowedCoalesceBytes {
		e.b = append(e.b, payload...)
		written, err := w.Write(e.b)
		if err == nil && written != len(e.b) {
			return io.ErrShortWrite
		}
		return err
	}
	buffers := net.Buffers{e.b, payload}
	written, err := buffers.WriteTo(w)
	if err == nil && written != int64(len(e.b)+len(payload)) {
		return io.ErrShortWrite
	}
	return err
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
		return appendReplicatedMuxResponseDirect(sw, streamID, status, flags, response)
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
	if status != muxStatusOK || !validReplicatedResponse(response) {
		return ErrReplicatedWire
	}
	isReadResponse := isReplicatedReadResponseKind(response.Kind)
	bodyHint := muxResponseHeaderBytes + replicatedResponseFixedBodyBytes + len(response.Completion)
	if isReadResponse {
		bodyHint = muxResponseHeaderBytes + replicatedReadResponseFixedBodyBytes + len(response.Value)
		if response.sqlResult != nil {
			bodyHint += estimateShardResponseWireBytes(response.sqlResult)
		}
	}
	e := newFrameEncoder(f.arena, bodyHint)
	defer func() { f.arena = keepFrameArena(e.b) }()
	e.u8(replicatedWireVersion)
	e.u32(streamID)
	e.u8(muxStatusOK)
	e.u8(flags)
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
		if response.sqlResult != nil {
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
		} else {
			e.bytes(response.Value)
		}
	}
	if replicatedResponseCarriesIntentOwner(response) {
		e.b = append(e.b, response.IntentOwner[:]...)
	}
	if replicatedResponseCarriesLockHolder(response) {
		e.u64(response.LockHolderTag)
	}
	if trailer := replicatedCompletionTrailer(response); len(trailer) != 0 {
		e.b = append(e.b, trailer...)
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
		return appendReplicatedMuxCompactResponseDirect(sw, streamID, flags, fence, response)
	}
	if w == nil || streamID == 0 || !canEncodeReplicatedMuxCompactResponse(response, fence) || !validReplicatedResponse(response) {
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
		bodyHint += estimateShardResponseWireBytes(response.sqlResult)
	}
	e := newFrameEncoder(f.arena, bodyHint)
	defer func() { f.arena = keepFrameArena(e.b) }()
	e.u8(replicatedWireVersion)
	e.u32(streamID)
	e.u8(flags)
	e.u8(uint8(response.Kind))
	if customLeader {
		e.uvarint(response.State.LeaderID)
	}
	e.uvarint(response.ReadApplied)
	e.uvarint(response.State.Applied - response.ReadApplied)
	e.uvarint(response.State.Commit - response.State.Applied)
	e.uvarint(response.State.Applied - response.State.CheckpointApplied)
	if response.Kind != ReplicatedReadMissing {
		if response.sqlResult != nil {
			// Reserve 5 bytes (max uvarint32 length) so we encode directly into
			// f.arena without an intermediate heap allocation, then compact.
			lenPos := len(e.b)
			e.b = append(e.b, 0, 0, 0, 0, 0)
			innerStart := len(e.b)
			if err := appendEncodedShardResponseFrame(&e, response.sqlResult); err != nil {
				return err
			}
			innerLen := len(e.b) - innerStart
			if innerLen > maxFrameBody {
				return errFieldTooLarge
			}
			var lenBuf [binary.MaxVarintLen32]byte
			n := binary.PutUvarint(lenBuf[:], uint64(innerLen))
			copy(e.b[lenPos:lenPos+n], lenBuf[:n])
			if n < 5 {
				copy(e.b[lenPos+n:], e.b[innerStart:])
				e.b = e.b[:len(e.b)-(5-n)]
			}
		} else {
			e.uvarint(uint64(len(response.Value)))
			e.b = append(e.b, response.Value...)
		}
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
		if err := d.end(); err != nil {
			if budget != nil {
				budget.release(charged)
			}
			return decodedMuxRequest{}, body, fromScratch, 0, err
		}
		req.Command = clipReplicatedPayload(req.Command)
		req.Key = clipReplicatedPayload(req.Key)
		req.BatchRead = clipReplicatedPayload(req.BatchRead)
		req.Query = clipReplicatedPayload(req.Query)
		req.RowLock = clipReplicatedPayload(req.RowLock)
		if !validReplicatedRequest(req) {
			if budget != nil {
				budget.release(charged)
			}
			return decodedMuxRequest{}, body, fromScratch, 0, ErrReplicatedWire
		}
		if reuseReadBuf && req.Operation == ReplicatedPropose && len(req.Command) != 0 {
			req.Command = detachReplicatedPayload(req.Command)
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
	req.Authority.Node = d.fixed16()
	req.Authority.Generation = d.u64()
	req.Capability = serviceauthz.Capability(d.u64())
	req.Fence = decodeReplicatedFence(&d)
	switch req.Operation {
	case ReplicatedPropose:
		req.Command = d.slice()
	case ReplicatedMembership:
		req.Command = d.slice()
		req.Membership = decodeReplicatedMembership(&d)
	case ReplicatedReadLeader, ReplicatedReadFollower:
		req.Relation = replication.RelationID(d.u8())
		req.MinimumApplied = d.u64()
		req.MaxValueBytes = d.u32()
		req.Key = d.slice()
	case ReplicatedReadBatchLeader:
		req.MinimumApplied = d.u64()
		req.MaxValueBytes = d.u32()
		req.BatchRead = d.slice()
	case ReplicatedQueryLeader:
		req.MaxValueBytes = d.u32()
		req.Query = d.slice()
	case ReplicatedTransactionRead:
		req.TransactionRead = decodeReplicatedTransactionRead(&d)
	case ReplicatedRequestLedgerRead:
		req.RequestLedgerRead = decodeReplicatedRequestLedgerRead(&d)
	case ReplicatedRouteGateRead:
		req.MinimumApplied = d.u64()
	case ReplicatedExecutionPinRead:
		req.ExecutionPinRead = decodeReplicatedExecutionPinRead(&d)
	case ReplicatedExecutionPinScan:
		req.ExecutionPinScan = decodeReplicatedExecutionPinScan(&d)
	case ReplicatedOpenRequestScan:
		req.OpenRequestScan = decodeReplicatedOpenRequestScan(&d)
	case ReplicatedRowLock:
		req.RowLock = d.slice()
	}
	if len(d.b) != 0 {
		if len(d.b) != continuationEnvelopeBytes {
			d.fail(ErrInvalidFrontendContinuationEnvelope)
		} else {
			req.Continuation = decodeFrontendContinuation(&d)
		}
	}
	if err := d.end(); err != nil {
		if budget != nil {
			budget.release(charged)
		}
		return decodedMuxRequest{}, body, fromScratch, 0, err
	}
	req.Command = clipReplicatedPayload(req.Command)
	req.Key = clipReplicatedPayload(req.Key)
	req.BatchRead = clipReplicatedPayload(req.BatchRead)
	req.Query = clipReplicatedPayload(req.Query)
	req.RowLock = clipReplicatedPayload(req.RowLock)
	if !validReplicatedRequest(req) {
		if budget != nil {
			budget.release(charged)
		}
		return decodedMuxRequest{}, body, fromScratch, 0, ErrReplicatedWire
	}
	if reuseReadBuf && req.Operation == ReplicatedPropose && len(req.Command) != 0 {
		req.Command = detachReplicatedPayload(req.Command)
	}
	return decodedMuxRequest{
		streamID:       streamID,
		registerHandle: regHandle,
		request:        req,
	}, body, fromScratch, charged, nil
}

// decodeReplicatedMuxResponsePayload decodes the payload of a full multiplexed
// response ('Y') after the 5-byte (version+streamID) prefix. If detachPayloads
// is true, non-empty Completion/Value slices are copied off body so body can be
// reused by the reader loop.
func decodeReplicatedMuxResponsePayload(
	body []byte,
	detachPayloads bool,
) (status uint8, flags uint8, resp *ReplicatedResponse, err error) {
	var dst ReplicatedResponse
	status, flags, ok, err := decodeReplicatedMuxResponsePayloadInto(body, &dst, detachPayloads)
	if err != nil || !ok {
		return status, flags, nil, err
	}
	return status, flags, &dst, nil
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
	*response = ReplicatedResponse{
		Kind:    ReplicatedResponseKind(d.u8()),
		Refusal: ReplicatedRefusalCode(d.u8()),
	}
	response.Outcome.Code = raftserve.OutcomeCode(d.u8())
	stateMarker := d.u8()
	if stateMarker > 1 {
		return 0, 0, false, errBadPresence
	}
	response.HasState = stateMarker == 1
	if response.HasState {
		response.State = decodeReplicatedMemberState(&d)
	}
	response.Outcome.AppliedIndex = d.u64()
	response.Outcome.CompletionAppliedSequence = d.u64()
	response.RequestDigest = decodeReplicatedDigest(&d)
	response.Completion = d.slice()
	if detachPayloads && len(response.Completion) != 0 {
		response.Completion = detachReplicatedPayload(response.Completion)
	} else {
		response.Completion = clipReplicatedPayload(response.Completion)
	}
	response.Outcome.CompletionBytes = len(response.Completion)
	if isReplicatedReadResponseKind(response.Kind) {
		response.ReadApplied = d.u64()
		response.Value = d.slice()
		if detachPayloads && len(response.Value) != 0 {
			response.Value = detachReplicatedPayload(response.Value)
		} else {
			response.Value = clipReplicatedPayload(response.Value)
		}
	}
	if replicatedResponseCarriesIntentOwner(response) {
		response.IntentOwner = d.fixed16()
	}
	if replicatedResponseCarriesLockHolder(response) {
		response.LockHolderTag = d.u64()
	}
	if response.Kind == ReplicatedCompletion && len(d.b) > 0 {
		var trailer []byte
		if detachPayloads {
			trailer = detachReplicatedPayload(d.b)
		} else {
			trailer = clipReplicatedPayload(d.b)
		}
		d.b = d.b[len(d.b):]
		assignReplicatedCompletionTrailer(response, trailer)
	}
	if err := d.end(); err != nil {
		return 0, 0, false, err
	}
	if !validReplicatedResponse(response) {
		return 0, 0, false, ErrReplicatedWire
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
	if !validReplicatedResponse(response) {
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
