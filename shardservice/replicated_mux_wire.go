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

func (req *ReplicatedRequest) routeKey() replicatedRouteKey {
	return replicatedRouteKey{
		authority:  req.Authority,
		capability: req.Capability,
		fence:      req.Fence,
	}
}

func isReplicatedMuxRequestTag(tag byte) bool {
	return tag == tagReplicatedMuxRequest || tag == tagReplicatedMuxCompact
}

func (req *ReplicatedRequest) canUseRouteHandle() bool {
	if req == nil || req.Continuation != nil {
		return false
	}
	if !req.Fence.valid() {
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

func (resp *ReplicatedResponse) canEncodeCompact(fence ReplicatedFence) bool {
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

// routeTableSlot is a pointer-free open-addressed entry in routeTableSnapshot.
// handle == 0 marks an empty slot.
type routeTableSlot struct {
	handle uint32
	key    replicatedRouteKey
}

// routeTableSnapshot is an immutable, pointer-free power-of-2 open-addressed
// snapshot of active RouteHandles for lock-free reads.
type routeTableSnapshot struct {
	slots []routeTableSlot
	mask  uint32
}

var emptyRouteTableSnapshot routeTableSnapshot

func buildRouteTableSnapshot(entries []routeTableSlot) *routeTableSnapshot {
	if len(entries) == 0 {
		return &emptyRouteTableSnapshot
	}
	size := uint32(8)
	for int(size)*3 < len(entries)*4 {
		size <<= 1
	}
	slots := make([]routeTableSlot, size)
	mask := size - 1
	for _, entry := range entries {
		idx := (entry.handle * 0x9e3779b1) & mask
		for slots[idx].handle != 0 {
			idx = (idx + 1) & mask
		}
		slots[idx] = entry
	}
	return &routeTableSnapshot{slots: slots, mask: mask}
}

// serverRouteTable is a bounded, connection-local mapping from uint32
// RouteHandle to replicatedRouteKey. Reads are lock-free via a copy-on-write
// atomic pointer-free open-addressed snapshot; rare mutations serialize on mu.
type serverRouteTable struct {
	snap     atomic.Pointer[routeTableSnapshot]
	mu       sync.Mutex
	capacity int
	entries  []routeTableSlot // insertion order (oldest at index 0)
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
		entries:  make([]routeTableSlot, 0, min(capacity, 64)),
	}
	t.snap.Store(&emptyRouteTableSnapshot)
	return t
}

func (t *serverRouteTable) publishLocked() {
	t.snap.Store(buildRouteTableSnapshot(t.entries))
}

func (t *serverRouteTable) lookup(handle uint32) (replicatedRouteKey, bool) {
	if t == nil || handle == 0 {
		return replicatedRouteKey{}, false
	}
	snap := t.snap.Load()
	if snap == nil || len(snap.slots) == 0 {
		return replicatedRouteKey{}, false
	}
	mask := snap.mask
	idx := (handle * 0x9e3779b1) & mask
	for {
		slot := snap.slots[idx]
		if slot.handle == handle {
			return slot.key, true
		}
		if slot.handle == 0 {
			return replicatedRouteKey{}, false
		}
		idx = (idx + 1) & mask
	}
}

func (t *serverRouteTable) register(handle uint32, key replicatedRouteKey) bool {
	if t == nil || handle == 0 {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for i := range t.entries {
		if t.entries[i].handle == handle {
			if t.entries[i].key == key {
				return true
			}
			t.entries[i].key = key
			t.publishLocked()
			return true
		}
	}
	for len(t.entries) >= t.capacity && len(t.entries) > 0 {
		copy(t.entries, t.entries[1:])
		t.entries = t.entries[:len(t.entries)-1]
	}
	t.entries = append(t.entries, routeTableSlot{handle: handle, key: key})
	t.publishLocked()
	return true
}

func (t *serverRouteTable) evict(handle uint32) {
	if t == nil || handle == 0 {
		return
	}
	t.mu.Lock()
	for i := range t.entries {
		if t.entries[i].handle == handle {
			copy(t.entries[i:], t.entries[i+1:])
			t.entries = t.entries[:len(t.entries)-1]
			t.publishLocked()
			break
		}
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

func (request *ReplicatedRequest) payload() []byte {
	switch request.Operation {
	case ReplicatedPropose:
		return request.Command
	case ReplicatedReadLeader, ReplicatedReadFollower:
		return request.Key
	case ReplicatedReadBatchLeader:
		return request.BatchRead
	case ReplicatedQueryLeader:
		return request.Query
	case ReplicatedRowLock:
		return request.RowLock
	default:
		return nil
	}
}

func (e *encbuf) muxRequestHeader(
	streamID uint32,
	registerHandle uint32,
	request *ReplicatedRequest,
	payload []byte,
) {
	e.u8(replicatedWireVersion)
	e.u32(streamID)
	e.u32(registerHandle)
	_ = e.replicatedRequestBody(request, payload)
}

func (e *encbuf) muxCompactRequestHeader(
	streamID uint32,
	routeHandle uint32,
	request *ReplicatedRequest,
	payload []byte,
) bool {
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
	case ReplicatedPropose, ReplicatedRowLock:
		e.uvarint(uint64(len(payload)))
	case ReplicatedRouteGateRead:
		e.uvarint(request.MinimumApplied)
	default:
		return false
	}
	return true
}

func (e *encbuf) muxResponseBody(
	streamID uint32,
	flags uint8,
	response *ReplicatedResponse,
	isReadResponse bool,
) error {
	e.u8(replicatedWireVersion)
	e.u32(streamID)
	e.u8(muxStatusOK)
	e.u8(flags)
	e.replicatedResponsePrefix(response)
	e.bytes(response.Completion)
	if isReadResponse {
		e.u64(response.ReadApplied)
		if response.sqlResult != nil {
			if err := e.shardResponseValue(response.sqlResult); err != nil {
				return err
			}
		} else {
			e.bytes(response.Value)
		}
	}
	e.refusalHolder(response)
	if trailer := response.completionTrailer(); len(trailer) != 0 {
		e.b = append(e.b, trailer...)
	}
	return nil
}

func (e *encbuf) muxCompactResponseBody(
	streamID uint32,
	flags uint8,
	response *ReplicatedResponse,
	customLeader bool,
) error {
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
	if response.Kind == ReplicatedReadMissing {
		return nil
	}
	if response.sqlResult == nil {
		e.uvarint(uint64(len(response.Value)))
		e.b = append(e.b, response.Value...)
		return nil
	}
	// Reserve 5 bytes (max uvarint32 length) so we encode directly without an
	// intermediate heap allocation, then compact in place.
	lenPos := len(e.b)
	e.b = append(e.b, 0, 0, 0, 0, 0)
	innerStart := len(e.b)
	if err := e.shardResponseFrame(response.sqlResult); err != nil {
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
	return nil
}

// appendRequest appends a full multiplexed request frame ('X')
// directly into sw.buf in a single pass with zero intermediate copies or pool
// checkouts, enforcing sw.limit before growing sw.buf.
func (sw *muxSliceWriter) appendRequest(
	streamID uint32,
	registerHandle uint32,
	request *ReplicatedRequest,
) error {
	if sw == nil || streamID == 0 || !request.valid() {
		return ErrReplicatedWire
	}
	payload := request.payload()
	contBytes := request.continuationTailBytes()
	minFrameBytes := 5 + 250 + len(payload) + contBytes
	if sw.limit > 0 && minFrameBytes > sw.limit-len(sw.buf) {
		return ErrReplicatedMuxWriteBackpressure
	}
	frameStart := len(sw.buf)
	e := encbuf{b: append(sw.buf, tagReplicatedMuxRequest, 0, 0, 0, 0)}
	e.muxRequestHeader(streamID, registerHandle, request, payload)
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
		e.frontendContinuation(request.Continuation)
	}
	if e.err != nil {
		clear(e.b[frameStart:])
		sw.buf = e.b[:frameStart]
		return errFrameTooLarge
	}
	stampFrameLen(e.b[frameStart:], tagReplicatedMuxRequest, len(e.b)-frameStart)
	sw.buf = e.b
	return nil
}

// appendCompactRequest appends a compact multiplexed request
// frame ('C') directly into sw.buf in a single pass.
func (sw *muxSliceWriter) appendCompactRequest(
	streamID uint32,
	routeHandle uint32,
	request *ReplicatedRequest,
) error {
	if sw == nil || streamID == 0 || routeHandle == 0 || !request.canUseRouteHandle() || !request.valid() {
		return ErrReplicatedWire
	}
	payload := request.payload()
	minFrameBytes := 5 + muxCompactHeaderBytes + len(payload)
	if sw.limit > 0 && minFrameBytes > sw.limit-len(sw.buf) {
		return ErrReplicatedMuxWriteBackpressure
	}
	frameStart := len(sw.buf)
	e := encbuf{b: append(sw.buf, tagReplicatedMuxCompact, 0, 0, 0, 0)}
	if !e.muxCompactRequestHeader(streamID, routeHandle, request, payload) {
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
	stampFrameLen(e.b[frameStart:], tagReplicatedMuxCompact, totalFrame)
	sw.buf = e.b
	return nil
}

// appendResponse appends a full multiplexed response frame ('Y')
// directly into sw.buf in a single pass with zero intermediate arena copies.
func (sw *muxSliceWriter) appendResponse(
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
		stampFrameLen(e.b[frameStart:], tagReplicatedMuxResponse, totalFrame)
		sw.buf = e.b
		return nil
	}
	if status != muxStatusOK || !response.valid() {
		return ErrReplicatedWire
	}
	isReadResponse := isReplicatedReadResponseKind(response.Kind)
	minFrameBytes := 5 + muxResponseHeaderBytes + 60 + len(response.Completion) + len(response.completionTrailer())
	if response.carriesIntentOwner() {
		minFrameBytes += replicatedIntentOwnerBytes
	}
	if response.carriesLockHolder() {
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
	err := e.muxResponseBody(streamID, flags, response, isReadResponse)
	return sw.finishResponse(&e, frameStart, tagReplicatedMuxResponse, err)
}

// appendCompactResponse appends a compact read response ('Z')
// directly into sw.buf in a single pass with zero intermediate arena copies.
func (sw *muxSliceWriter) appendCompactResponse(
	streamID uint32,
	flags uint8,
	fence ReplicatedFence,
	response *ReplicatedResponse,
) error {
	if sw == nil || streamID == 0 || !response.canEncodeCompact(fence) || !response.valid() {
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
	err := e.muxCompactResponseBody(streamID, flags, response, customLeader)
	return sw.finishResponse(&e, frameStart, tagReplicatedMuxCompactResp, err)
}

// finishResponse publishes the entire frame or scrubs just the failed append.
func (sw *muxSliceWriter) finishResponse(e *encbuf, start int, tag byte, err error) error {
	size := len(e.b) - start
	if err == nil {
		switch {
		case e.err != nil:
			err = e.err
		case size < 5 || size-5 > maxFrameBody:
			err = errFrameTooLarge
		case sw.limit > 0 && len(e.b) > sw.limit:
			err = ErrReplicatedMuxWriteBackpressure
		}
	}
	if err != nil {
		clear(e.b[start:])
		sw.buf = e.b[:start]
		return err
	}
	stampFrameLen(e.b[start:], tag, size)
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
		return sw.appendRequest(streamID, registerHandle, request)
	}
	if w == nil || streamID == 0 || !request.valid() {
		return ErrReplicatedWire
	}
	payload := request.payload()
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
