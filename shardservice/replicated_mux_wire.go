package shardservice

import (
	"encoding/binary"
	"errors"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/raftserve"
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
