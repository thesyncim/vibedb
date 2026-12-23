// Package shardcontrol defines the authenticated, bounded control protocol
// used by the distributed split controller. It carries fixed binary identity
// and canonical vibejson payload bytes; remote diagnostic strings are absent.
package shardcontrol

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"slices"
	"sync"

	vibejson "github.com/thesyncim/vibejson"
)

var canonicalScratchPool = sync.Pool{New: func() any {
	b := make([]byte, 0, 1024)
	return &b
}}

var frameScratchPool = sync.Pool{New: func() any {
	b := make([]byte, 0, 1024)
	return &b
}}

var ErrWire = errors.New("shardcontrol: invalid control frame")

const (
	wireFormat             = 1
	frameHeaderBytes       = 8 + 4
	MaxPayloadBytes        = 1 << 20
	requestFixedBodyBytes  = 1 + 1 + 1 + 1 + 32 + 32 + 32 + 8*8 + 4
	responseFixedBodyBytes = 1 + 1 + 2 + 32 + 32 + 32 + 4
	maxFrameBodyBytes      = requestFixedBodyBytes + MaxPayloadBytes
)

var (
	requestMagic  = [8]byte{'V', 'B', 'S', 'P', 'L', 'I', 'T', 0}
	responseMagic = [8]byte{'V', 'B', 'S', 'D', 'O', 'N', 'E', 0}
)

// RequestDiscriminator identifies the split grammar on the shared mutually
// authenticated shard-control listener. It is part of every request frame so
// the mux can inspect and replay it without translating the signed byte stream.
func RequestDiscriminator() [8]byte { return requestMagic }

// Action is the closed split step set. Values intentionally equal the current
// splitcontroller ActionKind values, but the wire package remains independent.
type Action uint8

const (
	ActionAwaitSourceLeader Action = iota + 1
	ActionStartCapture
	ActionBuildArtifacts
	ActionStageChild
	ActionCatchUpTail
	ActionSealSource
	ActionCertifyCutover
	ActionActivateChild
	ActionCreateChildWAL
	ActionAdoptChildRuntime
	ActionAwaitChildReady
	ActionPublishCatalog
	ActionAwaitCatalogDrain
	ActionPruneRetained
	ActionComplete
	// ActionReconcileSplit asks the source controller host to reconstruct the
	// replicated plan and execute exactly one durable next step. It carries no
	// guessed data-plane fence; the host obtains and validates the coherent cut
	// before issuing an ordinary fenced per-action RPC.
	ActionReconcileSplit
)

// ResultCode is a closed result class. Accepted means the step's durable
// idempotency witness exists before response. Retry never proves execution.
type ResultCode uint8

const (
	ResultAccepted ResultCode = iota + 1
	ResultRetry
	ResultStaleFence
	ResultConflict
	ResultBound
	ResultUnauthorized
	// ResultNotLeader is a transient, non-journaled response emitted by the
	// authenticated server boundary. It is never a durable action result: the
	// same exact request may be retried at another replica.
	ResultNotLeader
)

// Retryable reports whether the same request may run again without
// changing its step identity. These replies never complete a durable intent.
func (code ResultCode) Retryable() bool {
	return code == ResultRetry || code == ResultNotLeader
}

// Fence binds the request to exact catalog and replicated-state authorities.
// Zero in any field is invalid; controllers cannot submit an unfenced action.
type Fence struct {
	CatalogGeneration uint64
	Allocation        uint64
	OwnershipEpoch    uint64
	SchemaGeneration  uint64
	RoutingVersion    uint64
	RouteGeneration   uint64
	ReplicaSetVersion uint64
	Applied           uint64
}

// Request carries one exact operation and step identity. PlanDigest binds the
// complete persisted split intent; Payload is canonical and capacity-clamped.
type Request struct {
	Action     Action
	Child      uint8
	Operation  [32]byte
	Step       [32]byte
	PlanDigest [32]byte
	Fence      Fence
	Payload    []byte
}

// Response repeats request identity so a late response cannot settle another
// step. ResultDigest binds the durable result witness and optional payload.
type Response struct {
	Code         ResultCode
	Operation    [32]byte
	Step         [32]byte
	ResultDigest [32]byte
	Payload      []byte
}

func validAction(action Action) bool {
	return action >= ActionAwaitSourceLeader && action <= ActionReconcileSplit
}

func validResult(code ResultCode) bool {
	return code >= ResultAccepted && code <= ResultNotLeader
}

func validFence(fence Fence) bool {
	return fence.CatalogGeneration != 0 && fence.Allocation != 0 &&
		fence.OwnershipEpoch != 0 && fence.SchemaGeneration != 0 &&
		fence.RoutingVersion != 0 && fence.RouteGeneration != 0 &&
		fence.ReplicaSetVersion != 0 && fence.Applied != 0
}

func canonicalPayload(payload []byte, allowEmpty bool) bool {
	if len(payload) == 0 {
		return allowEmpty
	}
	if len(payload) > MaxPayloadBytes || !vibejson.Valid(payload) {
		return false
	}
	if len(payload) <= 512 {
		var stack [512]byte
		canonical, err := vibejson.AppendCanonicalize(stack[:0], payload)
		return err == nil && bytes.Equal(canonical, payload)
	}
	bufPtr := canonicalScratchPool.Get().(*[]byte)
	buf := (*bufPtr)[:0]
	canonical, err := vibejson.AppendCanonicalize(buf, payload)
	ok := err == nil && bytes.Equal(canonical, payload)
	if cap(canonical) <= 64<<10 {
		*bufPtr = canonical[:0]
		canonicalScratchPool.Put(bufPtr)
	}
	return ok
}

func validRequest(request *Request) bool {
	if request == nil || !validAction(request.Action) || request.Operation == ([32]byte{}) ||
		request.Step == ([32]byte{}) || request.PlanDigest == ([32]byte{}) ||
		!canonicalPayload(request.Payload, false) {
		return false
	}
	if request.Action == ActionReconcileSplit {
		return request.Child == 0 && request.Fence == (Fence{})
	}
	return validFence(request.Fence)
}

func validResponse(response *Response) bool {
	return response != nil && validResult(response.Code) &&
		response.Operation != ([32]byte{}) && response.Step != ([32]byte{}) &&
		response.ResultDigest != ([32]byte{}) && canonicalPayload(response.Payload, true)
}

func AppendRequest(dst []byte, request *Request) ([]byte, error) {
	if !validRequest(request) {
		return dst, ErrWire
	}
	start := len(dst)
	need := frameHeaderBytes + requestFixedBodyBytes + len(request.Payload)
	dst = slices.Grow(dst, need)[:start+need]
	copy(dst[start:start+8], requestMagic[:])
	binary.LittleEndian.PutUint32(dst[start+8:start+frameHeaderBytes], uint32(requestFixedBodyBytes+len(request.Payload)))
	body := dst[start+frameHeaderBytes:]
	body[0], body[1], body[2], body[3] = wireFormat, byte(request.Action), request.Child, 0
	copy(body[4:36], request.Operation[:])
	copy(body[36:68], request.Step[:])
	copy(body[68:100], request.PlanDigest[:])
	putFence(body[100:164], request.Fence)
	binary.LittleEndian.PutUint32(body[164:168], uint32(len(request.Payload)))
	copy(body[168:], request.Payload)
	return dst, nil
}

func OpenRequest(frame []byte) (Request, error) {
	body, err := openFrame(frame, requestMagic, requestFixedBodyBytes)
	if err != nil || len(body) < requestFixedBodyBytes || body[0] != wireFormat || body[3] != 0 {
		return Request{}, ErrWire
	}
	payloadBytes := int(binary.LittleEndian.Uint32(body[164:168]))
	if payloadBytes == 0 || payloadBytes > MaxPayloadBytes || len(body) != requestFixedBodyBytes+payloadBytes {
		return Request{}, ErrWire
	}
	request := Request{Action: Action(body[1]), Child: body[2], Fence: openFence(body[100:164])}
	copy(request.Operation[:], body[4:36])
	copy(request.Step[:], body[36:68])
	copy(request.PlanDigest[:], body[68:100])
	request.Payload = body[168:len(body):len(body)]
	if !validRequest(&request) {
		return Request{}, ErrWire
	}
	return request, nil
}

func AppendResponse(dst []byte, response *Response) ([]byte, error) {
	if !validResponse(response) {
		return dst, ErrWire
	}
	start := len(dst)
	need := frameHeaderBytes + responseFixedBodyBytes + len(response.Payload)
	dst = slices.Grow(dst, need)[:start+need]
	copy(dst[start:start+8], responseMagic[:])
	binary.LittleEndian.PutUint32(dst[start+8:start+frameHeaderBytes], uint32(responseFixedBodyBytes+len(response.Payload)))
	body := dst[start+frameHeaderBytes:]
	body[0], body[1], body[2], body[3] = wireFormat, byte(response.Code), 0, 0
	copy(body[4:36], response.Operation[:])
	copy(body[36:68], response.Step[:])
	copy(body[68:100], response.ResultDigest[:])
	binary.LittleEndian.PutUint32(body[100:104], uint32(len(response.Payload)))
	copy(body[104:], response.Payload)
	return dst, nil
}

func OpenResponse(frame []byte) (Response, error) {
	body, err := openFrame(frame, responseMagic, responseFixedBodyBytes)
	if err != nil || len(body) < responseFixedBodyBytes || body[0] != wireFormat || body[2] != 0 || body[3] != 0 {
		return Response{}, ErrWire
	}
	payloadBytes := int(binary.LittleEndian.Uint32(body[100:104]))
	if payloadBytes > MaxPayloadBytes || len(body) != responseFixedBodyBytes+payloadBytes {
		return Response{}, ErrWire
	}
	response := Response{Code: ResultCode(body[1])}
	copy(response.Operation[:], body[4:36])
	copy(response.Step[:], body[36:68])
	copy(response.ResultDigest[:], body[68:100])
	response.Payload = body[104:len(body):len(body)]
	if !validResponse(&response) {
		return Response{}, ErrWire
	}
	return response, nil
}

func WriteRequest(writer io.Writer, request *Request) error {
	bufPtr := frameScratchPool.Get().(*[]byte)
	frame, err := AppendRequest((*bufPtr)[:0], request)
	if err == nil {
		err = writeFull(writer, frame)
	}
	if cap(frame) <= 64<<10 {
		*bufPtr = frame[:0]
		frameScratchPool.Put(bufPtr)
	}
	return err
}

func ReadRequest(reader io.Reader) (Request, error) {
	frame, err := readFrame(reader, requestMagic, requestFixedBodyBytes+MaxPayloadBytes)
	if err != nil {
		return Request{}, err
	}
	return OpenRequest(frame)
}

func WriteResponse(writer io.Writer, response *Response) error {
	bufPtr := frameScratchPool.Get().(*[]byte)
	frame, err := AppendResponse((*bufPtr)[:0], response)
	if err == nil {
		err = writeFull(writer, frame)
	}
	if cap(frame) <= 64<<10 {
		*bufPtr = frame[:0]
		frameScratchPool.Put(bufPtr)
	}
	return err
}

func ReadResponse(reader io.Reader) (Response, error) {
	frame, err := readFrame(reader, responseMagic, responseFixedBodyBytes+MaxPayloadBytes)
	if err != nil {
		return Response{}, err
	}
	return OpenResponse(frame)
}

func openFrame(frame []byte, magic [8]byte, minimum int) ([]byte, error) {
	if len(frame) < frameHeaderBytes || !bytes.Equal(frame[:8], magic[:]) {
		return nil, ErrWire
	}
	length := uint64(binary.LittleEndian.Uint32(frame[8:frameHeaderBytes]))
	if length < uint64(minimum) || length > uint64(maxFrameBodyBytes) || length != uint64(len(frame)-frameHeaderBytes) {
		return nil, ErrWire
	}
	return frame[frameHeaderBytes:len(frame):len(frame)], nil
}

func readFrame(reader io.Reader, magic [8]byte, maximum int) ([]byte, error) {
	if reader == nil {
		return nil, ErrWire
	}
	var header [frameHeaderBytes]byte
	if _, err := io.ReadFull(reader, header[:]); err != nil || !bytes.Equal(header[:8], magic[:]) {
		return nil, errors.Join(ErrWire, err)
	}
	length := uint64(binary.LittleEndian.Uint32(header[8:]))
	if length == 0 || length > uint64(maximum) {
		return nil, ErrWire
	}
	frame := make([]byte, frameHeaderBytes+int(length))
	copy(frame, header[:])
	if _, err := io.ReadFull(reader, frame[frameHeaderBytes:]); err != nil {
		return nil, errors.Join(ErrWire, err)
	}
	return frame, nil
}

func writeFull(writer io.Writer, frame []byte) error {
	if writer == nil {
		return ErrWire
	}
	for len(frame) != 0 {
		written, err := writer.Write(frame)
		if err != nil {
			return err
		}
		if written <= 0 || written > len(frame) {
			return ErrWire
		}
		frame = frame[written:]
	}
	return nil
}

func putFence(dst []byte, fence Fence) {
	values := [...]uint64{fence.CatalogGeneration, fence.Allocation, fence.OwnershipEpoch,
		fence.SchemaGeneration, fence.RoutingVersion, fence.RouteGeneration,
		fence.ReplicaSetVersion, fence.Applied}
	for index, value := range values {
		binary.LittleEndian.PutUint64(dst[index*8:], value)
	}
}

func openFence(src []byte) Fence {
	return Fence{
		CatalogGeneration: binary.LittleEndian.Uint64(src[0:8]),
		Allocation:        binary.LittleEndian.Uint64(src[8:16]),
		OwnershipEpoch:    binary.LittleEndian.Uint64(src[16:24]),
		SchemaGeneration:  binary.LittleEndian.Uint64(src[24:32]),
		RoutingVersion:    binary.LittleEndian.Uint64(src[32:40]),
		RouteGeneration:   binary.LittleEndian.Uint64(src[40:48]),
		ReplicaSetVersion: binary.LittleEndian.Uint64(src[48:56]),
		Applied:           binary.LittleEndian.Uint64(src[56:64]),
	}
}
