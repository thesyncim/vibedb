package shardservice

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

func readFollowerTestRequest(floor uint64) *ShardRequest {
	req := ownedRequest(`SELECT id FROM docs`)
	req.ExecutionMode = ExecutionReadOnly
	req.ReadPolicy = ReadFollower
	req.ReadAppliedFloor = floor
	req.MaxRows, req.MaxResultBytes = 10, 4096
	return req
}

// reframe restamps a hand-edited request frame's length prefix.
func reframe(frame []byte) []byte {
	binary.BigEndian.PutUint32(frame[1:5], uint32(len(frame)-1))
	return frame
}

// readPolicyOffset is the policy byte of an encoded request: frame header,
// version, three length-prefixed strings and three u64 ownership fields.
func readPolicyOffset(req *ShardRequest) int {
	return 5 + 1 + 4 + len(req.SQL) + 4 + len(req.Distribution) + 4 + len(req.Shard) + 3*8
}

func TestReadFollowerAppliedFloorWireRoundTripAndStrictDecode(t *testing.T) {
	strong := readFollowerTestRequest(0)
	strong.ReadPolicy = ReadStrong
	strongBytes, err := EncodeRequestBytes(strong)
	if err != nil {
		t.Fatal(err)
	}
	req := readFollowerTestRequest(0x0102030405060708)
	encoded, err := EncodeRequestBytes(req)
	if err != nil {
		t.Fatal(err)
	}
	if size, err := RequestFrameBytes(req); err != nil || size != len(encoded) {
		t.Fatalf("RequestFrameBytes=%d err=%v, encoded %d", size, err, len(encoded))
	}
	// The floor adds exactly one marker byte and one u64; the policy byte is
	// already part of the fixed prefix.
	if diff := len(encoded) - len(strongBytes); diff != 1+8 {
		t.Fatalf("floor overhead=%d, want 9", diff)
	}
	if encoded[readPolicyOffset(req)] != byte(ReadFollower) || byte(ReadFollower) != 3 {
		t.Fatalf("policy byte=%d, want the stable value 3", encoded[readPolicyOffset(req)])
	}
	tail := encoded[len(encoded)-9:]
	if tail[0] != readAppliedFloorMarker || binary.BigEndian.Uint64(tail[1:]) != req.ReadAppliedFloor {
		t.Fatalf("floor tail=%x", tail)
	}
	decoded, err := DecodeRequest(bytes.NewReader(encoded))
	if err != nil || decoded.ReadPolicy != ReadFollower || decoded.ReadAppliedFloor != req.ReadAppliedFloor {
		t.Fatalf("decoded=%+v err=%v", decoded, err)
	}
	again, err := EncodeRequestBytes(decoded)
	if err != nil || !bytes.Equal(again, encoded) {
		t.Fatalf("re-encode differs: err=%v", err)
	}
	if ReadFollower.String() != "Follower" || ReadPolicy(4).String() != "Invalid" {
		t.Fatalf("policy names %q/%q", ReadFollower.String(), ReadPolicy(4).String())
	}

	// The floor and the policy are bound in both directions, for encode
	// (ValidateRequest) and decode alike.
	for name, mutate := range map[string]func(*ShardRequest){
		"follower-without-floor": func(r *ShardRequest) { r.ReadAppliedFloor = 0 },
		"strong-with-floor":      func(r *ShardRequest) { r.ReadPolicy = ReadStrong },
		"session-with-floor":     func(r *ShardRequest) { r.ReadPolicy = ReadSession },
		"stale-with-floor":       func(r *ShardRequest) { r.ReadPolicy = ReadStale },
	} {
		candidate := readFollowerTestRequest(9)
		mutate(candidate)
		if err := ValidateRequest(candidate); !errors.Is(err, errBadReadAppliedFloor) {
			t.Fatalf("%s ValidateRequest=%v, want errBadReadAppliedFloor", name, err)
		}
		if _, err := EncodeRequestBytes(candidate); !errors.Is(err, errBadReadAppliedFloor) {
			t.Fatalf("%s encode=%v, want errBadReadAppliedFloor", name, err)
		}
	}

	missingFloor := reframe(bytes.Clone(encoded[:len(encoded)-9]))
	if _, err := DecodeRequest(bytes.NewReader(missingFloor)); !errors.Is(err, errBadReadAppliedFloor) {
		t.Fatalf("ReadFollower without floor decode=%v", err)
	}
	strayFloor := reframe(append(bytes.Clone(strongBytes), tail...))
	if _, err := DecodeRequest(bytes.NewReader(strayFloor)); !errors.Is(err, errBadReadAppliedFloor) {
		t.Fatalf("floor on ReadStrong decode=%v", err)
	}
	zeroFloor := bytes.Clone(encoded)
	clear(zeroFloor[len(zeroFloor)-8:])
	if _, err := DecodeRequest(bytes.NewReader(zeroFloor)); !errors.Is(err, errBadReadAppliedFloor) {
		t.Fatalf("encoded zero floor decode=%v", err)
	}
	truncated := reframe(bytes.Clone(encoded[:len(encoded)-3]))
	if _, err := DecodeRequest(bytes.NewReader(truncated)); err == nil {
		t.Fatal("truncated floor decoded")
	}
	unknownPolicy := bytes.Clone(encoded)
	unknownPolicy[readPolicyOffset(req)] = byte(ReadFollower) + 1
	if _, err := DecodeRequest(bytes.NewReader(unknownPolicy)); !errors.Is(err, errBadEnum) {
		t.Fatalf("unknown policy decode=%v, want errBadEnum", err)
	}
	// The replicated SQL envelope uses the same grammar.
	if _, err := DecodeReplicatedSQLRequest(missingFloor); !errors.Is(err, errBadReadAppliedFloor) {
		t.Fatalf("replicated SQL envelope accepted a floorless ReadFollower: %v", err)
	}
}

func TestReadFollowerReadWriteRejectedLikeReadStale(t *testing.T) {
	for _, policy := range []ReadPolicy{ReadStale, ReadFollower} {
		req := ownedRequest(`UPDATE docs SET n = 1`)
		req.ReadPolicy = policy
		if policy == ReadFollower {
			req.ReadAppliedFloor = 3
		}
		err := testOwner().Admit(req)
		var admission *AdmissionError
		if !errors.As(err, &admission) || admission.Kind != ErrorUnsupportedReadPolicy ||
			!errors.Is(err, ErrUnsupportedReadPolicy) {
			t.Fatalf("%s read-write admission=%v, want ErrorUnsupportedReadPolicy", policy, err)
		}
	}
}

func testReadBarrierRequest() *ReplicatedRequest {
	return &ReplicatedRequest{
		Operation:  ReplicatedReadBarrier,
		Authority:  serviceauthz.Authority{Node: rafttransport.NodeID{3}, Generation: 2},
		Capability: serviceauthz.CapabilityDataRead,
		Fence:      testReplicatedFence(),
	}
}

// sameReadBarrierRequest compares the complete barrier grammar: the prefix
// fields plus the absence of every payload a barrier may not carry.
func sameReadBarrierRequest(got, want *ReplicatedRequest) bool {
	return got != nil && got.Operation == want.Operation && got.Authority == want.Authority &&
		got.Capability == want.Capability && got.Fence == want.Fence &&
		len(got.Command) == 0 && len(got.Key) == 0 && len(got.BatchRead) == 0 && len(got.Query) == 0 &&
		got.Relation == 0 && got.MinimumApplied == 0 && got.MaxValueBytes == 0 && got.Continuation == nil
}

func testReadBarrierResponse() *ReplicatedResponse {
	fence := testReplicatedFence()
	return &ReplicatedResponse{
		Kind: ReplicatedReadBarrierResult, HasState: true,
		// The floor may exceed the leader's own applied index.
		State:       ReplicatedMemberState{Fence: fence, LeaderID: fence.MemberID, Commit: 12, Applied: 9, CheckpointApplied: 9},
		ReadApplied: 12,
	}
}

func TestReplicatedReadBarrierWireRoundTripAndRejection(t *testing.T) {
	request := testReadBarrierRequest()
	var canonical bytes.Buffer
	if err := EncodeReplicatedRequest(&canonical, request); err != nil {
		t.Fatal(err)
	}
	if size, err := ReplicatedRequestFrameBytes(request); err != nil || size != canonical.Len() || size != 5+242 {
		t.Fatalf("barrier frame bytes=%d err=%v encoded=%d, want the bare 242-byte prefix", size, err, canonical.Len())
	}
	if canonical.Bytes()[0] != tagReplicatedRequest || canonical.Bytes()[6] != byte(ReplicatedReadBarrier) ||
		byte(ReplicatedReadBarrier) != 14 || byte(ReplicatedReadBarrierResult) != 16 {
		t.Fatalf("barrier tag/op=%q/%d", canonical.Bytes()[0], canonical.Bytes()[6])
	}
	recorder := &replicatedBorrowedWriteRecorder{maxWrite: -1}
	if err := EncodeReplicatedRequestBorrowed(recorder, request); err != nil ||
		!bytes.Equal(recorder.bytes, canonical.Bytes()) {
		t.Fatalf("borrowed barrier encoding differs: %v", err)
	}
	decoded, err := DecodeReplicatedRequest(bytes.NewReader(canonical.Bytes()))
	if err != nil || !sameReadBarrierRequest(decoded, request) {
		t.Fatalf("decoded barrier=%+v err=%v", decoded, err)
	}
	if maximum, err := maximumReplicatedResponseBody(request); err != nil || maximum != replicatedReadResponseFixedBodyBytes {
		t.Fatalf("barrier response bound=%d err=%v", maximum, err)
	}
	if scope, ok := FrontendContinuationScopeForReplicatedRequestWithProtocol(request,
		serviceauthz.FrontendScopeNative); !ok ||
		scope.Operation != serviceauthz.ServiceOperationForwardedRead {
		t.Fatalf("barrier continuation scope=%+v ok=%t, want a forwarded read", scope, ok)
	}

	var mux bytes.Buffer
	var encoder FrameEncoder
	if err := encoder.EncodeReplicatedMuxRequest(&mux, 7, 0, request); err != nil {
		t.Fatal(err)
	}
	streamID, muxDecoded, err := DecodeReplicatedMuxRequest(bytes.NewReader(mux.Bytes()))
	if err != nil || streamID != 7 || !sameReadBarrierRequest(muxDecoded, request) {
		t.Fatalf("mux barrier=%+v stream=%d err=%v", muxDecoded, streamID, err)
	}
	if canUseReplicatedRouteHandle(request) {
		t.Fatal("barrier admitted to the compact route-handle grammar")
	}

	for name, mutate := range map[string]func(*ReplicatedRequest){
		"applied":          func(r *ReplicatedRequest) { r.MinimumApplied = 1 },
		"value-bound":      func(r *ReplicatedRequest) { r.MaxValueBytes = 1 },
		"key":              func(r *ReplicatedRequest) { r.Relation, r.Key = 1, []byte("k") },
		"query":            func(r *ReplicatedRequest) { r.Query = []byte{1} },
		"write-capability": func(r *ReplicatedRequest) { r.Capability = serviceauthz.CapabilityDataWrite },
		"probe-fence": func(r *ReplicatedRequest) {
			r.Fence.MemberID, r.Fence.StoreID, r.Fence.NodeIncarnation, r.Fence.Term = 0, [16]byte{}, 0, 0
		},
	} {
		candidate := testReadBarrierRequest()
		mutate(candidate)
		if err := ValidateReplicatedRequest(candidate); err == nil {
			t.Fatalf("%s barrier accepted", name)
		}
	}
	// A barrier frame carrying any body beyond the prefix is not canonical.
	padded := reframe(append(bytes.Clone(canonical.Bytes()), 0, 0, 0, 0, 0, 0, 0, 1))
	if _, err := DecodeReplicatedRequest(bytes.NewReader(padded)); err == nil {
		t.Fatal("barrier with trailing body decoded")
	}

	response := testReadBarrierResponse()
	var encodedResponse bytes.Buffer
	if err := EncodeReplicatedResponse(&encodedResponse, response); err != nil {
		t.Fatal(err)
	}
	decodedResponse, err := DecodeReplicatedResponse(bytes.NewReader(encodedResponse.Bytes()))
	if err != nil || decodedResponse.Kind != ReplicatedReadBarrierResult || decodedResponse.ReadApplied != 12 ||
		decodedResponse.State != response.State || len(decodedResponse.Value) != 0 {
		t.Fatalf("decoded barrier response=%+v err=%v", decodedResponse, err)
	}
	if canEncodeReplicatedMuxCompactResponse(response, response.State.Fence) {
		t.Fatal("barrier result admitted to the compact response grammar")
	}
	var muxResponse bytes.Buffer
	if err := encoder.EncodeReplicatedMuxResponse(&muxResponse, 7, muxStatusOK, 0, response); err != nil {
		t.Fatal(err)
	}
	var muxDecodedResponse ReplicatedResponse
	if _, _, ok, err := decodeReplicatedMuxResponsePayloadInto(muxResponse.Bytes()[10:], &muxDecodedResponse, false); err != nil || !ok ||
		muxDecodedResponse.ReadApplied != 12 || muxDecodedResponse.State != response.State {
		t.Fatalf("mux barrier response=%+v ok=%t err=%v", muxDecodedResponse, ok, err)
	}

	for name, mutate := range map[string]func(*ReplicatedResponse){
		"zero-floor":       func(r *ReplicatedResponse) { r.ReadApplied = 0 },
		"above-commit":     func(r *ReplicatedResponse) { r.ReadApplied = r.State.Commit + 1 },
		"value":            func(r *ReplicatedResponse) { r.Value = []byte{1} },
		"follower-state":   func(r *ReplicatedResponse) { r.State.LeaderID = r.State.Fence.MemberID + 1 },
		"refusal":          func(r *ReplicatedResponse) { r.Refusal = ReplicatedRefusalReadBehind },
		"missing-state":    func(r *ReplicatedResponse) { r.HasState, r.State = false, ReplicatedMemberState{} },
		"request-digest":   func(r *ReplicatedResponse) { r.RequestDigest[0] = 1 },
		"completion-bytes": func(r *ReplicatedResponse) { r.Completion = []byte{1}; r.Outcome.CompletionBytes = 1 },
	} {
		candidate := testReadBarrierResponse()
		mutate(candidate)
		if err := ValidateReplicatedResponse(candidate); err == nil {
			t.Fatalf("%s barrier response accepted", name)
		}
	}
}

// TestReplicatedReadBarrierStaleDemandWire pins the demand variant to the
// same bare grammar as the barrier with its own published operation byte.
func TestReplicatedReadBarrierStaleDemandWire(t *testing.T) {
	request := testReadBarrierRequest()
	request.Operation = ReplicatedReadBarrierStaleDemand
	var canonical bytes.Buffer
	if err := EncodeReplicatedRequest(&canonical, request); err != nil {
		t.Fatal(err)
	}
	if canonical.Bytes()[0] != tagReplicatedRequest || canonical.Bytes()[6] != 15 ||
		byte(ReplicatedReadBarrierStaleDemand) != 15 || canonical.Len() != 5+242 {
		t.Fatalf("demand tag/op/bytes=%q/%d/%d", canonical.Bytes()[0], canonical.Bytes()[6], canonical.Len())
	}
	decoded, err := DecodeReplicatedRequest(bytes.NewReader(canonical.Bytes()))
	if err != nil || !sameReadBarrierRequest(decoded, request) {
		t.Fatalf("decoded demand=%+v err=%v", decoded, err)
	}
	var mux bytes.Buffer
	var encoder FrameEncoder
	if err := encoder.EncodeReplicatedMuxRequest(&mux, 9, 0, request); err != nil {
		t.Fatal(err)
	}
	if _, muxDecoded, err := DecodeReplicatedMuxRequest(bytes.NewReader(mux.Bytes())); err != nil ||
		!sameReadBarrierRequest(muxDecoded, request) {
		t.Fatalf("mux demand=%+v err=%v", muxDecoded, err)
	}
	if maximum, err := maximumReplicatedResponseBody(request); err != nil || maximum != replicatedReadResponseFixedBodyBytes {
		t.Fatalf("demand response bound=%d err=%v", maximum, err)
	}
	if scope, ok := FrontendContinuationScopeForReplicatedRequestWithProtocol(request,
		serviceauthz.FrontendScopeNative); !ok || scope.Operation != serviceauthz.ServiceOperationForwardedRead {
		t.Fatalf("demand continuation scope=%+v ok=%t", scope, ok)
	}
	if canUseReplicatedRouteHandle(request) || !replicatedReadOperation(request.Operation) {
		t.Fatal("demand barrier classified outside the barrier grammar")
	}
	request.MinimumApplied = 1
	if err := ValidateReplicatedRequest(request); err == nil {
		t.Fatal("demand barrier with a payload accepted")
	}
}

type readBarrierFrameSink struct{ last []byte }

func (sink *readBarrierFrameSink) Write(p []byte) (int, error) {
	sink.last = append(sink.last[:0], p...)
	return len(p), nil
}

func TestReplicatedReadBarrierMuxEncodeDecodeAllocatesNothing(t *testing.T) {
	request := testReadBarrierRequest()
	response := testReadBarrierResponse()
	var encoder FrameEncoder
	sink := &readBarrierFrameSink{last: make([]byte, 0, 1024)}
	if err := encoder.EncodeReplicatedMuxRequest(sink, 1, 0, request); err != nil {
		t.Fatal(err)
	}
	frame := bytes.Clone(sink.last)
	var (
		reader  bytes.Reader
		header  [5]byte
		decoded ReplicatedRequest
	)
	scratch := make([]byte, 0, 1024)
	if got := alloctest.PerRun(1000, func() {
		if err := encoder.EncodeReplicatedMuxRequest(sink, 1, 0, request); err != nil {
			panic(err)
		}
		reader.Reset(frame)
		out, _, _, _, err := decodeReplicatedMuxRequestIntoReuse(&reader, nil, nil, scratch, true, &header, &decoded)
		if err != nil || out.request.Operation != ReplicatedReadBarrier {
			panic(err)
		}
	}); got != 0 {
		t.Fatalf("barrier request encode/decode allocations = %v, want 0", got)
	}

	if err := encoder.EncodeReplicatedMuxResponse(sink, 1, muxStatusOK, 0, response); err != nil {
		t.Fatal(err)
	}
	responseFrame := bytes.Clone(sink.last)
	var decodedResponse ReplicatedResponse
	if got := alloctest.PerRun(1000, func() {
		if err := encoder.EncodeReplicatedMuxResponse(sink, 1, muxStatusOK, 0, response); err != nil {
			panic(err)
		}
		if _, _, ok, err := decodeReplicatedMuxResponsePayloadInto(responseFrame[10:], &decodedResponse, false); err != nil || !ok {
			panic(err)
		}
	}); got != 0 {
		t.Fatalf("barrier response encode/decode allocations = %v, want 0", got)
	}
}
