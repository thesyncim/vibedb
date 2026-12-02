package shardservice

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

// testScanPinRecords returns count active pin records homed on group, in
// strictly increasing PinID order.
func testScanPinRecords(t testing.TB, group executionpin.ID, count int) []executionpin.Record {
	t.Helper()
	records := make([]executionpin.Record, 0, count)
	for index := 0; index < count; index++ {
		binding := executionpin.Binding{
			RequestKey:        testExecutionPinRequestKey(byte(index%250 + 1)),
			RequestDigest:     executionpin.Digest{2, byte(index), byte(index >> 8)},
			CatalogGeneration: 3, SchemaManifestDigest: executionpin.Digest{4},
			TransactionManifestDigest: executionpin.Digest{5}, TargetAuthorityRoot: executionpin.Digest{6},
			TargetCount: 1, ExecutionContractDigest: executionpin.Digest{7}, LedgerHomeGroup: group,
		}
		pin, err := executionpin.DerivePinID(binding)
		if err != nil {
			t.Fatal(err)
		}
		transition := executionpin.Apply(executionpin.Record{}, false, executionpin.Command{
			Operation: executionpin.OperationAcquire, Binding: binding, PinID: pin,
			AuthorityNode: executionpin.ID{9}, AuthorityGeneration: 1,
			NextController: executionpin.ID{10}, NextControllerEpoch: 1, NextLeaseExpiry: 50,
		}, 10, hlc.Timestamp{WallTime: 10}, executionpin.Digest{11}, executionpin.Digest{12})
		if transition.Reason != executionpin.ReasonApplied || !transition.Record.Valid() {
			t.Fatalf("acquire fixture: %+v", transition)
		}
		records = append(records, transition.Record)
	}
	slices.SortFunc(records, func(left, right executionpin.Record) int {
		return bytes.Compare(left.PinID[:], right.PinID[:])
	})
	return records
}

func testExecutionPinScanRequest(fence ReplicatedFence) *ReplicatedRequest {
	var after executionpin.PinID
	for index := range after {
		after[index] = byte(0x11 + index)
	}
	return &ReplicatedRequest{
		Operation: ReplicatedExecutionPinScan, Fence: fence,
		Authority:  serviceauthz.Authority{Node: authorizationNode(92), Generation: 11},
		Capability: serviceauthz.CapabilityTransactionRecovery,
		ExecutionPinScan: ReplicatedExecutionPinScanRequest{
			After: after, MinimumApplied: 0x0102030405060708, Limit: 0x0040,
		},
	}
}

func TestReplicatedExecutionPinScanRequestGoldenRoundTripAndBounds(t *testing.T) {
	request := testExecutionPinScanRequest(testReplicatedFence())
	if !validReplicatedRequest(request) {
		t.Fatal("scan fixture is not a valid request")
	}
	var frame bytes.Buffer
	if err := EncodeReplicatedRequest(&frame, request); err != nil {
		t.Fatal(err)
	}
	encoded := frame.Bytes()
	if size, err := ReplicatedRequestFrameBytes(request); err != nil || size != len(encoded) ||
		len(encoded) != 5+replicatedExecutionPinScanRequestBodyBytes ||
		encoded[0] != tagReplicatedExecutionPinScan ||
		binary.BigEndian.Uint32(encoded[1:5]) != uint32(len(encoded)-1) {
		t.Fatalf("frame=%d bytes, size=%d err=%v tag=%q", len(encoded), size, err, encoded[0])
	}
	const wantTail = "1112131415161718191a1b1c1d1e1f202122232425262728292a2b2c2d2e2f30" +
		"0102030405060708" + "0040"
	if got := hex.EncodeToString(encoded[len(encoded)-42:]); got != wantTail {
		t.Fatalf("scan body tail=%s want=%s", got, wantTail)
	}
	decoded, err := DecodeReplicatedRequest(bytes.NewReader(encoded))
	if err != nil || decoded.Operation != ReplicatedExecutionPinScan ||
		decoded.ExecutionPinScan != request.ExecutionPinScan || decoded.Fence != request.Fence ||
		decoded.Capability != request.Capability {
		t.Fatalf("decoded=%+v err=%v", decoded, err)
	}
	if maximum, err := maximumReplicatedResponseBodyValidated(request); err != nil ||
		maximum != replicatedReadResponseFixedBodyBytes+ReplicatedExecutionPinScanValueHeaderBytes+
			0x40*executionpin.RecordBytes {
		t.Fatalf("maximum response body=%d err=%v", maximum, err)
	}
	for cut := 1; cut < len(encoded); cut++ {
		truncated := slices.Clone(encoded[:cut])
		if cut >= 5 {
			binary.BigEndian.PutUint32(truncated[1:5], uint32(cut-1))
		}
		if _, err := DecodeReplicatedRequest(bytes.NewReader(truncated)); err == nil {
			t.Fatalf("truncated scan frame at %d decoded", cut)
		}
	}
	for name, mutate := range map[string]func(*ReplicatedRequest){
		"zero limit":        func(r *ReplicatedRequest) { r.ExecutionPinScan.Limit = 0 },
		"limit above cap":   func(r *ReplicatedRequest) { r.ExecutionPinScan.Limit = MaxReplicatedExecutionPinScanRows + 1 },
		"zero floor":        func(r *ReplicatedRequest) { r.ExecutionPinScan.MinimumApplied = 0 },
		"pin capability":    func(r *ReplicatedRequest) { r.Capability = serviceauthz.CapabilityExecutionPin },
		"data capability":   func(r *ReplicatedRequest) { r.Capability = serviceauthz.CapabilityDataRead },
		"stray point read":  func(r *ReplicatedRequest) { r.ExecutionPinRead.Pin = executionpin.PinID{1} },
		"stray applied":     func(r *ReplicatedRequest) { r.MinimumApplied = 1 },
		"scan on other ops": func(r *ReplicatedRequest) { r.Operation = ReplicatedExecutionPinRead },
	} {
		mutated := testExecutionPinScanRequest(testReplicatedFence())
		mutate(mutated)
		if validReplicatedRequest(mutated) {
			t.Fatalf("%s: invalid scan request accepted", name)
		}
	}
}

func TestReplicatedExecutionPinScanValueGoldenTruncationAndCorruption(t *testing.T) {
	empty, err := AppendReplicatedExecutionPinScanValue(nil, ReplicatedExecutionPinScanValue{})
	if err != nil || hex.EncodeToString(empty) != "5645505300000000"+
		"0000000000000000000000000000000000000000000000000000000000000000" {
		t.Fatalf("empty page=%x err=%v", empty, err)
	}
	group := executionpin.ID{8}
	records := testScanPinRecords(t, group, 3)
	value := ReplicatedExecutionPinScanValue{Records: records, Next: records[2].PinID}
	encoded, err := AppendReplicatedExecutionPinScanValue(nil, value)
	if err != nil || len(encoded) != ReplicatedExecutionPinScanValueHeaderBytes+3*executionpin.RecordBytes ||
		!bytes.Equal(encoded[:8], []byte{'V', 'E', 'P', 'S', 0, 0, 0, 3}) ||
		!bytes.Equal(encoded[8:40], records[2].PinID[:]) {
		t.Fatalf("page=%d bytes err=%v", len(encoded), err)
	}
	for index, record := range records {
		want, err := executionpin.AppendRecord(nil, record)
		start := ReplicatedExecutionPinScanValueHeaderBytes + index*executionpin.RecordBytes
		if err != nil || !bytes.Equal(encoded[start:start+executionpin.RecordBytes], want) {
			t.Fatalf("record %d is not the canonical pin record", index)
		}
	}
	opened, err := OpenReplicatedExecutionPinScanValue(encoded)
	if err != nil || !slices.Equal(opened.Records, records) || opened.Next != value.Next {
		t.Fatalf("round trip=%+v err=%v", opened, err)
	}
	for cut := 0; cut < len(encoded); cut++ {
		if _, err := OpenReplicatedExecutionPinScanValue(encoded[:cut]); err == nil {
			t.Fatalf("truncated page at %d opened", cut)
		}
	}
	corruptions := map[string]func([]byte){
		"magic":         func(raw []byte) { raw[0] ^= 1 },
		"count high":    func(raw []byte) { raw[7] = 4 },
		"count low":     func(raw []byte) { raw[7] = 2 },
		"next mismatch": func(raw []byte) { raw[8] ^= 1 },
		"record byte":   func(raw []byte) { raw[ReplicatedExecutionPinScanValueHeaderBytes+100] ^= 1 },
	}
	for name, corrupt := range corruptions {
		raw := slices.Clone(encoded)
		corrupt(raw)
		if _, err := OpenReplicatedExecutionPinScanValue(raw); err == nil {
			t.Fatalf("%s: corrupt page opened", name)
		}
	}
	// Semantic corruption: records in the wrong order, from two groups, or a
	// Next on a page that is not followed by more pins.
	for name, bad := range map[string]ReplicatedExecutionPinScanValue{
		"unordered":   {Records: []executionpin.Record{records[1], records[0]}},
		"duplicate":   {Records: []executionpin.Record{records[0], records[0]}},
		"two groups":  {Records: []executionpin.Record{records[0], testScanPinRecords(t, executionpin.ID{9}, 1)[0]}},
		"stray next":  {Records: records[:2], Next: records[0].PinID},
		"empty next":  {Next: records[0].PinID},
		"zero record": {Records: []executionpin.Record{{}}},
	} {
		if _, err := AppendReplicatedExecutionPinScanValue(nil, bad); !errors.Is(err, ErrReplicatedWire) {
			t.Fatalf("%s: appended invalid page, err=%v", name, err)
		}
	}
	swapped := slices.Clone(encoded)
	first := swapped[ReplicatedExecutionPinScanValueHeaderBytes : ReplicatedExecutionPinScanValueHeaderBytes+executionpin.RecordBytes]
	second := swapped[ReplicatedExecutionPinScanValueHeaderBytes+executionpin.RecordBytes : ReplicatedExecutionPinScanValueHeaderBytes+2*executionpin.RecordBytes]
	scratch := slices.Clone(first)
	copy(first, second)
	copy(second, scratch)
	if _, err := OpenReplicatedExecutionPinScanValue(swapped); err == nil {
		t.Fatal("reordered page opened")
	}
}

type fakeExecutionPinScanOwner struct {
	*fakeReplicatedOwner
	result  raftservice.ExecutionPinScanResult
	err     error
	request raftservice.ExecutionPinScanRequest
}

func (owner *fakeExecutionPinScanOwner) ScanExecutionPins(
	_ context.Context,
	request raftservice.ExecutionPinScanRequest,
) (raftservice.ExecutionPinScanResult, raftservice.ExecutionPinReadLease, error) {
	owner.request = request
	return owner.result, nil, owner.err
}

func TestReplicatedServerExecutionPinScanIsLeaderOnlyAndAuthorized(t *testing.T) {
	state := testReplicatedServingState()
	fence := replicatedWireState(state).Fence
	request := testExecutionPinScanRequest(fence)
	request.ExecutionPinScan = ReplicatedExecutionPinScanRequest{MinimumApplied: 10, Limit: 2}
	group := executionpin.ID(fence.Group.GroupID)
	records := testScanPinRecords(t, group, 2)
	owner := &fakeExecutionPinScanOwner{
		fakeReplicatedOwner: &fakeReplicatedOwner{state: state},
		result: raftservice.ExecutionPinScanResult{
			Applied: 12, Records: records, Next: records[1].PinID,
		},
	}
	response := testReplicatedServer(owner).executeReplicated(t.Context(), request)
	if response.Kind != ReplicatedExecutionPinScanResult || response.ReadApplied != 12 ||
		response.State.Fence != request.Fence || !validReplicatedResponse(response) ||
		owner.request.Capability != serviceauthz.CapabilityTransactionRecovery ||
		owner.request.Limit != 2 || owner.request.MinimumApplied != 10 {
		t.Fatalf("response=%+v request=%+v", response, owner.request)
	}
	opened, err := OpenReplicatedExecutionPinScanValue(response.Value)
	if err != nil || !slices.Equal(opened.Records, records) || opened.Next != records[1].PinID {
		t.Fatalf("served page=%+v err=%v", opened, err)
	}

	for _, test := range []struct {
		name    string
		err     error
		kind    ReplicatedResponseKind
		refusal ReplicatedRefusalCode
	}{
		{"follower", raftmodel.ErrNotLeader, ReplicatedNotLeader, ReplicatedRefusalNone},
		{"lost leadership", raftmodel.ErrReadLeadershipLost, ReplicatedNotLeader, ReplicatedRefusalNone},
		{"unauthorized", raftservice.ErrTransactionRecoveryUnauthorized, ReplicatedRefusal, ReplicatedRefusalUnauthorized},
		{"stale fence", raftservice.ErrServingFence, ReplicatedRefusal, ReplicatedRefusalStaleFence},
	} {
		owner.err, owner.result = test.err, raftservice.ExecutionPinScanResult{}
		response = testReplicatedServer(owner).executeReplicated(t.Context(), request)
		if response.Kind != test.kind || response.Refusal != test.refusal || len(response.Value) != 0 ||
			!validReplicatedResponse(response) {
			t.Fatalf("%s: response=%+v", test.name, response)
		}
	}
	// A page that exceeds the requested limit is never served.
	owner.err = nil
	owner.result = raftservice.ExecutionPinScanResult{Applied: 12, Records: testScanPinRecords(t, group, 3)}
	response = testReplicatedServer(owner).executeReplicated(t.Context(), request)
	if response.Kind != ReplicatedRefusal || response.Refusal != ReplicatedRefusalUnavailable {
		t.Fatalf("oversized page response=%+v", response)
	}
	// An owner without the scan surface refuses rather than guessing.
	response = testReplicatedServer(owner.fakeReplicatedOwner).executeReplicated(t.Context(), request)
	if response.Kind != ReplicatedRefusal || response.Refusal != ReplicatedRefusalUnavailable {
		t.Fatalf("scan without owner support=%+v", response)
	}
}

// TestReplicatedExecutionPinScanCrossesEveryNativeFraming sends the scan
// request through the borrowed and multiplexed encoders and the served page
// back through the plain and multiplexed response grammars, under the
// client's response-size ceiling for the requested limit.
func TestReplicatedExecutionPinScanCrossesEveryNativeFraming(t *testing.T) {
	state := testReplicatedServingState()
	fence := replicatedWireState(state).Fence
	request := testExecutionPinScanRequest(fence)
	request.ExecutionPinScan = ReplicatedExecutionPinScanRequest{
		MinimumApplied: 10, Limit: MaxReplicatedExecutionPinScanRows,
	}
	var borrowed bytes.Buffer
	if err := EncodeReplicatedRequestBorrowed(&borrowed, request); err != nil {
		t.Fatal(err)
	}
	var plain bytes.Buffer
	if err := EncodeReplicatedRequest(&plain, request); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(borrowed.Bytes(), plain.Bytes()) {
		t.Fatal("borrowed and plain encoders disagree on the scan frame")
	}
	var encoder FrameEncoder
	var mux bytes.Buffer
	if err := encoder.EncodeReplicatedMuxRequest(&mux, 5, 0, request); err != nil {
		t.Fatal(err)
	}
	decodedMux, _, _, _, err := decodeReplicatedMuxRequestInto(&mux, nil, newServerRouteTable(4), nil, false)
	if err != nil || decodedMux.request == nil ||
		decodedMux.request.ExecutionPinScan != request.ExecutionPinScan ||
		decodedMux.request.Capability != request.Capability || decodedMux.request.Fence != request.Fence {
		t.Fatalf("mux request=%+v err=%v", decodedMux.request, err)
	}
	if canUseReplicatedRouteHandle(request) {
		t.Fatal("scan admitted to the compact request grammar")
	}

	// A full page at the hard cap fits the client's response ceiling.
	group := executionpin.ID(fence.Group.GroupID)
	records := testScanPinRecords(t, group, MaxReplicatedExecutionPinScanRows)
	owner := &fakeExecutionPinScanOwner{
		fakeReplicatedOwner: &fakeReplicatedOwner{state: state},
		result: raftservice.ExecutionPinScanResult{
			Applied: 12, Records: records, Next: records[len(records)-1].PinID,
		},
	}
	response := testReplicatedServer(owner).executeReplicated(t.Context(), request)
	if response.Kind != ReplicatedExecutionPinScanResult {
		t.Fatalf("response=%+v", response)
	}
	maximum, err := maximumReplicatedResponseBodyValidated(request)
	if err != nil {
		t.Fatal(err)
	}
	var wire bytes.Buffer
	if err := EncodeReplicatedResponse(&wire, response); err != nil {
		t.Fatal(err)
	}
	decoded, err := decodeReplicatedResponseLimit(&wire, maximum)
	if err != nil || decoded.Kind != ReplicatedExecutionPinScanResult || decoded.ReadApplied != 12 {
		t.Fatalf("decoded response=%+v err=%v", decoded, err)
	}
	opened, err := OpenReplicatedExecutionPinScanValue(decoded.Value)
	if err != nil || !slices.Equal(opened.Records, records) || opened.Next != records[len(records)-1].PinID {
		t.Fatalf("decoded page records=%d err=%v", len(opened.Records), err)
	}
	var muxResponse bytes.Buffer
	if err := encoder.EncodeReplicatedMuxResponse(&muxResponse, 5, muxStatusOK, 0, response); err != nil {
		t.Fatal(err)
	}
	var muxDecoded ReplicatedResponse
	if _, _, ok, err := decodeReplicatedMuxResponsePayloadInto(muxResponse.Bytes()[10:], &muxDecoded, false); err != nil || !ok ||
		muxDecoded.Kind != ReplicatedExecutionPinScanResult || muxDecoded.ReadApplied != 12 ||
		!bytes.Equal(muxDecoded.Value, response.Value) {
		t.Fatalf("mux response kind=%d applied=%d ok=%t err=%v", muxDecoded.Kind, muxDecoded.ReadApplied, ok, err)
	}
}

func TestReplicatedExecutionPinScanAuthorizationUsesRecoveryCapability(t *testing.T) {
	gateway := authorizationNode(91)
	recovery := authorizationNode(92)
	pins := authorizationNode(93)
	gate := authorizationGate(t, 11,
		serviceauthz.Entry{Node: gateway, Capabilities: serviceauthz.CapabilityDelegate},
		serviceauthz.Entry{Node: recovery, Capabilities: serviceauthz.CapabilityTransactionRecovery},
		serviceauthz.Entry{Node: pins, Capabilities: serviceauthz.CapabilityExecutionPin | serviceauthz.CapabilityRequestLedger},
	)
	server := &ReplicatedServer{authorization: gate}
	request := testExecutionPinScanRequest(testReplicatedFence())
	if !server.authorizeReplicated(gateway, request) {
		t.Fatal("transaction-recovery principal denied the pin scan")
	}
	request.Authority.Node = pins
	if server.authorizeReplicated(gateway, request) {
		t.Fatal("execution-pin principal without recovery authority scanned pins")
	}
	request.Authority.Node = recovery
	if server.authorizeReplicated(authorizationNode(94), request) {
		t.Fatal("non-delegate peer forwarded the pin scan")
	}
	scope, ok := FrontendContinuationScopeForReplicatedRequest(request)
	if !ok || scope.Action != serviceauthz.FrontendActionGatewayTransactionRecovery ||
		scope.Operation != serviceauthz.ServiceOperationTransactionRecovery ||
		!replicatedRequestRequiresServiceScope(request) {
		t.Fatalf("scan service scope=%+v ok=%t", scope, ok)
	}
}
