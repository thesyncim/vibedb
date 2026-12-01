package shardservice

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

func testOpenRequestKey(request uint16) requestledger.RequestKey {
	return requestledger.RequestKey{
		Scope: requestledger.ScopeAuthenticated, Principal: requestledger.PrincipalID{0x11},
		Request:      requestledger.RequestID{byte(request), byte(request >> 8), 1},
		TenantDigest: requestledger.Digest{0x33},
	}
}

// testOpenRequests returns count valid open entries in index order.
func testOpenRequests(t testing.TB, count int) []requestledger.OpenRequest {
	t.Helper()
	entries := make([]requestledger.OpenRequest, 0, count)
	for index := 0; index < count; index++ {
		entries = append(entries, requestledger.OpenRequest{
			Key: testOpenRequestKey(uint16(index)), RequestDigest: requestledger.Digest{2, byte(index)},
			Phase: requestledger.PhaseSealed, Revision: uint64(index + 1), NextStepOrdinal: 1,
			PlanningLeaseExpiryIndex: 40, PinDigest: requestledger.Digest{3, byte(index)},
		})
	}
	slices.SortFunc(entries, func(left, right requestledger.OpenRequest) int {
		order, err := requestledger.CompareOpenRequestKeys(left.Key, right.Key)
		if err != nil {
			t.Fatal(err)
		}
		return order
	})
	return entries
}

func testOpenRequestScanRequest(fence ReplicatedFence) *ReplicatedRequest {
	return &ReplicatedRequest{
		Operation: ReplicatedOpenRequestScan, Fence: fence,
		Authority:  serviceauthz.Authority{Node: authorizationNode(92), Generation: 11},
		Capability: serviceauthz.CapabilityTransactionRecovery,
		OpenRequestScan: ReplicatedOpenRequestScanRequest{
			RangeIdentity: requestledger.Digest{0xa1, 0xa2},
			After: requestledger.RequestKey{
				Scope: requestledger.ScopeAuthenticated, Principal: requestledger.PrincipalID{0x11},
				Request: requestledger.RequestID{0x22}, TenantDigest: requestledger.Digest{0x33},
				IssuerEpoch: 4, IssuerSequence: 5, IssuerLane: requestledger.IssuerLane{0x66},
			},
			MinimumApplied: 0x0102030405060708, Limit: 0x0040,
		},
	}
}

func TestReplicatedOpenRequestScanRequestGoldenRoundTripAndBounds(t *testing.T) {
	request := testOpenRequestScanRequest(testReplicatedFence())
	if !validReplicatedRequest(request) {
		t.Fatal("scan fixture is not a valid request")
	}
	var frame bytes.Buffer
	if err := EncodeReplicatedRequest(&frame, request); err != nil {
		t.Fatal(err)
	}
	encoded := frame.Bytes()
	if size, err := ReplicatedRequestFrameBytes(request); err != nil || size != len(encoded) ||
		len(encoded) != 5+replicatedOpenRequestScanRequestBodyBytes ||
		encoded[0] != tagReplicatedOpenRequestScan ||
		binary.BigEndian.Uint32(encoded[1:5]) != uint32(len(encoded)-1) {
		t.Fatalf("frame=%d bytes, size=%d err=%v tag=%q", len(encoded), size, err, encoded[0])
	}
	const wantTail = "a1a2000000000000000000000000000000000000000000000000000000000000" + // range identity
		"01" + "11000000000000000000000000000000" + "22000000000000000000000000000000" +
		"3300000000000000000000000000000000000000000000000000000000000000" +
		"0000000000000004" + "0000000000000005" + "6600000000000000" + // cursor
		"0102030405060708" + "0040"
	if got := hex.EncodeToString(encoded[len(encoded)-131:]); got != wantTail {
		t.Fatalf("scan body tail=%s want=%s", got, wantTail)
	}
	decoded, err := DecodeReplicatedRequest(bytes.NewReader(encoded))
	if err != nil || decoded.Operation != ReplicatedOpenRequestScan ||
		decoded.OpenRequestScan != request.OpenRequestScan || decoded.Fence != request.Fence ||
		decoded.Capability != request.Capability {
		t.Fatalf("decoded=%+v err=%v", decoded, err)
	}
	if maximum, err := maximumReplicatedResponseBodyValidated(request); err != nil ||
		maximum != replicatedReadResponseFixedBodyBytes+ReplicatedOpenRequestScanValueHeaderBytes+
			0x40*requestledger.OpenRequestBytes {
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
		"zero limit":        func(r *ReplicatedRequest) { r.OpenRequestScan.Limit = 0 },
		"limit above cap":   func(r *ReplicatedRequest) { r.OpenRequestScan.Limit = MaxReplicatedOpenRequestScanRows + 1 },
		"zero floor":        func(r *ReplicatedRequest) { r.OpenRequestScan.MinimumApplied = 0 },
		"zero identity":     func(r *ReplicatedRequest) { r.OpenRequestScan.RangeIdentity = requestledger.Digest{} },
		"invalid cursor":    func(r *ReplicatedRequest) { r.OpenRequestScan.After.Scope = 0 },
		"ledger capability": func(r *ReplicatedRequest) { r.Capability = serviceauthz.CapabilityRequestLedger },
		"data capability":   func(r *ReplicatedRequest) { r.Capability = serviceauthz.CapabilityDataRead },
		"stray ledger read": func(r *ReplicatedRequest) { r.RequestLedgerRead.MinimumApplied = 1 },
		"stray applied":     func(r *ReplicatedRequest) { r.MinimumApplied = 1 },
		"scan on other ops": func(r *ReplicatedRequest) { r.Operation = ReplicatedExecutionPinScan },
	} {
		mutated := testOpenRequestScanRequest(testReplicatedFence())
		mutate(mutated)
		if validReplicatedRequest(mutated) {
			t.Fatalf("%s: invalid scan request accepted", name)
		}
	}
	// A zero cursor starts the scan.
	start := testOpenRequestScanRequest(testReplicatedFence())
	start.OpenRequestScan.After = requestledger.RequestKey{}
	if !validReplicatedRequest(start) {
		t.Fatal("zero-cursor scan refused")
	}
}

func TestReplicatedOpenRequestScanValueGoldenTruncationAndCorruption(t *testing.T) {
	empty, err := AppendReplicatedOpenRequestScanValue(nil, ReplicatedOpenRequestScanValue{})
	if err != nil || hex.EncodeToString(empty) != "564f525300000000"+
		hex.EncodeToString(make([]byte, requestledger.RequestKeyBytes)) {
		t.Fatalf("empty page=%x err=%v", empty, err)
	}
	entries := testOpenRequests(t, 3)
	value := ReplicatedOpenRequestScanValue{Requests: entries, Next: entries[2].Key}
	encoded, err := AppendReplicatedOpenRequestScanValue(nil, value)
	nextRaw, _ := requestledger.AppendRequestKey(nil, entries[2].Key)
	if err != nil || len(encoded) != ReplicatedOpenRequestScanValueHeaderBytes+3*requestledger.OpenRequestBytes ||
		!bytes.Equal(encoded[:8], []byte{'V', 'O', 'R', 'S', 0, 0, 0, 3}) ||
		!bytes.Equal(encoded[8:ReplicatedOpenRequestScanValueHeaderBytes], nextRaw) {
		t.Fatalf("page=%d bytes err=%v", len(encoded), err)
	}
	for index, entry := range entries {
		want, err := requestledger.AppendOpenRequest(nil, entry)
		start := ReplicatedOpenRequestScanValueHeaderBytes + index*requestledger.OpenRequestBytes
		if err != nil || !bytes.Equal(encoded[start:start+requestledger.OpenRequestBytes], want) {
			t.Fatalf("entry %d is not the canonical open-request entry", index)
		}
	}
	opened, err := OpenReplicatedOpenRequestScanValue(encoded)
	if err != nil || !slices.Equal(opened.Requests, entries) || opened.Next != value.Next {
		t.Fatalf("round trip=%+v err=%v", opened, err)
	}
	for cut := 0; cut < len(encoded); cut++ {
		if _, err := OpenReplicatedOpenRequestScanValue(encoded[:cut]); err == nil {
			t.Fatalf("truncated page at %d opened", cut)
		}
	}
	phase := ReplicatedOpenRequestScanValueHeaderBytes + requestledger.RequestKeyBytes + 32
	for name, corrupt := range map[string]func([]byte){
		"magic":          func(raw []byte) { raw[0] ^= 1 },
		"count high":     func(raw []byte) { raw[7] = 4 },
		"count low":      func(raw []byte) { raw[7] = 2 },
		"next mismatch":  func(raw []byte) { raw[20] ^= 1 },
		"terminal phase": func(raw []byte) { raw[phase] = byte(requestledger.PhaseTerminal) },
		"zero scope":     func(raw []byte) { raw[ReplicatedOpenRequestScanValueHeaderBytes] = 0 },
	} {
		raw := slices.Clone(encoded)
		corrupt(raw)
		if _, err := OpenReplicatedOpenRequestScanValue(raw); err == nil {
			t.Fatalf("%s: corrupt page opened", name)
		}
	}
	for name, bad := range map[string]ReplicatedOpenRequestScanValue{
		"unordered":  {Requests: []requestledger.OpenRequest{entries[1], entries[0]}},
		"duplicate":  {Requests: []requestledger.OpenRequest{entries[0], entries[0]}},
		"stray next": {Requests: entries[:2], Next: entries[0].Key},
		"empty next": {Next: entries[0].Key},
		"zero entry": {Requests: []requestledger.OpenRequest{{}}},
	} {
		if _, err := AppendReplicatedOpenRequestScanValue(nil, bad); !errors.Is(err, ErrReplicatedWire) {
			t.Fatalf("%s: appended invalid page, err=%v", name, err)
		}
	}
	swapped := slices.Clone(encoded)
	header := ReplicatedOpenRequestScanValueHeaderBytes
	first := swapped[header : header+requestledger.OpenRequestBytes]
	second := swapped[header+requestledger.OpenRequestBytes : header+2*requestledger.OpenRequestBytes]
	scratch := slices.Clone(first)
	copy(first, second)
	copy(second, scratch)
	if _, err := OpenReplicatedOpenRequestScanValue(swapped); err == nil {
		t.Fatal("reordered page opened")
	}
}

type fakeOpenRequestScanOwner struct {
	*fakeReplicatedOwner
	result  raftservice.OpenRequestScanResult
	err     error
	request raftservice.OpenRequestScanRequest
}

func (owner *fakeOpenRequestScanOwner) ScanOpenRequests(
	_ context.Context,
	request raftservice.OpenRequestScanRequest,
) (raftservice.OpenRequestScanResult, raftservice.RequestLedgerReadLease, error) {
	owner.request = request
	return owner.result, nil, owner.err
}

func TestReplicatedServerOpenRequestScanIsLeaderOnlyAndAuthorized(t *testing.T) {
	state := testReplicatedServingState()
	fence := replicatedWireState(state).Fence
	request := testOpenRequestScanRequest(fence)
	request.OpenRequestScan = ReplicatedOpenRequestScanRequest{
		RangeIdentity: requestledger.Digest{0xa1}, MinimumApplied: 10, Limit: 2,
	}
	entries := testOpenRequests(t, 2)
	owner := &fakeOpenRequestScanOwner{
		fakeReplicatedOwner: &fakeReplicatedOwner{state: state},
		result:              raftservice.OpenRequestScanResult{Applied: 12, Requests: entries, Next: entries[1].Key},
	}
	response := testReplicatedServer(owner).executeReplicated(t.Context(), request)
	if response.Kind != ReplicatedOpenRequestScanResult || response.ReadApplied != 12 ||
		response.State.Fence != request.Fence || !validReplicatedResponse(response) ||
		owner.request.Capability != serviceauthz.CapabilityTransactionRecovery ||
		owner.request.RangeIdentity != request.OpenRequestScan.RangeIdentity ||
		owner.request.Limit != 2 || owner.request.MinimumApplied != 10 {
		t.Fatalf("response=%+v request=%+v", response, owner.request)
	}
	opened, err := OpenReplicatedOpenRequestScanValue(response.Value)
	if err != nil || !slices.Equal(opened.Requests, entries) || opened.Next != entries[1].Key {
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
		{"read behind", replicatedstate.ErrReadBehind, ReplicatedRefusal, ReplicatedRefusalReadBehind},
		{"foreign range", replicatedstate.ErrRequestLedgerRead, ReplicatedRefusal, ReplicatedRefusalRequestLedgerReadMalformed},
	} {
		owner.err, owner.result = test.err, raftservice.OpenRequestScanResult{}
		response = testReplicatedServer(owner).executeReplicated(t.Context(), request)
		if response.Kind != test.kind || response.Refusal != test.refusal || len(response.Value) != 0 ||
			!validReplicatedResponse(response) {
			t.Fatalf("%s: response=%+v", test.name, response)
		}
	}
	owner.err = nil
	owner.result = raftservice.OpenRequestScanResult{Applied: 12, Requests: testOpenRequests(t, 3)}
	response = testReplicatedServer(owner).executeReplicated(t.Context(), request)
	if response.Kind != ReplicatedRefusal || response.Refusal != ReplicatedRefusalUnavailable {
		t.Fatalf("oversized page response=%+v", response)
	}
	response = testReplicatedServer(owner.fakeReplicatedOwner).executeReplicated(t.Context(), request)
	if response.Kind != ReplicatedRefusal || response.Refusal != ReplicatedRefusalUnavailable {
		t.Fatalf("scan without owner support=%+v", response)
	}
}

// TestReplicatedOpenRequestScanCrossesEveryNativeFraming sends the scan
// through the borrowed and multiplexed encoders and a full page at the hard
// cap back through the plain and multiplexed response grammars.
func TestReplicatedOpenRequestScanCrossesEveryNativeFraming(t *testing.T) {
	state := testReplicatedServingState()
	fence := replicatedWireState(state).Fence
	request := testOpenRequestScanRequest(fence)
	request.OpenRequestScan = ReplicatedOpenRequestScanRequest{
		RangeIdentity: requestledger.Digest{0xa1}, MinimumApplied: 10, Limit: MaxReplicatedOpenRequestScanRows,
	}
	var borrowed, plain bytes.Buffer
	if err := EncodeReplicatedRequestBorrowed(&borrowed, request); err != nil {
		t.Fatal(err)
	}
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
		decodedMux.request.OpenRequestScan != request.OpenRequestScan ||
		decodedMux.request.Capability != request.Capability || decodedMux.request.Fence != request.Fence {
		t.Fatalf("mux request=%+v err=%v", decodedMux.request, err)
	}
	if canUseReplicatedRouteHandle(request) {
		t.Fatal("scan admitted to the compact request grammar")
	}
	entries := testOpenRequests(t, MaxReplicatedOpenRequestScanRows)
	owner := &fakeOpenRequestScanOwner{
		fakeReplicatedOwner: &fakeReplicatedOwner{state: state},
		result: raftservice.OpenRequestScanResult{
			Applied: 12, Requests: entries, Next: entries[len(entries)-1].Key,
		},
	}
	response := testReplicatedServer(owner).executeReplicated(t.Context(), request)
	if response.Kind != ReplicatedOpenRequestScanResult {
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
	if err != nil || decoded.Kind != ReplicatedOpenRequestScanResult || decoded.ReadApplied != 12 {
		t.Fatalf("decoded response=%+v err=%v", decoded, err)
	}
	opened, err := OpenReplicatedOpenRequestScanValue(decoded.Value)
	if err != nil || !slices.Equal(opened.Requests, entries) {
		t.Fatalf("decoded page entries=%d err=%v", len(opened.Requests), err)
	}
	var muxResponse bytes.Buffer
	if err := encoder.EncodeReplicatedMuxResponse(&muxResponse, 5, muxStatusOK, 0, response); err != nil {
		t.Fatal(err)
	}
	var muxDecoded ReplicatedResponse
	if _, _, ok, err := decodeReplicatedMuxResponsePayloadInto(muxResponse.Bytes()[10:], &muxDecoded, false); err != nil || !ok ||
		muxDecoded.Kind != ReplicatedOpenRequestScanResult || !bytes.Equal(muxDecoded.Value, response.Value) {
		t.Fatalf("mux response kind=%d ok=%t err=%v", muxDecoded.Kind, ok, err)
	}
}

func TestReplicatedOpenRequestScanAuthorizationUsesRecoveryCapability(t *testing.T) {
	gateway := authorizationNode(91)
	recovery := authorizationNode(92)
	ledger := authorizationNode(93)
	gate := authorizationGate(t, 11,
		serviceauthz.Entry{Node: gateway, Capabilities: serviceauthz.CapabilityDelegate},
		serviceauthz.Entry{Node: recovery, Capabilities: serviceauthz.CapabilityTransactionRecovery},
		serviceauthz.Entry{Node: ledger, Capabilities: serviceauthz.CapabilityExecutionPin | serviceauthz.CapabilityRequestLedger},
	)
	server := &ReplicatedServer{authorization: gate}
	request := testOpenRequestScanRequest(testReplicatedFence())
	if !server.authorizeReplicated(gateway, request) {
		t.Fatal("transaction-recovery principal denied the open-request scan")
	}
	request.Authority.Node = ledger
	if server.authorizeReplicated(gateway, request) {
		t.Fatal("request-ledger principal without recovery authority scanned open requests")
	}
	request.Authority.Node = recovery
	if server.authorizeReplicated(authorizationNode(94), request) {
		t.Fatal("non-delegate peer forwarded the open-request scan")
	}
	scope, ok := FrontendContinuationScopeForReplicatedRequest(request)
	if !ok || scope.Action != serviceauthz.FrontendActionGatewayTransactionRecovery ||
		scope.Operation != serviceauthz.ServiceOperationTransactionRecovery ||
		!replicatedRequestRequiresServiceScope(request) {
		t.Fatalf("scan service scope=%+v ok=%t", scope, ok)
	}
}
