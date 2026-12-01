package shardservice

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/resourceguard"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

type fakeResourceAdmission struct {
	readErr, writeErr error
}

func (admission *fakeResourceAdmission) AdmitRead() error  { return admission.readErr }
func (admission *fakeResourceAdmission) AdmitWrite() error { return admission.writeErr }

func TestReplicatedResourceAdmissionClassifiesOperations(t *testing.T) {
	tripped := errors.New("tripped")
	var (
		none     = serviceauthz.Capability(0)
		read     = serviceauthz.CapabilityDataRead
		write    = serviceauthz.CapabilityDataWrite
		topology = serviceauthz.CapabilityTopology
	)
	for _, test := range []struct {
		operation             ReplicatedOperation
		capability            serviceauthz.Capability
		readGated, writeGated bool
	}{
		{ReplicatedProbe, none, false, false},
		{ReplicatedProbe, write, false, false},
		{ReplicatedPropose, none, false, true},
		{ReplicatedPropose, write, false, true},
		{ReplicatedPropose, topology, false, false},
		{ReplicatedPropose, serviceauthz.CapabilityTransactionRecovery, false, false},
		{ReplicatedPropose, serviceauthz.CapabilityRequestLedger, false, false},
		{ReplicatedPropose, serviceauthz.CapabilityExecutionPin, false, false},
		{ReplicatedMembership, serviceauthz.CapabilityMembership, false, false},
		{ReplicatedReadLeader, none, true, false},
		{ReplicatedReadLeader, read, true, false},
		{ReplicatedReadLeader, topology, false, false},
		{ReplicatedReadFollower, read, true, false},
		{ReplicatedReadBatchLeader, read, true, false},
		{ReplicatedQueryLeader, read, true, false},
		{ReplicatedQueryLeader, topology, false, false},
		{ReplicatedTransactionRead, serviceauthz.CapabilityTransactionRecovery, false, false},
		{ReplicatedRequestLedgerRead, serviceauthz.CapabilityRequestLedger, false, false},
		{ReplicatedExecutionPinRead, serviceauthz.CapabilityExecutionPin, false, false},
		{ReplicatedRouteGateRead, topology, false, false},
		{ReplicatedRouteSettlement, topology, false, false},
	} {
		request := &ReplicatedRequest{Operation: test.operation, Capability: test.capability}
		server := testReplicatedServer(&fakeReplicatedOwner{})
		if err := server.BindResourceAdmission(&fakeResourceAdmission{readErr: tripped}); err != nil {
			t.Fatal(err)
		}
		if admitted := server.admitReplicatedResources(request) == ReplicatedRefusalNone; admitted == test.readGated {
			t.Errorf("operation %d capability %d read-tripped admitted=%v, want %v",
				test.operation, test.capability, admitted, !test.readGated)
		}
		server = testReplicatedServer(&fakeReplicatedOwner{})
		if err := server.BindResourceAdmission(&fakeResourceAdmission{writeErr: tripped}); err != nil {
			t.Fatal(err)
		}
		if admitted := server.admitReplicatedResources(request) == ReplicatedRefusalNone; admitted == test.writeGated {
			t.Errorf("operation %d capability %d write-tripped admitted=%v, want %v",
				test.operation, test.capability, admitted, !test.writeGated)
		}
	}
}

func TestReplicatedResourceAdmissionRefusesBeforeOwnerWork(t *testing.T) {
	fence := testReplicatedFence()
	command := testReplicatedCommand(t, fence)
	state := testReplicatedServingState()
	base := &fakeReplicatedOwner{state: state, readResult: raftservice.PointReadResult{
		Applied: state.Status.Applied, Found: true, Value: []byte("value"),
	}, result: raftservice.Result{Outcome: raftserve.Outcome{Code: raftserve.OutcomeCompletion}}}
	owner := &fakeAuthorizedReplicatedOwner{fakeReplicatedOwner: base}
	server := testReplicatedServer(owner)
	admission := &fakeResourceAdmission{readErr: resourceguard.ErrMemoryWatermarkExceeded,
		writeErr: resourceguard.ErrMemoryWatermarkExceeded}
	if err := server.BindResourceAdmission(admission); err != nil {
		t.Fatal(err)
	}
	wireFence := replicatedWireState(state).Fence
	read := &ReplicatedRequest{Operation: ReplicatedReadLeader, Fence: wireFence,
		Relation: 1, Key: []byte("key"), MinimumApplied: state.Status.Applied, MaxValueBytes: 1024}
	propose := &ReplicatedRequest{Operation: ReplicatedPropose, Fence: fence, Command: command}
	for _, request := range []*ReplicatedRequest{read, propose} {
		response := server.executeReplicated(context.Background(), request)
		if response.Kind != ReplicatedRefusal || response.Refusal != ReplicatedRefusalMemoryPressure ||
			response.HasState || !validReplicatedResponse(response) {
			t.Fatalf("operation %d refused response = %+v", request.Operation, response)
		}
		// The refusal must survive the wire grammar unchanged.
		var frame bytes.Buffer
		if err := EncodeReplicatedResponse(&frame, response); err != nil {
			t.Fatalf("encode refusal: %v", err)
		}
		decoded, err := DecodeReplicatedResponse(&frame)
		if err != nil || decoded.Kind != ReplicatedRefusal || decoded.Refusal != ReplicatedRefusalMemoryPressure || decoded.HasState {
			t.Fatalf("decoded refusal = %+v, %v", decoded, err)
		}
	}
	if owner.probeCalls.Load() != 0 || owner.authorizedCalls.Load() != 0 {
		t.Fatalf("refused requests reached the owner: probes=%d submissions=%d",
			owner.probeCalls.Load(), owner.authorizedCalls.Load())
	}
	// The owner-side executor below the dispatch gates is not itself gated;
	// DispatchReplicated and the socket paths gate before reaching it
	// (TestReplicatedResourceAdmissionGatesInProcessDispatch).
	if response := server.executeReplicatedAuthenticatedCallDirect(context.Background(), read, false, nil, false, nil); response.Kind != ReplicatedReadFound {
		t.Fatalf("in-process read under memory pressure = %+v, want served", response)
	}
	probe := &ReplicatedRequest{Operation: ReplicatedProbe, Fence: wireFence}
	if response := server.executeReplicated(context.Background(), probe); response.Kind != ReplicatedHandshake {
		t.Fatalf("probe under memory pressure = %+v, want handshake", response)
	}
	if got := server.Stats().ResourceRejected; got != 2 {
		t.Fatalf("ResourceRejected = %d, want 2", got)
	}

	// Disk floor only: reads proceed, proposals are refused as disk pressure.
	admission.readErr = nil
	admission.writeErr = resourceguard.ErrDiskWatermarkExceeded
	if response := server.executeReplicated(context.Background(), read); response.Kind != ReplicatedReadFound {
		t.Fatalf("read with only disk tripped = %+v", response)
	}
	if response := server.executeReplicated(context.Background(), propose); response.Refusal != ReplicatedRefusalDiskPressure ||
		!validReplicatedResponse(response) {
		t.Fatalf("propose with disk tripped = %+v", response)
	}
}

func TestReplicatedResourceAdmissionBindsOnlyBeforeServing(t *testing.T) {
	server := testReplicatedServer(&fakeReplicatedOwner{})
	if err := server.BindResourceAdmission(nil); !errors.Is(err, ErrReplicatedWire) {
		t.Fatalf("nil admission = %v", err)
	}
	server.state.Store(replicatedServerRunning)
	if err := server.BindResourceAdmission(&fakeResourceAdmission{}); !errors.Is(err, ErrReplicatedWire) {
		t.Fatalf("bind while running = %v", err)
	}
}

func TestReplicatedResourceAdmissionAdmitPathAllocatesNothing(t *testing.T) {
	server := testReplicatedServer(&fakeReplicatedOwner{})
	guard := resourceguard.New(resourceguard.Options{MaxMemoryBytes: 1 << 62, SampleInterval: time.Hour})
	if err := server.BindResourceAdmission(guard); err != nil {
		t.Fatal(err)
	}
	propose := &ReplicatedRequest{Operation: ReplicatedPropose, Capability: serviceauthz.CapabilityDataWrite}
	query := &ReplicatedRequest{Operation: ReplicatedQueryLeader, Capability: serviceauthz.CapabilityDataRead}
	if allocs := testing.AllocsPerRun(1000, func() {
		if server.admitReplicatedResources(propose) != ReplicatedRefusalNone ||
			server.admitReplicatedResources(query) != ReplicatedRefusalNone {
			t.Fatal("untripped guard refused")
		}
	}); allocs != 0 {
		t.Fatalf("admit path allocations = %v, want 0", allocs)
	}
}

func TestReplicatedResourceAdmissionGatesInProcessDispatch(t *testing.T) {
	state := testReplicatedServingState()
	owner := &fakeReplicatedOwner{state: state, readResult: raftservice.PointReadResult{
		Applied: state.Status.Applied, Found: true, Value: []byte("value"),
	}}
	fixture := bindSemanticServer(t, owner, time.Second)
	admission := &fakeResourceAdmission{readErr: resourceguard.ErrMemoryWatermarkExceeded}
	if err := fixture.server.BindResourceAdmission(admission); err != nil {
		t.Fatal(err)
	}
	read := ReplicatedCall{Request: ReplicatedRequest{Operation: ReplicatedReadLeader, Authority: fixture.actor,
		Capability: serviceauthz.CapabilityDataRead, Fence: replicatedWireState(state).Fence,
		Relation: 1, Key: []byte("key"), MinimumApplied: state.Status.Applied, MaxValueBytes: 1024}}
	// The in-process refusal is the same typed resource refusal the socket
	// path sends, never the leadership-shaped Unavailable.
	requireSemanticResponse(t, fixture, read, ReplicatedRefusal, ReplicatedRefusalMemoryPressure)
	if got := fixture.server.Stats().ResourceRejected; got != 1 {
		t.Fatalf("ResourceRejected = %d, want 1", got)
	}
	// Control traffic is never gated, in process or over a socket.
	requireSemanticResponse(t, fixture, fixture.probe(), ReplicatedHandshake, ReplicatedRefusalNone)
	if got := fixture.server.frames.used.Load(); got != 0 {
		t.Fatalf("refused dispatch leaked frame bytes: %d", got)
	}
}
