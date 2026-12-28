package shardservice

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/routegate"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

type replicatedTLSWriteMeter struct {
	net.Conn
	writes atomic.Uint64
}

func (meter *replicatedTLSWriteMeter) Write(p []byte) (int, error) {
	meter.writes.Add(1)
	return meter.Conn.Write(p)
}

type replicatedBorrowedWriteRecorder struct {
	bytes    []byte
	retained []byte
	retain   bool
	writes   int
	maxWrite int
	err      error
}

func (recorder *replicatedBorrowedWriteRecorder) Write(p []byte) (int, error) {
	recorder.writes++
	if recorder.retain {
		recorder.retained = p
		recorder.bytes = append(recorder.bytes, p...)
	} else {
		recorder.bytes = append(recorder.bytes, p...)
	}
	n := len(p)
	if recorder.maxWrite >= 0 && recorder.maxWrite < n {
		n = recorder.maxWrite
	}
	return n, recorder.err
}

func TestEncodeReplicatedRequestBorrowedCoalescesAndClearsSmallFrame(t *testing.T) {
	request := &ReplicatedRequest{Operation: ReplicatedReadLeader, Fence: testReplicatedFence(),
		Relation: 1, Key: []byte("key"), MinimumApplied: 1, MaxValueBytes: 1024}
	var canonical bytes.Buffer
	if err := EncodeReplicatedRequest(&canonical, request); err != nil {
		t.Fatal(err)
	}
	recorder := &replicatedBorrowedWriteRecorder{maxWrite: -1, retain: true}
	if err := EncodeReplicatedRequestBorrowed(recorder, request); err != nil {
		t.Fatal(err)
	}
	if recorder.writes != 1 {
		t.Fatalf("small frame writes=%d, want 1", recorder.writes)
	}
	if recorder.retained == nil {
		t.Fatal("small frame did not use the retained writer")
	}
	if !bytes.Equal(recorder.bytes, canonical.Bytes()) {
		t.Fatal("coalesced frame differs from canonical frame")
	}
	for _, value := range recorder.retained[:cap(recorder.retained)] {
		if value != 0 {
			t.Fatal("borrowed scratch retained frame bytes")
		}
	}
}

func TestEncodeReplicatedRequestBorrowedKeepsLargeScatter(t *testing.T) {
	request := &ReplicatedRequest{Operation: ReplicatedQueryLeader, Authority: serviceauthz.Authority{Node: rafttransport.NodeID{1}, Generation: 1}, Capability: serviceauthz.CapabilityDataRead,
		Fence: testReplicatedFence(), MaxValueBytes: 1024,
		Query: bytes.Repeat([]byte{'q'}, replicatedBorrowedCoalesceBytes)}
	var canonical bytes.Buffer
	if err := EncodeReplicatedRequest(&canonical, request); err != nil {
		t.Fatal(err)
	}
	recorder := &replicatedBorrowedWriteRecorder{maxWrite: -1}
	if err := EncodeReplicatedRequestBorrowed(recorder, request); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(recorder.bytes, canonical.Bytes()) {
		t.Fatal("scatter frame differs from canonical frame")
	}
	if recorder.writes != 2 {
		t.Fatalf("large frame writes=%d, want 2", recorder.writes)
	}
	if got := bytes.Count(recorder.bytes, []byte{'q'}); got != len(request.Query) {
		t.Fatalf("scatter payload bytes=%d, want %d", got, len(request.Query))
	}
}

func TestEncodeReplicatedRequestBorrowedPreservesWriteErrors(t *testing.T) {
	request := &ReplicatedRequest{Operation: ReplicatedReadLeader, Fence: testReplicatedFence(),
		Relation: 1, Key: []byte("key"), MinimumApplied: 1, MaxValueBytes: 1024}
	wantErr := errors.New("write failed")
	for _, test := range []struct {
		name     string
		maxWrite int
		err      error
		wantErr  error
	}{
		{name: "writer error", maxWrite: -1, err: wantErr, wantErr: wantErr},
		{name: "short write", maxWrite: 1, wantErr: io.ErrShortWrite},
	} {
		t.Run(test.name, func(t *testing.T) {
			recorder := &replicatedBorrowedWriteRecorder{maxWrite: test.maxWrite, err: test.err}
			if err := EncodeReplicatedRequestBorrowed(recorder, request); !errors.Is(err, test.wantErr) {
				t.Fatalf("error=%v, want %v", err, test.wantErr)
			}
		})
	}
}

func BenchmarkReplicatedRequestTLSOneMiB(b *testing.B) {
	fence := testReplicatedFence()
	request := &ReplicatedRequest{Operation: ReplicatedPropose, Fence: fence,
		Command: testReplicatedCommandValue(b, fence, bytes.Repeat([]byte{'x'}, 1<<20))}
	authority := newShardTLSAuthority(b)
	serverIdentity := shardPeerIdentity(19, 41)
	clientIdentity := shardPeerIdentity(19, 61)
	serverProfile := authority.profile(b, serverIdentity)
	clientProfile := authority.profile(b, clientIdentity)
	deadline := func() time.Time { return time.Now().Add(5 * time.Second) }
	benchmarks := []struct {
		name   string
		encode func(io.Writer, *ReplicatedRequest) error
	}{
		{"contiguous", EncodeReplicatedRequest},
		{"borrowed_two_write_tls", EncodeReplicatedRequestBorrowed},
	}
	for _, benchmark := range benchmarks {
		b.Run(benchmark.name, func(b *testing.B) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				b.Fatal(err)
			}
			serverDone := make(chan error, 1)
			go func() {
				raw, err := listener.Accept()
				if err != nil {
					serverDone <- err
					return
				}
				connection, err := serverProfile.Server(context.Background(), raw, rafttransport.TrafficShardNative, deadline)
				if err != nil {
					serverDone <- err
					return
				}
				_, err = io.Copy(io.Discard, connection)
				_ = connection.Close()
				serverDone <- err
			}()
			raw, err := net.Dial("tcp", listener.Addr().String())
			if err != nil {
				b.Fatal(err)
			}
			meter := &replicatedTLSWriteMeter{Conn: raw}
			connection, err := clientProfile.Client(context.Background(), meter, serverIdentity.Node, rafttransport.TrafficShardNative, deadline)
			if err != nil {
				b.Fatal(err)
			}
			baselineWrites := meter.writes.Load()
			b.ReportAllocs()
			b.SetBytes(int64(len(request.Command)))
			b.ResetTimer()
			for index := 0; index < b.N; index++ {
				if err := benchmark.encode(connection, request); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(meter.writes.Load()-baselineWrites)/float64(b.N), "tlswrites/op")
			_ = connection.Close()
			_ = listener.Close()
			if err := <-serverDone; err != nil {
				b.Fatal(err)
			}
		})
	}
}

func TestReplicatedNativeWireRoundTripAndCanonicalFences(t *testing.T) {
	fence := testReplicatedFence()
	command := testReplicatedCommand(t, fence)
	batch, err := replicatedstate.AppendPointReadBatch(nil, []replicatedstate.PointRead{
		{Relation: 1, Key: []byte("a")}, {Relation: 2, Key: []byte("b")},
	})
	if err != nil {
		t.Fatal(err)
	}
	authority := serviceauthz.Authority{Node: rafttransport.NodeID{31}, Generation: 17}
	for _, request := range []*ReplicatedRequest{
		{Operation: ReplicatedProbe, Authority: authority, Capability: serviceauthz.CapabilityDataRead, Fence: ReplicatedFence{
			Group: fence.Group, AllocationGeneration: fence.AllocationGeneration, Command: fence.Command,
		}},
		{Operation: ReplicatedPropose, Authority: authority, Capability: serviceauthz.CapabilityDataWrite, Fence: fence, Command: command},
		{Operation: ReplicatedMembership, Authority: authority, Capability: serviceauthz.CapabilityMembership, Fence: fence, Membership: ReplicatedMembershipRequest{
			Kind: raftservice.MembershipAddLearner, TransitionID: [16]byte{3},
			MetadataEpoch: 5, CatalogGeneration: 7, ExpectedReplicaSetVersion: 1,
			SourceMember: fence.MemberID, TargetMember: fence.MemberID + 1,
		}},
		{Operation: ReplicatedReadLeader, Authority: authority, Capability: serviceauthz.CapabilityDataRead, Fence: fence, Relation: 1,
			Key: []byte{0, 1}, MinimumApplied: 7, MaxValueBytes: 4096},
		{Operation: ReplicatedReadFollower, Authority: authority, Capability: serviceauthz.CapabilityDataRead, Fence: fence, Relation: 2,
			Key: []byte{2, 1, 0}, MinimumApplied: 9, MaxValueBytes: 8192},
		{Operation: ReplicatedReadBatchLeader, Authority: authority,
			Capability: serviceauthz.CapabilityDataRead, Fence: fence,
			BatchRead: batch, MinimumApplied: 11, MaxValueBytes: 16384},
	} {
		var encoded bytes.Buffer
		if err := EncodeReplicatedRequest(&encoded, request); err != nil {
			t.Fatal(err)
		}
		var borrowed bytes.Buffer
		if err := EncodeReplicatedRequestBorrowed(&borrowed, request); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(borrowed.Bytes(), encoded.Bytes()) {
			t.Fatal("borrowed request differs from canonical contiguous frame")
		}
		decoded, err := DecodeReplicatedRequest(&encoded)
		if err != nil {
			t.Fatal(err)
		}
		if decoded.Operation != request.Operation || decoded.Authority != request.Authority ||
			decoded.Capability != request.Capability || decoded.Fence != request.Fence ||
			!bytes.Equal(decoded.Command, request.Command) || decoded.Membership != request.Membership ||
			decoded.Relation != request.Relation || !bytes.Equal(decoded.Key, request.Key) ||
			!bytes.Equal(decoded.BatchRead, request.BatchRead) ||
			decoded.MinimumApplied != request.MinimumApplied ||
			decoded.MaxValueBytes != request.MaxValueBytes {
			t.Fatalf("request round trip = %+v", decoded)
		}
		if len(decoded.Command) != 0 && cap(decoded.Command) != len(decoded.Command) {
			t.Fatal("decoded command retained writable trailing frame capacity")
		}
	}

	completion := testReplicatedCompletion(t, fence, 2)
	state := ReplicatedMemberState{
		Fence: fence, LeaderID: fence.MemberID, Commit: 9, Applied: 8,
		CheckpointApplied: 7,
	}
	responses := []*ReplicatedResponse{
		{Kind: ReplicatedHandshake, HasState: true, State: state},
		{Kind: ReplicatedCompletion, HasState: true, State: state,
			RequestDigest: [32]byte{1},
			Outcome: raftserve.Outcome{Code: raftserve.OutcomeCompletion,
				AppliedIndex: 8, CompletionAppliedSequence: 2,
				CompletionBytes: len(completion)}, Completion: completion},
		{Kind: ReplicatedNotLeader, HasState: true, State: state},
		{Kind: ReplicatedOutcomeUnknown, HasState: true, State: state},
		{Kind: ReplicatedMembershipAccepted, HasState: true, State: state},
		{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalProposalRefused,
			HasState: true, State: state},
		{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalReadBehind,
			HasState: true, State: state},
		{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalReadBufferBound,
			HasState: true, State: state},
		{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalReadIntentActive,
			HasState: true, State: state},
		{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalDeterministic,
			HasState: true, State: state, RequestDigest: [32]byte{1}, Outcome: raftserve.Outcome{
				Code: raftserve.OutcomeSessionEpoch, AppliedIndex: 8}},
	}
	for _, response := range responses {
		var encoded bytes.Buffer
		if err := EncodeReplicatedResponse(&encoded, response); err != nil {
			t.Fatalf("encode %+v: %v", response, err)
		}
		decoded, err := DecodeReplicatedResponse(&encoded)
		if err != nil {
			t.Fatal(err)
		}
		if decoded.Kind != response.Kind || decoded.Refusal != response.Refusal ||
			decoded.HasState != response.HasState ||
			decoded.State != response.State || decoded.Outcome != response.Outcome ||
			decoded.RequestDigest != response.RequestDigest ||
			!bytes.Equal(decoded.Completion, response.Completion) {
			t.Fatalf("response round trip = %+v, want %+v", decoded, response)
		}
	}
}

func TestReplicatedBatchReadWirePreservesBitmapLengthsAndEmptyFound(t *testing.T) {
	packedRequest, err := replicatedstate.AppendPointReadBatch(nil, []replicatedstate.PointRead{
		{Relation: 1, Key: []byte("a")}, {Relation: 2, Key: []byte("b")},
		{Relation: 1, Key: []byte("c")},
	})
	if err != nil {
		t.Fatal(err)
	}
	request := &ReplicatedRequest{Operation: ReplicatedReadBatchLeader,
		Fence: testReplicatedFence(), BatchRead: packedRequest,
		MinimumApplied: 7, MaxValueBytes: 4096}
	var frame bytes.Buffer
	if err := EncodeReplicatedRequestBorrowed(&frame, request); err != nil {
		t.Fatal(err)
	}
	decoded, err := DecodeReplicatedRequest(&frame)
	if err != nil || !bytes.Equal(decoded.BatchRead, packedRequest) {
		t.Fatalf("decoded=%+v err=%v", decoded, err)
	}

	// count=3, bitmap positions 0 and 1 found, lengths 5,0,0, payload alpha.
	value := binary.LittleEndian.AppendUint32(nil, 3)
	value = append(value, 0b00000011)
	value = binary.LittleEndian.AppendUint32(value, 5)
	value = binary.LittleEndian.AppendUint32(value, 0)
	value = binary.LittleEndian.AppendUint32(value, 0)
	value = append(value, "alpha"...)
	fence := request.Fence
	response := &ReplicatedResponse{Kind: ReplicatedReadBatchResult, HasState: true,
		State: ReplicatedMemberState{Fence: fence, LeaderID: fence.MemberID,
			Commit: 9, Applied: 9, CheckpointApplied: 8},
		ReadApplied: 9, Value: value}
	frame.Reset()
	if err := EncodeReplicatedResponse(&frame, response); err != nil {
		t.Fatal(err)
	}
	opened, err := DecodeReplicatedResponse(&frame)
	if err != nil || opened.Kind != ReplicatedReadBatchResult ||
		!bytes.Equal(opened.Value, value) {
		t.Fatalf("opened=%+v err=%v", opened, err)
	}
	view, err := replicatedstate.OpenPointReadBatchValue(opened.Value)
	if err != nil {
		t.Fatal(err)
	}
	if raw, found, ok := view.Lookup(0); !ok || !found || string(raw) != "alpha" {
		t.Fatalf("first raw=%q found=%v ok=%v", raw, found, ok)
	}
	if raw, found, ok := view.Lookup(1); !ok || !found || len(raw) != 0 {
		t.Fatalf("empty raw=%q found=%v ok=%v", raw, found, ok)
	}
	if _, found, ok := view.Lookup(2); !ok || found {
		t.Fatalf("miss found=%v ok=%v", found, ok)
	}
}

func BenchmarkReplicatedMembershipWire(b *testing.B) {
	request := &ReplicatedRequest{Operation: ReplicatedMembership, Fence: testReplicatedFence(),
		Membership: ReplicatedMembershipRequest{Kind: raftservice.MembershipPromoteVoter,
			TransitionID: [16]byte{4}, MetadataEpoch: 5, CatalogGeneration: 6,
			ExpectedReplicaSetVersion: 7, SourceMember: 1, TargetMember: 2}}
	var encoded bytes.Buffer
	if err := EncodeReplicatedRequest(&encoded, request); err != nil {
		b.Fatal(err)
	}
	data := encoded.Bytes()
	b.ReportAllocs()
	b.SetBytes(int64(len(data)))
	b.ResetTimer()
	for range b.N {
		decoded, err := DecodeReplicatedRequest(bytes.NewReader(data))
		if err != nil || decoded.Membership.TargetMember != 2 {
			b.Fatal(err)
		}
	}
}

func TestReplicatedMembershipDecodeAllocationBound(t *testing.T) {
	request := &ReplicatedRequest{Operation: ReplicatedMembership, Fence: testReplicatedFence(),
		Membership: ReplicatedMembershipRequest{Kind: raftservice.MembershipAddLearner,
			TransitionID: [16]byte{5}, MetadataEpoch: 6, CatalogGeneration: 7,
			ExpectedReplicaSetVersion: 1, SourceMember: 7, TargetMember: 8}}
	var encoded bytes.Buffer
	if err := EncodeReplicatedRequest(&encoded, request); err != nil {
		t.Fatal(err)
	}
	if got := encoded.Len() - 5; got != replicatedMembershipRequestBodyBytes {
		t.Fatalf("membership body=%d, want exact %d", got, replicatedMembershipRequestBodyBytes)
	}
	data := encoded.Bytes()
	var reader bytes.Reader
	allocations := alloctest.PerRun(1000, func() {
		reader.Reset(data)
		decoded, err := DecodeReplicatedRequest(&reader)
		if err != nil || decoded.Membership.TargetMember != 8 {
			panic("membership decode")
		}
	})
	if allocations > 4 {
		t.Fatalf("membership decode allocations = %.1f, want <= 4", allocations)
	}
}

func TestReplicatedMembershipPreflightsExactBodyBeforeAllocation(t *testing.T) {
	var header [5]byte
	header[0] = tagReplicatedMembershipRequest
	binary.BigEndian.PutUint32(header[1:], uint32(4+replicatedMembershipRequestBodyBytes+1))
	var reader bytes.Reader
	allocations := alloctest.PerRun(1000, func() {
		reader.Reset(header[:])
		if _, err := DecodeReplicatedRequest(&reader); !errors.Is(err, ErrReplicatedWire) {
			panic("membership preflight")
		}
	})
	if allocations > 1 {
		t.Fatalf("oversized membership preflight allocations = %.1f, want <= 1", allocations)
	}
	binary.BigEndian.PutUint32(header[1:], uint32(4+replicatedMembershipRequestBodyBytes))
	badPrefix := append(header[:], replicatedWireVersion+1, byte(ReplicatedMembership))
	allocations = alloctest.PerRun(1000, func() {
		reader.Reset(badPrefix)
		if _, err := DecodeReplicatedRequest(&reader); !errors.Is(err, ErrReplicatedWire) {
			panic("membership prefix preflight")
		}
	})
	if allocations > 2 {
		t.Fatalf("bad membership prefix allocations = %.1f, want <= 2", allocations)
	}
}

func TestReplicatedDeterministicRefusalRequiresAppliedWitness(t *testing.T) {
	state := ReplicatedMemberState{
		Fence: testReplicatedFence(), LeaderID: testReplicatedFence().MemberID,
		Commit: 8, Applied: 8, CheckpointApplied: 7,
	}
	for code := raftserve.OutcomePending; code <= raftserve.OutcomeProposalAbandoned; code++ {
		response := &ReplicatedResponse{
			Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalDeterministic,
			HasState: true, State: state, RequestDigest: [32]byte{1},
			Outcome: raftserve.Outcome{Code: code, AppliedIndex: 8},
		}
		valid := response.valid()
		want := code > raftserve.OutcomeCompletion && code < raftserve.OutcomeProposalRefused
		if valid != want {
			t.Fatalf("outcome %d valid=%t want=%t", code, valid, want)
		}
	}
	valid := &ReplicatedResponse{
		Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalDeterministic,
		HasState: true, State: state, RequestDigest: [32]byte{1},
		Outcome: raftserve.Outcome{Code: raftserve.OutcomeSessionEpoch, AppliedIndex: 8},
	}
	invalid := []raftserve.Outcome{
		{Code: raftserve.OutcomeSessionEpoch},
		{Code: raftserve.OutcomeSessionEpoch, AppliedIndex: 9},
		{Code: raftserve.OutcomeSessionEpoch, AppliedIndex: 8, CompletionAppliedSequence: 1},
		{Code: raftserve.OutcomeSessionEpoch, AppliedIndex: 8, CompletionBytes: 1},
	}
	if !valid.valid() {
		t.Fatal("valid applied refusal was rejected")
	}
	missingDigest := *valid
	missingDigest.RequestDigest = [32]byte{}
	if missingDigest.valid() {
		t.Fatal("applied refusal without an exact request digest was accepted")
	}
	for _, outcome := range invalid {
		candidate := *valid
		candidate.Outcome = outcome
		if candidate.valid() {
			t.Fatalf("invalid applied witness accepted: %+v", outcome)
		}
	}
}

func TestReplicatedNativeWireRejectsSQLShapedAndCrossGroupPayloads(t *testing.T) {
	fence := testReplicatedFence()
	command := testReplicatedCommand(t, fence)
	authority := serviceauthz.Authority{Node: rafttransport.NodeID{9}, Generation: 1}
	invalid := []*ReplicatedRequest{
		{Operation: ReplicatedProbe, Fence: fence},
		{Operation: ReplicatedPropose, Fence: fence},
		{Operation: ReplicatedPropose, Fence: fence, Command: []byte("INSERT INTO docs")},
		{Operation: ReplicatedPropose, Authority: authority,
			Capability: serviceauthz.CapabilityDataWrite, Fence: fence,
			Command: testReplicatedTopologyCommand(t, fence)},
		{Operation: ReplicatedPropose, Authority: authority,
			Capability: serviceauthz.CapabilityTopology, Fence: fence, Command: command},
		{Operation: ReplicatedPropose, Fence: fence,
			Command: testReplicatedTopologyCommand(t, fence)},
	}
	changed := fence
	changed.Group.GroupID[0]++
	invalid = append(invalid, &ReplicatedRequest{
		Operation: ReplicatedPropose, Fence: changed, Command: command,
	})
	for _, request := range invalid {
		var encoded bytes.Buffer
		if err := EncodeReplicatedRequest(&encoded, request); err == nil {
			t.Fatalf("invalid request encoded: %+v", request)
		}
	}
}

func TestReplicatedProbeFenceRequiresExactCommandAndNoObservedIdentity(t *testing.T) {
	fence := testReplicatedFence()
	probe := &ReplicatedRequest{
		Operation:  ReplicatedProbe,
		Authority:  serviceauthz.Authority{Node: rafttransport.NodeID{9}, Generation: 1},
		Capability: serviceauthz.CapabilityDataRead,
		Fence: ReplicatedFence{Group: fence.Group, AllocationGeneration: fence.AllocationGeneration,
			Command: fence.Command},
	}
	var encoded bytes.Buffer
	if err := EncodeReplicatedRequest(&encoded, probe); err != nil {
		t.Fatalf("canonical probe rejected: %v", err)
	}
	decoded, err := DecodeReplicatedRequest(bytes.NewReader(encoded.Bytes()))
	if err != nil || decoded.Fence != probe.Fence {
		t.Fatalf("canonical probe round trip=%+v err=%v", decoded, err)
	}

	invalid := []struct {
		name   string
		mutate func(*ReplicatedRequest)
	}{
		{name: "missing command", mutate: func(request *ReplicatedRequest) {
			request.Fence.Command = raftservice.CommandFence{}
		}},
		{name: "member assertion", mutate: func(request *ReplicatedRequest) {
			request.Fence.MemberID = fence.MemberID
		}},
		{name: "store assertion", mutate: func(request *ReplicatedRequest) {
			request.Fence.StoreID = fence.StoreID
		}},
		{name: "incarnation assertion", mutate: func(request *ReplicatedRequest) {
			request.Fence.NodeIncarnation = fence.NodeIncarnation
		}},
		{name: "term assertion", mutate: func(request *ReplicatedRequest) {
			request.Fence.Term = fence.Term
		}},
		{name: "manifest invalid", mutate: func(request *ReplicatedRequest) {
			request.Fence.Command.RelationManifestDigest = [32]byte{}
		}},
	}
	for _, test := range invalid {
		t.Run(test.name, func(t *testing.T) {
			candidate := *probe
			test.mutate(&candidate)
			if err := ValidateReplicatedRequest(&candidate); err == nil {
				t.Fatalf("invalid probe accepted: %+v", candidate.Fence)
			}
		})
	}
}

func TestReplicatedProposalRecoveryCapabilityRequiresDataTransactionCommand(t *testing.T) {
	fence := testReplicatedFence()
	authority := serviceauthz.Authority{Node: rafttransport.NodeID{9}, Generation: 1}
	mutation := testReplicatedCommand(t, fence)
	transaction := testReplicatedTransactionCommandClass(
		t, fence, replication.CommandAuthorityData,
	)

	accepted := []struct {
		name       string
		authority  serviceauthz.Authority
		capability serviceauthz.Capability
		command    []byte
	}{
		{name: "plaintext mutation", command: mutation},
		{name: "data-write mutation", authority: authority,
			capability: serviceauthz.CapabilityDataWrite, command: mutation},
		{name: "plaintext transaction", command: transaction},
		{name: "data-write transaction", authority: authority,
			capability: serviceauthz.CapabilityDataWrite, command: transaction},
		{name: "recovery transaction", authority: authority,
			capability: serviceauthz.CapabilityTransactionRecovery, command: transaction},
	}
	for _, test := range accepted {
		t.Run(test.name, func(t *testing.T) {
			request := &ReplicatedRequest{
				Operation: ReplicatedPropose, Authority: test.authority,
				Capability: test.capability, Fence: fence, Command: test.command,
			}
			var encoded bytes.Buffer
			if err := EncodeReplicatedRequest(&encoded, request); err != nil {
				t.Fatalf("encode: %v", err)
			}
			decoded, err := DecodeReplicatedRequest(bytes.NewReader(encoded.Bytes()))
			if err != nil {
				t.Fatalf("decode: %v", err)
			}
			command, err := replication.OpenCommand(decoded.Command)
			if err != nil || command.AuthorityClass != replication.CommandAuthorityData {
				t.Fatalf("decoded command authority=%d err=%v",
					command.AuthorityClass, err)
			}
			wantKind := replication.CommandMutationBatch
			if bytes.Equal(test.command, transaction) {
				wantKind = replication.CommandTransaction
			}
			if command.Kind() != wantKind {
				t.Fatalf("decoded command kind=%d, want %d", command.Kind(), wantKind)
			}
		})
	}

	rejected := []struct {
		name       string
		capability serviceauthz.Capability
		command    []byte
	}{
		{name: "recovery ordinary mutation",
			capability: serviceauthz.CapabilityTransactionRecovery, command: mutation},
		{name: "recovery topology transaction",
			capability: serviceauthz.CapabilityTransactionRecovery,
			command: testReplicatedTransactionCommandClass(
				t, fence, replication.CommandAuthorityTopology,
			)},
	}
	for _, test := range rejected {
		t.Run(test.name, func(t *testing.T) {
			request := &ReplicatedRequest{
				Operation: ReplicatedPropose, Authority: authority,
				Capability: test.capability, Fence: fence, Command: test.command,
			}
			var encoded bytes.Buffer
			if err := EncodeReplicatedRequest(&encoded, request); !errors.Is(err, ErrReplicatedWire) {
				t.Fatalf("encode error=%v, want %v", err, ErrReplicatedWire)
			}

			// Produce a canonical proposal with its ordinary capability, then
			// tamper only the fixed capability field. The decoder must inspect
			// the authenticated command envelope instead of trusting the wire
			// capability in isolation.
			request.Capability = serviceauthz.CapabilityDataWrite
			if command, err := replication.OpenCommand(request.Command); err != nil {
				t.Fatal(err)
			} else if command.AuthorityClass == replication.CommandAuthorityTopology {
				request.Capability = serviceauthz.CapabilityTopology
			}
			encoded.Reset()
			if err := EncodeReplicatedRequest(&encoded, request); err != nil {
				t.Fatalf("encode canonical base: %v", err)
			}
			frame := encoded.Bytes()
			const capabilityOffset = 5 + 1 + 1 + 16 + 8
			binary.BigEndian.PutUint64(frame[capabilityOffset:capabilityOffset+8],
				uint64(serviceauthz.CapabilityTransactionRecovery))
			if _, err := DecodeReplicatedRequest(bytes.NewReader(frame)); !errors.Is(err, ErrReplicatedWire) {
				t.Fatalf("decode error=%v, want %v", err, ErrReplicatedWire)
			}
		})
	}
}

func TestReplicatedProposalRequestLedgerCapabilityIsNarrow(t *testing.T) {
	fence := testReplicatedFence()
	authority := serviceauthz.Authority{Node: rafttransport.NodeID{9}, Generation: 1}
	ledger := testReplicatedRequestLedgerCommand(t, fence)
	request := &ReplicatedRequest{
		Operation: ReplicatedPropose, Authority: authority,
		Capability: serviceauthz.CapabilityRequestLedger, Fence: fence, Command: ledger,
	}
	var encoded bytes.Buffer
	if err := EncodeReplicatedRequest(&encoded, request); err != nil {
		t.Fatalf("request-ledger proposal: %v", err)
	}
	for _, capability := range []serviceauthz.Capability{
		0, serviceauthz.CapabilityDataWrite, serviceauthz.CapabilityTopology,
		serviceauthz.CapabilityTransactionRecovery,
	} {
		candidate := *request
		candidate.Capability = capability
		if capability == 0 {
			candidate.Authority = serviceauthz.Authority{}
		}
		encoded.Reset()
		if err := EncodeReplicatedRequest(&encoded, &candidate); !errors.Is(err, ErrReplicatedWire) {
			t.Fatalf("capability %d admitted ledger command: %v", capability, err)
		}
	}
	request.Command = testReplicatedCommand(t, fence)
	encoded.Reset()
	if err := EncodeReplicatedRequest(&encoded, request); !errors.Is(err, ErrReplicatedWire) {
		t.Fatalf("request-ledger capability admitted data command: %v", err)
	}

	request.Command = testReplicatedRequestLedgerCommandForPrincipal(
		t, fence, rafttransport.NodeID{8},
	)
	encoded.Reset()
	if err := EncodeReplicatedRequest(&encoded, request); err != nil {
		t.Fatalf("gateway service could not carry a distinct inner subject: %v", err)
	}
	wrongService := *request
	wrongService.Authority.Node = rafttransport.NodeID{8}
	encoded.Reset()
	if err := EncodeReplicatedRequest(&encoded, &wrongService); !errors.Is(err, ErrReplicatedWire) {
		t.Fatalf("mismatched outer service client identity admitted: %v", err)
	}
}

func TestReplicatedProposalExecutionPinCapabilityIsClosedAndIndependent(t *testing.T) {
	for _, class := range []replication.CommandAuthorityClass{
		replication.CommandAuthorityExecutionSession,
	} {
		t.Run(string(rune('0'+class)), func(t *testing.T) {
			testExecutionPinCapability(t, class)
		})
	}
}

func testExecutionPinCapability(t *testing.T, class replication.CommandAuthorityClass) {
	t.Helper()
	fence := testReplicatedFence()
	authority := serviceauthz.Authority{Node: rafttransport.NodeID{12}, Generation: 1}
	execution := testReplicatedExecutionPinCommand(t, fence, class)
	request := &ReplicatedRequest{
		Operation: ReplicatedPropose, Authority: authority,
		Capability: serviceauthz.CapabilityExecutionPin, Fence: fence, Command: execution,
	}
	var encoded bytes.Buffer
	if err := EncodeReplicatedRequest(&encoded, request); err != nil {
		t.Fatal(err)
	}
	decoded, err := DecodeReplicatedRequest(bytes.NewReader(encoded.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	command, err := replication.OpenCommand(decoded.Command)
	if err != nil || command.Kind() != replication.CommandExecutionPin ||
		command.AuthorityClass != class {
		t.Fatalf("decoded execution pin = %+v, %v", command, err)
	}
	for _, rejected := range []*ReplicatedRequest{
		{Operation: ReplicatedPropose,
			Authority:  serviceauthz.Authority{Node: rafttransport.NodeID{13}, Generation: 1},
			Capability: serviceauthz.CapabilityExecutionPin, Fence: fence, Command: execution},
		{Operation: ReplicatedPropose,
			Authority:  serviceauthz.Authority{Node: rafttransport.NodeID{12}, Generation: 2},
			Capability: serviceauthz.CapabilityExecutionPin, Fence: fence, Command: execution},
		{Operation: ReplicatedPropose, Authority: authority,
			Capability: serviceauthz.CapabilityTopology, Fence: fence, Command: execution},
		{Operation: ReplicatedPropose, Authority: authority,
			Capability: serviceauthz.CapabilityDataWrite, Fence: fence, Command: execution},
		{Operation: ReplicatedPropose, Authority: authority,
			Capability: serviceauthz.CapabilityExecutionPin, Fence: fence,
			Command: testReplicatedTopologyCommand(t, fence)},
	} {
		encoded.Reset()
		if err := EncodeReplicatedRequest(&encoded, rejected); !errors.Is(err, ErrReplicatedWire) {
			t.Fatalf("cross-authority command encoded: %v", err)
		}
	}
}

func TestReplicatedPointReadWirePreservesFoundEmptyAndMiss(t *testing.T) {
	fence := testReplicatedFence()
	request := &ReplicatedRequest{
		Operation: ReplicatedReadFollower, Fence: fence, Relation: 2,
		Key: []byte{0, 1, 2}, MinimumApplied: 17, MaxValueBytes: 4096,
	}
	var encoded bytes.Buffer
	if err := EncodeReplicatedRequest(&encoded, request); err != nil {
		t.Fatal(err)
	}
	decoded, err := DecodeReplicatedRequest(bytes.NewReader(encoded.Bytes()))
	if err != nil || decoded.Operation != request.Operation || decoded.Fence != fence ||
		decoded.Relation != request.Relation || !bytes.Equal(decoded.Key, request.Key) ||
		decoded.MinimumApplied != request.MinimumApplied || decoded.MaxValueBytes != request.MaxValueBytes {
		t.Fatalf("decoded=%+v err=%v", decoded, err)
	}
	state := ReplicatedMemberState{Fence: fence, LeaderID: 9, Commit: 21, Applied: 20,
		CheckpointApplied: 19}
	for _, response := range []*ReplicatedResponse{
		{Kind: ReplicatedReadFound, HasState: true, State: state, ReadApplied: 20, Value: []byte{}},
		{Kind: ReplicatedReadMissing, HasState: true, State: state, ReadApplied: 20},
	} {
		encoded.Reset()
		if err := EncodeReplicatedResponse(&encoded, response); err != nil {
			t.Fatal(err)
		}
		got, decodeErr := DecodeReplicatedResponse(bytes.NewReader(encoded.Bytes()))
		if decodeErr != nil || got.Kind != response.Kind || got.ReadApplied != 20 || len(got.Value) != 0 {
			t.Fatalf("response=%+v err=%v", got, decodeErr)
		}
	}
}

func TestReplicatedResponseRequestBoundRejectsOversizeHeaderBeforeAllocation(t *testing.T) {
	request := &ReplicatedRequest{Operation: ReplicatedReadFollower,
		Fence: testReplicatedFence(), Relation: 1, Key: []byte("k"),
		MinimumApplied: 1, MaxValueBytes: 32}
	maximum, err := request.maxResponseBody()
	if err != nil {
		t.Fatal(err)
	}
	fence := request.Fence
	response := &ReplicatedResponse{Kind: ReplicatedReadFound, HasState: true,
		State: ReplicatedMemberState{Fence: fence, LeaderID: fence.MemberID,
			Commit: 9, Applied: 9, CheckpointApplied: 8},
		ReadApplied: 9, Value: bytes.Repeat([]byte{1}, 32)}
	var exact bytes.Buffer
	if err := EncodeReplicatedResponse(&exact, response); err != nil {
		t.Fatal(err)
	}
	if bodyBytes := exact.Len() - 5; bodyBytes != maximum {
		t.Fatalf("exact response body=%d, request ceiling=%d", bodyBytes, maximum)
	}
	if _, err := decodeReplicatedResponseLimit(bytes.NewReader(exact.Bytes()), maximum); err != nil {
		t.Fatalf("exact bounded response: %v", err)
	}
	response.Value = append(response.Value, 2)
	var oversized bytes.Buffer
	if err := EncodeReplicatedResponse(&oversized, response); err != nil {
		t.Fatal(err)
	}
	if _, err := decodeReplicatedResponseLimit(bytes.NewReader(oversized.Bytes()), maximum); !errors.Is(err, errFrameTooLarge) {
		t.Fatalf("oversized valid response error=%v", err)
	}
	var header [5]byte
	header[0] = tagReplicatedResponse
	binary.BigEndian.PutUint32(header[1:], uint32(maximum+1+4))
	allocs := alloctest.PerRun(1000, func() {
		if _, err := decodeReplicatedResponseLimit(bytes.NewReader(header[:]), maximum); !errors.Is(err, errFrameTooLarge) {
			panic(err)
		}
	})
	if allocs > 2 {
		t.Fatalf("oversize header control path allocated %.2f times", allocs)
	}
	var wait sync.WaitGroup
	wait.Add(32)
	for range 32 {
		go func() {
			defer wait.Done()
			if _, err := decodeReplicatedResponseLimit(bytes.NewReader(header[:]), maximum); !errors.Is(err, errFrameTooLarge) {
				t.Errorf("concurrent oversize error=%v", err)
			}
		}()
	}
	wait.Wait()
}

func TestReplicatedProposalResponseBoundCarriesTransactionCompletion(t *testing.T) {
	fence := testReplicatedFence()
	request := &ReplicatedRequest{
		Operation: ReplicatedPropose, Fence: fence,
		Command: testReplicatedCommand(t, fence),
	}
	maximum, err := request.maxResponseBody()
	if err != nil {
		t.Fatal(err)
	}
	if want := replicatedResponseFixedBodyBytes + replicatedstate.MaxCompletionEnvelopeBytes + max(replicatedstate.MaxMutationRefusalBytes, raftmodel.MaxNormalApplyReturnDocsBytes); maximum != want {
		t.Fatalf("proposal response bound = %d, want %d", maximum, want)
	}

	var result [36]byte
	result[0] = byte(distributedtxn.ReplicatedRoleTarget)
	result[1] = byte(distributedtxn.ReplicatedAbortReleaseTarget)
	result[2] = 2
	binary.LittleEndian.PutUint64(result[8:16], 4)
	if _, err := replicatedstate.OpenTransactionCompletionResult(
		replicatedstate.ResultApplied, result[:],
	); err != nil {
		t.Fatal(err)
	}
	completion, err := replication.AppendCompletionBytes(nil, replication.CompletionBytes{
		ClusterID:             replication.ID128(fence.Group.ClusterID),
		ClusterIncarnation:    replication.ID128(fence.Group.ClusterIncarnation),
		TopologyRecoveryEpoch: fence.Group.TopologyRecoveryEpoch,
		Distribution:          []byte("distribution"), Shard: []byte("shard"),
		AllocationGeneration:   fence.AllocationGeneration,
		ShardIncarnation:       replication.ID128(fence.Group.ShardIncarnation),
		GroupID:                replication.ID128(fence.Group.GroupID),
		ReplicaSetVersion:      fence.Command.ReplicaSetVersion,
		ActivePolicyGeneration: fence.Command.ActivePolicyGeneration,
		ProtectionEpoch:        fence.Command.ProtectionEpoch,
		RoutingVersion:         fence.Command.RoutingVersion,
		RouteGeneration:        fence.Command.RouteGeneration,
		Tenant:                 []byte("tenant"), ClientID: replication.ID128{1},
		ClientEpoch:    uint64(distributedtxn.ReplicatedRoleTarget),
		ClientSequence: 2, Fingerprint: replication.Digest{1},
		AppliedSequence: 9,
		ResultCode:      replicatedstate.ResultApplied,
		ResultFormat:    replicatedstate.ResultFormatTransaction,
		Storage:         replication.CompletionInline, ResultLength: uint64(len(result)),
		ResultDigest: replication.CompletionResultDigest(
			replicatedstate.ResultApplied, replicatedstate.ResultFormatTransaction, result[:],
		),
		InlineResult: result[:],
	})
	if err != nil {
		t.Fatal(err)
	}
	state := ReplicatedMemberState{
		Fence: fence, LeaderID: fence.MemberID,
		Commit: 9, Applied: 9, CheckpointApplied: 8,
	}
	response := &ReplicatedResponse{
		Kind: ReplicatedCompletion, HasState: true, State: state,
		RequestDigest: [32]byte{1}, Completion: completion,
		Outcome: raftserve.Outcome{
			Code: raftserve.OutcomeCompletion, AppliedIndex: 9,
			CompletionAppliedSequence: 9, CompletionBytes: len(completion),
		},
	}
	var encoded bytes.Buffer
	if err := EncodeReplicatedResponse(&encoded, response); err != nil {
		t.Fatal(err)
	}
	if bodyBytes := encoded.Len() - 5; bodyBytes > maximum {
		t.Fatalf("transaction response body = %d, proposal bound = %d", bodyBytes, maximum)
	}
	decoded, err := decodeReplicatedResponseLimit(bytes.NewReader(encoded.Bytes()), maximum)
	if err != nil || !bytes.Equal(decoded.Completion, completion) {
		t.Fatalf("bounded transaction completion = %dB, err=%v", len(decoded.Completion), err)
	}
}

func TestReplicatedCompletionWireValidatesFixedResultGrammar(t *testing.T) {
	fence := testReplicatedFence()
	state := ReplicatedMemberState{
		Fence: fence, LeaderID: fence.MemberID,
		Commit: 9, Applied: 9, CheckpointApplied: 8,
	}
	responseFor := func(completion []byte) *ReplicatedResponse {
		return &ReplicatedResponse{
			Kind: ReplicatedCompletion, HasState: true, State: state,
			RequestDigest: [32]byte{1}, Completion: completion,
			Outcome: raftserve.Outcome{
				Code: raftserve.OutcomeCompletion, AppliedIndex: 9,
				CompletionAppliedSequence: 9, CompletionBytes: len(completion),
			},
		}
	}

	valid := responseFor(testReplicatedCompletion(t, fence, 9))
	if !valid.valid() {
		t.Fatal("canonical mutation result was rejected")
	}
	if allocations := alloctest.PerRun(1000, func() {
		if !valid.valid() {
			panic("canonical mutation result rejected")
		}
	}); allocations != 0 {
		t.Fatalf("canonical completion validation allocations = %.1f, want 0", allocations)
	}
	gate, ok := routegate.NewMachine(1, routegate.MaxRetainedRecords)
	if !ok {
		t.Fatal("construct route gate")
	}
	gateCommand := routegate.Command{
		Operation: routegate.OperationBeginExclusive, Epoch: 1,
		Identity: routegate.Identity{1}, Binding: routegate.Binding{2},
	}
	var gateResult [routegate.OutcomeBytes]byte
	gateBytes, err := routegate.AppendOutcome(gateResult[:0], gate.Apply(gateCommand))
	if err != nil {
		t.Fatal(err)
	}
	validGate := responseFor(testReplicatedCompletionWithResult(
		t, fence, 9, replicatedstate.ResultRouteGate,
		replicatedstate.ResultFormatRouteGate, gateBytes,
	))
	if !validGate.valid() {
		t.Fatal("canonical route-gate result was rejected")
	}

	invalid := [][]byte{
		testReplicatedCompletionWithResult(
			t, fence, 9, replicatedstate.ResultApplied,
			replicatedstate.ResultFormatMutation, nil,
		),
		testReplicatedCompletionWithResult(
			t, fence, 9, replicatedstate.ResultStaleFence,
			replicatedstate.ResultFormatMutation, make([]byte, replicatedstate.MutationCompletionResultBytes),
		),
		testReplicatedCompletionWithResult(
			t, fence, 9, replicatedstate.ResultApplied,
			replicatedstate.ResultFormatTransaction, make([]byte, 24),
		),
		testReplicatedCompletionWithResult(
			t, fence, 9, replicatedstate.ResultApplied, 77, nil,
		),
		testReplicatedCompletionWithResult(
			t, fence, 9, replicatedstate.ResultApplied,
			replicatedstate.ResultFormatRouteGate, gateBytes,
		),
	}
	for index, completion := range invalid {
		response := responseFor(completion)
		if response.valid() {
			t.Fatalf("invalid result %d was accepted", index)
		}
		if err := EncodeReplicatedResponse(io.Discard, response); !errors.Is(err, ErrReplicatedWire) {
			t.Fatalf("encode invalid result %d: %v", index, err)
		}
		raw := encodeUncheckedReplicatedResponse(t, response)
		if _, err := DecodeReplicatedResponse(bytes.NewReader(raw)); !errors.Is(err, ErrReplicatedWire) {
			t.Fatalf("decode invalid result %d: %v", index, err)
		}
	}
}

func BenchmarkEncodeReplicatedLargePointRead(b *testing.B) {
	fence := testReplicatedFence()
	value := bytes.Repeat([]byte{7}, replication.MaxMutationValueBytes)
	response := &ReplicatedResponse{Kind: ReplicatedReadFound, HasState: true,
		State: ReplicatedMemberState{Fence: fence, LeaderID: fence.MemberID,
			Commit: 9, Applied: 9, CheckpointApplied: 8},
		ReadApplied: 9, Value: value}
	b.ReportAllocs()
	b.SetBytes(int64(len(value)))
	for b.Loop() {
		if err := EncodeReplicatedResponse(io.Discard, response); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDecodeReplicatedLargePointRead(b *testing.B) {
	fence := testReplicatedFence()
	response := &ReplicatedResponse{Kind: ReplicatedReadFound, HasState: true,
		State: ReplicatedMemberState{Fence: fence, LeaderID: fence.MemberID,
			Commit: 9, Applied: 9, CheckpointApplied: 8},
		ReadApplied: 9, Value: bytes.Repeat([]byte{7}, replication.MaxMutationValueBytes)}
	var encoded bytes.Buffer
	if err := EncodeReplicatedResponse(&encoded, response); err != nil {
		b.Fatal(err)
	}
	request := &ReplicatedRequest{Operation: ReplicatedReadFollower, Fence: fence,
		Relation: 1, Key: []byte("k"), MinimumApplied: 1,
		MaxValueBytes: replication.MaxMutationValueBytes}
	maximum, err := request.maxResponseBody()
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.SetBytes(replication.MaxMutationValueBytes)
	b.ResetTimer()
	for b.Loop() {
		decoded, err := decodeReplicatedResponseLimit(bytes.NewReader(encoded.Bytes()), maximum)
		if err != nil || len(decoded.Value) != replication.MaxMutationValueBytes {
			b.Fatal(err)
		}
	}
}

func FuzzReplicatedNativeRequestCanonical(f *testing.F) {
	fence := testReplicatedFence()
	command := testReplicatedCommand(f, fence)
	for _, request := range []*ReplicatedRequest{
		{Operation: ReplicatedPropose, Fence: fence, Command: command},
		{Operation: ReplicatedReadLeader, Fence: fence, Relation: 1,
			Key: []byte{0, 1}, MinimumApplied: 7, MaxValueBytes: 4096},
		{Operation: ReplicatedReadFollower, Fence: fence, Relation: 2,
			Key: []byte{2, 1, 0}, MinimumApplied: 9, MaxValueBytes: 8192},
		testReadBarrierRequest(),
	} {
		var seed bytes.Buffer
		if err := EncodeReplicatedRequest(&seed, request); err != nil {
			f.Fatal(err)
		}
		f.Add(seed.Bytes())
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		// DecodeReplicatedRequest consumes one frame from a persistent stream;
		// trailing bytes may be the next request. Canonical uniqueness therefore
		// applies only when the corpus item contains exactly one complete frame.
		if len(data) < 5 || len(data) > 1<<20 ||
			uint64(binary.BigEndian.Uint32(data[1:5]))+1 != uint64(len(data)) {
			return
		}
		request, err := DecodeReplicatedRequest(bytes.NewReader(data))
		if err != nil {
			return
		}
		var canonical bytes.Buffer
		if err := EncodeReplicatedRequest(&canonical, request); err != nil {
			t.Fatalf("accepted request did not re-encode: %v", err)
		}
		if !bytes.Equal(canonical.Bytes(), data) {
			t.Fatal("accepted request has more than one wire representation")
		}
	})
}

func FuzzReplicatedNativeResponseCanonical(f *testing.F) {
	fence := testReplicatedFence()
	state := ReplicatedMemberState{
		Fence: fence, LeaderID: fence.MemberID, Commit: 8, Applied: 8,
		CheckpointApplied: 7,
	}
	completion := testReplicatedCompletion(f, fence, 2)
	for _, response := range []*ReplicatedResponse{
		{Kind: ReplicatedCompletion, HasState: true, State: state,
			RequestDigest: [32]byte{1},
			Outcome: raftserve.Outcome{Code: raftserve.OutcomeCompletion,
				AppliedIndex: 8, CompletionAppliedSequence: 2,
				CompletionBytes: len(completion)},
			Completion: completion},
		{Kind: ReplicatedReadFound, HasState: true, State: state,
			ReadApplied: 8, Value: []byte{0, 1, 2}},
		{Kind: ReplicatedReadMissing, HasState: true, State: state,
			ReadApplied: 8},
		{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalReadBehind,
			HasState: true, State: state},
		{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalReadBufferBound,
			HasState: true, State: state},
		{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalReadIntentActive,
			HasState: true, State: state},
		testReadBarrierResponse(),
	} {
		var seed bytes.Buffer
		if err := EncodeReplicatedResponse(&seed, response); err != nil {
			f.Fatal(err)
		}
		f.Add(seed.Bytes())
		f.Add(bytes.Repeat(seed.Bytes(), 2))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 1<<20 {
			return
		}
		// Bytes after the first frame belong to the next one on the stream.
		stream := bytes.NewReader(data)
		response, err := DecodeReplicatedResponse(stream)
		if err != nil {
			return
		}
		frame := data[:len(data)-stream.Len()]
		var canonical bytes.Buffer
		if err := EncodeReplicatedResponse(&canonical, response); err != nil {
			t.Fatalf("accepted response did not re-encode: %v", err)
		}
		if !bytes.Equal(canonical.Bytes(), frame) {
			t.Fatal("accepted response has more than one wire representation")
		}
	})
}

func testReplicatedFence() ReplicatedFence {
	group := raftmember.GroupKey{TopologyRecoveryEpoch: 3}
	for index := range group.ClusterID {
		group.ClusterID[index] = byte(index + 1)
		group.ClusterIncarnation[index] = byte(index + 21)
		group.ShardIncarnation[index] = byte(index + 41)
		group.GroupID[index] = byte(index + 61)
	}
	fence := ReplicatedFence{
		Group: group, AllocationGeneration: 5, MemberID: 7,
		Command: raftservice.CommandFence{
			ReplicaSetVersion: 1, ActivePolicyGeneration: 1, ProtectionEpoch: 1,
			OwnershipEpoch: 1, SchemaGeneration: 1,
			RelationManifestDigest: [32]byte{1},
			RoutingVersion:         1, RouteGeneration: 1,
		},
		NodeIncarnation: 11, Term: 13,
	}
	fence.StoreID[0] = 9
	return fence
}

func testReplicatedCommand(t testing.TB, fence ReplicatedFence) []byte {
	return testReplicatedCommandValue(t, fence, []byte(`{"id":1}`))
}

func testReplicatedCommandValue(t testing.TB, fence ReplicatedFence, value []byte) []byte {
	return testReplicatedCommandClass(t, fence, value, replication.CommandAuthorityData)
}

func testReplicatedTopologyCommand(t testing.TB, fence ReplicatedFence) []byte {
	return testReplicatedCommandClass(t, fence, []byte(`{"id":1}`),
		replication.CommandAuthorityTopology)
}

func testReplicatedRequestLedgerCommand(t testing.TB, fence ReplicatedFence) []byte {
	return testReplicatedRequestLedgerCommandForPrincipal(t, fence, rafttransport.NodeID{9})
}

func testReplicatedRequestLedgerCommandForPrincipal(
	t testing.TB,
	fence ReplicatedFence,
	principal rafttransport.NodeID,
) []byte {
	t.Helper()
	key := requestledger.RequestKey{
		Scope: requestledger.ScopeAuthenticated, Principal: requestledger.PrincipalID(principal),
		Request: requestledger.RequestID{1}, TenantDigest: requestledger.Digest{1},
	}
	plan, err := requestledger.AppendPlan(nil, []byte{1})
	if err != nil {
		t.Fatal(err)
	}
	requestDigest := requestledger.Digest(sha256.Sum256([]byte("request-ledger-wire")))
	head, err := requestledger.NewHeadWithContract(key, requestDigest, requestDigest, plan)
	if err != nil {
		t.Fatal(err)
	}
	headBytes, err := requestledger.AppendHead(nil, head)
	if err != nil {
		t.Fatal(err)
	}
	home, err := requestledger.Home(key)
	if err != nil {
		t.Fatal(err)
	}
	inner, err := requestledger.AppendCommand(nil, requestledger.Command{
		Operation: requestledger.OperationCreate, Revision: head.Revision,
		KeyDigest: head.KeyDigest, RequestDigest: head.RequestDigest,
		PlanRoot: head.PlanRoot, SubjectDigest: head.TerminalContractDigest,
		Home: home, ExpectedRangeIdentity: requestledger.Digest{2}, Payload: headBytes,
	})
	if err != nil {
		t.Fatal(err)
	}
	command := replication.Command{
		Kind:           replication.CommandRequestLedger,
		AuthorityClass: replication.CommandAuthorityRequestLedger,
		ClusterID:      fence.Group.ClusterID, ClusterIncarnation: fence.Group.ClusterIncarnation,
		TopologyRecoveryEpoch: fence.Group.TopologyRecoveryEpoch,
		Distribution:          "request-ledger", Shard: "0000-ffff",
		AllocationGeneration: fence.AllocationGeneration,
		ShardIncarnation:     fence.Group.ShardIncarnation, GroupID: fence.Group.GroupID,
		ReplicaSetVersion: 1, ActivePolicyGeneration: 1, ProtectionEpoch: 1,
		OwnershipEpoch: 1, SchemaGeneration: 1, RoutingVersion: 1, RouteGeneration: 1,
		// Proposal retry identity belongs to the internal gateway service and is
		// intentionally distinct from the forwarded end-user subject in key.
		Tenant: []byte("request-ledger"), ClientID: replication.ID128{9},
		ClientEpoch: 1, ClientSequence: 1,
		Fingerprint:   sha256.Sum256([]byte("request-ledger-wire")),
		RequestLedger: inner,
	}
	encoded, err := replication.AppendCommand(nil, command)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

func testReplicatedTransactionCommandClass(
	t testing.TB,
	fence ReplicatedFence,
	authorityClass replication.CommandAuthorityClass,
) []byte {
	t.Helper()
	id := distributedtxn.ID{1}
	control, err := distributedtxn.AppendReplicatedCommand(nil, distributedtxn.ReplicatedCommand{
		Role:      distributedtxn.ReplicatedRoleCoordinator,
		Operation: distributedtxn.ReplicatedCommitCoordinator,
		ID:        id, ExpectedRevision: 1,
		PayloadKind:        distributedtxn.ReplicatedPayloadNone,
		ControllerEpoch:    1,
		ExecutionPinDigest: distributedtxn.Digest{1},
	})
	if err != nil {
		t.Fatal(err)
	}
	sequence, err := replication.TransactionClientSequence(control)
	if err != nil {
		t.Fatal(err)
	}
	command := replication.Command{
		Kind:                   replication.CommandTransaction,
		AuthorityClass:         authorityClass,
		ClusterID:              fence.Group.ClusterID,
		ClusterIncarnation:     fence.Group.ClusterIncarnation,
		TopologyRecoveryEpoch:  fence.Group.TopologyRecoveryEpoch,
		Distribution:           "orders",
		Shard:                  "0000-ffff",
		AllocationGeneration:   fence.AllocationGeneration,
		ShardIncarnation:       fence.Group.ShardIncarnation,
		GroupID:                fence.Group.GroupID,
		ReplicaSetVersion:      1,
		ActivePolicyGeneration: 1,
		ProtectionEpoch:        1,
		OwnershipEpoch:         1,
		SchemaGeneration:       1,
		RoutingVersion:         1,
		RouteGeneration:        1,
		Tenant:                 []byte("tenant"),
		ClientID:               replication.ID128(id),
		ClientEpoch:            1,
		ClientSequence:         sequence,
		Fingerprint:            sha256.Sum256([]byte("native-wire-transaction")),
		Transaction:            control,
	}
	encoded, err := replication.AppendCommand(nil, command)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

func testReplicatedExecutionPinCommand(t testing.TB, fence ReplicatedFence, classes ...replication.CommandAuthorityClass) []byte {
	t.Helper()
	class := replication.CommandAuthorityExecutionSession
	if len(classes) != 0 {
		class = classes[0]
	}
	digest := func(seed byte) executionpin.Digest {
		var value executionpin.Digest
		value[0], value[31] = seed, seed^0xff
		return value
	}
	id := func(seed byte) executionpin.ID {
		var value executionpin.ID
		value[0], value[15] = seed, seed^0xff
		return value
	}
	binding := executionpin.Binding{
		RequestKey: testExecutionPinRequestKey(1), RequestDigest: digest(2),
		CatalogGeneration:    3,
		SchemaManifestDigest: digest(5), TransactionManifestDigest: digest(6),
		TargetAuthorityRoot: digest(7), TargetCount: 8,
		ExecutionContractDigest: digest(9), LedgerHomeGroup: id(10),
	}
	pin, err := executionpin.DerivePinID(binding)
	if err != nil {
		t.Fatal(err)
	}
	nested, err := executionpin.AppendCommand(nil, executionpin.Command{
		Operation: executionpin.OperationAcquire, Binding: binding, PinID: pin,
		AuthorityNode: executionpin.ID(rafttransport.NodeID{12}), AuthorityGeneration: 1,
		NextController: id(10), NextControllerEpoch: 1, NextLeaseExpiry: 100,
	})
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := replication.AppendCommand(nil, replication.Command{
		Kind:           replication.CommandExecutionPin,
		AuthorityClass: class,
		ClusterID:      fence.Group.ClusterID, ClusterIncarnation: fence.Group.ClusterIncarnation,
		TopologyRecoveryEpoch: fence.Group.TopologyRecoveryEpoch,
		Distribution:          "orders", Shard: "catalog",
		AllocationGeneration: fence.AllocationGeneration,
		ShardIncarnation:     fence.Group.ShardIncarnation, GroupID: fence.Group.GroupID,
		ReplicaSetVersion: 1, ActivePolicyGeneration: 1, ProtectionEpoch: 1,
		OwnershipEpoch: 1, SchemaGeneration: 1, RoutingVersion: 1, RouteGeneration: 1,
		Tenant: []byte("pin-controller"), ClientID: replication.ID128{3},
		ClientEpoch: 2, ClientSequence: 2,
		Fingerprint:  sha256.Sum256([]byte("native-wire-execution-pin")),
		ExecutionPin: nested,
	})
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

func testReplicatedCommandClass(t testing.TB, fence ReplicatedFence, value []byte,
	authorityClass replication.CommandAuthorityClass) []byte {
	t.Helper()
	command := replication.Command{
		AuthorityClass:        authorityClass,
		ClusterID:             fence.Group.ClusterID,
		ClusterIncarnation:    fence.Group.ClusterIncarnation,
		TopologyRecoveryEpoch: fence.Group.TopologyRecoveryEpoch,
		Distribution:          "orders", Shard: "0000-ffff",
		AllocationGeneration: fence.AllocationGeneration,
		ShardIncarnation:     fence.Group.ShardIncarnation, GroupID: fence.Group.GroupID,
		ReplicaSetVersion: 1, ActivePolicyGeneration: 1, ProtectionEpoch: 1,
		OwnershipEpoch: 1, SchemaGeneration: 1, RoutingVersion: 1,
		RouteGeneration: 1, Tenant: []byte("tenant"),
		ClientID: replication.ID128{1}, ClientEpoch: 2, ClientSequence: 1,
		Fingerprint: sha256.Sum256([]byte("native-wire")),
		Batches: []replication.RelationMutationBatch{{Relation: 1,
			Mutations: []replication.Mutation{{Kind: replication.MutationPut,
				Key: []byte{1}, Value: value}}}},
	}
	encoded, err := replication.AppendCommand(nil, command)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

func testReplicatedCompletion(
	t testing.TB,
	fence ReplicatedFence,
	applied uint64,
) []byte {
	t.Helper()
	result, err := replicatedstate.AppendMutationCompletionResult(
		nil, replicatedstate.ResultApplied, 1,
	)
	if err != nil {
		t.Fatal(err)
	}
	return testReplicatedCompletionWithResult(
		t, fence, applied, replicatedstate.ResultApplied,
		replicatedstate.ResultFormatMutation, result,
	)
}

func testReplicatedCompletionWithResult(
	t testing.TB,
	fence ReplicatedFence,
	applied uint64,
	resultCode uint32,
	resultFormat uint16,
	result []byte,
) []byte {
	t.Helper()
	resultDigest := replication.CompletionResultDigest(
		resultCode, resultFormat, result,
	)
	encoded, err := replication.AppendCompletion(nil, replication.Completion{
		ClusterID:             fence.Group.ClusterID,
		ClusterIncarnation:    fence.Group.ClusterIncarnation,
		TopologyRecoveryEpoch: fence.Group.TopologyRecoveryEpoch,
		Distribution:          "orders", Shard: "0000-ffff",
		AllocationGeneration: fence.AllocationGeneration,
		ShardIncarnation:     fence.Group.ShardIncarnation, GroupID: fence.Group.GroupID,
		ReplicaSetVersion: 1, ActivePolicyGeneration: 1, ProtectionEpoch: 1,
		RoutingVersion: 1, RouteGeneration: 1, Tenant: []byte("tenant"),
		ClientID: replication.ID128{1}, ClientEpoch: 2, ClientSequence: 1,
		Fingerprint: sha256.Sum256([]byte("native-wire")), AppliedSequence: applied,
		ResultCode:   resultCode,
		ResultFormat: resultFormat,
		Storage:      replication.CompletionInline, ResultLength: uint64(len(result)),
		ResultDigest: resultDigest, InlineResult: result,
	})
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

func encodeUncheckedReplicatedResponse(t testing.TB, response *ReplicatedResponse) []byte {
	t.Helper()
	e := encbuf{b: make([]byte, 5, 5+replicatedResponseFixedBodyBytes+len(response.Completion))}
	e.u8(replicatedWireVersion)
	e.u8(uint8(response.Kind))
	e.u8(uint8(response.Refusal))
	e.u8(uint8(response.Outcome.Code))
	if response.HasState {
		e.u8(1)
		e.memberState(response.State)
	} else {
		e.u8(0)
	}
	e.u64(response.Outcome.AppliedIndex)
	e.u64(response.Outcome.CompletionAppliedSequence)
	e.fixed32(response.RequestDigest)
	e.bytes(response.Completion)
	var encoded bytes.Buffer
	if e.err != nil {
		t.Fatal(e.err)
	}
	if err := writeEncodedFrame(&encoded, tagReplicatedResponse, e.b); err != nil {
		t.Fatal(err)
	}
	return encoded.Bytes()
}

func TestEncodeReplicatedResponseDirectSQLResultMatchesCanonical(t *testing.T) {
	state := replicatedWireState(testReplicatedServingState())
	cases := []struct {
		name string
		sql  *ShardResponse
	}{
		{
			name: "rows",
			sql: RowsResponse(
				[]Column{
					{Name: "very_long_column_name_exceeding_default_heuristic_width", TypeOID: pgOIDJSON},
					{Name: "note", TypeOID: pgOIDJSON},
				},
				rowsOfJSON([][]Cell{
					{{Bytes: []byte("1")}, {Bytes: []byte(`"alpha"`)}},
					{{Bytes: []byte("2")}, {Null: true}},
				}),
			),
		},
		{
			name: "error",
			sql:  NewErrorResponse(ErrorMalformedRequest, "bad sql syntax"),
		},
	}
	var reused FrameEncoder
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var inner bytes.Buffer
			if err := EncodeResponse(&inner, tc.sql); err != nil {
				t.Fatal(err)
			}
			wantResp := &ReplicatedResponse{
				Kind:        ReplicatedQueryResult,
				HasState:    true,
				State:       state,
				ReadApplied: state.Applied,
				Value:       inner.Bytes(),
			}
			var want bytes.Buffer
			if err := EncodeReplicatedResponse(&want, wantResp); err != nil {
				t.Fatal(err)
			}
			directResp := &ReplicatedResponse{
				Kind:        ReplicatedQueryResult,
				HasState:    true,
				State:       state,
				ReadApplied: state.Applied,
				sqlResult:   tc.sql,
			}
			var got bytes.Buffer
			if err := reused.EncodeReplicatedResponse(&got, directResp); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got.Bytes(), want.Bytes()) {
				t.Fatalf("direct sqlResult encoding mismatch: got %d bytes want %d bytes", got.Len(), want.Len())
			}
			if directResp.sqlResult != tc.sql || len(directResp.Value) != 0 {
				t.Fatal("EncodeReplicatedResponse mutated caller response")
			}
			// Warm FrameEncoder must emit 0 allocations for direct sqlResult encoding.
			allocs := alloctest.PerRun(50, func() {
				if err := reused.EncodeReplicatedResponse(io.Discard, directResp); err != nil {
					t.Fatal(err)
				}
			})
			if allocs != 0 {
				t.Fatalf("warm FrameEncoder.EncodeReplicatedResponse(sqlResult) allocs = %v, want 0", allocs)
			}
		})
	}
}

func TestReadReplicatedRequestFrameReusedBufferOwnershipAndScrub(t *testing.T) {
	fence := testReplicatedFence()
	authority := serviceauthz.Authority{Node: rafttransport.NodeID{1}, Generation: 1}
	proposeReq := &ReplicatedRequest{
		Operation:  ReplicatedPropose,
		Authority:  authority,
		Capability: serviceauthz.CapabilityDataWrite,
		Fence:      fence,
		Command:    testReplicatedCommandValue(t, fence, []byte("owned-command-payload")),
	}
	var proposeWire bytes.Buffer
	if err := EncodeReplicatedRequest(&proposeWire, proposeReq); err != nil {
		t.Fatal(err)
	}
	readBuf := make([]byte, 0, 4096)
	decoded, body, fromScratch, _, err := decodeReplicatedRequestInto(
		bytes.NewReader(proposeWire.Bytes()), nil, readBuf, true,
	)
	if err != nil {
		t.Fatal(err)
	}
	if !fromScratch {
		t.Fatal("expected small proposal to reuse provided readBuf")
	}
	// Scrubbing body (as serveReplicatedConn does after RPC) must not corrupt
	// the detached proposal command.
	clear(body)
	if !bytes.Equal(decoded.Command, proposeReq.Command) || cap(decoded.Command) != len(decoded.Command) {
		t.Fatalf("proposal command corrupted or unclipped after readBuf scrub: len=%d cap=%d", len(decoded.Command), cap(decoded.Command))
	}

	// Standalone DecodeReplicatedRequest must also detach payloads from pooled
	// scratch so back-to-back decodes never alias.
	readReqA := &ReplicatedRequest{
		Operation:      ReplicatedReadLeader,
		Authority:      authority,
		Capability:     serviceauthz.CapabilityDataRead,
		Fence:          fence,
		Relation:       1,
		Key:            []byte("key-alpha-1111"),
		MinimumApplied: 1,
		MaxValueBytes:  1024,
	}
	readReqB := &ReplicatedRequest{
		Operation:      ReplicatedReadLeader,
		Authority:      authority,
		Capability:     serviceauthz.CapabilityDataRead,
		Fence:          fence,
		Relation:       1,
		Key:            []byte("key-bravo-2222"),
		MinimumApplied: 1,
		MaxValueBytes:  1024,
	}
	var wireA, wireB bytes.Buffer
	if err := EncodeReplicatedRequest(&wireA, readReqA); err != nil {
		t.Fatal(err)
	}
	if err := EncodeReplicatedRequest(&wireB, readReqB); err != nil {
		t.Fatal(err)
	}
	gotA, err := DecodeReplicatedRequest(bytes.NewReader(wireA.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	gotB, err := DecodeReplicatedRequest(bytes.NewReader(wireB.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(gotA.Key, readReqA.Key) || !bytes.Equal(gotB.Key, readReqB.Key) {
		t.Fatalf("standalone decode aliased pooled scratch: A=%q B=%q", gotA.Key, gotB.Key)
	}

	// Empty slice fields (such as ReplicatedMembership.Command) must normalize
	// to nil so they never pin a pooled scratch backing array.
	memberReq := &ReplicatedRequest{
		Operation:  ReplicatedMembership,
		Authority:  authority,
		Capability: serviceauthz.CapabilityMembership,
		Fence:      fence,
		Membership: ReplicatedMembershipRequest{
			Kind:                      raftservice.MembershipPromoteVoter,
			TransitionID:              [16]byte{1, 2, 3},
			MetadataEpoch:             7,
			CatalogGeneration:         1,
			ExpectedReplicaSetVersion: 2,
			SourceMember:              fence.MemberID,
			TargetMember:              fence.MemberID + 1,
		},
	}
	var memberWire bytes.Buffer
	if err := EncodeReplicatedRequest(&memberWire, memberReq); err != nil {
		t.Fatal(err)
	}
	gotMember, err := DecodeReplicatedRequest(bytes.NewReader(memberWire.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	if gotMember.Command != nil || gotMember.Key != nil || gotMember.BatchRead != nil || gotMember.Query != nil {
		t.Fatalf("expected nil empty slices on decoded membership request, got Command=%v", gotMember.Command != nil)
	}

	// Reusable connection readBuf should grow geometrically up to
	// maxFrameArenaBytes when requests increase in size, rather than
	// reallocating exact size on every slightly larger frame.
	var connBuf []byte
	for _, payloadLen := range []int{64, 5000, 5100, 9000} {
		req := &ReplicatedRequest{
			Operation:  ReplicatedPropose,
			Authority:  authority,
			Capability: serviceauthz.CapabilityDataWrite,
			Fence:      fence,
			Command:    testReplicatedCommandValue(t, fence, bytes.Repeat([]byte{'c'}, payloadLen)),
		}
		var wire bytes.Buffer
		if err := EncodeReplicatedRequest(&wire, req); err != nil {
			t.Fatal(err)
		}
		got, body, fromScratch, _, err := decodeReplicatedRequestInto(
			bytes.NewReader(wire.Bytes()), nil, connBuf, true,
		)
		if err != nil {
			t.Fatalf("payloadLen=%d decode err=%v", payloadLen, err)
		}
		if payloadLen == 5100 && !fromScratch {
			t.Fatalf("payloadLen=%d expected geometric capacity headroom to reuse connBuf (cap=%d)", payloadLen, cap(connBuf))
		}
		clear(body)
		if !bytes.Equal(got.Command, req.Command) || cap(got.Command) != len(got.Command) {
			t.Fatalf("payloadLen=%d command mismatch after body scrub", payloadLen)
		}
		if cap(body) <= maxFrameArenaBytes {
			connBuf = body[:0]
		}
	}
}

func BenchmarkEncodeReplicatedResponseSQLResult(b *testing.B) {
	state := replicatedWireState(testReplicatedServingState())
	rows := make([][]Cell, 32)
	for i := range rows {
		rows[i] = []Cell{
			{Bytes: []byte(`"key-00000001"`)},
			{Bytes: []byte("42")},
		}
	}
	sqlResp := RowsResponse([]Column{
		{Name: "id", TypeOID: pgOIDJSON},
		{Name: "score", TypeOID: pgOIDJSON},
	}, rowsOfJSON(rows))
	response := &ReplicatedResponse{
		Kind:        ReplicatedQueryResult,
		HasState:    true,
		State:       state,
		ReadApplied: state.Applied,
		sqlResult:   sqlResp,
	}
	var enc FrameEncoder
	if err := enc.EncodeReplicatedResponse(io.Discard, response); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := enc.EncodeReplicatedResponse(io.Discard, response); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkReadReplicatedRequestFrame(b *testing.B) {
	fence := testReplicatedFence()
	authority := serviceauthz.Authority{Node: rafttransport.NodeID{1}, Generation: 1}
	pointRead := &ReplicatedRequest{
		Operation:      ReplicatedReadLeader,
		Authority:      authority,
		Capability:     serviceauthz.CapabilityDataRead,
		Fence:          fence,
		Relation:       1,
		Key:            []byte("point-key"),
		MinimumApplied: 1,
		MaxValueBytes:  4096,
	}
	var wire bytes.Buffer
	if err := EncodeReplicatedRequest(&wire, pointRead); err != nil {
		b.Fatal(err)
	}
	raw := wire.Bytes()

	b.Run("reused_readbuf", func(b *testing.B) {
		var reader bytes.Reader
		readBuf := make([]byte, 0, 4096)
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			reader.Reset(raw)
			body, _, _, _, err := readReplicatedRequestFrameInto(&reader, nil, readBuf, true)
			if err != nil {
				b.Fatal(err)
			}
			clear(body)
		}
	})

	b.Run("fresh_alloc", func(b *testing.B) {
		var reader bytes.Reader
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			reader.Reset(raw)
			if _, _, _, err := readReplicatedRequestFrame(&reader, nil); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func TestReplicatedReadBarrierRejectsInactiveFields(t *testing.T) {
	base := ReplicatedRequest{
		Operation: ReplicatedReadBarrier, Fence: testReplicatedFence(),
		Authority:  serviceauthz.Authority{Node: rafttransport.NodeID{9}, Generation: 1},
		Capability: serviceauthz.CapabilityDataRead,
	}
	if !base.valid() {
		t.Fatal("canonical barrier rejected")
	}
	for _, req := range []ReplicatedRequest{
		{Command: []byte{1}}, {Membership: ReplicatedMembershipRequest{SourceMember: 1}},
		{Relation: 1}, {Key: []byte{1}}, {MinimumApplied: 1}, {MaxValueBytes: 1},
		{Query: []byte{1}}, {BatchRead: []byte{1}}, {RowLock: []byte{1}},
		{TransactionRead: ReplicatedTransactionReadRequest{MinimumApplied: 1}},
		{RequestLedgerRead: ReplicatedRequestLedgerReadRequest{MinimumApplied: 1}},
		{ExecutionPinRead: ReplicatedExecutionPinReadRequest{MinimumApplied: 1}},
		{ExecutionPinScan: ReplicatedExecutionPinScanRequest{MinimumApplied: 1}},
		{OpenRequestScan: ReplicatedOpenRequestScanRequest{MinimumApplied: 1}},
	} {
		req.Operation, req.Fence = base.Operation, base.Fence
		req.Authority, req.Capability = base.Authority, base.Capability
		if req.valid() {
			t.Fatalf("barrier accepted inactive fields: %+v", req)
		}
	}
}
