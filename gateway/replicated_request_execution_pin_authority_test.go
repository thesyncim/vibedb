package gateway

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
)

type pendingPinSessionFactory struct {
	DurableRequestExecutionPinSessionFactory
	session   *NativeSession
	principal serviceauthz.Authority
}

func (f pendingPinSessionFactory) OpenExecutionPinSession(context.Context, DurableRequestTypedExecutionContext, ReplicatedRoute) (*NativeSession, serviceauthz.Authority, func(), error) {
	return f.session, f.principal, func() {}, nil
}

type pendingPinReadClient struct {
	route   ReplicatedRoute
	record  executionpin.Record
	retried []byte
}

func (c *pendingPinReadClient) DoReplicated(_ context.Context, endpoint ReplicatedEndpoint, request *shardservice.ReplicatedRequest) (*shardservice.ReplicatedResponse, error) {
	state := shardservice.ReplicatedMemberState{Fence: shardservice.ReplicatedFence{Group: c.route.Group, AllocationGeneration: c.route.AllocationGeneration, Command: c.route.Command, MemberID: endpoint.Member, StoreID: endpoint.StoreID, NodeIncarnation: endpoint.NodeIncarnation, Term: 1}, LeaderID: endpoint.Member, Applied: 10, Commit: 10, CheckpointApplied: 1}
	if request.Operation == shardservice.ReplicatedProbe {
		return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedHandshake, HasState: true, State: state}, nil
	}
	if request.Operation == shardservice.ReplicatedExecutionPinRead {
		value, err := shardservice.AppendReplicatedExecutionPinReadValue(nil, shardservice.ReplicatedExecutionPinReadValue{Found: true, Record: c.record, CommitClock: testPinClock(10)})
		return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedExecutionPinReadResult, HasState: true, State: state, ReadApplied: 10, Value: value}, err
	}
	c.retried = bytes.Clone(request.Command)
	return nil, errors.New("pin completion still unavailable")
}

func TestDurablePinLiveReadCannotBypassPendingAcquireCompletion(t *testing.T) {
	execution := typedExecutionFixture(t)
	_, _, route := lifecycleRunnerFixture(t)
	execution, _ = bindTypedExecutionPin(t, execution, route)
	binding, err := BuildDurableRequestExecutionPinBinding(execution)
	if err != nil {
		t.Fatal(err)
	}
	pin, err := executionpin.DerivePinID(binding)
	if err != nil {
		t.Fatal(err)
	}
	principal := serviceauthz.Authority{Node: [16]byte{7}, Generation: 1}
	command := executionpin.Command{Operation: executionpin.OperationAcquire, Binding: binding, PinID: pin,
		AuthorityNode: executionpin.ID(principal.Node), AuthorityGeneration: 1, NextController: executionpin.ID(principal.Node), NextControllerEpoch: 1, NextLeaseExpiry: testPinLeaseExpiry}
	applied := executionpin.Apply(executionpin.Record{}, false, command, 10, testPinClock(10), executionpin.Digest{1}, executionpin.Digest{2})
	if applied.Reason != executionpin.ReasonApplied {
		t.Fatal("invalid pin fixture")
	}
	client := &pendingPinReadClient{route: route, record: applied.Record}
	executor, err := NewReplicatedExecutor(client, 1, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	session, err := NewNativeSession(NativeSessionOptions{Executor: executor, Route: route, Distribution: string(route.Distribution), Shard: string(route.Shard), Tenant: execution.Recipe.Tenant,
		ClientID: replication.ID128{3}, RetryHome: execution.Recipe.Identity.RetryHome, Resolver: BaseRelationResolver{Relation: 1}, ProposalCapability: serviceauthz.CapabilityExecutionPin, ScopedCoordination: true})
	if err != nil {
		t.Fatal(err)
	}
	session.phase, session.epoch, session.nextSequence = nativeSessionActive, 1, 2
	nested, err := executionpin.AppendCommand(nil, command)
	if err != nil {
		t.Fatal(err)
	}
	outer := session.commandHeader(replication.CommandExecutionPin, 1, 2, 0)
	outer.ExecutionPin = nested
	outer.Fingerprint = nativeCommandFingerprint(outer)
	session.command, err = replication.AppendCommand(nil, outer)
	if err != nil {
		t.Fatal(err)
	}
	session.pending = true
	exact := bytes.Clone(session.command)
	authority, err := NewNativeDurableRequestExecutionPinAuthority(executor, pendingPinSessionFactory{session: session, principal: principal})
	if err != nil {
		t.Fatal(err)
	}
	authority.now = func() int64 { return 10 }
	_, _, lease, err := authority.AcquireOrRecover(t.Context(), execution)
	if err == nil || lease.Valid() || !session.pending || !bytes.Equal(client.retried, exact) {
		t.Fatalf("live cut bypassed pending completion: lease=%+v pending=%t retried=%t err=%v", lease, session.pending, bytes.Equal(client.retried, exact), err)
	}
}

func TestDurableRequestPinTakeoverWaitsForReplicatedClockExpiry(t *testing.T) {
	execution := typedExecutionFixture(t)
	_, _, route := lifecycleRunnerFixture(t)
	_, release := bindTypedExecutionPin(t, execution, route)
	term := uint64(DurableRequestExecutionPinTerm)
	start := uint64(10)
	command := executionpin.Command{
		Operation: executionpin.OperationAcquire, Binding: release.Binding, PinID: release.PinID,
		AuthorityNode: executionpin.ID{7}, AuthorityGeneration: 1,
		NextController: executionpin.ID{7}, NextControllerEpoch: 1,
		NextLeaseExpiry: start + term,
	}
	acquired := executionpin.Apply(executionpin.Record{}, false, command, 10, testPinClock(start), executionpin.Digest{1}, executionpin.Digest{2})
	if acquired.Reason != executionpin.ReasonApplied || acquired.Record.LeaseExpiry != start+term {
		t.Fatalf("acquired lease = %+v", acquired)
	}
	record := acquired.Record
	expiry := record.LeaseExpiry
	lease, ok := record.LeaseCertificate()
	if !ok {
		t.Fatal("missing lease")
	}
	// Liveness follows the replicated clock only: any number of applied
	// entries short of the expiry leave the lease live and unrecoverable.
	if durableRequestPinRecoverable(record, testPinClock(expiry-1), 0) ||
		!durableRequestPinRecoverable(record, testPinClock(expiry), 0) {
		t.Fatal("wrong replicated-clock recovery boundary")
	}
	// The local clock is a hint that a quiet group's lease is due, so a
	// takeover is proposed; it never makes a lease live.
	if !durableRequestPinRecoverable(record, testPinClock(start), int64(expiry)) {
		t.Fatal("local clock hint did not propose a takeover on a quiet group")
	}
	if executionpin.ValidateSideEffectFence(lease, record, 1_000_000, testPinClock(expiry-1)) != nil {
		t.Fatal("unrelated applies expired the owner's live lease")
	}
	if executionPinLeaseAdvanced(lease, record, 11, testPinClock(expiry-1)) ||
		!executionPinLeaseAdvanced(lease, record, 11, testPinClock(expiry)) {
		t.Fatal("stale-pin retry did not require replicated lease expiry")
	}
	// The initial lease, at revision 1, is due for renewal once half the
	// initial term or less remains; a renewed lease once half the full term
	// or less remains.
	if lease.Revision != 1 ||
		durableRequestPinNeedsRenewal(lease, testPinClock(expiry-durableRequestPinInitialRenewWithin-1)) ||
		!durableRequestPinNeedsRenewal(lease, testPinClock(expiry-durableRequestPinInitialRenewWithin)) {
		t.Fatal("wrong initial renewal boundary")
	}
	renewed := lease
	renewed.Revision = 2
	if durableRequestPinNeedsRenewal(renewed, testPinClock(expiry-durableRequestPinRenewWithin-1)) ||
		!durableRequestPinNeedsRenewal(renewed, testPinClock(expiry-durableRequestPinRenewWithin)) {
		t.Fatal("wrong renewal boundary")
	}
	foreignLease := lease
	foreignLease.AcquireCertificateDigest[0] ^= 1
	if executionPinLeaseAdvanced(foreignLease, record, 12, testPinClock(expiry)) {
		t.Fatal("foreign acquisition accepted for retry")
	}
	foreign := serviceauthz.Authority{Node: [16]byte{8}, Generation: 1}
	if durableRequestPinControllerMatches(lease, foreign) {
		t.Fatal("replacement borrowed the old controller certificate")
	}
	command.Operation = executionpin.OperationRecover
	command.AuthorityNode, command.NextController = executionpin.ID(foreign.Node), executionpin.ID(foreign.Node)
	command.NextControllerEpoch = 2
	command.ExpectedController, command.ExpectedControllerEpoch = record.Controller, record.ControllerEpoch
	command.ExpectedLeaseExpiry, command.ExpectedLeaseRevision = record.LeaseExpiry, record.LeaseRevision
	command.NextLeaseExpiry = expiry + term
	command.AcquireCertificateDigest = lease.AcquireCertificateDigest
	if early := executionpin.Apply(record, true, command, 5_000, testPinClock(expiry-1), executionpin.Digest{3}, executionpin.Digest{4}); early.Mutated || early.Reason != executionpin.ReasonTooEarly {
		t.Fatalf("recovery applied before expiration: %+v", early)
	}
	recovered := executionpin.Apply(record, true, command, 5_001, testPinClock(expiry), executionpin.Digest{3}, executionpin.Digest{4})
	if !executionPinLeaseAdvanced(lease, recovered.Record, 5_001, testPinClock(expiry)) {
		t.Fatal("exact recovered acquisition not recognized")
	}
	if recovered.Reason != executionpin.ReasonApplied || !recovered.Mutated || recovered.Record.Controller != command.NextController ||
		recovered.Record.ControllerEpoch != 2 ||
		executionpin.ValidateSideEffectFence(lease, recovered.Record, 5_001, testPinClock(expiry)) == nil {
		t.Fatalf("later recovery did not fence the old certificate: %+v", recovered)
	}
	command.NextController, command.AuthorityNode = executionpin.ID{9}, executionpin.ID{9}
	if competing := executionpin.Apply(recovered.Record, true, command, 5_002, testPinClock(expiry+1), executionpin.Digest{5}, executionpin.Digest{6}); competing.Mutated || competing.Reason != executionpin.ReasonLeaseMismatch {
		t.Fatalf("competing stale recovery bypassed exact CAS: %+v", competing)
	}
	for _, mutate := range []func(*executionpin.Record){
		func(r *executionpin.Record) { r.PrepareTerminalDigest = executionpin.Digest{9} },
		func(r *executionpin.Record) { r.Status = executionpin.StatusReleased },
		func(r *executionpin.Record) { r.Status = executionpin.StatusExpired },
	} {
		blocked := record
		mutate(&blocked)
		if durableRequestPinRecoverable(blocked, testPinClock(expiry+1), int64(expiry+1)) {
			t.Fatal("invalid or terminal pin became recoverable")
		}
	}
}

func TestDurableRequestWaveRefreshCannotBorrowAnotherLiveController(t *testing.T) {
	execution := typedExecutionFixture(t)
	_, _, route := lifecycleRunnerFixture(t)
	execution, _ = bindTypedExecutionPin(t, execution, route)
	lease := execution.ExecutionPinLease
	principal := serviceauthz.Authority{Node: rafttransport.NodeID(lease.Controller), Generation: 1}
	if !durableRequestPinControllerMatches(lease, principal) {
		t.Fatal("current controller rejected")
	}
	foreign := principal
	foreign.Node[0] ^= 0x80
	if durableRequestPinControllerMatches(lease, foreign) {
		t.Fatal("different gateway borrowed live controller at wave refresh")
	}
	principal.Generation = 0
	if durableRequestPinControllerMatches(lease, principal) {
		t.Fatal("invalid principal borrowed controller")
	}
	if durableRequestPinControllerMatches(executionpin.LeaseCertificate{}, foreign) {
		t.Fatal("invalid lease accepted")
	}
}

// contestedPinClient serves an execution pin that another controller wins
// for the first lost Recover rounds: each read shows the foreign lease, whose
// expiry the gateway's clock hint says has passed, and each Recover loses the
// CAS. After those rounds the read shows this request's own recovered lease.
type contestedPinClient struct {
	t       testing.TB
	route   ReplicatedRoute
	foreign executionpin.Record
	ours    executionpin.Record
	lost    int
	rounds  int
}

func (c *contestedPinClient) DoReplicated(_ context.Context, endpoint ReplicatedEndpoint, request *shardservice.ReplicatedRequest) (*shardservice.ReplicatedResponse, error) {
	applied := uint64(11)
	record := c.foreign
	if c.rounds >= c.lost {
		applied, record = 12, c.ours
	}
	state := shardservice.ReplicatedMemberState{Fence: shardservice.ReplicatedFence{Group: c.route.Group, AllocationGeneration: c.route.AllocationGeneration, Command: c.route.Command, MemberID: endpoint.Member, StoreID: endpoint.StoreID, NodeIncarnation: endpoint.NodeIncarnation, Term: 1}, LeaderID: endpoint.Member, Applied: applied, Commit: applied, CheckpointApplied: 1}
	switch request.Operation {
	case shardservice.ReplicatedProbe:
		return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedHandshake, HasState: true, State: state}, nil
	case shardservice.ReplicatedExecutionPinRead:
		value, err := shardservice.AppendReplicatedExecutionPinReadValue(nil, shardservice.ReplicatedExecutionPinReadValue{Found: true, Record: record, CommitClock: testPinClock(applied)})
		return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedExecutionPinReadResult, HasState: true, State: state, ReadApplied: applied, Value: value}, err
	case shardservice.ReplicatedPropose:
	default:
		return nil, errors.New("unexpected operation")
	}
	// A Recover that lost its lease CAS: the pin still names the foreign
	// controller.
	command, err := replication.OpenCommand(request.Command)
	if err != nil {
		return nil, err
	}
	nested, err := command.OpenExecutionPin()
	if err != nil || nested.Operation != executionpin.OperationRecover {
		c.t.Errorf("proposal is not a Recover: %+v %v", nested, err)
		return nil, errors.New("unexpected proposal")
	}
	c.rounds++
	acquire, _ := c.foreign.AcquireCertificate()
	lease, _ := c.foreign.LeaseCertificate()
	proof, err := executionpin.AppendCompletion(nil, executionpin.Completion{
		Operation: executionpin.OperationRecover, Status: executionpin.StatusActive, Found: true,
		Acquire: acquire, Lease: lease,
	})
	if err != nil {
		return nil, err
	}
	completion := replication.CompletionBytes{
		ClusterID: command.ClusterID, ClusterIncarnation: command.ClusterIncarnation, TopologyRecoveryEpoch: command.TopologyRecoveryEpoch,
		Distribution: command.Distribution, Shard: command.Shard, AllocationGeneration: command.AllocationGeneration, ShardIncarnation: command.ShardIncarnation, GroupID: command.GroupID,
		ReplicaSetVersion: command.ReplicaSetVersion, ActivePolicyGeneration: command.ActivePolicyGeneration, ProtectionEpoch: command.ProtectionEpoch, RoutingVersion: command.RoutingVersion, RouteGeneration: command.RouteGeneration,
		Tenant: command.Tenant, ClientID: command.ClientID, ClientEpoch: command.ClientEpoch, ClientSequence: command.ClientSequence, Fingerprint: command.Fingerprint, RetryHome: command.RetryHome, AppliedSequence: command.ClientSequence,
		ResultCode: replicatedstate.ResultIndexConflict, ResultFormat: replicatedstate.ResultFormatExecutionPin, Storage: replication.CompletionInline,
		ResultLength: uint64(len(proof)), InlineResult: proof,
	}
	completion.ResultDigest = replication.CompletionResultDigest(completion.ResultCode, completion.ResultFormat, completion.InlineResult)
	encoded, err := replication.AppendCompletionBytes(nil, completion)
	if err != nil {
		return nil, err
	}
	return &shardservice.ReplicatedResponse{
		Kind: shardservice.ReplicatedCompletion, HasState: true, State: state,
		RequestDigest: replicatedRequestDigest(request.Command), Completion: encoded,
		Outcome: raftserve.Outcome{
			Code: raftserve.OutcomeCompletion, AppliedIndex: applied,
			CompletionAppliedSequence: command.ClientSequence, CompletionBytes: len(encoded),
		},
	}, nil
}

// AcquireOrRecover keeps recovering a pin another controller keeps winning
// until the request's context ends, not for a fixed number of rounds: six
// lost Recover rounds still end in this request's own lease.
func TestDurableRequestPinRecoverOutlastsLostRounds(t *testing.T) {
	execution := typedExecutionFixture(t)
	_, _, route := lifecycleRunnerFixture(t)
	execution, _ = bindTypedExecutionPin(t, execution, route)
	binding, err := BuildDurableRequestExecutionPinBinding(execution)
	if err != nil {
		t.Fatal(err)
	}
	pin, err := executionpin.DerivePinID(binding)
	if err != nil {
		t.Fatal(err)
	}
	principal := serviceauthz.Authority{Node: [16]byte{7}, Generation: 1}
	foreignNode := executionpin.ID{8}
	// The foreign lease expires at wall 20; the replicated clock the reads
	// report stays short of it, and the gateway's clock hint is past it.
	acquire := executionpin.Command{Operation: executionpin.OperationAcquire, Binding: binding, PinID: pin,
		AuthorityNode: foreignNode, AuthorityGeneration: 1, NextController: foreignNode, NextControllerEpoch: 1,
		NextLeaseExpiry: 20}
	foreign := executionpin.Apply(executionpin.Record{}, false, acquire, 10, testPinClock(10), executionpin.Digest{1}, executionpin.Digest{2})
	if foreign.Reason != executionpin.ReasonApplied {
		t.Fatal("invalid foreign pin fixture")
	}
	foreignAcquire, _ := foreign.Record.AcquireCertificate()
	acquireDigest, err := executionpin.AcquireCertificateDigest(foreignAcquire)
	if err != nil {
		t.Fatal(err)
	}
	recover := executionpin.Command{Operation: executionpin.OperationRecover, Binding: binding, PinID: pin,
		AuthorityNode: executionpin.ID(principal.Node), AuthorityGeneration: 1,
		NextController: executionpin.ID(principal.Node), NextControllerEpoch: foreign.Record.ControllerEpoch + 1,
		NextLeaseExpiry:    20 + uint64(DurableRequestExecutionPinTerm),
		ExpectedController: foreign.Record.Controller, ExpectedControllerEpoch: foreign.Record.ControllerEpoch,
		ExpectedLeaseExpiry: foreign.Record.LeaseExpiry, ExpectedLeaseRevision: foreign.Record.LeaseRevision,
		AcquireCertificateDigest: acquireDigest}
	ours := executionpin.Apply(foreign.Record, true, recover, 12, testPinClock(20), executionpin.Digest{3}, executionpin.Digest{4})
	if ours.Reason != executionpin.ReasonApplied {
		t.Fatalf("invalid recovered pin fixture: %+v", ours)
	}
	client := &contestedPinClient{t: t, route: route, foreign: foreign.Record, ours: ours.Record, lost: 6}
	executor, err := NewReplicatedExecutor(client, 1, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	session, err := NewNativeSession(NativeSessionOptions{Executor: executor, Route: route, Distribution: string(route.Distribution), Shard: string(route.Shard), Tenant: execution.Recipe.Tenant,
		ClientID: replication.ID128{3}, RetryHome: execution.Recipe.Identity.RetryHome, Resolver: BaseRelationResolver{Relation: 1}, ProposalCapability: serviceauthz.CapabilityExecutionPin, ScopedCoordination: true})
	if err != nil {
		t.Fatal(err)
	}
	session.phase, session.epoch, session.nextSequence = nativeSessionActive, 1, 2
	authority, err := NewNativeDurableRequestExecutionPinAuthority(executor, pendingPinSessionFactory{session: session, principal: principal})
	if err != nil {
		t.Fatal(err)
	}
	authority.now = func() int64 { return 20 }
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	_, _, lease, err := authority.AcquireOrRecover(ctx, execution)
	if err != nil || !durableRequestPinControllerMatches(lease, principal) || client.rounds != client.lost {
		t.Fatalf("after %d lost Recover rounds: lease=%+v err=%v", client.rounds, lease, err)
	}
}

// The pause between Recover rounds is capped, and only the context stops the
// loop.
func TestDurableRequestPinRetryIsBoundedByTheContextOnly(t *testing.T) {
	const rounds = 20
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	started := time.Now()
	for attempt := 1; attempt <= rounds; attempt++ {
		if err := durableRequestPinRetryWait(ctx, attempt); err != nil {
			t.Fatalf("round %d refused with time left: %v", attempt, err)
		}
	}
	if elapsed := time.Since(started); elapsed > rounds*durableRequestPinRetryWaitCap+time.Second {
		t.Fatalf("%d rounds paused %v, above the cap", rounds, elapsed)
	}
	expired, stop := context.WithTimeout(t.Context(), 5*time.Millisecond)
	defer stop()
	if err := durableRequestPinRetryWait(expired, 1000); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expired context: %v", err)
	}
}
