package gateway

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
)

// endedPinClient reads no pin and refuses every proposal at admission with
// refusal: ReplicatedRefusalExecutionPinRefused is what a ledger-home group
// answers for an Acquire whose request is no longer Sealed, and
// ReplicatedRefusalAdmissionBound is a full proposal queue.
type endedPinClient struct {
	route     ReplicatedRoute
	refusal   shardservice.ReplicatedRefusalCode
	proposals int
}

func (c *endedPinClient) DoReplicated(_ context.Context, endpoint ReplicatedEndpoint, request *shardservice.ReplicatedRequest) (*shardservice.ReplicatedResponse, error) {
	state := shardservice.ReplicatedMemberState{Fence: shardservice.ReplicatedFence{Group: c.route.Group, AllocationGeneration: c.route.AllocationGeneration, Command: c.route.Command, MemberID: endpoint.Member, StoreID: endpoint.StoreID, NodeIncarnation: endpoint.NodeIncarnation, Term: 1}, LeaderID: endpoint.Member, Applied: 10, Commit: 10, CheckpointApplied: 1}
	switch request.Operation {
	case shardservice.ReplicatedProbe:
		return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedHandshake, HasState: true, State: state}, nil
	case shardservice.ReplicatedExecutionPinRead:
		value, err := shardservice.AppendReplicatedExecutionPinReadValue(nil, shardservice.ReplicatedExecutionPinReadValue{CommitClock: testPinClock(10)})
		return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedExecutionPinReadResult, HasState: true, State: state, ReadApplied: 10, Value: value}, err
	}
	c.proposals++
	return &shardservice.ReplicatedResponse{
		Kind: shardservice.ReplicatedRefusal, Refusal: c.refusal,
		HasState: true, State: state,
	}, nil
}

func endedPinAuthority(t *testing.T, refusal shardservice.ReplicatedRefusalCode) (
	*NativeDurableRequestExecutionPinAuthority, DurableRequestTypedExecutionContext, *endedPinClient, *NativeSession,
) {
	t.Helper()
	execution := typedExecutionFixture(t)
	_, _, route := lifecycleRunnerFixture(t)
	execution, _ = bindTypedExecutionPin(t, execution, route)
	client := &endedPinClient{route: route, refusal: refusal}
	executor, err := NewReplicatedExecutor(client, 1, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	principal := serviceauthz.Authority{Node: [16]byte{7}, Generation: 1}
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
	authority.now = func() int64 { return 10 }
	return authority, execution, client, session
}

// A request whose terminal entry deleted its pin, read as Sealed just
// before: the gateway finds no pin and proposes an Acquire, which the group
// refuses as a pin transition its state refuses. A pin still absent after
// that refusal ends the drive with a conflict, after one proposal and with
// nothing pending, instead of acquiring again until the request's deadline.
func TestDurableRequestPinAcquireOfAnEndedRequestIsAConflict(t *testing.T) {
	authority, execution, client, session := endedPinAuthority(t, shardservice.ReplicatedRefusalExecutionPinRefused)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	_, _, lease, err := authority.AcquireOrRecover(ctx, execution)
	if !errors.Is(err, ErrDurableRequestConflict) || lease.Valid() || ctx.Err() != nil ||
		client.proposals != 1 || session.pending {
		t.Fatalf("acquire of an ended request: err=%v lease=%t proposals=%d pending=%t",
			err, lease.Valid(), client.proposals, session.pending)
	}
}

// An admission bound is backpressure, not an answer about the pin: an
// Acquire refused that way while the pin is absent is never reported as a
// conflict. A call that cannot wait it out (no deadline) reports the bound
// after its one proposal.
func TestDurableRequestPinAcquireAdmissionBoundIsNotAConflict(t *testing.T) {
	authority, execution, client, session := endedPinAuthority(t, shardservice.ReplicatedRefusalAdmissionBound)
	_, _, lease, err := authority.AcquireOrRecover(context.Background(), execution)
	if !errors.Is(err, raftmodel.ErrAdmissionBound) || errors.Is(err, ErrDurableRequestConflict) ||
		durableRequestStalled(err) || lease.Valid() || client.proposals != 1 || session.pending {
		t.Fatalf("overloaded acquire without a deadline: err=%v lease=%t proposals=%d pending=%t",
			err, lease.Valid(), client.proposals, session.pending)
	}
}

// An Acquire refused for admission overload while the pin is absent is
// retried within the caller's deadline and then applies: the overload is
// not read as an ended request.
func TestDurableRequestPinAcquireOverloadIsRetriedAndThenApplies(t *testing.T) {
	f := newRenewerFixture(t)
	overloaded := 0
	f.client.admit = func(_ *kernelPinClient, _ executionpin.Command) shardservice.ReplicatedRefusalCode {
		if overloaded < 3 {
			overloaded++
			return shardservice.ReplicatedRefusalAdmissionBound
		}
		return shardservice.ReplicatedRefusalNone
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	_, _, lease, err := f.authority.AcquireOrRecover(ctx, f.execution)
	counts := f.client.counts()
	if err != nil || !lease.Valid() || overloaded != 3 || counts[executionpin.OperationAcquire] != 1 ||
		lease != mustLease(t, f.client.pin()) {
		t.Fatalf("overloaded acquire: err=%v lease=%+v refusals=%d applies=%v", err, lease, overloaded, counts)
	}
}

// A call whose deadline ends while an admission bound persists returns
// without a terminal outcome: the error keeps the bound it met, is
// unresolved, and is not read as an ended request.
func TestDurableRequestPinAdmissionBoundThroughTheDeadlineIsUnresolved(t *testing.T) {
	f := newRenewerFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	refusals := 0
	f.client.admit = func(_ *kernelPinClient, _ executionpin.Command) shardservice.ReplicatedRefusalCode {
		if refusals++; refusals == 3 {
			cancel() // the caller's deadline ends during the third refusal
		}
		return shardservice.ReplicatedRefusalAdmissionBound
	}
	_, _, lease, err := f.authority.AcquireOrRecover(ctx, f.execution)
	if !errors.Is(err, raftmodel.ErrAdmissionBound) || !errors.Is(err, ErrDurableRequestUnresolved) ||
		!errors.Is(err, context.Canceled) || errors.Is(err, ErrDurableRequestConflict) ||
		durableRequestStalled(err) || lease.Valid() || refusals != 3 {
		t.Fatalf("bound through the deadline: err=%v lease=%t refusals=%d", err, lease.Valid(), refusals)
	}
}

// endedRequestPins drives the real pin authority over the kernel client for
// a fixed execution, whatever context the service built.
type endedRequestPins struct {
	authority *NativeDurableRequestExecutionPinAuthority
	execution DurableRequestTypedExecutionContext
	calls     int
}

func (pins *endedRequestPins) AcquireOrRecover(ctx context.Context, _ DurableRequestTypedExecutionContext) (ReplicatedRoute, executionpin.AcquireCertificate, executionpin.LeaseCertificate, error) {
	pins.calls++
	return pins.authority.AcquireOrRecover(ctx, pins.execution)
}

// A client call races another controller's terminal: the gateway reads the
// pin as held by a lapsed foreign controller, and between that read and its
// Recover the other controller's terminal entry commits the request and
// deletes the pin, so the group refuses the Recover at admission. The
// authority re-reads, finds no pin, and reports the request ended; the
// service re-reads the head and returns the request's retained committed
// outcome to the client, not an error. With the Recover's first reply lost,
// its journal retry meets the same refusal; a retry after an unknown
// outcome cannot settle it, so it stays unknown, and the service's re-read
// of the head returns the same outcome.
func TestDurableRequestPinRecoverRacingAnotherControllersTerminalReturnsTheOutcome(t *testing.T) {
	for _, lostReply := range []bool{false, true} {
		t.Run(fmt.Sprintf("lost_reply_%t", lostReply), func(t *testing.T) {
			requireRecoverRacingTerminalReturnsTheOutcome(t, lostReply)
		})
	}
}

func requireRecoverRacingTerminalReturnsTheOutcome(t *testing.T, lostReply bool) {
	f := newRenewerFixture(t)
	binding, err := BuildDurableRequestExecutionPinBinding(f.execution)
	if err != nil {
		t.Fatal(err)
	}
	pin, err := executionpin.DerivePinID(binding)
	if err != nil {
		t.Fatal(err)
	}
	foreign := executionpin.ID{8}
	installed := executionpin.Apply(executionpin.Record{}, false, executionpin.Command{
		Operation: executionpin.OperationAcquire, Binding: binding, PinID: pin,
		AuthorityNode: foreign, AuthorityGeneration: 1, NextController: foreign, NextControllerEpoch: 1,
		NextLeaseExpiry: uint64(20 * time.Second),
	}, 1, hlc.Timestamp{WallTime: f.now}, executionpin.Digest{1}, executionpin.Digest{2})
	if installed.Reason != executionpin.ReasonApplied {
		t.Fatalf("foreign acquire: %+v", installed)
	}
	f.client.record, f.client.found = installed.Record, true
	f.advance(25 * time.Second) // past the foreign lease's expiry
	if lostReply {
		f.client.unknown = 1
	}

	targets := durableFaultTargets(t)
	request := durableFaultRequest(t, targets)
	resultRaw, err := AppendDurableRequestResult(nil, DurableRequestResult{
		Committed: true, AffectedRows: 2, Transaction: request.Program.Identity.ID,
		CommitTimestamp:         testTransactionTimestamp,
		CatalogGeneration:       request.Program.Identity.CatalogGeneration,
		ShardsFanned:            uint64(len(request.Program.Targets)),
		TransitionTag:           request.Program.Contract.CommitTransitionTag,
		TerminalStateDigest:     request.Program.Contract.CommitTerminalStateDigest,
		TerminalContractDigest:  request.Program.Contract.TerminalContractDigest,
		RetirementWitnessDigest: request.Program.Contract.RetirementWitnessDigest,
		Payload:                 []byte("committed-by-the-other-controller"),
	})
	if err != nil {
		t.Fatal(err)
	}
	keyDigest, err := requestledger.KeyDigest(request.Key.RequestKey)
	if err != nil {
		t.Fatal(err)
	}
	ledger := new(typedServiceLedger)
	var refused []executionpin.Operation
	f.client.admit = func(c *kernelPinClient, nested executionpin.Command) shardservice.ReplicatedRefusalCode {
		if len(refused) != 0 || ledger.head.Phase != requestledger.PhaseSealed {
			return shardservice.ReplicatedRefusalNone
		}
		// The other controller's terminal entry applies first: it commits
		// the request and deletes the pin, so admission finds no pin.
		refused = append(refused, nested.Operation)
		c.record, c.found = executionpin.Record{}, false
		ledger.head.Revision++
		ledger.head.Phase = requestledger.PhaseTerminal
		ledger.terminal = requestledger.TerminalRecord{
			Revision: ledger.head.Revision, Result: resultRaw, ResultDigest: requestledger.ResultDigest(resultRaw),
			KeyDigest: keyDigest, RequestDigest: requestledger.Digest(request.Key.Digest),
			PlanRoot:               ledger.head.PlanRoot,
			CatalogGeneration:      request.Program.Identity.CatalogGeneration,
			TerminalContractDigest: requestledger.Digest(request.Program.Contract.TerminalContractDigest),
			AckToken:               requestledger.AckToken{1},
		}
		return shardservice.ReplicatedRefusalExecutionPinRefused
	}
	pins := &endedRequestPins{authority: f.authority, execution: f.execution}
	service, err := newDurableRequestService(durableFaultTopology(t, targets), ledger, typedServiceRunnerStop{}, pins)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	outcome, err := service.Execute(ctx, request)
	counts := f.client.counts()
	if err != nil || !outcome.Committed || outcome.AffectedRows != 2 ||
		string(outcome.Result) != "committed-by-the-other-controller" ||
		outcome.TerminalRevision != ledger.head.Revision {
		t.Fatalf("client racing another controller's terminal: outcome=%+v err=%v", outcome, err)
	}
	wantCalls := 1
	if lostReply {
		wantCalls = 2 // the lost reply, then the journal retry
	}
	if len(refused) != 1 || refused[0] != executionpin.OperationRecover || pins.calls != wantCalls ||
		counts[executionpin.OperationRecover] != 0 || counts[executionpin.OperationAcquire] != 0 {
		t.Fatalf("refused=%v pin calls=%d applies=%v", refused, pins.calls, counts)
	}
	requireOnlyStallCount(t, service, DurableRequestStallNone)
}

// A Renew refused because the request's terminal entry deleted the pin
// after the gateway read it: the request's own drive reports the request
// ended, so its caller re-reads the head, and the renewal driver is told the
// pin is no longer held, so it stops renewing.
func TestDurableRequestPinRenewRefusedAfterTheTerminalEndsTheDrive(t *testing.T) {
	for _, renewOnly := range []bool{false, true} {
		f := newRenewerFixture(t)
		execution := f.acquire(t)
		f.advance(13 * time.Second) // the initial term's renewal is due
		var refused []executionpin.Operation
		f.client.admit = func(c *kernelPinClient, nested executionpin.Command) shardservice.ReplicatedRefusalCode {
			refused = append(refused, nested.Operation)
			c.record, c.found = executionpin.Record{}, false
			return shardservice.ReplicatedRefusalExecutionPinRefused
		}
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		var lease executionpin.LeaseCertificate
		var err error
		if renewOnly {
			lease, err = f.authority.RenewIfDue(ctx, execution)
		} else {
			_, _, lease, err = f.authority.AcquireOrRecover(ctx, execution)
		}
		cancel()
		if len(refused) != 1 || refused[0] != executionpin.OperationRenew || lease.Valid() {
			t.Fatalf("renewOnly=%t: refused=%v lease=%+v err=%v", renewOnly, refused, lease, err)
		}
		if renewOnly && err != errDurableRequestPinNotHeld {
			t.Fatalf("renewal driver after the terminal: %v", err)
		}
		if !renewOnly && (!errors.Is(err, ErrDurableRequestConflict) || !durableRequestStalled(err)) {
			t.Fatalf("drive renewal after the terminal: %v", err)
		}
		if counts := f.client.counts(); counts[executionpin.OperationRenew] != 0 {
			t.Fatalf("refused renewal applied: %v", counts)
		}
	}
}

// The machine's refusal of a pin transition and an admission bound reach
// the gateway as distinct errors: only the first is ErrExecutionPinRefused.
func TestExecutionPinRefusalAndAdmissionBoundUnwrapApart(t *testing.T) {
	refused := &ReplicatedRefusalError{Code: shardservice.ReplicatedRefusalExecutionPinRefused}
	bound := &ReplicatedRefusalError{Code: shardservice.ReplicatedRefusalAdmissionBound}
	if !errors.Is(refused, replicatedstate.ErrExecutionPinRefused) || errors.Is(refused, raftmodel.ErrAdmissionBound) ||
		errors.Is(bound, replicatedstate.ErrExecutionPinRefused) || !errors.Is(bound, raftmodel.ErrAdmissionBound) {
		t.Fatalf("refused=%v bound=%v", refused, bound)
	}
}
