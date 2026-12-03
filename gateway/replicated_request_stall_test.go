package gateway

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

// requireDurableRequestStall asserts that err names exactly one stall reason
// and that a reason other than an identity conflict does not also present
// itself as one.
func requireDurableRequestStall(t testing.TB, err error, want DurableRequestStallReason) {
	t.Helper()
	if !errors.Is(err, want.Sentinel()) {
		t.Fatalf("error %v does not wrap %v", err, want.Sentinel())
	}
	if got := ClassifyDurableRequestStall(err); got != want {
		t.Fatalf("error %v classified %s, want %s", err, got, want)
	}
	if want != DurableRequestStallIdentityConflict && errors.Is(err, ErrDurableRequestConflict) {
		t.Fatalf("%s refusal still reports an identity conflict: %v", want, err)
	}
}

func TestDurableRequestStallReasonSetIsClosed(t *testing.T) {
	label := regexp.MustCompile(`^[a-z]+(_[a-z]+)*$`)
	labels := make(map[string]DurableRequestStallReason)
	sentinels := make(map[error]DurableRequestStallReason)
	if DurableRequestStallNone.Sentinel() != nil || ClassifyDurableRequestStall(nil) != DurableRequestStallNone ||
		ClassifyDurableRequestStall(errors.New("unrelated")) != DurableRequestStallNone {
		t.Fatal("unclassified errors must carry no reason")
	}
	for reason := DurableRequestStallNone + 1; reason < DurableRequestStallReasonCount; reason++ {
		name, sentinel := reason.String(), reason.Sentinel()
		if !label.MatchString(name) || name == "none" || name == "invalid" {
			t.Fatalf("reason %d has metric label %q", reason, name)
		}
		if previous, ok := labels[name]; ok {
			t.Fatalf("reasons %d and %d share label %q", previous, reason, name)
		}
		labels[name] = reason
		if sentinel == nil {
			t.Fatalf("reason %s has no sentinel", name)
		}
		if previous, ok := sentinels[sentinel]; ok {
			t.Fatalf("reasons %s and %s share sentinel", previous, reason)
		}
		sentinels[sentinel] = reason
		requireDurableRequestStall(t, fmt.Errorf("site context: %w", sentinel), reason)
		// The generic wave wrapper may still join an identity conflict beside a
		// specific refusal; the specific reason wins.
		if got := ClassifyDurableRequestStall(errors.Join(sentinel, ErrDurableRequestConflict)); got != reason {
			t.Fatalf("joined %s classified %s", name, got)
		}
		if !durableRequestStalled(sentinel) {
			t.Fatalf("%s does not re-enter the drive loop", name)
		}
	}
	if DurableRequestStallReasonCount.String() != "invalid" || DurableRequestStallReasonCount.Sentinel() != nil {
		t.Fatal("out-of-range reason named")
	}
}

func TestDurableRequestLedgerRefusalNamesEachResultCode(t *testing.T) {
	for _, test := range []struct {
		code uint32
		want DurableRequestStallReason
	}{
		{replicatedstate.ResultRequestLedgerConflict, DurableRequestStallIdentityConflict},
		{replicatedstate.ResultRequestLedgerCapacity, DurableRequestStallLedgerCapacity},
		{replicatedstate.ResultRequestLedgerNotFound, DurableRequestStallLedgerNotFound},
		{replicatedstate.ResultRequestLedgerWrongRange, DurableRequestStallLedgerWrongRange},
		{replicatedstate.ResultStaleFence, DurableRequestStallIdentityConflict},
	} {
		requireDurableRequestStall(t, durableRequestLedgerRefusal(test.code), test.want)
	}
}

// stallCreateLedger settles Create with a fixed non-applied result code and
// retains no head, which is the Create refusal the ledger group emits.
type stallCreateLedger struct {
	*typedServiceLedger
	code uint32
}

func (ledger *stallCreateLedger) ApplyCAS(
	ctx context.Context,
	home DurableRequestLedgerHome,
	key requestledger.RequestKey,
	cas DurableRequestLifecycleCAS,
) (DurableRequestLifecycleCASResult, error) {
	if cas.Operation != requestledger.OperationCreate || ledger.code == 0 {
		return ledger.typedServiceLedger.ApplyCAS(ctx, home, key, cas)
	}
	return DurableRequestLifecycleCASResult{Ledger: replicatedstate.RequestLedgerCompletionResult{
		ResultCode: ledger.code, Operation: requestledger.OperationCreate,
	}, Applied: 2}, nil
}

func requireOnlyStallCount(t testing.TB, service *DurableRequestService, want DurableRequestStallReason) {
	t.Helper()
	snapshot := service.StallSnapshot()
	for reason, count := range snapshot {
		expected := uint64(0)
		if want != DurableRequestStallNone && DurableRequestStallReason(reason) == want {
			expected = 1
		}
		if count != expected {
			t.Fatalf("stall counters=%v, want exactly one %s", snapshot, want)
		}
	}
}

func TestDurableRequestCreateSettlementNamesItsResultCode(t *testing.T) {
	for _, test := range []struct {
		code uint32
		want DurableRequestStallReason
	}{
		{replicatedstate.ResultRequestLedgerConflict, DurableRequestStallIdentityConflict},
		{replicatedstate.ResultRequestLedgerCapacity, DurableRequestStallLedgerCapacity},
		{replicatedstate.ResultRequestLedgerNotFound, DurableRequestStallLedgerNotFound},
		{replicatedstate.ResultRequestLedgerWrongRange, DurableRequestStallLedgerWrongRange},
	} {
		t.Run(test.want.String(), func(t *testing.T) {
			targets := durableFaultTargets(t)
			request := durableFaultRequest(t, targets)
			ledger := &stallCreateLedger{typedServiceLedger: new(typedServiceLedger), code: test.code}
			service, err := newDurableRequestService(
				durableFaultTopology(t, targets), ledger, typedServiceRunnerStop{}, new(typedServicePinStop),
			)
			if err != nil {
				t.Fatal(err)
			}
			_, err = service.Begin(t.Context(), request)
			requireDurableRequestStall(t, err, test.want)
			if !strings.Contains(err.Error(), fmt.Sprintf("Create settlement code=%d", test.code)) {
				t.Fatalf("Create refusal lost its settlement context: %v", err)
			}
			// Only a capacity refusal is definite; every other code is
			// resolved by a head read and stays unresolved without one.
			if capacity := test.want == DurableRequestStallLedgerCapacity; errors.Is(err, ErrDurableRequestUnresolved) == capacity {
				t.Fatalf("Create code %d unresolved=%t: %v", test.code, !capacity, err)
			}
			requireOnlyStallCount(t, service, test.want)
		})
	}
}

// A capacity refusal at Create is returned as is: no head read, no identity
// conflict, no unresolved outcome. The same request is admitted once space
// frees.
func TestDurableRequestCreateCapacityRefusalIsDefiniteAndRetryable(t *testing.T) {
	targets := durableFaultTargets(t)
	request := durableFaultRequest(t, targets)
	ledger := &stallCreateLedger{typedServiceLedger: new(typedServiceLedger), code: replicatedstate.ResultRequestLedgerCapacity}
	service, err := newDurableRequestService(
		durableFaultTopology(t, targets), ledger, typedServiceRunnerStop{}, new(typedServicePinStop),
	)
	if err != nil {
		t.Fatal(err)
	}
	_, err = service.Begin(t.Context(), request)
	if !errors.Is(err, ErrDurableRequestCapacity) || errors.Is(err, ErrDurableRequestConflict) ||
		errors.Is(err, ErrDurableRequestUnresolved) || ledger.reads != 0 {
		t.Fatalf("capacity refusal err=%v reads=%d", err, ledger.reads)
	}
	ledger.code = 0
	begin, err := service.Begin(t.Context(), request)
	if err != nil || !begin.Created || !begin.ProgramMatches || ledger.reads != 0 {
		t.Fatalf("retry after space freed: begin=%+v reads=%d err=%v", begin, ledger.reads, err)
	}
	requireOnlyStallCount(t, service, DurableRequestStallLedgerCapacity)
}

// stallPins fails the first pin acquisition with a stall, optionally after a
// competing driver advanced the head, and then stops the drive.
type stallPins struct {
	ledger  *typedServiceLedger
	stall   error
	advance bool
	calls   int
}

func (pins *stallPins) AcquireOrRecover(context.Context, DurableRequestTypedExecutionContext) (ReplicatedRoute, executionpin.AcquireCertificate, executionpin.LeaseCertificate, error) {
	pins.calls++
	if pins.calls > 1 {
		return ReplicatedRoute{}, executionpin.AcquireCertificate{}, executionpin.LeaseCertificate{}, errTypedServicePin
	}
	if pins.advance {
		pins.ledger.head.Revision += 2
	}
	return ReplicatedRoute{}, executionpin.AcquireCertificate{}, executionpin.LeaseCertificate{},
		fmt.Errorf("gateway: execution pin site: %w", pins.stall)
}

// Every in-drive stall keeps the identity-conflict control flow: the drive
// re-reads the head, resumes only proven progress, and otherwise returns the
// named reason joined with ErrDurableRequestUnresolved, counted once. A pin
// held by another controller is the exception: the drive follows it.
func TestDurableRequestDriveStallsKeepReReadAndCountOnce(t *testing.T) {
	for reason := DurableRequestStallNone + 1; reason < DurableRequestStallReasonCount; reason++ {
		for _, advance := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/advance_%t", reason, advance), func(t *testing.T) {
				targets := durableFaultTargets(t)
				request := durableFaultRequest(t, targets)
				ledger := new(typedServiceLedger)
				pins := &stallPins{ledger: ledger, stall: reason.Sentinel(), advance: advance}
				service, err := newDurableRequestService(durableFaultTopology(t, targets), ledger, typedServiceRunnerStop{}, pins)
				if err != nil {
					t.Fatal(err)
				}
				_, err = service.Execute(t.Context(), request)
				if advance {
					if !errors.Is(err, errTypedServicePin) || pins.calls != 2 {
						t.Fatalf("proven progress after %s did not resume: calls=%d err=%v", reason, pins.calls, err)
					}
					requireOnlyStallCount(t, service, DurableRequestStallNone)
					return
				}
				if reason == DurableRequestStallPinHeld {
					// Another controller holds the request: the client follows
					// it, re-driving from the head instead of reporting the
					// outcome unknown; this fixture's next acquisition stops.
					if !errors.Is(err, errTypedServicePin) || pins.calls != 2 {
						t.Fatalf("held pin was not followed: calls=%d err=%v", pins.calls, err)
					}
					requireOnlyStallCount(t, service, DurableRequestStallNone)
					return
				}
				requireDurableRequestStall(t, err, reason)
				if !errors.Is(err, ErrDurableRequestUnresolved) || pins.calls != 1 {
					t.Fatalf("stall without progress: calls=%d err=%v", pins.calls, err)
				}
				requireOnlyStallCount(t, service, reason)
			})
		}
	}
}

// refusingLifecycleLedger refuses one lifecycle CAS with a fixed result code.
type refusingLifecycleLedger struct {
	*lifecycleRunnerLedger
	operation requestledger.Operation
	code      uint32
}

func (ledger *refusingLifecycleLedger) ApplyCAS(
	ctx context.Context,
	home DurableRequestLedgerHome,
	key requestledger.RequestKey,
	cas DurableRequestLifecycleCAS,
) (DurableRequestLifecycleCASResult, error) {
	if cas.Operation == ledger.operation {
		return DurableRequestLifecycleCASResult{Ledger: replicatedstate.RequestLedgerCompletionResult{
			ResultCode: ledger.code,
		}}, nil
	}
	return ledger.lifecycleRunnerLedger.ApplyCAS(ctx, home, key, cas)
}

func TestDurableRequestLifecycleWaveCASNamesLedgerRefusal(t *testing.T) {
	for _, operation := range []requestledger.Operation{requestledger.OperationPutPending, requestledger.OperationAdvance} {
		wave, head, route := lifecycleRunnerFixture(t)
		events := new(lifecycleRunnerEvents)
		ledger := &refusingLifecycleLedger{
			lifecycleRunnerLedger: &lifecycleRunnerLedger{head: head, events: events},
			operation:             operation,
			code:                  replicatedstate.ResultRequestLedgerWrongRange,
		}
		resolver := &lifecycleRunnerResolver{route: route, events: events}
		proposer := &lifecycleRunnerProposer{t: t, events: events, faultKind: -1,
			attempts: make(map[replication.CommandKind][][]byte)}
		runner, err := newDurableRequestLifecycleRunner(ledger, resolver, proposer)
		if err != nil {
			t.Fatal(err)
		}
		_, err = runner.RunWave(t.Context(), wave)
		requireDurableRequestStall(t, err, DurableRequestStallLedgerWrongRange)
	}
}

func TestDurableRequestLifecycleSettlementPassesParticipantRefusal(t *testing.T) {
	wave, initial, route := lifecycleRunnerFixture(t)
	wave.Transition, wave.Cursor = 0, nil
	wave.Settle = func(_, _ []byte) (uint32, []byte, error) {
		return 0, nil, durableRequestParticipantRefusal(replicatedstate.ResultWrongShard)
	}
	events := new(lifecycleRunnerEvents)
	ledger := &lifecycleRunnerLedger{head: initial, events: events}
	resolver := &lifecycleRunnerResolver{route: route, events: events}
	proposer := &lifecycleRunnerProposer{t: t, events: events, faultKind: -1,
		attempts: make(map[replication.CommandKind][][]byte)}
	runner, err := newDurableRequestLifecycleRunner(ledger, resolver, proposer)
	if err != nil {
		t.Fatal(err)
	}
	_, err = runner.RunWave(t.Context(), wave)
	requireDurableRequestStall(t, err, DurableRequestStallParticipantRefused)
	if !errors.Is(err, ErrReplicatedTransaction) ||
		!strings.Contains(err.Error(), fmt.Sprintf("settlement code %d", replicatedstate.ResultWrongShard)) {
		t.Fatalf("participant refusal lost its code: %v", err)
	}
}

// mismatchedPayloadStager retains a payload whose command differs from the
// one the wave rebuilt.
type mismatchedPayloadStager struct{ *lifecycleWaveStager }

func (stager mismatchedPayloadStager) Stage(ctx context.Context, home DurableRequestLedgerHome, key requestledger.RequestKey, ordinal uint64, target, command []byte, commandEpoch uint64) (DurableRequestDynamicPayload, error) {
	payload, err := stager.lifecycleWaveStager.Stage(ctx, home, key, ordinal, target, command, commandEpoch)
	if err != nil {
		return payload, err
	}
	payload.Command = append(append([]byte(nil), payload.Command...), 1)
	return payload, nil
}

func TestDurableRequestLifecycleStagedPayloadMismatchIsNamed(t *testing.T) {
	wave, initial, route := lifecycleRunnerFixture(t)
	events := new(lifecycleRunnerEvents)
	ledger := &lifecycleRunnerLedger{head: initial, events: events}
	resolver := &lifecycleRunnerResolver{route: route, events: events}
	proposer := &lifecycleRunnerProposer{t: t, events: events, faultKind: -1,
		attempts: make(map[replication.CommandKind][][]byte)}
	runner, err := newDurableRequestLifecycleRunner(ledger, resolver, proposer)
	if err != nil {
		t.Fatal(err)
	}
	runner.payloads = mismatchedPayloadStager{&lifecycleWaveStager{wave: wave, events: events, proposer: proposer}}
	wave.Step, wave.Build = requestledger.StepRef{}, requestledger.PayloadBuildRecord{}
	_, err = runner.RunStagedWave(t.Context(), wave)
	requireDurableRequestStall(t, err, DurableRequestStallPayloadMismatch)
	if len(proposer.attempts[replication.CommandMutationBatch]) != 0 {
		t.Fatal("mismatched payload reached a participant")
	}
}

func durableStallRunnerFixture(t *testing.T) (DurableRequestTypedExecutionContext, *distributedRunnerLedger, ReplicatedRoute, DurableRequestTerminalAuthority) {
	t.Helper()
	execution := typedExecutionFixture(t)
	execution.Recipe.Contract.CommitFinalWaveCount, execution.Recipe.Contract.AbortFinalWaveCount = 8, 11
	commit, abort := []byte("terminal-commit"), []byte("terminal-abort")
	execution.Recipe.Contract.CommitTerminalStateDigest = replication.Digest(requestledger.NextStateDigest(execution.Recipe.Contract.CommitTransitionTag, commit))
	execution.Recipe.Contract.AbortTerminalStateDigest = replication.Digest(requestledger.NextStateDigest(execution.Recipe.Contract.AbortTransitionTag, abort))
	_, head, route := lifecycleRunnerFixture(t)
	execution, release := bindTypedExecutionPin(t, execution, route)
	head.NextStepOrdinal, head.Revision = 0, 1
	return execution, &distributedRunnerLedger{head: head}, route, DurableRequestTerminalAuthority{
		CommitCursor: commit, AbortCursor: abort, AckToken: requestledger.AckToken{1}, Release: release,
	}
}

// A wrong-shard prepare vote is a group that no longer owns the wave's keys
// (a split moved them after the wave was sealed). The group wrote only a vote
// witness, so the request takes the abort branch to its aborted terminal.
func TestDurableRequestPrepareWrongShardAbortsTheRequest(t *testing.T) {
	execution, ledger, route, authority := durableStallRunnerFixture(t)
	waves := &distributedRunnerWaves{ledger: ledger, prepareRefusal: replicatedstate.ResultWrongShard}
	terminal := &distributedRunnerTerminal{}
	runner, err := newDurableRequestDistributedRunner(ledger, distributedRunnerResolver{base: route}, waves,
		distributedRunnerPayloads{}, terminal, distributedRunnerAuthority{value: authority})
	if err != nil {
		t.Fatal(err)
	}
	result, err := runner.RunTyped(t.Context(), execution)
	if err != nil {
		t.Fatal(err)
	}
	if terminal.calls != 1 || terminal.plan.Outcome != requestledger.OutcomeAborted ||
		terminal.plan.AffectedRowsValid || ledger.head.NextStepOrdinal != 11 || result.AbortRefusal != 0 {
		t.Fatalf("terminal=%+v calls=%d waves=%d refusal=%d", terminal.plan, terminal.calls,
			ledger.head.NextStepOrdinal, result.AbortRefusal)
	}
}

// shiftingRunnerResolver returns a later allocation generation for every
// target after the first measured pass, so the coordinator manifest rebuilt
// for the start command no longer seals to the measured descriptor.
type shiftingRunnerResolver struct {
	base  ReplicatedRoute
	calls *int
	after int
}

func (resolver shiftingRunnerResolver) ResolveDurableRequestTarget(ctx context.Context, logical DurableRequestLogicalTarget) (ReplicatedRoute, error) {
	route, err := distributedRunnerResolver{base: resolver.base}.ResolveDurableRequestTarget(ctx, logical)
	*resolver.calls++
	if *resolver.calls > resolver.after {
		route.AllocationGeneration++
	}
	return route, err
}

func TestDurableRequestCoordinatorDescriptorMismatchIsNamed(t *testing.T) {
	execution, ledger, route, authority := durableStallRunnerFixture(t)
	waves := &distributedRunnerWaves{ledger: ledger}
	terminal := &distributedRunnerTerminal{}
	var calls int
	resolver := shiftingRunnerResolver{base: route, calls: &calls, after: int(execution.Recipe.TargetCount)}
	runner, err := newDurableRequestDistributedRunner(ledger, resolver, waves,
		distributedRunnerPayloads{}, terminal, distributedRunnerAuthority{value: authority})
	if err != nil {
		t.Fatal(err)
	}
	_, err = runner.RunTyped(t.Context(), execution)
	requireDurableRequestStall(t, err, DurableRequestStallDescriptorMismatch)
	if terminal.calls != 0 {
		t.Fatal("mismatched manifest reached a terminal decision")
	}
}

func TestDurableRequestRunnerTargetResolveMismatchIsNamed(t *testing.T) {
	execution, ledger, route, authority := durableStallRunnerFixture(t)
	waves := &distributedRunnerWaves{ledger: ledger}
	resolver := lineageDriftResolver{base: route}
	runner, err := newDurableRequestDistributedRunner(ledger, resolver, waves,
		distributedRunnerPayloads{}, &distributedRunnerTerminal{}, distributedRunnerAuthority{value: authority})
	if err != nil {
		t.Fatal(err)
	}
	_, err = runner.RunTyped(t.Context(), execution)
	requireDurableRequestStall(t, err, DurableRequestStallRouteMismatch)
}

// lineageDriftResolver answers with a route whose lineage moved, as a split
// child does for a request that named its source.
type lineageDriftResolver struct{ base ReplicatedRoute }

func (resolver lineageDriftResolver) ResolveDurableRequestTarget(ctx context.Context, logical DurableRequestLogicalTarget) (ReplicatedRoute, error) {
	route, err := distributedRunnerResolver{base: resolver.base}.ResolveDurableRequestTarget(ctx, logical)
	route.LineageDigest[0] ^= 1
	return route, err
}

var errStallPinSessionClosed = errors.New("pin session journal closed")

type failingPinSessionFactory struct {
	DurableRequestExecutionPinSessionFactory
}

func (failingPinSessionFactory) OpenExecutionPinSession(context.Context, DurableRequestTypedExecutionContext, ReplicatedRoute) (*NativeSession, serviceauthz.Authority, func(), error) {
	return nil, serviceauthz.Authority{}, nil, errStallPinSessionClosed
}

func TestDurableRequestPinSessionOpenFailureIsNamed(t *testing.T) {
	execution := typedExecutionFixture(t)
	_, _, route := lifecycleRunnerFixture(t)
	execution, _ = bindTypedExecutionPin(t, execution, route)
	executor, err := NewReplicatedExecutor(&pendingPinReadClient{route: route}, 1, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	authority, err := NewNativeDurableRequestExecutionPinAuthority(executor, failingPinSessionFactory{})
	if err != nil {
		t.Fatal(err)
	}
	_, _, _, err = authority.AcquireOrRecover(t.Context(), execution)
	requireDurableRequestStall(t, err, DurableRequestStallPinSession)
	if !errors.Is(err, errStallPinSessionClosed) {
		t.Fatalf("session open cause lost: %v", err)
	}
}

func TestDurableRequestPinHeldByAnotherControllerIsNamed(t *testing.T) {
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
	owner := serviceauthz.Authority{Node: [16]byte{7}, Generation: 1}
	acquired := executionpin.Apply(executionpin.Record{}, false, executionpin.Command{
		Operation: executionpin.OperationAcquire, Binding: binding, PinID: pin,
		AuthorityNode: executionpin.ID(owner.Node), AuthorityGeneration: 1,
		NextController: executionpin.ID(owner.Node), NextControllerEpoch: 1, NextLeaseExpiry: testPinLeaseExpiry,
	}, 10, testPinClock(10), executionpin.Digest{1}, executionpin.Digest{2})
	if acquired.Reason != executionpin.ReasonApplied || acquired.Record.LeaseExpiry <= 10 {
		t.Fatalf("invalid live pin fixture: %+v", acquired)
	}
	executor, err := NewReplicatedExecutor(&pendingPinReadClient{route: route, record: acquired.Record}, 1, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	session, err := NewNativeSession(NativeSessionOptions{Executor: executor, Route: route,
		Distribution: string(route.Distribution), Shard: string(route.Shard), Tenant: execution.Recipe.Tenant,
		ClientID: replication.ID128{3}, RetryHome: execution.Recipe.Identity.RetryHome,
		Resolver: BaseRelationResolver{Relation: 1}, ProposalCapability: serviceauthz.CapabilityExecutionPin, ScopedCoordination: true})
	if err != nil {
		t.Fatal(err)
	}
	session.phase, session.epoch, session.nextSequence = nativeSessionActive, 1, 2
	other := serviceauthz.Authority{Node: [16]byte{8}, Generation: 1}
	authority, err := NewNativeDurableRequestExecutionPinAuthority(executor, pendingPinSessionFactory{session: session, principal: other})
	if err != nil {
		t.Fatal(err)
	}
	// Neither the replicated clock nor the local hint has reached the expiry.
	authority.now = func() int64 { return 10 }
	_, _, _, err = authority.AcquireOrRecover(t.Context(), execution)
	requireDurableRequestStall(t, err, DurableRequestStallPinHeld)
}
