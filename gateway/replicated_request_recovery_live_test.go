package gateway

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
)

// liveRacePins is one gateway's execution-pin client over a request whose
// pin either this gateway's call or another controller holds. Its first
// acquisition parks until the test releases it; whichever acquisition is
// allowed to execute settles the request in the shared ledger exactly as the
// typed runner would and reports the revision it reached.
type liveRacePins struct {
	ledger *recoveryTypedLedger
	// entered is closed when the first acquisition starts; resume releases it.
	entered chan struct{}
	resume  chan struct{}
	// first, when set, is returned by the first acquisition after resume
	// instead of executing: the lease this call held was taken over.
	first error
	// later, when set, is returned by every later acquisition.
	later error
	// following is closed when a later acquisition saw another controller.
	following chan struct{}
	// execute gates the acquisition that settles the request.
	execute chan struct{}

	calls      atomic.Int32
	executions *atomic.Int32
	retired    atomic.Int32
	followOnce sync.Once
}

func newLiveRacePins(ledger *recoveryTypedLedger, executions *atomic.Int32) *liveRacePins {
	return &liveRacePins{
		ledger: ledger, entered: make(chan struct{}), resume: make(chan struct{}),
		following: make(chan struct{}), execute: make(chan struct{}), executions: executions,
	}
}

func (pins *liveRacePins) AcquireOrRecover(
	ctx context.Context,
	execution DurableRequestTypedExecutionContext,
) (ReplicatedRoute, executionpin.AcquireCertificate, executionpin.LeaseCertificate, error) {
	none := func(err error) (ReplicatedRoute, executionpin.AcquireCertificate, executionpin.LeaseCertificate, error) {
		return ReplicatedRoute{}, executionpin.AcquireCertificate{}, executionpin.LeaseCertificate{}, err
	}
	if pins.calls.Add(1) == 1 {
		close(pins.entered)
		select {
		case <-pins.resume:
		case <-ctx.Done():
			return none(ctx.Err())
		}
		if pins.first != nil {
			return none(pins.first)
		}
	} else if pins.later != nil {
		// Another controller holds the pin; this call never executes and
		// learns the outcome only from the replicated head.
		pins.followOnce.Do(func() { close(pins.following) })
		return none(pins.later)
	}
	select {
	case <-pins.execute:
	case <-ctx.Done():
		return none(ctx.Err())
	}
	terminal, applied := pins.settle(execution.Key.RequestKey)
	return none(&durableRequestAdvancedError{revision: terminal.Revision, applied: applied})
}

// settle completes the request once, whoever calls it; a later caller finds
// the terminal already written, as a runner losing the terminal CAS would.
func (pins *liveRacePins) settle(key requestledger.RequestKey) (requestledger.TerminalRecord, uint64) {
	digest, _ := requestledger.KeyDigest(key)
	pins.ledger.mu.Lock()
	terminal, done := pins.ledger.terminal[digest]
	applied := pins.ledger.applied
	pins.ledger.mu.Unlock()
	if done {
		return terminal, applied
	}
	pins.executions.Add(1)
	terminal = pins.ledger.complete(panicTB{}, key)
	return terminal, pins.ledger.appliedIndex()
}

func (pins *liveRacePins) RetireTerminal(context.Context, DurableRequestTypedExecutionContext) error {
	pins.retired.Add(1)
	return nil
}

// panicTB reports a fixture failure from a goroutine that cannot call Fatal.
type panicTB struct{ testing.TB }

func (panicTB) Helper()                        {}
func (panicTB) Error(args ...any)              { panic(args) }
func (panicTB) Errorf(format string, _ ...any) { panic(format) }

func liveRaceWait(t *testing.T, signal <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func liveRaceTerminal(ledger *recoveryTypedLedger, key requestledger.RequestKey) requestledger.TerminalRecord {
	digest, _ := requestledger.KeyDigest(key)
	ledger.mu.Lock()
	defer ledger.mu.Unlock()
	return ledger.terminal[digest]
}

func liveRaceOutcomeIs(outcome DurableRequestOutcome, terminal requestledger.TerminalRecord) bool {
	return terminal.Revision != 0 && outcome.TerminalRevision == terminal.Revision &&
		outcome.ResultDigest == replication.Digest(terminal.ResultDigest) &&
		outcome.AckToken == DurableRequestAckToken(terminal.AckToken) && outcome.Committed &&
		string(outcome.Result) == "committed"
}

type liveRaceResult struct {
	outcome DurableRequestOutcome
	err     error
}

// TestDurableRequestRecoveryNeverAttemptsALocallyDrivenRequest runs a client
// Execute and recovery passes on the same DurableRequestService and key. The
// client is parked inside its execution-pin acquisition, long enough for the
// driver to read the Sealed head twice with no pin and judge it abandoned.
// The driver skips it because the same process is driving it, never acquires
// its pin, and the client returns its own terminal.
func TestDurableRequestRecoveryNeverAttemptsALocallyDrivenRequest(t *testing.T) {
	targets := durableFaultTargets(t)
	ledger := newRecoveryTypedLedger(16)
	topology := durableFaultTopology(t, targets)
	var executions atomic.Int32
	pins := newLiveRacePins(ledger, &executions)
	close(pins.execute)
	service, err := newDurableRequestService(topology, ledger, typedServiceRunnerStop{}, pins)
	if err != nil {
		t.Fatal(err)
	}
	request := durableFaultRequest(t, targets)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	client := make(chan liveRaceResult, 1)
	go func() {
		outcome, err := service.Execute(ctx, request)
		client <- liveRaceResult{outcome, err}
	}()
	liveRaceWait(t, pins.entered, "the client's pin acquisition")
	scanner := &recoveryListScanner{list: ledger.list, applied: ledger.appliedIndex}
	recovery := newTestDurableRequestRecovery(t, topology, service, scanner, new(recoveryNoPin), 8)
	runRecoveryPasses(t, recovery, 3)
	snapshot := recovery.Snapshot()
	if snapshot.SkippedLocal == 0 || snapshot.Attempts[DurableRequestRecoveryBackground] != 0 ||
		pins.calls.Load() != 1 {
		t.Fatalf("driver attempted a locally driven request: snapshot=%+v pin calls=%d",
			snapshot, pins.calls.Load())
	}
	close(pins.resume)
	result := <-client
	terminal := liveRaceTerminal(ledger, request.Key.RequestKey)
	if result.err != nil || !liveRaceOutcomeIs(result.outcome, terminal) || executions.Load() != 1 {
		t.Fatalf("client outcome=%+v err=%v terminal=%+v executions=%d",
			result.outcome, result.err, terminal, executions.Load())
	}
	if service.DrivingLocally(request.Key) {
		t.Fatal("in-flight set kept a returned call")
	}
	// Returned, the request is no longer local: a later pass may attempt it.
	runRecoveryPasses(t, recovery, 1)
	if after := recovery.Snapshot(); after.SkippedLocal != snapshot.SkippedLocal {
		t.Fatalf("skipped a request no call is driving: %+v", after)
	}
}

// TestDurableRequestClientFollowsAnotherGatewaysRecovery runs two
// DurableRequestService instances over one ledger. A client on gateway A
// acquires the execution pin and stalls; gateway B's driver judges the pin
// recoverable, takes it over, and is held mid-request. A resumes, finds its
// lease taken and then the pin held by B, and follows instead of reporting an
// unknown outcome. When B settles the request, A returns that same terminal:
// the same revision, result digest and ACK token, executed once.
func TestDurableRequestClientFollowsAnotherGatewaysRecovery(t *testing.T) {
	for iteration := 0; iteration < 25; iteration++ {
		targets := durableFaultTargets(t)
		ledger := newRecoveryTypedLedger(16)
		topology := durableFaultTopology(t, targets)
		var executions atomic.Int32
		pinsA := newLiveRacePins(ledger, &executions)
		pinsA.first = &durableExecutionPinAdvancedError{}
		pinsA.later = ErrDurableRequestPinHeld
		pinsB := newLiveRacePins(ledger, &executions)
		close(pinsB.resume)
		gatewayA, err := newDurableRequestService(topology, ledger, typedServiceRunnerStop{}, pinsA)
		if err != nil {
			t.Fatal(err)
		}
		gatewayB, err := newDurableRequestService(topology, ledger, typedServiceRunnerStop{}, pinsB)
		if err != nil {
			t.Fatal(err)
		}
		request := durableFaultRequest(t, targets)
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		client := make(chan liveRaceResult, 1)
		go func() {
			outcome, err := gatewayA.Execute(ctx, request)
			client <- liveRaceResult{outcome, err}
		}()
		liveRaceWait(t, pinsA.entered, "A's pin acquisition")

		scanner := &recoveryListScanner{list: ledger.list, applied: ledger.appliedIndex}
		recovery := newTestDurableRequestRecovery(t, topology, gatewayB, scanner, new(recoveryNoPin), 8)
		driver := make(chan error, 1)
		go func() {
			var err error
			for pass := 0; pass < 2 && err == nil; pass++ {
				err = recovery.Pass(ctx)
			}
			driver <- err
		}()
		liveRaceWait(t, pinsB.entered, "B's takeover")
		// B holds the pin mid-request; A's stale lease call now returns.
		close(pinsA.resume)
		liveRaceWait(t, pinsA.following, "A following B")
		close(pinsB.execute)

		result := <-client
		if err := <-driver; err != nil {
			t.Fatal(err)
		}
		cancel()
		terminal := liveRaceTerminal(ledger, request.Key.RequestKey)
		if result.err != nil || errors.Is(result.err, ErrDurableRequestUnresolved) ||
			!liveRaceOutcomeIs(result.outcome, terminal) {
			t.Fatalf("iteration %d: A outcome=%+v err=%v terminal=%+v", iteration, result.outcome, result.err, terminal)
		}
		snapshot := recovery.Snapshot()
		if executions.Load() != 1 || snapshot.Attempts[DurableRequestRecoveryBackground] != 1 ||
			snapshot.SkippedLocal != 0 {
			t.Fatalf("iteration %d: executions=%d snapshot=%+v", iteration, executions.Load(), snapshot)
		}
		if gatewayA.DrivingLocally(request.Key) || gatewayB.DrivingLocally(request.Key) {
			t.Fatalf("iteration %d: in-flight set kept a returned call", iteration)
		}
	}
}

// TestDurableRequestFollowEndsWithTheCallersContext: a client that keeps
// finding another controller's live pin follows only while its own context
// lives, and then reports the outcome unknown.
func TestDurableRequestFollowEndsWithTheCallersContext(t *testing.T) {
	targets := durableFaultTargets(t)
	ledger := newRecoveryTypedLedger(16)
	topology := durableFaultTopology(t, targets)
	var executions atomic.Int32
	pins := newLiveRacePins(ledger, &executions)
	close(pins.resume)
	pins.first, pins.later = ErrDurableRequestPinHeld, ErrDurableRequestPinHeld
	service, err := newDurableRequestService(topology, ledger, typedServiceRunnerStop{}, pins)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	_, err = service.Execute(ctx, durableFaultRequest(t, targets))
	if !errors.Is(err, ErrDurableRequestUnresolved) || !errors.Is(err, context.DeadlineExceeded) ||
		pins.calls.Load() < 2 || executions.Load() != 0 {
		t.Fatalf("err=%v calls=%d executions=%d", err, pins.calls.Load(), executions.Load())
	}
	// A recovery attempt never follows: it reports the held pin at once.
	before := pins.calls.Load()
	_, _, err = service.Replay(withDurableRequestRecoveryAttempt(t.Context()), durableFaultRequest(t, targets).Key)
	if !errors.Is(err, ErrDurableRequestPinHeld) || pins.calls.Load() != before+1 {
		t.Fatalf("recovery replay err=%v calls=%d", err, pins.calls.Load()-before)
	}
}
