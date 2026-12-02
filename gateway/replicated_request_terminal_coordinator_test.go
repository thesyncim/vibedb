package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
)

type terminalCoordinatorLedger struct {
	pin          *terminalCoordinatorPin
	head         requestledger.HeadRecord
	continuation requestledger.ContinuationRecord
	prepared     requestledger.PreparedTerminalRecord
	release      requestledger.SchemaPinReleaseRecord
	terminal     requestledger.TerminalRecord
	fault        requestledger.Operation
	operations   []requestledger.Operation
}

func (ledger *terminalCoordinatorLedger) ApplyCAS(
	_ context.Context,
	_ DurableRequestLedgerHome,
	_ requestledger.RequestKey,
	cas DurableRequestLifecycleCAS,
) (DurableRequestLifecycleCASResult, error) {
	ledger.operations = append(ledger.operations, cas.Operation)
	if cas.ExpectedRevision != ledger.head.Revision || cas.Revision != ledger.head.Revision+3 {
		return DurableRequestLifecycleCASResult{}, ErrDurableRequestConflict
	}
	var err error
	switch cas.Operation {
	case requestledger.OperationPrepareReleaseComplete:
		// The three steps in order, Complete with the terminal record the
		// release proof determines, as replicated apply runs them.
		head, prepared := ledger.head, cas.Prepared
		head, err = requestledger.MarkTerminalPrepared(head, ledger.continuation, prepared)
		var proof []byte
		if err == nil {
			proof, err = ledger.pin.release(cas.SchemaPin.Command)
		}
		var release requestledger.SchemaPinReleaseRecord
		if err == nil {
			head, release, err = requestledger.CompleteSchemaPinRelease(head, prepared, cas.SchemaPin, proof)
		}
		var terminal requestledger.TerminalRecord
		if err == nil {
			terminal, err = requestledger.NewTerminal(head, prepared, release, head.Revision+1)
		}
		if err == nil {
			head, err = requestledger.MarkTerminal(head, prepared, release, terminal)
		}
		if err == nil {
			// Complete deletes the prepared and schema-pin rows.
			ledger.head, ledger.terminal = head, terminal
		}
	default:
		err = ErrDurableRequestConflict
	}
	if err != nil {
		return DurableRequestLifecycleCASResult{}, err
	}
	if ledger.fault == cas.Operation {
		ledger.fault = requestledger.OperationInvalid
		return DurableRequestLifecycleCASResult{}, errLifecycleRunnerFault
	}
	return DurableRequestLifecycleCASResult{
		Ledger: replicatedstate.RequestLedgerCompletionResult{
			ResultCode: replicatedstate.ResultApplied,
		},
		Applied: ledger.head.Revision + 100,
	}, nil
}

func (ledger *terminalCoordinatorLedger) ReadRow(
	_ context.Context,
	_ DurableRequestLedgerHome,
	read DurableRequestLifecycleRead,
) (DurableRequestLifecycleRow, error) {
	row := DurableRequestLifecycleRow{Applied: ledger.head.Revision + 100, Kind: read.Kind}
	switch read.Kind {
	case replicatedstate.RequestLedgerReadHead:
		row.Found, row.Head = true, ledger.head
	case replicatedstate.RequestLedgerReadContinuation:
		row.Found, row.Continuation = true, ledger.continuation
	case replicatedstate.RequestLedgerReadPrepared:
		row.Found, row.Prepared = ledger.prepared.Revision != 0, ledger.prepared
	case replicatedstate.RequestLedgerReadSchemaPin:
		row.Found, row.SchemaPin = ledger.release.Revision != 0, ledger.release
	case replicatedstate.RequestLedgerReadTerminal:
		row.Found, row.Terminal = ledger.terminal.Revision != 0, ledger.terminal
	default:
		return DurableRequestLifecycleRow{}, ErrDurableRequestConflict
	}
	return row, nil
}

func (ledger *terminalCoordinatorLedger) ReadTerminalCut(
	_ context.Context,
	_ DurableRequestLedgerHome,
	_ requestledger.RequestKey,
) (durableRequestTerminalReadCut, error) {
	return durableRequestTerminalReadCut{
		Head: ledger.head, Continuation: ledger.continuation, Prepared: ledger.prepared,
		SchemaPin: ledger.release, Terminal: ledger.terminal, Applied: ledger.head.Revision + 100,
	}, nil
}

type terminalCoordinatorPin struct {
	record       executionpin.Record
	attempts     [][]byte
	fenceCalls   int
	fenceFaultAt int
}

func (pin *terminalCoordinatorPin) ValidateFence(
	_ context.Context,
	_ ReplicatedRoute,
	lease executionpin.LeaseCertificate,
) error {
	pin.fenceCalls++
	if pin.fenceFaultAt == pin.fenceCalls {
		return ErrDurableRequestConflict
	}
	return executionpin.ValidateSideEffectFence(lease, pin.record, pin.record.LastApplied, testPinClock(pin.record.LastApplied))
}

func (pin *terminalCoordinatorPin) release(exact []byte) ([]byte, error) {
	pin.attempts = append(pin.attempts, bytes.Clone(exact))
	command, err := executionpin.OpenCommand(exact)
	if err != nil {
		return nil, err
	}
	authority, err := executionpin.ReleaseAuthorityDigest(exact)
	if err != nil {
		return nil, err
	}
	transition := executionpin.Apply(pin.record, true, command, 77, testPinClock(77), executionpin.Digest(authority), executionpin.Digest{9})
	if transition.Reason != executionpin.ReasonApplied || !transition.Mutated {
		return nil, ErrDurableRequestConflict
	}
	pin.record = transition.Record
	proof, err := executionpin.CompletionFromRecord(executionpin.OperationRelease, pin.record)
	if err != nil {
		return nil, err
	}
	return executionpin.AppendCompletion(nil, proof)
}

func terminalCoordinatorFixture(t testing.TB) (
	DurableRequestTerminalPlan,
	requestledger.HeadRecord,
	requestledger.ContinuationRecord,
	*terminalCoordinatorPin,
) {
	t.Helper()
	_, _, route := lifecycleRunnerFixture(t)
	key := lifecycleKey()
	binding := executionpin.Binding{
		RequestKey:                mustExecutionPinRequestKey(t, key),
		RequestDigest:             executionpin.Digest(lifecycleDigest("terminal-request")),
		CatalogGeneration:         7,
		SchemaManifestDigest:      executionpin.Digest(lifecycleDigest("schema-certificate")),
		TransactionManifestDigest: executionpin.Digest{6},
		TargetAuthorityRoot:       executionpin.Digest{7}, TargetCount: 1,
		ExecutionContractDigest: executionpin.Digest{9},
		LedgerHomeGroup:         executionpin.ID(route.Group.GroupID),
	}
	executionPinID, err := executionpin.DerivePinID(binding)
	if err != nil {
		t.Fatal(err)
	}
	bindingDigest, err := executionpin.BindingDigest(binding)
	if err != nil {
		t.Fatal(err)
	}
	acquire := executionpin.Command{
		Operation: executionpin.OperationAcquire, Binding: binding, PinID: executionPinID,
		AuthorityNode: executionpin.ID{4}, AuthorityGeneration: 5,
		NextController: executionpin.ID{6}, NextControllerEpoch: 7,
		NextLeaseExpiry: 1_000,
	}
	acquired := executionpin.Apply(
		executionpin.Record{}, false, acquire, 10, testPinClock(10), executionpin.Digest{11}, executionpin.Digest{12},
	)
	if acquired.Reason != executionpin.ReasonApplied {
		t.Fatal("execution pin acquire fixture failed")
	}
	certificate, ok := acquired.Record.AcquireCertificate()
	if !ok {
		t.Fatal("missing acquire certificate")
	}
	certificateDigest, err := executionpin.AcquireCertificateDigest(certificate)
	if err != nil {
		t.Fatal(err)
	}
	release := acquire
	release.Operation = executionpin.OperationRelease
	release.ExpectedController = acquired.Record.Controller
	release.ExpectedControllerEpoch = acquired.Record.ControllerEpoch
	release.ExpectedLeaseExpiry = acquired.Record.LeaseExpiry
	release.ExpectedLeaseRevision = acquired.Record.LeaseRevision
	release.NextController = executionpin.ID{}
	release.NextControllerEpoch, release.NextLeaseExpiry = 0, 0
	release.AcquireCertificateDigest = certificateDigest

	planBytes, err := requestledger.AppendPlan(nil, bytes.Repeat([]byte{0x44}, 4096))
	if err != nil {
		t.Fatal(err)
	}
	cursor := []byte("terminal-cursor")
	contract := requestledger.ExecutionContract{
		CatalogGeneration: 7, PinID: requestledger.PinID{1},
		PinDigest:                    requestledger.Digest(bindingDigest),
		RouteSchemaCertificateDigest: requestledger.Digest(binding.SchemaManifestDigest),
		MaxPendingWaveBytes:          requestledger.MaxPendingWaveRecordBytes,
		MaxContinuationBytes:         requestledger.MaxContinuationRecordBytes,
		MaxTerminalBytes:             requestledger.MaxLifecyclePayloadBytes,
		MaxActivePayloadBytes:        2 * requestledger.MaxPlanPageBytes,
		MaxActivePayloadChunks:       2,
		PlanBuildID:                  lifecycleDigest("terminal-plan-build"), PlanBuildGeneration: 1,
		PlanningLeaseSpan: requestledger.MaxPlanningLeaseSpan, PlanningLeaseGeneration: 1,
		TerminalTransitionTag: 9, FinalWaveCount: 1,
		TerminalStateDigest:        requestledger.NextStateDigest(9, cursor),
		TerminalSummaryDigest:      lifecycleDigest("terminal-retirement"),
		AbortTerminalTransitionTag: 10, AbortFinalWaveCount: 1,
		AbortTerminalStateDigest: requestledger.NextStateDigest(10, cursor),
	}
	head, err := requestledger.NewHeadWithExecutionContract(
		key, requestledger.Digest(binding.RequestDigest), lifecycleDigest("terminal-contract"),
		contract, planBytes,
	)
	if err != nil {
		t.Fatal(err)
	}
	routePin, err := requestledger.NewRoutePinAcquiring(
		head, head.PinID, lifecycleDigest("route-binding"), lifecycleDigest("physical"),
		[]byte("acquire"),
	)
	if err != nil {
		t.Fatal(err)
	}
	routePin, err = requestledger.RecordVerifiedRoutePinAcquired(routePin, 2, []byte("acquired"))
	if err != nil {
		t.Fatal(err)
	}
	step := requestledger.StepRef{
		TargetSource: requestledger.PayloadSourcePlan, CommandSource: requestledger.PayloadSourcePlan,
		TargetOffset: 0, TargetLength: 8, CommandOffset: 8, CommandLength: 16,
		TargetDigest: lifecycleDigest("target"), CommandDigest: lifecycleDigest("command"),
	}
	pending, err := requestledger.NewPendingWaveWithRoutePin(
		head, requestledger.PayloadBuildRecord{}, head.Revision+1, routePin,
		[]requestledger.StepRef{step},
	)
	if err != nil {
		t.Fatal(err)
	}
	head, err = requestledger.InstallPendingWave(head, pending, requestledger.PayloadBuildRecord{}, routePin)
	if err != nil {
		t.Fatal(err)
	}
	continuation, err := requestledger.NewContinuation(
		head, pending, routePin, head.Revision+1, 9, cursor, []byte("settled"),
	)
	if err != nil {
		t.Fatal(err)
	}
	head, err = requestledger.AdvancePending(head, pending, continuation)
	if err != nil {
		t.Fatal(err)
	}
	intent := routePin
	routePin, err = requestledger.BeginRoutePinRelease(routePin, 3, []byte("release"))
	if err != nil {
		t.Fatal(err)
	}
	intent = routePin
	routePin, err = requestledger.RecordVerifiedRoutePinReleased(routePin, 4, []byte("released"))
	if err != nil {
		t.Fatal(err)
	}
	head, err = requestledger.MarkRoutePinReleased(head, routePin, head.Revision+1)
	if err != nil {
		t.Fatal(err)
	}
	_ = intent
	homePoint, _ := requestledger.Home(key)
	var ack requestledger.AckToken
	copy(ack[:], []byte("terminal-ack-capability-00000001"))
	pin := &terminalCoordinatorPin{record: acquired.Record}
	lease, ok := acquired.Record.LeaseCertificate()
	if !ok {
		t.Fatal("missing acquired lease certificate")
	}
	return DurableRequestTerminalPlan{
		Home: DurableRequestLedgerHome{
			Identity: replication.Digest(lifecycleDigest("terminal-home")), Point: homePoint,
			route: route,
		},
		Key: key, Outcome: requestledger.OutcomeCommitted,
		AffectedRows: 12, AffectedRowsValid: true, Result: []byte("committed-result"),
		RetirementWitness: head.TerminalSummaryDigest, AckToken: ack, Release: release,
		Lease: lease,
	}, head, continuation, pin
}

// The terminal is one entry. Its reply lost, the retry reads the terminal
// that entry published instead of releasing the pin again.
func TestDurableRequestTerminalCoordinatorLostTerminalReplyReleasesOnce(t *testing.T) {
	plan, head, continuation, pin := terminalCoordinatorFixture(t)
	ledger := &terminalCoordinatorLedger{
		pin:  pin,
		head: head, continuation: continuation, fault: requestledger.OperationPrepareReleaseComplete,
	}
	coordinator, err := newDurableRequestTerminalCoordinator(ledger, pin)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = coordinator.Complete(t.Context(), plan); !errors.Is(err, errLifecycleRunnerFault) {
		t.Fatalf("lost terminal reply = %v", err)
	}
	result, err := coordinator.Complete(t.Context(), plan)
	if err != nil || result.Terminal.Revision == 0 ||
		ledger.head.Phase != requestledger.PhaseTerminal ||
		!bytes.Equal(result.Terminal.Result, plan.Result) {
		t.Fatalf("result=%+v head=%+v err=%v", result, ledger.head, err)
	}
	if len(pin.attempts) != 1 || pin.record.Status != executionpin.StatusReleased ||
		len(ledger.operations) != 1 {
		t.Fatalf("release attempts=%d ledger operations=%v, want one of each", len(pin.attempts), ledger.operations)
	}
}

func TestDurableRequestTerminalCoordinatorFencesPreparedAndReleaseSideEffects(t *testing.T) {
	plan, head, continuation, pin := terminalCoordinatorFixture(t)
	pin.fenceFaultAt = 1
	ledger := &terminalCoordinatorLedger{pin: pin, head: head, continuation: continuation}
	coordinator, err := newDurableRequestTerminalCoordinator(ledger, pin)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = coordinator.Complete(t.Context(), plan); !errors.Is(err, ErrDurableRequestConflict) {
		t.Fatalf("changed/released pin at terminal admission = %v", err)
	}
	if pin.fenceCalls != 1 || len(pin.attempts) != 0 {
		t.Fatalf("fences=%d release proposals=%d, want 1/0", pin.fenceCalls, len(pin.attempts))
	}
}

func TestDurableRequestTerminalCoordinatorRejectsChangedResultAfterTerminal(t *testing.T) {
	plan, head, continuation, pin := terminalCoordinatorFixture(t)
	ledger := &terminalCoordinatorLedger{pin: pin, head: head, continuation: continuation}
	coordinator, err := newDurableRequestTerminalCoordinator(ledger, pin)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = coordinator.Complete(t.Context(), plan); err != nil {
		t.Fatal(err)
	}
	plan.Result = []byte("changed-result")
	if _, err = coordinator.Complete(t.Context(), plan); !errors.Is(err, ErrDurableRequestConflict) {
		t.Fatalf("changed result error = %v", err)
	}
	if len(pin.attempts) != 1 {
		t.Fatal("changed result reached the execution pin again")
	}
}

func TestDurableRequestTerminalCoordinatorExactCommandDigestStable(t *testing.T) {
	plan, head, continuation, pin := terminalCoordinatorFixture(t)
	ledger := &terminalCoordinatorLedger{pin: pin, head: head, continuation: continuation}
	coordinator, _ := newDurableRequestTerminalCoordinator(ledger, pin)
	result, err := coordinator.Complete(t.Context(), plan)
	if err != nil {
		t.Fatal(err)
	}
	if result.Terminal.SchemaPinReleaseCertificateDigest == (requestledger.Digest{}) ||
		len(pin.attempts) != 1 || sha256.Sum256(pin.attempts[0]) == ([32]byte{}) {
		t.Fatal("terminal release lacks exact command certificate")
	}
}
