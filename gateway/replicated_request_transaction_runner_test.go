package gateway

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
)

type recoveryAuthorityClient struct{ seen []serviceauthz.Authority }

func (c *recoveryAuthorityClient) DoReplicated(_ context.Context, _ ReplicatedEndpoint, request *shardservice.ReplicatedRequest) (*shardservice.ReplicatedResponse, error) {
	c.seen = append(c.seen, request.Authority)
	return nil, ErrReplicatedUnauthorized
}

func TestDurableRecoveryUsesServiceAuthorityNotCaller(t *testing.T) {
	_, _, route := lifecycleRunnerFixture(t)
	service := serviceauthz.Authority{Node: [16]byte{1}, Generation: 1}
	caller := serviceauthz.Authority{Node: [16]byte{2}, Generation: 1}
	client := &recoveryAuthorityClient{}
	executor, err := NewReplicatedExecutor(client, 1, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	waves := &DurableRequestLifecycleRunner{proposer: executor, pinAuthority: service}
	runner, err := NewDurableRequestDistributedRunner(&distributedRunnerLedger{}, distributedRunnerResolver{base: route}, waves,
		&DurableRequestDynamicPayloadStore{}, &DurableRequestTerminalCoordinator{}, distributedRunnerAuthority{}, &NativeDurableRequestExecutionPinAuthority{})
	if err != nil {
		t.Fatal(err)
	}
	ctx, err := serviceauthz.WithAuthority(t.Context(), caller)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = runner.recovery.ReadTransactionRecovery(ctx, route, replicatedstate.TransactionRecoveryReadRequest{
		Kind: replicatedstate.TransactionRecoveryLookupCoordinator, ID: distributedtxn.ID{1}, MinimumApplied: 1, MaxRows: 1,
		MaxBytes: uint32(replicatedstate.TransactionRecoverySummaryBytes + distributedtxn.MaxCoordinatorRecordBytes),
	})
	if len(client.seen) == 0 {
		t.Fatal("no recovery probe")
	}
	for _, got := range client.seen {
		if got != service {
			t.Fatalf("recovery forwarded caller authority: got=%+v want=%+v", got, service)
		}
	}
	if got, _ := serviceauthz.FromContext(ctx); got != caller {
		t.Fatal("modified caller context")
	}
}

type distributedRunnerLedger struct {
	head         requestledger.HeadRecord
	continuation requestledger.ContinuationRecord
}

func (ledger *distributedRunnerLedger) ApplyCAS(context.Context, DurableRequestLedgerHome, requestledger.RequestKey, DurableRequestLifecycleCAS) (DurableRequestLifecycleCASResult, error) {
	return DurableRequestLifecycleCASResult{}, ErrDurableRequest
}
func (ledger *distributedRunnerLedger) ReadRow(_ context.Context, _ DurableRequestLedgerHome, read DurableRequestLifecycleRead) (DurableRequestLifecycleRow, error) {
	switch read.Kind {
	case replicatedstate.RequestLedgerReadHead:
		return DurableRequestLifecycleRow{Applied: max(uint64(1), ledger.head.Revision), Found: true, Kind: read.Kind, Head: ledger.head}, nil
	case replicatedstate.RequestLedgerReadContinuation:
		return DurableRequestLifecycleRow{Applied: max(uint64(1), ledger.head.Revision), Found: ledger.continuation.Revision != 0, Kind: read.Kind, Continuation: ledger.continuation}, nil
	default:
		return DurableRequestLifecycleRow{}, ErrDurableRequest
	}
}

func (ledger *distributedRunnerLedger) ReadProgressCut(
	_ context.Context,
	_ DurableRequestLedgerHome,
	_ requestledger.RequestKey,
) (durableRequestProgressReadCut, error) {
	return durableRequestProgressReadCut{
		Head: ledger.head, Continuation: ledger.continuation,
		Applied: max(uint64(1), ledger.head.Revision),
	}, nil
}

type distributedRunnerPayloads struct{}

type advancedPayloadCleanup struct{ calls int }

func (cleanup *advancedPayloadCleanup) Cleanup(context.Context, DurableRequestLedgerHome, requestledger.RequestKey) (uint64, error) {
	cleanup.calls++
	// Stop after observing ordering; transaction execution is covered separately.
	return 0, errDynamicPayloadFault
}

// TestDurableRequestDistributedRunnerCleansAdvancedPayloadFirst proves a
// drive that finds an advanced wave's staged payload, whether or not its
// cleanup already started, reclaims it before any other step.
func TestDurableRequestDistributedRunnerCleansAdvancedPayloadFirst(t *testing.T) {
	for _, nextChunk := range []uint64{0, 1} {
		t.Run(fmt.Sprintf("next_chunk_%d", nextChunk), func(t *testing.T) {
			execution := typedExecutionFixture(t)
			_, head, route := lifecycleRunnerFixture(t)
			head.NextStepOrdinal = 1
			head.CleanupBuildDigest = requestledger.Digest{1}
			head.CleanupNextChunk = nextChunk
			ledger := &distributedRunnerLedger{head: head}
			cleanup := &advancedPayloadCleanup{}
			runner, err := newDurableRequestDistributedRunner(ledger, distributedRunnerResolver{base: route},
				&distributedRunnerWaves{ledger: ledger}, cleanup, &distributedRunnerTerminal{}, distributedRunnerAuthority{})
			if err != nil {
				t.Fatal(err)
			}
			if _, err = runner.RunTyped(t.Context(), execution); !errors.Is(err, errDynamicPayloadFault) || cleanup.calls != 1 {
				t.Fatalf("cleanup=%d err=%v", cleanup.calls, err)
			}
		})
	}
}

func (distributedRunnerPayloads) Stage(_ context.Context, _ DurableRequestLedgerHome, _ requestledger.RequestKey, _ uint64, target, command []byte) (DurableRequestDynamicPayload, error) {
	step := requestledger.StepRef{TargetSource: requestledger.PayloadSourceDynamic, CommandSource: requestledger.PayloadSourceDynamic,
		TargetLength: uint64(len(target)), CommandOffset: uint64(len(target)), CommandLength: uint64(len(command)),
		TargetDigest:  requestledger.Digest(replication.CompletionResultDigest(1, 1, target)),
		CommandDigest: requestledger.Digest(replication.CompletionResultDigest(1, 1, command))}
	return DurableRequestDynamicPayload{Step: step, Target: bytes.Clone(target), Command: bytes.Clone(command)}, nil
}
func (distributedRunnerPayloads) Cleanup(context.Context, DurableRequestLedgerHome, requestledger.RequestKey) (uint64, error) {
	return 1, nil
}

type distributedRunnerWaves struct {
	ledger              *distributedRunnerLedger
	fault               distributedtxn.ReplicatedOperation
	retireBeforeAdvance bool
	retiredRecord       *replicatedstate.TransactionRecoveryRecord
	retirementCommand   []byte
	prepareConflict     bool
	prepareRefusal      uint32
	manifestPayload     []byte
	decisionSettled     bool
	committed           bool
	// prepareStamps, when set, gives each prepare ordinal its own prepare
	// timestamp; the fake then decides, applies and retires at
	// max(carried, coordinatorPrepare) the way the coordinator group does.
	prepareStamps      map[uint64]hlc.Timestamp
	coordinatorPrepare hlc.Timestamp
	decided            hlc.Timestamp
	controls           []distributedtxn.ReplicatedCommand
	// holdRelease withholds the apply-release of that participant ordinal
	// once: the wave fails before the participant applies it.
	holdRelease          int
	admissionFailures    int
	admissionError       error
	admissionCommands    [][]byte
	wantMembershipStable bool
	// pinDigest is the execution-pin binding every command of the request
	// must carry; the first wave fixes it.
	pinDigest distributedtxn.Digest
	// beginFloor, when set, is the coordinator group's reclaim floor, above
	// the request's begin: the group refuses the coordinator begin, keeps
	// no coordinator, and answers a coordinator transition only when it
	// carries a begin below the floor, as the state machine does. Any other
	// transition on the absent coordinator gets no completion.
	beginFloor int64
	// stopAt fails the wave at that ordinal once, before it applies.
	stopAt uint64
}

func (waves *distributedRunnerWaves) ReadTransactionRecovery(_ context.Context, route ReplicatedRoute, read replicatedstate.TransactionRecoveryReadRequest) (ReplicatedTransactionRecoveryResult, error) {
	if route.membershipStable != waves.wantMembershipStable {
		return ReplicatedTransactionRecoveryResult{}, errors.New("recovery lost sealed membership mode")
	}
	if read.Kind == replicatedstate.TransactionRecoveryLookupTarget {
		if waves.decisionSettled {
			// Once the decision is durable, participants may already have
			// applied/released and retired their prepare records.
			return ReplicatedTransactionRecoveryResult{}, errors.New("prepared state read after durable decision")
		}
		return ReplicatedTransactionRecoveryResult{Complete: true, Records: []replicatedstate.TransactionRecoveryRecord{{
			ID: read.ID, Role: distributedtxn.ReplicatedRoleTarget,
			State: uint8(distributedtxn.TargetPrepared), PrepareTimestamp: testTransactionTimestamp,
		}}}, nil
	}
	if waves.retiredRecord != nil {
		return ReplicatedTransactionRecoveryResult{Complete: true, Records: []replicatedstate.TransactionRecoveryRecord{*waves.retiredRecord}}, nil
	}
	if len(waves.manifestPayload) == 0 {
		return ReplicatedTransactionRecoveryResult{}, ErrDurableRequestUnresolved
	}
	control, err := distributedtxn.OpenManifestCoordinator(waves.manifestPayload)
	if err != nil {
		return ReplicatedTransactionRecoveryResult{}, err
	}
	record := replicatedstate.TransactionRecoveryRecord{
		ID: control.ID, Role: distributedtxn.ReplicatedRoleCoordinator,
		PayloadKind: distributedtxn.ReplicatedPayloadManifestCoordinator,
		Payload:     bytes.Clone(waves.manifestPayload),
	}
	if waves.committed {
		record.CoordinatorDecision = distributedtxn.CoordinatorCommitted
		record.CommitTimestamp = testTransactionTimestamp
		if !waves.decided.IsEmpty() {
			record.CommitTimestamp = waves.decided
		}
	}
	return ReplicatedTransactionRecoveryResult{Complete: true, Records: []replicatedstate.TransactionRecoveryRecord{record}}, nil
}

// belowFloorCoordinator answers a coordinator wave on a group whose reclaim
// floor passed the request's begin.
func (waves *distributedRunnerWaves) belowFloorCoordinator(
	wave DurableRequestWave,
	command replication.CommandView,
	control distributedtxn.ReplicatedCommand,
) (DurableRequestWaveResult, error) {
	var result [36]byte
	code := uint32(replicatedstate.ResultApplied)
	switch {
	case control.Operation == distributedtxn.ReplicatedBeginPrepareManifestCoordinator:
		if control.BeginWall >= waves.beginFloor {
			return DurableRequestWaveResult{}, errors.New("begin above the floor")
		}
		code = replicatedstate.ResultTransactionReclaimed
		result[0], result[1] = byte(control.Role), byte(control.Operation)
		binary.LittleEndian.PutUint64(result[24:32], uint64(waves.beginFloor))
	case control.Operation != distributedtxn.ReplicatedCommitCoordinator &&
		control.BeginWall > 0 && control.BeginWall < waves.beginFloor:
		result = transactionOrchestratorResult(control.Role, control.Operation, control.ExpectedRevision+1, -1)
	default:
		return DurableRequestWaveResult{}, replicatedstate.ErrCompletionNotFound
	}
	observation := appendTransactionOrchestratorCompletion(command, code, result[:], wave.Ordinal+1)
	transition, cursor, err := wave.Settle(wave.Command, observation)
	if err != nil {
		return DurableRequestWaveResult{}, err
	}
	waves.ledger.head.NextStepOrdinal = wave.Ordinal + 1
	waves.ledger.head.Revision++
	waves.ledger.continuation = requestledger.ContinuationRecord{
		Revision: waves.ledger.head.Revision, SettledOrdinal: wave.Ordinal,
		TransitionTag: transition, Cursor: bytes.Clone(cursor), Observation: bytes.Clone(observation),
	}
	waves.controls = append(waves.controls, control)
	return DurableRequestWaveResult{}, nil
}

func (waves *distributedRunnerWaves) RunStagedWave(_ context.Context, wave DurableRequestWave) (DurableRequestWaveResult, error) {
	if waves.admissionError != nil {
		waves.admissionCommands = append(waves.admissionCommands, bytes.Clone(wave.Command))
		if waves.admissionFailures > 0 {
			waves.admissionFailures--
			return DurableRequestWaveResult{}, waves.admissionError
		}
	}
	command, err := replication.OpenCommand(wave.Command)
	if err != nil {
		return DurableRequestWaveResult{}, err
	}
	if replication.IsMembershipStableAuthority(command.AuthorityClass) != waves.wantMembershipStable {
		return DurableRequestWaveResult{}, errors.New("wave lost sealed membership mode")
	}
	controlView, err := distributedtxn.OpenReplicatedCommand(command.TransactionBytes())
	if err != nil {
		return DurableRequestWaveResult{}, err
	}
	control := controlView.Command()
	if control.ControllerEpoch != wave.CommandEpoch || wave.CommandEpoch == 0 || wave.CommandEpoch > wave.ExecutionPinLease.ControllerEpoch ||
		control.ExecutionPinDigest == (distributedtxn.Digest{}) ||
		waves.pinDigest != (distributedtxn.Digest{}) && control.ExecutionPinDigest != waves.pinDigest {
		return DurableRequestWaveResult{}, fmt.Errorf("transaction command lacks exact execution-pin fence")
	}
	waves.pinDigest = control.ExecutionPinDigest
	if waves.stopAt != 0 && wave.Ordinal == waves.stopAt {
		waves.stopAt = 0
		return DurableRequestWaveResult{}, errLifecycleRunnerFault
	}
	if waves.beginFloor != 0 && control.Role == distributedtxn.ReplicatedRoleCoordinator {
		return waves.belowFloorCoordinator(wave, command, control)
	}
	if control.Operation == distributedtxn.ReplicatedBeginPrepareManifestCoordinator {
		coordinator, _, openErr := distributedtxn.OpenReplicatedManifestStart(control.Payload)
		if openErr != nil {
			return DurableRequestWaveResult{}, openErr
		}
		waves.manifestPayload = bytes.Clone(coordinator)
	}
	affected := int64(-1)
	if control.Operation == distributedtxn.ReplicatedApplyReleaseTarget {
		affected = 1
	}
	if control.Operation == distributedtxn.ReplicatedRetireCoordinator {
		summary, openErr := distributedtxn.OpenReplicatedRetirementSummary(control.Payload)
		if openErr != nil {
			return DurableRequestWaveResult{}, openErr
		}
		if summary.AffectedRowsValid {
			affected = summary.AffectedRows
		}
	}
	code := uint32(replicatedstate.ResultApplied)
	if waves.prepareConflict && control.Operation == distributedtxn.ReplicatedStagePrepareTarget {
		waves.prepareConflict = false
		code = replicatedstate.ResultIndexConflict
	}
	if waves.prepareRefusal != 0 && control.Operation == distributedtxn.ReplicatedStagePrepareTarget {
		code = waves.prepareRefusal
	}
	result := transactionOrchestratorResult(control.Role, control.Operation, max(uint64(1), control.ExpectedRevision+1), affected)
	if waves.prepareStamps != nil {
		waves.controls = append(waves.controls, control)
	}
	if control.Operation == distributedtxn.ReplicatedApplyReleaseTarget && waves.holdRelease > 0 {
		waves.holdRelease--
		if waves.holdRelease == 0 {
			return DurableRequestWaveResult{}, errLifecycleRunnerFault
		}
	}
	if waves.prepareStamps != nil {
		var ts hlc.Timestamp
		switch control.Operation {
		case distributedtxn.ReplicatedStagePrepareTarget:
			ts = waves.prepareStamps[wave.Ordinal]
		case distributedtxn.ReplicatedCommitCoordinator:
			ts = control.CommitTimestamp
			if ts.Less(waves.coordinatorPrepare) {
				ts = waves.coordinatorPrepare
			}
			waves.decided = ts
		case distributedtxn.ReplicatedApplyReleaseTarget:
			ts = control.CommitTimestamp
		case distributedtxn.ReplicatedRetireCoordinator:
			if affected >= 0 {
				ts = waves.decided
			}
		}
		binary.LittleEndian.PutUint64(result[24:32], uint64(ts.WallTime))
		binary.LittleEndian.PutUint32(result[32:36], uint32(ts.Logical))
	}
	observation := appendTransactionOrchestratorCompletion(command, code, result[:], wave.Ordinal+1)
	transition, cursor, err := wave.Settle(wave.Command, observation)
	if err != nil {
		return DurableRequestWaveResult{}, err
	}
	if control.Operation == distributedtxn.ReplicatedRetireCoordinator && waves.retireBeforeAdvance {
		if waves.retiredRecord == nil {
			waves.fault = distributedtxn.ReplicatedOperationInvalid
			waves.retirementCommand = bytes.Clone(wave.Command)
			waves.retiredRecord = &replicatedstate.TransactionRecoveryRecord{ID: control.ID, Role: control.Role,
				State: uint8(distributedtxn.CoordinatorRetired), Revision: control.ExpectedRevision + 1,
				PayloadKind: distributedtxn.ReplicatedPayloadManifestCoordinator, PayloadCount: 3,
				AffectedRows: max(int64(0), affected), AffectedRowsValid: affected >= 0}
			if affected >= 0 {
				waves.retiredRecord.CoordinatorDecision = distributedtxn.CoordinatorCommitted
				waves.retiredRecord.CommitTimestamp = testTransactionTimestamp
			}
			return DurableRequestWaveResult{}, errLifecycleRunnerFault
		}
		if !bytes.Equal(waves.retirementCommand, wave.Command) {
			return DurableRequestWaveResult{}, errors.New("retirement retry changed exact command")
		}
	}
	waves.ledger.head.NextStepOrdinal = wave.Ordinal + 1
	waves.ledger.head.Revision++
	waves.ledger.continuation = requestledger.ContinuationRecord{
		Revision: waves.ledger.head.Revision, SettledOrdinal: wave.Ordinal,
		TransitionTag: transition, Cursor: bytes.Clone(cursor), Observation: bytes.Clone(observation),
	}
	if control.Operation == distributedtxn.ReplicatedCommitCoordinator || control.Operation == distributedtxn.ReplicatedAbortCoordinator {
		waves.decisionSettled = true
		waves.committed = control.Operation == distributedtxn.ReplicatedCommitCoordinator
	}
	if waves.fault == control.Operation {
		waves.fault = distributedtxn.ReplicatedOperationInvalid
		return DurableRequestWaveResult{}, errLifecycleRunnerFault
	}
	return DurableRequestWaveResult{Observation: observation, Revision: waves.ledger.head.Revision}, nil
}

type refreshingRunnerLedger struct{ *distributedRunnerLedger }

func (l refreshingRunnerLedger) ReadTerminalCut(context.Context, DurableRequestLedgerHome, requestledger.RequestKey) (durableRequestTerminalReadCut, error) {
	return durableRequestTerminalReadCut{Head: l.head, Continuation: l.continuation, Applied: max(uint64(1), l.head.Revision)}, nil
}

type refreshingRunnerPins struct {
	record executionpin.Record
	calls  int
}

func (p *refreshingRunnerPins) AcquireOrRecover(_ context.Context, e DurableRequestTypedExecutionContext) (ReplicatedRoute, executionpin.AcquireCertificate, executionpin.LeaseCertificate, error) {
	if p.calls == 0 {
		a, l := e.ExecutionPinAcquire, e.ExecutionPinLease
		p.record = executionpin.Record{Status: executionpin.StatusActive, LastOperation: executionpin.OperationAcquire,
			PinID: a.PinID, Binding: a.Binding, AcquireAuthorityDigest: a.AuthorityDigest, CurrentAuthorityDigest: l.AuthorityDigest,
			AcquireApplied: a.Applied, AcquireController: a.Controller, AcquireControllerEpoch: a.ControllerEpoch, AcquireLeaseExpiry: a.LeaseExpiry,
			Controller: l.Controller, ControllerEpoch: l.ControllerEpoch, LeaseExpiry: l.LeaseExpiry, LeaseRevision: l.Revision, LeaseApplied: l.Applied,
			LastApplied: a.Applied, LastCommandDigest: executionpin.Digest{1}}
	}
	a, _ := p.record.AcquireCertificate()
	digest, _ := executionpin.AcquireCertificateDigest(a)
	c := executionpin.Command{Operation: executionpin.OperationRecover, Binding: p.record.Binding, PinID: p.record.PinID,
		AuthorityNode: p.record.Controller, AuthorityGeneration: 1, ExpectedController: p.record.Controller, ExpectedControllerEpoch: p.record.ControllerEpoch,
		ExpectedLeaseExpiry: p.record.LeaseExpiry, ExpectedLeaseRevision: p.record.LeaseRevision,
		NextController: p.record.Controller, NextControllerEpoch: p.record.ControllerEpoch + 1, NextLeaseExpiry: p.record.LeaseExpiry + 1 + testPinLeaseExpiry, AcquireCertificateDigest: digest}
	transition := executionpin.Apply(p.record, true, c, p.record.LeaseExpiry+1, testPinClock(p.record.LeaseExpiry+1), executionpin.Digest{3}, executionpin.Digest{byte(p.calls + 2)})
	if transition.Reason != executionpin.ReasonApplied || !transition.Mutated {
		return ReplicatedRoute{}, a, executionpin.LeaseCertificate{}, ErrDurableRequestConflict
	}
	p.record = transition.Record
	p.calls++
	l, _ := p.record.LeaseCertificate()
	return e.Home.borrowedRoute(), a, l, nil
}

type retainedEpochRunnerPayloads struct{ distributedRunnerPayloads }

func (retainedEpochRunnerPayloads) ExistingCommandEpoch(_ context.Context, _ DurableRequestLedgerHome, _ requestledger.RequestKey, ordinal uint64) (uint64, error) {
	if ordinal == 0 {
		return 1, nil
	}
	return 0, nil
}

type refreshingRunnerAuthority struct {
	distributedRunnerAuthority
	lastEpoch uint64
}

func (a *refreshingRunnerAuthority) TerminalAuthority(_ context.Context, e DurableRequestTypedExecutionContext) (DurableRequestTerminalAuthority, error) {
	a.lastEpoch = e.ExecutionPinLease.ControllerEpoch
	value := a.value
	value.AckToken[0] = byte(a.lastEpoch)
	value.Release.ExpectedController = e.ExecutionPinLease.Controller
	value.Release.ExpectedControllerEpoch = a.lastEpoch
	value.Release.ExpectedLeaseExpiry = e.ExecutionPinLease.LeaseExpiry
	value.Release.ExpectedLeaseRevision = e.ExecutionPinLease.Revision
	return value, nil
}

func TestDurableRequestDistributedRunnerRefreshesOnlyUnfinishedWavesAndTerminal(t *testing.T) {
	execution := typedExecutionFixture(t)
	execution.Recipe.Contract.CommitFinalWaveCount, execution.Recipe.Contract.AbortFinalWaveCount = 8, 11
	commit, abort := []byte("terminal-commit"), []byte("terminal-abort")
	execution.Recipe.Contract.CommitTerminalStateDigest = replication.Digest(requestledger.NextStateDigest(execution.Recipe.Contract.CommitTransitionTag, commit))
	execution.Recipe.Contract.AbortTerminalStateDigest = replication.Digest(requestledger.NextStateDigest(execution.Recipe.Contract.AbortTransitionTag, abort))
	_, head, route := lifecycleRunnerFixture(t)
	execution, release := bindTypedExecutionPin(t, execution, route)
	head.NextStepOrdinal, head.Revision = 0, 1
	base := &distributedRunnerLedger{head: head}
	ledger := refreshingRunnerLedger{base}
	waves := &distributedRunnerWaves{ledger: base, fault: distributedtxn.ReplicatedBeginPrepareManifestCoordinator}
	terminal := &distributedRunnerTerminal{}
	authority := &refreshingRunnerAuthority{distributedRunnerAuthority: distributedRunnerAuthority{value: DurableRequestTerminalAuthority{CommitCursor: commit, AbortCursor: abort, Release: release}}}
	runner, err := newDurableRequestDistributedRunner(ledger, distributedRunnerResolver{base: route}, waves, retainedEpochRunnerPayloads{}, terminal, authority)
	if err != nil {
		t.Fatal(err)
	}
	pins := &refreshingRunnerPins{}
	runner.pins = pins
	if _, err = runner.RunTyped(t.Context(), execution); !errors.Is(err, errLifecycleRunnerFault) {
		t.Fatal("expected committed first-wave cut", err)
	}
	if pins.calls != 1 {
		t.Fatalf("first wave acquisitions=%d", pins.calls)
	}
	if err = execution.Targets.Reset(); err != nil {
		t.Fatal(err)
	}
	if _, err = runner.RunTyped(t.Context(), execution); err != nil {
		t.Fatal(err)
	}
	if pins.calls != 9 || terminal.plan.Lease.ControllerEpoch != 10 || authority.lastEpoch != 10 || terminal.plan.AckToken[0] != 10 || terminal.plan.Release.ExpectedControllerEpoch != 10 {
		t.Fatalf("refreshes=%d terminalepoch=%d authority=%d ack=%d release=%d", pins.calls, terminal.plan.Lease.ControllerEpoch, authority.lastEpoch, terminal.plan.AckToken[0], terminal.plan.Release.ExpectedControllerEpoch)
	}
	old := execution.ExecutionPinLease
	if executionpin.ValidateSideEffectFence(old, pins.record, pins.record.LeaseApplied, testPinClock(pins.record.LeaseApplied)) == nil {
		t.Fatal("old controller retained side-effect authority")
	}
}

func TestDurableRequestWaveRetriesOnlyExpiredAdmissionWithinBound(t *testing.T) {
	for _, test := range []struct {
		name               string
		failures, attempts int
		fault              error
		admitted           bool
	}{
		{"expired", 1, 2, &durableExecutionPinAdvancedError{}, true},
		{"bounded", 4, 4, &durableExecutionPinAdvancedError{}, false},
		{"identity-conflict", 1, 1, ErrDurableRequestConflict, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			execution := typedExecutionFixture(t)
			execution.Recipe.Contract.CommitFinalWaveCount, execution.Recipe.Contract.AbortFinalWaveCount = 8, 11
			commit, abort := []byte("terminal-commit"), []byte("terminal-abort")
			execution.Recipe.Contract.CommitTerminalStateDigest = replication.Digest(requestledger.NextStateDigest(execution.Recipe.Contract.CommitTransitionTag, commit))
			execution.Recipe.Contract.AbortTerminalStateDigest = replication.Digest(requestledger.NextStateDigest(execution.Recipe.Contract.AbortTransitionTag, abort))
			_, head, route := lifecycleRunnerFixture(t)
			execution, release := bindTypedExecutionPin(t, execution, route)
			head.NextStepOrdinal, head.Revision = 0, 1
			base := &distributedRunnerLedger{head: head}
			waves := &distributedRunnerWaves{ledger: base, fault: distributedtxn.ReplicatedBeginPrepareManifestCoordinator,
				admissionFailures: test.failures, admissionError: test.fault}
			authority := &refreshingRunnerAuthority{distributedRunnerAuthority: distributedRunnerAuthority{value: DurableRequestTerminalAuthority{CommitCursor: commit, AbortCursor: abort, Release: release}}}
			runner, err := newDurableRequestDistributedRunner(refreshingRunnerLedger{base}, distributedRunnerResolver{base: route}, waves, retainedEpochRunnerPayloads{}, &distributedRunnerTerminal{}, authority)
			if err != nil {
				t.Fatal(err)
			}
			pins := &refreshingRunnerPins{}
			runner.pins = pins
			_, err = runner.RunTyped(t.Context(), execution)
			want := test.fault
			if test.admitted {
				want = errLifecycleRunnerFault
			}
			if !errors.Is(err, want) || pins.calls != test.attempts || len(waves.admissionCommands) != test.attempts {
				t.Fatalf("calls=%d commands=%d err=%v", pins.calls, len(waves.admissionCommands), err)
			}
			for _, command := range waves.admissionCommands {
				if !bytes.Equal(command, waves.admissionCommands[0]) {
					t.Fatal("lease refresh rebuilt exact participant command")
				}
			}
		})
	}
}

type distributedRunnerTerminal struct {
	plan              DurableRequestTerminalPlan
	fault             bool
	admissionFailures int
	calls             int
}

func (terminal *distributedRunnerTerminal) Complete(_ context.Context, plan DurableRequestTerminalPlan) (DurableRequestTerminalResult, error) {
	terminal.plan = plan
	terminal.calls++
	if terminal.admissionFailures > 0 {
		terminal.admissionFailures--
		return DurableRequestTerminalResult{}, &durableExecutionPinAdvancedError{}
	}
	if terminal.fault {
		terminal.fault = false
		return DurableRequestTerminalResult{}, errLifecycleRunnerFault
	}
	return DurableRequestTerminalResult{Revision: 1, Applied: 1}, nil
}

type distributedRunnerAuthority struct {
	value DurableRequestTerminalAuthority
}

func (authority distributedRunnerAuthority) TerminalAuthority(context.Context, DurableRequestTypedExecutionContext) (DurableRequestTerminalAuthority, error) {
	return authority.value, nil
}

type distributedRunnerResolver struct{ base ReplicatedRoute }

func (resolver distributedRunnerResolver) ResolveDurableRequestTarget(_ context.Context, logical DurableRequestLogicalTarget) (ReplicatedRoute, error) {
	route := cloneDurableRequestRoute(resolver.base)
	route.Distribution, route.Shard, route.Group = logical.Distribution, logical.Shard, logical.Group
	route.RangeIdentity = logical.RangeIdentity
	route.LineageDigest = logical.LineageDigest
	route.ForwardingRuleDigest = logical.ForwardingRuleDigest
	route.AllocationGeneration = 1
	route.Command.SchemaGeneration = logical.SchemaGeneration
	route.Command.RelationManifestDigest = replication.Digest(logical.RelationManifestDigest)
	return route, nil
}

func TestDurableRequestDistributedRunnerResumesProtocolCuts(t *testing.T) {
	for _, stable := range []bool{false, true} {
		t.Run(fmt.Sprintf("membership_stable_%t", stable), func(t *testing.T) {
			testDurableRequestDistributedRunnerResumesProtocolCuts(t, stable)
		})
	}
}

func testDurableRequestDistributedRunnerResumesProtocolCuts(t *testing.T, stable bool) {
	for _, fault := range []distributedtxn.ReplicatedOperation{
		distributedtxn.ReplicatedBeginPrepareManifestCoordinator,
		distributedtxn.ReplicatedStagePrepareTarget,
		distributedtxn.ReplicatedCommitCoordinator,
		distributedtxn.ReplicatedApplyReleaseTarget,
		distributedtxn.ReplicatedRetireCoordinator,
		distributedtxn.ReplicatedAbortCoordinator,
		distributedtxn.ReplicatedAbortReleaseTarget,
	} {
		t.Run(fmt.Sprintf("operation_%d", fault), func(t *testing.T) {
			aborted := fault == distributedtxn.ReplicatedAbortCoordinator || fault == distributedtxn.ReplicatedAbortReleaseTarget
			execution := typedExecutionFixture(t)
			execution.Recipe.Contract.CommitFinalWaveCount = 8
			execution.Recipe.Contract.AbortFinalWaveCount = 11
			// Production terminal cursors share the decision-state encoding.
			commitCursor := appendDurableDistributedState(nil, durableDistributedState{branch: durableDistributedCommitted})
			abortCursor := appendDurableDistributedState(nil, durableDistributedState{branch: durableDistributedAborted})
			execution.Recipe.Contract.CommitTerminalStateDigest = replication.Digest(requestledger.NextStateDigest(execution.Recipe.Contract.CommitTransitionTag, commitCursor))
			execution.Recipe.Contract.AbortTerminalStateDigest = replication.Digest(requestledger.NextStateDigest(execution.Recipe.Contract.AbortTransitionTag, abortCursor))
			if stable {
				execution.Recipe.Contract.ProtocolProgramDigest = durableRequestMembershipStableProgramDigest(execution.Recipe.Contract)
			}
			wave, head, route := lifecycleRunnerFixture(t)
			execution, release := bindTypedExecutionPin(t, execution, route)
			head.NextStepOrdinal, head.Revision = 0, 1
			ledger := &distributedRunnerLedger{head: head}
			waves := &distributedRunnerWaves{ledger: ledger, fault: fault, prepareConflict: aborted, wantMembershipStable: stable, retireBeforeAdvance: fault == distributedtxn.ReplicatedRetireCoordinator}
			terminal := &distributedRunnerTerminal{}
			authority := DurableRequestTerminalAuthority{CommitCursor: commitCursor, AbortCursor: abortCursor, AckToken: requestledger.AckToken{1}, Release: release}
			runner, err := newDurableRequestDistributedRunner(ledger, distributedRunnerResolver{base: route}, waves, distributedRunnerPayloads{}, terminal, distributedRunnerAuthority{value: authority})
			if err != nil {
				t.Fatal(err)
			}
			if _, err = runner.RunTyped(context.Background(), execution); !errors.Is(err, errLifecycleRunnerFault) {
				t.Fatalf("first run err=%v", err)
			}
			if waves.retiredRecord != nil {
				original := *waves.retiredRecord
				for name, corrupt := range map[string]func(*replicatedstate.TransactionRecoveryRecord){
					"request": func(record *replicatedstate.TransactionRecoveryRecord) { record.ID[0]++ },
					"role": func(record *replicatedstate.TransactionRecoveryRecord) {
						record.Role = distributedtxn.ReplicatedRoleTarget
					},
					"revision": func(record *replicatedstate.TransactionRecoveryRecord) { record.Revision = 1 },
					"targets":  func(record *replicatedstate.TransactionRecoveryRecord) { record.PayloadCount++ },
					"rows":     func(record *replicatedstate.TransactionRecoveryRecord) { record.AffectedRows++ },
					"outcome": func(record *replicatedstate.TransactionRecoveryRecord) {
						record.AffectedRowsValid = !record.AffectedRowsValid
					},
				} {
					*waves.retiredRecord = original
					corrupt(waves.retiredRecord)
					if _, err := runner.RunTyped(context.Background(), execution); !errors.Is(err, ErrDurableRequestConflict) {
						t.Fatalf("retirement %s corruption accepted: %v", name, err)
					}
				}
				*waves.retiredRecord = original
			}
			if err = execution.Targets.Reset(); err != nil {
				t.Fatal(err)
			}
			if _, err = runner.RunTyped(context.Background(), execution); err != nil {
				t.Fatal(err)
			}
			wantOutcome, wantRows := requestledger.OutcomeCommitted, int64(3)
			if aborted {
				wantOutcome, wantRows = requestledger.OutcomeAborted, 0
			}
			if terminal.plan.AffectedRowsValid == aborted || terminal.plan.AffectedRows != wantRows || terminal.plan.Outcome != wantOutcome || wave.Identity.ID == ([16]byte{}) {
				t.Fatalf("terminal=%+v", terminal.plan)
			}
		})
	}
}

func TestDurableTerminalAdmissionRetryIsBounded(t *testing.T) {
	for _, failures := range []int{1, 4} {
		execution := typedExecutionFixture(t)
		_, _, route := lifecycleRunnerFixture(t)
		execution, _ = bindTypedExecutionPin(t, execution, route)
		terminal := &distributedRunnerTerminal{admissionFailures: failures}
		runner := &DurableRequestDistributedRunner{terminal: terminal}
		_, err := runner.completeTerminal(t.Context(), execution, DurableRequestTerminalAuthority{},
			durableDistributedState{branch: durableDistributedCommitted, commitTS: testTransactionTimestamp})
		if terminal.calls != min(failures+1, 4) || (err != nil) != (failures == 4) {
			t.Fatalf("failures=%d calls=%d err=%v", failures, terminal.calls, err)
		}
	}
}

func TestDurableDistributedStateCanonical(t *testing.T) {
	want := durableDistributedState{branch: durableDistributedCommitted, conflict: true, affected: 19}
	raw := appendDurableDistributedState(nil, want)
	got, err := openDurableDistributedState(raw)
	if err != nil || got != want {
		t.Fatalf("got=%+v err=%v", got, err)
	}
	raw[24] = 1
	if _, err = openDurableDistributedState(raw); err == nil {
		t.Fatal("noncanonical cursor accepted")
	}
}

func TestDurableRequestDistributedRunnerDurablyAbortsPrepareConflict(t *testing.T) {
	execution := typedExecutionFixture(t)
	execution.Recipe.Contract.CommitFinalWaveCount, execution.Recipe.Contract.AbortFinalWaveCount = 8, 11
	commitCursor, abortCursor := []byte("terminal-commit"), []byte("terminal-abort")
	execution.Recipe.Contract.CommitTerminalStateDigest = replication.Digest(requestledger.NextStateDigest(execution.Recipe.Contract.CommitTransitionTag, commitCursor))
	execution.Recipe.Contract.AbortTerminalStateDigest = replication.Digest(requestledger.NextStateDigest(execution.Recipe.Contract.AbortTransitionTag, abortCursor))
	_, head, route := lifecycleRunnerFixture(t)
	execution, release := bindTypedExecutionPin(t, execution, route)
	head.NextStepOrdinal, head.Revision = 0, 1
	ledger := &distributedRunnerLedger{head: head}
	waves := &distributedRunnerWaves{ledger: ledger, prepareConflict: true}
	terminal := &distributedRunnerTerminal{}
	authority := DurableRequestTerminalAuthority{CommitCursor: commitCursor, AbortCursor: abortCursor, AckToken: requestledger.AckToken{1}, Release: release}
	runner, err := newDurableRequestDistributedRunner(ledger, distributedRunnerResolver{base: route}, waves, distributedRunnerPayloads{}, terminal, distributedRunnerAuthority{value: authority})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = runner.RunTyped(context.Background(), execution); err != nil {
		t.Fatal(err)
	}
	if terminal.plan.Outcome != requestledger.OutcomeAborted || terminal.plan.AffectedRowsValid ||
		terminal.plan.AffectedRows != 0 || ledger.head.NextStepOrdinal != 11 {
		t.Fatalf("terminal=%+v waves=%d", terminal.plan, ledger.head.NextStepOrdinal)
	}
}

func TestDurableRequestDistributedRunnerResumesTerminalHandoff(t *testing.T) {
	execution := typedExecutionFixture(t)
	execution.Recipe.Contract.CommitFinalWaveCount, execution.Recipe.Contract.AbortFinalWaveCount = 8, 11
	commitCursor, abortCursor := []byte("terminal-commit"), []byte("terminal-abort")
	execution.Recipe.Contract.CommitTerminalStateDigest = replication.Digest(requestledger.NextStateDigest(execution.Recipe.Contract.CommitTransitionTag, commitCursor))
	execution.Recipe.Contract.AbortTerminalStateDigest = replication.Digest(requestledger.NextStateDigest(execution.Recipe.Contract.AbortTransitionTag, abortCursor))
	_, head, route := lifecycleRunnerFixture(t)
	execution, release := bindTypedExecutionPin(t, execution, route)
	head.NextStepOrdinal, head.Revision = 0, 1
	ledger := &distributedRunnerLedger{head: head}
	waves := &distributedRunnerWaves{ledger: ledger}
	terminal := &distributedRunnerTerminal{fault: true}
	authority := DurableRequestTerminalAuthority{CommitCursor: commitCursor, AbortCursor: abortCursor, AckToken: requestledger.AckToken{1}, Release: release}
	runner, err := newDurableRequestDistributedRunner(ledger, distributedRunnerResolver{base: route}, waves, distributedRunnerPayloads{}, terminal, distributedRunnerAuthority{value: authority})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = runner.RunTyped(context.Background(), execution); !errors.Is(err, errLifecycleRunnerFault) {
		t.Fatalf("first terminal err=%v", err)
	}
	if ledger.head.NextStepOrdinal != 8 {
		t.Fatalf("waves=%d", ledger.head.NextStepOrdinal)
	}
	if err = execution.Targets.Reset(); err != nil {
		t.Fatal(err)
	}
	if _, err = runner.RunTyped(context.Background(), execution); err != nil {
		t.Fatal(err)
	}
	if terminal.plan.Outcome != requestledger.OutcomeCommitted || terminal.plan.AffectedRows != 3 {
		t.Fatalf("terminal=%+v", terminal.plan)
	}
}

func BenchmarkDurableRequestDistributedRunnerBoundedStream(b *testing.B) {
	for _, count := range []int{3, 129, 1025} {
		b.Run(fmt.Sprintf("participants_%d", count), func(b *testing.B) {
			b.ReportAllocs()
			for range b.N {
				execution := typedExecutionFixtureCount(b, count)
				// These fixtures fit one manifest command. The schedule has no
				// participant cap and is derived from the sealed count.
				execution.Recipe.Contract.CommitFinalWaveCount = uint64(2*count + 2)
				execution.Recipe.Contract.AbortFinalWaveCount = uint64(3*count + 2)
				commitCursor, abortCursor := []byte("terminal-commit"), []byte("terminal-abort")
				execution.Recipe.Contract.CommitTerminalStateDigest = replication.Digest(requestledger.NextStateDigest(execution.Recipe.Contract.CommitTransitionTag, commitCursor))
				execution.Recipe.Contract.AbortTerminalStateDigest = replication.Digest(requestledger.NextStateDigest(execution.Recipe.Contract.AbortTransitionTag, abortCursor))
				_, head, route := lifecycleRunnerFixture(b)
				execution, release := bindTypedExecutionPin(b, execution, route)
				head.NextStepOrdinal, head.Revision = 0, 1
				ledger := &distributedRunnerLedger{head: head}
				waves := &distributedRunnerWaves{ledger: ledger}
				terminal := &distributedRunnerTerminal{}
				authority := DurableRequestTerminalAuthority{CommitCursor: commitCursor, AbortCursor: abortCursor, AckToken: requestledger.AckToken{1}, Release: release}
				runner, err := newDurableRequestDistributedRunner(ledger, distributedRunnerResolver{base: route}, waves, distributedRunnerPayloads{}, terminal, distributedRunnerAuthority{value: authority})
				if err != nil {
					b.Fatal(err)
				}
				if _, err = runner.RunTyped(context.Background(), execution); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestDurableRequestDistributedRunnerStreamsMoreThan64Targets(t *testing.T) {
	execution := typedExecutionFixtureCount(t, 129)
	// One manifest command + (P-1) prepare + decision + P finish + retire.
	execution.Recipe.Contract.CommitFinalWaveCount = 260
	execution.Recipe.Contract.AbortFinalWaveCount = 389
	commitCursor, abortCursor := []byte("terminal-commit"), []byte("terminal-abort")
	execution.Recipe.Contract.CommitTerminalStateDigest = replication.Digest(requestledger.NextStateDigest(execution.Recipe.Contract.CommitTransitionTag, commitCursor))
	execution.Recipe.Contract.AbortTerminalStateDigest = replication.Digest(requestledger.NextStateDigest(execution.Recipe.Contract.AbortTransitionTag, abortCursor))
	_, head, route := lifecycleRunnerFixture(t)
	execution, release := bindTypedExecutionPin(t, execution, route)
	head.NextStepOrdinal, head.Revision = 0, 1
	ledger := &distributedRunnerLedger{head: head}
	waves := &distributedRunnerWaves{ledger: ledger}
	terminal := &distributedRunnerTerminal{}
	authority := DurableRequestTerminalAuthority{CommitCursor: commitCursor, AbortCursor: abortCursor, AckToken: requestledger.AckToken{1}, Release: release}
	runner, err := newDurableRequestDistributedRunner(ledger, distributedRunnerResolver{base: route}, waves, distributedRunnerPayloads{}, terminal, distributedRunnerAuthority{value: authority})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = runner.RunTyped(context.Background(), execution); err != nil {
		t.Fatal(err)
	}
	if ledger.head.NextStepOrdinal != 260 || terminal.plan.AffectedRows != 129 ||
		execution.Targets.BufferedBytes() > durableRequestReaderMaxLiveBytes {
		t.Fatalf("waves=%d rows=%d buffered=%d", ledger.head.NextStepOrdinal, terminal.plan.AffectedRows, execution.Targets.BufferedBytes())
	}
}

type conflictWitnessRunnerWaves struct {
	*distributedRunnerWaves
	targetStates     map[string]distributedtxn.TargetState
	targetRevisions  map[string]uint64
	conflictOnCall   int
	prepareCalls     int
	faultAfterPrep   int
	unlockedShards   map[string]bool
	coordinatorShard string
}

func (w *conflictWitnessRunnerWaves) ReadTransactionRecovery(
	ctx context.Context,
	route ReplicatedRoute,
	read replicatedstate.TransactionRecoveryReadRequest,
) (ReplicatedTransactionRecoveryResult, error) {
	if read.Kind == replicatedstate.TransactionRecoveryLookupTarget {
		if w.decisionSettled {
			return ReplicatedTransactionRecoveryResult{}, errors.New("prepared state read after durable decision")
		}
		shard := string(route.Shard)
		state, ok := w.targetStates[shard]
		if !ok {
			return ReplicatedTransactionRecoveryResult{Complete: true}, nil
		}
		record := replicatedstate.TransactionRecoveryRecord{
			ID:       read.ID,
			Role:     distributedtxn.ReplicatedRoleTarget,
			State:    uint8(state),
			Revision: w.targetRevisions[shard],
		}
		if state == distributedtxn.TargetPrepared {
			record.PrepareTimestamp = testTransactionTimestamp
		}
		return ReplicatedTransactionRecoveryResult{
			Complete: true,
			Records:  []replicatedstate.TransactionRecoveryRecord{record},
		}, nil
	}
	return w.distributedRunnerWaves.ReadTransactionRecovery(ctx, route, read)
}

func (w *conflictWitnessRunnerWaves) RunStagedWave(
	ctx context.Context,
	wave DurableRequestWave,
) (DurableRequestWaveResult, error) {
	command, err := replication.OpenCommand(wave.Command)
	if err != nil {
		return DurableRequestWaveResult{}, err
	}
	controlView, err := distributedtxn.OpenReplicatedCommand(command.TransactionBytes())
	if err != nil {
		return DurableRequestWaveResult{}, err
	}
	control := controlView.Command()
	shard := strings.Clone(string(wave.LogicalTarget.Shard))
	switch control.Operation {
	case distributedtxn.ReplicatedBeginPrepareManifestCoordinator:
		w.coordinatorShard = shard
		w.targetStates[shard] = distributedtxn.TargetPrepared
		w.targetRevisions[shard] = 2
	case distributedtxn.ReplicatedStagePrepareTarget:
		w.prepareCalls++
		if w.prepareCalls == w.conflictOnCall {
			w.prepareConflict = true
			// Match replicatedstate/transaction_apply.go: ResultIndexConflict
			// persists a compact (TargetReleased, rev=3) conflict witness.
			w.targetStates[shard] = distributedtxn.TargetReleased
			w.targetRevisions[shard] = 3
		} else {
			w.targetStates[shard] = distributedtxn.TargetPrepared
			w.targetRevisions[shard] = 2
		}
		res, runErr := w.distributedRunnerWaves.RunStagedWave(ctx, wave)
		if runErr != nil {
			return res, runErr
		}
		if w.prepareCalls == w.faultAfterPrep {
			w.faultAfterPrep = 0
			return DurableRequestWaveResult{}, errLifecycleRunnerFault
		}
		return res, nil
	case distributedtxn.ReplicatedAbortReleaseTarget:
		if control.ExpectedRevision == 2 && w.targetStates[shard] == distributedtxn.TargetPrepared {
			w.targetStates[shard] = distributedtxn.TargetReleased
			w.targetRevisions[shard] = 3
			w.unlockedShards[shard] = true
		}
	}
	return w.distributedRunnerWaves.RunStagedWave(ctx, wave)
}

func TestDurableRequestDistributedRunnerRecoversPrepareConflictWitnessBeforeDecision(t *testing.T) {
	for _, tc := range []struct {
		name          string
		overrideState distributedtxn.TargetState
		overrideRev   uint64
		wantConflict  bool
	}{
		{name: "target_released_conflict_witness"},
		{name: "corrupt_target_aborted_rejected", overrideState: distributedtxn.TargetAborted, overrideRev: 3, wantConflict: true},
		{name: "corrupt_target_applied_rejected", overrideState: distributedtxn.TargetApplied, overrideRev: 3, wantConflict: true},
		{name: "corrupt_target_staged_rejected", overrideState: distributedtxn.TargetStaged, overrideRev: 1, wantConflict: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			execution := typedExecutionFixture(t) // 3 targets: coordinator=0, target1, target2
			execution.Recipe.Contract.CommitFinalWaveCount, execution.Recipe.Contract.AbortFinalWaveCount = 8, 11
			commitCursor := appendDurableDistributedState(nil, durableDistributedState{branch: durableDistributedCommitted})
			abortCursor := appendDurableDistributedState(nil, durableDistributedState{branch: durableDistributedAborted})
			execution.Recipe.Contract.CommitTerminalStateDigest = replication.Digest(requestledger.NextStateDigest(execution.Recipe.Contract.CommitTransitionTag, commitCursor))
			execution.Recipe.Contract.AbortTerminalStateDigest = replication.Digest(requestledger.NextStateDigest(execution.Recipe.Contract.AbortTransitionTag, abortCursor))
			_, head, route := lifecycleRunnerFixture(t)
			execution, release := bindTypedExecutionPin(t, execution, route)
			head.NextStepOrdinal, head.Revision = 0, 1
			ledger := &distributedRunnerLedger{head: head}
			waves := &conflictWitnessRunnerWaves{
				distributedRunnerWaves: &distributedRunnerWaves{ledger: ledger},
				targetStates:           make(map[string]distributedtxn.TargetState),
				targetRevisions:        make(map[string]uint64),
				unlockedShards:         make(map[string]bool),
				conflictOnCall:         2, // target 1 prepares, target 2 hits ResultIndexConflict
				faultAfterPrep:         2, // crash right after target 2 settles, BEFORE decide()
			}
			terminal := &distributedRunnerTerminal{}
			authority := DurableRequestTerminalAuthority{CommitCursor: commitCursor, AbortCursor: abortCursor, AckToken: requestledger.AckToken{1}, Release: release}
			runner, err := newDurableRequestDistributedRunner(ledger, distributedRunnerResolver{base: route}, waves, distributedRunnerPayloads{}, terminal, distributedRunnerAuthority{value: authority})
			if err != nil {
				t.Fatal(err)
			}

			// First run: coordinator + target 1 prepare, target 2 returns ResultIndexConflict
			// and persists (TargetReleased, rev=3), then gateway crashes before decide().
			if _, err = runner.RunTyped(context.Background(), execution); !errors.Is(err, errLifecycleRunnerFault) {
				t.Fatalf("first run err=%v, want errLifecycleRunnerFault", err)
			}
			if waves.decisionSettled {
				t.Fatal("coordinator decision should not be settled before crash")
			}
			// Verify earlier targets are still holding prepared intents before recovery.
			preparedBefore := 0
			var conflictShard string
			for shard, state := range waves.targetStates {
				switch state {
				case distributedtxn.TargetPrepared:
					preparedBefore++
				case distributedtxn.TargetReleased:
					conflictShard = shard
				}
			}
			if preparedBefore != 2 || conflictShard == "" {
				t.Fatalf("pre-crash targetStates=%+v, want 2 prepared and 1 released conflict witness", waves.targetStates)
			}
			if tc.overrideState != 0 {
				waves.targetStates[conflictShard] = tc.overrideState
				waves.targetRevisions[conflictShard] = tc.overrideRev
			}

			// Simulate fresh runner/process restart recovering from the undecided ledger cut.
			if err = execution.Targets.Reset(); err != nil {
				t.Fatal(err)
			}
			_, err = runner.RunTyped(context.Background(), execution)
			if tc.wantConflict {
				if !errors.Is(err, ErrDurableRequestConflict) {
					t.Fatalf("recovery err=%v, want ErrDurableRequestConflict", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("recovery failed: %v", err)
			}
			if terminal.plan.Outcome != requestledger.OutcomeAborted || terminal.plan.AffectedRowsValid ||
				terminal.plan.AffectedRows != 0 || ledger.head.NextStepOrdinal != 11 {
				t.Fatalf("terminal=%+v waves=%d", terminal.plan, ledger.head.NextStepOrdinal)
			}
			// Prove earlier prepared targets (coordinator + target 1) had their intents unlocked!
			if len(waves.unlockedShards) != 2 {
				t.Fatalf("unlockedShards=%+v, want both earlier prepared targets unlocked", waves.unlockedShards)
			}
			for shard, state := range waves.targetStates {
				if state == distributedtxn.TargetPrepared {
					t.Fatalf("shard %s remained locked in TargetPrepared after abort recovery", shard)
				}
			}
		})
	}
}

type parallelRecoveryReader struct {
	fn func(ctx context.Context, route ReplicatedRoute, read replicatedstate.TransactionRecoveryReadRequest) (ReplicatedTransactionRecoveryResult, error)
}

func (r parallelRecoveryReader) ReadTransactionRecovery(
	ctx context.Context,
	route ReplicatedRoute,
	read replicatedstate.TransactionRecoveryReadRequest,
) (ReplicatedTransactionRecoveryResult, error) {
	return r.fn(ctx, route, read)
}

func newParallelRecoveryProgress(
	tb testing.TB,
	targetCount int,
	reader durableDistributedRecoveryReader,
) (*durableDistributedProgress, []string) {
	tb.Helper()
	execution := typedExecutionFixtureCount(tb, targetCount)
	_, _, baseRoute := lifecycleRunnerFixture(tb)
	var shards []string
	if err := execution.Targets.Reset(); err != nil {
		tb.Fatal(err)
	}
	for execution.Targets.Next() {
		shards = append(shards, strings.Clone(string(execution.Targets.Current().Shard)))
	}
	return &durableDistributedProgress{
		runner: &DurableRequestDistributedRunner{
			resolver: distributedRunnerResolver{base: baseRoute},
			recovery: reader,
		},
		execution: execution,
		next:      uint64(targetCount), // manifestCommands=1, so completed = targetCount - 1
	}, shards
}

func TestDurableRequestRecoverPreparedPrefixParallelAndDeterministic(t *testing.T) {
	t.Run("parallel_concurrency_and_multi_window", func(t *testing.T) {
		const targetCount = 41 // 40 non-coordinator targets -> 2 windows (32 + 8)
		var inFlight, maxInFlight, calls atomic.Int32
		barrier := make(chan struct{})
		reader := parallelRecoveryReader{
			fn: func(_ context.Context, route ReplicatedRoute, read replicatedstate.TransactionRecoveryReadRequest) (ReplicatedTransactionRecoveryResult, error) {
				calls.Add(1)
				cur := inFlight.Add(1)
				for {
					prev := maxInFlight.Load()
					if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
						break
					}
				}
				if cur == recoverPreparedPrefixWindow {
					close(barrier)
				} else if cur < recoverPreparedPrefixWindow {
					select {
					case <-barrier:
					case <-time.After(100 * time.Millisecond):
					}
				}
				inFlight.Add(-1)
				return ReplicatedTransactionRecoveryResult{
					Complete: true,
					Records: []replicatedstate.TransactionRecoveryRecord{{
						ID:    read.ID,
						Role:  distributedtxn.ReplicatedRoleTarget,
						State: uint8(distributedtxn.TargetPrepared), PrepareTimestamp: testTransactionTimestamp,
					}},
				}, nil
			},
		}
		progress, _ := newParallelRecoveryProgress(t, targetCount, reader)
		if err := progress.recoverPreparedPrefix(t.Context(), 1); err != nil {
			t.Fatalf("recoverPreparedPrefix: %v", err)
		}
		if progress.state.conflict {
			t.Fatal("unexpected conflict on all-prepared prefix")
		}
		if got := calls.Load(); got != targetCount-1 {
			t.Fatalf("recovery probes = %d, want %d", got, targetCount-1)
		}
		if got := maxInFlight.Load(); got < 2 || got > recoverPreparedPrefixWindow {
			t.Fatalf("maxInFlight = %d, want in [2, %d]", got, recoverPreparedPrefixWindow)
		}
	})

	t.Run("deterministic_error_precedence_by_target_index", func(t *testing.T) {
		errLow := errors.New("target-02-failure")
		errHigh := errors.New("target-08-failure")
		highDone := make(chan struct{})
		var shardLow, shardHigh, shardMissing string
		reader := parallelRecoveryReader{
			fn: func(_ context.Context, route ReplicatedRoute, read replicatedstate.TransactionRecoveryReadRequest) (ReplicatedTransactionRecoveryResult, error) {
				switch string(route.Shard) {
				case shardHigh:
					close(highDone)
					return ReplicatedTransactionRecoveryResult{}, errHigh
				case shardLow:
					// Deliberately return AFTER shardHigh to prove index-order error precedence.
					<-highDone
					return ReplicatedTransactionRecoveryResult{}, errLow
				case shardMissing:
					return ReplicatedTransactionRecoveryResult{Complete: true}, nil // missing -> conflict
				default:
					return ReplicatedTransactionRecoveryResult{
						Complete: true,
						Records: []replicatedstate.TransactionRecoveryRecord{{
							ID:    read.ID,
							Role:  distributedtxn.ReplicatedRoleTarget,
							State: uint8(distributedtxn.TargetPrepared), PrepareTimestamp: testTransactionTimestamp,
						}},
					}, nil
				}
			},
		}
		progress, shards := newParallelRecoveryProgress(t, 12, reader)
		// Pick three non-coordinator shards in ascending ordinal order.
		var nonCoord []string
		for i, s := range shards {
			if uint32(i) == progress.execution.Recipe.Identity.CoordinatorOrdinal {
				continue
			}
			nonCoord = append(nonCoord, s)
		}
		shardMissing, shardLow, shardHigh = nonCoord[0], nonCoord[1], nonCoord[7]
		err := progress.recoverPreparedPrefix(t.Context(), 1)
		if !errors.Is(err, errLow) {
			t.Fatalf("recoverPreparedPrefix err = %v, want %v", err, errLow)
		}
	})

	t.Run("detects_conflict_witness_in_parallel", func(t *testing.T) {
		var conflictShard string
		reader := parallelRecoveryReader{
			fn: func(_ context.Context, route ReplicatedRoute, read replicatedstate.TransactionRecoveryReadRequest) (ReplicatedTransactionRecoveryResult, error) {
				record := replicatedstate.TransactionRecoveryRecord{
					ID: read.ID, Role: distributedtxn.ReplicatedRoleTarget,
					State: uint8(distributedtxn.TargetPrepared), PrepareTimestamp: testTransactionTimestamp,
				}
				if string(route.Shard) == conflictShard {
					record.State, record.PrepareTimestamp = uint8(distributedtxn.TargetReleased), hlc.Timestamp{}
				}
				return ReplicatedTransactionRecoveryResult{
					Complete: true,
					Records:  []replicatedstate.TransactionRecoveryRecord{record},
				}, nil
			},
		}
		progress, shards := newParallelRecoveryProgress(t, 12, reader)
		for i, s := range shards {
			if uint32(i) != progress.execution.Recipe.Identity.CoordinatorOrdinal {
				conflictShard = s
			}
		}
		if err := progress.recoverPreparedPrefix(t.Context(), 1); err != nil {
			t.Fatalf("recoverPreparedPrefix: %v", err)
		}
		if !progress.state.conflict {
			t.Fatal("expected conflict=true for TargetReleased witness")
		}
	})
}

func BenchmarkDurableRequestRecoverPreparedPrefixParallel(b *testing.B) {
	reader := parallelRecoveryReader{
		fn: func(_ context.Context, _ ReplicatedRoute, read replicatedstate.TransactionRecoveryReadRequest) (ReplicatedTransactionRecoveryResult, error) {
			return ReplicatedTransactionRecoveryResult{
				Complete: true,
				Records: []replicatedstate.TransactionRecoveryRecord{{
					ID:    read.ID,
					Role:  distributedtxn.ReplicatedRoleTarget,
					State: uint8(distributedtxn.TargetPrepared), PrepareTimestamp: testTransactionTimestamp,
				}},
			}, nil
		},
	}
	progress, _ := newParallelRecoveryProgress(b, 17, reader)
	ctx := b.Context()
	b.ResetTimer()
	for b.Loop() {
		progress.state.conflict = false
		if err := progress.recoverPreparedPrefix(ctx, 1); err != nil {
			b.Fatal(err)
		}
	}
}

// TestDurableRequestDistributedRunnerCommitsAtOneRecordedTimestamp runs a
// three-participant commit whose participants prepare at different
// timestamps. The decision carries the largest prepare timestamp outside the
// coordinator group, the coordinator group raises it to its own, every
// apply-release carries exactly the recorded decision and never an empty
// timestamp, and the terminal result reports it. The client is acknowledged
// only after the last apply-release: with one participant's apply-release
// held back, the terminal is never reached, and a retry completes with the
// same timestamp.
func TestDurableRequestDistributedRunnerCommitsAtOneRecordedTimestamp(t *testing.T) {
	execution := typedExecutionFixture(t)
	execution.Recipe.Contract.CommitFinalWaveCount = 8
	execution.Recipe.Contract.AbortFinalWaveCount = 11
	commitCursor := appendDurableDistributedState(nil, durableDistributedState{branch: durableDistributedCommitted})
	abortCursor := appendDurableDistributedState(nil, durableDistributedState{branch: durableDistributedAborted})
	execution.Recipe.Contract.CommitTerminalStateDigest = replication.Digest(requestledger.NextStateDigest(execution.Recipe.Contract.CommitTransitionTag, commitCursor))
	execution.Recipe.Contract.AbortTerminalStateDigest = replication.Digest(requestledger.NextStateDigest(execution.Recipe.Contract.AbortTransitionTag, abortCursor))
	_, head, route := lifecycleRunnerFixture(t)
	execution, release := bindTypedExecutionPin(t, execution, route)
	head.NextStepOrdinal, head.Revision = 0, 1
	ledger := &distributedRunnerLedger{head: head}
	// Ordinal 0 begins and prepares the coordinator group; 1 and 2 prepare
	// the other two participants, the later one an hour ahead.
	early := hlc.Timestamp{WallTime: 5_000_000_000, Logical: 1}
	late := hlc.Timestamp{WallTime: 5_000_000_000 + 3_600_000_000_000, Logical: 7}
	coordinatorPrepare := hlc.Timestamp{WallTime: 5_000_000_000 + 7_200_000_000_000}
	waves := &distributedRunnerWaves{
		ledger: ledger, holdRelease: 2,
		prepareStamps:      map[uint64]hlc.Timestamp{1: early, 2: late},
		coordinatorPrepare: coordinatorPrepare,
	}
	terminal := &distributedRunnerTerminal{}
	authority := DurableRequestTerminalAuthority{CommitCursor: commitCursor, AbortCursor: abortCursor, AckToken: requestledger.AckToken{1}, Release: release}
	runner, err := newDurableRequestDistributedRunner(ledger, distributedRunnerResolver{base: route}, waves, distributedRunnerPayloads{}, terminal, distributedRunnerAuthority{value: authority})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = runner.RunTyped(context.Background(), execution); !errors.Is(err, errLifecycleRunnerFault) {
		t.Fatalf("held apply-release run err=%v", err)
	}
	if terminal.calls != 0 {
		t.Fatalf("terminal reached with an apply-release outstanding: %+v", terminal.plan)
	}
	if err = execution.Targets.Reset(); err != nil {
		t.Fatal(err)
	}
	if _, err = runner.RunTyped(context.Background(), execution); err != nil {
		t.Fatal(err)
	}
	if terminal.calls != 1 {
		t.Fatalf("terminal calls=%d, want 1", terminal.calls)
	}
	var decisions, releases int
	for _, control := range waves.controls {
		switch control.Operation {
		case distributedtxn.ReplicatedCommitCoordinator:
			decisions++
			if control.CommitTimestamp != late {
				t.Fatalf("decision carried %s, want the largest outside prepare %s", control.CommitTimestamp, late)
			}
		case distributedtxn.ReplicatedApplyReleaseTarget:
			releases++
			if control.CommitTimestamp.IsEmpty() || control.CommitTimestamp != coordinatorPrepare {
				t.Fatalf("apply-release carried %s, want the recorded decision %s", control.CommitTimestamp, coordinatorPrepare)
			}
		}
	}
	if decisions != 1 || releases != 4 {
		t.Fatalf("decisions=%d releases=%d, want 1 and 3 plus the held retry", decisions, releases)
	}
	result, err := OpenDurableRequestResult(terminal.plan.Result)
	if err != nil || !result.Committed || result.CommitTimestamp != coordinatorPrepare {
		t.Fatalf("terminal result %+v err=%v, want commit timestamp %s", result, err, coordinatorPrepare)
	}
}
