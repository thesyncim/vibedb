package gateway

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
)

type abortableRecoveryRequests struct {
	staticRecoveryRequests
	abortMu    sync.Mutex
	abortCalls int
	abortFn    func(context.Context, DurableRequestLedgerKey, DurableRequestStallReason) (DurableRequestOutcome, bool, error)
}

func (requests *abortableRecoveryRequests) AbortStuckRequest(
	ctx context.Context,
	key DurableRequestLedgerKey,
	reason DurableRequestStallReason,
) (DurableRequestOutcome, bool, error) {
	requests.abortMu.Lock()
	requests.abortCalls++
	fn := requests.abortFn
	requests.abortMu.Unlock()
	if fn != nil {
		return fn(ctx, key, reason)
	}
	return DurableRequestOutcome{Committed: false}, true, nil
}

func TestDurableRequestRecoveryAutoAbortsDeterministicStuckStalls(t *testing.T) {
	deterministicReasons := []DurableRequestStallReason{
		DurableRequestStallRouteMismatch,
		DurableRequestStallDescriptorMismatch,
		DurableRequestStallPayloadMismatch,
		DurableRequestStallParticipantRefused,
	}
	for _, reason := range deterministicReasons {
		t.Run(reason.String(), func(t *testing.T) {
			if !reason.DeterministicPreCommit() {
				t.Fatalf("expected %s to be deterministic pre-commit", reason)
			}
			targets := durableFaultTargets(t)
			topology := durableFaultTopology(t, targets)
			entries := recoveryTestEntries(t, targets, 1, requestledger.PhaseSealed)
			var mu sync.Mutex
			attempt := 0
			requests := &abortableRecoveryRequests{
				staticRecoveryRequests: staticRecoveryRequests{
					replay: func(DurableRequestLedgerKey) (DurableRequestOutcome, bool, error) {
						return DurableRequestOutcome{}, true, fmt.Errorf("replay: %w", reason.Sentinel())
					},
					head: func(DurableRequestLedgerKey) DurableRequestRecoveryHead {
						return DurableRequestRecoveryHead{Found: true, Phase: requestledger.PhaseSealed, Revision: 5}
					},
				},
				abortFn: func(_ context.Context, _ DurableRequestLedgerKey, gotReason DurableRequestStallReason) (DurableRequestOutcome, bool, error) {
					attempt++
					switch attempt {
					case 1:
						return DurableRequestOutcome{}, true, errors.Join(ErrDurableRequestRouteMismatch, ErrDurableRequestUnavailable)
					case 2:
						return DurableRequestOutcome{}, false, nil
					}
					if gotReason != reason {
						t.Errorf("abort reason = %s, want %s", gotReason, reason)
					}
					mu.Lock()
					entries = nil // reclaimed from open-request index
					mu.Unlock()
					return DurableRequestOutcome{Committed: false}, true, nil
				},
			}
			scanner := &recoveryListScanner{list: func(identity requestledger.Digest) []requestledger.OpenRequest {
				mu.Lock()
				defer mu.Unlock()
				return recoveryEntriesIn(topology, identity, entries)
			}}
			recovery, err := NewDurableRequestRecovery(DurableRequestRecoveryOptions{
				Topology: topology, Requests: requests, Scanner: scanner, PageSize: 8,
				AttemptTimeout: 5 * time.Second,
			})
			if err != nil {
				t.Fatal(err)
			}
			for pass := 0; pass < 8; pass++ {
				if err := recovery.Pass(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			snap := recovery.Snapshot()
			if requests.abortCalls != 3 {
				t.Fatalf("abortCalls = %d, want 3 after partition and missing head", requests.abortCalls)
			}
			if snap.Resolved[DurableRequestRecoveryAborted] != 1 {
				t.Fatalf("Resolved[Aborted] = %d, want 1", snap.Resolved[DurableRequestRecoveryAborted])
			}
			if snap.StuckAborted[reason] != 1 {
				t.Fatalf("StuckAborted[%s] = %d, want 1", reason, snap.StuckAborted[reason])
			}
			if snap.Stuck[reason] != 0 {
				t.Fatalf("Stuck[%s] = %d, want 0 (must be cleared)", reason, snap.Stuck[reason])
			}
		})
	}
}

func TestDurableRequestRecoveryExplicitAbortClearsStuckState(t *testing.T) {
	targets := durableFaultTargets(t)
	topology := durableFaultTopology(t, targets)
	entries := recoveryTestEntries(t, targets, 1, requestledger.PhaseSealed)
	var mu sync.Mutex
	requests := &abortableRecoveryRequests{
		staticRecoveryRequests: staticRecoveryRequests{
			replay: func(DurableRequestLedgerKey) (DurableRequestOutcome, bool, error) {
				return DurableRequestOutcome{}, true, fmt.Errorf("replay: %w", ErrDurableRequestRouteMismatch)
			},
			head: func(DurableRequestLedgerKey) DurableRequestRecoveryHead {
				return DurableRequestRecoveryHead{Found: true, Phase: requestledger.PhaseSealed, Revision: 5}
			},
		},
		abortFn: func(_ context.Context, _ DurableRequestLedgerKey, _ DurableRequestStallReason) (DurableRequestOutcome, bool, error) {
			mu.Lock()
			entries = nil
			mu.Unlock()
			return DurableRequestOutcome{Committed: false}, true, nil
		},
	}
	scanner := &recoveryListScanner{list: func(identity requestledger.Digest) []requestledger.OpenRequest {
		mu.Lock()
		defer mu.Unlock()
		return recoveryEntriesIn(topology, identity, entries)
	}}
	// Disable auto-abort first so it parks in state.stuck.
	recovery, err := NewDurableRequestRecovery(DurableRequestRecoveryOptions{
		Topology: topology, Requests: requests, Scanner: scanner, PageSize: 8,
		DisableAutoAbortStuck: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	for pass := 0; pass < 3; pass++ {
		if err := recovery.Pass(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	snap := recovery.Snapshot()
	if snap.Stuck[DurableRequestStallRouteMismatch] != 1 || requests.abortCalls != 0 {
		t.Fatalf("expected stuck=1 abortCalls=0, got stuck=%d abortCalls=%d", snap.Stuck[DurableRequestStallRouteMismatch], requests.abortCalls)
	}

	// Non-deterministic reason must be rejected.
	key, err := DurableRequestLedgerKeyFromOpenRequest(recoveryTestEntries(t, targets, 1, requestledger.PhaseSealed)[0])
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := recovery.AbortStuckRequest(t.Context(), key, DurableRequestStallIdentityConflict); !errors.Is(err, ErrDurableRequest) {
		t.Fatalf("non-deterministic stall should fail with ErrDurableRequest, got %v", err)
	}

	// Explicit abort clears state.stuck and resolves as aborted.
	outcome, found, err := recovery.AbortStuckRequest(t.Context(), key, DurableRequestStallRouteMismatch)
	if err != nil || !found || outcome.Committed {
		t.Fatalf("AbortStuckRequest = (%+v, %v, %v)", outcome, found, err)
	}
	snap = recovery.Snapshot()
	if snap.Stuck[DurableRequestStallRouteMismatch] != 0 {
		t.Fatalf("Stuck[RouteMismatch] = %d after explicit abort, want 0", snap.Stuck[DurableRequestStallRouteMismatch])
	}
	if snap.StuckAborted[DurableRequestStallRouteMismatch] != 1 || snap.Resolved[DurableRequestRecoveryAborted] != 1 {
		t.Fatalf("unexpected snapshot after explicit abort: %+v", snap)
	}
}

func TestDurableRequestRecoveryAbortStuckPreservesCommittedCoordinator(t *testing.T) {
	targets := durableFaultTargets(t)
	topology := durableFaultTopology(t, targets)
	entries := recoveryTestEntries(t, targets, 1, requestledger.PhaseSealed)
	requests := &abortableRecoveryRequests{
		staticRecoveryRequests: staticRecoveryRequests{
			replay: func(DurableRequestLedgerKey) (DurableRequestOutcome, bool, error) {
				return DurableRequestOutcome{}, true, fmt.Errorf("replay: %w", ErrDurableRequestParticipantRefused)
			},
			head: func(DurableRequestLedgerKey) DurableRequestRecoveryHead {
				return DurableRequestRecoveryHead{Found: true, Phase: requestledger.PhaseSealed, Revision: 5}
			},
		},
		abortFn: func(_ context.Context, _ DurableRequestLedgerKey, _ DurableRequestStallReason) (DurableRequestOutcome, bool, error) {
			// Simulate coordinator already committed -> refuse abort!
			return DurableRequestOutcome{}, true, ErrDurableRequestConflict
		},
	}
	scanner := &recoveryListScanner{list: func(identity requestledger.Digest) []requestledger.OpenRequest {
		return recoveryEntriesIn(topology, identity, entries)
	}}
	recovery, err := NewDurableRequestRecovery(DurableRequestRecoveryOptions{
		Topology: topology, Requests: requests, Scanner: scanner, PageSize: 8,
	})
	if err != nil {
		t.Fatal(err)
	}
	for pass := 0; pass < 4; pass++ {
		if err := recovery.Pass(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	snap := recovery.Snapshot()
	if snap.Resolved[DurableRequestRecoveryAborted] != 0 || snap.StuckAborted[DurableRequestStallParticipantRefused] != 0 {
		t.Fatalf("must not record abort when coordinator committed: %+v", snap)
	}
	if snap.Stuck[DurableRequestStallParticipantRefused] != 1 {
		t.Fatalf("expected request to remain in stuck when abort refused: %+v", snap)
	}
}

type fakeStuckAbortRecoveryReader struct {
	state distributedtxn.CoordinatorState
}

func (reader fakeStuckAbortRecoveryReader) ReadTransactionRecovery(
	_ context.Context,
	_ ReplicatedRoute,
	req replicatedstate.TransactionRecoveryReadRequest,
) (ReplicatedTransactionRecoveryResult, error) {
	return ReplicatedTransactionRecoveryResult{
		Applied: 1, Complete: true,
		Records: []replicatedstate.TransactionRecoveryRecord{
			{
				ID:          req.ID,
				Role:        distributedtxn.ReplicatedRoleCoordinator,
				State:       uint8(reader.state),
				Revision:    2,
				PayloadKind: distributedtxn.ReplicatedPayloadManifestCoordinator,
			},
		},
	}, nil
}

type fakeStuckAbortProposer struct {
	conflict bool
	fail     distributedtxn.ReplicatedOperation
	mu       sync.Mutex
	aborted  atomic.Int64
}

func (proposer *fakeStuckAbortProposer) Propose(_ context.Context, _ ReplicatedRoute, cmd []byte) (ReplicatedResult, error) {
	proposer.mu.Lock()
	defer proposer.mu.Unlock()
	if outer, err := replication.OpenCommand(cmd); err == nil && outer.Kind() == replication.CommandTransaction {
		if ctrl, ctrlErr := distributedtxn.OpenReplicatedCommand(outer.TransactionBytes()); ctrlErr == nil {
			if ctrl.Operation == proposer.fail {
				return ReplicatedResult{}, ErrDurableRequestUnavailable
			}
			if ctrl.Operation == distributedtxn.ReplicatedAbortReleaseTarget || ctrl.Operation == distributedtxn.ReplicatedAbortCoordinator {
				proposer.aborted.Add(1)
			}
			value := transactionOrchestratorResult(ctrl.Role, ctrl.Operation, ctrl.ExpectedRevision+1, -1)
			code := uint32(replicatedstate.ResultApplied)
			if proposer.conflict && ctrl.Operation == distributedtxn.ReplicatedAbortReleaseTarget {
				code = replicatedstate.ResultTransactionConflict
			}
			return ReplicatedResult{Completion: appendTransactionOrchestratorCompletion(outer, code, value[:], 11)}, nil
		}
	}
	return ReplicatedResult{}, nil
}

type fakeStuckAbortPins struct {
	route   ReplicatedRoute
	acquire executionpin.AcquireCertificate
	lease   executionpin.LeaseCertificate
	retired atomic.Int64
}

func (pins *fakeStuckAbortPins) AcquireOrRecover(context.Context, DurableRequestTypedExecutionContext) (ReplicatedRoute, executionpin.AcquireCertificate, executionpin.LeaseCertificate, error) {
	return pins.route, pins.acquire, pins.lease, nil
}

func (pins *fakeStuckAbortPins) RetireTerminal(context.Context, DurableRequestTypedExecutionContext) error {
	pins.retired.Add(1)
	return nil
}

type abortTestLedger struct {
	mu           sync.Mutex
	head         requestledger.HeadRecord
	pending      requestledger.PendingWaveRecord
	continuation requestledger.ContinuationRecord
	applied      uint64
}

func (l *abortTestLedger) ReadRow(_ context.Context, _ DurableRequestLedgerHome, read DurableRequestLifecycleRead) (DurableRequestLifecycleRow, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	applied := max(uint64(1), l.applied)
	switch read.Kind {
	case replicatedstate.RequestLedgerReadHead:
		return DurableRequestLifecycleRow{Applied: applied, Found: l.head.Revision != 0, Kind: read.Kind, Head: l.head}, nil
	case replicatedstate.RequestLedgerReadPending:
		return DurableRequestLifecycleRow{Applied: applied, Found: l.pending.Revision != 0, Kind: read.Kind, Pending: l.pending}, nil
	case replicatedstate.RequestLedgerReadContinuation:
		return DurableRequestLifecycleRow{Applied: applied, Found: l.continuation.Revision != 0, Kind: read.Kind, Continuation: l.continuation}, nil
	default:
		return DurableRequestLifecycleRow{}, ErrDurableRequest
	}
}

func (l *abortTestLedger) ApplyCAS(_ context.Context, _ DurableRequestLedgerHome, _ requestledger.RequestKey, cas DurableRequestLifecycleCAS) (DurableRequestLifecycleCASResult, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.head.Revision != cas.ExpectedRevision {
		return DurableRequestLifecycleCASResult{
			Ledger:  replicatedstate.RequestLedgerCompletionResult{ResultCode: replicatedstate.ResultRequestLedgerConflict, Phase: l.head.Phase, Revision: l.head.Revision},
			Applied: l.applied,
		}, nil
	}
	l.applied++
	switch cas.Operation {
	case requestledger.OperationPutPending:
		next, err := requestledger.InstallPendingWave(l.head, cas.Pending, requestledger.PayloadBuildRecord{})
		if err != nil {
			return DurableRequestLifecycleCASResult{}, err
		}
		l.head = next
		l.pending = cas.Pending
	case requestledger.OperationAdvance:
		next, err := requestledger.AdvancePending(l.head, l.pending, cas.Continuation)
		if err != nil {
			return DurableRequestLifecycleCASResult{}, err
		}
		l.head = next
		l.pending = requestledger.PendingWaveRecord{}
		l.continuation = cas.Continuation
	default:
		return DurableRequestLifecycleCASResult{}, ErrDurableRequest
	}
	return DurableRequestLifecycleCASResult{
		Ledger:  replicatedstate.RequestLedgerCompletionResult{ResultCode: replicatedstate.ResultApplied, Phase: l.head.Phase, Revision: l.head.Revision},
		Applied: l.applied,
	}, nil
}

type fakeStuckAbortTerminal struct {
	calls int
	plan  DurableRequestTerminalPlan
}

func (terminal *fakeStuckAbortTerminal) Complete(_ context.Context, plan DurableRequestTerminalPlan) (DurableRequestTerminalResult, error) {
	terminal.plan = plan
	terminal.calls++
	rec := requestledger.TerminalRecord{
		Revision:               1,
		Outcome:                plan.Outcome,
		AffectedRows:           plan.AffectedRows,
		AffectedRowsValid:      plan.AffectedRowsValid,
		Result:                 append([]byte(nil), plan.Result...),
		ResultDigest:           requestledger.ResultDigest(plan.Result),
		CatalogGeneration:      plan.Execution.Recipe.CatalogGeneration,
		TerminalContractDigest: requestledger.Digest(plan.Execution.Recipe.Contract.TerminalContractDigest),
		AckToken:               plan.AckToken,
	}
	return DurableRequestTerminalResult{
		Revision: 1,
		Applied:  1,
		Terminal: rec,
	}, nil
}

type partitionedAbortResolver struct {
	distributedRunnerResolver
	calls int
}

func (r *partitionedAbortResolver) ResolveDurableRequestTarget(ctx context.Context, logical DurableRequestLogicalTarget) (ReplicatedRoute, error) {
	r.calls++
	// First read resolves the coordinator. Interrupt the first participant
	// independently of the coordinator's ordinal during the release pass.
	if r.calls == 2 {
		return ReplicatedRoute{}, ErrDurableRequestUnavailable
	}
	return r.distributedRunnerResolver.ResolveDurableRequestTarget(ctx, logical)
}

func TestDurableRequestServiceAbortStuckEndToEnd(t *testing.T) {
	key, program := durableLogicalStreamFixture(t, 2, 1)
	program.Contract.CommitFinalWaveCount = 5
	program.Contract.AbortFinalWaveCount = 7
	commitCursor, abortCursor := []byte("terminal-commit"), []byte("terminal-abort")
	program.Contract.CommitTerminalStateDigest = replication.Digest(
		requestledger.NextStateDigest(program.Contract.CommitTransitionTag, commitCursor),
	)
	program.Contract.AbortTerminalStateDigest = replication.Digest(
		requestledger.NextStateDigest(program.Contract.AbortTransitionTag, abortCursor),
	)
	homePoint, err := requestledger.Home(key.RequestKey)
	if err != nil {
		t.Fatal(err)
	}
	_, _, route := lifecycleRunnerFixture(t)
	home := DurableRequestLedgerHome{
		Identity: replication.Digest{1},
		Point:    homePoint,
		route:    route,
	}
	// Pre-compute the exact PinDigest for this (home, key, catalog) before sealing the plan bytes.
	program.Contract.ProtocolProgramDigest = durableRequestProtocolProgramDigest(program.Contract)
	probeExec := DurableRequestTypedExecutionContext{
		Home: home,
		Key:  key,
		Recipe: DurableRequestRecipe{
			CatalogGeneration: program.Identity.CatalogGeneration,
			Identity:          program.Identity,
			Contract:          program.Contract,
			Tenant:            program.Tenant,
			KeyDigest:         program.KeyDigest,
			RequestID:         program.RequestID,
			RequestDigest:     program.RequestDigest,
			TargetCount:       program.Contract.TargetCount,
		},
	}
	pinBinding, err := BuildDurableRequestExecutionPinBinding(probeExec)
	if err != nil {
		t.Fatal(err)
	}
	pinBindingDigest, err := executionpin.BindingDigest(pinBinding)
	if err != nil {
		t.Fatal(err)
	}
	program.Contract.PinDigest = replication.Digest(pinBindingDigest)
	program.Contract.ProtocolProgramDigest = replication.Digest{}
	program.Contract.TerminalContractDigest = replication.Digest{}
	program, err = SealDurableRequestLogicalProgram(program)
	if err != nil {
		t.Fatal(err)
	}
	measurement, _ := durableLogicalStreamBuild(t, key, program)
	if len(measurement.Inline) == 0 {
		t.Fatal("expected inline plan in end-to-end abort test")
	}
	reader, err := openDurableRequestRecipeStream(key, measurement.descriptor(), nil)
	if err != nil {
		t.Fatal(err)
	}
	execution, err := NewDurableRequestTypedExecutionContext(home, key, DurableRequestRecipe{
		CatalogGeneration: reader.CatalogGeneration,
		Identity:          reader.Identity,
		Contract:          reader.Contract,
		Tenant:            append([]byte(nil), reader.Tenant...),
		KeyDigest:         reader.KeyDigest,
		RequestID:         reader.RequestID,
		RequestDigest:     reader.RequestDigest,
		TargetCount:       reader.TargetCount,
		TargetStream:      reader,
	})
	if err != nil {
		t.Fatal(err)
	}
	execution, release := bindTypedExecutionPin(t, execution, route)
	contract := requestledger.ExecutionContract{
		CatalogGeneration:            reader.CatalogGeneration,
		PinID:                        program.Contract.PinID,
		PinDigest:                    requestledger.Digest(program.Contract.PinDigest),
		RouteSchemaCertificateDigest: requestledger.Digest(program.Contract.RouteSchemaCertificateDigest),
		MaxPendingWaveBytes:          program.Contract.MaxPendingWaveBytes,
		MaxContinuationBytes:         program.Contract.MaxContinuationBytes,
		MaxTerminalBytes:             program.Contract.MaxTerminalBytes,
		MaxActivePayloadBytes:        program.Contract.MaxActivePayloadBytes,
		MaxActivePayloadChunks:       program.Contract.MaxActivePayloadChunks,
		PlanBuildID:                  requestledger.Digest(measurement.Root),
		PlanBuildGeneration:          1,
		PlanningLeaseSpan:            program.Contract.PlanningLeaseSpan,
		PlanningLeaseGeneration:      1,
		TerminalTransitionTag:        program.Contract.CommitTransitionTag,
		FinalWaveCount:               program.Contract.CommitFinalWaveCount,
		TerminalStateDigest:          requestledger.Digest(program.Contract.CommitTerminalStateDigest),
		TerminalSummaryDigest:        requestledger.Digest(program.Contract.RetirementWitnessDigest),
		AbortTerminalTransitionTag:   program.Contract.AbortTransitionTag,
		AbortFinalWaveCount:          program.Contract.AbortFinalWaveCount,
		AbortTerminalStateDigest:     requestledger.Digest(program.Contract.AbortTerminalStateDigest),
	}
	head, err := requestledger.NewHeadWithExecutionContract(
		key.RequestKey,
		requestledger.Digest(key.Digest),
		requestledger.Digest(program.Contract.TerminalContractDigest),
		contract,
		measurement.Inline,
	)
	if err != nil {
		t.Fatal(err)
	}
	head, err = requestledger.MaterializeCreate(head, 1)
	if err != nil {
		t.Fatal(err)
	}
	ledger := &abortTestLedger{head: head, applied: 1}
	authority := DurableRequestTerminalAuthority{
		CommitCursor: commitCursor,
		AbortCursor:  abortCursor,
		AckToken:     requestledger.AckToken{1},
		Release:      release,
	}

	proposer := &fakeStuckAbortProposer{}
	waves := &DurableRequestLifecycleRunner{
		ledger:   ledger,
		resolver: distributedRunnerResolver{base: route},
		proposer: proposer,
	}
	terminal := &fakeStuckAbortTerminal{}
	runner, err := newDurableRequestDistributedRunner(
		ledger,
		distributedRunnerResolver{base: route},
		waves,
		distributedRunnerPayloads{},
		terminal,
		distributedRunnerAuthority{value: authority},
	)
	if err != nil {
		t.Fatal(err)
	}

	// Build a service whose topology resolves home.
	topologyHolder, err := NewDurableRequestLedgerTopologyHolder(DurableRequestLedgerTopology{
		Generation: 1,
		Ranges: []DurableRequestLedgerRange{
			{
				Identity: home.Identity,
				Route:    route,
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	pins := &fakeStuckAbortPins{
		route:   route,
		acquire: execution.ExecutionPinAcquire,
		lease:   execution.ExecutionPinLease,
	}
	service := &DurableRequestService{
		topology: topologyHolder,
		ledger:   ledger,
		runner:   runner,
		pins:     pins,
	}

	// 1. If coordinator already committed, AbortStuckRequest MUST refuse with ErrDurableRequestConflict!
	runner.recovery = fakeStuckAbortRecoveryReader{state: distributedtxn.CoordinatorCommitted}
	if _, _, err := service.AbortStuckRequest(t.Context(), execution.Key, DurableRequestStallRouteMismatch); !errors.Is(err, ErrDurableRequestConflict) {
		t.Fatalf("AbortStuckRequest on committed coordinator = %v, want ErrDurableRequestConflict", err)
	}
	if terminal.calls != 0 || proposer.aborted.Load() != 0 {
		t.Fatalf("committed coordinator must not be aborted: terminal=%d proposer=%d", terminal.calls, proposer.aborted.Load())
	}

	runner.recovery = nil
	if _, _, err := service.AbortStuckRequest(t.Context(), execution.Key, DurableRequestStallRouteMismatch); !errors.Is(err, ErrDurableRequestUnavailable) {
		t.Fatalf("missing reader: %v", err)
	}
	runner.recovery = fakeStuckAbortRecoveryReader{state: distributedtxn.CoordinatorStaging}
	for _, op := range []distributedtxn.ReplicatedOperation{distributedtxn.ReplicatedAbortCoordinator, distributedtxn.ReplicatedAbortReleaseTarget, distributedtxn.ReplicatedRetireCoordinator} {
		proposer.fail = op
		if _, _, err := service.AbortStuckRequest(t.Context(), execution.Key, DurableRequestStallRouteMismatch); !errors.Is(err, ErrDurableRequestUnavailable) || terminal.calls != 0 || pins.retired.Load() != 0 || ledger.head.NextStepOrdinal != 0 {
			t.Fatalf("lost response for %v: %v", op, err)
		}
	}
	proposer.fail = 0
	runner.recovery = fakeStuckAbortRecoveryReader{state: distributedtxn.CoordinatorAborted}
	proposer.conflict = true
	if _, _, err := service.AbortStuckRequest(t.Context(), execution.Key, DurableRequestStallRouteMismatch); err == nil ||
		terminal.calls != 0 || pins.retired.Load() != 0 || ledger.head.NextStepOrdinal != 0 {
		t.Fatalf("conflicting fences and releases without target evidence must block retirement: %v", err)
	}
	proposer.conflict = false
	runner.resolver = &partitionedAbortResolver{distributedRunnerResolver: distributedRunnerResolver{base: route}}
	before := proposer.aborted.Load()
	if _, _, err := service.AbortStuckRequest(t.Context(), execution.Key, DurableRequestStallRouteMismatch); !errors.Is(err, ErrDurableRequestUnavailable) || !errors.Is(err, ErrDurableRequestRouteMismatch) ||
		proposer.aborted.Load() != before+1 || terminal.calls != 0 || pins.retired.Load() != 0 || ledger.head.NextStepOrdinal != 0 {
		t.Fatalf("unresolved target must hold retirement but allow healthy target release: err=%v releases=%d", err, proposer.aborted.Load()-before)
	}
	runner.resolver = distributedRunnerResolver{base: route}
	// 2. When coordinator is pre-commit (Staging), AbortStuckRequest drives abort-release and settles OutcomeAborted!
	runner.recovery = fakeStuckAbortRecoveryReader{state: distributedtxn.CoordinatorStaging}
	outcome, found, err := service.AbortStuckRequest(t.Context(), execution.Key, DurableRequestStallRouteMismatch)
	if err != nil || !found || outcome.Committed {
		t.Fatalf("AbortStuckRequest pre-commit = (%+v, %v, %v)", outcome, found, err)
	}
	if proposer.aborted.Load() == 0 {
		t.Fatal("expected AbortStuckRequest to propose coordinator abort and target abort-release commands")
	}
	if terminal.calls != 1 || terminal.plan.Outcome != requestledger.OutcomeAborted || terminal.plan.AffectedRowsValid {
		t.Fatalf("unexpected terminal settlement: calls=%d plan=%+v", terminal.calls, terminal.plan)
	}
	if ledger.head.NextStepOrdinal != program.Contract.AbortFinalWaveCount {
		t.Fatalf("head NextStepOrdinal = %d, want %d", ledger.head.NextStepOrdinal, program.Contract.AbortFinalWaveCount)
	}
	if pins.retired.Load() != 1 {
		t.Fatalf("expected execution pin terminal retirement, got %d", pins.retired.Load())
	}
}

func TestPrepareNeverAdmitted(t *testing.T) {
	var recipe DurableRequestRecipe
	recipe.Identity.CoordinatorOrdinal = 1
	recipe.TargetCount = 3
	recipe.Contract.AbortFinalWaveCount = 12
	recipe.KeyDigest[0] = 1
	recipe.RequestDigest[0] = 2
	cut := durableRequestWaveReadCut{Applied: 3, Head: requestledger.HeadRecord{Phase: requestledger.PhaseSealed, KeyDigest: requestledger.Digest{1}, RequestDigest: requestledger.Digest{2}, FinalWaveCount: 9, AbortFinalWaveCount: 12, NextStepOrdinal: 2}}
	if !prepareNeverAdmitted(recipe, cut, 0) || prepareNeverAdmitted(recipe, cut, 1) || !prepareNeverAdmitted(recipe, cut, 2) {
		t.Fatal("incorrect prepare order")
	}
	cut.Pending.Revision = 1
	if prepareNeverAdmitted(recipe, cut, 0) || !prepareNeverAdmitted(recipe, cut, 2) {
		t.Fatal("lost in-flight fence")
	}
	cut.Head.NextStepOrdinal++
	if prepareNeverAdmitted(recipe, cut, 0) || prepareNeverAdmitted(recipe, cut, 2) {
		t.Fatal("prepared target omitted")
	}
	cut.Pending.Revision = 0
	cut.Head.RequestDigest[0]++
	if prepareNeverAdmitted(recipe, cut, 2) {
		t.Fatal("accepted wrong request")
	}
}

type abortWitnessReader struct {
	result ReplicatedTransactionRecoveryResult
	err    error
}

func (r *abortWitnessReader) ReadTransactionRecovery(_ context.Context, route ReplicatedRoute, req replicatedstate.TransactionRecoveryReadRequest) (ReplicatedTransactionRecoveryResult, error) {
	if req.Kind != replicatedstate.TransactionRecoveryLookupTarget || replicatedstate.ValidateTransactionRecoveryReadRequest(req) != nil || !validReplicatedRoute(route) {
		return ReplicatedTransactionRecoveryResult{}, ErrDurableRequest
	}
	return r.result, r.err
}

func abortWitnessFixture(t testing.TB) (*abortWitnessReader, abortWork, *CatalogDurableRequestRouteResolver, DurableRequestLogicalTarget) {
	t.Helper()
	snapshot, topology := testRequestLedgerCatalogSnapshot(t, 5)
	resolver, err := NewCatalogDurableRequestRouteResolver(NewCatalogHolder(snapshot))
	if err != nil {
		t.Fatal(err)
	}
	want := topology.Ranges[0].Route
	old := DurableRequestLogicalTarget{
		Distribution: want.Distribution, Shard: want.Shard, Group: want.Group,
		RangeIdentity: want.RangeIdentity, LineageDigest: want.LineageDigest,
		ForwardingRuleDigest: want.ForwardingRuleDigest, SchemaGeneration: want.Command.SchemaGeneration,
		RelationManifestDigest: want.Command.RelationManifestDigest,
	}
	old.LineageDigest[0]++
	if _, err := resolver.ResolveDurableRequestTarget(t.Context(), old); !errors.Is(err, ErrDurableRequestRouteMismatch) {
		t.Fatal("stale mutation route accepted")
	}
	route, err := abortRecoveryRoute(t.Context(), resolver, old, nil)
	if err != nil || !sameReplicatedCatalogRoute(route, want) || durableRequestRouteMatchesTarget(route, old) {
		t.Fatalf("retained group lookup: %v", err)
	}
	old.Group.ShardIncarnation[0]++
	if _, err := abortRecoveryRoute(t.Context(), resolver, old, nil); !errors.Is(err, ErrDurableRequestRouteMismatch) {
		t.Fatal("accepted replacement shard")
	}
	old.Group = want.Group
	work := abortWork{route: route, readOnly: true, digest: distributedtxn.Digest{7}, ordinal: 3}
	return &abortWitnessReader{result: ReplicatedTransactionRecoveryResult{
		Applied: 44, Complete: true, Records: []replicatedstate.TransactionRecoveryRecord{{
			ID: distributedtxn.ID{1}, Role: distributedtxn.ReplicatedRoleTarget,
			State: uint8(distributedtxn.TargetReleased), Revision: 1, CancellationWitness: true, TargetOrdinal: work.ordinal,
			CoordinatorGroup: route.Group.GroupID, CoordinatorShardIncarnation: route.Group.ShardIncarnation,
			CoordinatorAllocation: route.AllocationGeneration, MutationDigest: work.digest,
		}},
	}}, work, resolver, old
}

func TestAbortReleaseAfterOwnershipChange(t *testing.T) {
	reader, work, _, _ := abortWitnessFixture(t)
	verify := func(want error) {
		t.Helper()
		if err := verifyAbortRelease(t.Context(), reader, distributedtxn.ID{1}, work.route, work); !errors.Is(err, want) {
			t.Fatalf("release evidence error %v, want %v", err, want)
		}
	}
	verify(nil)
	reader.err = ErrDurableRequestUnavailable
	verify(ErrDurableRequestUnavailable)
	reader.err = nil
	reader.result.Records = reader.result.Records[:0]
	verify(ErrDurableRequestUnresolved)
	reader.result.Records = reader.result.Records[:1]
	r := &reader.result.Records[0]
	r.TargetOrdinal++
	verify(ErrDurableRequestConflict)
	r.TargetOrdinal--
	r.CancellationWitness = false
	verify(ErrDurableRequestConflict)
	r.Revision = 3
	verify(nil)
	r.Revision = 4
	verify(nil)
	r.AffectedRowsValid = true
	verify(ErrDurableRequestConflict)
	r.AffectedRowsValid = false
	r.MutationDigest[0]++
	verify(ErrDurableRequestConflict)
	r.MutationDigest = work.digest
	r.CoordinatorAllocation++
	verify(ErrDurableRequestConflict)
	r.CoordinatorAllocation--
	r.State = uint8(distributedtxn.TargetPrepared)
	verify(ErrDurableRequestConflict)
}

func BenchmarkAbortReleaseWitness(b *testing.B) {
	reader, work, resolver, old := abortWitnessFixture(b)
	var replicas [ServingReplicaCount]ReplicatedEndpoint
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		route, err := abortRecoveryRoute(ctx, resolver, old, replicas[:])
		if err != nil || durableRequestRouteMatchesTarget(route, old) {
			b.Fatalf("expected read-only route, got %v", err)
		}
		work.route = route
		if err := verifyAbortRelease(ctx, reader, distributedtxn.ID{1}, work.route, work); err != nil {
			b.Fatal(err)
		}
	}
}

func TestPagedAbortReleaseAfterOwnershipChange(t *testing.T) {
	reader, work, _, _ := abortWitnessFixture(t)
	r := &reader.result.Records[0]
	r.Paged = true
	r.PayloadKind = distributedtxn.ReplicatedPayloadTargetStage
	r.CancellationWitness = false
	r.TargetOrdinal = 0
	r.PagesStaged, r.PagesReleased, r.Revision = 3, 3, 8
	verify := func(want error) {
		t.Helper()
		if err := verifyAbortRelease(t.Context(), reader, distributedtxn.ID{1}, work.route, work); !errors.Is(err, want) {
			t.Fatalf("err=%v want=%v", err, want)
		}
	}
	verify(nil)
	r.PagesReleased--
	verify(ErrDurableRequestConflict)
	r.PagesReleased++
	r.Revision = 7
	verify(nil)
	r.Revision = 6
	verify(ErrDurableRequestConflict)
	r.PagesStaged, r.PagesReleased, r.Revision = 1<<63, 1<<63, 2
	verify(ErrDurableRequestConflict)
	r.PagesStaged, r.PagesReleased, r.Revision = 0, 0, 3
	verify(nil)
	r.CancellationWitness = true
	verify(ErrDurableRequestConflict)
}

func BenchmarkPagedAbortReleaseWitness(b *testing.B) {
	reader, work, _, _ := abortWitnessFixture(b)
	r := &reader.result.Records[0]
	r.Paged = true
	r.PayloadKind = distributedtxn.ReplicatedPayloadTargetStage
	r.CancellationWitness = false
	r.TargetOrdinal = 0
	r.PagesStaged, r.PagesReleased, r.Revision = 1000000, 1000000, 2000002
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		if err := verifyAbortRelease(ctx, reader, distributedtxn.ID{1}, work.route, work); err != nil {
			b.Fatal(err)
		}
	}
}

func TestResumePagedAbortRelease(t *testing.T) {
	reader, work, _, _ := abortWitnessFixture(t)
	r := &reader.result.Records[0]
	r.Paged = true
	r.PayloadKind = distributedtxn.ReplicatedPayloadTargetStage
	r.PayloadCount = 6
	r.CancellationWitness = false
	r.TargetOrdinal = 0
	r.State = uint8(distributedtxn.TargetStaged)
	r.PagesStaged, r.Revision = 3, 3
	calls := 0
	lost := true
	propose := func(route ReplicatedRoute, control distributedtxn.ReplicatedCommand) error {
		calls++
		if !control.Page.Paged || control.ID != r.ID || control.ExpectedRevision != r.Revision || control.Page.Index != r.PagesReleased || route.Group != work.route.Group {
			t.Fatalf("bad proposal %+v", control)
		}
		r.PagesReleased++
		r.Revision++
		r.State = uint8(distributedtxn.TargetReleasing)
		if r.PagesReleased == r.PagesStaged {
			if control.Operation != distributedtxn.ReplicatedAbortReleaseTarget {
				t.Fatal(control.Operation)
			}
			r.Revision++
			r.State = uint8(distributedtxn.TargetReleased)
		} else if control.Operation != distributedtxn.ReplicatedAbortReleaseTargetPage {
			t.Fatal(control.Operation)
		}
		if lost {
			lost = false
			return ErrDurableRequestUnavailable
		}
		return nil
	}
	check := func(want error) {
		t.Helper()
		if err := resolveAbortRelease(t.Context(), reader, r.ID, work.route, work, propose); !errors.Is(err, want) {
			t.Fatalf("got %v want %v", err, want)
		}
	}
	check(ErrDurableRequestConflict)
	work.readOnly = false
	r.MutationDigest[0]++
	check(ErrDurableRequestConflict)
	r.MutationDigest = work.digest
	if calls != 0 {
		t.Fatal("proposal without authority")
	}
	check(ErrDurableRequestUnavailable)
	if calls != 1 {
		t.Fatal(calls)
	}
	check(nil)
	check(nil)
	if calls != 3 || r.Revision != 7 {
		t.Fatal(calls, r.Revision)
	}
}

func BenchmarkResumePagedAbortRelease(b *testing.B) {
	reader, work, _, _ := abortWitnessFixture(b)
	work.readOnly = false
	r := &reader.result.Records[0]
	r.Paged = true
	r.PayloadKind = distributedtxn.ReplicatedPayloadTargetStage
	r.PayloadCount = 1000
	r.CancellationWitness = false
	r.TargetOrdinal = 0
	r.PagesStaged = 64
	ctx := b.Context()
	propose := func(_ ReplicatedRoute, control distributedtxn.ReplicatedCommand) error {
		r.PagesReleased++
		r.Revision++
		if control.Operation == distributedtxn.ReplicatedAbortReleaseTarget {
			r.State = uint8(distributedtxn.TargetReleased)
			r.Revision++
		}
		return nil
	}
	b.ReportAllocs()
	for b.Loop() {
		r.State = uint8(distributedtxn.TargetReleasing)
		r.PagesReleased, r.Revision = 32, 96
		if err := resolveAbortRelease(ctx, reader, r.ID, work.route, work, propose); err != nil {
			b.Fatal(err)
		}
	}
}
