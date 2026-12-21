package gateway

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibejson/x/byteview"
)

type DurableRequestTerminalAuthorityProvider interface {
	TerminalAuthority(context.Context, DurableRequestTypedExecutionContext) (DurableRequestTerminalAuthority, error)
}

// DurableRequestDistributedRunner executes the actual replicated transaction
// protocol sequentially over a replayable target stream. It retains one
// target, one manifest page pack, and one exact requestledger wave.
type DurableRequestDistributedRunner struct {
	ledger    DurableRequestLedger
	resolver  DurableRequestRouteResolver
	waves     durableDistributedWaveRunner
	payloads  durableDistributedPayloadStore
	terminal  durableDistributedTerminal
	authority DurableRequestTerminalAuthorityProvider
	pins      DurableRequestExecutionPinAuthority
	recovery  durableDistributedRecoveryReader
}

type durableDistributedWaveRunner interface {
	RunStagedWave(context.Context, DurableRequestWave) (DurableRequestWaveResult, error)
}
type durableDistributedPayloadStore interface {
	Cleanup(context.Context, DurableRequestLedgerHome, requestledger.RequestKey) (uint64, error)
}
type durableDistributedTerminal interface {
	Complete(context.Context, DurableRequestTerminalPlan) (DurableRequestTerminalResult, error)
}
type durableDistributedRecoveryReader interface {
	ReadTransactionRecovery(context.Context, ReplicatedRoute, replicatedstate.TransactionRecoveryReadRequest) (ReplicatedTransactionRecoveryResult, error)
}

// Hidden transaction state belongs to the gateway recovery service, not the
// forwarded SQL caller. Keep this identity override local to recovery reads;
// ordinary proposals must retain the caller's data-write authorization.
type authorizedDurableRecoveryReader struct {
	executor *ReplicatedExecutor
	service  serviceauthz.Authority
}

func (reader *authorizedDurableRecoveryReader) ReadTransactionRecovery(ctx context.Context, route ReplicatedRoute, request replicatedstate.TransactionRecoveryReadRequest) (ReplicatedTransactionRecoveryResult, error) {
	ctx, err := serviceauthz.WithAuthority(ctx, reader.service)
	if err != nil {
		return ReplicatedTransactionRecoveryResult{}, err
	}
	return reader.executor.ReadTransactionRecovery(ctx, route, request)
}

func NewDurableRequestDistributedRunner(
	ledger DurableRequestLedger,
	resolver DurableRequestRouteResolver,
	waves *DurableRequestLifecycleRunner,
	payloads *DurableRequestDynamicPayloadStore,
	terminal *DurableRequestTerminalCoordinator,
	authority DurableRequestTerminalAuthorityProvider,
	pins DurableRequestExecutionPinAuthority,
) (*DurableRequestDistributedRunner, error) {
	if ledger == nil || resolver == nil || waves == nil || !waves.pinAuthority.Valid() || payloads == nil || terminal == nil || authority == nil || pins == nil {
		return nil, ErrDurableRequest
	}
	runner := &DurableRequestDistributedRunner{
		ledger: ledger, resolver: resolver, waves: waves, payloads: payloads,
		terminal: terminal, authority: authority, pins: pins,
	}
	if executor, ok := waves.proposer.(*ReplicatedExecutor); ok {
		runner.recovery = &authorizedDurableRecoveryReader{executor: executor, service: waves.pinAuthority}
	}
	return runner, nil
}

func newDurableRequestDistributedRunner(
	ledger DurableRequestLedger,
	resolver DurableRequestRouteResolver,
	waves durableDistributedWaveRunner,
	payloads durableDistributedPayloadStore,
	terminal durableDistributedTerminal,
	authority DurableRequestTerminalAuthorityProvider,
) (*DurableRequestDistributedRunner, error) {
	if ledger == nil || resolver == nil || waves == nil || payloads == nil || terminal == nil || authority == nil {
		return nil, ErrDurableRequest
	}
	runner := &DurableRequestDistributedRunner{ledger: ledger, resolver: resolver, waves: waves,
		payloads: payloads, terminal: terminal, authority: authority}
	if recovery, ok := waves.(durableDistributedRecoveryReader); ok {
		runner.recovery = recovery
	}
	return runner, nil
}

type durableDistributedState struct {
	branch   uint8
	conflict bool
	// refusal is the first data refusal a participant voted, or zero. It
	// rides the progress cursor until the decision and is reported with the
	// aborted outcome; the fixed terminal cursor does not carry it.
	refusal  uint32
	affected int64
	// refusedBegin is the begin wall of a coordinator begin that the
	// coordinator group refused at its reclaim floor, or zero. The group
	// recorded nothing, and no creation with that begin can ever apply
	// there, so the request takes the abort branch with no coordinator: each
	// later coordinator transition carries this begin and the group settles
	// it as applied without a witness. It rides the progress cursor because
	// no coordinator record holds it.
	refusedBegin int64
	// prepareMax is the largest prepare timestamp of the participants outside
	// the coordinator group; the commit decision carries it. commitTS is the
	// commit timestamp the coordinator group recorded with the decision, which
	// every apply-release carries. Neither is part of the cursor: both are
	// recovered from replicated participant and coordinator state.
	prepareMax hlc.Timestamp
	commitTS   hlc.Timestamp
}

// notePrepare folds one yes vote's prepare timestamp into the decision input.
func (state *durableDistributedState) notePrepare(prepare hlc.Timestamp) error {
	if prepare.IsEmpty() {
		return ErrReplicatedTransaction
	}
	if state.prepareMax.Less(prepare) {
		state.prepareMax = prepare
	}
	return nil
}

// noteCommit adopts the recorded commit timestamp, which never changes once
// decided.
func (state *durableDistributedState) noteCommit(commit hlc.Timestamp) error {
	if commit.IsEmpty() || !state.commitTS.IsEmpty() && state.commitTS != commit {
		return ErrReplicatedTransaction
	}
	state.commitTS = commit
	return nil
}

const (
	durableDistributedUndecided uint8 = iota
	durableDistributedCommitted
	durableDistributedAborted
	durableDistributedCursorBytes = 32
)

var durableDistributedCursorMagic = [8]byte{'V', 'D', 'R', 'T', 'X', 'N', 0, 1}

func (runner *DurableRequestDistributedRunner) RunTyped(
	ctx context.Context,
	execution DurableRequestTypedExecutionContext,
) (_ DurableRequestTerminalResult, failure error) {
	stage := "validate"
	defer func() {
		if failure != nil {
			failure = fmt.Errorf("gateway: distributed request %s: %w", stage, failure)
		}
	}()
	if runner == nil || ctx == nil || execution.Targets == nil {
		return DurableRequestTerminalResult{}, ErrDurableRequest
	}
	if !validDurableRequestProtocolProgram(execution.Recipe.Contract) {
		return DurableRequestTerminalResult{}, ErrDurableRequestConflict
	}
	// The pin's lease is renewed for this call's lifetime, whichever wave is
	// in flight, until the terminal stage, which needs no renewed authority.
	pinHold := runner.holdExecutionPin()
	defer pinHold.Release()
	stage = "terminal authority"
	authority, err := runner.authority.TerminalAuthority(ctx, execution)
	if err != nil {
		return DurableRequestTerminalResult{}, err
	}
	stage = "progress read"
	head, continuation, err := runner.openProgress(ctx, execution)
	if err != nil {
		return DurableRequestTerminalResult{}, err
	}
	if head.CleanupBuildDigest != (requestledger.Digest{}) {
		stage = "payload cleanup"
		if _, err = runner.payloads.Cleanup(ctx, execution.Home, execution.Key.RequestKey); err != nil {
			return DurableRequestTerminalResult{}, err
		}
		head, continuation, err = runner.openProgress(ctx, execution)
		if err != nil {
			return DurableRequestTerminalResult{}, err
		}
	}
	stage = "continuation"
	state, err := openDurableDistributedState(continuation.Cursor)
	if err != nil && continuation.Revision != 0 {
		if bytes.Equal(continuation.Cursor, authority.CommitCursor) {
			state.branch = durableDistributedCommitted
		} else if bytes.Equal(continuation.Cursor, authority.AbortCursor) {
			state.branch = durableDistributedAborted
		} else {
			return DurableRequestTerminalResult{}, ErrDurableRequestConflict
		}
	}
	finalWaves := execution.Recipe.Contract.CommitFinalWaveCount
	if state.branch == durableDistributedAborted {
		finalWaves = execution.Recipe.Contract.AbortFinalWaveCount
	}
	// Decision cursors can have the same bytes as the terminal cursor (zero
	// affected rows). Only the certified final ordinal carries retirement.
	if continuation.Revision != 0 && head.NextStepOrdinal == finalWaves && state.branch != durableDistributedUndecided &&
		(bytes.Equal(continuation.Cursor, authority.CommitCursor) || bytes.Equal(continuation.Cursor, authority.AbortCursor)) {
		completion, openErr := replication.OpenCompletion(continuation.Observation)
		value, valueErr := replicatedstate.OpenTransactionCompletionResult(completion.ResultCode, completion.InlineResult)
		if openErr != nil || valueErr != nil || value.Role != distributedtxn.ReplicatedRoleCoordinator ||
			value.Operation != distributedtxn.ReplicatedRetireCoordinator ||
			(state.branch == durableDistributedCommitted) != value.AffectedRowsValid {
			return DurableRequestTerminalResult{}, errors.Join(openErr, valueErr, ErrDurableRequestConflict)
		}
		state.affected = value.AffectedRows
		if state.branch == durableDistributedCommitted {
			if err = state.noteCommit(value.Timestamp); err != nil {
				return DurableRequestTerminalResult{}, err
			}
		}
	}
	if state.branch != durableDistributedUndecided && head.NextStepOrdinal == finalWaves {
		stage = "terminal completion"
		pinHold.Release()
		return runner.completeTerminal(ctx, execution, authority, state)
	}
	progress := &durableDistributedProgress{
		runner: runner, execution: execution, authority: authority, pinHold: pinHold,
		next: head.NextStepOrdinal, state: state,
		encoder: replicatedTransactionCommandEncoder{tenant: bytes.Clone(execution.Recipe.Tenant),
			membershipStable: durableRequestMembershipStableProgram(execution.Recipe.Contract)},
	}
	stage = "manifest measurement"
	descriptor, coordinator, coordinatorRoute, err := progress.measureManifest(ctx)
	if err != nil {
		return DurableRequestTerminalResult{}, err
	}
	if head.NextStepOrdinal != 0 && state.refusedBegin != 0 {
		// The coordinator group refused the begin at its floor: there is no
		// coordinator to recover. Every later wave carries the refused begin.
		progress.beginWall = state.refusedBegin
	} else if head.NextStepOrdinal != 0 {
		stage = "manifest recovery"
		var recovered replicatedstate.TransactionRecoveryRecord
		descriptor, recovered, err = runner.recoverManifestDescriptor(ctx, execution, coordinatorRoute)
		if err != nil {
			return DurableRequestTerminalResult{}, err
		}
		progress.beginWall = recovered.BeginWall
		if recovered.CoordinatorDecision == distributedtxn.CoordinatorCommitted {
			// The decision is durable: every later wave carries the commit
			// timestamp the coordinator group recorded, never a recomputed one.
			if err = progress.state.noteCommit(recovered.CommitTimestamp); err != nil {
				return DurableRequestTerminalResult{}, err
			}
		}
		if distributedtxn.CoordinatorState(recovered.State) == distributedtxn.CoordinatorRetired {
			// Retirement deletes the manifest before the ledger can record its
			// completion. Only the authenticated final pending ordinal may use
			// the tombstone to replay that exact retirement command. The normal
			// staged-wave path still verifies retained command bytes and settles
			// the native completion; a tombstone alone never completes a request.
			if state.branch == durableDistributedUndecided || finalWaves == 0 ||
				head.NextStepOrdinal != finalWaves-1 || recovered.Revision < 3 ||
				recovered.PayloadCount != execution.Recipe.TargetCount || len(recovered.Payload) != 0 ||
				recovered.AffectedRowsValid != (state.branch == durableDistributedCommitted) ||
				recovered.AffectedRows != state.affected {
				return DurableRequestTerminalResult{}, ErrDurableRequestConflict
			}
			stage = "retirement response recovery"
			progress.ordinal = head.NextStepOrdinal
			if err = progress.retire(ctx, coordinator, coordinatorRoute, recovered.Revision-2); err != nil {
				return DurableRequestTerminalResult{}, err
			}
			pinHold.Release()
			return runner.completeTerminal(ctx, progress.execution, authority, progress.state)
		}
	}
	manifestCommands := uint64(1)
	if descriptor.SegmentCount > distributedtxn.MaxManifestSegmentsPerCommand {
		manifestCommands += uint64(descriptor.SegmentCount-distributedtxn.MaxManifestSegmentsPerCommand+
			distributedtxn.MaxManifestSegmentsPerCommand-1) / uint64(distributedtxn.MaxManifestSegmentsPerCommand)
	}
	commitWaves, abortWaves := participantWaveCounts(manifestCommands, execution.Recipe.TargetCount, execution.Recipe.Contract)
	if execution.Recipe.Contract.CommitFinalWaveCount != commitWaves ||
		execution.Recipe.Contract.AbortFinalWaveCount != abortWaves {
		return DurableRequestTerminalResult{}, ErrDurableRequestConflict
	}
	// Before a decision, recover prepares to retain any conflict. After the
	// authenticated continuation records the decision, participants may already
	// be applied/released: requiring their old prepare state strands recovery.
	if state.branch == durableDistributedUndecided && head.NextStepOrdinal > manifestCommands {
		stage = "prepared prefix recovery"
		if err = progress.recoverPreparedPrefix(ctx, manifestCommands); err != nil {
			return DurableRequestTerminalResult{}, err
		}
	}
	stage = "manifest begin"
	if head.NextStepOrdinal >= manifestCommands {
		// The coordinator holds the manifest; its recorded descriptor is the
		// one recovered above. A rebuild from the current routes could
		// differ from it in a participant's route reference once that
		// participant's group took a topology step, and nothing of it is sent.
		progress.ordinal = manifestCommands
	} else if err = progress.beginManifest(ctx, descriptor, coordinator, coordinatorRoute); err != nil {
		return DurableRequestTerminalResult{}, err
	}
	stage = "participant prepare"
	if err = progress.prepare(ctx, coordinator, coordinatorRoute); err != nil {
		return DurableRequestTerminalResult{}, err
	}
	stage = "coordinator decision"
	if execution.Recipe.TargetCount > 1 && !progress.state.conflict && progress.state.refusal == 0 &&
		qualificationAbandonDecision() {
		return DurableRequestTerminalResult{}, errDurableRequestQualificationAbandoned
	}
	if err = progress.decide(ctx, coordinator, coordinatorRoute, uint64(descriptor.SegmentCount)); err != nil {
		return DurableRequestTerminalResult{}, err
	}
	stage = "participant release"
	if err = progress.finish(ctx, coordinator, coordinatorRoute); err != nil {
		return DurableRequestTerminalResult{}, err
	}
	stage = "coordinator retirement"
	if err = progress.retire(ctx, coordinator, coordinatorRoute, uint64(descriptor.SegmentCount)); err != nil {
		return DurableRequestTerminalResult{}, err
	}
	stage = "terminal completion"
	pinHold.Release()
	return runner.completeTerminal(ctx, progress.execution, authority, progress.state)
}

func (runner *DurableRequestDistributedRunner) completeTerminal(
	ctx context.Context,
	execution DurableRequestTypedExecutionContext,
	authority DurableRequestTerminalAuthority,
	state durableDistributedState,
) (DurableRequestTerminalResult, error) {
	for attempt := 0; ; attempt++ {
		result, err := runner.completeTerminalAttempt(ctx, execution, authority, state)
		var advanced *durableExecutionPinAdvancedError
		if !errors.As(err, &advanced) || attempt == 3 || ctx.Err() != nil {
			return result, err
		}
		// Re-read the durable terminal cut and refresh its exact authority.
		// This marker proves the terminal side-effect fence admitted nothing.
	}
}

func (runner *DurableRequestDistributedRunner) completeTerminalAttempt(
	ctx context.Context,
	execution DurableRequestTypedExecutionContext,
	authority DurableRequestTerminalAuthority,
	state durableDistributedState,
) (DurableRequestTerminalResult, error) {
	// The terminal is one ledger entry that releases the pin, so it needs a
	// live lease; nothing of it is durable before that entry applies.
	if runner.pins != nil {
		var err error
		execution, err = runner.refreshExecutionPin(ctx, execution)
		if err != nil {
			return DurableRequestTerminalResult{}, err
		}
		authority, err = runner.authority.TerminalAuthority(ctx, execution)
		if err != nil {
			return DurableRequestTerminalResult{}, err
		}
	}
	progress := durableDistributedProgress{execution: execution, state: state}
	result, err := progress.result()
	if err != nil {
		return DurableRequestTerminalResult{}, err
	}
	outcome := requestledger.OutcomeCommitted
	if state.branch == durableDistributedAborted {
		outcome = requestledger.OutcomeAborted
	}
	terminal, err := runner.terminal.Complete(ctx, DurableRequestTerminalPlan{
		Execution: execution,
		Home:      execution.Home, Key: execution.Key.RequestKey, Outcome: outcome,
		AffectedRows:      state.affected,
		AffectedRowsValid: outcome == requestledger.OutcomeCommitted,
		Result:            result,
		RetirementWitness: requestledger.Digest(execution.Recipe.Contract.RetirementWitnessDigest),
		AckToken:          authority.AckToken, Release: authority.Release,
		Lease: execution.ExecutionPinLease,
	})
	if err == nil && state.branch == durableDistributedAborted {
		terminal.AbortRefusal = state.refusal
	}
	return terminal, err
}

// holdExecutionPin returns a renewal hold when the pin authority renews
// leases on its own schedule; nil otherwise, which every hold method accepts.
func (runner *DurableRequestDistributedRunner) holdExecutionPin() *DurableRequestPinHold {
	holder, ok := runner.pins.(interface{ HoldExecutionPin() *DurableRequestPinHold })
	if !ok {
		return nil
	}
	return holder.HoldExecutionPin()
}

func (runner *DurableRequestDistributedRunner) refreshExecutionPin(ctx context.Context, execution DurableRequestTypedExecutionContext) (DurableRequestTypedExecutionContext, error) {
	// The private fixture constructor can omit the native pin driver. The
	// exported production constructor requires it, before accepting traffic.
	if runner.pins == nil {
		return execution, nil
	}
	route, acquire, lease, err := runner.pins.AcquireOrRecover(ctx, execution)
	if err != nil {
		return DurableRequestTypedExecutionContext{}, err
	}
	return BindDurableRequestExecutionPin(execution, route, acquire, lease)
}

func (runner *DurableRequestDistributedRunner) recoverManifestDescriptor(
	ctx context.Context,
	execution DurableRequestTypedExecutionContext,
	route ReplicatedRoute,
) (distributedtxn.ManifestDescriptor, replicatedstate.TransactionRecoveryRecord, error) {
	if runner.recovery == nil {
		return distributedtxn.ManifestDescriptor{}, replicatedstate.TransactionRecoveryRecord{}, ErrDurableRequestUnresolved
	}
	result, err := runner.recovery.ReadTransactionRecovery(ctx, route,
		replicatedstate.TransactionRecoveryReadRequest{
			Kind: replicatedstate.TransactionRecoveryLookupCoordinator,
			ID:   execution.Recipe.Identity.ID, MinimumApplied: 1, MaxRows: 1,
			MaxBytes: uint32(replicatedstate.TransactionRecoverySummaryBytes + distributedtxn.MaxCoordinatorRecordBytes),
		})
	if err != nil || len(result.Records) != 1 {
		return distributedtxn.ManifestDescriptor{}, replicatedstate.TransactionRecoveryRecord{}, errors.Join(err, ErrDurableRequestUnresolved)
	}
	record := result.Records[0]
	if record.ID != execution.Recipe.Identity.ID || record.Role != distributedtxn.ReplicatedRoleCoordinator ||
		record.PayloadKind != distributedtxn.ReplicatedPayloadManifestCoordinator {
		return distributedtxn.ManifestDescriptor{}, replicatedstate.TransactionRecoveryRecord{}, ErrDurableRequestConflict
	}
	if distributedtxn.CoordinatorState(record.State) == distributedtxn.CoordinatorRetired {
		return distributedtxn.ManifestDescriptor{}, record, nil
	}
	manifest, openErr := distributedtxn.OpenManifestCoordinator(record.Payload)
	if openErr != nil || record.ID != execution.Recipe.Identity.ID ||
		record.PayloadKind != distributedtxn.ReplicatedPayloadManifestCoordinator ||
		manifest.Manifest.TargetCount != execution.Recipe.TargetCount {
		return distributedtxn.ManifestDescriptor{}, replicatedstate.TransactionRecoveryRecord{}, errors.Join(openErr, ErrDurableRequestConflict)
	}
	return manifest.Manifest, record, nil
}

func (progress *durableDistributedProgress) prepare(
	ctx context.Context,
	coordinator DurableRequestLogicalTarget,
	coordinatorRoute ReplicatedRoute,
) error {
	if err := progress.execution.Targets.Reset(); err != nil {
		return err
	}
	var ordinal, index uint64
	for progress.execution.Targets.Next() {
		logical := progress.execution.Targets.Current()
		if ordinal == uint64(progress.execution.Recipe.Identity.CoordinatorOrdinal) {
			ordinal++
			continue
		}
		first := progress.holdForBatch(index, progress.execution.Recipe.TargetCount-1)
		index++
		if progress.ordinal < progress.next {
			if !first {
				progress.ordinal++
			}
			ordinal++
			continue
		}
		route, _, err := progress.resolve(ctx, logical)
		if err != nil {
			return err
		}
		control := distributedtxn.ReplicatedCommand{
			Role:        distributedtxn.ReplicatedRoleTarget,
			Operation:   distributedtxn.ReplicatedStagePrepareTarget,
			ID:          progress.execution.Recipe.Identity.ID,
			PayloadKind: distributedtxn.ReplicatedPayloadTargetStage,
			BeginWall:   progress.beginWall,
			Target:      progress.targetStage(logical, coordinatorRoute, uint32(ordinal)),
		}
		if first {
			progress.holdParticipant(logical, control)
			ordinal++
			continue
		}
		_, err = progress.command(ctx, logical, route, control, logical.Batches,
			func(code uint32, value replicatedstate.TransactionCompletionResult) error {
				switch code {
				case replicatedstate.ResultApplied:
					return progress.state.notePrepare(value.Timestamp)
				case replicatedstate.ResultIndexConflict, replicatedstate.ResultWrongShard,
					replicatedstate.ResultTransactionReclaimed:
					// A wrong-shard vote is a group that no longer owns the
					// wave's keys: a split moved them to a child after the wave
					// was sealed. The group kept only a vote witness and wrote
					// nothing, so the request takes the abort branch. A
					// reclaimed refusal is a group that reclaimed controls newer
					// than this begin: it recorded nothing and votes no, and the
					// refusal is kept so the statement re-plans under a new begin.
					if code == replicatedstate.ResultTransactionReclaimed {
						progress.state.recordRefusal(code)
						return nil
					}
					progress.state.conflict = true
					return nil
				default:
					if replicatedstate.ResultDataRefusal(code) {
						progress.state.recordRefusal(code)
						return nil
					}
					return durableRequestParticipantRefusal(code)
				}
			}, false)
		if err != nil {
			return err
		}
		ordinal++
	}
	return errors.Join(progress.execution.Targets.Err())
}

const recoverPreparedPrefixWindow = 32

// A recovery window retains only scratch capacity between scans. No
// routes, authorization context or target records survive a handoff.
type preparedPrefixProbe struct {
	route    ReplicatedRoute
	replicas [ServingReplicaCount]ReplicatedEndpoint
	result   ReplicatedTransactionRecoveryResult
	err      error
}
type preparedPrefixScan struct {
	ctx     context.Context
	reader  durableDistributedRecoveryReader
	request replicatedstate.TransactionRecoveryReadRequest
	probes  []preparedPrefixProbe
	wg      sync.WaitGroup
}

var preparedPrefixScans = sync.Pool{New: func() any { return new(preparedPrefixScan) }}

func (s *preparedPrefixScan) release() {
	clear(s.probes[:cap(s.probes)])
	s.probes = s.probes[:0]
	s.ctx, s.reader = nil, nil
	s.request = replicatedstate.TransactionRecoveryReadRequest{}
	preparedPrefixScans.Put(s)
}

func (s *preparedPrefixScan) probe(i int) {
	p := &s.probes[i]
	p.result, p.err = s.reader.ReadTransactionRecovery(s.ctx, p.route, s.request)
	s.wg.Done()
}

func (progress *durableDistributedProgress) recoverPreparedPrefix(
	ctx context.Context,
	manifestCommands uint64,
) error {
	if progress.runner.recovery == nil {
		return ErrDurableRequestUnresolved
	}
	completed := min((progress.next-manifestCommands)*participantWidth(progress.execution.Recipe.Contract), progress.execution.Recipe.TargetCount-1)
	if completed == 0 {
		return nil
	}
	if err := progress.execution.Targets.Reset(); err != nil {
		return err
	}
	windowCap := int(min(completed, recoverPreparedPrefixWindow))
	scan := preparedPrefixScans.Get().(*preparedPrefixScan)
	defer scan.release()
	scan.ctx, scan.reader = ctx, progress.runner.recovery
	if cap(scan.probes) < windowCap {
		scan.probes = make([]preparedPrefixProbe, 0, windowCap)
	}
	scan.request = replicatedstate.TransactionRecoveryReadRequest{
		Kind:           replicatedstate.TransactionRecoveryLookupTarget,
		ID:             progress.execution.Recipe.Identity.ID,
		MinimumApplied: 1,
		MaxRows:        1,
		MaxBytes:       replicatedstate.TransactionRecoverySummaryBytes,
	}
	flushWindow := func() error {
		n := len(scan.probes)
		if n == 0 {
			return nil
		}
		scan.wg.Add(n)
		if n == 1 {
			scan.probe(0)
		} else {
			leaveShared := enterSharedContext(ctx)
			for i := 1; i < n; i++ {
				go scan.probe(i)
			}
			scan.probe(0)
			scan.wg.Wait()
			leaveShared()
		}
		outcomes := scan.probes
		for i := range n {
			if outcomes[i].err != nil {
				return outcomes[i].err
			}
			result := outcomes[i].result
			if len(result.Records) == 0 {
				progress.state.conflict = true
			} else if len(result.Records) != 1 || result.Records[0].ID != progress.execution.Recipe.Identity.ID ||
				result.Records[0].Role != distributedtxn.ReplicatedRoleTarget {
				return ErrDurableRequestConflict
			} else {
				switch distributedtxn.TargetState(result.Records[0].State) {
				case distributedtxn.TargetPrepared:
					if err := progress.state.notePrepare(result.Records[0].PrepareTimestamp); err != nil {
						return err
					}
				case distributedtxn.TargetReleased:
					// A fused prepare conflict (ResultIndexConflict) persists a
					// compact TargetReleased witness (rev=3), and a partial abort
					// may already have released a target. Preserve the abort
					// branch so decide() aborts the coordinator and finish()
					// unlocks earlier prepared targets.
					progress.state.conflict = true
				default:
					return ErrDurableRequestConflict
				}
			}
		}
		scan.probes = scan.probes[:0]
		return nil
	}
	var ordinal, checked uint64
	for progress.execution.Targets.Next() && checked < completed {
		logical := progress.execution.Targets.Current()
		if ordinal == uint64(progress.execution.Recipe.Identity.CoordinatorOrdinal) {
			ordinal++
			continue
		}
		route, _, err := progress.resolve(ctx, logical)
		if err != nil {
			if flushErr := flushWindow(); flushErr != nil {
				return flushErr
			}
			return err
		}
		i := len(scan.probes)
		scan.probes = scan.probes[:i+1]
		probe := &scan.probes[i]
		route.Distribution = distribution.DistributionName(strings.Clone(string(route.Distribution)))
		route.Shard = distribution.ShardID(strings.Clone(string(route.Shard)))
		route.Replicas = append(probe.replicas[:0], route.Replicas...)
		probe.route = route
		checked++
		ordinal++
		if len(scan.probes) == windowCap {
			if err = flushWindow(); err != nil {
				return err
			}
		}
	}
	if err := flushWindow(); err != nil {
		return err
	}
	if err := progress.execution.Targets.Err(); err != nil {
		return err
	}
	if checked != completed {
		return ErrDurableRequestConflict
	}
	return nil
}

func (progress *durableDistributedProgress) decide(
	ctx context.Context,
	coordinator DurableRequestLogicalTarget,
	route ReplicatedRoute,
	decisionRevision uint64,
) error {
	operation := distributedtxn.ReplicatedCommitCoordinator
	branch := durableDistributedCommitted
	if progress.state.conflict {
		operation, branch = distributedtxn.ReplicatedAbortCoordinator, durableDistributedAborted
	}
	control := distributedtxn.ReplicatedCommand{
		Role: distributedtxn.ReplicatedRoleCoordinator, Operation: operation,
		ID: progress.execution.Recipe.Identity.ID, ExpectedRevision: decisionRevision,
		PayloadKind: distributedtxn.ReplicatedPayloadNone,
	}
	if progress.state.refusedBegin != 0 {
		if branch != durableDistributedAborted {
			return ErrDurableRequestConflict
		}
		// No coordinator exists: the abort settles below the floor.
		control.BeginWall = progress.state.refusedBegin
	}
	if branch == durableDistributedCommitted {
		// Only replicated prepare timestamps feed the decision, the same set
		// on the first attempt and on any recovery, so a rebuilt decision has
		// identical bytes. The coordinator group adds its own participant's.
		control.CommitTimestamp = progress.state.prepareMax
	}
	_, err := progress.command(ctx, coordinator, route, control, nil,
		func(code uint32, value replicatedstate.TransactionCompletionResult) error {
			if code != replicatedstate.ResultApplied {
				return durableRequestParticipantRefusal(code)
			}
			if branch == durableDistributedCommitted {
				if err := progress.state.noteCommit(value.Timestamp); err != nil {
					return err
				}
			}
			progress.state.branch = branch
			return nil
		}, false)
	return err
}

func (progress *durableDistributedProgress) finish(
	ctx context.Context,
	_ DurableRequestLogicalTarget,
	coordinatorRoute ReplicatedRoute,
) error {
	if progress.state.branch == durableDistributedUndecided {
		return ErrDurableRequestConflict
	}
	if err := progress.execution.Targets.Reset(); err != nil {
		return err
	}
	wavesPerTarget := uint64(1)
	if progress.state.branch == durableDistributedAborted {
		wavesPerTarget = 2
	}
	var ordinal uint32
	for progress.execution.Targets.Next() {
		logical := progress.execution.Targets.Current()
		first := progress.state.branch == durableDistributedCommitted && progress.holdForBatch(uint64(ordinal), progress.execution.Recipe.TargetCount)
		if progress.ordinal+wavesPerTarget <= progress.next {
			if !first {
				progress.ordinal += wavesPerTarget
			}
			ordinal++
			continue
		}
		route, _, err := progress.resolve(ctx, logical)
		if err != nil {
			return err
		}
		if progress.state.branch == durableDistributedAborted {
			fence := distributedtxn.ReplicatedCommand{
				Role:      distributedtxn.ReplicatedRoleTarget,
				Operation: distributedtxn.ReplicatedAbortReleaseTarget,
				ID:        progress.execution.Recipe.Identity.ID, ExpectedRevision: 0,
				PayloadKind: distributedtxn.ReplicatedPayloadTargetStage,
				BeginWall:   progress.beginWall,
				Target: distributedtxn.TransactionTargetStage{
					CoordinatorGroup:            distributedtxn.ID(coordinatorRoute.Group.GroupID),
					CoordinatorShardIncarnation: distributedtxn.ID(coordinatorRoute.Group.ShardIncarnation),
					CoordinatorAllocation:       coordinatorRoute.AllocationGeneration,
					MutationDigest:              logical.MutationDigest, TargetOrdinal: ordinal,
				},
			}
			if _, err = progress.command(ctx, logical, route, fence, nil,
				func(code uint32, _ replicatedstate.TransactionCompletionResult) error {
					if code != replicatedstate.ResultApplied && code != replicatedstate.ResultTransactionConflict {
						return durableRequestParticipantRefusal(code)
					}
					return nil
				}, false); err != nil {
				return err
			}
		}
		operation := distributedtxn.ReplicatedApplyReleaseTarget
		if progress.state.branch == durableDistributedAborted {
			operation = distributedtxn.ReplicatedAbortReleaseTarget
		}
		release := distributedtxn.ReplicatedCommand{
			Role: distributedtxn.ReplicatedRoleTarget, Operation: operation,
			ID: progress.execution.Recipe.Identity.ID, ExpectedRevision: 2,
			PayloadKind: distributedtxn.ReplicatedPayloadNone,
		}
		if progress.state.branch == durableDistributedAborted {
			// A fence below the target group's floor settled without a
			// witness, leaving no target to release. The release carries the
			// begin, so the group settles it the same way instead of
			// answering a conflict it can retain no completion for.
			release.BeginWall = progress.beginWall
		}
		if progress.state.branch == durableDistributedCommitted {
			// A multi-group commit never publishes without the decision's
			// timestamp.
			if progress.state.commitTS.IsEmpty() {
				return ErrDurableRequestConflict
			}
			release.CommitTimestamp = progress.state.commitTS
		}
		if first {
			logical.Batches = nil
			progress.holdParticipant(logical, release)
			ordinal++
			continue
		}
		if _, err = progress.command(ctx, logical, route, release, nil,
			func(code uint32, value replicatedstate.TransactionCompletionResult) error {
				accepted := code == replicatedstate.ResultApplied ||
					progress.state.branch == durableDistributedAborted && code == replicatedstate.ResultTransactionConflict
				if !accepted {
					return durableRequestParticipantRefusal(code)
				}
				if progress.state.branch == durableDistributedCommitted {
					if !value.AffectedRowsValid || value.AffectedRows > math.MaxInt64-progress.state.affected ||
						value.Timestamp != progress.state.commitTS {
						return ErrReplicatedTransaction
					}
					progress.state.affected += value.AffectedRows
				}
				return nil
			}, false); err != nil {
			return err
		}
		ordinal++
	}
	return errors.Join(progress.execution.Targets.Err())
}

func (progress *durableDistributedProgress) retire(
	ctx context.Context,
	coordinator DurableRequestLogicalTarget,
	route ReplicatedRoute,
	decisionRevision uint64,
) error {
	var storage [distributedtxn.ReplicatedRetirementSummaryBytes]byte
	summary := distributedtxn.ReplicatedRetirementSummary{}
	if progress.state.branch == durableDistributedCommitted {
		summary.AffectedRows, summary.AffectedRowsValid = progress.state.affected, true
	}
	payload, err := distributedtxn.AppendReplicatedRetirementSummary(storage[:0], summary)
	if err != nil {
		return err
	}
	control := distributedtxn.ReplicatedCommand{
		Role:      distributedtxn.ReplicatedRoleCoordinator,
		Operation: distributedtxn.ReplicatedRetireCoordinator,
		ID:        progress.execution.Recipe.Identity.ID, ExpectedRevision: decisionRevision + 1,
		PayloadKind: distributedtxn.ReplicatedPayloadRetirement, Payload: payload,
		BeginWall: progress.state.refusedBegin,
	}
	_, err = progress.command(ctx, coordinator, route, control, nil,
		func(code uint32, value replicatedstate.TransactionCompletionResult) error {
			if code != replicatedstate.ResultApplied {
				return durableRequestParticipantRefusal(code)
			}
			if value.AffectedRowsValid != summary.AffectedRowsValid || value.AffectedRows != summary.AffectedRows {
				return ErrReplicatedTransaction
			}
			if summary.AffectedRowsValid {
				return progress.state.noteCommit(value.Timestamp)
			}
			return nil
		}, true)
	return err
}

func (progress *durableDistributedProgress) result() ([]byte, error) {
	committed := progress.state.branch == durableDistributedCommitted
	var commitTS hlc.Timestamp
	if committed {
		if progress.state.commitTS.IsEmpty() {
			return nil, ErrDurableRequestConflict
		}
		commitTS = progress.state.commitTS
	}
	transition := progress.execution.Recipe.Contract.AbortTransitionTag
	stateDigest := progress.execution.Recipe.Contract.AbortTerminalStateDigest
	if committed {
		transition = progress.execution.Recipe.Contract.CommitTransitionTag
		stateDigest = progress.execution.Recipe.Contract.CommitTerminalStateDigest
	}
	return AppendDurableRequestResult(nil, DurableRequestResult{
		Committed: committed, AffectedRows: progress.state.affected,
		Transaction:       progress.execution.Recipe.Identity.ID,
		CatalogGeneration: progress.execution.Recipe.CatalogGeneration,
		ShardsFanned:      progress.execution.Recipe.TargetCount,
		TransitionTag:     transition, TerminalStateDigest: stateDigest,
		TerminalContractDigest:  progress.execution.Recipe.Contract.TerminalContractDigest,
		RetirementWitnessDigest: progress.execution.Recipe.Contract.RetirementWitnessDigest,
		CommitTimestamp:         commitTS,
	})
}

type durableDistributedProgress struct {
	held      []heldParticipant
	runner    *DurableRequestDistributedRunner
	execution DurableRequestTypedExecutionContext
	authority DurableRequestTerminalAuthority
	next      uint64
	ordinal   uint64
	state     durableDistributedState
	encoder   replicatedTransactionCommandEncoder
	// pinHold keeps the request's lease renewed while waves run.
	pinHold *DurableRequestPinHold
	// nextObservation is the head and build state the previous wave's
	// verified cleanup left for the next ordinal.
	nextObservation *DurableRequestPayloadObservation
	// beginWall is the transaction's begin wall: the one its coordinator
	// begin carried, from the staged wave or the recovered coordinator.
	// Every participant stage and abort fence carries the same wall, so a
	// fence never names a begin below its target's and a rebuilt wave keeps
	// its staged bytes.
	beginWall int64
}

func (progress *durableDistributedProgress) measureManifest(
	ctx context.Context,
) (distributedtxn.ManifestDescriptor, DurableRequestLogicalTarget, ReplicatedRoute, error) {
	if err := progress.execution.Targets.Reset(); err != nil {
		return distributedtxn.ManifestDescriptor{}, DurableRequestLogicalTarget{}, ReplicatedRoute{}, err
	}
	scratch := make([]byte, distributedtxn.ManifestSegmentBytes)
	builder, err := distributedtxn.NewManifestBuilder(scratch, func(distributedtxn.ManifestSegment) error { return nil })
	if err != nil {
		return distributedtxn.ManifestDescriptor{}, DurableRequestLogicalTarget{}, ReplicatedRoute{}, err
	}
	var coordinator DurableRequestLogicalTarget
	var coordinatorRoute ReplicatedRoute
	var ordinal uint64
	for progress.execution.Targets.Next() {
		logical := progress.execution.Targets.Current()
		route, ref, resolveErr := progress.resolve(ctx, logical)
		if resolveErr != nil {
			return distributedtxn.ManifestDescriptor{}, DurableRequestLogicalTarget{}, ReplicatedRoute{}, resolveErr
		}
		if ordinal == uint64(progress.execution.Recipe.Identity.CoordinatorOrdinal) {
			coordinator = cloneDurableLogicalTarget(logical)
			coordinatorRoute = cloneDurableRequestRoute(route)
		}
		if err = builder.Append(ref); err != nil {
			return distributedtxn.ManifestDescriptor{}, DurableRequestLogicalTarget{}, ReplicatedRoute{}, err
		}
		ordinal++
	}
	if err = progress.execution.Targets.Err(); err != nil ||
		!progress.execution.Targets.Complete() || ordinal != progress.execution.Recipe.TargetCount ||
		coordinatorRoute.Group == (raftmember.GroupKey{}) {
		return distributedtxn.ManifestDescriptor{}, DurableRequestLogicalTarget{}, ReplicatedRoute{},
			errors.Join(err, ErrDurableRequestConflict)
	}
	descriptor, err := builder.Seal()
	return descriptor, coordinator, coordinatorRoute, err
}

func (progress *durableDistributedProgress) beginManifest(
	ctx context.Context,
	descriptor distributedtxn.ManifestDescriptor,
	coordinator DurableRequestLogicalTarget,
	coordinatorRoute ReplicatedRoute,
) error {
	if err := progress.execution.Targets.Reset(); err != nil {
		return err
	}
	scratch := make([]byte, distributedtxn.ManifestSegmentBytes)
	var initial, pack []byte
	var started bool
	flushStart := func() error {
		if started {
			return nil
		}
		record, err := distributedtxn.AppendManifestCoordinator(nil, distributedtxn.ManifestCoordinatorRecord{
			ID: progress.execution.Recipe.Identity.ID, State: distributedtxn.CoordinatorStaging,
			Revision: 1, CatalogGeneration: progress.execution.Recipe.CatalogGeneration,
			RecoveryLease: progress.execution.Recipe.Identity.RecoveryLease, Manifest: descriptor,
		})
		if err != nil {
			return err
		}
		if progress.beginWall <= 0 {
			// A staged begin wins over this rebuild, and its settlement
			// adopts the staged wall (command's Settle).
			progress.beginWall = time.Now().UnixNano()
		}
		control := distributedtxn.ReplicatedCommand{
			Role:        distributedtxn.ReplicatedRoleCoordinator,
			Operation:   distributedtxn.ReplicatedBeginPrepareManifestCoordinator,
			ID:          progress.execution.Recipe.Identity.ID,
			PayloadKind: distributedtxn.ReplicatedPayloadManifestCoordinator,
			BeginWall:   progress.beginWall,
			Payload:     append(record, initial...),
			Target: progress.targetStage(coordinator, coordinatorRoute,
				progress.execution.Recipe.Identity.CoordinatorOrdinal),
		}
		_, err = progress.command(ctx, coordinator, coordinatorRoute, control, coordinator.Batches,
			func(code uint32, value replicatedstate.TransactionCompletionResult) error {
				if code == replicatedstate.ResultIndexConflict || code == replicatedstate.ResultWrongShard {
					progress.state.conflict = true
					return nil
				}
				if code == replicatedstate.ResultTransactionReclaimed {
					// The floor passed the staged begin: the group created
					// nothing and never will for these bytes. Abort without a
					// coordinator (refusedBegin).
					if progress.beginWall <= 0 {
						return ErrDurableRequestConflict
					}
					progress.state.recordRefusal(code)
					progress.state.refusedBegin = progress.beginWall
					return nil
				}
				if replicatedstate.ResultDataRefusal(code) {
					progress.state.recordRefusal(code)
					return nil
				}
				if code != replicatedstate.ResultApplied {
					return durableRequestParticipantRefusal(code)
				}
				return nil
			}, false)
		started = err == nil
		return err
	}
	flushPack := func() error {
		if len(pack) == 0 {
			return nil
		}
		sequence, err := distributedtxn.OpenManifestSegmentSequence(pack)
		if err != nil {
			return err
		}
		control := distributedtxn.ReplicatedCommand{
			Role:             distributedtxn.ReplicatedRoleCoordinator,
			Operation:        distributedtxn.ReplicatedAppendManifestSegments,
			ID:               progress.execution.Recipe.Identity.ID,
			ExpectedRevision: uint64(sequence.FirstIndex()),
			PayloadKind:      distributedtxn.ReplicatedPayloadManifestSegments, Payload: pack,
			BeginWall: progress.state.refusedBegin,
		}
		_, err = progress.command(ctx, coordinator, coordinatorRoute, control, nil,
			func(code uint32, _ replicatedstate.TransactionCompletionResult) error {
				if code != replicatedstate.ResultApplied {
					return durableRequestParticipantRefusal(code)
				}
				return nil
			}, false)
		pack = pack[:0]
		return err
	}
	builder, err := distributedtxn.NewManifestBuilder(scratch, func(segment distributedtxn.ManifestSegment) error {
		if segment.Index < distributedtxn.MaxManifestSegmentsPerCommand {
			initial = append(initial, segment.Raw...)
			if segment.Index+1 == min(descriptor.SegmentCount, uint32(distributedtxn.MaxManifestSegmentsPerCommand)) {
				return flushStart()
			}
			return nil
		}
		pack = append(pack, segment.Raw...)
		if (segment.Index-uint32(distributedtxn.MaxManifestSegmentsPerCommand)+1)%
			uint32(distributedtxn.MaxManifestSegmentsPerCommand) == 0 {
			return flushPack()
		}
		return nil
	})
	if err != nil {
		return err
	}
	for progress.execution.Targets.Next() {
		_, ref, resolveErr := progress.resolve(ctx, progress.execution.Targets.Current())
		if resolveErr != nil {
			return resolveErr
		}
		if err = builder.Append(ref); err != nil {
			return err
		}
	}
	if err = progress.execution.Targets.Err(); err != nil {
		return err
	}
	got, err := builder.Seal()
	if err != nil || got != descriptor {
		return errors.Join(err, ErrDurableRequestDescriptorMismatch)
	}
	if err = flushStart(); err != nil {
		return err
	}
	return flushPack()
}

func (progress *durableDistributedProgress) command(
	ctx context.Context,
	logical DurableRequestLogicalTarget,
	route ReplicatedRoute,
	control distributedtxn.ReplicatedCommand,
	batches []replication.RelationMutationBatch,
	settle func(uint32, replicatedstate.TransactionCompletionResult) error,
	final bool,
) (_ bool, failure error) {
	ordinal := progress.ordinal
	stage := "admission"
	defer func() {
		if failure != nil {
			failure = fmt.Errorf("gateway: transaction wave %d role %d operation %d (%s): %w", ordinal, control.Role, control.Operation, stage, failure)
		}
	}()
	progress.ordinal++
	if ordinal < progress.next {
		return false, nil
	}
	if ordinal != progress.next {
		return false, ErrDurableRequestConflict
	}
	var err error
	stage = "execution-pin refresh"
	if lease, fresh := progress.pinHold.Fresh(progress.execution.ExecutionPinLease); fresh {
		// The held lease is live and not due: the wave's side-effect fence
		// reads the pin, so a separate refresh read adds nothing.
		progress.execution.ExecutionPinLease = lease
		progress.pinHold.Update(progress.execution)
	} else {
		progress.execution, err = progress.runner.refreshExecutionPin(ctx, progress.execution)
		if err != nil {
			return false, err
		}
		progress.pinHold.Update(progress.execution)
	}
	// Every participant and coordinator transition carries the same aggregate
	// execution authority and the controller epoch proven at wave admission.
	// Replicas persist this pair and reject stale or mismatched controllers
	// locally, avoiding a ledger-home ReadIndex on each shard proposal.
	lease := progress.execution.ExecutionPinLease
	if !lease.Valid() || lease.ControllerEpoch == 0 ||
		progress.execution.Recipe.Contract.PinDigest == (replication.Digest{}) {
		return false, ErrDurableRequestConflict
	}
	commandEpoch := lease.ControllerEpoch
	var observation *DurableRequestPayloadObservation
	if store, ok := progress.runner.payloads.(interface {
		ObserveCommandEpoch(context.Context, DurableRequestLedgerHome, requestledger.RequestKey, uint64, *DurableRequestPayloadObservation) (uint64, *DurableRequestPayloadObservation, error)
	}); ok {
		stage = "existing-command-epoch read"
		retained, observed, readErr := store.ObserveCommandEpoch(ctx, progress.execution.Home, progress.execution.Key.RequestKey, ordinal, progress.nextObservation)
		progress.nextObservation = nil
		if readErr != nil || retained > commandEpoch {
			return false, errors.Join(readErr, ErrDurableRequestConflict)
		}
		if retained != 0 {
			commandEpoch = retained
		}
		observation = observed
	} else if store, ok := progress.runner.payloads.(interface {
		ExistingCommandEpoch(context.Context, DurableRequestLedgerHome, requestledger.RequestKey, uint64) (uint64, error)
	}); ok {
		stage = "existing-command-epoch read"
		retained, readErr := store.ExistingCommandEpoch(ctx, progress.execution.Home, progress.execution.Key.RequestKey, ordinal)
		if readErr != nil || retained > commandEpoch {
			return false, errors.Join(readErr, ErrDurableRequestConflict)
		}
		if retained != 0 {
			commandEpoch = retained
		}
	}
	control.ControllerEpoch = commandEpoch
	control.ExecutionPinDigest = distributedtxn.Digest(progress.execution.Recipe.Contract.PinDigest)
	stage = "command encoding"
	exact, err := progress.encoder.appendExact(
		nil, progress.execution.Recipe.Identity.RetryHome, route, control, batches,
	)
	if err != nil {
		return false, err
	}
	target := bytes.Clone(route.Group.GroupID[:])
	wave := DurableRequestWave{
		Home: progress.execution.Home, Key: progress.execution.Key.RequestKey,
		LogicalTarget: logical, Identity: progress.execution.Recipe.Identity,
		Tenant:            progress.execution.Recipe.Tenant,
		PinID:             progress.execution.Recipe.Contract.PinID,
		ExecutionPinRoute: progress.execution.ExecutionPinRoute,
		ExecutionPinLease: progress.execution.ExecutionPinLease,
		CommandEpoch:      commandEpoch,
		Observation:       observation,
		Ordinal:           ordinal, Target: target, Command: exact,
	}
	if progress.pinHold != nil {
		wave.Renewed = progress.pinHold.Renewed
	}
	if len(progress.held) > 0 {
		prior := make([]DurableRequestWave, len(progress.held))
		for i := range progress.held {
			item := &progress.held[i]
			itemRoute, _, routeErr := progress.resolve(ctx, item.logical)
			if routeErr != nil {
				return false, routeErr
			}
			item.control.ControllerEpoch, item.control.ExecutionPinDigest = commandEpoch, control.ExecutionPinDigest
			raw, encodeErr := progress.encoder.appendExact(nil, progress.execution.Recipe.Identity.RetryHome, itemRoute, item.control, item.logical.Batches)
			if encodeErr != nil {
				return false, encodeErr
			}
			prior[i] = wave
			prior[i].Command, prior[i].Target, prior[i].LogicalTarget = raw, bytes.Clone(itemRoute.Group.GroupID[:]), item.logical
		}
		clear(progress.held)
		progress.held = progress.held[:0]
		wave.prior = prior
	}
	wave.Settle = func(proposal, observation []byte) (uint32, []byte, error) {
		// The group answered proposal, which is the staged wave (perhaps
		// under newer fences); exact is this attempt's rebuild, which can
		// differ from it in route-derived content and lost to it.
		code, value, decodeErr := durableDistributedCompletion(proposal, control, observation)
		if decodeErr != nil {
			return 0, nil, decodeErr
		}
		if control.Operation == distributedtxn.ReplicatedBeginPrepareManifestCoordinator {
			// The staged begin, not this rebuild's, is the transaction's.
			staged, beginErr := durableProposalBeginWall(proposal)
			if beginErr != nil {
				return 0, nil, beginErr
			}
			progress.beginWall = staged
		}
		if code == replicatedstate.ResultStaleFence {
			// A topology step applied between the wave's admission and its
			// apply. The group recorded nothing for the wave; the next
			// attempt proposes it under the group's newer fences.
			return 0, nil, fmt.Errorf("%w: %w: wave %d refused as a stale fence at apply",
				ErrDurableRequestRouteMismatch, raftservice.ErrServingFence, ordinal)
		}
		if settleErr := settle(code, value); settleErr != nil {
			return 0, nil, settleErr
		}
		if final {
			if progress.state.branch == durableDistributedCommitted {
				return progress.execution.Recipe.Contract.CommitTransitionTag,
					progress.authority.CommitCursor, nil
			}
			return progress.execution.Recipe.Contract.AbortTransitionTag,
				progress.authority.AbortCursor, nil
		}
		cursor := appendDurableDistributedState(nil, progress.state)
		return progress.execution.Recipe.Contract.CommitTransitionTag, cursor, nil
	}
	var waveResult DurableRequestWaveResult
	for attempt := 0; ; attempt++ {
		stage = "staged wave"
		waveResult, err = progress.runner.waves.RunStagedWave(ctx, wave)
		var advanced *durableExecutionPinAdvancedError
		if !errors.As(err, &advanced) || attempt == 3 || ctx.Err() != nil {
			if err != nil {
				return false, err
			}
			break
		}
		// A one-successor pin may expire while another catalog command is
		// applying. No wave side effect ran: reacquire the exact execution pin
		// and repeat admission with the unchanged participant command bytes.
		stage = "execution-pin refresh"
		progress.execution, err = progress.runner.refreshExecutionPin(ctx, progress.execution)
		if err != nil {
			return false, err
		}
		progress.pinHold.Update(progress.execution)
		wave.ExecutionPinRoute, wave.ExecutionPinLease = progress.execution.ExecutionPinRoute, progress.execution.ExecutionPinLease
	}
	stage = "payload cleanup"
	if store, ok := progress.runner.payloads.(interface {
		CleanupFrom(context.Context, DurableRequestLedgerHome, requestledger.RequestKey, DurableRequestLifecycleRow) (DurableRequestLifecycleRow, bool, error)
	}); ok {
		final, buildDeleted, cleanupErr := store.CleanupFrom(ctx, progress.execution.Home, progress.execution.Key.RequestKey, waveResult.Head)
		if cleanupErr != nil {
			return false, cleanupErr
		}
		// The next wave starts from the verified head and the build row this
		// cleanup deleted, instead of reading both again.
		if final.Found && buildDeleted && final.Head.NextStepOrdinal == ordinal+1 {
			progress.nextObservation = &DurableRequestPayloadObservation{Ordinal: ordinal + 1, Head: final}
		}
	} else if _, err = progress.runner.payloads.Cleanup(ctx, progress.execution.Home, progress.execution.Key.RequestKey); err != nil {
		return false, err
	}
	progress.next++
	return true, nil
}

func (progress *durableDistributedProgress) resolve(
	ctx context.Context,
	logical DurableRequestLogicalTarget,
) (ReplicatedRoute, distributedtxn.TransactionTargetRef, error) {
	route, err := progress.runner.resolver.ResolveDurableRequestTarget(ctx, logical)
	if err != nil {
		return ReplicatedRoute{}, distributedtxn.TransactionTargetRef{}, err
	}
	if !durableRequestRouteMatchesTarget(route, logical) ||
		!distributedtxn.ValidateIntentScopes(logical.IntentScopes, logical.BucketBits) ||
		logical.MutationDigest == (distributedtxn.Digest{}) {
		return ReplicatedRoute{}, distributedtxn.TransactionTargetRef{}, ErrDurableRequestRouteMismatch
	}
	route.membershipStable = progress.encoder.membershipStable
	return route, distributedtxn.TransactionTargetRef{
		Distribution:         byteview.Bytes(string(route.Distribution)),
		Shard:                byteview.Bytes(string(route.Shard)),
		RoutingVersion:       route.Command.RoutingVersion,
		AllocationGeneration: route.AllocationGeneration,
		OwnershipEpoch:       route.Command.OwnershipEpoch,
		AuthorityWitness:     replicatedTransactionRouteAuthorityWitness(route, progress.encoder.membershipStable),
		MutationDigest:       logical.MutationDigest,
		State:                distributedtxn.TargetStaged,
	}, nil
}

func (progress *durableDistributedProgress) targetStage(
	logical DurableRequestLogicalTarget,
	coordinator ReplicatedRoute,
	ordinal uint32,
) distributedtxn.TransactionTargetStage {
	return distributedtxn.TransactionTargetStage{
		CoordinatorGroup:            distributedtxn.ID(coordinator.Group.GroupID),
		CoordinatorShardIncarnation: distributedtxn.ID(coordinator.Group.ShardIncarnation),
		CoordinatorAllocation:       coordinator.AllocationGeneration,
		BucketBits:                  logical.BucketBits, IntentScopes: logical.IntentScopes,
		MutationDigest: logical.MutationDigest, TargetOrdinal: ordinal,
	}
}

func (runner *DurableRequestDistributedRunner) openProgress(
	ctx context.Context,
	execution DurableRequestTypedExecutionContext,
) (requestledger.HeadRecord, requestledger.ContinuationRecord, error) {
	// The shipped RF3 ledger always serves the coherent progress cut. There
	// is no row-by-row fallback, and production never wires another ledger.
	reader, ok := runner.ledger.(durableRequestProgressCutReader)
	if !ok {
		return requestledger.HeadRecord{}, requestledger.ContinuationRecord{}, ErrDurableRequestConflict
	}
	cut, err := reader.ReadProgressCut(ctx, execution.Home, execution.Key.RequestKey)
	if err != nil {
		return requestledger.HeadRecord{}, requestledger.ContinuationRecord{}, err
	}
	return cut.Head, cut.Continuation, nil
}

// durableProposalBeginWall reads the begin wall of a staged transaction
// command.
func durableProposalBeginWall(proposal []byte) (int64, error) {
	command, err := replication.OpenCommand(proposal)
	if err != nil {
		return 0, err
	}
	view, err := distributedtxn.OpenReplicatedCommand(command.TransactionBytes())
	if err != nil {
		return 0, err
	}
	return view.Command().BeginWall, nil
}

func durableDistributedCompletion(
	exact []byte,
	control distributedtxn.ReplicatedCommand,
	observation []byte,
) (uint32, replicatedstate.TransactionCompletionResult, error) {
	command, err := replication.OpenCommand(exact)
	completion, openErr := replication.OpenCompletion(observation)
	if err != nil || openErr != nil || !nativeCompletionMatches(command, completion) {
		return 0, replicatedstate.TransactionCompletionResult{}, errors.Join(err, openErr, ErrReplicatedTransaction)
	}
	value, err := replicatedstate.OpenTransactionCompletionResult(completion.ResultCode, completion.InlineResult)
	if err != nil || value.Role != control.Role || value.Operation != control.Operation {
		return 0, replicatedstate.TransactionCompletionResult{}, errors.Join(err, ErrReplicatedTransaction)
	}
	return completion.ResultCode, value, nil
}

func appendDurableDistributedState(dst []byte, state durableDistributedState) []byte {
	start := len(dst)
	dst = append(dst, make([]byte, durableDistributedCursorBytes)...)
	out := dst[start:]
	copy(out[:8], durableDistributedCursorMagic[:])
	out[8] = state.branch
	if state.conflict {
		out[9] = 1
	}
	binary.LittleEndian.PutUint32(out[10:14], state.refusal)
	binary.LittleEndian.PutUint64(out[16:24], uint64(state.affected))
	binary.LittleEndian.PutUint64(out[24:32], uint64(state.refusedBegin))
	return dst
}

// recordRefusal votes the abort branch and keeps the first data refusal.
func (state *durableDistributedState) recordRefusal(code uint32) {
	state.conflict = true
	if state.refusal == 0 {
		state.refusal = code
	}
}

// durableDistributedAbortRefusal reports a refusal the abort branch keeps
// for the statement: a data refusal, or a reclaim-floor refusal, which the
// statement answers by re-planning under a new begin.
func durableDistributedAbortRefusal(code uint32) bool {
	return replicatedstate.ResultDataRefusal(code) || code == replicatedstate.ResultTransactionReclaimed
}

func openDurableDistributedState(raw []byte) (durableDistributedState, error) {
	if len(raw) == 0 {
		return durableDistributedState{}, nil
	}
	if len(raw) != durableDistributedCursorBytes || !bytes.Equal(raw[:8], durableDistributedCursorMagic[:]) ||
		raw[8] > durableDistributedAborted || raw[9] > 1 || !allZero(raw[14:16]) {
		return durableDistributedState{}, ErrDurableRequestConflict
	}
	state := durableDistributedState{
		branch: raw[8], conflict: raw[9] == 1,
		refusal:      binary.LittleEndian.Uint32(raw[10:14]),
		affected:     int64(binary.LittleEndian.Uint64(raw[16:24])),
		refusedBegin: int64(binary.LittleEndian.Uint64(raw[24:32])),
	}
	if state.affected < 0 || state.branch == durableDistributedAborted && state.affected != 0 ||
		state.refusal != 0 && (!durableDistributedAbortRefusal(state.refusal) || !state.conflict) ||
		state.refusedBegin < 0 || state.refusedBegin != 0 && (!state.conflict || state.branch == durableDistributedCommitted) {
		return durableDistributedState{}, ErrDurableRequestConflict
	}
	return state, nil
}

func cloneDurableLogicalTarget(value DurableRequestLogicalTarget) DurableRequestLogicalTarget {
	cloned := value
	// The recipe reader lends names from its reusable participant frame too.
	cloned.Distribution = distribution.DistributionName(strings.Clone(string(value.Distribution)))
	cloned.Shard = distribution.ShardID(strings.Clone(string(value.Shard)))
	cloned.IntentScopes = slices.Clone(value.IntentScopes)
	cloned.Batches = slices.Clone(value.Batches)
	for batchIndex := range cloned.Batches {
		cloned.Batches[batchIndex].Mutations = slices.Clone(value.Batches[batchIndex].Mutations)
		for mutationIndex := range cloned.Batches[batchIndex].Mutations {
			mutation := &cloned.Batches[batchIndex].Mutations[mutationIndex]
			mutation.Key = bytes.Clone(mutation.Key)
			mutation.Value = bytes.Clone(mutation.Value)
		}
	}
	return cloned
}

var _ DurableRequestTypedRunner = (*DurableRequestDistributedRunner)(nil)
