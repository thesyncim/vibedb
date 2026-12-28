package gateway

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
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
