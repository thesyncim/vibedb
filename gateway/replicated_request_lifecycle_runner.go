package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

// DurableRequestWave is one already-sealed physical work item. Target and
// Command are the exact bytes named by Step; they must remain immutable for
// RunWave. The referenced bytes already live in the sealed plan or sealed
// dynamic payload, so a crash never makes an outcome-unknown proposal depend
// on process memory.
type DurableRequestWave struct {
	prior             []DurableRequestWave
	Home              DurableRequestLedgerHome
	Key               requestledger.RequestKey
	LogicalTarget     DurableRequestLogicalTarget
	Identity          ReplicatedTransactionIdentity
	Tenant            []byte
	PinID             requestledger.PinID
	ExecutionPinRoute ReplicatedRoute
	ExecutionPinLease executionpin.LeaseCertificate
	// CommandEpoch is immutable once payload-build admission wins; a retry
	// may carry a newer ExecutionPinLease without rewriting this command.
	CommandEpoch uint64
	// Observation is the head and payload-build rows this wave's admission
	// read; staging reuses them instead of reading them again.
	Observation *DurableRequestPayloadObservation
	Build       requestledger.PayloadBuildRecord
	Step        requestledger.StepRef
	Ordinal     uint64
	Target      []byte
	Command     []byte
	Transition  uint32
	Cursor      []byte
	// Settle derives result-dependent protocol state only after Command has an
	// authenticated completion. Exactly one of Settle or the fixed
	// Transition/Cursor pair is accepted.
	Settle DurableRequestWaveSettlement
	// Renewed returns the newer lease the request's renewal driver installed
	// for the same acquisition, controller and epoch as the given lease, read
	// from that renewal's own completion proof; nil when nothing renews.
	Renewed func(executionpin.LeaseCertificate) (executionpin.LeaseCertificate, bool)
}

// DurableRequestWaveSettlement settles the group's completion of proposal,
// the exact bytes the runner proposed. Those are the staged wave, or the
// staged wave under the group's newer fences (durableRequestWaveProposal);
// never the bytes the caller rebuilt, which lose to the staged ones.
type DurableRequestWaveSettlement func(proposal, observation []byte) (transition uint32, cursor []byte, err error)

// DurableRequestWaveResult is the exact authenticated shard observation and
// the ledger revision after the wave's continuation was installed.
type DurableRequestWaveResult struct {
	Observation []byte
	Revision    uint64
	// Head is the post-wave head, verified against the Advance CAS's state
	// digest, or read back when the wave had already advanced.
	Head DurableRequestLifecycleRow
}

type durableRequestWaveProposer interface {
	Propose(context.Context, ReplicatedRoute, []byte) (ReplicatedResult, error)
}

type durableRequestExecutionPinFencer interface {
	ValidateExecutionPinFence(
		context.Context,
		ReplicatedRoute,
		executionpin.LeaseCertificate,
		uint64,
	) (ReplicatedExecutionPinReadResult, error)
}

type durableRequestObservedWaveStager interface {
	StageObserved(context.Context, DurableRequestLedgerHome, requestledger.RequestKey, uint64, []byte, []byte, uint64, *DurableRequestPayloadObservation) (DurableRequestDynamicPayload, error)
}

type durableRequestWaveStager interface {
	Stage(context.Context, DurableRequestLedgerHome, requestledger.RequestKey, uint64, []byte, []byte, uint64) (DurableRequestDynamicPayload, error)
}

// DurableRequestLifecycleRunner drives one target at a time. Width is
// therefore bounded by bytes and the persisted uint64 wave ordinal, not by an
// aggregate target slice or a policy target cap.
type DurableRequestLifecycleRunner struct {
	ledger       DurableRequestLedger
	resolver     DurableRequestRouteResolver
	proposer     durableRequestWaveProposer
	pinFencer    durableRequestExecutionPinFencer
	pinAuthority serviceauthz.Authority
	payloads     durableRequestWaveStager
}

func NewDurableRequestLifecycleRunner(
	ledger DurableRequestLedger,
	resolver DurableRequestRouteResolver,
	executor *ReplicatedExecutor,
	pinAuthority serviceauthz.Authority,
) (*DurableRequestLifecycleRunner, error) {
	if ledger == nil || resolver == nil || executor == nil || !pinAuthority.Valid() {
		return nil, ErrDurableRequest
	}
	return &DurableRequestLifecycleRunner{
		ledger: ledger, resolver: resolver, proposer: executor, pinFencer: executor,
		pinAuthority: pinAuthority,
		payloads:     &DurableRequestDynamicPayloadStore{ledger: ledger},
	}, nil
}

func newDurableRequestLifecycleRunner(
	ledger DurableRequestLedger,
	resolver DurableRequestRouteResolver,
	proposer durableRequestWaveProposer,
	fencers ...durableRequestExecutionPinFencer,
) (*DurableRequestLifecycleRunner, error) {
	if ledger == nil || resolver == nil || proposer == nil {
		return nil, ErrDurableRequest
	}
	var fencer durableRequestExecutionPinFencer
	if len(fencers) > 1 {
		return nil, ErrDurableRequest
	}
	if len(fencers) == 1 {
		fencer = fencers[0]
	} else {
		fencer, _ = proposer.(durableRequestExecutionPinFencer)
	}
	if fencer == nil {
		return nil, ErrDurableRequest
	}
	return &DurableRequestLifecycleRunner{
		ledger: ledger, resolver: resolver, proposer: proposer, pinFencer: fencer,
		payloads: &DurableRequestDynamicPayloadStore{ledger: ledger},
	}, nil
}

// RunWave executes the complete durable lifetime of exactly one logical
// target wave:
//
//	pending work -> participant command -> continuation
//
// It first reopens all lifecycle rows, so invoking it after any ambiguous
// return resumes the exact persisted phase. Once Pending exists, neither route
// resolution nor command construction may replace its bytes.
func (runner *DurableRequestLifecycleRunner) RunWave(
	ctx context.Context,
	wave DurableRequestWave,
) (DurableRequestWaveResult, error) {
	if runner == nil || runner.ledger == nil || runner.resolver == nil ||
		runner.proposer == nil || runner.pinFencer == nil || ctx == nil {
		return DurableRequestWaveResult{}, ErrDurableRequest
	}
	keyDigest, err := validateDurableRequestWave(wave)
	if err != nil {
		return DurableRequestWaveResult{}, err
	}
	// One leader ReadIndex proof admits the complete persisted wave. Every
	// physical command additionally carries the pin digest/controller epoch and
	// is rejected locally by participant state if a takeover superseded it.
	if err = runner.fenceWaveSideEffect(ctx, &wave); err != nil {
		return DurableRequestWaveResult{}, err
	}
	return runner.runPinlessWave(ctx, wave, keyDigest)
}

// RunStagedWave admits one invocation before its payload staging writes. The
// admission is not a reusable token: every return/restart requires a new fence.
// No service authority is forwarded to staging or target proposals.
func (runner *DurableRequestLifecycleRunner) RunStagedWave(ctx context.Context, wave DurableRequestWave) (_ DurableRequestWaveResult, failure error) {
	stage := "validate"
	defer func() {
		if failure != nil {
			failure = fmt.Errorf("gateway: wave %d staging %s: %w", wave.Ordinal, stage, failure)
		}
	}()
	if runner == nil || runner.ledger == nil || runner.resolver == nil || runner.proposer == nil ||
		runner.pinFencer == nil || runner.payloads == nil || ctx == nil ||
		wave.Step != (requestledger.StepRef{}) || wave.Build != (requestledger.PayloadBuildRecord{}) ||
		len(wave.Target) == 0 || len(wave.Target) > requestledger.MaxTargetBytes ||
		len(wave.Command) == 0 || len(wave.Command) > replication.MaxCommandBytes {
		return DurableRequestWaveResult{}, ErrDurableRequest
	}
	// Validate immutable identity and bounded bytes before replicated writes.
	wave.Step.TargetLength, wave.Step.CommandLength = uint64(len(wave.Target)), uint64(len(wave.Command))
	wave.Step.TargetDigest = requestledger.Digest(sha256.Sum256(wave.Target))
	wave.Step.CommandDigest = requestledger.Digest(sha256.Sum256(wave.Command))
	keyDigest, err := validateDurableRequestWave(wave)
	if err != nil {
		return DurableRequestWaveResult{}, err
	}
	stage = "resolve"
	if _, err = runner.resolveWave(ctx, wave); err != nil {
		return DurableRequestWaveResult{}, err
	}
	stage = "execution fence"
	if err = runner.fenceWaveSideEffect(ctx, &wave); err != nil {
		return DurableRequestWaveResult{}, err
	}
	stage = "head"
	var headRow DurableRequestLifecycleRow
	if observed := wave.Observation; observed != nil && observed.Ordinal == wave.Ordinal &&
		observed.Head.Head.NextStepOrdinal == wave.Ordinal {
		headRow = observed.Head
	} else {
		headRow, err = runner.ledger.ReadRow(ctx, wave.Home, DurableRequestLifecycleRead{
			Key: wave.Key, Kind: replicatedstate.RequestLedgerReadHead, MinimumApplied: 1,
		})
		if err != nil || !headRow.Found || headRow.Kind != replicatedstate.RequestLedgerReadHead {
			return DurableRequestWaveResult{}, errors.Join(err, ErrDurableRequestConflict)
		}
	}
	if headRow.Head.NextStepOrdinal != wave.Ordinal {
		// The wave already advanced: its continuation holds the settled
		// observation, authenticated by the wave's own command.
		stage = "settled wave"
		if wave.Ordinal == ^uint64(0) || headRow.Head.NextStepOrdinal != wave.Ordinal+1 {
			return DurableRequestWaveResult{}, ErrDurableRequestConflict
		}
		if len(wave.prior) > 0 {
			return DurableRequestWaveResult{}, ErrDurableRequestConflict
		}
		return runner.runPinlessWave(ctx, wave, keyDigest)
	}
	if len(wave.prior) > 0 {
		return runner.runParticipantBatch(ctx, wave, keyDigest)
	}
	stage = "payload"
	var payload DurableRequestDynamicPayload
	if observed, ok := runner.payloads.(durableRequestObservedWaveStager); ok && wave.Observation != nil {
		payload, err = observed.StageObserved(ctx, wave.Home, wave.Key, wave.Ordinal, wave.Target, wave.Command, wave.CommandEpoch, wave.Observation)
	} else {
		payload, err = runner.payloads.Stage(ctx, wave.Home, wave.Key, wave.Ordinal, wave.Target, wave.Command, wave.CommandEpoch)
	}
	if err != nil {
		return DurableRequestWaveResult{}, err
	}
	if !bytes.Equal(payload.Target, wave.Target) ||
		!bytes.Equal(payload.Command, wave.Command) && !sameDurableRequestWaveIdentity(payload.Command, wave.Command) {
		return DurableRequestWaveResult{}, ErrDurableRequestPayloadMismatch
	}
	wave.Build, wave.Step, wave.Target, wave.Command = payload.Build, payload.Step, payload.Target, payload.Command
	if _, err = validateDurableRequestWave(wave); err != nil {
		return DurableRequestWaveResult{}, err
	}
	stage = "admitted work"
	return runner.runPinlessWave(ctx, wave, keyDigest)
}

func (runner *DurableRequestLifecycleRunner) openWaveRows(
	ctx context.Context,
	wave DurableRequestWave,
	keyDigest requestledger.Digest,
) (requestledger.HeadRecord, requestledger.PendingWaveRecord, uint64, error) {
	// The shipped RF3 ledger always serves the coherent wave cut. There is
	// no row-by-row fallback: a superseded wave is only recoverable from one
	// atomic read, and production never wires another ledger.
	reader, ok := runner.ledger.(durableRequestWaveCutReader)
	if !ok {
		return requestledger.HeadRecord{}, requestledger.PendingWaveRecord{}, 0, ErrDurableRequestConflict
	}
	var scratch [requestledger.MaxPendingWaveSteps]requestledger.StepRef
	cut, err := reader.ReadWaveCut(ctx, wave.Home, wave.Key, scratch[:])
	if err != nil || cut.Head.KeyDigest != keyDigest ||
		(cut.Pending.Revision != 0 && (cut.Pending.KeyDigest != keyDigest ||
			!slices.Equal(cut.Pending.Steps, wave.steps()))) {
		return requestledger.HeadRecord{}, requestledger.PendingWaveRecord{}, 0,
			errors.Join(err, ErrDurableRequestConflict)
	}
	if cut.Pending.Revision != 0 {
		cut.Pending.Steps = append([]requestledger.StepRef(nil), cut.Pending.Steps...)
	}
	return cut.Head, cut.Pending, cut.Applied, nil
}

func (runner *DurableRequestLifecycleRunner) resolveWave(
	ctx context.Context,
	wave DurableRequestWave,
) (ReplicatedRoute, error) {
	route, err := runner.resolver.ResolveDurableRequestTarget(ctx, wave.LogicalTarget)
	if err != nil {
		return ReplicatedRoute{}, err
	}
	if !durableRequestRouteMatchesTarget(route, wave.LogicalTarget) ||
		!commandMatchesRoute(wave.Command, route) {
		return ReplicatedRoute{}, ErrDurableRequestRouteMismatch
	}
	return route, nil
}

// sameDurableRequestWaveIdentity reports that a wave staged earlier and the
// same wave rebuilt now are one transaction step: the same command kind,
// transaction, role, operation and expected revision, and the same client
// identity. They may differ only in what the route contributed when each was
// built; the staged bytes then win.
func sameDurableRequestWaveIdentity(staged, rebuilt []byte) bool {
	left, leftErr := replication.OpenCommand(staged)
	right, rightErr := replication.OpenCommand(rebuilt)
	if leftErr != nil || rightErr != nil || left.Kind() != replication.CommandTransaction ||
		right.Kind() != replication.CommandTransaction ||
		left.ClientID != right.ClientID || left.ClientEpoch != right.ClientEpoch ||
		left.ClientSequence != right.ClientSequence || left.RetryHome != right.RetryHome ||
		!bytes.Equal(left.Tenant, right.Tenant) {
		return false
	}
	leftControl, leftErr := distributedtxn.OpenReplicatedCommand(left.TransactionBytes())
	rightControl, rightErr := distributedtxn.OpenReplicatedCommand(right.TransactionBytes())
	if leftErr != nil || rightErr != nil {
		return false
	}
	l, r := leftControl.Command(), rightControl.Command()
	if l.ID != r.ID || l.Role != r.Role || l.Operation != r.Operation ||
		l.ExpectedRevision != r.ExpectedRevision || l.ControllerEpoch != r.ControllerEpoch ||
		l.ExecutionPinDigest != r.ExecutionPinDigest {
		return false
	}
	if left.Fingerprint == right.Fingerprint {
		// The fingerprint leaves only the envelope fences out
		// (durableRequestWaveFingerprint): the waves differ in nothing else.
		return true
	}
	// Only a coordinator begin carries route-derived content in its body:
	// the manifest's route references. Everything else it carries, the
	// participant stage and every mutation, must be the same.
	return (l.Operation == distributedtxn.ReplicatedBeginPrepareCoordinator ||
		l.Operation == distributedtxn.ReplicatedBeginPrepareManifestCoordinator) &&
		l.PayloadKind == r.PayloadKind &&
		l.Target.CoordinatorGroup == r.Target.CoordinatorGroup &&
		l.Target.CoordinatorShardIncarnation == r.Target.CoordinatorShardIncarnation &&
		l.Target.CoordinatorAllocation == r.Target.CoordinatorAllocation &&
		l.Target.BucketBits == r.Target.BucketBits &&
		slices.Equal(l.Target.IntentScopes, r.Target.IntentScopes) &&
		l.Target.MutationDigest == r.Target.MutationDigest &&
		l.Target.TargetOrdinal == r.Target.TargetOrdinal &&
		sameRelationBatches(left, right)
}

// sameRelationBatches reports that two commands carry the same relation
// mutation batches, mutation for mutation.
func sameRelationBatches(left, right replication.CommandView) bool {
	if left.RelationCount() != right.RelationCount() || left.MutationCount() != right.MutationCount() {
		return false
	}
	leftBatches, rightBatches := left.RelationBatches(), right.RelationBatches()
	for leftBatches.Next() {
		if !rightBatches.Next() {
			return false
		}
		l, r := leftBatches.Batch(), rightBatches.Batch()
		if l.Relation != r.Relation || l.MutationCount() != r.MutationCount() {
			return false
		}
		leftMutations, rightMutations := l.Mutations(), r.Mutations()
		for leftMutations.Next() {
			if !rightMutations.Next() {
				return false
			}
			a, b := leftMutations.Mutation(), rightMutations.Mutation()
			if a.Kind != b.Kind || !hlc.EqualStatementTimes(a.Times, b.Times) || !bytes.Equal(a.Key, b.Key) || !bytes.Equal(a.Value, b.Value) ||
				a.ExpectedValueLength != b.ExpectedValueLength || a.ExpectedValueDigest != b.ExpectedValueDigest {
				return false
			}
		}
		if rightMutations.Next() {
			return false
		}
	}
	return !rightBatches.Next()
}

// resolvePersistedRoute resolves the live route of a wave whose bytes the
// ledger already holds and returns the bytes to propose on it: the sealed
// command itself, or the sealed command under the route's newer fences.
func (runner *DurableRequestLifecycleRunner) resolvePersistedRoute(
	ctx context.Context,
	wave DurableRequestWave,
	exact []byte,
) (ReplicatedRoute, []byte, error) {
	route, err := runner.resolver.ResolveDurableRequestTarget(ctx, wave.LogicalTarget)
	if err != nil {
		return ReplicatedRoute{}, nil, err
	}
	if !durableRequestRouteMatchesTarget(route, wave.LogicalTarget) {
		return ReplicatedRoute{}, nil, ErrDurableRequestRouteMismatch
	}
	proposal, err := durableRequestWaveProposal(exact, route)
	if err != nil {
		return ReplicatedRoute{}, nil, err
	}
	return route, proposal, nil
}

func durableRequestRouteMatchesTarget(
	route ReplicatedRoute,
	target DurableRequestLogicalTarget,
) bool {
	return validReplicatedRoute(route) && route.Distribution == target.Distribution &&
		route.Shard == target.Shard && route.Group == target.Group &&
		route.RangeIdentity == target.RangeIdentity &&
		route.LineageDigest == target.LineageDigest &&
		route.ForwardingRuleDigest == target.ForwardingRuleDigest &&
		route.Command.SchemaGeneration == target.SchemaGeneration &&
		route.Command.RelationManifestDigest == target.RelationManifestDigest
}

func (runner *DurableRequestLifecycleRunner) fenceWaveSideEffect(
	ctx context.Context,
	wave *DurableRequestWave,
) error {
	// The hidden pin belongs to the gateway service, not the data principal.
	// Scope delegation to this read: participant proposals retain the original
	// caller context, and no authority is derived from the supplied lease.
	if runner.pinAuthority.Valid() {
		var err error
		ctx, err = serviceauthz.WithAuthority(ctx, runner.pinAuthority)
		if err != nil {
			return err
		}
	}
	read, err := runner.pinFencer.ValidateExecutionPinFence(
		ctx, wave.ExecutionPinRoute, wave.ExecutionPinLease, wave.ExecutionPinLease.Applied,
	)
	var advanced *durableExecutionPinAdvancedError
	if errors.As(err, &advanced) && read.Found && wave.Renewed != nil {
		// The request's renewal driver moved the lease while this wave was
		// being built. When the pin now holds exactly the lease that renewal's
		// completion proof installed, for the same acquisition, controller and
		// epoch, the wave adopts it and this same read admits it: the commands
		// already carry that epoch, so nothing about them changes.
		if renewed, ok := wave.Renewed(wave.ExecutionPinLease); ok &&
			durableRequestPinRenewalOf(wave.ExecutionPinLease, renewed) &&
			executionpin.ValidateSideEffectFence(renewed, read.Record, read.Applied, read.CommitClock) == nil {
			wave.ExecutionPinLease = renewed
			err = nil
		}
	}
	if err != nil {
		return errors.Join(err, ErrDurableRequestConflict)
	}
	// Renew once half the term or less remains, before this side effect,
	// rather than let the lease lapse mid-request and force an epoch bump.
	if durableRequestPinNeedsRenewal(wave.ExecutionPinLease, read.CommitClock) {
		return errors.Join(&durableExecutionPinAdvancedError{}, ErrDurableRequestConflict)
	}
	return nil
}

// durableRequestPinRenewalOf reports whether renewed is a later lease of the
// same acquisition held by the same controller at the same epoch as current:
// a renewal, never a takeover.
func durableRequestPinRenewalOf(current, renewed executionpin.LeaseCertificate) bool {
	return current.Valid() && renewed.Valid() && renewed.PinID == current.PinID &&
		renewed.AcquireCertificateDigest == current.AcquireCertificateDigest &&
		renewed.Controller == current.Controller && renewed.ControllerEpoch == current.ControllerEpoch &&
		renewed.Revision > current.Revision
}

func validateDurableRequestWave(wave DurableRequestWave) (requestledger.Digest, error) {
	if !wave.Key.Valid() || wave.Home.Identity == (replication.Digest{}) ||
		wave.Identity.ID == ([16]byte{}) ||
		wave.Identity.RetryHome == (replication.RetryHome{}) || len(wave.Tenant) == 0 ||
		len(wave.Tenant) > replication.MaxIdentityBytes || wave.PinID == (requestledger.PinID{}) ||
		wave.CommandEpoch == 0 || wave.CommandEpoch > wave.ExecutionPinLease.ControllerEpoch ||
		!validReplicatedRoute(wave.ExecutionPinRoute) || !wave.ExecutionPinLease.Valid() ||
		(wave.Settle == nil && (wave.Transition == 0 || len(wave.Cursor) == 0)) ||
		(wave.Settle != nil && (wave.Transition != 0 || len(wave.Cursor) != 0)) ||
		len(wave.Target) == 0 || len(wave.Command) == 0 ||
		len(wave.Command) > replication.MaxCommandBytes ||
		uint64(len(wave.Target)) != wave.Step.TargetLength ||
		uint64(len(wave.Command)) != wave.Step.CommandLength ||
		requestledger.Digest(sha256.Sum256(wave.Target)) != wave.Step.TargetDigest ||
		requestledger.Digest(sha256.Sum256(wave.Command)) != wave.Step.CommandDigest {
		return requestledger.Digest{}, ErrDurableRequest
	}
	keyDigest, err := requestledger.KeyDigest(wave.Key)
	if err != nil {
		return requestledger.Digest{}, errors.Join(err, ErrDurableRequest)
	}
	home, err := requestledger.Home(wave.Key)
	if err != nil || home != wave.Home.Point {
		return requestledger.Digest{}, errors.Join(err, ErrDurableRequestConflict)
	}
	return keyDigest, nil
}

func validDurableRequestSettlement(command []byte, result ReplicatedResult) bool {
	view, err := replication.OpenCommand(command)
	if err != nil || result.Outcome.AppliedIndex == 0 || len(result.Completion) == 0 {
		return false
	}
	completion, err := replication.OpenCompletion(result.Completion)
	if err != nil {
		return false
	}
	return nativeCompletionMatches(view, completion)
}
