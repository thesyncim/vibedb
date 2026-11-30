package splitcontroller

import (
	"context"
	"errors"

	"github.com/thesyncim/vibedb/internal/rangesplit"
)

type RemoteChildStageExecutor interface {
	ExecuteRemoteChildStage(context.Context, *Plan, Observation, uint8) error
}

type SplitTailSinkResolver interface {
	ResolveSplitTailSinks(context.Context, *Plan, Observation) ([]rangesplit.TailSink, error)
}

// RetainedPruneProposerFactory opens the exact operation-scoped proposal
// session only after the gateway has supplied a verified cutover certificate.
// The returned release function must settle all transport and journal handles;
// it is invoked on every proposal outcome, including outcome-unknown errors.
type RetainedPruneProposerFactory interface {
	OpenRetainedPruneProposer(
		context.Context, *Plan, Observation,
	) (RetainedPruneProposer, func() error, error)
}

type CompositeShardActionExecutorOptions struct {
	Operation OperationID
	Actions   uint16

	Source         *LocalSourceActions
	Capture        SourceCaptureActivationProposer
	CaptureFactory SourceCaptureActivationProposerFactory
	Stage          RemoteChildStageExecutor
	TailSinks      SplitTailSinkResolver
	Seal           SourceSealProposer
	PruneSource    RetainedPruneAuthoritySource
	Prune          RetainedPruneProposer
	PruneFactory   RetainedPruneProposerFactory
	PruneLimits    rangesplit.RetainedPruneLimits
	// RetireFactory retires the source capture and settles the operation's
	// source topology sessions once the retained prune is complete. Both run
	// under the committed retained-prune action.
	RetireFactory SourceCaptureRetireProposerFactory

	Child     uint8
	Lifecycle *LocalChildLifecycle

	ArtifactChunkBytes int
	RecoverArtifacts   func(context.Context, *Plan, Observation) (bool, error)
}

// CompositeShardActionExecutor is one admitted operation's concrete data-plane
// dispatcher. It contains only manifest-owned local handles. Catalog publish,
// drain, waits, and completion are rejected because those remain gateway-local.
type CompositeShardActionExecutor struct {
	options CompositeShardActionExecutorOptions
}

func NewCompositeShardActionExecutor(
	options CompositeShardActionExecutorOptions,
) (*CompositeShardActionExecutor, error) {
	if options.Operation == (OperationID{}) || options.Actions == 0 ||
		options.Actions&^uint16((1<<uint(ActionComplete))-1) != 0 ||
		options.Actions&gatewayOnlySplitActionMask() != 0 {
		return nil, ErrRemoteExecution
	}
	if options.Actions&sourceSplitActionMask() != 0 {
		if options.Source == nil {
			return nil, ErrRemoteExecution
		}
		if options.Actions&actionBit(ActionStartCapture) != 0 &&
			(options.Capture == nil) == (options.CaptureFactory == nil) {
			return nil, ErrRemoteExecution
		}
		if options.Actions&actionBit(ActionBuildArtifacts) != 0 &&
			options.ArtifactChunkBytes <= 0 {
			return nil, ErrRemoteExecution
		}
		if options.Actions&actionBit(ActionCatchUpTail) != 0 && options.TailSinks == nil {
			return nil, ErrRemoteExecution
		}
		if options.Actions&actionBit(ActionSealSource) != 0 && options.Seal == nil {
			return nil, ErrRemoteExecution
		}
		if options.Actions&actionBit(ActionPruneRetained) != 0 &&
			((options.Prune == nil) == (options.PruneFactory == nil) || options.RetireFactory == nil) {
			return nil, ErrRemoteExecution
		}
	}
	if options.Actions&childSplitActionMask() != 0 {
		if options.Lifecycle == nil &&
			options.Actions&^actionBit(ActionStageChild) != 0 ||
			options.Actions&actionBit(ActionStageChild) != 0 && options.Stage == nil {
			return nil, ErrRemoteExecution
		}
	}
	return &CompositeShardActionExecutor{options: options}, nil
}

func (executor *CompositeShardActionExecutor) ExecuteSplitAction(
	ctx context.Context, plan *Plan, observed Observation, action Action,
) error {
	if executor == nil || ctx == nil || plan == nil ||
		plan.OperationID() != executor.options.Operation ||
		executor.options.Actions&actionBit(action.Kind) == 0 {
		return ErrRemoteExecution
	}
	want, err := Reconcile(plan, observed)
	if err != nil || want != action {
		return errors.Join(ErrRemoteExecution, err)
	}
	return executor.ExecuteAuthorizedSplitAction(ctx, plan, observed, action)
}

// ExecuteAuthorizedSplitAction consumes a gateway-issued action witness after
// the shard runtime has durably authenticated its admitted plan, predecessor
// digest, monotonic sequence, and exact target. It deliberately does not run a
// second global Reconcile: catalog/controller authority remains gateway-local.
// Every concrete primitive below still verifies its local durable fence.
func (executor *CompositeShardActionExecutor) ExecuteAuthorizedSplitAction(
	ctx context.Context, plan *Plan, observed Observation, action Action,
) error {
	if executor == nil || ctx == nil || plan == nil ||
		plan.OperationID() != executor.options.Operation ||
		executor.options.Actions&actionBit(action.Kind) == 0 {
		return ErrRemoteExecution
	}
	options := executor.options
	var err error
	switch action.Kind {
	case ActionStartCapture:
		active, activeErr := options.Source.CaptureActivated(plan)
		if activeErr != nil {
			return activeErr
		}
		if active {
			_, err := options.Source.ExecuteStartCapture(plan)
			return err
		}
		proposer := options.Capture
		release := func() error { return nil }
		if options.CaptureFactory != nil {
			var openErr error
			proposer, release, openErr = options.CaptureFactory.OpenSourceCaptureActivationProposer(
				ctx, plan, observed,
			)
			if openErr != nil || proposer == nil || release == nil {
				return errors.Join(ErrRemoteExecution, openErr)
			}
		}
		defer func() { _ = release() }()
		_, err = options.Source.ExecuteActivateCapture(
			ctx, plan, observed.SourceState, observed.SourceServing, proposer,
		)
		return err
	case ActionBuildArtifacts:
		if options.RecoverArtifacts != nil {
			recovering, err := options.RecoverArtifacts(ctx, plan, observed)
			if err != nil || recovering {
				return err
			}
		}
		if options.CaptureFactory != nil {
			if err := options.CaptureFactory.RetireSourceCaptureActivationSession(ctx, plan, observed); err != nil {
				return err
			}
		}
		capture, openErr := options.Source.ExecuteStartCapture(plan)
		if openErr != nil {
			return openErr
		}
		_, err = options.Source.ExecuteBuildArtifacts(plan, capture, options.ArtifactChunkBytes)
		return err
	case ActionStageChild:
		if action.Child != options.Child {
			return ErrRemoteExecution
		}
		return options.Stage.ExecuteRemoteChildStage(ctx, plan, observed, action.Child)
	case ActionCatchUpTail:
		if observed.Artifacts == nil {
			return ErrTopologyConflict
		}
		capture, openErr := options.Source.ExecuteStartCapture(plan)
		if openErr != nil {
			return openErr
		}
		sinks, sinkErr := options.TailSinks.ResolveSplitTailSinks(ctx, plan, observed)
		if sinkErr != nil {
			return sinkErr
		}
		_, _, err = options.Source.ExecuteCatchUpTail(plan, capture, *observed.Artifacts, sinks)
		return err
	case ActionSealSource:
		if observed.Tail == nil {
			return ErrTopologyConflict
		}
		return options.Source.ExecuteSealSource(
			ctx, plan, observed.SourceState, *observed.Tail, observed.SourceServing, options.Seal,
		)
	case ActionCertifyCutover:
		if observed.Tail == nil {
			return ErrTopologyConflict
		}
		capture, openErr := options.Source.ExecuteStartCapture(plan)
		if openErr != nil {
			return openErr
		}
		stages, stageErr := orderedSplitStages(plan, observed)
		if stageErr != nil {
			return stageErr
		}
		_, err = options.Source.ExecuteCertifyCutover(plan, capture, *observed.Tail, stages)
		return err
	case ActionActivateChild:
		if action.Child != options.Child || observed.Certificate == nil {
			return ErrTopologyConflict
		}
		return options.Lifecycle.ExecuteActivateChild(plan, *observed.Certificate)
	case ActionCreateChildWAL:
		if action.Child != options.Child || observed.Certificate == nil {
			return ErrTopologyConflict
		}
		return options.Lifecycle.ExecuteCreateChildWAL(plan, *observed.Certificate)
	case ActionAdoptChildRuntime:
		if action.Child != options.Child {
			return ErrTopologyConflict
		}
		return options.Lifecycle.ExecuteAdoptChildRuntime(ctx, plan)
	case ActionPruneRetained:
		step, stepErr := plan.retainedSourceStep(observed)
		if stepErr != nil {
			return stepErr
		}
		switch step {
		case retainedStepRetire:
			return options.Source.ExecuteRetireCapture(ctx, plan, observed,
				func(ctx context.Context) (SourceCaptureRetireProposer, func() error, error) {
					return options.RetireFactory.OpenSourceCaptureRetireProposer(ctx, plan, observed)
				})
		case retainedStepSettle:
			return options.RetireFactory.SettleSourceTopologySessions(ctx, plan, observed)
		case retainedStepPrune:
		default:
			return ErrRemoteExecution
		}
		if _, openErr := options.Source.ExecuteStartCapture(plan); openErr != nil {
			return openErr
		}
		proposer := options.Prune
		release := func() error { return nil }
		if options.PruneFactory != nil {
			var openErr error
			proposer, release, openErr = options.PruneFactory.OpenRetainedPruneProposer(ctx, plan, observed)
			if openErr != nil || proposer == nil || release == nil {
				return errors.Join(ErrRemoteExecution, openErr)
			}
		}
		defer func() { _ = release() }()
		return options.Source.ExecuteCertifiedPruneRetained(
			ctx, plan, observed, observed.SourceServing, proposer, options.PruneLimits,
		)
	default:
		return ErrRemoteExecution
	}
}

type AuthorizedShardActionExecutor interface {
	ExecuteAuthorizedSplitAction(context.Context, *Plan, Observation, Action) error
}

func orderedSplitStages(plan *Plan, observed Observation) ([]rangesplit.ChildStageCursor, error) {
	stages := make([]rangesplit.ChildStageCursor, 0, int(plan.childCount)-1)
	for child := uint8(0); child < plan.childCount; child++ {
		if child == plan.retained {
			continue
		}
		if observed.Stages[child] == nil {
			return nil, ErrTopologyConflict
		}
		stages = append(stages, *observed.Stages[child])
	}
	return stages, nil
}

func actionBit(kind ActionKind) uint16 {
	if kind < ActionAwaitSourceLeader || kind > ActionComplete {
		return 0
	}
	return 1 << uint(kind-1)
}

func sourceSplitActionMask() uint16 {
	return actionBit(ActionStartCapture) | actionBit(ActionBuildArtifacts) |
		actionBit(ActionCatchUpTail) | actionBit(ActionSealSource) |
		actionBit(ActionCertifyCutover) | actionBit(ActionPruneRetained)
}

// SourceSplitActionMask is the complete shard-local source capability set.
// Gateway-only publication and drain actions are deliberately excluded.
func SourceSplitActionMask() uint16 { return sourceSplitActionMask() }

func childSplitActionMask() uint16 {
	return actionBit(ActionStageChild) | actionBit(ActionActivateChild) |
		actionBit(ActionCreateChildWAL) | actionBit(ActionAdoptChildRuntime)
}

func gatewayOnlySplitActionMask() uint16 {
	return actionBit(ActionAwaitSourceLeader) | actionBit(ActionAwaitChildReady) |
		actionBit(ActionPublishCatalog) | actionBit(ActionAwaitCatalogDrain) |
		actionBit(ActionComplete)
}
