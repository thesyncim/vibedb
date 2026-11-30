package splitcontroller

import (
	"context"

	"github.com/thesyncim/vibedb/gateway"
)

type PlanAdmissionCoordinator interface {
	AdmitPlan(context.Context, *gateway.Snapshot, *Plan, PlanAdmission) error
}

type GatewaySplitActionExecutor interface {
	ExecuteGatewaySplitAction(context.Context, *Plan, Observation, Action) error
}

// ExecuteCoordinatedReplicatedStep keeps the authority split explicit. Pure
// waits settle without a network hop, catalog publication executes only in the
// gateway, and shard RPCs carry only fenced data-plane mutations.
func ExecuteCoordinatedReplicatedStep(
	ctx context.Context,
	journal ReplicatedOperationJournal,
	plan *Plan,
	view SourceView,
	router ShardControlRouter,
	gatewayExecutor GatewaySplitActionExecutor,
) (Decision, error) {
	if router == nil || gatewayExecutor == nil {
		return Decision{}, ErrRemoteExecution
	}
	observed := view.Observed
	return ExecuteReplicatedStep(ctx, journal, plan, view,
		func(ctx context.Context, action Action) error {
			if !coordinatedRemoteAction(action.Kind) {
				return nil
			}
			return routeRemoteActionWave(ctx, plan, observed, action, router, true)
		},
		func(ctx context.Context, operation OperationID, action Action) error {
			if operation != plan.OperationID() {
				return ErrReplicatedExecution
			}
			switch {
			case action.Kind == ActionPublishCatalog, action.Kind == ActionComplete:
				return gatewayExecutor.ExecuteGatewaySplitAction(ctx, plan, observed, action)
			case !coordinatedRemoteAction(action.Kind):
				return nil
			default:
				return executeRemoteActionWave(ctx, journal, plan, observed, action, router, true)
			}
		})
}

// coordinatedRemoteAction reports whether the gateway sends action to shards.
// Pure waits settle without a network hop and publication runs in the gateway.
func coordinatedRemoteAction(kind ActionKind) bool {
	switch kind {
	case ActionAwaitSourceLeader, ActionAwaitChildReady, ActionAwaitCatalogDrain,
		ActionPublishCatalog, ActionComplete:
		return false
	default:
		return true
	}
}
