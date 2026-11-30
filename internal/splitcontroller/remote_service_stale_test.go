package splitcontroller

import (
	"context"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/shardcontrol"
)

type witnessedRuntimeFunc func(context.Context, shardcontrol.Request, remoteStepPayload, Observation) error

func (fn witnessedRuntimeFunc) ObserveSplit(context.Context, OperationID, [32]byte, ShardActionTarget) (*Plan, Observation, error) {
	return nil, Observation{}, ErrRemoteExecution
}

func (fn witnessedRuntimeFunc) ExecuteSplitAction(context.Context, ShardActionTarget, *Plan, Observation, Action) error {
	return ErrRemoteExecution
}

func (fn witnessedRuntimeFunc) ExecuteWitnessedAction(
	ctx context.Context, request shardcontrol.Request, payload remoteStepPayload, observed Observation,
) error {
	return fn(ctx, request, payload, observed)
}

func TestStaleWitnessIsAJournaledConflict(t *testing.T) {
	plan, catalog, _, _ := testPlan(t)
	state := testSourceState(plan)
	state.ReplicaSetVersion = 1
	observed := Observation{Catalog: catalog, SourceState: state, SourceStatus: testLeaderStatus(state),
		SourceNode: rafttransport.NodeID{1}}
	request, err := appendRemoteStepRequest(nil, plan, observed, Action{Kind: ActionStartCapture})
	if err != nil {
		t.Fatal(err)
	}
	for _, check := range []struct {
		name string
		err  error
		code shardcontrol.ResultCode
	}{
		{"stale witness", errors.Join(ErrActionWitnessStale, ErrTopologyConflict), shardcontrol.ResultConflict},
		{"transient refusal", errors.New("1 active transaction(s)"), 0},
	} {
		service, err := NewRemoteActionService(witnessedRuntimeFunc(
			func(context.Context, shardcontrol.Request, remoteStepPayload, Observation) error { return check.err },
		))
		if err != nil {
			t.Fatal(err)
		}
		response, err := service.ExecuteAction(t.Context(), rafttransport.PeerIdentity{}, request)
		if check.code == 0 {
			// A refusal that may still succeed is never journaled as a result.
			if err == nil {
				t.Fatalf("%s answered %+v", check.name, response)
			}
			continue
		}
		if err != nil || response.Code != check.code || response.Operation != request.Operation ||
			response.Step != request.Step {
			t.Fatalf("%s response=%+v err=%v", check.name, response, err)
		}
	}
}
