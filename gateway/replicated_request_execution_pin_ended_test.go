package gateway

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
)

// endedPinClient reads no pin and refuses every proposal at admission, as a
// ledger-home group does for an Acquire whose request is no longer Sealed.
type endedPinClient struct {
	route     ReplicatedRoute
	proposals int
}

func (c *endedPinClient) DoReplicated(_ context.Context, endpoint ReplicatedEndpoint, request *shardservice.ReplicatedRequest) (*shardservice.ReplicatedResponse, error) {
	state := shardservice.ReplicatedMemberState{Fence: shardservice.ReplicatedFence{Group: c.route.Group, AllocationGeneration: c.route.AllocationGeneration, Command: c.route.Command, MemberID: endpoint.Member, StoreID: endpoint.StoreID, NodeIncarnation: endpoint.NodeIncarnation, Term: 1}, LeaderID: endpoint.Member, Applied: 10, Commit: 10, CheckpointApplied: 1}
	switch request.Operation {
	case shardservice.ReplicatedProbe:
		return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedHandshake, HasState: true, State: state}, nil
	case shardservice.ReplicatedExecutionPinRead:
		value, err := shardservice.AppendReplicatedExecutionPinReadValue(nil, shardservice.ReplicatedExecutionPinReadValue{CommitClock: testPinClock(10)})
		return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedExecutionPinReadResult, HasState: true, State: state, ReadApplied: 10, Value: value}, err
	}
	c.proposals++
	return &shardservice.ReplicatedResponse{
		Kind: shardservice.ReplicatedRefusal, Refusal: shardservice.ReplicatedRefusalAdmissionBound,
		HasState: true, State: state,
	}, nil
}

// A request whose terminal entry deleted its pin, read as Sealed just
// before: the gateway finds no pin and proposes an Acquire, which the group
// refuses. A pin still absent after that refusal ends the drive with a
// conflict, after one proposal and with nothing pending, instead of
// acquiring again until the request's deadline.
func TestDurableRequestPinAcquireOfAnEndedRequestIsAConflict(t *testing.T) {
	execution := typedExecutionFixture(t)
	_, _, route := lifecycleRunnerFixture(t)
	execution, _ = bindTypedExecutionPin(t, execution, route)
	client := &endedPinClient{route: route}
	executor, err := NewReplicatedExecutor(client, 1, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	principal := serviceauthz.Authority{Node: [16]byte{7}, Generation: 1}
	session, err := NewNativeSession(NativeSessionOptions{Executor: executor, Route: route, Distribution: string(route.Distribution), Shard: string(route.Shard), Tenant: execution.Recipe.Tenant,
		ClientID: replication.ID128{3}, RetryHome: execution.Recipe.Identity.RetryHome, Resolver: BaseRelationResolver{Relation: 1}, ProposalCapability: serviceauthz.CapabilityExecutionPin, ScopedCoordination: true})
	if err != nil {
		t.Fatal(err)
	}
	session.phase, session.epoch, session.nextSequence = nativeSessionActive, 1, 2
	authority, err := NewNativeDurableRequestExecutionPinAuthority(executor, pendingPinSessionFactory{session: session, principal: principal})
	if err != nil {
		t.Fatal(err)
	}
	authority.now = func() int64 { return 10 }
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	_, _, lease, err := authority.AcquireOrRecover(ctx, execution)
	if !errors.Is(err, ErrDurableRequestConflict) || lease.Valid() || ctx.Err() != nil ||
		client.proposals != 1 || session.pending {
		t.Fatalf("acquire of an ended request: err=%v lease=%t proposals=%d pending=%t",
			err, lease.Valid(), client.proposals, session.pending)
	}
}
