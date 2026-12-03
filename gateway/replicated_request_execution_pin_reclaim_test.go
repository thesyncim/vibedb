package gateway

import (
	"context"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
)

// reclaimingPinSessionFactory hands out one session, then replaces it once
// the authority reports it reclaimed.
type reclaimingPinSessionFactory struct {
	pendingPinSessionFactory
	fresh     *NativeSession
	reclaimed *NativeSession
	reopened  int
}

func (f *reclaimingPinSessionFactory) ReopenReclaimedExecutionPinSession(
	_ context.Context, _ DurableRequestTypedExecutionContext, _ ReplicatedRoute, session *NativeSession,
) (*NativeSession, error) {
	f.reopened++
	f.reclaimed = session
	return f.fresh, nil
}

// reclaimedPinClient refuses the first pin proposal as retry-retired, as the
// shard answers a command of a session the ledger-home group reclaimed, and
// shows this controller's recovered lease on every read after it.
type reclaimedPinClient struct {
	route     ReplicatedRoute
	foreign   executionpin.Record
	ours      executionpin.Record
	proposals []replication.CommandView
}

func (c *reclaimedPinClient) DoReplicated(_ context.Context, endpoint ReplicatedEndpoint, request *shardservice.ReplicatedRequest) (*shardservice.ReplicatedResponse, error) {
	applied, record := uint64(11), c.foreign
	if len(c.proposals) != 0 {
		applied, record = 12, c.ours
	}
	state := shardservice.ReplicatedMemberState{Fence: shardservice.ReplicatedFence{Group: c.route.Group, AllocationGeneration: c.route.AllocationGeneration, Command: c.route.Command, MemberID: endpoint.Member, StoreID: endpoint.StoreID, NodeIncarnation: endpoint.NodeIncarnation, Term: 1}, LeaderID: endpoint.Member, Applied: applied, Commit: applied, CheckpointApplied: 1}
	switch request.Operation {
	case shardservice.ReplicatedProbe:
		return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedHandshake, HasState: true, State: state}, nil
	case shardservice.ReplicatedExecutionPinRead:
		value, err := shardservice.AppendReplicatedExecutionPinReadValue(nil, shardservice.ReplicatedExecutionPinReadValue{Found: true, Record: record, CommitClock: testPinClock(applied)})
		return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedExecutionPinReadResult, HasState: true, State: state, ReadApplied: applied, Value: value}, err
	}
	command, err := replication.OpenCommand(request.Command)
	if err != nil {
		return nil, err
	}
	c.proposals = append(c.proposals, command)
	return &shardservice.ReplicatedResponse{
		Kind: shardservice.ReplicatedRefusal, Refusal: shardservice.ReplicatedRefusalRetryRetired,
		HasState: true, State: state, Outcome: raftserve.Outcome{Code: raftserve.OutcomeRetryRetired},
		RequestDigest: replicatedRequestDigest(request.Command),
	}, nil
}

// TestDurableRequestPinSessionReclaimedReopensAndContinues: a Recover proposed
// through a session the ledger-home group reclaimed is refused as
// retry-retired; the authority replaces the session once and continues from
// a fresh read instead of failing the request.
func TestDurableRequestPinSessionReclaimedReopensAndContinues(t *testing.T) {
	execution := typedExecutionFixture(t)
	_, _, route := lifecycleRunnerFixture(t)
	execution, _ = bindTypedExecutionPin(t, execution, route)
	binding, err := BuildDurableRequestExecutionPinBinding(execution)
	if err != nil {
		t.Fatal(err)
	}
	pin, err := executionpin.DerivePinID(binding)
	if err != nil {
		t.Fatal(err)
	}
	principal := serviceauthz.Authority{Node: [16]byte{7}, Generation: 1}
	foreignNode := executionpin.ID{8}
	acquire := executionpin.Command{Operation: executionpin.OperationAcquire, Binding: binding, PinID: pin,
		AuthorityNode: foreignNode, AuthorityGeneration: 1, NextController: foreignNode, NextControllerEpoch: 1,
		NextLeaseExpiry: 20}
	foreign := executionpin.Apply(executionpin.Record{}, false, acquire, 10, testPinClock(10), executionpin.Digest{1}, executionpin.Digest{2})
	foreignAcquire, _ := foreign.Record.AcquireCertificate()
	acquireDigest, err := executionpin.AcquireCertificateDigest(foreignAcquire)
	if err != nil {
		t.Fatal(err)
	}
	recover := executionpin.Command{Operation: executionpin.OperationRecover, Binding: binding, PinID: pin,
		AuthorityNode: executionpin.ID(principal.Node), AuthorityGeneration: 1,
		NextController: executionpin.ID(principal.Node), NextControllerEpoch: foreign.Record.ControllerEpoch + 1,
		NextLeaseExpiry:    20 + uint64(DurableRequestExecutionPinTerm),
		ExpectedController: foreign.Record.Controller, ExpectedControllerEpoch: foreign.Record.ControllerEpoch,
		ExpectedLeaseExpiry: foreign.Record.LeaseExpiry, ExpectedLeaseRevision: foreign.Record.LeaseRevision,
		AcquireCertificateDigest: acquireDigest}
	ours := executionpin.Apply(foreign.Record, true, recover, 12, testPinClock(20), executionpin.Digest{3}, executionpin.Digest{4})
	if ours.Reason != executionpin.ReasonApplied {
		t.Fatalf("invalid recovered pin fixture: %+v", ours)
	}
	client := &reclaimedPinClient{route: route, foreign: foreign.Record, ours: ours.Record}
	executor, err := NewReplicatedExecutor(client, 1, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	newSession := func(epoch uint64) *NativeSession {
		session, err := NewNativeSession(NativeSessionOptions{Executor: executor, Route: route, Distribution: string(route.Distribution), Shard: string(route.Shard), Tenant: execution.Recipe.Tenant,
			ClientID: replication.ID128{3}, RetryHome: execution.Recipe.Identity.RetryHome, Resolver: BaseRelationResolver{Relation: 1}, ProposalCapability: serviceauthz.CapabilityExecutionPin, ScopedCoordination: true})
		if err != nil {
			t.Fatal(err)
		}
		session.phase, session.epoch, session.nextSequence = nativeSessionActive, epoch, 2
		return session
	}
	reclaimed, fresh := newSession(1), newSession(9)
	factory := &reclaimingPinSessionFactory{
		pendingPinSessionFactory: pendingPinSessionFactory{session: reclaimed, principal: principal},
		fresh:                    fresh,
	}
	authority, err := NewNativeDurableRequestExecutionPinAuthority(executor, factory)
	if err != nil {
		t.Fatal(err)
	}
	authority.now = func() int64 { return 20 }
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	_, _, lease, err := authority.AcquireOrRecover(ctx, execution)
	if err != nil || !durableRequestPinControllerMatches(lease, principal) {
		t.Fatalf("after a reclaimed session: lease=%+v err=%v", lease, err)
	}
	if factory.reopened != 1 || factory.reclaimed != reclaimed || reclaimed.pending ||
		len(client.proposals) != 1 || client.proposals[0].ClientEpoch != 1 {
		t.Fatalf("reopened=%d reclaimed=%t pending=%t proposals=%d",
			factory.reopened, factory.reclaimed == reclaimed, reclaimed.pending, len(client.proposals))
	}
}
