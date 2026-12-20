package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
)

// refusingDirectClient settles every direct single-target command with one
// fixed rejected vote, as the target's state machine does for a data refusal.
type refusingDirectClient struct {
	t         testing.TB
	route     ReplicatedRoute
	code      uint32
	applied   uint64
	proposals int
}

func (client *refusingDirectClient) DoReplicated(
	_ context.Context,
	endpoint ReplicatedEndpoint,
	request *shardservice.ReplicatedRequest,
) (*shardservice.ReplicatedResponse, error) {
	state := shardservice.ReplicatedMemberState{
		Fence: shardservice.ReplicatedFence{
			Group: client.route.Group, AllocationGeneration: client.route.AllocationGeneration,
			Command: client.route.Command, MemberID: endpoint.Member, StoreID: endpoint.StoreID,
			NodeIncarnation: endpoint.NodeIncarnation, Term: 1,
		},
		LeaderID: client.route.Replicas[0].Member,
		Commit:   client.applied, Applied: client.applied, CheckpointApplied: client.applied,
	}
	if request.Operation == shardservice.ReplicatedProbe {
		return &shardservice.ReplicatedResponse{
			Kind: shardservice.ReplicatedHandshake, HasState: true, State: state,
		}, nil
	}
	view, err := replication.OpenCommand(request.Command)
	if err != nil {
		return nil, err
	}
	control, err := distributedtxn.OpenReplicatedCommand(view.TransactionBytes())
	if err != nil || control.Operation != distributedtxn.ReplicatedApplySingleTarget {
		client.t.Fatalf("direct SQL command operation=%d err=%v", control.Operation, err)
	}
	client.proposals++
	client.applied++
	state.Commit, state.Applied, state.CheckpointApplied = client.applied, client.applied, client.applied
	var result [36]byte
	result[0] = byte(distributedtxn.ReplicatedRoleTarget)
	result[1] = byte(distributedtxn.ReplicatedApplySingleTarget)
	result[2] = 2 // control revision present; a rejected vote has no affected rows.
	binary.LittleEndian.PutUint64(result[8:16], control.ExpectedRevision)
	completion := bytes.Clone(appendNativeTransactionCompletion(client.t, view, client.code, result[:]).Bytes())
	return &shardservice.ReplicatedResponse{
		Kind: shardservice.ReplicatedCompletion, HasState: true, State: state,
		RequestDigest: replicatedRequestDigest(request.Command), Completion: completion,
		Outcome: raftserve.Outcome{
			Code: raftserve.OutcomeCompletion, AppliedIndex: client.applied,
			CompletionAppliedSequence: client.applied, CompletionBytes: len(completion),
		},
	}, nil
}

// A direct write the target refuses for its data settles as a definite abort
// that keeps the shard's reason: the pool must not retry it, and the client
// sees the violation's SQLSTATE instead of 40001. Before data refusals had
// their own codes every such write settled as ResultIndexConflict and was
// reported as a serialization failure.
func TestDirectSQLDataRefusalKeepsItsReasonToTheClient(t *testing.T) {
	snapshot, planner := replicatedSQLTransactionFixture(t, true)
	var replicas [ServingReplicaCount]ReplicatedEndpoint
	route, ok := snapshot.ResolveReplicatedRoute("data", "all", replicas[:0])
	if !ok {
		t.Fatal("missing direct SQL route")
	}
	for _, tc := range []struct {
		code  uint32
		state string
	}{
		{replicatedstate.ResultKeyExists, "23505"},
		{replicatedstate.ResultUniqueIndexViolation, "23505"},
		{replicatedstate.ResultNotNullViolation, "23502"},
		{replicatedstate.ResultTypeViolation, "23514"},
	} {
		client := &refusingDirectClient{t: t, route: route, code: tc.code, applied: 1}
		data, err := NewReplicatedExecutor(client, 3, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		topology := durableFaultTopology(t, durableFaultTargets(t))
		current := topology.Current()
		current.Generation = snapshot.Generation()
		if err = topology.Publish(*current); err != nil {
			t.Fatal(err)
		}
		service, err := newDurableRequestService(topology, new(typedServiceLedger), typedServiceRunnerStop{}, new(typedServicePinStop))
		if err != nil {
			t.Fatal(err)
		}
		executor, err := NewDurableSQLRequestExecutor(DurableSQLRequestExecutorOptions{
			Planner: planner, ReplicatedData: data, Requests: service,
			RecoveryLease: time.Second, PlanningLeaseSpan: 64, SingleTargetFastPath: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		tenant := []byte("direct-sql-tenant")
		requestKey := requestledger.RequestKey{
			Scope: requestledger.ScopeAuthenticated, Principal: requestledger.PrincipalID{0x41},
			Request: requestledger.RequestID{0x42}, TenantDigest: requestledger.Digest(sha256.Sum256(tenant)),
			IssuerEpoch: 7, IssuerLane: requestledger.IssuerLane{0x43}, IssuerSequence: 9,
		}
		ctx, err := serviceauthz.WithAuthority(t.Context(), serviceauthz.Authority{Node: [16]byte{7}, Generation: 1})
		if err != nil {
			t.Fatal(err)
		}
		_, err = executor.ExecuteMode(ctx, requestKey, tenant, []Query{{
			SQL: `INSERT INTO messages VALUES (?)`, Class: ClassInteractive,
			Params: []shardservice.Param{shardservice.DocumentParam(`{"id":"message-1","n":1}`)},
		}}, DurableSQLDirectOnly)
		code, typed := DurableSQLAbortResultCode(err)
		if !errors.Is(err, ErrDurableSQLAborted) || !typed || code != tc.code || client.proposals != 1 {
			t.Fatalf("code %d: err=%v typed=%t got=%d proposals=%d", tc.code, err, typed, code, client.proposals)
		}
		refusal := replicatedDataRefusal(err, snapshot, "messages")
		var diagnostic interface{ SQLState() string }
		if refusal == nil || !errors.As(refusal, &diagnostic) || diagnostic.SQLState() != tc.state ||
			!errors.Is(refusal, ErrDurableSQLAborted) {
			t.Fatalf("code %d: client error %v, want SQLSTATE %s settled as a durable abort", tc.code, refusal, tc.state)
		}
	}
	// A concurrency conflict is not a data refusal: it stays 40001.
	if replicatedDataRefusal(durableSQLAborted(replicatedstate.ResultIndexConflict), snapshot, "messages") != nil ||
		replicatedDataRefusal(durableSQLAborted(replicatedstate.ResultIntentBusy), snapshot, "messages") != nil {
		t.Fatal("a concurrency conflict was reported as a data refusal")
	}
}

// A coordinated request whose participant refuses its data reaches the same
// definite aborted terminal as a conflict, and the invocation that drove it
// reports the refusal instead of a bare abort.
func TestDurableRequestDistributedRunnerAbortsDataRefusalWithItsReason(t *testing.T) {
	execution := typedExecutionFixture(t)
	execution.Recipe.Contract.CommitFinalWaveCount, execution.Recipe.Contract.AbortFinalWaveCount = 8, 11
	commitCursor, abortCursor := []byte("terminal-commit"), []byte("terminal-abort")
	execution.Recipe.Contract.CommitTerminalStateDigest = replication.Digest(requestledger.NextStateDigest(execution.Recipe.Contract.CommitTransitionTag, commitCursor))
	execution.Recipe.Contract.AbortTerminalStateDigest = replication.Digest(requestledger.NextStateDigest(execution.Recipe.Contract.AbortTransitionTag, abortCursor))
	_, head, route := lifecycleRunnerFixture(t)
	execution, release := bindTypedExecutionPin(t, execution, route)
	head.NextStepOrdinal, head.Revision = 0, 1
	ledger := &distributedRunnerLedger{head: head}
	waves := &distributedRunnerWaves{ledger: ledger, prepareRefusal: replicatedstate.ResultNotNullViolation}
	terminal := &distributedRunnerTerminal{}
	authority := DurableRequestTerminalAuthority{CommitCursor: commitCursor, AbortCursor: abortCursor, AckToken: requestledger.AckToken{1}, Release: release}
	runner, err := newDurableRequestDistributedRunner(ledger, distributedRunnerResolver{base: route}, waves, distributedRunnerPayloads{}, terminal, distributedRunnerAuthority{value: authority})
	if err != nil {
		t.Fatal(err)
	}
	result, err := runner.RunTyped(context.Background(), execution)
	if err != nil {
		t.Fatal(err)
	}
	if terminal.plan.Outcome != requestledger.OutcomeAborted || terminal.plan.AffectedRowsValid ||
		ledger.head.NextStepOrdinal != 11 || result.AbortRefusal != replicatedstate.ResultNotNullViolation {
		t.Fatalf("terminal=%+v waves=%d refusal=%d", terminal.plan, ledger.head.NextStepOrdinal, result.AbortRefusal)
	}
	// The SQL executor turns the aborted outcome into the refusal the client
	// sees; a replayed outcome carries no refusal and stays a bare abort.
	outcome := DurableRequestOutcome{CatalogGeneration: 1, ShardsFanned: 2, TerminalRevision: 3,
		ResultDigest: replication.Digest{4}, AckToken: DurableRequestAckToken{5}, AbortRefusal: result.AbortRefusal}
	_, err = (&DurableSQLRequestExecutor{}).result(DurableRequestLedgerKey{}, outcome)
	if code, typed := DurableSQLAbortResultCode(err); !typed || code != replicatedstate.ResultNotNullViolation {
		t.Fatalf("client error %v, want the NOT NULL refusal", err)
	}
}

// The distributed request runner keeps a participant's data refusal through
// its progress cursor, so a request resumed before its decision still reports
// it with the aborted outcome.
func TestDurableDistributedStateCursorCarriesDataRefusal(t *testing.T) {
	var state durableDistributedState
	state.recordRefusal(replicatedstate.ResultNotNullViolation)
	state.recordRefusal(replicatedstate.ResultKeyExists)
	state.branch = durableDistributedAborted
	reopened, err := openDurableDistributedState(appendDurableDistributedState(nil, state))
	if err != nil || reopened != state || reopened.refusal != replicatedstate.ResultNotNullViolation || !reopened.conflict {
		t.Fatalf("reopened=%+v err=%v, want the first refusal", reopened, err)
	}
	raw := appendDurableDistributedState(nil, durableDistributedState{conflict: true})
	binary.LittleEndian.PutUint32(raw[10:14], replicatedstate.ResultIndexConflict)
	if _, err := openDurableDistributedState(raw); err == nil {
		t.Fatal("cursor accepted a conflict code as a data refusal")
	}
	// The fixed terminal cursors carry no refusal.
	if abort := appendDurableDistributedState(nil, durableDistributedState{branch: durableDistributedAborted}); !bytes.Equal(abort[10:14], make([]byte, 4)) {
		t.Fatal("abort cursor changed")
	}
}
