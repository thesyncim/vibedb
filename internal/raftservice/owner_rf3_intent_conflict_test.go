package raftservice_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
	"github.com/thesyncim/vibejson"
)

type intentConflictRF3 struct {
	cluster *multiGroupTransactionRF3Cluster
	gateway multiGroupRF3DurableGateway
	tenant  []byte
}

func newIntentConflictRF3(t *testing.T, ctx context.Context) intentConflictRF3 {
	t.Helper()
	cluster := newMultiGroupRF3Cluster(t, multiGroupRF3MaxGroups)
	for group := 0; group < cluster.groupCount; group++ {
		if err := cluster.owners[0].Campaign(ctx, cluster.groups[group].key); err != nil {
			t.Fatalf("campaign group %d: %v", group, err)
		}
		if leader := waitRF3Leader(t, ctx, cluster.owners[:], nil, cluster.groups[group].key); leader != 0 {
			t.Fatalf("group %d leader=%d, want member 0", group, leader)
		}
	}
	fixture := multiGroupRF3DurableCatalog(t, cluster)
	principal := serviceauthz.Authority{Node: [16]byte{0xa7}, Generation: 1}
	return intentConflictRF3{
		cluster: cluster,
		gateway: newMultiGroupRF3DurableGateway(t, cluster, fixture.Snapshot, fixture.AckKey, principal),
		tenant:  []byte("tenant"),
	}
}

func (fixture intentConflictRF3) requestKey(lane byte, sequence uint64) requestledger.RequestKey {
	return requestledger.RequestKey{
		Scope:        requestledger.ScopeAuthenticated,
		TenantDigest: requestledger.Digest(sha256.Sum256(fixture.tenant)),
		Principal:    requestledger.PrincipalID{0xc7}, Request: requestledger.RequestID{lane, byte(sequence)},
		IssuerEpoch: 11, IssuerSequence: sequence, IssuerLane: requestledger.IssuerLane{lane},
	}
}

func (fixture intentConflictRF3) callerContext(t testing.TB, ctx context.Context, key requestledger.RequestKey) context.Context {
	t.Helper()
	return multiGroupRF3DurableCallerContext(t, ctx, key,
		fixture.cluster.route(0).Command.ActivePolicyGeneration)
}

func (fixture intentConflictRF3) openLane(t testing.TB, ctx context.Context, key requestledger.RequestKey) {
	t.Helper()
	point, err := requestledger.Home(key)
	if err != nil {
		t.Fatal(err)
	}
	home, _, ok := fixture.gateway.topology.Lookup(point)
	if !ok {
		t.Fatal("request home is outside the ledger topology")
	}
	highwater, err := requestledger.NewIssuerHighwater(key)
	if err != nil {
		t.Fatal(err)
	}
	opened, err := fixture.gateway.ledger.ApplyCAS(fixture.callerContext(t, ctx, key), home, key,
		gateway.DurableRequestLifecycleCAS{
			Operation: requestledger.OperationOpenIssuerLane, Revision: 1, IssuerOpen: highwater,
		})
	if err != nil || opened.Ledger.ResultCode != replicatedstate.ResultApplied {
		t.Fatalf("open issuer lane=%+v err=%v", opened, err)
	}
}

func (fixture intentConflictRF3) insertBoth(
	t testing.TB,
	ctx context.Context,
	key requestledger.RequestKey,
	a, b string,
) (gateway.DurableSQLRequestResult, error) {
	t.Helper()
	queries := []gateway.Query{
		{SQL: `INSERT INTO orders_a VALUES (?)`, Class: gateway.ClassInteractive,
			Params: []shardservice.Param{shardservice.DocumentParam(`{"id":"` + a + `","group":0}`)}},
		{SQL: `INSERT INTO orders_b VALUES (?)`, Class: gateway.ClassInteractive,
			Params: []shardservice.Param{shardservice.DocumentParam(`{"id":"` + b + `","group":1}`)}},
	}
	return fixture.gateway.sql.Execute(fixture.callerContext(t, ctx, key), key, fixture.tenant, queries)
}

// openRequests pages the ledger group's open-request index at its leader.
func (fixture intentConflictRF3) openRequests(t testing.TB, ctx context.Context) []requestledger.OpenRequest {
	t.Helper()
	cluster := fixture.cluster
	groupKey := cluster.groups[multiGroupRF3LedgerGroup].key
	leader := waitRF3Leader(t, ctx, cluster.owners[:], nil, groupKey)
	state := mustRF3State(t, ctx, cluster.owners[leader], groupKey)
	request := raftservice.OpenRequestScanRequest{
		Fence: state.Fence(), Capability: serviceauthz.CapabilityTransactionRecovery,
		RangeIdentity: requestledger.Digest(cluster.route(multiGroupRF3LedgerGroup).RangeIdentity),
		Limit:         replicatedstate.MaxOpenRequestScanRows, MinimumApplied: state.Status.Applied,
	}
	var open []requestledger.OpenRequest
	for {
		result, lease, err := cluster.owners[leader].ScanOpenRequests(ctx, request)
		if lease != nil {
			lease.Release()
		}
		if err != nil {
			t.Fatalf("scan open requests: %v", err)
		}
		open = append(open, result.Requests...)
		if result.Next == (requestledger.RequestKey{}) {
			return open
		}
		request.After = result.Next
	}
}

// pointIntent reports whether a group's leader refuses a point read of the
// SQL primary key because a transaction intent covers it, and whether the
// committed row exists.
func (fixture intentConflictRF3) pointIntent(
	t testing.TB,
	ctx context.Context,
	group int,
	identifier string,
) (intent bool, found bool) {
	t.Helper()
	cluster := fixture.cluster
	key, ok := orderedkey.AppendString(nil, []byte(identifier), orderedkey.Ascending)
	if !ok {
		t.Fatalf("encode key %q", identifier)
	}
	for {
		leader := waitRF3Leader(t, ctx, cluster.owners[:], nil, cluster.groups[group].key)
		state := mustRF3State(t, ctx, cluster.owners[leader], cluster.groups[group].key)
		row, lease, err := cluster.owners[leader].ReadPoint(ctx, raftservice.PointReadRequest{
			Fence: state.Fence(), Relation: 1, Key: key, MinimumApplied: state.Status.Applied,
			MaxValueBytes: replication.MaxMutationValueBytes,
		})
		if lease != nil {
			lease.Release()
		}
		switch {
		case errors.Is(err, raftmodel.ErrNotLeader) && ctx.Err() == nil:
			continue
		case errors.Is(err, replicatedstate.ErrTransactionIntentActive):
			return true, false
		case err != nil:
			t.Fatalf("group %d point read %q: %v", group, identifier, err)
		}
		return false, row.Found
	}
}

// plantIntent installs a fused prepared participant of an unrelated
// transaction over one group's SQL primary key, as a concurrent request that
// prepared first would. It returns the matching abort-release command.
func (fixture intentConflictRF3) plantIntent(
	t testing.TB,
	ctx context.Context,
	group int,
	identifier string,
	id distributedtxn.ID,
) []byte {
	t.Helper()
	cluster := fixture.cluster
	key, ok := orderedkey.AppendString(nil, []byte(identifier), orderedkey.Ascending)
	if !ok {
		t.Fatalf("encode key %q", identifier)
	}
	value, err := vibejson.AppendCanonicalize(nil, []byte(`{"id":"`+identifier+`","group":`+string(rune('0'+group))+`}`))
	if err != nil {
		t.Fatal(err)
	}
	batches := []replication.RelationMutationBatch{{Relation: 1, Mutations: []replication.Mutation{{
		Kind: replication.MutationPutAbsent, Key: key, Value: value,
	}}}}
	digest, err := replication.TransactionMutationDigest(batches)
	if err != nil {
		t.Fatal(err)
	}
	leader := waitRF3Leader(t, ctx, cluster.owners[:], nil, cluster.groups[group].key)
	base := cluster.groups[group].bases[leader]
	binding := base.Binding
	stage := distributedtxn.TransactionTargetStage{
		CoordinatorGroup:            distributedtxn.ID(binding.GroupID),
		CoordinatorShardIncarnation: distributedtxn.ID(binding.ShardIncarnation),
		CoordinatorAllocation:       binding.AllocationGeneration,
		BucketBits:                  8, IntentScopes: []distributedtxn.IntentScope{{Start: 0, End: 256}},
		MutationDigest: digest,
	}
	prepare := rf3TransactionCommand(t, base, distributedtxn.ReplicatedCommand{
		Role: distributedtxn.ReplicatedRoleTarget, Operation: distributedtxn.ReplicatedStagePrepareTarget,
		ID: id, PayloadKind: distributedtxn.ReplicatedPayloadTargetStage, Target: stage,
	}, batches)
	result, err := cluster.submit(ctx, group, leader, prepare, multiGroupRF3NoFault)
	if err != nil {
		t.Fatalf("plant intent: %v", err)
	}
	completion, err := replication.OpenCompletion(result.Completion)
	if err != nil || completion.ResultCode != replicatedstate.ResultApplied {
		t.Fatalf("plant intent completion=%+v err=%v", completion, err)
	}
	return rf3TransactionCommand(t, base, distributedtxn.ReplicatedCommand{
		Role: distributedtxn.ReplicatedRoleTarget, Operation: distributedtxn.ReplicatedAbortReleaseTarget,
		ID: id, ExpectedRevision: 2, PayloadKind: distributedtxn.ReplicatedPayloadNone,
	}, nil)
}

func (fixture intentConflictRF3) release(t testing.TB, ctx context.Context, group int, command []byte) {
	t.Helper()
	cluster := fixture.cluster
	leader := waitRF3Leader(t, ctx, cluster.owners[:], nil, cluster.groups[group].key)
	result, err := cluster.submit(ctx, group, leader, command, multiGroupRF3NoFault)
	if err != nil {
		t.Fatalf("release planted intent: %v", err)
	}
	completion, err := replication.OpenCompletion(result.Completion)
	if err != nil || completion.ResultCode != replicatedstate.ResultApplied {
		t.Fatalf("release planted intent completion=%+v err=%v", completion, err)
	}
}

// TestDurableSQLRF3ForeignIntentAtPrepareAbortsDefinitely runs over real RF3
// owners and the full durable SQL runner. Group 0 holds the coordinator (its
// fused manifest begin) and group 1 the remote participant. Whichever of them
// meets another transaction's intent records a durable rejected vote: the
// request reaches the aborted terminal in the same call, leaves the
// open-request index, and releases every intent it took. Nothing remains for
// the recovery driver. The other holder is untouched.
func TestDurableSQLRF3ForeignIntentAtPrepareAbortsDefinitely(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()
	fixture := newIntentConflictRF3(t, ctx)
	for plantedGroup, name := range []string{"coordinator begin", "participant prepare"} {
		key := fixture.requestKey(byte(0xe1+plantedGroup), 1)
		fixture.openLane(t, ctx, key)
		if open := fixture.openRequests(t, ctx); len(open) != 0 {
			t.Fatalf("%s: open requests before execution=%d", name, len(open))
		}
		identifiers := [2]string{"voted-a-" + name, "voted-b-" + name}
		planted := fixture.plantIntent(t, ctx, plantedGroup, identifiers[plantedGroup],
			distributedtxn.ID{0x5a, byte(plantedGroup + 1)})

		result, err := fixture.insertBoth(t, ctx, key, identifiers[0], identifiers[1])
		if !errors.Is(err, gateway.ErrDurableSQLAborted) || result.TerminalRevision == 0 {
			t.Fatalf("%s meeting a foreign intent result=%+v err=%v, want the aborted terminal", name, result, err)
		}
		if open := fixture.openRequests(t, ctx); len(open) != 0 {
			t.Fatalf("%s: open requests after the rejected vote=%+v", name, open)
		}
		other := 1 - plantedGroup
		if intent, found := fixture.pointIntent(t, ctx, other, identifiers[other]); intent || found {
			t.Fatalf("%s: aborted request left intent=%v row=%v", name, intent, found)
		}
		if intent, _ := fixture.pointIntent(t, ctx, plantedGroup, identifiers[plantedGroup]); !intent {
			t.Fatalf("%s: the rejected vote disturbed the other holder's intent", name)
		}
		fixture.release(t, ctx, plantedGroup, planted)
		if intent, found := fixture.pointIntent(t, ctx, plantedGroup, identifiers[plantedGroup]); intent || found {
			t.Fatalf("%s: planted intent after release intent=%v row=%v", name, intent, found)
		}
	}
}

// TestDurableSQLRF3CollidingRequestsCommitOneAbortOther races two durable SQL
// requests that span two RF3 groups and insert the same primary key on one of
// them. In every round exactly one commits; the other reaches a definite
// abort (or, if it read the winner's intent before admission, is never
// admitted). No request stays open and no intent survives. Requests that
// collide on keys of both groups may also both abort: a vote never waits, so
// crossing coordinators each meet the other's intent.
func TestDurableSQLRF3CollidingRequestsCommitOneAbortOther(t *testing.T) {
	rounds := 16
	if testing.Short() {
		rounds = 4
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(rounds)*60*time.Second+120*time.Second)
	defer cancel()
	fixture := newIntentConflictRF3(t, ctx)
	var aborted, notAdmitted int
	for round := 0; round < rounds; round++ {
		a := "collide-a-" + string(rune('a'+round))
		b := [2]string{"own-b-" + string(rune('a'+round)), "own-b-" + string(rune('A'+round))}
		keys := [2]requestledger.RequestKey{
			fixture.requestKey(byte(2*round+1), 1), fixture.requestKey(byte(2*round+2), 1),
		}
		for _, key := range keys {
			fixture.openLane(t, ctx, key)
		}
		var errs [2]error
		var wg sync.WaitGroup
		start := make(chan struct{})
		for index := range keys {
			wg.Add(1)
			go func(index int) {
				defer wg.Done()
				<-start
				// An unknown proposal outcome or a leaderless moment under load
				// is resumed by the caller's retry of the same request
				// identity, as a client does.
				for attempt := 0; attempt < 8; attempt++ {
					_, errs[index] = fixture.insertBoth(t, ctx, keys[index], a, b[index])
					if !errors.Is(errs[index], raftservice.ErrOutcomeUnknown) &&
						!errors.Is(errs[index], gateway.ErrReplicatedLeader) {
						return
					}
					time.Sleep(100 * time.Millisecond)
				}
			}(index)
		}
		close(start)
		wg.Wait()
		if err := ctx.Err(); err != nil {
			t.Fatalf("round %d exhausted the test deadline: %v", round, err)
		}
		for index, err := range errs {
			switch {
			case err == nil:
			case errors.Is(err, gateway.ErrDurableSQLAborted):
				aborted++
			case errors.Is(err, gateway.ErrReplicatedReadIntentActive) &&
				errors.Is(err, gateway.ErrDurableSQLNotAdmitted):
				notAdmitted++
			default:
				t.Fatalf("round %d request %d err=%v", round, index, err)
			}
		}
		if open := fixture.openRequests(t, ctx); len(open) != 0 {
			t.Fatalf("round %d open requests=%+v errs=%v", round, open, errs)
		}
		if intent, found := fixture.pointIntent(t, ctx, 0, a); intent || !found {
			t.Fatalf("round %d shared key intent=%v row=%v", round, intent, found)
		}
		committed := 0
		for index, identifier := range b {
			intent, found := fixture.pointIntent(t, ctx, 1, identifier)
			if intent {
				t.Fatalf("round %d request %d own key kept an intent", round, index)
			}
			if found != (errs[index] == nil) {
				t.Fatalf("round %d request %d row=%v err=%v", round, index, found, errs[index])
			}
			if found {
				committed++
			}
		}
		if committed != 1 {
			t.Fatalf("round %d committed=%d errs=%v", round, committed, errs)
		}
	}
	t.Logf("rounds=%d aborted=%d not-admitted=%d", rounds, aborted, notAdmitted)
}
