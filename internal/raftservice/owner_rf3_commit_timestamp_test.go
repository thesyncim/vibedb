package raftservice_test

import (
	"context"
	"crypto/sha256"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
	"github.com/thesyncim/vibekit/histcheck"
)

// commitTimestampRecords reads one transaction's participant record on each
// data group, and the decision on whichever group coordinates it, through
// that group's current leader.
func commitTimestampRecords(
	t *testing.T, ctx context.Context, cluster *multiGroupTransactionRF3Cluster,
	removed map[int]bool, id distributedtxn.ID,
) (targets [multiGroupRF3Groups]replicatedstate.TransactionRecoveryRecord, decision hlc.Timestamp) {
	t.Helper()
	read := func(group int, kind replicatedstate.TransactionRecoveryReadKind) []replicatedstate.TransactionRecoveryRecord {
		leader := waitRF3Leader(t, ctx, cluster.owners[:], removed, cluster.groups[group].key)
		state := mustRF3State(t, ctx, cluster.owners[leader], cluster.groups[group].key)
		maxBytes := uint32(replicatedstate.TransactionRecoverySummaryBytes)
		if kind == replicatedstate.TransactionRecoveryLookupCoordinator {
			maxBytes += uint32(distributedtxn.MaxCoordinatorRecordBytes)
		}
		result, lease, err := cluster.owners[leader].ReadTransaction(ctx, raftservice.TransactionReadRequest{
			Fence: state.Fence(), Capability: serviceauthz.CapabilityTransactionRecovery,
			Read: replicatedstate.TransactionRecoveryReadRequest{
				Kind: kind, ID: id, MinimumApplied: state.Status.Applied, MaxRows: 1, MaxBytes: maxBytes,
			},
		})
		if err != nil {
			t.Fatalf("group %d read kind %d: %v", group, kind, err)
		}
		lease.Release()
		return result.Records
	}
	coordinators := 0
	for group := 0; group < multiGroupRF3Groups; group++ {
		records := read(group, replicatedstate.TransactionRecoveryLookupTarget)
		if len(records) != 1 {
			t.Fatalf("group %d holds %d participant records", group, len(records))
		}
		targets[group] = records[0]
		if coordinator := read(group, replicatedstate.TransactionRecoveryLookupCoordinator); len(coordinator) == 1 {
			coordinators++
			decision = coordinator[0].CommitTimestamp
		}
	}
	if coordinators != 1 {
		t.Fatalf("%d groups coordinate the transaction", coordinators)
	}
	return targets, decision
}

// assertClocksReach checks that every reachable replica of every data group
// has applied through its leader's cut and holds a commit clock at or above
// commit.
func assertClocksReach(
	t *testing.T, ctx context.Context, cluster *multiGroupTransactionRF3Cluster,
	removed map[int]bool, commit hlc.Timestamp,
) {
	t.Helper()
	for group := 0; group < multiGroupRF3Groups; group++ {
		leader := waitRF3Leader(t, ctx, cluster.owners[:], removed, cluster.groups[group].key)
		cut := mustRF3State(t, ctx, cluster.owners[leader], cluster.groups[group].key).Status.Applied
		waitRF3Applied(t, ctx, cluster.owners[:], removed, cluster.groups[group].key, cut)
		for member := 0; member < multiGroupRF3Voters; member++ {
			if removed[member] {
				continue
			}
			status := mustRF3State(t, ctx, cluster.owners[member], cluster.groups[group].key).Status
			if status.CommitClock.Less(commit) {
				t.Fatalf("group %d member %d commit clock %s below commit timestamp %s",
					group, member, status.CommitClock, commit)
			}
		}
	}
}

// TestTwoRealRF3GroupsCommitTransactionsAtOneTimestamp runs multi-group SQL
// writes through the ledger runner over two real RF3 data groups, one of
// whose members all stamp from a clock an hour behind.
//   - Both participants record the same commit timestamp, which the
//     coordinator group recorded with its decision and which is at least
//     both prepare timestamps; every replica's commit clock reaches it, the
//     lagging group's included, and the result reports it.
//   - It survives a leader change of the lagging group: the new leader's
//     replica holds the same record.
//   - A gateway lost right after its commit decision became durable is
//     replaced by another gateway, which commits the transaction at exactly
//     the decided timestamp.
//   - A gateway lost with its decision staged but never sent is replaced by
//     a gateway that rebuilds the decision from replicated prepare
//     timestamps alone: the rebuilt bytes match the staged ones, or the
//     ledger would refuse them, and the transaction commits.
//   - The client-observed history of all three writes, with their commit
//     timestamps and the groups they touched, passes vibekit/histcheck.
func TestTwoRealRF3GroupsCommitTransactionsAtOneTimestamp(t *testing.T) {
	cluster := newMultiGroupRF3Cluster(t, multiGroupRF3MaxGroups)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	behind := func() int64 { return time.Now().UnixNano() - int64(time.Hour) }
	for member := 0; member < multiGroupRF3Voters; member++ {
		cluster.groups[1].runtimes[member].BindEntryClock(hlc.NewClock(behind, 0))
	}
	for group := 0; group < cluster.groupCount; group++ {
		if err := cluster.owners[0].Campaign(ctx, cluster.groups[group].key); err != nil {
			t.Fatalf("campaign group %d: %v", group, err)
		}
		waitRF3Leader(t, ctx, cluster.owners[:], nil, cluster.groups[group].key)
	}
	fixture := multiGroupRF3DurableCatalog(t, cluster)
	// The leader change below moves every co-located group's leadership, so
	// both gateways retry a refused attempt instead of failing on the first.
	gatewayA := newMultiGroupRF3DurableGatewayWithAttempts(t, cluster, fixture.Snapshot, fixture.AckKey,
		serviceauthz.Authority{Node: [16]byte{0xa7}, Generation: 1}, 8)
	gatewayB := newMultiGroupRF3DurableGatewayWithAttempts(t, cluster, fixture.Snapshot, fixture.AckKey,
		serviceauthz.Authority{Node: [16]byte{0xb7}, Generation: 1}, 8)
	tenant := []byte("tenant")
	request := func(lane byte) (context.Context, requestledger.RequestKey) {
		key := requestledger.RequestKey{
			Scope:        requestledger.ScopeAuthenticated,
			TenantDigest: requestledger.Digest(sha256.Sum256(tenant)),
			Principal:    requestledger.PrincipalID{0xc7}, Request: requestledger.RequestID{lane},
			IssuerEpoch: 11, IssuerSequence: 1, IssuerLane: requestledger.IssuerLane{lane},
		}
		callerCtx := multiGroupRF3DurableCallerContext(t, ctx, key, cluster.route(0).Command.ActivePolicyGeneration)
		point, err := requestledger.Home(key)
		if err != nil {
			t.Fatal(err)
		}
		home, _, ok := gatewayA.topology.Lookup(point)
		if !ok {
			t.Fatal("request home is not routed")
		}
		highwater, err := requestledger.NewIssuerHighwater(key)
		if err != nil {
			t.Fatal(err)
		}
		opened, err := gatewayA.ledger.ApplyCAS(callerCtx, home, key, gateway.DurableRequestLifecycleCAS{
			Operation: requestledger.OperationOpenIssuerLane, Revision: 1, IssuerOpen: highwater,
		})
		if err != nil || opened.Ledger.ResultCode != replicatedstate.ResultApplied {
			t.Fatalf("open issuer lane %x: %+v %v", lane, opened, err)
		}
		waitRF3Applied(t, ctx, cluster.owners[:], nil, cluster.groups[multiGroupRF3LedgerGroup].key, opened.Applied)
		return callerCtx, key
	}
	queries := func(suffix string) []gateway.Query {
		return []gateway.Query{
			{SQL: `INSERT INTO orders_a VALUES (?)`, Class: gateway.ClassInteractive,
				Params: []shardservice.Param{shardservice.DocumentParam(`{"id":"ts-a-` + suffix + `","group":0}`)}},
			{SQL: `INSERT INTO orders_b VALUES (?)`, Class: gateway.ClassInteractive,
				Params: []shardservice.Param{shardservice.DocumentParam(`{"id":"ts-b-` + suffix + `","group":1}`)}},
		}
	}

	start := time.Now()
	now := func() int64 { return int64(time.Since(start)) + 1 }
	var history histcheck.History
	writeOp := func(suffix string) histcheck.Op {
		return histcheck.Op{
			ID: uint64(len(history.Ops)), Kind: histcheck.KindWrite, Invoke: now(),
			Groups: []string{"g0", "g1"},
			Writes: []histcheck.Mutation{
				{Key: "orders_a/ts-a-" + suffix, Value: suffix + "-a"},
				{Key: "orders_b/ts-b-" + suffix, Value: suffix + "-b"},
			},
		}
	}

	firstCtx, firstKey := request(0xe1)
	firstOp := writeOp("1")
	first, err := gatewayA.sql.Execute(firstCtx, firstKey, tenant, queries("1"))
	firstOp.Complete, firstOp.Outcome = now(), histcheck.OK
	if err != nil || first.Result == nil || first.Result.RowsAffected != multiGroupRF3Groups {
		gatewayA.client.logRecentSettlements(t)
		t.Fatalf("first transaction=%+v err=%v", first, err)
	}
	id := distributedtxn.ID(first.Result.TransactionID)
	targets, decision := commitTimestampRecords(t, ctx, cluster, nil, id)
	commit := targets[0].CommitTimestamp
	if commit.IsEmpty() || targets[1].CommitTimestamp != commit || decision != commit {
		t.Fatalf("participants committed at %s and %s, decision %s", targets[0].CommitTimestamp, targets[1].CommitTimestamp, decision)
	}
	for group, target := range targets {
		if target.PrepareTimestamp.IsEmpty() || commit.Less(target.PrepareTimestamp) {
			t.Fatalf("group %d prepared at %s above commit %s", group, target.PrepareTimestamp, commit)
		}
	}
	maxPrepare := targets[0].PrepareTimestamp
	if maxPrepare.Less(targets[1].PrepareTimestamp) {
		maxPrepare = targets[1].PrepareTimestamp
	}
	if commit != maxPrepare {
		t.Fatalf("commit %s, want the largest prepare %s", commit, maxPrepare)
	}
	firstOp.TS, firstOp.HasTS = histcheck.Timestamp{WallTime: commit.WallTime, Logical: commit.Logical}, true
	history.Ops = append(history.Ops, firstOp)
	if lag := commit.WallTime - targets[1].PrepareTimestamp.WallTime; lag < int64(30*time.Minute) {
		t.Fatalf("lagging group prepared at %s, only %s behind commit %s", targets[1].PrepareTimestamp, time.Duration(lag), commit)
	}
	outcome, found, err := gatewayB.sql.Replay(firstCtx, first.Key)
	if err != nil || !found || outcome.Result == nil {
		t.Fatalf("replay first=%+v found=%v err=%v", outcome, found, err)
	}
	assertClocksReach(t, ctx, cluster, nil, commit)

	// The lagging group's leader is cut off; its replacement serves the same
	// participant record and a clock at or above the commit.
	laggingLeader := waitRF3Leader(t, ctx, cluster.owners[:], nil, cluster.groups[1].key)
	cluster.network.isolate(laggingLeader)
	removed := map[int]bool{laggingLeader: true}
	if err := cluster.owners[(laggingLeader+1)%multiGroupRF3Voters].Campaign(ctx, cluster.groups[1].key); err != nil {
		t.Fatal(err)
	}
	waitRF3Leader(t, ctx, cluster.owners[:], removed, cluster.groups[1].key)
	afterChange, _ := commitTimestampRecords(t, ctx, cluster, removed, id)
	if afterChange[1].CommitTimestamp != commit || afterChange[1].PrepareTimestamp != targets[1].PrepareTimestamp {
		t.Fatalf("new leader's participant record %+v, want commit %s", afterChange[1], commit)
	}
	assertClocksReach(t, ctx, cluster, removed, commit)
	cluster.network.heal(laggingLeader)
	for group := 0; group < cluster.groupCount; group++ {
		leader := waitRF3Leader(t, ctx, cluster.owners[:], nil, cluster.groups[group].key)
		cut := mustRF3State(t, ctx, cluster.owners[leader], cluster.groups[group].key).Status.Applied
		waitRF3Applied(t, ctx, cluster.owners[:], nil, cluster.groups[group].key, cut)
	}

	// Gateway A is lost the moment its second decision commits. Gateway B
	// finishes the transaction from the durable decision.
	secondCtx, secondKey := request(0xe2)
	secondOp := writeOp("2")
	gatewayA.client.armLostAfterDecision()
	if _, err := gatewayA.sql.Execute(secondCtx, secondKey, tenant, queries("2")); err == nil {
		t.Fatal("gateway A finished a transaction it lost after the decision")
	}
	pending, decidedBeforeB := commitTimestampRecords(t, ctx, cluster, nil, secondTransaction(t, ctx, cluster))
	if decidedBeforeB.IsEmpty() || !pending[0].CommitTimestamp.IsEmpty() || !pending[1].CommitTimestamp.IsEmpty() {
		t.Fatalf("after losing gateway A: decision %s, participants %s and %s",
			decidedBeforeB, pending[0].CommitTimestamp, pending[1].CommitTimestamp)
	}
	resumed, err := gatewayB.sql.Execute(secondCtx, secondKey, tenant, queries("2"))
	secondOp.Complete, secondOp.Outcome = now(), histcheck.OK
	if err != nil || resumed.Result == nil || resumed.Result.RowsAffected != multiGroupRF3Groups {
		gatewayB.client.logRecentSettlements(t)
		t.Fatalf("gateway B resumed=%+v err=%v", resumed, err)
	}
	second, secondDecision := commitTimestampRecords(t, ctx, cluster, nil, distributedtxn.ID(resumed.Result.TransactionID))
	if secondDecision != decidedBeforeB || second[0].CommitTimestamp != secondDecision ||
		second[1].CommitTimestamp != secondDecision || !commit.Less(secondDecision) {
		t.Fatalf("resumed participants at %s and %s, decision %s, first commit %s",
			second[0].CommitTimestamp, second[1].CommitTimestamp, secondDecision, commit)
	}
	assertClocksReach(t, ctx, cluster, nil, secondDecision)
	secondOp.TS, secondOp.HasTS = histcheck.Timestamp{WallTime: secondDecision.WallTime, Logical: secondDecision.Logical}, true
	history.Ops = append(history.Ops, secondOp)

	// A fresh gateway A: the lost one stays disconnected.
	gatewayA = newMultiGroupRF3DurableGatewayWithAttempts(t, cluster, fixture.Snapshot, fixture.AckKey,
		serviceauthz.Authority{Node: [16]byte{0xa8}, Generation: 1}, 8)
	thirdCtx, thirdKey := request(0xe3)
	thirdOp := writeOp("3")
	gatewayA.client.armLostBeforeDecision()
	if _, err := gatewayA.sql.Execute(thirdCtx, thirdKey, tenant, queries("3")); err == nil {
		t.Fatal("gateway A finished a transaction it lost before the decision")
	}
	rebuilt, err := gatewayB.sql.Execute(thirdCtx, thirdKey, tenant, queries("3"))
	thirdOp.Complete, thirdOp.Outcome = now(), histcheck.OK
	if err != nil || rebuilt.Result == nil || rebuilt.Result.RowsAffected != multiGroupRF3Groups {
		gatewayB.client.logRecentSettlements(t)
		t.Fatalf("gateway B rebuilt=%+v err=%v", rebuilt, err)
	}
	third, thirdDecision := commitTimestampRecords(t, ctx, cluster, nil, distributedtxn.ID(rebuilt.Result.TransactionID))
	thirdMax := third[0].PrepareTimestamp
	if thirdMax.Less(third[1].PrepareTimestamp) {
		thirdMax = third[1].PrepareTimestamp
	}
	if thirdDecision != thirdMax || third[0].CommitTimestamp != thirdDecision ||
		third[1].CommitTimestamp != thirdDecision || !secondDecision.Less(thirdDecision) {
		t.Fatalf("rebuilt decision %s, participants %s and %s, largest prepare %s",
			thirdDecision, third[0].CommitTimestamp, third[1].CommitTimestamp, thirdMax)
	}
	thirdOp.TS, thirdOp.HasTS = histcheck.Timestamp{WallTime: thirdDecision.WallTime, Logical: thirdDecision.Logical}, true
	history.Ops = append(history.Ops, thirdOp)
	result, err := histcheck.CheckHistory(&history, histcheck.Options{})
	if err != nil || len(result.Violations) != 0 || len(result.Inconclusive) != 0 {
		t.Fatalf("history check result=%+v err=%v", result, err)
	}
}

// secondTransaction finds the one transaction other than first whose
// participant record the leader of group 0 holds: the coordinator scan lists
// active coordinators, and only the lost transaction is still active.
func secondTransaction(t *testing.T, ctx context.Context, cluster *multiGroupTransactionRF3Cluster) distributedtxn.ID {
	t.Helper()
	for group := 0; group < multiGroupRF3Groups; group++ {
		leader := waitRF3Leader(t, ctx, cluster.owners[:], nil, cluster.groups[group].key)
		state := mustRF3State(t, ctx, cluster.owners[leader], cluster.groups[group].key)
		result, lease, err := cluster.owners[leader].ReadTransaction(ctx, raftservice.TransactionReadRequest{
			Fence: state.Fence(), Capability: serviceauthz.CapabilityTransactionRecovery,
			Read: replicatedstate.TransactionRecoveryReadRequest{
				Kind: replicatedstate.TransactionRecoveryScanCoordinator, MinimumApplied: state.Status.Applied,
				MaxRows:  replicatedstate.MaxTransactionRecoveryScanRows,
				MaxBytes: uint32(replicatedstate.MaxTransactionRecoveryScanBytes),
			},
		})
		if err != nil {
			t.Fatalf("group %d coordinator scan: %v", group, err)
		}
		lease.Release()
		for _, record := range result.Records {
			if distributedtxn.CoordinatorState(record.State) == distributedtxn.CoordinatorCommitted {
				return record.ID
			}
		}
	}
	t.Fatal("no committed, unretired coordinator after losing gateway A")
	return distributedtxn.ID{}
}
