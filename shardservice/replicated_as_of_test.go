package shardservice

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

// TestReplicatedServerRF3FollowerAsOfHistoricalSnapshot proves that once a
// follower's before-image window is armed, a ReadStale SQL query at a closed
// historical cut T1 returns the exact state at T1 even after later writes at
// T2 > T1 update, insert, and delete rows on the cluster.
func TestReplicatedServerRF3FollowerAsOfHistoricalSnapshot(t *testing.T) {
	cluster := newRF3SQLTestCluster(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	group := cluster.group
	if err := cluster.owners[0].Campaign(ctx, group); err != nil {
		t.Fatal(err)
	}
	leader := waitRF3SQLClusterLeader(t, ctx, cluster.owners, group)
	waitRF3SQLClusterApplied(t, ctx, cluster.owners[:], group, 2)

	var follower int
	for m := 0; m < 3; m++ {
		if m != leader {
			follower = m
			break
		}
	}

	followerServer, err := NewReplicatedServer(cluster.owners[follower], DefaultReplicatedInFlightFrameBytes, 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	leaderServer, err := NewReplicatedServer(cluster.owners[leader], DefaultReplicatedInFlightFrameBytes, 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}

	leaderState, err := cluster.owners[leader].Probe(ctx, group)
	if err != nil {
		t.Fatal(err)
	}
	openCmd := rf3TestCommand(cluster.bases[leader], replication.CommandSessionOpen, 0, 1, nil)
	openCmd.NextDeadlineUnixNano = 2_000_000_000_000_000_000
	openBytes, err := replication.AppendCommand(nil, openCmd)
	if err != nil {
		t.Fatal(err)
	}
	openRes, err := cluster.owners[leader].Submit(ctx, leaderState.Fence(), openBytes)
	if err != nil {
		t.Fatalf("open session: %v", err)
	}
	openCompletion, err := replication.OpenCompletion(openRes.Completion)
	if err != nil {
		t.Fatalf("decode session open completion: %v", err)
	}
	sessionEpoch := openCompletion.ClientEpoch
	var nextSeq uint64 = 2

	submitMutation := func(kind replication.MutationKind, id, val string) uint64 {
		t.Helper()
		key, ok := orderedkey.AppendJSONString(nil, []byte(`"`+id+`"`), orderedkey.Ascending)
		if !ok {
			t.Fatal("encode key")
		}
		m := replication.Mutation{Kind: kind, Key: key}
		if kind == replication.MutationPut {
			m.Value = []byte(`{"id":"` + id + `","value":"` + val + `"}`)
		}
		cmd := rf3TestCommand(cluster.bases[leader], replication.CommandMutationBatch, sessionEpoch, nextSeq, []replication.Mutation{m})
		nextSeq++
		raw, err := replication.AppendCommand(nil, cmd)
		if err != nil {
			t.Fatal(err)
		}
		st, err := cluster.owners[leader].Probe(ctx, group)
		if err != nil {
			t.Fatal(err)
		}
		res, err := cluster.owners[leader].Submit(ctx, st.Fence(), raw)
		if err != nil {
			t.Fatalf("submit %s: %v", id, err)
		}
		return res.Outcome.AppliedIndex
	}

	// Commit initial row ("a") so the follower publishes a nonzero closed timestamp,
	// then arm the follower's before-image window via one strict AsOf probe.
	initApplied := submitMutation(replication.MutationPut, "a", "v1")
	waitRF3SQLClusterApplied(t, ctx, cluster.owners[:], group, initApplied)

	followerState, err := cluster.owners[follower].Probe(ctx, group)
	if err != nil {
		t.Fatal(err)
	}
	var armCut raftservice.LinearizableDataReadCut
	armErr := cluster.owners[follower].ReadFollowerDataInto(ctx, raftservice.FollowerDataReadRequest{
		Fence:      followerState.Fence(),
		Capability: serviceauthz.CapabilityDataRead,
		ReadCut:    followerState.Status.ClosedTimestamp,
		AsOf:       true,
	}, &armCut)
	if armErr == nil {
		_ = armCut.Close()
	} else {
		var unavail *replicatedstate.AsOfHistoryUnavailableError
		if !errors.As(armErr, &unavail) {
			t.Fatalf("arm follower AsOf: %v", armErr)
		}
	}

	// Establish historical state at T1 (after arming): a=v1, b=v1, c=v1.
	submitMutation(replication.MutationPut, "b", "v1")
	appliedT1 := submitMutation(replication.MutationPut, "c", "v1")
	waitRF3SQLClusterApplied(t, ctx, cluster.owners[:], group, appliedT1)

	stT1, err := cluster.owners[follower].Probe(ctx, group)
	if err != nil {
		t.Fatal(err)
	}
	t1 := stT1.Status.CommitClock
	if t1.IsEmpty() {
		t.Fatal("empty CommitClock at T1")
	}

	// Mutate rows strictly after T1: update b -> v2, delete c, insert d=v2.
	submitMutation(replication.MutationPut, "b", "v2")
	submitMutation(replication.MutationDelete, "c", "")
	appliedT2 := submitMutation(replication.MutationPut, "d", "v2")
	waitRF3SQLClusterApplied(t, ctx, cluster.owners[:], group, appliedT2)

	// Wait until the follower's closed timestamp covers T1.
	deadline := time.Now().Add(10 * time.Second)
	for {
		st, err := cluster.owners[follower].Probe(ctx, group)
		if err != nil {
			t.Fatal(err)
		}
		if !st.Status.ClosedTimestamp.Less(t1) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("follower closed timestamp %s did not reach T1=%s", st.Status.ClosedTimestamp, t1)
		}
		// Drive a no-op write or wait for closure tick to advance closed timestamp.
		time.Sleep(50 * time.Millisecond)
		submitMutation(replication.MutationPut, "e", "tick")
	}

	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 9
	querySQL := func(member int, srv *ReplicatedServer, sql string, policy ReadPolicy, cut hlc.Timestamp) [][]string {
		t.Helper()
		st, err := cluster.owners[member].Probe(ctx, group)
		if err != nil {
			t.Fatal(err)
		}
		inner := &ShardRequest{
			Authority:            authority,
			SQL:                  sql,
			Distribution:         distribution.DistributionName(st.Identity.Distribution),
			Shard:                distribution.ShardID(st.Identity.Shard),
			AllocationGeneration: distribution.ShardAllocationGeneration(st.Identity.AllocationGeneration),
			RoutingVersion:       distribution.RoutingVersion(st.Command.RoutingVersion),
			OwnershipEpoch:       distribution.OwnershipEpoch(st.Command.OwnershipEpoch),
			ReadPolicy:           policy,
			ReadCut:              cut,
			ExecutionMode:        ExecutionReadOnly,
			MaxRows:              50,
			MaxResultBytes:       MaxReplicatedSQLResultBytes,
		}
		req := &ReplicatedRequest{
			Operation:     ReplicatedQueryLeader,
			Authority:     authority,
			Capability:    serviceauthz.CapabilityDataRead,
			Fence:         replicatedWireState(st).Fence,
			MaxValueBytes: MaxReplicatedSQLResultBytes,
		}
		resp := srv.executeReplicatedAuthenticatedCallValidated(ctx, req, true, inner, true)
		if resp.readLease != nil {
			defer resp.readLease.Release()
		}
		if resp.Kind != ReplicatedQueryResult || resp.sqlResult == nil || resp.sqlResult.Kind != ResponseRows {
			t.Fatalf("query %q (policy=%v) = %+v (sql=%+v)", sql, policy, resp, resp.sqlResult)
		}
		out := make([][]string, resp.sqlResult.Rows.Len())
		for i, row := range JSONRows(&resp.sqlResult.Rows) {
			out[i] = make([]string, len(row))
			for j, cell := range row {
				out[i][j] = string(cell.Bytes)
			}
		}
		return out
	}

	// Historical follower read at T1 MUST see ONLY (a=v1, b=v1, c=v1) — NOT b=v2, NOT d, NOT e!
	histRows := querySQL(follower, followerServer, `SELECT id, value FROM docs ORDER BY id`, ReadStale, t1)
	wantHist := [][2]string{
		{`"a"`, `"v1"`},
		{`"b"`, `"v1"`},
		{`"c"`, `"v1"`},
	}
	if len(histRows) != len(wantHist) {
		t.Fatalf("AS OF T1 rows = %v, want %v", histRows, wantHist)
	}
	for i, w := range wantHist {
		if histRows[i][0] != w[0] || histRows[i][1] != w[1] {
			t.Fatalf("AS OF T1 row[%d] = %v, want %v", i, histRows[i], w)
		}
	}

	// Leader ReadStrong MUST see the latest state (b=v2, c deleted, d=v2 present).
	latestB := querySQL(leader, leaderServer, `SELECT value FROM docs WHERE id = 'b'`, ReadStrong, hlc.Timestamp{})
	if len(latestB) != 1 || latestB[0][0] != `"v2"` {
		t.Fatalf("latest b = %v, want v2", latestB)
	}
	latestC := querySQL(leader, leaderServer, `SELECT value FROM docs WHERE id = 'c'`, ReadStrong, hlc.Timestamp{})
	if len(latestC) != 0 {
		t.Fatalf("latest c = %v, want empty (deleted)", latestC)
	}
	latestD := querySQL(leader, leaderServer, `SELECT value FROM docs WHERE id = 'd'`, ReadStrong, hlc.Timestamp{})
	if len(latestD) != 1 || latestD[0][0] != `"v2"` {
		t.Fatalf("latest d = %v, want v2", latestD)
	}
}
