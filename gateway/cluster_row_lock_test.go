package gateway

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

func waitForLiveShardLeader(t *testing.T, g *liveRF3ShardGroup, excludeMember uint64, minTerm uint64) (int, uint64) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		for m := 0; m < 3; m++ {
			if uint64(m+1) == excludeMember {
				continue
			}
			probeCtx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			st, err := g.owners[m].Probe(probeCtx, g.group)
			cancel()
			if err == nil && st.Status.LeaderID == uint64(m+1) && st.Status.Term >= minTerm {
				return m, st.Status.Term
			}
		}
		time.Sleep(30 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for shard %s leader (exclude=%d minTerm=%d)", g.shard, excludeMember, minTerm)
	return -1, 0
}

func TestClusterRowLockMultiGatewayForUpdateCommitAndRollback(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	_, _, gw2 := h.openGatewayStack(t)

	s1 := openSQLDiagnosticWireSession(t, h.server)
	s2 := openSQLDiagnosticWireSession(t, gw2)

	wireRequireOK(t, s1.query(t, fmt.Sprintf(
		`INSERT INTO messages (id, n) VALUES ('%s', 100), ('%s', 200)`, h.leftKey, h.rightKey)), 'I')

	// 1. s1 locks leftKey FOR UPDATE on gateway 1.
	wireRequireOK(t, s1.query(t, `BEGIN`), 'T')
	rows := wireRows(t, s1.query(t, fmt.Sprintf(`SELECT id, n FROM messages WHERE id = '%s' FOR UPDATE`, h.leftKey)))
	if len(rows) != 1 || rows[0][1] != "100" {
		t.Fatalf("s1 FOR UPDATE = %v, want [[%s 100]]", rows, h.leftKey)
	}

	// Non-locking SELECT on gateway 2 must NOT block!
	rows = wireRows(t, s2.query(t, fmt.Sprintf(`SELECT id, n FROM messages WHERE id = '%s'`, h.leftKey)))
	if len(rows) != 1 || rows[0][1] != "100" {
		t.Fatalf("non-locking SELECT on gw2 = %v, want [[%s 100]]", rows, h.leftKey)
	}

	// 2. s2 on gateway 2 blocks on FOR UPDATE while s1 holds lock.
	wireRequireOK(t, s2.query(t, `BEGIN`), 'T')
	type lockOutcome struct {
		rows [][]string
	}
	s2Done := make(chan lockOutcome, 1)
	go func() {
		r := wireRows(t, s2.query(t, fmt.Sprintf(`SELECT id, n FROM messages WHERE id = '%s' FOR UPDATE`, h.leftKey)))
		s2Done <- lockOutcome{rows: r}
	}()

	select {
	case out := <-s2Done:
		t.Fatalf("s2 FOR UPDATE returned early while s1 held lock: %v", out.rows)
	case <-time.After(80 * time.Millisecond):
	}

	// s1 updates leftKey to 150 and commits -> s2 wakes up and observes fresh committed 150 (READ COMMITTED re-eval).
	wireRequireOK(t, s1.query(t, fmt.Sprintf(`UPDATE messages SET n = 150 WHERE id = '%s'`, h.leftKey)), 'T')
	wireRequireOK(t, s1.query(t, `COMMIT`), 'I')

	select {
	case out := <-s2Done:
		if len(out.rows) != 1 || out.rows[0][1] != "150" {
			t.Fatalf("s2 FOR UPDATE after s1 COMMIT = %v, want [[%s 150]]", out.rows, h.leftKey)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for s2 FOR UPDATE to wake after s1 COMMIT")
	}

	wireRequireOK(t, s2.query(t, fmt.Sprintf(`UPDATE messages SET n = 160 WHERE id = '%s'`, h.leftKey)), 'T')
	wireRequireOK(t, s2.query(t, `COMMIT`), 'I')

	rows = wireRows(t, s1.query(t, fmt.Sprintf(`SELECT n FROM messages WHERE id = '%s'`, h.leftKey)))
	if len(rows) != 1 || rows[0][0] != "160" {
		t.Fatalf("final leftKey value = %v, want [[160]]", rows)
	}

	// 3. ROLLBACK also releases locks immediately and leaves original value visible.
	wireRequireOK(t, s1.query(t, `BEGIN`), 'T')
	_ = wireRows(t, s1.query(t, fmt.Sprintf(`SELECT id, n FROM messages WHERE id = '%s' FOR UPDATE`, h.rightKey)))
	wireRequireOK(t, s1.query(t, fmt.Sprintf(`UPDATE messages SET n = 999 WHERE id = '%s'`, h.rightKey)), 'T')

	wireRequireOK(t, s2.query(t, `BEGIN`), 'T')
	s2RollbackDone := make(chan lockOutcome, 1)
	go func() {
		r := wireRows(t, s2.query(t, fmt.Sprintf(`SELECT id, n FROM messages WHERE id = '%s' FOR UPDATE`, h.rightKey)))
		s2RollbackDone <- lockOutcome{rows: r}
	}()
	select {
	case out := <-s2RollbackDone:
		t.Fatalf("s2 FOR UPDATE returned early before s1 ROLLBACK: %v", out.rows)
	case <-time.After(80 * time.Millisecond):
	}
	wireRequireOK(t, s1.query(t, `ROLLBACK`), 'I')
	select {
	case out := <-s2RollbackDone:
		if len(out.rows) != 1 || out.rows[0][1] != "200" {
			t.Fatalf("s2 FOR UPDATE after s1 ROLLBACK = %v, want [[%s 200]]", out.rows, h.rightKey)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for s2 FOR UPDATE to wake after s1 ROLLBACK")
	}
	wireRequireOK(t, s2.query(t, `COMMIT`), 'I')
}

func TestClusterRowLockForShareAndReadOnly(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	_, _, gw2 := h.openGatewayStack(t)

	s1 := openSQLDiagnosticWireSession(t, h.server)
	s2 := openSQLDiagnosticWireSession(t, gw2)
	s3 := openSQLDiagnosticWireSession(t, gw2)

	wireRequireOK(t, s1.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 10)`, h.leftKey)), 'I')

	// Two concurrent FOR SHARE readers across different gateways succeed simultaneously.
	wireRequireOK(t, s1.query(t, `BEGIN READ ONLY`), 'T')
	// Exclusive FOR UPDATE inside READ ONLY transaction must fail with 25006.
	msgs := s1.query(t, fmt.Sprintf(`SELECT id FROM messages WHERE id = '%s' FOR UPDATE`, h.leftKey))
	if got := wireErrorSQLState(t, msgs); got != "25006" {
		t.Fatalf("FOR UPDATE in READ ONLY tx SQLSTATE = %s, want 25006", got)
	}
	wireRequireOK(t, s1.query(t, `ROLLBACK`), 'I')

	// FOR SHARE IS allowed inside READ ONLY transaction!
	wireRequireOK(t, s1.query(t, `BEGIN READ ONLY`), 'T')
	rows := wireRows(t, s1.query(t, fmt.Sprintf(`SELECT id, n FROM messages WHERE id = '%s' FOR SHARE`, h.leftKey)))
	if len(rows) != 1 || rows[0][0] != strconv.Quote(h.leftKey) {
		t.Fatalf("s1 FOR SHARE in READ ONLY = %v", rows)
	}

	wireRequireOK(t, s2.query(t, `BEGIN`), 'T')
	rows = wireRows(t, s2.query(t, fmt.Sprintf(`SELECT id, n FROM messages WHERE id = '%s' FOR SHARE`, h.leftKey)))
	if len(rows) != 1 || rows[0][0] != strconv.Quote(h.leftKey) {
		t.Fatalf("s2 concurrent FOR SHARE = %v", rows)
	}

	// Writer (s3) FOR UPDATE NOWAIT must fail with 55P03 while either reader holds FOR SHARE.
	msgs = s3.query(t, fmt.Sprintf(`SELECT id FROM messages WHERE id = '%s' FOR UPDATE NOWAIT`, h.leftKey))
	if got := wireErrorSQLState(t, msgs); got != "55P03" {
		t.Fatalf("s3 FOR UPDATE NOWAIT while s1+s2 hold FOR SHARE SQLSTATE = %s, want 55P03", got)
	}

	// Release s1 -> s2 still holds FOR SHARE -> s3 STILL blocked (55P03).
	wireRequireOK(t, s1.query(t, `COMMIT`), 'I')
	msgs = s3.query(t, fmt.Sprintf(`SELECT id FROM messages WHERE id = '%s' FOR UPDATE NOWAIT`, h.leftKey))
	if got := wireErrorSQLState(t, msgs); got != "55P03" {
		t.Fatalf("s3 FOR UPDATE NOWAIT while s2 holds FOR SHARE SQLSTATE = %s, want 55P03", got)
	}

	// Release s2 -> s3 acquires FOR UPDATE NOWAIT cleanly!
	wireRequireOK(t, s2.query(t, `COMMIT`), 'I')
	rows = wireRows(t, s3.query(t, fmt.Sprintf(`SELECT id FROM messages WHERE id = '%s' FOR UPDATE NOWAIT`, h.leftKey)))
	if len(rows) != 1 || rows[0][0] != strconv.Quote(h.leftKey) {
		t.Fatalf("s3 FOR UPDATE NOWAIT after all readers committed = %v", rows)
	}
}

func TestClusterRowLockSkipLockedJobQueueAndOfTables(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	_, _, gw2 := h.openGatewayStack(t)

	w1 := openSQLDiagnosticWireSession(t, h.server)
	w2 := openSQLDiagnosticWireSession(t, gw2)
	w3 := openSQLDiagnosticWireSession(t, gw2)

	allKeys := []string{h.leftKey, h.leftKey2, h.rightKey, h.rightKey2}
	slices.Sort(allKeys)
	wireRequireOK(t, w1.query(t, fmt.Sprintf(
		`INSERT INTO messages (id, n) VALUES ('%s', 1), ('%s', 2), ('%s', 3), ('%s', 4)`,
		allKeys[0], allKeys[1], allKeys[2], allKeys[3])), 'I')

	// Worker 1 claims first 2 jobs in ORDER BY id LIMIT 2 FOR UPDATE OF m SKIP LOCKED.
	wireRequireOK(t, w1.query(t, `BEGIN`), 'T')
	r1 := wireRows(t, w1.query(t, `SELECT m.id FROM messages m ORDER BY m.id LIMIT 2 FOR UPDATE OF m SKIP LOCKED`))
	if len(r1) != 2 || r1[0][0] != strconv.Quote(allKeys[0]) || r1[1][0] != strconv.Quote(allKeys[1]) {
		t.Fatalf("worker 1 claimed = %v, want [%q %q]", r1, allKeys[0], allKeys[1])
	}

	// Worker 2 skips worker 1's 2 locked jobs and claims the next 2 disjoint jobs!
	wireRequireOK(t, w2.query(t, `BEGIN`), 'T')
	r2 := wireRows(t, w2.query(t, `SELECT id FROM messages ORDER BY id LIMIT 2 FOR UPDATE SKIP LOCKED`))
	if len(r2) != 2 || r2[0][0] != strconv.Quote(allKeys[2]) || r2[1][0] != strconv.Quote(allKeys[3]) {
		t.Fatalf("worker 2 claimed = %v, want [%q %q]", r2, allKeys[2], allKeys[3])
	}

	// Worker 3 sees 0 unlocked jobs.
	r3 := wireRows(t, w3.query(t, `SELECT id FROM messages ORDER BY id LIMIT 2 FOR UPDATE SKIP LOCKED`))
	if len(r3) != 0 {
		t.Fatalf("worker 3 claimed = %v, want 0 rows", r3)
	}

	// Worker 1 commits -> worker 3 claims worker 1's 2 jobs.
	wireRequireOK(t, w1.query(t, `COMMIT`), 'I')
	r3 = wireRows(t, w3.query(t, `SELECT id FROM messages ORDER BY id LIMIT 2 FOR UPDATE SKIP LOCKED`))
	if len(r3) != 2 || r3[0][0] != strconv.Quote(allKeys[0]) || r3[1][0] != strconv.Quote(allKeys[1]) {
		t.Fatalf("worker 3 after w1 commit = %v, want [%q %q]", r3, allKeys[0], allKeys[1])
	}
	wireRequireOK(t, w2.query(t, `COMMIT`), 'I')
}

func TestClusterRowLockSavepointReleaseAndLockTimeout(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	_, _, gw2 := h.openGatewayStack(t)

	s1 := openSQLDiagnosticWireSession(t, h.server)
	s2 := openSQLDiagnosticWireSession(t, gw2)

	wireRequireOK(t, s1.query(t, fmt.Sprintf(
		`INSERT INTO messages (id, n) VALUES ('%s', 1), ('%s', 2)`, h.leftKey, h.rightKey)), 'I')

	// s1 locks leftKey, sets SAVEPOINT sp1, locks rightKey.
	wireRequireOK(t, s1.query(t, `BEGIN`), 'T')
	_ = wireRows(t, s1.query(t, fmt.Sprintf(`SELECT id FROM messages WHERE id = '%s' FOR UPDATE`, h.leftKey)))
	wireRequireOK(t, s1.query(t, `SAVEPOINT sp1`), 'T')
	_ = wireRows(t, s1.query(t, fmt.Sprintf(`SELECT id FROM messages WHERE id = '%s' FOR UPDATE`, h.rightKey)))

	// Both keys reject s2 NOWAIT with 55P03.
	if got := wireErrorSQLState(t, s2.query(t, fmt.Sprintf(`SELECT id FROM messages WHERE id = '%s' FOR UPDATE NOWAIT`, h.leftKey))); got != "55P03" {
		t.Fatalf("leftKey NOWAIT before rollback-to = %s, want 55P03", got)
	}
	if got := wireErrorSQLState(t, s2.query(t, fmt.Sprintf(`SELECT id FROM messages WHERE id = '%s' FOR UPDATE NOWAIT`, h.rightKey))); got != "55P03" {
		t.Fatalf("rightKey NOWAIT before rollback-to = %s, want 55P03", got)
	}

	// ROLLBACK TO SAVEPOINT sp1 releases rightKey while preserving leftKey lock!
	wireRequireOK(t, s1.query(t, `ROLLBACK TO SAVEPOINT sp1`), 'T')
	rows := wireRows(t, s2.query(t, fmt.Sprintf(`SELECT id FROM messages WHERE id = '%s' FOR UPDATE NOWAIT`, h.rightKey)))
	if len(rows) != 1 || rows[0][0] != strconv.Quote(h.rightKey) {
		t.Fatalf("rightKey should be unlocked after ROLLBACK TO sp1, got %v", rows)
	}
	if got := wireErrorSQLState(t, s2.query(t, fmt.Sprintf(`SELECT id FROM messages WHERE id = '%s' FOR UPDATE NOWAIT`, h.leftKey))); got != "55P03" {
		t.Fatalf("leftKey should stay locked after ROLLBACK TO sp1, SQLSTATE = %s, want 55P03", got)
	}

	// SET lock_timeout = '120ms' bounds blocking FOR UPDATE and returns 55P03.
	wireRequireOK(t, s2.query(t, `SET lock_timeout = '120ms'`), 'I')
	start := time.Now()
	msgs := s2.query(t, fmt.Sprintf(`SELECT id FROM messages WHERE id = '%s' FOR UPDATE`, h.leftKey))
	elapsed := time.Since(start)
	if got := wireErrorSQLState(t, msgs); got != "55P03" {
		t.Fatalf("lock_timeout FOR UPDATE SQLSTATE = %s, want 55P03", got)
	}
	if elapsed < 80*time.Millisecond || elapsed > 3*time.Second {
		t.Fatalf("lock_timeout elapsed = %v, expected ~120ms", elapsed)
	}

	wireRequireOK(t, s2.query(t, `RESET lock_timeout`), 'I')
	wireRequireOK(t, s1.query(t, `COMMIT`), 'I')
	rows = wireRows(t, s2.query(t, fmt.Sprintf(`SELECT id FROM messages WHERE id = '%s' FOR UPDATE NOWAIT`, h.leftKey)))
	if len(rows) != 1 || rows[0][0] != strconv.Quote(h.leftKey) {
		t.Fatalf("leftKey after s1 COMMIT = %v", rows)
	}
}

func TestClusterRowLockCrossShardWaitDieDeadlock(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	_, _, gw2 := h.openGatewayStack(t)

	tx1 := openSQLDiagnosticWireSession(t, h.server)
	tx2 := openSQLDiagnosticWireSession(t, gw2)

	wireRequireOK(t, tx1.query(t, fmt.Sprintf(
		`INSERT INTO messages (id, n) VALUES ('%s', 1), ('%s', 2)`, h.leftKey, h.rightKey)), 'I')

	// tx1 (older timestamp) locks leftKey on Shard 1.
	wireRequireOK(t, tx1.query(t, `BEGIN`), 'T')
	_ = wireRows(t, tx1.query(t, fmt.Sprintf(`SELECT id FROM messages WHERE id = '%s' FOR UPDATE`, h.leftKey)))

	// Ensure tx2 starts strictly younger than tx1 across independent gateway clocks.
	time.Sleep(15 * time.Millisecond)

	// tx2 (younger timestamp) locks rightKey on Shard 2.
	wireRequireOK(t, tx2.query(t, `BEGIN`), 'T')
	_ = wireRows(t, tx2.query(t, fmt.Sprintf(`SELECT id FROM messages WHERE id = '%s' FOR UPDATE`, h.rightKey)))

	// tx1 (older) requests rightKey on Shard 2 -> WAITS under Wait-Die.
	tx1Done := make(chan [][]string, 1)
	go func() {
		tx1Done <- wireRows(t, tx1.query(t, fmt.Sprintf(`SELECT id FROM messages WHERE id = '%s' FOR UPDATE`, h.rightKey)))
	}()

	time.Sleep(50 * time.Millisecond)

	// tx2 (younger, already holding rightKey) requests leftKey on Shard 1 -> DIES with 40P01!
	msgs := tx2.query(t, fmt.Sprintf(`SELECT id FROM messages WHERE id = '%s' FOR UPDATE`, h.leftKey))
	if got := wireErrorSQLState(t, msgs); got != "40P01" {
		t.Fatalf("cross-shard Wait-Die younger tx2 SQLSTATE = %s, want 40P01: %q", got, msgs['E'])
	}

	// tx2 rolls back, releasing rightKey so older tx1 immediately acquires it and commits!
	wireRequireOK(t, tx2.query(t, `ROLLBACK`), 'I')
	select {
	case rows := <-tx1Done:
		if len(rows) != 1 || rows[0][0] != strconv.Quote(h.rightKey) {
			t.Fatalf("older tx1 acquired rightKey = %v, want [[%q]]", rows, h.rightKey)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("older tx1 did not wake after younger tx2 aborted with 40P01")
	}
	wireRequireOK(t, tx1.query(t, `COMMIT`), 'I')
}

func TestClusterRowLockAutocommitWriteBlockedByForUpdate(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	_, _, gw2 := h.openGatewayStack(t)

	s1 := openSQLDiagnosticWireSession(t, h.server)
	s2 := openSQLDiagnosticWireSession(t, gw2)

	wireRequireOK(t, s1.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 10)`, h.leftKey)), 'I')

	// s1 holds FOR UPDATE lock on leftKey.
	wireRequireOK(t, s1.query(t, `BEGIN`), 'T')
	_ = wireRows(t, s1.query(t, fmt.Sprintf(`SELECT id, n FROM messages WHERE id = '%s' FOR UPDATE`, h.leftKey)))

	// 1. Direct CommandMutationBatch proposal on shard leader is gated until lock release!
	snap := h.holder.Current()
	route, err := h.participants.resolveRoute(snap, h.leftGroup)
	if err != nil {
		t.Fatalf("resolveRoute: %v", err)
	}
	profile, _, _, err := h.participants.resolveTableProfile(snap, "messages")
	if err != nil {
		t.Fatalf("resolveTableProfile: %v", err)
	}
	orderedKey, err := appendOrderedTupleKey(nil, []distribution.Scalar{distribution.NewString(h.leftKey)})
	if err != nil {
		t.Fatalf("appendOrderedTupleKey: %v", err)
	}
	mutCmd, err := replication.AppendCommand(nil, replication.Command{
		Kind:                   replication.CommandMutationBatch,
		ClusterID:              route.Group.ClusterID,
		ClusterIncarnation:     route.Group.ClusterIncarnation,
		TopologyRecoveryEpoch:  route.Group.TopologyRecoveryEpoch,
		ShardIncarnation:       route.Group.ShardIncarnation,
		GroupID:                route.Group.GroupID,
		AllocationGeneration:   route.AllocationGeneration,
		ReplicaSetVersion:      route.Command.ReplicaSetVersion,
		ActivePolicyGeneration: route.Command.ActivePolicyGeneration,
		ProtectionEpoch:        route.Command.ProtectionEpoch,
		OwnershipEpoch:         route.Command.OwnershipEpoch,
		SchemaGeneration:       route.Command.SchemaGeneration,
		RoutingVersion:         route.Command.RoutingVersion,
		RouteGeneration:        route.Command.RouteGeneration,
		Distribution:           string(route.Distribution),
		Shard:                  string(route.Shard),
		Tenant:                 []byte("app"),
		ClientID:               replication.ID128{0x77, 0x88},
		ClientEpoch:            1,
		ClientSequence:         1,
		Fingerprint:            replication.Digest{0x55},
		Batches: []replication.RelationMutationBatch{{
			Relation: profile.Relation,
			Mutations: []replication.Mutation{{
				Kind:  replication.MutationPut,
				Key:   orderedKey,
				Value: []byte(fmt.Sprintf(`{"id":"%s","n":555}`, h.leftKey)),
			}},
		}},
	})
	if err != nil {
		t.Fatalf("AppendCommand mutation: %v", err)
	}
	authCtx, err := serviceauthz.WithAuthority(context.Background(), h.userAuth)
	if err != nil {
		t.Fatal(err)
	}
	shortCtx, cancel := context.WithTimeout(authCtx, 80*time.Millisecond)
	defer cancel()
	_, propErr := h.replicated.Propose(shortCtx, route, mutCmd)
	if propErr == nil {
		t.Fatal("expected CommandMutationBatch to be blocked by active FOR UPDATE lock")
	}

	// 2. Standalone autocommit UPDATE on gateway 2 ALSO blocks until s1 ROLLBACKs!
	updateDone := make(chan struct{}, 1)
	go func() {
		wireRequireOK(t, s2.query(t, fmt.Sprintf(`UPDATE messages SET n = 777 WHERE id = '%s'`, h.leftKey)), 'I')
		updateDone <- struct{}{}
	}()

	select {
	case <-updateDone:
		t.Fatal("autocommit UPDATE returned while s1 held FOR UPDATE lock")
	case <-time.After(80 * time.Millisecond):
	}

	wireRequireOK(t, s1.query(t, `ROLLBACK`), 'I')

	select {
	case <-updateDone:
	case <-time.After(5 * time.Second):
		t.Fatal("autocommit UPDATE did not unblock after s1 ROLLBACK")
	}

	rows := wireRows(t, s1.query(t, fmt.Sprintf(`SELECT n FROM messages WHERE id = '%s'`, h.leftKey)))
	if len(rows) != 1 || rows[0][0] != "777" {
		t.Fatalf("final value after autocommit UPDATE = %v, want [[777]]", rows)
	}
}

func TestClusterRowLockRepeatableReadAndFailoverDigestCAS(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	_, _, gw2 := h.openGatewayStack(t)

	s1 := openSQLDiagnosticWireSession(t, h.server)
	s2 := openSQLDiagnosticWireSession(t, gw2)

	wireRequireOK(t, s1.query(t, fmt.Sprintf(
		`INSERT INTO messages (id, n) VALUES ('%s', 100), ('%s', 200)`, h.leftKey, h.rightKey)), 'I')

	// Part A: REPEATABLE READ concurrent update while waiting on FOR UPDATE -> SQLSTATE 40001!
	wireRequireOK(t, s1.query(t, `BEGIN`), 'T')
	_ = wireRows(t, s1.query(t, fmt.Sprintf(`SELECT id, n FROM messages WHERE id = '%s' FOR UPDATE`, h.leftKey)))

	wireRequireOK(t, s2.query(t, `BEGIN ISOLATION LEVEL REPEATABLE READ`), 'T')
	_ = wireRows(t, s2.query(t, fmt.Sprintf(`SELECT id, n FROM messages WHERE id = '%s'`, h.rightKey)))
	rrDone := make(chan string, 1)
	go func() {
		msgs := s2.query(t, fmt.Sprintf(`SELECT id, n FROM messages WHERE id = '%s' FOR UPDATE`, h.leftKey))
		rrDone <- wireErrorSQLState(t, msgs)
	}()
	time.Sleep(60 * time.Millisecond)

	wireRequireOK(t, s1.query(t, fmt.Sprintf(`UPDATE messages SET n = 250 WHERE id = '%s'`, h.leftKey)), 'T')
	wireRequireOK(t, s1.query(t, `COMMIT`), 'I')

	select {
	case code := <-rrDone:
		if code != "40001" {
			t.Fatalf("REPEATABLE READ concurrent update SQLSTATE = %s, want 40001", code)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for REPEATABLE READ FOR UPDATE result")
	}
	wireRequireOK(t, s2.query(t, `ROLLBACK`), 'I')

	// Part B: Raft leader failover digest-CAS protection -> ZERO silent lost update!
	wireRequireOK(t, s1.query(t, `BEGIN`), 'T')
	rows := wireRows(t, s1.query(t, fmt.Sprintf(`SELECT id, n FROM messages WHERE id = '%s' FOR UPDATE`, h.leftKey)))
	if len(rows) != 1 || rows[0][1] != "250" {
		t.Fatalf("pre-failover FOR UPDATE = %v, want [[%s 250]]", rows, h.leftKey)
	}

	// Kill current RF3 leader of left shard and wait for a new leader in a higher term!
	oldLeaderIdx, oldTerm := waitForLiveShardLeader(t, h.left, 0, 1)
	h.left.stopMember[oldLeaderIdx]()
	_, _ = waitForLiveShardLeader(t, h.left, uint64(oldLeaderIdx+1), oldTerm+1)

	// New leader starts with empty volatile lock table; s2 on gw2 commits n = 500!
	wireRequireOK(t, s2.query(t, fmt.Sprintf(`UPDATE messages SET n = 500 WHERE id = '%s'`, h.leftKey)), 'I')

	// s1 attempts UPDATE + COMMIT -> digest-CAS MUST reject with 40001 (never silently overwrite 500 with 999)!
	wireRequireOK(t, s1.query(t, fmt.Sprintf(`UPDATE messages SET n = 999 WHERE id = '%s'`, h.leftKey)), 'T')
	commitMsgs := s1.query(t, `COMMIT`)
	if got := wireErrorSQLState(t, commitMsgs); got != "40001" {
		t.Fatalf("post-failover stale-lock COMMIT SQLSTATE = %s, want 40001: %q", got, commitMsgs['E'])
	}

	// Verify 500 was preserved with ZERO lost update!
	rows = wireRows(t, s2.query(t, fmt.Sprintf(`SELECT n FROM messages WHERE id = '%s'`, h.leftKey)))
	if len(rows) != 1 || rows[0][0] != "500" {
		t.Fatalf("post-failover leftKey value = %v, want [[500]]", rows)
	}
}
