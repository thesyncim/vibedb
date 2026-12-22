package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/shardservice"
)

func newStandaloneRF3PGWireServer(t *testing.T, cluster *rf3DMLCluster) *pgwire.Server {
	t.Helper()
	authority := serviceauthz.Authority{Node: rafttransport.NodeID{0x77}, Generation: 1}
	server, err := pgwire.NewServerWithBackend(&PostgreSQLBackend{
		Executor: cluster.planner,
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
			return authority, nil
		},
		Write: func(ctx context.Context, auth serviceauthz.Authority, q Query) (*Result, error) {
			authCtx, err := serviceauthz.WithAuthority(ctx, auth)
			if err != nil {
				return nil, err
			}
			targets, handled, err := cluster.planner.planReplicatedSQLTransactionWithData(
				authCtx, cluster.snapshot, []Query{q}, cluster.planner.profileFor(q.Class), cluster.data,
			)
			if err != nil {
				return nil, err
			}
			if !handled {
				return nil, ErrReplicatedSQLTransactionUnsupported
			}
			if len(targets) == 0 {
				return &Result{Kind: shardservice.ResponseCompletion, RowsAffected: 0}, nil
			}
			affected, err := cluster.applyTargets(targets)
			if err != nil {
				return nil, err
			}
			return &Result{
				Kind:          shardservice.ResponseCompletion,
				RowsAffected:  affected,
				ReturningDocs: targets[0].ReturningDocs,
			}, nil
		},
		// Explicitly nil DistributedTxn to exercise the replicated_sql_transaction.go path directly!
		DistributedTxn: nil,
	}, pgwire.Options{Auth: pgwire.Trust(), Database: "app"})
	if err != nil {
		t.Fatalf("NewServerWithBackend: %v", err)
	}
	t.Cleanup(func() { _ = server.Close() })
	return server
}

func TestRF3DistributedDMLOnConflictReturningPlannerAndPGWireStandalone(t *testing.T) {
	cluster, _ := newRF3DMLCluster(t)
	ctx := rf3TestAuthContext(t)
	leftKeys := cluster.findKeysOnShard("left", "ocret", 3)
	rightKeys := cluster.findKeysOnShard("right", "ocret", 3)

	server := newStandaloneRF3PGWireServer(t, cluster)
	client := openSQLDiagnosticWireSession(t, server)

	// 1. ON CONFLICT DO NOTHING RETURNING: all inserted across left + right shards.
	allIns := client.query(t, fmt.Sprintf(
		`INSERT INTO archive_noidx (id, n) VALUES ('%s', 10), ('%s', 20) ON CONFLICT (id) DO NOTHING RETURNING id, n * 10 AS scaled`,
		leftKeys[0], rightKeys[0],
	))
	wireRequireOK(t, allIns, 'I')
	if tag := wireCommandTag(t, allIns); tag != "INSERT 0 2" {
		t.Fatalf("all-inserted DO NOTHING RETURNING tag = %q, want INSERT 0 2", tag)
	}
	if rows := wireRows(t, allIns); len(rows) != 2 ||
		rows[0][0] != strconv.Quote(leftKeys[0]) || !wireNumEqual(rows[0][1], 100) ||
		rows[1][0] != strconv.Quote(rightKeys[0]) || !wireNumEqual(rows[1][1], 200) {
		t.Fatalf("all-inserted DO NOTHING RETURNING rows = %v", rows)
	}

	// 2. ON CONFLICT DO NOTHING RETURNING: partial conflict (leftKeys[0] exists,
	//    leftKeys[1] new, leftKeys[1] duplicate in same VALUES batch) -> ONLY leftKeys[1] returned!
	partIns := client.query(t, fmt.Sprintf(
		`INSERT INTO archive_noidx (id, n) VALUES ('%s', 999), ('%s', 30), ('%s', 40) ON CONFLICT (id) DO NOTHING RETURNING id, n`,
		leftKeys[0], leftKeys[1], leftKeys[1],
	))
	wireRequireOK(t, partIns, 'I')
	if tag := wireCommandTag(t, partIns); tag != "INSERT 0 1" {
		t.Fatalf("partial DO NOTHING RETURNING tag = %q, want INSERT 0 1", tag)
	}
	if rows := wireRows(t, partIns); len(rows) != 1 || rows[0][0] != strconv.Quote(leftKeys[1]) || rows[0][1] != "30" {
		t.Fatalf("partial DO NOTHING RETURNING rows = %v, want [[%q 30]]", rows, leftKeys[1])
	}

	// 3. ON CONFLICT DO NOTHING RETURNING: all conflicted -> 0 rows, INSERT 0 0, original values preserved.
	allConflict := client.query(t, fmt.Sprintf(
		`INSERT INTO archive_noidx (id, n) VALUES ('%s', 777), ('%s', 888) ON CONFLICT (id) DO NOTHING RETURNING *`,
		leftKeys[0], rightKeys[0],
	))
	wireRequireOK(t, allConflict, 'I')
	if tag := wireCommandTag(t, allConflict); tag != "INSERT 0 0" {
		t.Fatalf("all-conflict DO NOTHING RETURNING tag = %q, want INSERT 0 0", tag)
	}
	if got := wireColumnNames(t, allConflict); !slices.Equal(got, []string{"id", "n"}) {
		t.Fatalf("all-conflict DO NOTHING RETURNING * columns = %q, want [id n]", got)
	}
	if rows := wireRows(t, allConflict); len(rows) != 0 {
		t.Fatalf("all-conflict DO NOTHING RETURNING rows = %v, want empty", rows)
	}

	// 4. Verify CAS fencing on DO NOTHING RETURNING: if a conflicted key is concurrently
	//    deleted between Phase-1 read and Phase-2 apply, MutationCheckDigestEqual aborts!
	targets, handled, err := cluster.planner.planReplicatedSQLTransactionWithData(
		ctx, cluster.snapshot, []Query{{
			SQL:   fmt.Sprintf(`INSERT INTO archive_noidx (id, n) VALUES ('%s', 50) ON CONFLICT (id) DO NOTHING RETURNING id`, leftKeys[0]),
			Class: ClassBatch,
		}}, cluster.planner.profileFor(ClassBatch), cluster.data,
	)
	if err != nil || !handled || len(targets) != 1 || len(targets[0].ReturningDocs) != 0 {
		t.Fatalf("plan conflicted DO NOTHING RETURNING: handled=%v targets=%d err=%v", handled, len(targets), err)
	}
	if targets[0].Batches[0].Mutations[0].Kind != replication.MutationCheckDigestEqual {
		t.Fatalf("conflicted DO NOTHING mutation kind = %v, want MutationCheckDigestEqual", targets[0].Batches[0].Mutations[0].Kind)
	}
	cluster.onAfterPhase1 = func() {
		delTargets, _, delErr := cluster.planner.planReplicatedSQLTransactionWithData(
			ctx, cluster.snapshot, []Query{{
				SQL:   fmt.Sprintf(`DELETE FROM archive_noidx WHERE id = '%s'`, leftKeys[0]),
				Class: ClassBatch,
			}}, cluster.planner.profileFor(ClassBatch), cluster.data,
		)
		if delErr != nil {
			t.Fatalf("concurrent delete plan: %v", delErr)
		}
		if _, err := cluster.applyTargets(delTargets); err != nil {
			t.Fatalf("concurrent delete apply: %v", err)
		}
	}
	if _, err := cluster.applyTargets(targets); !errors.Is(err, ErrReplicatedTransactionConflict) {
		t.Fatalf("stale DO NOTHING RETURNING apply err = %v, want ErrReplicatedTransactionConflict", err)
	}
	// Re-insert leftKeys[0] = 10 for subsequent tests.
	wireRequireOK(t, client.query(t, fmt.Sprintf(`INSERT INTO archive_noidx (id, n) VALUES ('%s', 10)`, leftKeys[0])), 'I')

	// 5. Multi-shard ON CONFLICT (id) DO UPDATE SET ... WHERE ... RETURNING ...
	//    - leftKeys[0] (n=10 < 15): WHERE true -> UPDATED to n = 10 + 5 = 15, RETURNED!
	//    - rightKeys[0] (n=20 >= 15): WHERE false -> SKIPPED, NOT returned!
	//    - rightKeys[1] (absent): INSERTED with n = 7, RETURNED!
	mixedUpsert := client.query(t, fmt.Sprintf(
		`INSERT INTO archive_noidx (id, n) VALUES ('%s', 5), ('%s', 99), ('%s', 7) ON CONFLICT (id) DO UPDATE SET n = archive_noidx.n + EXCLUDED.n WHERE archive_noidx.n < 15 RETURNING id, n, n + 100 AS bumped`,
		leftKeys[0], rightKeys[0], rightKeys[1],
	))
	wireRequireOK(t, mixedUpsert, 'I')
	if tag := wireCommandTag(t, mixedUpsert); tag != "INSERT 0 2" {
		t.Fatalf("mixed DO UPDATE WHERE RETURNING tag = %q, want INSERT 0 2", tag)
	}
	if rows := wireRows(t, mixedUpsert); len(rows) != 2 ||
		rows[0][0] != strconv.Quote(leftKeys[0]) || rows[0][1] != "15" || !wireNumEqual(rows[0][2], 115) ||
		rows[1][0] != strconv.Quote(rightKeys[1]) || rows[1][1] != "7" || !wireNumEqual(rows[1][2], 107) {
		t.Fatalf("mixed DO UPDATE WHERE RETURNING rows = %v", rows)
	}
	// Verify rightKeys[0] remained 20 (skipped by WHERE false).
	checkRight := wireRows(t, client.query(t, fmt.Sprintf(`SELECT n FROM archive_noidx WHERE id = '%s'`, rightKeys[0])))
	if len(checkRight) != 1 || checkRight[0][0] != "20" {
		t.Fatalf("skipped WHERE-false row changed to %v, want [[20]]", checkRight)
	}

	// 6. Parameterized extended query ON CONFLICT (id) DO UPDATE ... WHERE ... RETURNING ...
	paramUpsert := client.extendedQuery(t,
		`INSERT INTO archive_noidx (id, n) VALUES ($1, $2) ON CONFLICT (id) DO UPDATE SET n = archive_noidx.n + $3 WHERE archive_noidx.n < $4 RETURNING id, n`,
		leftKeys[0], "1", "25", "50",
	)
	wireRequireOK(t, paramUpsert, 'I')
	if tag := wireCommandTag(t, paramUpsert); tag != "INSERT 0 1" {
		t.Fatalf("parameterized DO UPDATE RETURNING tag = %q, want INSERT 0 1", tag)
	}
	if rows := wireRows(t, paramUpsert); len(rows) != 1 || rows[0][0] != strconv.Quote(leftKeys[0]) || rows[0][1] != "40" {
		t.Fatalf("parameterized DO UPDATE RETURNING rows = %v, want [[%q 40]]", rows, leftKeys[0])
	}

	// Replacing the whole document leaves RETURNING * in declared column order.
	const replaceDoc = `INSERT INTO archive_noidx VALUES ($1) ON CONFLICT (id) DO UPDATE SET "$doc" = EXCLUDED."$doc" RETURNING `
	for _, tc := range []struct {
		projection string
		n          int
		want       []string
	}{
		{"*", 53, []string{strconv.Quote(leftKeys[0]), "53"}},
		{"archive_noidx.*", 54, []string{strconv.Quote(leftKeys[0]), "54"}},
		{`"$doc"`, 55, []string{fmt.Sprintf(`{"id":%q,"n":55}`, leftKeys[0])}},
	} {
		upsert := client.extendedQuery(t, replaceDoc+tc.projection, fmt.Sprintf(`{"id":%q,"n":%d}`, leftKeys[0], tc.n))
		wireRequireOK(t, upsert, 'I')
		if tag := wireCommandTag(t, upsert); tag != "INSERT 0 1" {
			t.Fatalf("whole-doc DO UPDATE RETURNING %s tag = %q, want INSERT 0 1", tc.projection, tag)
		}
		if rows := wireRows(t, upsert); len(rows) != 1 || !slices.Equal(rows[0], tc.want) {
			t.Fatalf("whole-doc DO UPDATE RETURNING %s rows = %q, want [%q]", tc.projection, rows, tc.want)
		}
	}

	// Verify multi-shard CAS abort atomicity on ON CONFLICT DO UPDATE RETURNING:
	// leftKeys[2] (new on left shard) + rightKeys[0] (existing on right shard);
	// concurrent update to rightKeys[0] between Phase-1 and Phase-2 aborts BOTH shards!
	casTargets, casHandled, casErr := cluster.planner.planReplicatedSQLTransactionWithData(
		ctx, cluster.snapshot, []Query{{
			SQL: fmt.Sprintf(
				`INSERT INTO archive_noidx (id, n) VALUES ('%s', 1), ('%s', 2) ON CONFLICT (id) DO UPDATE SET n = archive_noidx.n + EXCLUDED.n RETURNING id, n`,
				leftKeys[2], rightKeys[0],
			),
			Class: ClassBatch,
		}}, cluster.planner.profileFor(ClassBatch), cluster.data,
	)
	if casErr != nil || !casHandled || len(casTargets) != 2 || len(casTargets[0].ReturningDocs) != 2 {
		t.Fatalf("multi-shard DO UPDATE RETURNING plan: handled=%v targets=%d err=%v", casHandled, len(casTargets), casErr)
	}
	cluster.onAfterPhase1 = func() {
		concTargets, _, cErr := cluster.planner.planReplicatedSQLTransactionWithData(
			ctx, cluster.snapshot, []Query{{
				SQL:   fmt.Sprintf(`UPDATE archive_noidx SET n = 333 WHERE id = '%s'`, rightKeys[0]),
				Class: ClassBatch,
			}}, cluster.planner.profileFor(ClassBatch), cluster.data,
		)
		if cErr != nil {
			t.Fatalf("concurrent update plan: %v", cErr)
		}
		if _, err := cluster.applyTargets(concTargets); err != nil {
			t.Fatalf("concurrent update apply: %v", err)
		}
	}
	if _, err := cluster.applyTargets(casTargets); !errors.Is(err, ErrReplicatedTransactionConflict) {
		t.Fatalf("stale multi-shard DO UPDATE RETURNING apply err = %v, want ErrReplicatedTransactionConflict", err)
	}
	// Confirm leftKeys[2] was NOT leaked onto the left shard!
	if leaked := wireRows(t, client.query(t, fmt.Sprintf(`SELECT id FROM archive_noidx WHERE id = '%s'`, leftKeys[2]))); len(leaked) != 0 {
		t.Fatalf("aborted multi-shard DO UPDATE RETURNING leaked leftKeys[2]: %v", leaked)
	}

	// 7. Duplicate PK in same VALUES batch on ON CONFLICT DO UPDATE -> SQLSTATE 21000!
	dupCard := client.query(t, fmt.Sprintf(
		`INSERT INTO archive_noidx (id, n) VALUES ('%s', 1), ('%s', 2) ON CONFLICT (id) DO UPDATE SET n = EXCLUDED.n RETURNING id`,
		leftKeys[2], leftKeys[2],
	))
	requireWireSQLState(t, "duplicate PK in DO UPDATE RETURNING", dupCard, "21000")

	// 8. Global UNIQUE index table (`archive` -> `idx_archive_email`):
	//    - Insert 2 rows across shards via ON CONFLICT (id) DO NOTHING RETURNING id, email.
	//    - Skip 1 existing PK (0 ghost index entries).
	//    - Implicit ON CONFLICT DO NOTHING RETURNING id skips duplicate unique email!
	//    - ON CONFLICT (id) DO UPDATE SET tier, email RETURNING updates email & releases old unique entry!
	arcIns := client.query(t, fmt.Sprintf(
		`INSERT INTO archive (id, tier, email) VALUES ('%s', 'free', 'a@ex.com'), ('%s', 'pro', 'b@ex.com') ON CONFLICT (id) DO NOTHING RETURNING id, email`,
		leftKeys[0], rightKeys[0],
	))
	wireRequireOK(t, arcIns, 'I')
	if rows := wireRows(t, arcIns); len(rows) != 2 {
		t.Fatalf("archive ON CONFLICT DO NOTHING RETURNING = %v, want 2 rows", rows)
	}
	if got := cluster.globalIndexCount("archive-email", "archive-email-all", 5); got != 2 {
		t.Fatalf("archive global index count = %d, want 2", got)
	}

	// Existing PK conflict -> skipped, no ghost email 'ghost@ex.com' in global index!
	arcSkipPK := client.query(t, fmt.Sprintf(
		`INSERT INTO archive (id, tier, email) VALUES ('%s', 'vip', 'ghost@ex.com') ON CONFLICT (id) DO NOTHING RETURNING id`,
		leftKeys[0],
	))
	wireRequireOK(t, arcSkipPK, 'I')
	if rows := wireRows(t, arcSkipPK); len(rows) != 0 {
		t.Fatalf("archive PK skip RETURNING = %v, want empty", rows)
	}
	if got := cluster.globalIndexCount("archive-email", "archive-email-all", 5); got != 2 {
		t.Fatalf("archive global index count after PK skip = %d, want 2", got)
	}

	// Implicit ON CONFLICT DO NOTHING skips unique email collision ('a@ex.com') cleanly!
	arcSkipUnique := client.query(t, fmt.Sprintf(
		`INSERT INTO archive (id, tier, email) VALUES ('%s', 'vip', 'a@ex.com'), ('%s', 'vip', 'c@ex.com') ON CONFLICT DO NOTHING RETURNING id, email`,
		leftKeys[1], rightKeys[1],
	))
	wireRequireOK(t, arcSkipUnique, 'I')
	if tag := wireCommandTag(t, arcSkipUnique); tag != "INSERT 0 1" {
		t.Fatalf("implicit DO NOTHING unique-skip tag = %q, want INSERT 0 1", tag)
	}
	if rows := wireRows(t, arcSkipUnique); len(rows) != 1 || rows[0][0] != strconv.Quote(rightKeys[1]) || rows[0][1] != `"c@ex.com"` {
		t.Fatalf("implicit DO NOTHING unique-skip rows = %v, want [[%q c@ex.com]]", rows, rightKeys[1])
	}

	// ON CONFLICT (id) DO UPDATE changing unique email releases 'a@ex.com' and indexes 'a2@ex.com'!
	arcUpd := client.query(t, fmt.Sprintf(
		`INSERT INTO archive (id, tier, email) VALUES ('%s', 'enterprise', 'a2@ex.com') ON CONFLICT (id) DO UPDATE SET tier = EXCLUDED.tier, email = EXCLUDED.email RETURNING id, tier, email`,
		leftKeys[0],
	))
	wireRequireOK(t, arcUpd, 'I')
	if rows := wireRows(t, arcUpd); len(rows) != 1 || rows[0][1] != `"enterprise"` || rows[0][2] != `"a2@ex.com"` {
		t.Fatalf("archive DO UPDATE RETURNING = %v", rows)
	}
	if !cluster.hasGlobalIndexKey("archive", "idx_archive_email", "archive-email", "archive-email-all", 5, "a2@ex.com", leftKeys[0]) {
		t.Fatal("archive global index missing updated email a2@ex.com")
	}
	if cluster.hasGlobalIndexKey("archive", "idx_archive_email", "archive-email", "archive-email-all", 5, "a@ex.com", leftKeys[0]) {
		t.Fatal("archive global index retained stale email a@ex.com after DO UPDATE")
	}

	// 9. INSERT ... SELECT ... ON CONFLICT (id) DO NOTHING RETURNING id, n (partial conflict + all conflict).
	cluster.seedAccount(ctx, leftKeys[0], "free", "s1@ex.com", true, 100)
	cluster.seedAccount(ctx, rightKeys[2], "free", "s2@ex.com", true, 200)
	// leftKeys[0] already exists in archive_noidx; rightKeys[2] is new!
	insSelRet := client.query(t,
		`INSERT INTO archive_noidx (id, n) SELECT id, n FROM accounts WHERE tier = 'free' ORDER BY id ON CONFLICT (id) DO NOTHING RETURNING id, n`,
	)
	wireRequireOK(t, insSelRet, 'I')
	if tag := wireCommandTag(t, insSelRet); tag != "INSERT 0 1" {
		t.Fatalf("INSERT SELECT ON CONFLICT DO NOTHING RETURNING tag = %q, want INSERT 0 1", tag)
	}
	if rows := wireRows(t, insSelRet); len(rows) != 1 || rows[0][0] != strconv.Quote(rightKeys[2]) || rows[0][1] != "200" {
		t.Fatalf("INSERT SELECT ON CONFLICT DO NOTHING RETURNING rows = %v, want [[%q 200]]", rows, rightKeys[2])
	}
	// Second run: all rows conflict -> 0 rows, INSERT 0 0!
	insSelRet2 := client.query(t,
		`INSERT INTO archive_noidx (id, n) SELECT id, n FROM accounts WHERE tier = 'free' ON CONFLICT (id) DO NOTHING RETURNING id`,
	)
	wireRequireOK(t, insSelRet2, 'I')
	if tag := wireCommandTag(t, insSelRet2); tag != "INSERT 0 0" {
		t.Fatalf("second INSERT SELECT ON CONFLICT DO NOTHING RETURNING tag = %q, want INSERT 0 0", tag)
	}
	if rows := wireRows(t, insSelRet2); len(rows) != 0 {
		t.Fatalf("second INSERT SELECT ON CONFLICT DO NOTHING RETURNING rows = %v, want empty", rows)
	}
}

func TestRF3OnConflictReturningConstraintsDefaultsGeneratedSerialAndFK(t *testing.T) {
	parentsDDL := `CREATE TABLE parents (id TEXT PRIMARY KEY, label TEXT NOT NULL)`
	itemsDDL := `CREATE TABLE items (
		id SERIAL PRIMARY KEY,
		parent_id TEXT REFERENCES parents (id),
		name TEXT NOT NULL,
		price INTEGER NOT NULL DEFAULT 10 CHECK (price > 0),
		qty INTEGER NOT NULL DEFAULT 2 CHECK (qty > 0),
		tag TEXT DEFAULT 'basic',
		total INTEGER GENERATED ALWAYS AS (price * qty) STORED
	)`

	exec, snap := buildFKTestSnapshot(t, []struct {
		name string
		ddl  string
	}{
		{"parents", parentsDDL},
		{"items", itemsDDL},
	}, true)

	// Part 1: Standalone replicated_sql_transaction.go path (DistributedTxn == nil)
	// backed by an in-memory KV transport for parents + items.
	routes := make(map[raftmember.GroupKey]ReplicatedRoute)
	kvStore := make(map[raftmember.GroupKey]map[replication.RelationID]map[string][]byte)
	for _, rd := range snap.replicatedDescriptors() {
		if r, ok := snap.ResolveReplicatedRoute(rd.Distribution, rd.Shard, nil); ok {
			routes[r.Group] = r
			kvStore[r.Group] = make(map[replication.RelationID]map[string][]byte)
		}
	}
	for _, prof := range snap.replicatedTableProfiles() {
		for g := range kvStore {
			kvStore[g][prof.Relation] = make(map[string][]byte)
		}
	}

	parentKey, _ := appendReplicatedSQLScalarKey(nil, distribution.NewString("p1"))
	var parentsRel replication.RelationID
	for _, prof := range snap.replicatedTableProfiles() {
		if prof.Table == "parents" {
			parentsRel = prof.Relation
		}
	}
	for g := range kvStore {
		kvStore[g][parentsRel][string(parentKey)] = []byte(`{"id":"p1","label":"root"}`)
	}

	// Reuse a tiny ReplicatedTransport backed by kvStore.
	transport := &inMemConstraintReplicatedTransport{routes: routes, kv: kvStore}
	data, err := NewReplicatedExecutor(transport, 3, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	authority := serviceauthz.Authority{Node: rafttransport.NodeID{0x88}, Generation: 1}
	standaloneSrv, err := pgwire.NewServerWithBackend(&PostgreSQLBackend{
		Executor: exec,
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
			return authority, nil
		},
		Write: func(ctx context.Context, auth serviceauthz.Authority, q Query) (*Result, error) {
			authCtx, err := serviceauthz.WithAuthority(ctx, auth)
			if err != nil {
				return nil, err
			}
			targets, handled, err := exec.planReplicatedSQLTransactionWithData(
				authCtx, snap, []Query{q}, exec.profileFor(q.Class), data,
			)
			if err != nil {
				return nil, err
			}
			if !handled {
				return nil, ErrReplicatedSQLTransactionUnsupported
			}
			affected, err := transport.apply(targets)
			if err != nil {
				return nil, err
			}
			var retDocs [][]byte
			if len(targets) > 0 {
				retDocs = targets[0].ReturningDocs
			}
			return &Result{Kind: shardservice.ResponseCompletion, RowsAffected: affected, ReturningDocs: retDocs}, nil
		},
	}, pgwire.Options{Auth: pgwire.Trust(), Database: "app"})
	if err != nil {
		t.Fatal(err)
	}
	defer standaloneSrv.Close()

	sc := openSQLDiagnosticWireSession(t, standaloneSrv)

	// 1a. Insert omitting SERIAL id, DEFAULT price/qty/tag, GENERATED total -> RETURNING projects all!
	ins := sc.query(t, `INSERT INTO items (parent_id, name) VALUES ('p1', 'widget') ON CONFLICT (id) DO NOTHING RETURNING id, name, price, qty, tag, total, total + 5 AS plus5`)
	wireRequireOK(t, ins, 'I')
	insRows := wireRows(t, ins)
	if len(insRows) != 1 || insRows[0][1] != `"widget"` || insRows[0][2] != "10" || insRows[0][3] != "2" || insRows[0][4] != `"basic"` || insRows[0][5] != "20" || !wireNumEqual(insRows[0][6], 25) {
		t.Fatalf("SERIAL/DEFAULT/GENERATED ON CONFLICT DO NOTHING RETURNING = %v", insRows)
	}
	genID := insRows[0][0]

	// 1b. ON CONFLICT (id) DO UPDATE SET price = EXCLUDED.price, qty = 5, tag = DEFAULT -> recomputes GENERATED total!
	upd := sc.query(t, fmt.Sprintf(
		`INSERT INTO items (id, parent_id, name, price, qty, tag) VALUES (%s, 'p1', 'widget-v2', 12, 1, 'custom') ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name, price = EXCLUDED.price, qty = 5, tag = DEFAULT RETURNING id, name, price, qty, tag, total`,
		genID,
	))
	wireRequireOK(t, upd, 'I')
	updRows := wireRows(t, upd)
	if len(updRows) != 1 || updRows[0][0] != genID || updRows[0][1] != `"widget-v2"` || updRows[0][2] != "12" || updRows[0][3] != "5" || updRows[0][4] != `"basic"` || updRows[0][5] != "60" {
		t.Fatalf("DO UPDATE DEFAULT/GENERATED RETURNING = %v", updRows)
	}

	// 1c. NOT NULL violation (23502) even on ON CONFLICT DO NOTHING RETURNING!
	notNull := sc.query(t, fmt.Sprintf(
		`INSERT INTO items (id, parent_id, name) VALUES (%s, 'p1', NULL) ON CONFLICT (id) DO NOTHING RETURNING id`,
		genID,
	))
	requireWireSQLState(t, "standalone NOT NULL on DO NOTHING RETURNING", notNull, "23502")

	// 1d. CHECK violation (23514) on DO UPDATE post-image!
	badCheck := sc.query(t, fmt.Sprintf(
		`INSERT INTO items (id, parent_id, name, price) VALUES (%s, 'p1', 'ok', 10) ON CONFLICT (id) DO UPDATE SET price = -5 RETURNING id`,
		genID,
	))
	requireWireSQLState(t, "standalone CHECK on DO UPDATE RETURNING", badCheck, "23514")

	// 1e. FOREIGN KEY violation (23503) on insert and on DO UPDATE!
	badFKIns := sc.query(t, `INSERT INTO items (id, parent_id, name) VALUES (999, 'missing-parent', 'bad') ON CONFLICT (id) DO NOTHING RETURNING id`)
	requireWireSQLState(t, "standalone FK on DO NOTHING RETURNING", badFKIns, "23503")
	badFKUpd := sc.query(t, fmt.Sprintf(
		`INSERT INTO items (id, parent_id, name) VALUES (%s, 'missing-parent', 'bad') ON CONFLICT (id) DO UPDATE SET parent_id = EXCLUDED.parent_id RETURNING id`,
		genID,
	))
	requireWireSQLState(t, "standalone FK on DO UPDATE RETURNING", badFKUpd, "23503")

	// Part 2: Interactive DistributedTxSession path (BEGIN..COMMIT + SAVEPOINT + ROLLBACK TO)
	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock:        hlc.NewClock(nil, 0),
		Decisions:    distributedtxn.NewMemoryDecisionStore(),
		Participants: NewShardParticipantAdapter(distributedtxn.NewMemoryParticipantStore()),
		Isolation:    distributedtxn.IsolationSerializable,
	})
	if err != nil {
		t.Fatal(err)
	}
	txSrv, err := pgwire.NewServerWithBackend(&PostgreSQLBackend{
		Executor:       exec,
		Authorize:      func(pgwire.SessionIdentity) (serviceauthz.Authority, error) { return authority, nil },
		DistributedTxn: coord,
	}, pgwire.Options{Auth: pgwire.Trust(), Database: "app"})
	if err != nil {
		t.Fatal(err)
	}
	defer txSrv.Close()

	tc := openSQLDiagnosticWireSession(t, txSrv)
	wireRequireOK(t, tc.query(t, `BEGIN`), 'T')
	wireRequireOK(t, tc.query(t, `INSERT INTO parents (id, label) VALUES ('p1', 'root')`), 'T')

	// Insert with SERIAL + DEFAULT + GENERATED STORED inside tx.
	txIns := tc.query(t, `INSERT INTO items (parent_id, name, price) VALUES ('p1', 'tx-item', 7) ON CONFLICT (id) DO NOTHING RETURNING id, name, price, qty, tag, total`)
	wireRequireOK(t, txIns, 'T')
	txInsRows := wireRows(t, txIns)
	if len(txInsRows) != 1 || txInsRows[0][2] != "7" || txInsRows[0][3] != "2" || txInsRows[0][4] != `"basic"` || txInsRows[0][5] != "14" {
		t.Fatalf("interactive SERIAL/DEFAULT/GENERATED RETURNING = %v", txInsRows)
	}
	txID := txInsRows[0][0]

	// SAVEPOINT + NOT NULL (23502) -> ROLLBACK TO SAVEPOINT recovers cleanly!
	wireRequireOK(t, tc.query(t, `SAVEPOINT sp_nn`), 'T')
	txNN := tc.query(t, fmt.Sprintf(`INSERT INTO items (id, parent_id, name) VALUES (%s, 'p1', NULL) ON CONFLICT (id) DO NOTHING RETURNING id`, txID))
	requireWireSQLState(t, "interactive NOT NULL on DO NOTHING RETURNING", txNN, "23502")
	wireRequireOK(t, tc.query(t, `ROLLBACK TO SAVEPOINT sp_nn`), 'T')

	// SAVEPOINT + CHECK (23514) -> ROLLBACK TO SAVEPOINT recovers cleanly!
	wireRequireOK(t, tc.query(t, `SAVEPOINT sp_chk`), 'T')
	txChk := tc.query(t, fmt.Sprintf(`INSERT INTO items (id, parent_id, name, price) VALUES (%s, 'p1', 'x', 5) ON CONFLICT (id) DO UPDATE SET qty = -1 RETURNING id`, txID))
	requireWireSQLState(t, "interactive CHECK on DO UPDATE RETURNING", txChk, "23514")
	wireRequireOK(t, tc.query(t, `ROLLBACK TO SAVEPOINT sp_chk`), 'T')

	// SAVEPOINT + FK (23503) -> ROLLBACK TO SAVEPOINT recovers cleanly!
	wireRequireOK(t, tc.query(t, `SAVEPOINT sp_fk`), 'T')
	txFK := tc.query(t, fmt.Sprintf(`INSERT INTO items (id, parent_id, name) VALUES (%s, 'ghost', 'x') ON CONFLICT (id) DO UPDATE SET parent_id = EXCLUDED.parent_id RETURNING id`, txID))
	requireWireSQLState(t, "interactive FK on DO UPDATE RETURNING", txFK, "23503")
	wireRequireOK(t, tc.query(t, `ROLLBACK TO SAVEPOINT sp_fk`), 'T')

	// Successful DO UPDATE with DEFAULT + GENERATED STORED + SAVEPOINT rollback test.
	wireRequireOK(t, tc.query(t, `SAVEPOINT sp_upd`), 'T')
	txUpd := tc.query(t, fmt.Sprintf(
		`INSERT INTO items (id, parent_id, name, price, qty) VALUES (%s, 'p1', 'updated', 20, 3) ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name, price = EXCLUDED.price, qty = DEFAULT RETURNING id, name, price, qty, total`,
		txID,
	))
	wireRequireOK(t, txUpd, 'T')
	if rows := wireRows(t, txUpd); len(rows) != 1 || rows[0][1] != `"updated"` || rows[0][2] != "20" || rows[0][3] != "2" || rows[0][4] != "40" {
		t.Fatalf("interactive DO UPDATE DEFAULT/GENERATED RETURNING = %v", rows)
	}
	wireRequireOK(t, tc.query(t, `ROLLBACK TO SAVEPOINT sp_upd`), 'T')
	wireRequireOK(t, tc.query(t, `COMMIT`), 'I')

	// Verify rollback to sp_upd kept original price=7, total=14!
	wireRequireOK(t, tc.query(t, `BEGIN`), 'T')
	final := wireRows(t, tc.query(t, fmt.Sprintf(`SELECT name, price, qty, total FROM items WHERE id = %s`, txID)))
	wireRequireOK(t, tc.query(t, `ROLLBACK`), 'I')
	if len(final) != 1 || final[0][0] != `"tx-item"` || final[0][1] != "7" || final[0][3] != "14" {
		t.Fatalf("after ROLLBACK TO SAVEPOINT final item = %v, want [[tx-item 7 2 14]]", final)
	}
}

func TestLiveRF3OnConflictReturningStandaloneAndInteractiveAndTxExplainAnalyze(t *testing.T) {
	h := newLiveRF3ParityHarness(t)
	client := openSQLDiagnosticWireSession(t, h.server)

	// --- Part A: Standalone ON CONFLICT DO NOTHING / DO UPDATE ... RETURNING ---
	// 1. Standalone multi-shard ON CONFLICT (id) DO NOTHING RETURNING * (all inserted).
	stIns := client.query(t, fmt.Sprintf(
		`INSERT INTO users (id, email, name, score) VALUES (%d, '%s', 'alice', 10), (%d, '%s', 'bob', 20) ON CONFLICT (id) DO NOTHING RETURNING id, email, name, score`,
		h.leftIDs[0], h.leftEmails[0], h.rightIDs[0], h.rightEmails[0],
	))
	wireRequireOK(t, stIns, 'I')
	if tag := wireCommandTag(t, stIns); tag != "INSERT 0 2" {
		t.Fatalf("standalone all-insert DO NOTHING RETURNING tag = %q, want INSERT 0 2", tag)
	}
	if rows := wireRows(t, stIns); len(rows) != 2 {
		t.Fatalf("standalone all-insert DO NOTHING RETURNING rows = %v, want 2", rows)
	}

	// 2. Standalone partial conflict across left (exists) + right (new) -> ONLY new row returned!
	stPart := client.query(t, fmt.Sprintf(
		`INSERT INTO users (id, email, name, score) VALUES (%d, '%s', 'dup-alice', 99), (%d, '%s', 'carol', 30) ON CONFLICT (id) DO NOTHING RETURNING id, name, score * 2 AS doubled`,
		h.leftIDs[0], h.leftEmails[1], h.rightIDs[1], h.rightEmails[1],
	))
	wireRequireOK(t, stPart, 'I')
	if tag := wireCommandTag(t, stPart); tag != "INSERT 0 1" {
		t.Fatalf("standalone partial DO NOTHING RETURNING tag = %q, want INSERT 0 1", tag)
	}
	if rows := wireRows(t, stPart); len(rows) != 1 || rows[0][0] != strconv.Itoa(h.rightIDs[1]) || rows[0][1] != `"carol"` || !wireNumEqual(rows[0][2], 60) {
		t.Fatalf("standalone partial DO NOTHING RETURNING rows = %v", rows)
	}

	// 3. Standalone all-conflict DO NOTHING -> 0 rows, INSERT 0 0!
	stZero := client.query(t, fmt.Sprintf(
		`INSERT INTO users (id, email, name, score) VALUES (%d, '%s', 'x', 1), (%d, '%s', 'y', 2) ON CONFLICT DO NOTHING RETURNING id`,
		h.leftIDs[0], h.leftEmails[2], h.leftIDs[1], h.rightEmails[0],
	))
	wireRequireOK(t, stZero, 'I')
	if tag := wireCommandTag(t, stZero); tag != "INSERT 0 0" {
		t.Fatalf("standalone all-conflict DO NOTHING RETURNING tag = %q, want INSERT 0 0", tag)
	}
	if rows := wireRows(t, stZero); len(rows) != 0 {
		t.Fatalf("standalone all-conflict DO NOTHING RETURNING rows = %v, want empty", rows)
	}

	// 4. Standalone multi-shard ON CONFLICT (id) DO UPDATE SET ... WHERE ... RETURNING ...
	//    leftIDs[0] (score=10 < 25 -> updated with DEFAULT name + score+5=15),
	//    rightIDs[1] (score=30 >= 25 -> WHERE false, skipped!),
	//    leftIDs[1] (absent -> inserted with DEFAULT name='anon' and score=7!).
	stUpsert := client.query(t, fmt.Sprintf(
		`INSERT INTO users (id, email, score) VALUES (%d, '%s', 5), (%d, '%s', 99), (%d, '%s', 7) ON CONFLICT (id) DO UPDATE SET name = DEFAULT, score = users.score + EXCLUDED.score WHERE users.score < 25 RETURNING id, name, score, score + 1 AS next_score`,
		h.leftIDs[0], h.leftEmails[0],
		h.rightIDs[1], h.rightEmails[1],
		h.leftIDs[1], h.leftEmails[1],
	))
	wireRequireOK(t, stUpsert, 'I')
	if tag := wireCommandTag(t, stUpsert); tag != "INSERT 0 2" {
		t.Fatalf("standalone mixed DO UPDATE WHERE RETURNING tag = %q, want INSERT 0 2", tag)
	}
	if rows := wireRows(t, stUpsert); len(rows) != 2 ||
		rows[0][0] != strconv.Itoa(h.leftIDs[0]) || rows[0][1] != `"anon"` || rows[0][2] != "15" || !wireNumEqual(rows[0][3], 16) ||
		rows[1][0] != strconv.Itoa(h.leftIDs[1]) || rows[1][1] != `"anon"` || rows[1][2] != "7" || !wireNumEqual(rows[1][3], 8) {
		t.Fatalf("standalone mixed DO UPDATE WHERE RETURNING rows = %v", rows)
	}

	// 5. Standalone ON CONFLICT (email) DO UPDATE ... WHERE ... RETURNING ...
	stByEmail := client.query(t, fmt.Sprintf(
		`INSERT INTO users (id, email, name, score) VALUES (%d, '%s', 'bob-updated', 12) ON CONFLICT (email) DO UPDATE SET name = EXCLUDED.name, score = users.score + EXCLUDED.score WHERE users.score = 20 RETURNING id, email, name, score`,
		h.leftIDs[4], h.rightEmails[0],
	))
	wireRequireOK(t, stByEmail, 'I')
	if tag := wireCommandTag(t, stByEmail); tag != "INSERT 0 1" {
		t.Fatalf("standalone ON CONFLICT (email) DO UPDATE RETURNING tag = %q, want INSERT 0 1", tag)
	}
	if rows := wireRows(t, stByEmail); len(rows) != 1 || rows[0][0] != strconv.Itoa(h.rightIDs[0]) || rows[0][2] != `"bob-updated"` || rows[0][3] != "32" {
		t.Fatalf("standalone ON CONFLICT (email) DO UPDATE RETURNING rows = %v", rows)
	}

	// --- Part B: Interactive BEGIN..COMMIT + EXPLAIN ANALYZE + SAVEPOINT ---
	// At this point 4 rows are committed in users: leftIDs[0], leftIDs[1], rightIDs[0], rightIDs[1].
	wireRequireOK(t, client.query(t, `BEGIN`), 'T')

	// EXPLAIN ANALYZE inside BEGIN before any writes: sees the 4 committed rows across 2 shards!
	expBefore := client.query(t, `EXPLAIN ANALYZE SELECT id, name, score FROM users`)
	wireRequireOK(t, expBefore, 'T')
	if text := joinWirePlan(t, expBefore); !strings.Contains(text, "Actual Rows: 4, Shards Fanned: 2") {
		t.Fatalf("in-tx EXPLAIN ANALYZE before staged writes:\n%s", text)
	}

	// Stage 2 new rows across both shards + 1 conflict skip via ON CONFLICT DO NOTHING RETURNING!
	txIns := client.query(t, fmt.Sprintf(
		`INSERT INTO users (id, email, name, score) VALUES (%d, '%s', 'staged-left', 100), (%d, '%s', 'staged-right', 200), (%d, '%s', 'skip-me', 1) ON CONFLICT (id) DO NOTHING RETURNING id, name`,
		h.leftIDs[2], h.leftEmails[2],
		h.rightIDs[2], h.rightEmails[2],
		h.leftIDs[0], h.leftEmails[5],
	))
	wireRequireOK(t, txIns, 'T')
	if tag := wireCommandTag(t, txIns); tag != "INSERT 0 2" {
		t.Fatalf("in-tx partial DO NOTHING RETURNING tag = %q, want INSERT 0 2", tag)
	}
	if rows := wireRows(t, txIns); len(rows) != 2 {
		t.Fatalf("in-tx partial DO NOTHING RETURNING rows = %v, want 2", rows)
	}

	// EXPLAIN ANALYZE inside BEGIN MUST now see 6 rows (4 committed + 2 uncommitted RYOW)!
	expAfterStage := client.query(t, `EXPLAIN ANALYZE SELECT id, name, score FROM users`)
	wireRequireOK(t, expAfterStage, 'T')
	if text := joinWirePlan(t, expAfterStage); !strings.Contains(text, "Actual Rows: 6, Shards Fanned: 2") {
		t.Fatalf("in-tx EXPLAIN ANALYZE after staging 2 rows:\n%s", text)
	}

	// Parameterized point-lookup EXPLAIN ANALYZE on an uncommitted staged row -> Actual Rows: 1, Shards Fanned: 1!
	expPoint := client.extendedQuery(t, `EXPLAIN ANALYZE SELECT id, name, score FROM users WHERE id = $1`, strconv.Itoa(h.rightIDs[2]))
	wireRequireOK(t, expPoint, 'T')
	if text := joinWirePlan(t, expPoint); !strings.Contains(text, "Actual Rows: 1, Shards Fanned: 1") {
		t.Fatalf("in-tx EXPLAIN ANALYZE point lookup on staged row:\n%s", text)
	}

	// SAVEPOINT + stage another row -> EXPLAIN ANALYZE sees 7 -> ROLLBACK TO SAVEPOINT -> EXPLAIN ANALYZE sees 6!
	wireRequireOK(t, client.query(t, `SAVEPOINT sp_exp`), 'T')
	wireRequireOK(t, client.query(t, fmt.Sprintf(
		`INSERT INTO users (id, email, name, score) VALUES (%d, '%s', 'ephemeral', 500) ON CONFLICT (id) DO UPDATE SET score = 999 RETURNING id`,
		h.leftIDs[3], h.leftEmails[3],
	)), 'T')
	expInSP := client.query(t, `EXPLAIN ANALYZE SELECT id FROM users`)
	wireRequireOK(t, expInSP, 'T')
	if text := joinWirePlan(t, expInSP); !strings.Contains(text, "Actual Rows: 7, Shards Fanned: 2") {
		t.Fatalf("in-tx EXPLAIN ANALYZE inside savepoint:\n%s", text)
	}
	wireRequireOK(t, client.query(t, `ROLLBACK TO SAVEPOINT sp_exp`), 'T')
	expAfterRB := client.query(t, `EXPLAIN ANALYZE SELECT id FROM users`)
	wireRequireOK(t, expAfterRB, 'T')
	if text := joinWirePlan(t, expAfterRB); !strings.Contains(text, "Actual Rows: 6, Shards Fanned: 2") {
		t.Fatalf("in-tx EXPLAIN ANALYZE after ROLLBACK TO SAVEPOINT:\n%s", text)
	}

	// EXPLAIN ANALYZE on a mutating statement inside SAVEPOINT must fail safely without mutating!
	wireRequireOK(t, client.query(t, `SAVEPOINT sp_mut_exp`), 'T')
	mutExp := client.query(t, fmt.Sprintf(`EXPLAIN ANALYZE INSERT INTO users (id, email, name, score) VALUES (%d, '%s', 'nope', 1)`, h.leftIDs[5], h.leftEmails[5]))
	if len(mutExp['E']) == 0 {
		t.Fatalf("EXPLAIN ANALYZE INSERT unexpectedly succeeded: %v", mutExp)
	}
	if wireReadyStatus(t, mutExp) != 'E' {
		t.Fatalf("EXPLAIN ANALYZE INSERT ReadyForQuery = %q, want 'E'", wireReadyStatus(t, mutExp))
	}
	wireRequireOK(t, client.query(t, `ROLLBACK TO SAVEPOINT sp_mut_exp`), 'T')

	// Transaction is still open and committable! Commit all 6 rows durably.
	wireRequireOK(t, client.query(t, `COMMIT`), 'I')

	// Verify durability from a brand-new gateway!
	_, _, _, _, _, freshServer := h.openGateway(t)
	freshClient := openSQLDiagnosticWireSession(t, freshServer)
	wireRequireOK(t, freshClient.query(t, `BEGIN READ ONLY`), 'T')
	freshExp := freshClient.query(t, `EXPLAIN ANALYZE SELECT id, name, score FROM users WHERE score >= 100`)
	wireRequireOK(t, freshExp, 'T')
	if text := joinWirePlan(t, freshExp); !strings.Contains(text, "Actual Rows: 2, Shards Fanned: 2") {
		t.Fatalf("fresh gateway BEGIN READ ONLY EXPLAIN ANALYZE:\n%s", text)
	}
	allRows := wireRows(t, freshClient.query(t, `SELECT id FROM users ORDER BY id`))
	wireRequireOK(t, freshClient.query(t, `ROLLBACK`), 'I')
	if len(allRows) != 6 {
		t.Fatalf("committed rows on fresh gateway = %d, want 6: %v", len(allRows), allRows)
	}

	// Also verify ROLLBACK after EXPLAIN ANALYZE discards staged writes cleanly.
	wireRequireOK(t, client.query(t, `BEGIN`), 'T')
	wireRequireOK(t, client.query(t, fmt.Sprintf(
		`INSERT INTO users (id, email, name, score) VALUES (%d, '%s', 'will-rollback', 999) ON CONFLICT (id) DO NOTHING RETURNING id`,
		h.rightIDs[3], h.rightEmails[3],
	)), 'T')
	expBeforeRB := client.query(t, `EXPLAIN ANALYZE SELECT id FROM users WHERE score = 999`)
	wireRequireOK(t, expBeforeRB, 'T')
	if text := joinWirePlan(t, expBeforeRB); !strings.Contains(text, "Actual Rows: 1") {
		t.Fatalf("EXPLAIN ANALYZE before ROLLBACK:\n%s", text)
	}
	wireRequireOK(t, client.query(t, `ROLLBACK`), 'I')
	wireRequireOK(t, freshClient.query(t, `BEGIN`), 'T')
	leaked := wireRows(t, freshClient.query(t, `SELECT id FROM users WHERE score = 999`))
	wireRequireOK(t, freshClient.query(t, `ROLLBACK`), 'I')
	if len(leaked) != 0 {
		t.Fatalf("EXPLAIN ANALYZE before ROLLBACK leaked rows: %v", leaked)
	}
}

func wireNumEqual(got string, want int64) bool {
	if n, err := strconv.ParseInt(got, 10, 64); err == nil {
		return n == want
	}
	f, err := strconv.ParseFloat(got, 64)
	return err == nil && math.Trunc(f) == f && int64(f) == want
}

func joinWirePlan(t *testing.T, msgs map[byte][][]byte) string {
	t.Helper()
	rows := wireRows(t, msgs)
	lines := make([]string, 0, len(rows))
	for _, r := range rows {
		lines = append(lines, strings.Join(r, " "))
	}
	return strings.Join(lines, "\n")
}

// inMemConstraintReplicatedTransport is a minimal in-memory ReplicatedTransport
// supporting point reads and atomic CAS apply for standalone constraint tests.
type inMemConstraintReplicatedTransport struct {
	routes map[raftmember.GroupKey]ReplicatedRoute
	kv     map[raftmember.GroupKey]map[replication.RelationID]map[string][]byte
}

func (tr *inMemConstraintReplicatedTransport) DoReplicated(
	_ context.Context,
	endpoint ReplicatedEndpoint,
	req *shardservice.ReplicatedRequest,
) (*shardservice.ReplicatedResponse, error) {
	route, ok := tr.routes[req.Fence.Group]
	if !ok {
		return nil, ErrReplicatedRoute
	}
	state := shardservice.ReplicatedMemberState{
		Fence: shardservice.ReplicatedFence{
			Group:                route.Group,
			AllocationGeneration: route.AllocationGeneration,
			Command:              route.Command,
			MemberID:             endpoint.Member,
			StoreID:              endpoint.StoreID,
			NodeIncarnation:      endpoint.NodeIncarnation,
			Term:                 3,
		},
		LeaderID: 2, Applied: 20, Commit: 20, CheckpointApplied: 1,
	}
	if req.Operation == shardservice.ReplicatedProbe {
		return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedHandshake, HasState: true, State: state}, nil
	}
	if endpoint.Member != 2 {
		return nil, ErrReplicatedRoute
	}
	switch req.Operation {
	case shardservice.ReplicatedReadLeader, shardservice.ReplicatedReadFollower:
		val, found := tr.kv[route.Group][req.Relation][string(req.Key)]
		if !found {
			return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedReadMissing, HasState: true, State: state, ReadApplied: 20}, nil
		}
		return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedReadFound, HasState: true, State: state, ReadApplied: 20, Value: append([]byte(nil), val...)}, nil
	case shardservice.ReplicatedQueryLeader:
		inner, err := shardservice.DecodeRequest(bytes.NewReader(req.Query))
		if err != nil {
			return nil, err
		}
		var outRows [][]shardservice.Cell
		for _, p := range inner.Params {
			if p.Kind == shardservice.ParamString && string(p.Bytes) == "p1" {
				outRows = append(outRows, []shardservice.Cell{{Bytes: []byte(`"p1"`)}})
			}
		}
		resp := &shardservice.ShardResponse{
			Kind:    shardservice.ResponseRows,
			Columns: []shardservice.Column{{Name: "id", TypeOID: 25}},
			Rows:    rowsOfJSON(outRows),
		}
		var encoded bytes.Buffer
		if err := shardservice.EncodeResponse(&encoded, resp); err != nil {
			return nil, err
		}
		return &shardservice.ReplicatedResponse{
			Kind: shardservice.ReplicatedQueryResult, HasState: true, State: state,
			ReadApplied: 20, Value: encoded.Bytes(),
		}, nil
	default:
		return nil, ErrReplicatedRoute
	}
}

func (tr *inMemConstraintReplicatedTransport) apply(targets []ReplicatedTransactionTarget) (int64, error) {
	// Validate preconditions across all targets first.
	for _, target := range targets {
		rels, ok := tr.kv[target.Route.Group]
		if !ok {
			return 0, ErrReplicatedRoute
		}
		for _, batch := range target.Batches {
			m := rels[batch.Relation]
			for _, mut := range batch.Mutations {
				existing, exists := m[string(mut.Key)]
				switch mut.Kind {
				case replication.MutationPutAbsent:
					if exists {
						return 0, ErrReplicatedTransactionConflict
					}
				case replication.MutationPutDigestEqual, replication.MutationCheckDigestEqual, replication.MutationDeleteDigestEqual:
					if !exists || uint64(len(existing)) != mut.ExpectedValueLength ||
						replication.Digest(sha256.Sum256(existing)) != mut.ExpectedValueDigest {
						return 0, ErrReplicatedTransactionConflict
					}
				case replication.MutationCheckAbsent:
					if exists {
						return 0, ErrReplicatedTransactionConflict
					}
				}
			}
		}
	}
	var affected int64
	for _, target := range targets {
		rels := tr.kv[target.Route.Group]
		for _, batch := range target.Batches {
			m := rels[batch.Relation]
			for _, mut := range batch.Mutations {
				switch mut.Kind {
				case replication.MutationPutAbsent, replication.MutationPut, replication.MutationPutDigestEqual, replication.MutationPutAbsentOrEqual:
					m[string(mut.Key)] = append([]byte(nil), mut.Value...)
					affected++
				case replication.MutationDelete, replication.MutationDeleteDigestEqual:
					delete(m, string(mut.Key))
					affected++
				case replication.MutationCheckDigestEqual, replication.MutationCheckAbsent:
					// read-only guard: 0 affected rows
				}
			}
		}
	}
	return affected, nil
}
