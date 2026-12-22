package gateway

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/rafttransport"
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

// TestOnConflictReturningNeedsATransaction checks that only the statement's
// own transaction runs ON CONFLICT with RETURNING.
func TestOnConflictReturningNeedsATransaction(t *testing.T) {
	cluster, _ := newRF3DMLCluster(t)
	key := cluster.findKeysOnShard("left", "ocret", 1)[0]
	client := openSQLDiagnosticWireSession(t, newStandaloneRF3PGWireServer(t, cluster))
	for _, action := range []string{"NOTHING", "UPDATE SET n = EXCLUDED.n"} {
		insert := fmt.Sprintf(`INSERT INTO archive_noidx (id, n) VALUES ('%s', 10) ON CONFLICT (id) DO %s RETURNING id`, key, action)
		requireWireSQLState(t, insert, client.query(t, insert), "0A000")
		_, _, err := cluster.planner.planReplicatedSQLTransactionWithData(
			rf3TestAuthContext(t), cluster.snapshot, []Query{{SQL: insert, Class: ClassBatch}},
			cluster.planner.profileFor(ClassBatch), cluster.data,
		)
		if !errors.Is(err, ErrReplicatedSQLTransactionUnsupported) {
			t.Errorf("%s: planned a direct write: %v", insert, err)
		}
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

	exec, _ := buildFKTestSnapshot(t, []struct {
		name string
		ddl  string
	}{
		{"parents", parentsDDL},
		{"items", itemsDDL},
	}, true)

	authority := serviceauthz.Authority{Node: rafttransport.NodeID{0x88}, Generation: 1}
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
