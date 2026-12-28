package driver_test

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	vdbdriver "github.com/thesyncim/vibedb/sql/driver"
)

func TestCompatOLTPTimestampsOrderingNonUTCAndSchemaScanning(t *testing.T) {
	db, _ := openCompatOLTPDB(t)

	if _, err := db.Exec(`INSERT INTO workspaces (id, name) VALUES ($1, $2)`, "ws-ts", "Timestamp WS"); err != nil {
		t.Fatalf("seed workspace: %v", err)
	}

	// Non-UTC timezone + whole-second vs fractional-microsecond ordering check:
	// Under fixed-width UTC microseconds, 12:00:00.000000Z MUST sort BEFORE 12:00:00.500000Z
	// (RFC3339Nano would invert them because 'Z' > '.').
	tzMinus3 := time.FixedZone("UTC-3", -3*3600)
	tWhole := time.Date(2026, 7, 1, 9, 0, 0, 0, tzMinus3)         // 12:00:00.000000Z
	tFrac := time.Date(2026, 7, 1, 12, 0, 0, 500000000, time.UTC) // 12:00:00.500000Z
	tEarly := time.Date(2026, 7, 1, 11, 59, 59, 900000000, time.UTC)

	for _, p := range []struct {
		id string
		ts time.Time
	}{
		{"ts-frac", tFrac},
		{"ts-whole", tWhole},
		{"ts-early", tEarly},
	} {
		var retID string
		var retCreated time.Time
		if err := db.QueryRow(
			`INSERT INTO projects (id, workspace_id, title, created_at) VALUES ($1, 'ws-ts', $1, $2) RETURNING id, created_at`,
			p.id, p.ts,
		).Scan(&retID, &retCreated); err != nil {
			t.Fatalf("insert+RETURNING %s: %v", p.id, err)
		}
		if retID != p.id || !retCreated.Equal(p.ts) || retCreated.Location() != time.UTC {
			t.Fatalf("RETURNING %s = (%q, %v loc=%v), want (%q, %v UTC)", p.id, retID, retCreated, retCreated.Location(), p.id, p.ts.UTC())
		}
	}

	rows, err := db.Query(`SELECT id, created_at FROM projects WHERE workspace_id = $1 ORDER BY created_at ASC`, "ws-ts")
	if err != nil {
		t.Fatalf("order by created_at ASC: %v", err)
	}
	defer rows.Close()
	var order []string
	var times []time.Time
	for rows.Next() {
		var id string
		var ts time.Time
		if err := rows.Scan(&id, &ts); err != nil {
			t.Fatalf("scan ordered timestamp: %v", err)
		}
		order = append(order, id)
		times = append(times, ts)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("ordered rows.Err: %v", err)
	}
	wantOrder := []string{"ts-early", "ts-whole", "ts-frac"}
	if strings.Join(order, ",") != strings.Join(wantOrder, ",") {
		t.Fatalf("ORDER BY created_at ASC = %v (%v), want %v", order, times, wantOrder)
	}

	// Planned-schema timestamp scanning across expressions, derived wildcards, and CTE shadowing.
	var nowVal time.Time
	if err := db.QueryRow(`SELECT NOW()`).Scan(&nowVal); err != nil {
		t.Fatalf("SELECT NOW() into time.Time: %v", err)
	}
	if time.Since(nowVal).Abs() > time.Minute {
		t.Fatalf("SELECT NOW() out of range: %v", nowVal)
	}

	var shifted time.Time
	if err := db.QueryRow(`SELECT created_at + INTERVAL '1 hour' FROM projects WHERE id = $1`, "ts-whole").Scan(&shifted); err != nil {
		t.Fatalf("SELECT created_at + INTERVAL into time.Time: %v", err)
	}
	if !shifted.Equal(tWhole.Add(time.Hour)) {
		t.Fatalf("created_at + 1h = %v, want %v", shifted, tWhole.Add(time.Hour))
	}

	if _, err := db.Exec(`INSERT INTO sync_leases (name) VALUES ('ts-lease')`); err != nil {
		t.Fatalf("seed ts-lease: %v", err)
	}
	var runID int64
	if err := db.QueryRow(`INSERT INTO sync_runs (lease_name, status) VALUES ('ts-lease', 'running') RETURNING id`).Scan(&runID); err != nil {
		t.Fatalf("seed sync_run: %v", err)
	}
	var coalesced time.Time
	if err := db.QueryRow(`SELECT COALESCE(finished_at, NOW()) FROM sync_runs WHERE id = $1`, runID).Scan(&coalesced); err != nil {
		t.Fatalf("SELECT COALESCE(finished_at, NOW()) into time.Time: %v", err)
	}
	if time.Since(coalesced).Abs() > time.Minute {
		t.Fatalf("COALESCE(finished_at, NOW()) out of range: %v", coalesced)
	}

	// Derived wildcard projection + trailing timestamp column (`SELECT d.*, d.created_at`).
	var dID string
	var dCreated1, dCreated2 time.Time
	if err := db.QueryRow(`
		SELECT d.*, d.created_at
		FROM (SELECT id, created_at FROM projects WHERE id = $1) d
	`, "ts-whole").Scan(&dID, &dCreated1, &dCreated2); err != nil {
		t.Fatalf("SELECT d.*, d.created_at: %v", err)
	}
	if dID != "ts-whole" || !dCreated1.Equal(tWhole) || !dCreated2.Equal(tWhole) {
		t.Fatalf("derived wildcard scan = (%q, %v, %v), want (ts-whole, %v, %v)", dID, dCreated1, dCreated2, tWhole, tWhole)
	}

	// CTE shadowing a catalog table name MUST NOT mis-tag a text column as TIMESTAMPTZ.
	var shadowed string
	if err := db.QueryRow(`
		WITH projects AS (SELECT 'not-a-timestamp' AS created_at)
		SELECT created_at FROM projects
	`).Scan(&shadowed); err != nil {
		t.Fatalf("CTE shadowing projects.created_at: %v", err)
	}
	if shadowed != "not-a-timestamp" {
		t.Fatalf("CTE shadowed value = %q, want not-a-timestamp", shadowed)
	}

	// Canonical timestamp ordering & >= comparisons mixing string literal, TIMESTAMP literal,
	// ::timestamptz cast, TO_TIMESTAMP(), date_trunc('day', NOW()), NOW(), and bound time.Time.
	if _, err := db.Exec(`CREATE TABLE ts_events (id TEXT PRIMARY KEY, occurred_at TIMESTAMPTZ NOT NULL)`); err != nil {
		t.Fatalf("create ts_events: %v", err)
	}
	if _, err := db.Exec(`CREATE INDEX idx_ts_events_at ON ts_events (occurred_at)`); err != nil {
		t.Fatalf("create idx_ts_events_at: %v", err)
	}
	// 2025-06-01T12:00:00Z = unix 1748779200.
	if _, err := db.Exec(`INSERT INTO ts_events (id, occurred_at) VALUES ('e1-lit', '2025-06-01 12:00:00+00')`); err != nil {
		t.Fatalf("insert e1-lit: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO ts_events (id, occurred_at) VALUES ('e2-cast', '2025-06-01 12:00:00.125+00'::timestamptz)`); err != nil {
		t.Fatalf("insert e2-cast: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO ts_events (id, occurred_at) VALUES ('e3-typed', TIMESTAMP '2025-06-01 12:00:00.250000+00')`); err != nil {
		t.Fatalf("insert e3-typed: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO ts_events (id, occurred_at) VALUES ('e4-epoch', TO_TIMESTAMP(1748779200.5))`); err != nil {
		t.Fatalf("insert e4-epoch: %v", err)
	}
	boundTS := time.Date(2025, 6, 1, 9, 0, 0, 750000000, tzMinus3) // 12:00:00.750000Z
	if _, err := db.Exec(`INSERT INTO ts_events (id, occurred_at) VALUES ('e5-bound', $1)`, boundTS); err != nil {
		t.Fatalf("insert e5-bound: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO ts_events (id, occurred_at) VALUES ('e6-daystart-plus-half', date_trunc('day', NOW()) + INTERVAL '500 milliseconds')`); err != nil {
		t.Fatalf("insert e6-daystart-plus-half: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO ts_events (id, occurred_at) VALUES ('e7-now', NOW())`); err != nil {
		t.Fatalf("insert e7-now: %v", err)
	}

	evRows, err := db.Query(`SELECT id FROM ts_events ORDER BY occurred_at ASC`)
	if err != nil {
		t.Fatalf("order ts_events: %v", err)
	}
	var evOrder []string
	for evRows.Next() {
		var id string
		if err := evRows.Scan(&id); err != nil {
			evRows.Close()
			t.Fatalf("scan ts_events id: %v", err)
		}
		evOrder = append(evOrder, id)
	}
	evRows.Close()
	wantEvOrder := []string{"e1-lit", "e2-cast", "e3-typed", "e4-epoch", "e5-bound", "e6-daystart-plus-half", "e7-now"}
	if strings.Join(evOrder, ",") != strings.Join(wantEvOrder, ",") {
		t.Fatalf("ts_events ORDER BY occurred_at ASC = %v, want %v", evOrder, wantEvOrder)
	}

	// Range >= date_trunc('day', NOW()) MUST include first-second row e6-daystart-plus-half AND e7-now.
	var todayCount int
	if err := db.QueryRow(`SELECT COUNT(*) FROM ts_events WHERE occurred_at >= date_trunc('day', NOW())`).Scan(&todayCount); err != nil || todayCount != 2 {
		t.Fatalf("COUNT(occurred_at >= date_trunc('day', NOW())) = %d (err=%v), want 2", todayCount, err)
	}
	// Range >= TIMESTAMP '2025-06-01 12:00:00+00' and ::timestamptz cast MUST match all 7 rows.
	var geTypedCount, geCastCount int
	if err := db.QueryRow(`SELECT COUNT(*) FROM ts_events WHERE occurred_at >= TIMESTAMP '2025-06-01 12:00:00+00'`).Scan(&geTypedCount); err != nil || geTypedCount != 7 {
		t.Fatalf("COUNT(occurred_at >= TIMESTAMP '2025-06-01 12:00:00+00') = %d (err=%v), want 7", geTypedCount, err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM ts_events WHERE occurred_at >= '2025-06-01 12:00:00+00'::timestamptz`).Scan(&geCastCount); err != nil || geCastCount != 7 {
		t.Fatalf("COUNT(occurred_at >= '2025-06-01 12:00:00+00'::timestamptz) = %d (err=%v), want 7", geCastCount, err)
	}

	// Unified zoneless ISO-T layouts ('2024-01-01T10:00:00'::timestamp and TIMESTAMP '2024-01-01T10:00:00').
	wantISO := time.Date(2024, 1, 1, 10, 0, 0, 0, time.UTC)
	for _, expr := range []string{`'2024-01-01T10:00:00'::timestamp`, `TIMESTAMP '2024-01-01T10:00:00'`} {
		var got time.Time
		if err := db.QueryRow(`SELECT ` + expr).Scan(&got); err != nil || !got.Equal(wantISO) {
			t.Fatalf("SELECT %s = (%v, %v), want %v", expr, got, err, wantISO)
		}
	}

	// Folded TIMESTAMP literals preserve ExprCompare / ExprBetween / ExprIn index pushdown.
	var explainPlan string
	if err := db.QueryRow(`EXPLAIN SELECT id FROM ts_events WHERE occurred_at >= TIMESTAMP '2025-06-01 12:00:00+00'`).Scan(&explainPlan); err != nil {
		t.Fatalf("EXPLAIN range pushdown: %v", err)
	}
	if !strings.Contains(explainPlan, "idx_ts_events_at") && !strings.Contains(strings.ToLower(explainPlan), "index") {
		t.Fatalf("EXPLAIN lost index pushdown on TIMESTAMP literal predicate: %s", explainPlan)
	}
	var betweenCount, inCount int
	if err := db.QueryRow(`SELECT COUNT(*) FROM ts_events WHERE occurred_at BETWEEN TIMESTAMP '2025-06-01 12:00:00+00' AND TIMESTAMP '2025-06-01 12:00:00.5+00'`).Scan(&betweenCount); err != nil || betweenCount != 4 {
		t.Fatalf("BETWEEN TIMESTAMP count = %d (err=%v), want 4", betweenCount, err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM ts_events WHERE occurred_at IN (TIMESTAMP '2025-06-01 12:00:00+00', '2025-06-01 12:00:00.5+00')`).Scan(&inCount); err != nil || inCount != 2 {
		t.Fatalf("IN TIMESTAMP count = %d (err=%v), want 2", inCount, err)
	}

	// Symmetric TIMESTAMPTZ insert-then-select parity (identical literal, bound string param, and TIMESTAMP literal).
	if _, err := db.Exec(`INSERT INTO ts_events (id, occurred_at) VALUES ('e-sym', '2024-01-01 10:00:00+00')`); err != nil {
		t.Fatalf("insert e-sym: %v", err)
	}
	var symID string
	if err := db.QueryRow(`SELECT id FROM ts_events WHERE occurred_at = '2024-01-01 10:00:00+00'`).Scan(&symID); err != nil || symID != "e-sym" {
		t.Fatalf("TIMESTAMPTZ literal equality got (%q, %v), want e-sym", symID, err)
	}
	symID = ""
	if err := db.QueryRow(`SELECT id FROM ts_events WHERE occurred_at = $1`, "2024-01-01 10:00:00+00").Scan(&symID); err != nil || symID != "e-sym" {
		t.Fatalf("TIMESTAMPTZ string param equality got (%q, %v), want e-sym", symID, err)
	}
	symID = ""
	if err := db.QueryRow(`SELECT id FROM ts_events WHERE occurred_at = TIMESTAMP '2024-01-01 10:00:00+00'`).Scan(&symID); err != nil || symID != "e-sym" {
		t.Fatalf("TIMESTAMPTZ typed literal equality got (%q, %v), want e-sym", symID, err)
	}

	// Symmetric TIMESTAMP WITHOUT TIME ZONE insert-then-select parity (plain string, TIMESTAMP literal, cast, and bound param).
	if _, err := db.Exec(`CREATE TABLE local_ts_events (id TEXT PRIMARY KEY, local_ts TIMESTAMP NOT NULL)`); err != nil {
		t.Fatalf("create local_ts_events: %v", err)
	}
	if _, err := db.Exec(`CREATE INDEX idx_local_ts_events ON local_ts_events (local_ts)`); err != nil {
		t.Fatalf("create idx_local_ts_events: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO local_ts_events (id, local_ts) VALUES ('l1', '2024-01-01 10:00:00')`); err != nil {
		t.Fatalf("insert local_ts_events: %v", err)
	}
	for _, tc := range []struct {
		name string
		sql  string
		args []any
	}{
		{"plain literal", `SELECT id FROM local_ts_events WHERE local_ts = '2024-01-01 10:00:00'`, nil},
		{"TIMESTAMP literal", `SELECT id FROM local_ts_events WHERE local_ts = TIMESTAMP '2024-01-01 10:00:00'`, nil},
		{"ISO-T cast", `SELECT id FROM local_ts_events WHERE local_ts = '2024-01-01T10:00:00'::timestamp`, nil},
		{"string param", `SELECT id FROM local_ts_events WHERE local_ts = $1`, []any{"2024-01-01 10:00:00"}},
		{"time.Time param", `SELECT id FROM local_ts_events WHERE local_ts = $1`, []any{wantISO}},
	} {
		var gotID string
		if err := db.QueryRow(tc.sql, tc.args...).Scan(&gotID); err != nil || gotID != "l1" {
			t.Fatalf("TIMESTAMP WITHOUT TZ %s got (%q, %v), want l1", tc.name, gotID, err)
		}
	}
}

func TestCompatOLTPNumberedParametersEdgeCasesAndRuntimeSessionAPI(t *testing.T) {
	ctx := context.Background()
	db, _ := openCompatOLTPDB(t)

	if _, err := db.Exec(`INSERT INTO workspaces (id, name) VALUES ($1, $2)`, "ws-p", "Param WS"); err != nil {
		t.Fatalf("seed workspace: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO projects (id, workspace_id, title, meta) VALUES ($1, $2, $3, $4::jsonb)`,
		"proj-p", "ws-p", "Dollar $1 Literal", `{"k1":"v1","k2":"v2"}`); err != nil {
		t.Fatalf("seed project: %v", err)
	}

	// 1. Out-of-order, repeated, string literal containing '$1', dollar-quoted string containing '$2',
	//    SQL comments containing '$9', and JSONB ?| operator alongside numbered parameters.
	var id, lit, dq string
	err := db.QueryRow(`
		SELECT id, '$1-literal', $$dollar-$2-quote$$ -- $9 comment
		/* $8 block comment */
		FROM projects
		WHERE workspace_id = $2 AND id = $1 AND meta ?| ARRAY['k1', 'missing'] AND id = $1
	`, "proj-p", "ws-p").Scan(&id, &lit, &dq)
	if err != nil {
		t.Fatalf("numbered params edge query: %v", err)
	}
	if id != "proj-p" || lit != "$1-literal" || dq != "dollar-$2-quote" {
		t.Fatalf("got (%q, %q, %q), want (proj-p, $1-literal, dollar-$2-quote)", id, lit, dq)
	}

	// 2. Multi-digit numbered parameters ($10, $11) out of order and repeated.
	var p11, p10, p1, p10Again string
	if err := db.QueryRow(
		`SELECT $11, $10, $1, $10 WHERE $2 = 'b' AND $3 = 'c' AND $4 = 'd' AND $5 = 'e' AND $6 = 'f' AND $7 = 'g' AND $8 = 'h' AND $9 = 'i'`,
		"a", "b", "c", "d", "e", "f", "g", "h", "i", "ten", "eleven",
	).Scan(&p11, &p10, &p1, &p10Again); err != nil {
		t.Fatalf("$10/$11 query: %v", err)
	}
	if p11 != "eleven" || p10 != "ten" || p1 != "a" || p10Again != "ten" {
		t.Fatalf("$10/$11 got (%q, %q, %q, %q)", p11, p10, p1, p10Again)
	}

	// 3. Mutation CTE with numbered parameters (including repeated $1 across CTE body and outer SELECT).
	var cteID, cteName string
	if err := db.QueryRow(`
		WITH inserted AS (
			INSERT INTO workspaces (id, name) VALUES ($1, $2) RETURNING id, name
		)
		SELECT id, name FROM inserted WHERE id = $1
	`, "ws-cte", "CTE Workspace").Scan(&cteID, &cteName); err != nil {
		t.Fatalf("mutation CTE with numbered params: %v", err)
	}
	if cteID != "ws-cte" || cteName != "CTE Workspace" {
		t.Fatalf("mutation CTE got (%q, %q), want (ws-cte, CTE Workspace)", cteID, cteName)
	}

	// 4. Reject $0, $1abc invalid suffix, mixed '?' / '$1', numbered gaps ($1, $3), and missing args.
	for _, badSQL := range []string{
		`SELECT id FROM projects WHERE id = $0`,
		`SELECT id FROM projects WHERE id = $1abc`,
		`SELECT id FROM projects WHERE id = $1 AND workspace_id = ?`,
		`SELECT $1, $3`,
	} {
		if _, err := db.Prepare(badSQL); err == nil {
			t.Fatalf("expected prepare error for %q", badSQL)
		}
	}
	if _, err := db.Query(`SELECT $1, $2`, "only-one"); err == nil {
		t.Fatalf("expected argument count error when $2 is referenced with 1 arg")
	}
	// Surplus arguments MUST be rejected on Query, Exec, and prepared statements (never silently dropped).
	if _, err := db.Query(`SELECT $1`, 1, 2); err == nil {
		t.Fatalf("expected argument count error for db.Query(SELECT $1, 1, 2)")
	}
	if _, err := db.Exec(`INSERT INTO workspaces (id, name) VALUES ($1, 'x')`, "ws-surplus", "extra"); err == nil {
		t.Fatalf("expected argument count error for db.Exec with surplus argument")
	}
	surplusQueryStmt, err := db.Prepare(`SELECT $1`)
	if err != nil {
		t.Fatalf("prepare SELECT $1: %v", err)
	}
	defer surplusQueryStmt.Close()
	if _, err := surplusQueryStmt.Query(1, 2); err == nil {
		t.Fatalf("expected argument count error for stmt.Query(1, 2)")
	}
	surplusExecStmt, err := db.Prepare(`INSERT INTO workspaces (id, name) VALUES ($1, 'x')`)
	if err != nil {
		t.Fatalf("prepare INSERT $1: %v", err)
	}
	defer surplusExecStmt.Close()
	if _, err := surplusExecStmt.Exec("ws-surplus-2", "extra"); err == nil {
		t.Fatalf("expected argument count error for stmt.Exec with surplus argument")
	}
	// Quoted identifier containing embedded '$' (e.g. "a$b$") alongside numbered parameters.
	if _, err := db.Exec(`CREATE TABLE dollar_idents (id TEXT PRIMARY KEY, "a$b$" TEXT NOT NULL)`); err != nil {
		t.Fatalf("create dollar_idents: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO dollar_idents (id, "a$b$") VALUES ($1, $2)`, "d1", "ok-dollar"); err != nil {
		t.Fatalf("insert dollar_idents: %v", err)
	}
	var gotDollarCol, gotParamVal string
	if err := db.QueryRow(`SELECT "a$b$", $1 FROM dollar_idents WHERE id = $2`, "p-ok", "d1").Scan(&gotDollarCol, &gotParamVal); err != nil {
		t.Fatalf("select \"a$b$\" with $1/$2: %v", err)
	}
	if gotDollarCol != "ok-dollar" || gotParamVal != "p-ok" {
		t.Fatalf("dollar_idents got (%q, %q), want (ok-dollar, p-ok)", gotDollarCol, gotParamVal)
	}

	// 4b. Same-connection consecutive numbered queries that rewrite to identical '?' text
	//     MUST never alias paramOrder or swap arguments.
	db.SetMaxOpenConns(1)
	var a1, a2, b1, b2 string
	if err := db.QueryRow(`SELECT $1, $2`, "first", "second").Scan(&a1, &a2); err != nil {
		t.Fatalf("SELECT $1, $2: %v", err)
	}
	if err := db.QueryRow(`SELECT $2, $1`, "first", "second").Scan(&b1, &b2); err != nil {
		t.Fatalf("SELECT $2, $1: %v", err)
	}
	if a1 != "first" || a2 != "second" || b1 != "second" || b2 != "first" {
		t.Fatalf("same-conn $1/$2 vs $2/$1 got (%q,%q) then (%q,%q)", a1, a2, b1, b2)
	}
	var eqSame, eqDiff bool
	if err := db.QueryRow(`SELECT $1 = $1`, "x").Scan(&eqSame); err != nil || !eqSame {
		t.Fatalf("SELECT $1 = $1 got (%v, %v), want (true, nil)", eqSame, err)
	}
	if err := db.QueryRow(`SELECT $1 = $2`, "x", "y").Scan(&eqDiff); err != nil || eqDiff {
		t.Fatalf("SELECT $1 = $2 got (%v, %v), want (false, nil)", eqDiff, err)
	}

	// 5. Direct runtime Session API: NumParams, ParamKind, ParamType, conflicting repeated kind rejection,
	//    and CaptureMutationInto with repeated numbered parameters.
	dbPath := filepath.Join(t.TempDir(), "runtime_params.vdb")
	rawDB, err := vdbdriver.Open(dbPath)
	if err != nil {
		t.Fatalf("driver.Open: %v", err)
	}
	defer rawDB.Close()
	sess, err := rawDB.NewSession(ctx)
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	defer sess.Close()
	for _, ddl := range []string{
		`CREATE TABLE kv (id TEXT PRIMARY KEY, val TEXT NOT NULL)`,
		`INSERT INTO kv (id, val) VALUES ('k1', 'v1')`,
	} {
		p, err := sess.Prepare(ctx, ddl)
		if err != nil {
			t.Fatalf("prepare %q: %v", ddl, err)
		}
		if _, err := p.Exec(ctx, nil); err != nil {
			_ = p.Close()
			t.Fatalf("exec %q: %v", ddl, err)
		}
		_ = p.Close()
	}

	repPrep, err := sess.Prepare(ctx, `UPDATE kv SET val = $2 WHERE id = $1 OR val = $2`)
	if err != nil {
		t.Fatalf("Session.Prepare repeated numbered params: %v", err)
	}
	if got := repPrep.NumParams(); got != 2 {
		t.Fatalf("Prepared.NumParams() = %d, want 2", got)
	}
	if repPrep.ParamKind(0) != vdbdriver.ParamScalar || repPrep.ParamKind(1) != vdbdriver.ParamScalar {
		t.Fatalf("ParamKinds = (%v, %v), want (ParamScalar, ParamScalar)", repPrep.ParamKind(0), repPrep.ParamKind(1))
	}
	captured := 0
	if err := repPrep.CaptureMutationInto(ctx, []any{"k1", "v2"}, func(key, doc []byte) error {
		captured++
		return nil
	}); err != nil {
		t.Fatalf("CaptureMutationInto repeated numbered params: %v", err)
	}
	if captured != 1 {
		t.Fatalf("CaptureMutationInto captured %d rows, want 1", captured)
	}
	// Surplus arguments MUST be rejected across Prepared.Exec, CaptureMutationInto, CaptureMutationImagesInto, and Prepared.Query.
	if _, err := repPrep.Exec(ctx, []any{"k1", "v2", "extra"}); err == nil {
		t.Fatalf("expected argument count error for Prepared.Exec with surplus arg")
	}
	if err := repPrep.CaptureMutationInto(ctx, []any{"k1", "v2", "extra"}, func(key, doc []byte) error {
		return nil
	}); err == nil {
		t.Fatalf("expected argument count error for Prepared.CaptureMutationInto with surplus arg")
	}
	if err := repPrep.CaptureMutationImagesInto(ctx, []any{"k1", "v2", "extra"}, func(key, before, after []byte) error {
		return nil
	}); err == nil {
		t.Fatalf("expected argument count error for Prepared.CaptureMutationImagesInto with surplus arg")
	}
	_ = repPrep.Close()

	selPrep, err := sess.Prepare(ctx, `SELECT $1`)
	if err != nil {
		t.Fatalf("Session.Prepare SELECT $1: %v", err)
	}
	if _, err := selPrep.Query(ctx, []any{1, 2}); err == nil {
		t.Fatalf("expected argument count error for Prepared.Query(SELECT $1, 1, 2)")
	}
	_ = selPrep.Close()

	// Conflicting document vs scalar kind on the same numbered parameter MUST be rejected at prepare.
	if _, err := sess.Prepare(ctx, `INSERT INTO kv VALUES ($1) ON CONFLICT (id) DO UPDATE SET val = $1`); err == nil {
		t.Fatalf("expected prepare error when $1 is used as both JSON document and scalar")
	}
}

func TestCompatOLTPDMLTimestampParamSlotsAndCanonicalParity(t *testing.T) {
	ctx := context.Background()
	db, _ := openCompatOLTPDB(t)

	// 1. DML param slot accuracy: UPDATE/DELETE/ON CONFLICT must canonicalize ONLY
	//    timestamp comparison parameters and NEVER rewrite date-shaped TEXT column values.
	if _, err := db.Exec(`CREATE TABLE ts_notes (id TEXT PRIMARY KEY, note TEXT NOT NULL, occurred_at TIMESTAMPTZ NOT NULL)`); err != nil {
		t.Fatalf("create ts_notes: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO ts_notes (id, note, occurred_at) VALUES ('n1', 'initial', '2024-06-01 10:00:00+00')`); err != nil {
		t.Fatalf("seed ts_notes n1: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO ts_notes (id, note, occurred_at) VALUES ('n2', 'early', '2024-05-01 10:00:00+00')`); err != nil {
		t.Fatalf("seed ts_notes n2: %v", err)
	}

	// 1a. Numbered $1/$2 UPDATE: $1 is date-shaped TEXT note, $2 is non-canonical TIMESTAMPTZ predicate.
	res, err := db.Exec(`UPDATE ts_notes SET note = $1 WHERE occurred_at >= $2`, "2024-01-01", "2024-06-01 10:00:00+00")
	if err != nil {
		t.Fatalf("UPDATE $1/$2: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("UPDATE $1/$2 RowsAffected = %d, want 1", n)
	}
	var gotNote string
	if err := db.QueryRow(`SELECT note FROM ts_notes WHERE id = 'n1'`).Scan(&gotNote); err != nil || gotNote != "2024-01-01" {
		t.Fatalf("UPDATE $1/$2 note = (%q, %v), want literal '2024-01-01'", gotNote, err)
	}

	// 1b. Positional '?' UPDATE: ?#0 is date-shaped TEXT note, ?#1 is non-canonical TIMESTAMPTZ predicate.
	res, err = db.Exec(`UPDATE ts_notes SET note = ? WHERE occurred_at >= ?`, "2024-01-02", "2024-06-01 10:00:00+00")
	if err != nil {
		t.Fatalf("UPDATE ?/?: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("UPDATE ?/? RowsAffected = %d, want 1", n)
	}
	if err := db.QueryRow(`SELECT note FROM ts_notes WHERE id = 'n1'`).Scan(&gotNote); err != nil || gotNote != "2024-01-02" {
		t.Fatalf("UPDATE ?/? note = (%q, %v), want literal '2024-01-02'", gotNote, err)
	}

	// 1c. Reversed $2/$1 UPDATE.
	res, err = db.Exec(`UPDATE ts_notes SET note = $2 WHERE occurred_at >= $1`, "2024-06-01 10:00:00+00", "2024-01-03")
	if err != nil {
		t.Fatalf("UPDATE $2/$1: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("UPDATE $2/$1 RowsAffected = %d, want 1", n)
	}
	if err := db.QueryRow(`SELECT note FROM ts_notes WHERE id = 'n1'`).Scan(&gotNote); err != nil || gotNote != "2024-01-03" {
		t.Fatalf("UPDATE $2/$1 note = (%q, %v), want literal '2024-01-03'", gotNote, err)
	}

	// 1d. Repeated $1 in BOTH TEXT SET and TIMESTAMPTZ WHERE: SET stays raw literal while WHERE canonicalizes!
	res, err = db.Exec(`UPDATE ts_notes SET note = $1 WHERE occurred_at >= $1`, "2024-06-01 10:00:00+00")
	if err != nil {
		t.Fatalf("UPDATE repeated $1: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("UPDATE repeated $1 RowsAffected = %d, want 1", n)
	}
	if err := db.QueryRow(`SELECT note FROM ts_notes WHERE id = 'n1'`).Scan(&gotNote); err != nil || gotNote != "2024-06-01 10:00:00+00" {
		t.Fatalf("UPDATE repeated $1 note = (%q, %v), want raw '2024-06-01 10:00:00+00'", gotNote, err)
	}

	// 1e. INSERT ... ON CONFLICT DO UPDATE SET note = $4 WHERE ts_notes.occurred_at >= $5.
	res, err = db.Exec(`
		INSERT INTO ts_notes (id, note, occurred_at) VALUES ($1, $2, $3)
		ON CONFLICT (id) DO UPDATE SET note = $4 WHERE ts_notes.occurred_at >= $5
	`, "n1", "ignored", "2024-06-01 10:00:00+00", "2024-01-04", "2024-06-01 10:00:00+00")
	if err != nil {
		t.Fatalf("ON CONFLICT WHERE timestamp param: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("ON CONFLICT WHERE RowsAffected = %d, want 1", n)
	}
	if err := db.QueryRow(`SELECT note FROM ts_notes WHERE id = 'n1'`).Scan(&gotNote); err != nil || gotNote != "2024-01-04" {
		t.Fatalf("ON CONFLICT note = (%q, %v), want literal '2024-01-04'", gotNote, err)
	}

	// 1e-2. INSERT ... SELECT ... WHERE occurred_at >= $2 ON CONFLICT (id) DO UPDATE SET note = $3 WHERE ts_notes.occurred_at >= $4.
	res, err = db.Exec(`
		INSERT INTO ts_notes (id, note, occurred_at)
		SELECT id, $1, occurred_at FROM ts_notes WHERE occurred_at >= $2
		ON CONFLICT (id) DO UPDATE SET note = $3 WHERE ts_notes.occurred_at >= $4
	`, "2024-01-09", "2024-06-01 10:00:00+00", "2024-01-05", "2024-06-01 10:00:00+00")
	if err != nil {
		t.Fatalf("INSERT SELECT ON CONFLICT WHERE timestamp params: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("INSERT SELECT ON CONFLICT RowsAffected = %d, want 1", n)
	}
	if err := db.QueryRow(`SELECT note FROM ts_notes WHERE id = 'n1'`).Scan(&gotNote); err != nil || gotNote != "2024-01-05" {
		t.Fatalf("INSERT SELECT ON CONFLICT note = (%q, %v), want literal '2024-01-05'", gotNote, err)
	}

	// 1f. 3-level nested subquery with params at every level (zero cumulative paramBase double-counting).
	var nestedID string
	if err := db.QueryRow(`
		SELECT id FROM ts_notes
		WHERE note = $1
		  AND id IN (
		    SELECT id FROM ts_notes
		    WHERE occurred_at >= $2
		      AND id IN (
		        SELECT id FROM ts_notes
		        WHERE note <> $3 AND occurred_at <= $4
		      )
		  )
	`, "2024-01-05", "2024-06-01 09:00:00+00", "2024-01-01", "2024-06-01 11:00:00+00").Scan(&nestedID); err != nil || nestedID != "n1" {
		t.Fatalf("3-level nested subquery got (%q, %v), want n1", nestedID, err)
	}

	// 1g. LIKE predicate on timestamp column is NOT rewritten as a comparison.
	var likeID string
	if err := db.QueryRow(`SELECT id FROM ts_notes WHERE occurred_at LIKE '2024-06-01%'`).Scan(&likeID); err != nil || likeID != "n1" {
		t.Fatalf("LIKE on timestamp column got (%q, %v), want n1", likeID, err)
	}

	// 1h. DELETE with text + timestamp params.
	res, err = db.Exec(`DELETE FROM ts_notes WHERE note = $1 AND occurred_at >= $2`, "early", "2024-05-01 10:00:00+00")
	if err != nil {
		t.Fatalf("DELETE with text+timestamp params: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("DELETE RowsAffected = %d, want 1", n)
	}

	// 2. Write coercion runs BEFORE PK extraction for both TIMESTAMPTZ and TIMESTAMP WITHOUT TIME ZONE.
	if _, err := db.Exec(`CREATE TABLE ts_pk (ts TIMESTAMPTZ PRIMARY KEY, v TEXT)`); err != nil {
		t.Fatalf("create ts_pk: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO ts_pk (ts, v) VALUES ('2024-01-01 10:00:00+00', 'first')`); err != nil {
		t.Fatalf("insert ts_pk first: %v", err)
	}
	_, dupTZErr := db.Exec(`INSERT INTO ts_pk (ts, v) VALUES ('2024-01-01T10:00:00Z', 'dup')`)
	if !errors.Is(dupTZErr, vdbdriver.ErrDuplicatePrimaryKey) {
		t.Fatalf("TIMESTAMPTZ PK duplicate with alternate spelling err = %v, want ErrDuplicatePrimaryKey", dupTZErr)
	}

	if _, err := db.Exec(`CREATE TABLE local_ts_pk (ts TIMESTAMP PRIMARY KEY, v TEXT)`); err != nil {
		t.Fatalf("create local_ts_pk: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO local_ts_pk (ts, v) VALUES ('2024-01-01 10:00:00', 'first')`); err != nil {
		t.Fatalf("insert local_ts_pk first: %v", err)
	}
	_, dupLocalErr := db.Exec(`INSERT INTO local_ts_pk (ts, v) VALUES ('2024-01-01T10:00:00Z', 'dup')`)
	if !errors.Is(dupLocalErr, vdbdriver.ErrDuplicatePrimaryKey) {
		t.Fatalf("TIMESTAMP PK duplicate with alternate spelling err = %v, want ErrDuplicatePrimaryKey", dupLocalErr)
	}

	// 3. Single-spelling TIMESTAMP WITHOUT TIME ZONE parity across derived tables, CTEs,
	//    explicit CTE column aliases, column::timestamp casts, and mutation CTEs.
	if _, err := db.Exec(`CREATE TABLE local_ts_ext (id TEXT PRIMARY KEY, local_ts TIMESTAMP NOT NULL, raw_ts TEXT NOT NULL)`); err != nil {
		t.Fatalf("create local_ts_ext: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO local_ts_ext (id, local_ts, raw_ts) VALUES ('l1', '2024-01-01 10:00:00', '2024-01-01 10:00:00')`); err != nil {
		t.Fatalf("seed local_ts_ext: %v", err)
	}
	for _, tc := range []struct {
		name string
		sql  string
		args []any
	}{
		{"derived TIMESTAMP literal", `SELECT id FROM (SELECT * FROM local_ts_ext) s WHERE s.local_ts = TIMESTAMP '2024-01-01 10:00:00'`, nil},
		{"derived plain literal", `SELECT id FROM (SELECT * FROM local_ts_ext) s WHERE s.local_ts = '2024-01-01 10:00:00'`, nil},
		{"derived string param", `SELECT id FROM (SELECT * FROM local_ts_ext) s WHERE s.local_ts = $1`, []any{"2024-01-01 10:00:00"}},
		{"CTE TIMESTAMP literal", `WITH c AS (SELECT * FROM local_ts_ext) SELECT id FROM c WHERE local_ts = TIMESTAMP '2024-01-01 10:00:00'`, nil},
		{"CTE aliased col param", `WITH c(cid, cts) AS (SELECT id, local_ts FROM local_ts_ext) SELECT cid FROM c WHERE cts = $1`, []any{"2024-01-01 10:00:00"}},
		{"other_col::timestamp", `SELECT id FROM local_ts_ext WHERE local_ts >= raw_ts::timestamp`, nil},
		{"param::timestamp", `SELECT id FROM local_ts_ext WHERE local_ts = $1::timestamp`, []any{"2024-01-01 10:00:00"}},
	} {
		var id string
		if err := db.QueryRow(tc.sql, tc.args...).Scan(&id); err != nil || id != "l1" {
			t.Fatalf("%s got (%q, %v), want l1", tc.name, id, err)
		}
	}

	// Mutation CTE returning timestamp column + filtering outer SELECT on the same non-canonical timestamp param.
	var mutID string
	var mutTS time.Time
	if err := db.QueryRow(`
		WITH u AS (
			UPDATE local_ts_ext SET raw_ts = 'updated' WHERE local_ts = $1 RETURNING id, local_ts
		)
		SELECT id, local_ts FROM u WHERE local_ts = $1
	`, "2024-01-01 10:00:00").Scan(&mutID, &mutTS); err != nil {
		t.Fatalf("mutation CTE timestamp predicate: %v", err)
	}
	wantMutTS := time.Date(2024, 1, 1, 10, 0, 0, 0, time.UTC)
	if mutID != "l1" || !mutTS.Equal(wantMutTS) {
		t.Fatalf("mutation CTE got (%q, %v), want (l1, %v)", mutID, mutTS, wantMutTS)
	}

	// 4. Generated timestamp column receives post-generation canonicalization.
	if _, err := db.Exec(`CREATE TABLE gen_ts_events (id TEXT PRIMARY KEY, raw_ts TEXT NOT NULL, computed_ts TIMESTAMPTZ GENERATED ALWAYS AS (raw_ts) STORED)`); err != nil {
		t.Fatalf("create gen_ts_events: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO gen_ts_events (id, raw_ts) VALUES ('g1', '2024-05-01 08:30:00+00')`); err != nil {
		t.Fatalf("insert gen_ts_events: %v", err)
	}
	var genID string
	var genTS time.Time
	if err := db.QueryRow(`SELECT id, computed_ts FROM gen_ts_events WHERE computed_ts = TIMESTAMP '2024-05-01 08:30:00+00'`).Scan(&genID, &genTS); err != nil {
		t.Fatalf("select generated timestamp column: %v", err)
	}
	wantGenTS := time.Date(2024, 5, 1, 8, 30, 0, 0, time.UTC)
	if genID != "g1" || !genTS.Equal(wantGenTS) {
		t.Fatalf("generated timestamp got (%q, %v), want (g1, %v)", genID, genTS, wantGenTS)
	}

	// 5. Temp table timestamp write coercion (no hasGeneratedColumns guard skipping coercion).
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("db.Conn: %v", err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, `CREATE TEMP TABLE tmp_ts_events (id TEXT PRIMARY KEY, ts TIMESTAMPTZ NOT NULL)`); err != nil {
		t.Fatalf("create temp table: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO tmp_ts_events (id, ts) VALUES ('t1', '2024-05-01 08:30:00+00')`); err != nil {
		t.Fatalf("insert temp table: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `UPDATE tmp_ts_events SET ts = '2024-05-02 09:45:00+00' WHERE ts = TIMESTAMP '2024-05-01 08:30:00+00'`); err != nil {
		t.Fatalf("update temp table: %v", err)
	}
	var tmpID string
	if err := conn.QueryRowContext(ctx, `SELECT id FROM tmp_ts_events WHERE ts = TIMESTAMP '2024-05-02 09:45:00+00'`).Scan(&tmpID); err != nil || tmpID != "t1" {
		t.Fatalf("select temp table coerced timestamp got (%q, %v), want t1", tmpID, err)
	}

	// 6. Direct runtime Session CaptureMutationInto & CaptureMutationImagesInto with DML timestamp params.
	capPath := filepath.Join(t.TempDir(), "ts_capture.vdb")
	capDB, err := vdbdriver.Open(capPath)
	if err != nil {
		t.Fatalf("driver.Open capDB: %v", err)
	}
	defer capDB.Close()
	capSess, err := capDB.NewSession(ctx)
	if err != nil {
		t.Fatalf("NewSession capDB: %v", err)
	}
	defer capSess.Close()
	for _, stmtSQL := range []string{
		`CREATE TABLE ts_cap (id TEXT PRIMARY KEY, note TEXT NOT NULL, occurred_at TIMESTAMPTZ NOT NULL)`,
		`INSERT INTO ts_cap (id, note, occurred_at) VALUES ('c1', 'init', '2024-06-01 10:00:00+00')`,
	} {
		p, err := capSess.Prepare(ctx, stmtSQL)
		if err != nil {
			t.Fatalf("prepare %q: %v", stmtSQL, err)
		}
		if _, err := p.Exec(ctx, nil); err != nil {
			_ = p.Close()
			t.Fatalf("exec %q: %v", stmtSQL, err)
		}
		_ = p.Close()
	}
	capUpd, err := capSess.Prepare(ctx, `UPDATE ts_cap SET note = $1 WHERE occurred_at >= $2`)
	if err != nil {
		t.Fatalf("prepare capUpd: %v", err)
	}
	defer capUpd.Close()
	capCount := 0
	if err := capUpd.CaptureMutationInto(ctx, []any{"2024-01-01", "2024-06-01 10:00:00+00"}, func(key, doc []byte) error {
		capCount++
		return nil
	}); err != nil {
		t.Fatalf("CaptureMutationInto ts_cap: %v", err)
	}
	if capCount != 1 {
		t.Fatalf("CaptureMutationInto captured %d rows, want 1", capCount)
	}
	imgCount := 0
	var afterDoc map[string]any
	if err := capUpd.CaptureMutationImagesInto(ctx, []any{"2024-01-01", "2024-06-01 10:00:00+00"}, func(key, before, after []byte) error {
		imgCount++
		return json.Unmarshal(after, &afterDoc)
	}); err != nil {
		t.Fatalf("CaptureMutationImagesInto ts_cap: %v", err)
	}
	if imgCount != 1 || afterDoc["note"] != "2024-01-01" {
		t.Fatalf("CaptureMutationImagesInto got count=%d after=%v, want count=1 note=2024-01-01", imgCount, afterDoc)
	}
}
