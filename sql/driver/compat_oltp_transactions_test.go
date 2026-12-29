package driver_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
	"time"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	vdbdriver "github.com/thesyncim/vibedb/sql/driver"
)

func TestCompatOLTPTransactionsParameterizedCRUDAndReopenDurability(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "durable_oltp.vdb")

	db, err := sql.Open("vibedb", dbPath)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	applyCompatOLTPSchema(t, db)

	if _, err := db.Exec(`INSERT INTO workspaces (id, name) VALUES ($1, $2)`, "ws-1", "Workspace One"); err != nil {
		t.Fatalf("insert ws-1: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO workspaces (id, name) VALUES ($1, $2)`, "ws-2", "Workspace Two"); err != nil {
		t.Fatalf("insert ws-2: %v", err)
	}

	// 1. Rollback transaction must leave no trace.
	txRoll, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx rollback: %v", err)
	}
	if _, err := txRoll.ExecContext(ctx, `INSERT INTO projects (id, workspace_id, title) VALUES ($1, $2, $3)`, "proj-rolled-back", "ws-1", "Transient"); err != nil {
		t.Fatalf("txRoll insert: %v", err)
	}
	if err := txRoll.Rollback(); err != nil {
		t.Fatalf("txRoll.Rollback: %v", err)
	}
	var rolledCount int
	if err := db.QueryRow(`SELECT COUNT(*) FROM projects WHERE id = $1`, "proj-rolled-back").Scan(&rolledCount); err != nil || rolledCount != 0 {
		t.Fatalf("rolled-back row count = %d (err=%v), want 0", rolledCount, err)
	}

	// 2. Committed transaction persists project + nested summary/timeline + feedback.
	txCommit, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx commit: %v", err)
	}
	if _, err := txCommit.ExecContext(ctx, `
		INSERT INTO projects (id, workspace_id, title, status, meta, summary, timeline)
		VALUES ($1, $2, $3, 'active', $4::jsonb, $5::jsonb, $6::jsonb)
	`, "proj-durable", "ws-1", "Initial Title", `{"tier":"pro"}`, `{"items":3}`, `[{"step":1,"label":"created"}]`); err != nil {
		t.Fatalf("txCommit insert project: %v", err)
	}
	var fbID1 int64
	if err := txCommit.QueryRowContext(ctx, `
		INSERT INTO feedback_entries (workspace_id, user_id, rating, category, comment, meta)
		VALUES ($1, $2, $3, $4, $5, $6::jsonb)
		RETURNING id
	`, "ws-1", "user-1", 1, "speed", "fast embedded queries", `{"ms":4}`).Scan(&fbID1); err != nil {
		t.Fatalf("txCommit insert feedback: %v", err)
	}
	if err := txCommit.Commit(); err != nil {
		t.Fatalf("txCommit.Commit: %v", err)
	}

	// 3. Parameterized tenant-scoped UPDATE & DELETE (cross-tenant -> 0 rows, owner -> 1 row).
	res, err := db.Exec(`UPDATE projects SET title = $3, updated_at = NOW() WHERE id = $1 AND workspace_id = $2`, "proj-durable", "ws-2", "Unauthorized")
	if err != nil {
		t.Fatalf("cross-tenant UPDATE: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 0 {
		t.Fatalf("cross-tenant UPDATE RowsAffected = %d, want 0", n)
	}
	res, err = db.Exec(`UPDATE projects SET title = $3, updated_at = NOW() WHERE id = $1 AND workspace_id = $2`, "proj-durable", "ws-1", "Updated Title")
	if err != nil {
		t.Fatalf("owner UPDATE: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("owner UPDATE RowsAffected = %d, want 1", n)
	}

	if _, err := db.Exec(`INSERT INTO subscriptions (id, workspace_id, item_key) VALUES ($1, $2, $3)`, "sub-del", "ws-1", "key-1"); err != nil {
		t.Fatalf("insert subscription: %v", err)
	}
	res, err = db.Exec(`DELETE FROM subscriptions WHERE id = $1 AND workspace_id = $2`, "sub-del", "ws-2")
	if err != nil {
		t.Fatalf("cross-tenant DELETE: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 0 {
		t.Fatalf("cross-tenant DELETE RowsAffected = %d, want 0", n)
	}
	res, err = db.Exec(`DELETE FROM subscriptions WHERE id = $1 AND workspace_id = $2`, "sub-del", "ws-1")
	if err != nil {
		t.Fatalf("owner DELETE: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("owner DELETE RowsAffected = %d, want 1", n)
	}

	// 4. Close and reopen the on-disk VibeDB database, verify full durability and continued BIGSERIAL progression.
	if err := db.Close(); err != nil {
		t.Fatalf("db.Close: %v", err)
	}

	reopened, err := sql.Open("vibedb", dbPath)
	if err != nil {
		t.Fatalf("reopen sql.Open: %v", err)
	}
	defer reopened.Close()

	// Re-applying IF NOT EXISTS DDL after reopen must remain clean.
	applyCompatOLTPSchema(t, reopened)

	var title, summaryJSON, timelineJSON string
	if err := reopened.QueryRow(`SELECT title, summary, timeline FROM projects WHERE id = $1 AND workspace_id = $2`, "proj-durable", "ws-1").
		Scan(&title, &summaryJSON, &timelineJSON); err != nil {
		t.Fatalf("reopen read project: %v", err)
	}
	if title != "Updated Title" {
		t.Fatalf("reopen title = %q, want Updated Title", title)
	}
	var timeline []map[string]any
	if err := json.Unmarshal([]byte(timelineJSON), &timeline); err != nil || len(timeline) != 1 {
		t.Fatalf("reopen timeline = %q (err=%v), want 1-element array", timelineJSON, err)
	}

	// Verify deleted subscription stays deleted.
	var subCount int
	if err := reopened.QueryRow(`SELECT COUNT(*) FROM subscriptions WHERE id = $1`, "sub-del").Scan(&subCount); err != nil || subCount != 0 {
		t.Fatalf("reopen deleted subscription count = %d (err=%v), want 0", subCount, err)
	}

	// Verify BIGSERIAL continues past persisted id without collision.
	var fbID2 int64
	if err := reopened.QueryRow(`
		INSERT INTO feedback_entries (workspace_id, user_id, rating, category, comment)
		VALUES ($1, $2, $3, $4, $5)
		RETURNING id
	`, "ws-1", "user-2", 0, "ux", "post-reopen").Scan(&fbID2); err != nil {
		t.Fatalf("post-reopen BIGSERIAL insert: %v", err)
	}
	if fbID2 <= fbID1 {
		t.Fatalf("post-reopen BIGSERIAL id = %d, want > %d", fbID2, fbID1)
	}
}

func TestCompatOLTPTimestampValidationPrecisionOffsetsQuotedSyntheticAndWalkerEdgeCases(t *testing.T) {
	ctx := context.Background()
	db, _ := openCompatOLTPDB(t)

	// 1. Unparseable values ('garbage', bare number 12345) MUST error
	//    on BOTH TIMESTAMP and TIMESTAMPTZ columns (and on generated TIMESTAMPTZ columns).
	if _, err := db.Exec(`
		CREATE TABLE ts_strict (
			id TEXT PRIMARY KEY,
			local_ts TIMESTAMP,
			aware_ts TIMESTAMPTZ
		)
	`); err != nil {
		t.Fatalf("create ts_strict: %v", err)
	}
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{"garbage TIMESTAMPTZ", `INSERT INTO ts_strict (id, aware_ts) VALUES ('b1', 'garbage')`},
		{"bare number TIMESTAMPTZ", `INSERT INTO ts_strict (id, aware_ts) VALUES ('b4', 12345)`},
		{"garbage TIMESTAMP", `INSERT INTO ts_strict (id, local_ts) VALUES ('b5', 'garbage')`},
		{"bare number TIMESTAMP", `INSERT INTO ts_strict (id, local_ts) VALUES ('b7', 12345)`},
	} {
		if _, err := db.Exec(tc.sql); err == nil {
			t.Fatalf("expected error for %s (%s)", tc.name, tc.sql)
		}
	}
	var strictCount int
	if err := db.QueryRow(`SELECT COUNT(*) FROM ts_strict`).Scan(&strictCount); err != nil || strictCount != 0 {
		t.Fatalf("ts_strict count after invalid inserts = %d (err=%v), want 0", strictCount, err)
	}
	// Nullable timestamp columns still accept NULL.
	if _, err := db.Exec(`INSERT INTO ts_strict (id, local_ts, aware_ts) VALUES ('ok-null', NULL, NULL)`); err != nil {
		t.Fatalf("insert NULL into nullable timestamp columns: %v", err)
	}
	// Generated TIMESTAMPTZ column producing 'garbage' must also fail.
	if _, err := db.Exec(`CREATE TABLE ts_gen_strict (id TEXT PRIMARY KEY, raw TEXT NOT NULL, ts TIMESTAMPTZ GENERATED ALWAYS AS (raw) STORED)`); err != nil {
		t.Fatalf("create ts_gen_strict: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO ts_gen_strict (id, raw) VALUES ('g-bad', 'garbage')`); err == nil {
		t.Fatalf("expected error for generated TIMESTAMPTZ column evaluating to 'garbage'")
	}

	// 2. Precision types: TIMESTAMP(3), TIMESTAMPTZ(6), TIMESTAMP(6) WITH TIME ZONE, TIMESTAMP(0) WITHOUT TIME ZONE.
	if _, err := db.Exec(`
		CREATE TABLE ts_precision (
			id TEXT PRIMARY KEY,
			t3 TIMESTAMP(3) NOT NULL,
			tz6 TIMESTAMPTZ(6) NOT NULL,
			twtz TIMESTAMP(6) WITH TIME ZONE NOT NULL,
			twotz TIMESTAMP(0) WITHOUT TIME ZONE NOT NULL
		)
	`); err != nil {
		t.Fatalf("create ts_precision: %v", err)
	}
	if _, err := db.Exec(`
		INSERT INTO ts_precision (id, t3, tz6, twtz, twotz)
		VALUES ('p1', '2024-06-01 14:30:00+02:00', '2024-06-01 14:30:00+02:00', '2024-06-01 14:30:00+02:00', '2024-06-01 14:30:00+02:00')
	`); err != nil {
		t.Fatalf("insert ts_precision: %v", err)
	}
	var gotT3, gotTZ6, gotTWTZ, gotTWOTZ time.Time
	if err := db.QueryRow(`SELECT t3, tz6, twtz, twotz FROM ts_precision WHERE id = 'p1'`).Scan(&gotT3, &gotTZ6, &gotTWTZ, &gotTWOTZ); err != nil {
		t.Fatalf("select ts_precision: %v", err)
	}
	// Offset semantics: TIMESTAMP WITHOUT TIME ZONE strips +02:00 (stays 14:30); TIMESTAMPTZ shifts +02:00 to UTC (12:30).
	wantStripped := time.Date(2024, 6, 1, 14, 30, 0, 0, time.UTC)
	wantShifted := time.Date(2024, 6, 1, 12, 30, 0, 0, time.UTC)
	if !gotT3.Equal(wantStripped) || !gotTWOTZ.Equal(wantStripped) {
		t.Fatalf("TIMESTAMP WITHOUT TZ precision cols = (%v, %v), want wall-clock %v", gotT3, gotTWOTZ, wantStripped)
	}
	if !gotTZ6.Equal(wantShifted) || !gotTWTZ.Equal(wantShifted) {
		t.Fatalf("TIMESTAMPTZ precision cols = (%v, %v), want UTC-shifted %v", gotTZ6, gotTWTZ, wantShifted)
	}
	var precID string
	if err := db.QueryRow(`
		SELECT id FROM ts_precision
		WHERE t3 = $1 AND tz6 = $2 AND twtz = $3 AND twotz = $4
	`, "2024-06-01 14:30:00+02:00", "2024-06-01 14:30:00+02:00", "2024-06-01T12:30:00Z", "2024-06-01 14:30:00").Scan(&precID); err != nil || precID != "p1" {
		t.Fatalf("ts_precision predicate parity got (%q, %v), want p1", precID, err)
	}

	// 3. Quoted column names containing '/' and '~' (RFC 6901 pointer unescaping/escaping).
	if _, err := db.Exec(`
		CREATE TABLE quoted_ts_cols (
			id TEXT PRIMARY KEY,
			"a/b" TIMESTAMPTZ NOT NULL,
			"a~b" TIMESTAMP NOT NULL DEFAULT '2024-06-01 10:00:00+02:00'
		)
	`); err != nil {
		t.Fatalf("create quoted_ts_cols: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO quoted_ts_cols (id, "a/b") VALUES ('q1', '2024-06-01 14:30:00+02:00')`); err != nil {
		t.Fatalf("insert quoted_ts_cols: %v", err)
	}
	var qID string
	var qSlash, qTilde time.Time
	if err := db.QueryRow(`
		SELECT id, "a/b", "a~b" FROM (SELECT * FROM quoted_ts_cols) d
		WHERE d."a/b" = $1 AND d."a~b" = $2
	`, "2024-06-01T12:30:00Z", "2024-06-01 10:00:00").Scan(&qID, &qSlash, &qTilde); err != nil {
		t.Fatalf("select quoted_ts_cols through derived *: %v", err)
	}
	if qID != "q1" || !qSlash.Equal(wantShifted) || !qTilde.Equal(time.Date(2024, 6, 1, 10, 0, 0, 0, time.UTC)) {
		t.Fatalf("quoted_ts_cols got (%q, %v, %v)", qID, qSlash, qTilde)
	}

	// 4. Synthetic row-id table (no PRIMARY KEY, UNIQUE arbiter) with ON CONFLICT DO UPDATE:
	//    verifies generated column recomputation, CHECK enforcement, NOT NULL validation,
	//    timestamp coercion, and CaptureMutationImagesInto.
	if _, err := db.Exec(`
		CREATE TABLE synth_unique_tbl (
			code TEXT NOT NULL UNIQUE,
			score INTEGER NOT NULL CHECK (score >= 0),
			doubled INTEGER GENERATED ALWAYS AS (score * 2) STORED,
			updated_at TIMESTAMPTZ NOT NULL
		)
	`); err != nil {
		t.Fatalf("create synth_unique_tbl: %v", err)
	}
	if _, err := db.Exec(`
		INSERT INTO synth_unique_tbl (code, score, updated_at)
		VALUES ('u1', 5, '2024-06-01 10:00:00+00')
	`); err != nil {
		t.Fatalf("seed synth_unique_tbl: %v", err)
	}
	// Valid conflict update recomputes generated column and canonicalizes updated_at.
	if _, err := db.Exec(`
		INSERT INTO synth_unique_tbl (code, score, updated_at)
		VALUES ('u1', 12, '2024-06-02 12:00:00+02:00')
		ON CONFLICT (code) DO UPDATE SET score = EXCLUDED.score, updated_at = EXCLUDED.updated_at
	`); err != nil {
		t.Fatalf("synth_unique_tbl valid ON CONFLICT DO UPDATE: %v", err)
	}
	var synthScore, synthDoubled int
	var synthUpdated time.Time
	if err := db.QueryRow(`SELECT score, doubled, updated_at FROM synth_unique_tbl WHERE code = 'u1'`).Scan(&synthScore, &synthDoubled, &synthUpdated); err != nil {
		t.Fatalf("read synth_unique_tbl: %v", err)
	}
	wantSynthTS := time.Date(2024, 6, 2, 10, 0, 0, 0, time.UTC)
	if synthScore != 12 || synthDoubled != 24 || !synthUpdated.Equal(wantSynthTS) {
		t.Fatalf("synth_unique_tbl got (%d, %d, %v), want (12, 24, %v)", synthScore, synthDoubled, synthUpdated, wantSynthTS)
	}
	// CHECK violation on conflict update MUST fail and preserve existing row.
	if _, err := db.Exec(`
		INSERT INTO synth_unique_tbl (code, score, updated_at)
		VALUES ('u1', 1, '2024-06-03 10:00:00+00')
		ON CONFLICT (code) DO UPDATE SET score = -5
	`); err == nil {
		t.Fatalf("expected CHECK constraint error on synthetic row-id ON CONFLICT DO UPDATE")
	}
	// NOT NULL / schema validation violation on conflict update MUST fail.
	if _, err := db.Exec(`
		INSERT INTO synth_unique_tbl (code, score, updated_at)
		VALUES ('u1', 1, '2024-06-03 10:00:00+00')
		ON CONFLICT (code) DO UPDATE SET score = NULL
	`); err == nil {
		t.Fatalf("expected NOT NULL validation error on synthetic row-id ON CONFLICT DO UPDATE")
	}
	if err := db.QueryRow(`SELECT score, doubled FROM synth_unique_tbl WHERE code = 'u1'`).Scan(&synthScore, &synthDoubled); err != nil || synthScore != 12 || synthDoubled != 24 {
		t.Fatalf("synth_unique_tbl corrupted after rejected updates: (%d, %d, err=%v)", synthScore, synthDoubled, err)
	}

	// CaptureMutationImagesInto on synthetic row-id table with ON CONFLICT (code) DO UPDATE.
	synthPath := filepath.Join(t.TempDir(), "synth_capture.vdb")
	synthDB, err := vdbdriver.Open(synthPath)
	if err != nil {
		t.Fatalf("driver.Open synthDB: %v", err)
	}
	defer synthDB.Close()
	synthSess, err := synthDB.NewSession(ctx)
	if err != nil {
		t.Fatalf("NewSession synthDB: %v", err)
	}
	defer synthSess.Close()
	for _, ddl := range []string{
		`CREATE TABLE synth_cap (code TEXT NOT NULL UNIQUE, score INTEGER NOT NULL CHECK (score >= 0), doubled INTEGER GENERATED ALWAYS AS (score * 2) STORED)`,
		`INSERT INTO synth_cap (code, score) VALUES ('c1', 7)`,
	} {
		p, err := synthSess.Prepare(ctx, ddl)
		if err != nil {
			t.Fatalf("prepare synth_cap %q: %v", ddl, err)
		}
		if _, err := p.Exec(ctx, nil); err != nil {
			_ = p.Close()
			t.Fatalf("exec synth_cap %q: %v", ddl, err)
		}
		_ = p.Close()
	}
	capUpsert, err := synthSess.Prepare(ctx, `INSERT INTO synth_cap (code, score) VALUES ($1, $2) ON CONFLICT (code) DO UPDATE SET score = EXCLUDED.score`)
	if err != nil {
		t.Fatalf("prepare capUpsert: %v", err)
	}
	defer capUpsert.Close()
	capSeen := 0
	var capAfter map[string]any
	if err := capUpsert.CaptureMutationImagesInto(ctx, []any{"c1", int64(9)}, func(key, before, after []byte) error {
		capSeen++
		return json.Unmarshal(after, &capAfter)
	}); err != nil {
		t.Fatalf("CaptureMutationImagesInto synthetic row-id upsert: %v", err)
	}
	if capSeen != 1 || capAfter["doubled"] != float64(18) {
		t.Fatalf("synth CaptureMutationImagesInto got count=%d after=%v, want count=1 doubled=18", capSeen, capAfter)
	}

	// 5. Missing canonicalization cases:
	//    (a) scalar subqueries in SELECT list, WHERE, and INSERT VALUES;
	//    (b) correlated subquery referencing outer timestamp;
	//    (c) BETWEEN and IN with timestamp column on scalar left side & param BETWEEN start_ts AND end_ts;
	//    (d) null-safe IS [NOT] DISTINCT FROM;
	//    (e) []byte and *[]byte parameter arguments;
	//    (f) CTE column alias list over UNION ALL;
	//    (g) derived table column alias list typed refusal;
	//    (h) strict 3-level nested subquery equality at every level.
	if _, err := db.Exec(`
		CREATE TABLE walker_events (
			id TEXT PRIMARY KEY,
			note TEXT NOT NULL,
			start_ts TIMESTAMPTZ NOT NULL,
			end_ts TIMESTAMPTZ NOT NULL,
			local_ts TIMESTAMP
		)
	`); err != nil {
		t.Fatalf("create walker_events: %v", err)
	}
	if _, err := db.Exec(`
		INSERT INTO walker_events (id, note, start_ts, end_ts, local_ts) VALUES
		('w1', '2024-06-01', '2024-06-01 10:00:00+00', '2024-06-01 12:00:00+00', '2024-06-01 14:30:00'),
		('w2', '2024-06-02', '2024-06-02 10:00:00+00', '2024-06-02 12:00:00+00', NULL)
	`); err != nil {
		t.Fatalf("seed walker_events: %v", err)
	}

	// 5a. Subquery inside SELECT list + scalar subquery compared against param + INSERT/UPDATE scalar subqueries.
	// Use offset-bearing "+02:00" equality strings so uncanonicalized params would fail to match canonical UTC storage.
	var selSubID string
	var selSubCnt int
	if err := db.QueryRow(`
		SELECT id, (SELECT COUNT(*) FROM walker_events e WHERE e.start_ts = $1)
		FROM walker_events
		WHERE note = $2
	`, "2024-06-02 12:00:00+02:00", "2024-06-01").Scan(&selSubID, &selSubCnt); err != nil || selSubID != "w1" || selSubCnt != 1 {
		t.Fatalf("SELECT-list subquery got (%q, %d, err=%v), want (w1, 1)", selSubID, selSubCnt, err)
	}
	var maxCmpID string
	if err := db.QueryRow(`
		SELECT id FROM walker_events
		WHERE id = 'w1' AND COALESCE((SELECT start_ts FROM walker_events ORDER BY start_ts DESC LIMIT 1), start_ts) = $1
	`, "2024-06-02 12:00:00+02:00").Scan(&maxCmpID); err != nil || maxCmpID != "w1" {
		t.Fatalf("scalar subquery comparison got (%q, %v), want w1", maxCmpID, err)
	}
	if _, err := db.Exec(`CREATE TABLE walker_counts (id TEXT PRIMARY KEY, cnt INTEGER NOT NULL)`); err != nil {
		t.Fatalf("create walker_counts: %v", err)
	}
	if _, err := db.Exec(`
		INSERT INTO walker_counts (id, cnt)
		SELECT 'c1', (SELECT COUNT(*) FROM walker_events WHERE start_ts = $1)
	`, "2024-06-02 12:00:00+02:00"); err != nil {
		t.Fatalf("INSERT SELECT scalar subquery: %v", err)
	}
	var insertedCnt int
	if err := db.QueryRow(`SELECT cnt FROM walker_counts WHERE id = 'c1'`).Scan(&insertedCnt); err != nil || insertedCnt != 1 {
		t.Fatalf("INSERT SELECT scalar subquery cnt = %d (err=%v), want 1", insertedCnt, err)
	}
	// UPDATE SET CASE expression referencing timestamp column + UPDATE WHERE EXISTS subquery.
	if _, err := db.Exec(`
		UPDATE walker_counts
		SET cnt = CASE WHEN id = 'c1' THEN 2 ELSE cnt END
		WHERE id = 'c1' AND EXISTS (SELECT 1 FROM walker_events WHERE start_ts = $1)
	`, "2024-06-02 12:00:00+02:00"); err != nil {
		t.Fatalf("UPDATE WHERE subquery: %v", err)
	}
	var updatedCnt int
	if err := db.QueryRow(`SELECT cnt FROM walker_counts WHERE id = 'c1'`).Scan(&updatedCnt); err != nil || updatedCnt != 2 {
		t.Fatalf("UPDATE WHERE subquery cnt = %d (err=%v), want 2", updatedCnt, err)
	}
	if _, err := db.Exec(`
		UPDATE walker_events
		SET note = CASE WHEN start_ts = $1 THEN '2024-06-01' ELSE 'wrong' END
		WHERE id = 'w1'
	`, "2024-06-01 12:00:00+02:00"); err != nil {
		t.Fatalf("UPDATE SET CASE timestamp comparison: %v", err)
	}
	var updatedNote string
	if err := db.QueryRow(`SELECT note FROM walker_events WHERE id = 'w1'`).Scan(&updatedNote); err != nil || updatedNote != "2024-06-01" {
		t.Fatalf("UPDATE SET CASE timestamp comparison note = %q (err=%v), want 2024-06-01", updatedNote, err)
	}
	// Verify scalar subqueries in UPDATE SET remain explicitly refused (never silently uncanonicalized).
	if _, err := db.Exec(`
		UPDATE walker_counts
		SET cnt = (SELECT COUNT(*) FROM walker_events WHERE start_ts >= $1)
		WHERE id = 'c1'
	`, "2024-06-01 12:00:00+02:00"); err == nil {
		t.Fatalf("expected explicit refusal for scalar subquery in UPDATE SET")
	}

	// 5b. Correlated subquery referencing outer timestamp column.
	var corrID string
	if err := db.QueryRow(`
		SELECT o.id FROM walker_events o
		WHERE EXISTS (
			SELECT 1 FROM walker_counts c WHERE c.id = 'c1' AND o.start_ts = $1
		)
	`, "2024-06-02 12:00:00+02:00").Scan(&corrID); err != nil || corrID != "w2" {
		t.Fatalf("correlated outer timestamp subquery got (%q, %v), want w2", corrID, err)
	}

	// 5c. Scalar-left BETWEEN and IN + param BETWEEN start_ts AND end_ts.
	var scID string
	if err := db.QueryRow(`
		SELECT id FROM walker_events
		WHERE (start_ts + INTERVAL '0 seconds') BETWEEN $1 AND $2
	`, "2024-06-01 09:00:00+00", "2024-06-01 11:00:00+00").Scan(&scID); err != nil || scID != "w1" {
		t.Fatalf("scalar-left BETWEEN got (%q, %v), want w1", scID, err)
	}
	if err := db.QueryRow(`
		SELECT id FROM walker_events
		WHERE COALESCE(start_ts, NOW()) IN ($1, $2)
	`, "2024-06-01 10:00:00+00", "2024-06-09 10:00:00+00").Scan(&scID); err != nil || scID != "w1" {
		t.Fatalf("scalar-left IN got (%q, %v), want w1", scID, err)
	}
	if err := db.QueryRow(`
		SELECT id FROM walker_events
		WHERE $1 BETWEEN start_ts AND end_ts
	`, "2024-06-01 11:00:00+00").Scan(&scID); err != nil || scID != "w1" {
		t.Fatalf("$1 BETWEEN start_ts AND end_ts got (%q, %v), want w1", scID, err)
	}
	// P1-9 & P1-11: date_trunc preserves NoTZ on TIMESTAMP columns (strips +02:00 rather than shifting)
	// and canonicalizes scalar-left IN / BETWEEN operands.
	if err := db.QueryRow(`
		SELECT id FROM walker_events
		WHERE date_trunc('day', local_ts) IN ('2024-06-01 00:00:00+02:00', $1)
	`, "2024-06-09 00:00:00+02:00").Scan(&scID); err != nil || scID != "w1" {
		t.Fatalf("date_trunc(NoTZ) scalar-left IN got (%q, %v), want w1", scID, err)
	}
	if err := db.QueryRow(`
		SELECT id FROM walker_events
		WHERE COALESCE(local_ts, TIMESTAMP '2024-01-01 00:00:00') BETWEEN $1 AND $2
	`, "2024-06-01 14:00:00+02:00", "2024-06-01 15:00:00+02:00").Scan(&scID); err != nil || scID != "w1" {
		t.Fatalf("COALESCE(NoTZ) scalar-left BETWEEN got (%q, %v), want w1", scID, err)
	}
	dtRows, err := db.Query(`SELECT date_trunc('day', local_ts), date_trunc('day', start_ts) FROM walker_events WHERE id = 'w1'`)
	if err != nil {
		t.Fatalf("select date_trunc kinds: %v", err)
	}
	dtTypes, err := dtRows.ColumnTypes()
	if err != nil {
		_ = dtRows.Close()
		t.Fatalf("date_trunc ColumnTypes: %v", err)
	}
	if dtTypes[0].DatabaseTypeName() != "TIMESTAMP" || dtTypes[1].DatabaseTypeName() != "TIMESTAMPTZ" {
		_ = dtRows.Close()
		t.Fatalf("date_trunc DatabaseTypeName = (%q, %q), want (TIMESTAMP, TIMESTAMPTZ)",
			dtTypes[0].DatabaseTypeName(), dtTypes[1].DatabaseTypeName())
	}
	_ = dtRows.Close()

	// P1-8: ts - interval stays TIMESTAMPTZ, whereas ts - ts is an interval (NOT a timestamp).
	subIntRows, err := db.Query(`SELECT end_ts - INTERVAL '1 hour' FROM walker_events WHERE id = 'w1'`)
	if err != nil {
		t.Fatalf("select end_ts - INTERVAL: %v", err)
	}
	subIntTypes, err := subIntRows.ColumnTypes()
	if err != nil {
		_ = subIntRows.Close()
		t.Fatalf("end_ts - INTERVAL ColumnTypes: %v", err)
	}
	if gotType := subIntTypes[0].DatabaseTypeName(); gotType != "TIMESTAMPTZ" {
		_ = subIntRows.Close()
		t.Fatalf("end_ts - INTERVAL DatabaseTypeName = %q, want TIMESTAMPTZ", gotType)
	}
	_ = subIntRows.Close()

	tsSubRows, err := db.Query(`SELECT end_ts - start_ts FROM walker_events WHERE id = 'nonexistent'`)
	if err != nil {
		t.Fatalf("select end_ts - start_ts (0 rows): %v", err)
	}
	tsSubTypes, err := tsSubRows.ColumnTypes()
	if err != nil {
		_ = tsSubRows.Close()
		t.Fatalf("end_ts - start_ts ColumnTypes: %v", err)
	}
	if gotType := tsSubTypes[0].DatabaseTypeName(); gotType == "TIMESTAMP" || gotType == "TIMESTAMPTZ" {
		_ = tsSubRows.Close()
		t.Fatalf("end_ts - start_ts DatabaseTypeName = %q, must not be timestamp", gotType)
	}
	_ = tsSubRows.Close()

	// P1-2 & P1-3: invalid civil timestamp and year-overflowing UTC shifts must fail on INSERT.
	for _, badTS := range []string{
		"2024-13-45T25:61:61.000000Z",
		"2023-02-29T00:00:00.000000Z",
		"9999-12-31T23:59:59-01:00",
		"0000-01-01T00:00:00+01:00",
	} {
		if _, err := db.Exec(
			`INSERT INTO walker_events (id, note, start_ts, end_ts, local_ts) VALUES ($1, 'bad', $2, '2024-06-01 12:00:00+00', NULL)`,
			"bad-"+badTS, badTS,
		); err == nil {
			t.Fatalf("INSERT accepted invalid/overflowing TIMESTAMPTZ %q", badTS)
		}
	}

	// Verify #4: whole-document UPDATE (both autocommit and inside tx) coerces timestamps.
	if _, err := db.Exec(
		`UPDATE walker_events SET "$doc" = $1 WHERE id = 'w2'`,
		`{"id":"w2","note":"2024-06-02","start_ts":"2024-06-02 12:00:00+02:00","end_ts":"2024-06-02 14:00:00+02:00","local_ts":"2024-06-02 15:00:00+02:00"}`,
	); err != nil {
		t.Fatalf("whole-doc autocommit UPDATE timestamp coercion: %v", err)
	}
	if err := db.QueryRow(`SELECT id FROM walker_events WHERE start_ts = '2024-06-02T10:00:00.000000Z' AND local_ts = '2024-06-02T15:00:00.000000Z'`).Scan(&scID); err != nil || scID != "w2" {
		t.Fatalf("whole-doc autocommit UPDATE stored uncanonicalized timestamps: (%q, %v)", scID, err)
	}
	txWhole, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin whole-doc tx: %v", err)
	}
	if _, err := txWhole.Exec(
		`UPDATE walker_events SET "$doc" = $1 WHERE id = 'w2'`,
		`{"id":"w2","note":"2024-06-02","start_ts":"2024-06-02 13:00:00+03:00","end_ts":"2024-06-02 15:00:00+03:00","local_ts":null}`,
	); err != nil {
		_ = txWhole.Rollback()
		t.Fatalf("whole-doc tx UPDATE timestamp coercion: %v", err)
	}
	if err := txWhole.Commit(); err != nil {
		t.Fatalf("Commit whole-doc tx: %v", err)
	}
	if err := db.QueryRow(`SELECT id FROM walker_events WHERE start_ts = '2024-06-02T10:00:00.000000Z' AND local_ts IS NULL`).Scan(&scID); err != nil || scID != "w2" {
		t.Fatalf("whole-doc tx UPDATE stored uncanonicalized timestamps: (%q, %v)", scID, err)
	}

	// 5d. Null-safe IS NOT DISTINCT FROM and IS DISTINCT FROM.
	if err := db.QueryRow(`
		SELECT id FROM walker_events WHERE start_ts IS NOT DISTINCT FROM $1
	`, "2024-06-01 10:00:00+00").Scan(&scID); err != nil || scID != "w1" {
		t.Fatalf("IS NOT DISTINCT FROM param got (%q, %v), want w1", scID, err)
	}
	if err := db.QueryRow(`
		SELECT id FROM walker_events WHERE local_ts IS NOT DISTINCT FROM '2024-06-01 14:30:00+02:00'
	`).Scan(&scID); err != nil || scID != "w1" {
		t.Fatalf("IS NOT DISTINCT FROM literal got (%q, %v), want w1", scID, err)
	}
	if err := db.QueryRow(`
		SELECT id FROM walker_events WHERE start_ts IS DISTINCT FROM $1
	`, "2024-06-01 10:00:00+00").Scan(&scID); err != nil || scID != "w2" {
		t.Fatalf("IS DISTINCT FROM param got (%q, %v), want w2", scID, err)
	}

	// 5e. []byte parameter arguments bound to timestamp slots (both TIMESTAMPTZ and TIMESTAMP WITHOUT TZ).
	if err := db.QueryRow(`
		SELECT id FROM walker_events WHERE start_ts = $1 AND local_ts = $2
	`, []byte("2024-06-01 12:00:00+02:00"), []byte("2024-06-01 14:30:00+02:00")).Scan(&scID); err != nil || scID != "w1" {
		t.Fatalf("[]byte timestamp params got (%q, %v), want w1", scID, err)
	}

	// 5f. CTE column alias list over UNION ALL.
	if err := db.QueryRow(`
		WITH u(uid, uts) AS (
			SELECT id, start_ts FROM walker_events WHERE id = 'w1'
			UNION ALL
			SELECT id, start_ts FROM walker_events WHERE id = 'w2'
		)
		SELECT uid FROM u WHERE uts = $1
	`, "2024-06-01 10:00:00+00").Scan(&scID); err != nil || scID != "w1" {
		t.Fatalf("UNION ALL CTE with column aliases got (%q, %v), want w1", scID, err)
	}

	// 5g. Derived table column alias list remains explicitly rejected by parser with FeatureNotSupportedError.
	_, derivedAliasErr := db.Query(`SELECT d.a FROM (SELECT id, start_ts FROM walker_events) AS d(a, b) WHERE d.b = $1`, "2024-06-01 10:00:00+00")
	var unsupportedErr *sqlast.FeatureNotSupportedError
	if !errors.As(derivedAliasErr, &unsupportedErr) {
		t.Fatalf("derived table column alias list err = %v, want *sql.FeatureNotSupportedError", derivedAliasErr)
	}

	// 5h. Strict 3-level nested subquery equality at EVERY level (date-shaped TEXT must stay raw,
	//     timestamps at levels 2 and 3 must canonicalize).
	if err := db.QueryRow(`
		SELECT id FROM walker_events
		WHERE note = $1
		  AND id IN (
		    SELECT id FROM walker_events
		    WHERE note = $2 AND start_ts >= $3
		      AND id IN (
		        SELECT id FROM walker_events
		        WHERE note = $4 AND local_ts <= $5
		      )
		  )
	`, "2024-06-01", "2024-06-01", "2024-06-01 10:00:00+00", "2024-06-01", "2024-06-01 14:30:00+02:00").Scan(&scID); err != nil || scID != "w1" {
		t.Fatalf("strict 3-level nested subquery got (%q, %v), want w1", scID, err)
	}

	// 6. Stale analysis: Prepared invalidation on DDL + per-connection temp-table schema isolation.
	isoPath := filepath.Join(t.TempDir(), "ddl_and_temp_iso.vdb")
	isoDB, err := vdbdriver.Open(isoPath)
	if err != nil {
		t.Fatalf("driver.Open isoDB: %v", err)
	}
	defer isoDB.Close()
	s1, err := isoDB.NewSession(ctx)
	if err != nil {
		t.Fatalf("NewSession s1: %v", err)
	}
	defer s1.Close()
	s2, err := isoDB.NewSession(ctx)
	if err != nil {
		t.Fatalf("NewSession s2: %v", err)
	}
	defer s2.Close()

	// 6a. DDL invalidates Prepared.LayoutCurrent / ReusableForParse.
	pDDL, err := s1.Prepare(ctx, `CREATE TABLE ddl_inv (id TEXT PRIMARY KEY, val TEXT NOT NULL)`)
	if err != nil {
		t.Fatalf("prepare create ddl_inv: %v", err)
	}
	if _, err := pDDL.Exec(ctx, nil); err != nil {
		_ = pDDL.Close()
		t.Fatalf("exec create ddl_inv: %v", err)
	}
	_ = pDDL.Close()
	pSel, err := s1.Prepare(ctx, `SELECT id FROM ddl_inv WHERE val = $1`)
	if err != nil {
		t.Fatalf("prepare select ddl_inv: %v", err)
	}
	if !pSel.LayoutCurrent() || !pSel.ReusableForParse() {
		_ = pSel.Close()
		t.Fatalf("expected LayoutCurrent and ReusableForParse true before DDL")
	}
	pAlter, err := s2.Prepare(ctx, `ALTER TABLE ddl_inv ADD COLUMN extra TIMESTAMPTZ`)
	if err != nil {
		_ = pSel.Close()
		t.Fatalf("prepare alter ddl_inv: %v", err)
	}
	if _, err := pAlter.Exec(ctx, nil); err != nil {
		_ = pAlter.Close()
		_ = pSel.Close()
		t.Fatalf("exec alter ddl_inv: %v", err)
	}
	_ = pAlter.Close()
	if pSel.LayoutCurrent() || pSel.ReusableForParse() {
		_ = pSel.Close()
		t.Fatalf("expected LayoutCurrent and ReusableForParse false after DDL")
	}
	_ = pSel.Close()

	// 6b. Two sessions with DIFFERENT temp-table schemas sharing the exact same SQL text
	//     and temp table name MUST NOT share ASTs or paramColumnTypes.
	for _, setup := range []struct {
		sess *vdbdriver.Session
		sqls []string
	}{
		{s1, []string{
			`CREATE TEMP TABLE shared_tmp (id TEXT PRIMARY KEY, x TIMESTAMPTZ NOT NULL)`,
			`INSERT INTO shared_tmp (id, x) VALUES ('ts-row', '2024-06-01T10:00:00.000000Z')`,
		}},
		{s2, []string{
			`CREATE TEMP TABLE shared_tmp (id TEXT PRIMARY KEY, x TEXT NOT NULL)`,
			`INSERT INTO shared_tmp (id, x) VALUES ('txt-row', '2024-06-01 10:00:00+00')`,
		}},
	} {
		for _, q := range setup.sqls {
			p, err := setup.sess.Prepare(ctx, q)
			if err != nil {
				t.Fatalf("temp setup prepare %q: %v", q, err)
			}
			if _, err := p.Exec(ctx, nil); err != nil {
				_ = p.Close()
				t.Fatalf("temp setup exec %q: %v", q, err)
			}
			_ = p.Close()
		}
	}
	const sharedTempQuery = `SELECT id FROM shared_tmp WHERE x = $1`
	p1, err := s1.Prepare(ctx, sharedTempQuery)
	if err != nil {
		t.Fatalf("s1 prepare shared temp query: %v", err)
	}
	defer p1.Close()
	p2, err := s2.Prepare(ctx, sharedTempQuery)
	if err != nil {
		t.Fatalf("s2 prepare shared temp query: %v", err)
	}
	defer p2.Close()

	// Pass *[]byte on s1 (TIMESTAMPTZ -> canonicalizes to 2024-06-01T10:00:00.000000Z)
	// and identical raw string on s2 (TEXT -> stays raw '2024-06-01 10:00:00+00').
	rawBytes := []byte("2024-06-01 10:00:00+00")
	c1, err := p1.Query(ctx, []any{&rawBytes})
	if err != nil {
		t.Fatalf("s1 query temp TIMESTAMPTZ with *[]byte: %v", err)
	}
	if !c1.Next() {
		_ = c1.Close()
		t.Fatalf("s1 temp TIMESTAMPTZ query returned 0 rows, want ts-row")
	}
	gotS1, _ := c1.Cell(0).Text()
	_ = c1.Close()
	if gotS1 != "ts-row" {
		t.Fatalf("s1 temp query = %q, want ts-row", gotS1)
	}

	c2, err := p2.Query(ctx, []any{"2024-06-01 10:00:00+00"})
	if err != nil {
		t.Fatalf("s2 query temp TEXT: %v", err)
	}
	if !c2.Next() {
		_ = c2.Close()
		t.Fatalf("s2 temp TEXT query returned 0 rows, want txt-row")
	}
	gotS2, _ := c2.Cell(0).Text()
	_ = c2.Close()
	if gotS2 != "txt-row" {
		t.Fatalf("s2 temp query = %q, want txt-row", gotS2)
	}
}
