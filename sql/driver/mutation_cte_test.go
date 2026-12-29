package driver_test

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	vdbdriver "github.com/thesyncim/vibedb/sql/driver"
)

func TestDataModifyingCTEs(t *testing.T) {
	db, err := sql.Open("vibedb", filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	for _, stmt := range []string{
		`CREATE TABLE docs (id TEXT PRIMARY KEY, n INT)`,
		`INSERT INTO docs (id, n) VALUES ('a', 10), ('b', 20), ('c', 30)`,
	} {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("setup: %v", err)
		}
	}

	// 1. WITH removed AS (DELETE ... RETURNING n) SELECT n FROM removed
	var deletedN int64
	if err := db.QueryRow(`WITH removed AS (DELETE FROM docs WHERE id = 'a' RETURNING n) SELECT n FROM removed`).Scan(&deletedN); err != nil {
		t.Fatalf("DELETE CTE: %v", err)
	}
	if deletedN != 10 {
		t.Fatalf("DELETE CTE got %d, want 10", deletedN)
	}

	// 2. WITH bumped AS (UPDATE ... RETURNING id, n) SELECT id, n FROM bumped
	var updID string
	var updN int64
	if err := db.QueryRow(`WITH bumped AS (UPDATE docs SET n = n + 5 WHERE id = 'b' RETURNING id, n) SELECT id, n FROM bumped`).Scan(&updID, &updN); err != nil {
		t.Fatalf("UPDATE CTE: %v", err)
	}
	if updID != "b" || updN != 25 {
		t.Fatalf("UPDATE CTE got (%q, %d), want (b, 25)", updID, updN)
	}

	// 3. WITH added AS (INSERT ... RETURNING id, n) SELECT id, n FROM added
	var insID string
	var insN int64
	if err := db.QueryRow(`WITH added AS (INSERT INTO docs (id, n) VALUES ('d', 40) RETURNING id, n) SELECT id, n FROM added`).Scan(&insID, &insN); err != nil {
		t.Fatalf("INSERT CTE: %v", err)
	}
	if insID != "d" || insN != 40 {
		t.Fatalf("INSERT CTE got (%q, %d), want (d, 40)", insID, insN)
	}
}

func TestDataModifyingCTEParametersArityAndWireTypes(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "mut_cte_params.vdb")
	db, err := sql.Open("vibedb", dbPath)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	for _, ddl := range []string{
		`CREATE TABLE items (id TEXT PRIMARY KEY, tag TEXT NOT NULL)`,
		`CREATE TABLE seed_ref (id TEXT PRIMARY KEY, tag TEXT NOT NULL)`,
		`INSERT INTO seed_ref (id, tag) VALUES ('ref-1', 'mid-tag')`,
		`CREATE TABLE ts_wire_items (id TEXT PRIMARY KEY, local_ts TIMESTAMP NOT NULL, aware_ts TIMESTAMPTZ NOT NULL)`,
	} {
		if _, err := db.Exec(ddl); err != nil {
			t.Fatalf("setup %q: %v", ddl, err)
		}
	}

	// 1. $1 in CTE, $2 outside.
	var id1, tag1 string
	if err := db.QueryRow(`
		WITH m AS (INSERT INTO items (id, tag) VALUES ($1, 't1') RETURNING id, tag)
		SELECT id, tag FROM m WHERE tag = $2
	`, "k1", "t1").Scan(&id1, &tag1); err != nil {
		t.Fatalf("$1 in CTE / $2 outside: %v", err)
	}
	if id1 != "k1" || tag1 != "t1" {
		t.Fatalf("$1/$2 got (%q, %q), want (k1, t1)", id1, tag1)
	}

	// 2. $2 in CTE, $1 outside.
	var id2, tag2 string
	if err := db.QueryRow(`
		WITH m AS (INSERT INTO items (id, tag) VALUES ($2, 't2') RETURNING id, tag)
		SELECT id, tag FROM m WHERE id = $1
	`, "k2", "k2").Scan(&id2, &tag2); err != nil {
		t.Fatalf("$2 in CTE / $1 outside: %v", err)
	}
	if id2 != "k2" || tag2 != "t2" {
		t.Fatalf("$2/$1 got (%q, %q), want (k2, t2)", id2, tag2)
	}
	// Distinct values: $2 inserted into CTE, $1 matched against tag outside.
	if err := db.QueryRow(`
		WITH m AS (INSERT INTO items (id, tag) VALUES ($2, 'match-outer') RETURNING id, tag)
		SELECT id, tag FROM m WHERE tag = $1
	`, "match-outer", "k2-distinct").Scan(&id2, &tag2); err != nil {
		t.Fatalf("$2 in CTE / distinct $1 outside: %v", err)
	}
	if id2 != "k2-distinct" || tag2 != "match-outer" {
		t.Fatalf("distinct $2/$1 got (%q, %q), want (k2-distinct, match-outer)", id2, tag2)
	}

	// 3. Shared $1 used in BOTH CTE and outer query, AND across 2 mutation CTEs.
	var shID, shTag string
	if err := db.QueryRow(`
		WITH m1 AS (INSERT INTO items (id, tag) VALUES ($1, 'shared-1') RETURNING id, tag),
		     m2 AS (INSERT INTO items (id, tag) VALUES ($2, $1) RETURNING id, tag)
		SELECT m1.id, m2.tag FROM m1 JOIN m2 ON m1.id = m2.tag WHERE m1.id = $1
	`, "k3-shared", "k3-second").Scan(&shID, &shTag); err != nil {
		t.Fatalf("shared $1 across 2 mutation CTEs + outer: %v", err)
	}
	if shID != "k3-shared" || shTag != "k3-shared" {
		t.Fatalf("shared $1 got (%q, %q), want (k3-shared, k3-shared)", shID, shTag)
	}

	// 4. Parameterized non-mutation CTE between two mutation CTEs (in-order and out-of-order $n).
	var m1ID, midID, m2ID string
	if err := db.QueryRow(`
		WITH m1 AS (INSERT INTO items (id, tag) VALUES ($1, $2) RETURNING id, tag),
		     mid AS (SELECT id, tag FROM seed_ref WHERE tag = $3),
		     m2 AS (INSERT INTO items (id, tag) VALUES ($4, $5) RETURNING id, tag)
		SELECT m1.id, mid.id, m2.id FROM m1, mid, m2 WHERE m2.tag = $6
	`, "k4-a", "tag-a", "mid-tag", "k4-b", "tag-b", "tag-b").Scan(&m1ID, &midID, &m2ID); err != nil {
		t.Fatalf("non-mutation CTE between 2 mutation CTEs: %v", err)
	}
	if m1ID != "k4-a" || midID != "ref-1" || m2ID != "k4-b" {
		t.Fatalf("mid-CTE got (%q, %q, %q), want (k4-a, ref-1, k4-b)", m1ID, midID, m2ID)
	}
	if err := db.QueryRow(`
		WITH m1 AS (INSERT INTO items (id, tag) VALUES ($6, $5) RETURNING id, tag),
		     mid AS (SELECT id, tag FROM seed_ref WHERE tag = $4),
		     m2 AS (INSERT INTO items (id, tag) VALUES ($3, $2) RETURNING id, tag)
		SELECT m1.id, mid.id, m2.id FROM m1, mid, m2 WHERE m2.tag = $1
	`, "tag-rev-b", "tag-rev-b", "k4-rev-b", "mid-tag", "tag-rev-a", "k4-rev-a").Scan(&m1ID, &midID, &m2ID); err != nil {
		t.Fatalf("reversed non-mutation CTE between 2 mutation CTEs: %v", err)
	}
	if m1ID != "k4-rev-a" || midID != "ref-1" || m2ID != "k4-rev-b" {
		t.Fatalf("reversed mid-CTE got (%q, %q, %q), want (k4-rev-a, ref-1, k4-rev-b)", m1ID, midID, m2ID)
	}

	// 5. Positional '?' placeholders across CTE + outer query.
	var posID, posTag string
	if err := db.QueryRow(`
		WITH m AS (INSERT INTO items (id, tag) VALUES (?, ?) RETURNING id, tag)
		SELECT id, tag FROM m WHERE id = ?
	`, "k5-pos", "tag-pos", "k5-pos").Scan(&posID, &posTag); err != nil {
		t.Fatalf("positional '?' mutation CTE: %v", err)
	}
	if posID != "k5-pos" || posTag != "tag-pos" {
		t.Fatalf("positional '?' got (%q, %q), want (k5-pos, tag-pos)", posID, posTag)
	}

	// 6. Arity mismatch (missing AND surplus args) MUST reject BEFORE any mutation CTE executes.
	var countBefore int
	if err := db.QueryRow(`SELECT COUNT(*) FROM items`).Scan(&countBefore); err != nil {
		t.Fatalf("count before arity checks: %v", err)
	}
	if _, err := db.Query(`
		WITH m AS (INSERT INTO items (id, tag) VALUES ($1, 'should-not-commit') RETURNING id, tag)
		SELECT id FROM m WHERE tag = $2
	`, "ghost-missing"); err == nil {
		t.Fatalf("expected error for missing arg on mutation CTE")
	}
	if _, err := db.Query(`
		WITH m AS (INSERT INTO items (id, tag) VALUES ($1, 'should-not-commit') RETURNING id, tag)
		SELECT id FROM m WHERE tag = $2
	`, "ghost-surplus", "should-not-commit", "extra"); err == nil {
		t.Fatalf("expected error for surplus arg on mutation CTE")
	}
	if _, err := db.Query(`
		WITH m AS (INSERT INTO items (id, tag) VALUES (?, 'should-not-commit') RETURNING id, tag)
		SELECT id FROM m WHERE tag = ?
	`, "ghost-pos-surplus", "should-not-commit", "extra"); err == nil {
		t.Fatalf("expected error for surplus positional arg on mutation CTE")
	}
	var countAfter int
	if err := db.QueryRow(`SELECT COUNT(*) FROM items`).Scan(&countAfter); err != nil {
		t.Fatalf("count after arity checks: %v", err)
	}
	if countAfter != countBefore {
		t.Fatalf("mutation CTE committed despite arity error: count went from %d to %d", countBefore, countAfter)
	}

	// 7. Wire type preservation: TIMESTAMPTZ vs TIMESTAMP returned through mutation CTE.
	rows, err := db.Query(`
		WITH ins AS (
			INSERT INTO ts_wire_items (id, local_ts, aware_ts)
			VALUES ($1, $2, $3)
			RETURNING id, local_ts, aware_ts
		)
		SELECT id, local_ts, aware_ts FROM ins
	`, "tw-1", "2026-05-01 14:30:15.123456+02:00", "2026-05-01 14:30:15.123456+02:00")
	if err != nil {
		t.Fatalf("mutation CTE timestamp wire types query: %v", err)
	}
	colTypes, err := rows.ColumnTypes()
	if err != nil {
		_ = rows.Close()
		t.Fatalf("ColumnTypes: %v", err)
	}
	if len(colTypes) != 3 {
		_ = rows.Close()
		t.Fatalf("len(ColumnTypes) = %d, want 3", len(colTypes))
	}
	if got := colTypes[1].DatabaseTypeName(); got != "TIMESTAMP" {
		_ = rows.Close()
		t.Fatalf("local_ts DatabaseTypeName = %q, want TIMESTAMP", got)
	}
	if got := colTypes[2].DatabaseTypeName(); got != "TIMESTAMPTZ" {
		_ = rows.Close()
		t.Fatalf("aware_ts DatabaseTypeName = %q, want TIMESTAMPTZ", got)
	}
	if !rows.Next() {
		_ = rows.Close()
		t.Fatalf("expected 1 row from ts_wire_items mutation CTE")
	}
	var gotID string
	var gotLocal, gotAware time.Time
	if err := rows.Scan(&gotID, &gotLocal, &gotAware); err != nil {
		_ = rows.Close()
		t.Fatalf("Scan ts_wire_items: %v", err)
	}
	_ = rows.Close()
	wantLocal := time.Date(2026, 5, 1, 14, 30, 15, 123456000, time.UTC)
	wantAware := time.Date(2026, 5, 1, 12, 30, 15, 123456000, time.UTC)
	if gotID != "tw-1" || !gotLocal.Equal(wantLocal) || !gotAware.Equal(wantAware) {
		t.Fatalf("ts_wire_items got (%q, %v, %v), want (tw-1, %v, %v)", gotID, gotLocal, gotAware, wantLocal, wantAware)
	}

	// 8. Direct driver.Session API also executes mutation CTEs cleanly with ReturnsRows/Columns/Query.
	_ = db.Close()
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
	prep, err := sess.Prepare(ctx, `
		WITH m AS (INSERT INTO items (id, tag) VALUES ($2, 'rt') RETURNING id, tag)
		SELECT id, tag FROM m WHERE tag = $1
	`)
	if err != nil {
		t.Fatalf("Session.Prepare mutation CTE: %v", err)
	}
	defer prep.Close()
	if !prep.ReturnsRows() {
		t.Fatalf("Prepared.ReturnsRows() = false for mutation CTE, want true")
	}
	if cols := prep.Columns(); len(cols) != 2 || cols[0] != "id" || cols[1] != "tag" {
		t.Fatalf("Prepared.Columns() = %v, want [id tag]", cols)
	}
	cur, err := prep.Query(ctx, []any{"rt", "k-runtime"})
	if err != nil {
		t.Fatalf("Prepared.Query mutation CTE: %v", err)
	}
	if !cur.Next() {
		_ = cur.Close()
		t.Fatalf("expected 1 row from Prepared.Query mutation CTE")
	}
	gotRTID, _ := cur.Cell(0).Text()
	gotRTTag, _ := cur.Cell(1).Text()
	_ = cur.Close()
	if gotRTID != "k-runtime" || gotRTTag != "rt" {
		t.Fatalf("Prepared.Query mutation CTE got (%q, %q), want (k-runtime, rt)", gotRTID, gotRTTag)
	}

	// 9. P1-4: Prepare-time Prepared.AppendSchema preserves TIMESTAMP vs TIMESTAMPTZ
	//    on mutation CTE outputs before any execution happens.
	prepTS, err := sess.Prepare(ctx, `
		WITH ins AS (
			INSERT INTO ts_wire_items (id, local_ts, aware_ts)
			VALUES ($1, $2, $3)
			RETURNING id, local_ts, aware_ts
		)
		SELECT id, local_ts, aware_ts FROM ins
	`)
	if err != nil {
		t.Fatalf("Session.Prepare timestamp mutation CTE: %v", err)
	}
	schema := prepTS.AppendSchema(nil)
	_ = prepTS.Close()
	if len(schema) != 3 {
		t.Fatalf("mutation CTE AppendSchema len = %d, want 3", len(schema))
	}
	if !schema[1].IsTimestamp || schema[1].TimestampKind != sqlast.TimestampTypeNoTZ {
		t.Fatalf("local_ts prepare schema = %+v, want IsTimestamp=true TimestampTypeNoTZ", schema[1])
	}
	if !schema[2].IsTimestamp || schema[2].TimestampKind != sqlast.TimestampTypeWithTZ {
		t.Fatalf("aware_ts prepare schema = %+v, want IsTimestamp=true TimestampTypeWithTZ", schema[2])
	}

	// 10. P1-5: Semantically invalid outer SELECT over a buildable mutation-CTE stub
	//     MUST fail at Prepare time so no mutation CTE can ever execute.
	if _, err := sess.Prepare(ctx, `
		WITH m AS (INSERT INTO items (id, tag) VALUES ($1, 'bad-outer') RETURNING id, tag)
		SELECT nonexistent_col FROM m
	`); err == nil {
		t.Fatalf("expected Prepare error for invalid outer SELECT on mutation CTE")
	}
}
