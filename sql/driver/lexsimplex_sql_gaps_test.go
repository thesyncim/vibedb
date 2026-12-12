package driver

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
)

func TestLexSimplexSQLGap1_DriverCTEGroupByFilter(t *testing.T) {
	db := openTestDB(t)
	for _, ddl := range []string{
		`CREATE TABLE court_decisions (id BIGINT PRIMARY KEY, court TEXT, outcome TEXT)`,
		`INSERT INTO court_decisions (id, court, outcome) VALUES
			(1, 'STJ', 'procedente'),
			(2, 'STJ', 'improcedente'),
			(3, 'STJ', 'procedente'),
			(4, 'TRL', 'improcedente')`,
	} {
		if _, err := db.Exec(ddl); err != nil {
			t.Fatal(err)
		}
	}

	rows, err := db.Query(`
		WITH base AS (SELECT court, outcome FROM court_decisions)
		SELECT court, COUNT(*) FILTER (WHERE outcome = 'procedente') AS proc_cnt, COUNT(*) AS total
		FROM base
		GROUP BY court
		ORDER BY court`)
	if err != nil {
		t.Fatalf("CTE + FILTER + GROUP BY failed: %v", err)
	}
	defer rows.Close()

	type row struct {
		court string
		proc  int64
		total int64
	}
	var got []row
	for rows.Next() {
		var r row
		if err := rows.Scan(&r.court, &r.proc, &r.total); err != nil {
			t.Fatal(err)
		}
		got = append(got, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	want := []row{{"STJ", 2, 3}, {"TRL", 0, 1}}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

func TestLexSimplexSQLGap2_DriverAnyAllAndContains(t *testing.T) {
	db := openTestDB(t)
	for _, stmt := range []string{
		`CREATE TABLE law_articles (
			id BIGINT PRIMARY KEY,
			status TEXT NOT NULL CHECK (status = ANY(ARRAY['em_vigor'::text, 'revogado'::text, 'parcial'::text])),
			cited_articles JSONB
		)`,
		`INSERT INTO law_articles (id, status, cited_articles) VALUES
			(1, 'em_vigor', '["art1","art2"]'),
			(2, 'revogado', '["art2","art3"]'),
			(3, 'parcial',  '["art1","art3"]')`,
	} {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatal(err)
		}
	}

	// CHECK constraint using = ANY(ARRAY[...]) must reject invalid status.
	if _, err := db.Exec(`INSERT INTO law_articles (id, status, cited_articles) VALUES (99, 'invalid', '[]')`); err == nil {
		t.Fatal("expected CHECK constraint failure for status = 'invalid'")
	}

	// = ANY(?) with JSON array parameter
	rows, err := db.Query(`SELECT id FROM law_articles WHERE status = ANY(?) ORDER BY id`, `["em_vigor","parcial"]`)
	if err != nil {
		t.Fatalf("= ANY($1) failed: %v", err)
	}
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	rows.Close()
	if len(ids) != 2 || ids[0] != 1 || ids[1] != 3 {
		t.Fatalf("= ANY($1) ids = %v, want [1 3]", ids)
	}

	// <> ALL(ARRAY[...])
	var single int64
	if err := db.QueryRow(`SELECT id FROM law_articles WHERE status <> ALL(ARRAY['em_vigor', 'parcial'])`).Scan(&single); err != nil || single != 2 {
		t.Fatalf("<> ALL = %d, err=%v; want 2", single, err)
	}

	// @> ARRAY[...]
	if err := db.QueryRow(`SELECT id FROM law_articles WHERE cited_articles @> ARRAY['art1', 'art2']`).Scan(&single); err != nil || single != 1 {
		t.Fatalf("@> ARRAY[...] = %d, err=%v; want 1", single, err)
	}
}

func TestLexSimplexSQLGap3_DriverJoinOnExprAndScalarILike(t *testing.T) {
	db := openTestDB(t)
	for _, stmt := range []string{
		`CREATE TABLE diplomas (id BIGINT PRIMARY KEY, short_code TEXT, parent_id BIGINT)`,
		`CREATE TABLE refs (id BIGINT PRIMARY KEY, dst_code TEXT)`,
		`CREATE TABLE official_tables (id BIGINT PRIMARY KEY, table_code TEXT, value_json JSONB)`,
		`INSERT INTO diplomas (id, short_code, parent_id) VALUES (1, 'dl 68/2004', NULL), (2, 'lei 10/2020', 1)`,
		`INSERT INTO refs (id, dst_code) VALUES (100, 'DL 68/2004')`,
		`INSERT INTO official_tables (id, table_code, value_json) VALUES (1, 'IMT_HPP', '{"taxa":0.02,"limite":104261}')`,
	} {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatal(err)
		}
	}

	var did, rid int64
	if err := db.QueryRow(`
		SELECT d.id, r.id
		FROM diplomas d
		JOIN refs r ON upper(d.short_code) = r.dst_code`).Scan(&did, &rid); err != nil || did != 1 || rid != 100 {
		t.Fatalf("computed JOIN ON upper() = (%d, %d), err=%v", did, rid, err)
	}

	var parentCode string
	if err := db.QueryRow(`
		SELECT p.short_code
		FROM diplomas d
		JOIN diplomas p ON p.id = COALESCE(d.parent_id, d.id)
		WHERE d.id = 2`).Scan(&parentCode); err != nil || parentCode != "dl 68/2004" {
		t.Fatalf("computed JOIN ON COALESCE() = %q, err=%v", parentCode, err)
	}

	var tid int64
	if err := db.QueryRow(`
		SELECT id FROM official_tables
		WHERE table_code = 'IMT_HPP' AND value_json::text ILIKE '%104261%'`).Scan(&tid); err != nil || tid != 1 {
		t.Fatalf("value_json::text ILIKE = %d, err=%v", tid, err)
	}
}

func TestLexSimplexSQLGap4_DriverScalarSubqueriesInSelect(t *testing.T) {
	db := openTestDB(t)
	for _, stmt := range []string{
		`CREATE TABLE legal_cases (id TEXT PRIMARY KEY, workspace_id TEXT, name TEXT, updated_at TEXT)`,
		`CREATE TABLE case_items (id TEXT PRIMARY KEY, case_id TEXT, label TEXT)`,
		`CREATE TABLE case_documents (id TEXT PRIMARY KEY, case_id TEXT)`,
		`INSERT INTO legal_cases (id, workspace_id, name, updated_at) VALUES ('c1', 'ws_local', 'Caso 1', '2026-01-02'), ('c2', 'ws_local', 'Caso 2', '2026-01-01')`,
		`INSERT INTO case_items (id, case_id, label) VALUES ('i1', 'c1', 'a'), ('i2', 'c1', 'b')`,
	} {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatal(err)
		}
	}

	// Exact q-case-list-correlated pattern (including empty case_documents table!)
	rows, err := db.Query(`
		SELECT c.id, c.name,
		       (SELECT COUNT(*) FROM case_items i WHERE i.case_id = c.id) AS item_cnt,
		       (SELECT COUNT(*) FROM case_documents d WHERE d.case_id = c.id) AS doc_cnt
		FROM legal_cases c
		WHERE c.workspace_id = 'ws_local'
		ORDER BY c.updated_at DESC
		LIMIT 60`)
	if err != nil {
		t.Fatalf("correlated scalar subquery query failed: %v", err)
	}
	type res struct {
		id, name string
		items    int64
		docs     int64
	}
	var got []res
	for rows.Next() {
		var r res
		if err := rows.Scan(&r.id, &r.name, &r.items, &r.docs); err != nil {
			t.Fatal(err)
		}
		got = append(got, r)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	want := []res{{"c1", "Caso 1", 2, 0}, {"c2", "Caso 2", 0, 0}}
	if len(got) != 2 || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("correlated scalar subquery = %+v, want %+v", got, want)
	}

	// Uncorrelated FROM-less scalar subquery (both COUNT/string LIMIT 1 and 0-row NULL)
	var maxID sql.NullString
	var emptyVal sql.NullString
	if err := db.QueryRow(`
		SELECT (SELECT id FROM case_items ORDER BY id DESC LIMIT 1), (SELECT id FROM case_documents LIMIT 1)`).Scan(&maxID, &emptyVal); err != nil {
		t.Fatalf("uncorrelated FROM-less scalar subquery: %v", err)
	}
	if !maxID.Valid || maxID.String != "i2" || emptyVal.Valid {
		t.Fatalf("uncorrelated = (%v, %v), want (i2, NULL)", maxID, emptyVal)
	}

	// >1 row must return CardinalityViolationError (21000)
	var dummy string
	err = db.QueryRow(`SELECT (SELECT id FROM case_items)`).Scan(&dummy)
	var cardErr *query.CardinalityViolationError
	if !errors.As(err, &cardErr) {
		t.Fatalf("expected CardinalityViolationError, got %v", err)
	}
}

func TestLexSimplexSQLGap5_DriverUpdateFromAndCapture(t *testing.T) {
	ctx := context.Background()
	database, session := openRuntimeSession(t)
	t.Cleanup(func() {
		_ = session.Close()
		_ = database.Close()
	})

	for _, stmt := range []string{
		`CREATE TABLE sa_accounts (
			id BIGINT PRIMARY KEY,
			name TEXT NOT NULL,
			balance BIGINT NOT NULL CHECK (balance >= 0),
			tag TEXT NOT NULL DEFAULT 'reset'
		)`,
		`CREATE TABLE sa_adjustments (
			id BIGINT PRIMARY KEY,
			account_id BIGINT NOT NULL,
			delta BIGINT NOT NULL
		)`,
		`INSERT INTO sa_accounts (id, name, balance, tag) VALUES
			(1, 'checking', 100, 'orig'),
			(2, 'savings',  500, 'orig'),
			(3, 'reserve',   50, 'orig')`,
		`INSERT INTO sa_adjustments (id, account_id, delta) VALUES
			(1, 1, 25),
			(2, 2, -50)`,
	} {
		if err := testRuntimeExec(session, stmt, nil); err != nil {
			t.Fatalf("setup %q: %v", stmt, err)
		}
	}

	// 1. CaptureMutationImagesInto MUST succeed on UPDATE ... FROM (previously failed with
	//    "query: UPDATE has no document scan to filter" in cluster/shardservice execution!).
	const updFromSQL = `
		UPDATE sa_accounts
		SET balance = sa_accounts.balance + sa_adjustments.delta, tag = DEFAULT
		FROM sa_adjustments
		WHERE sa_accounts.id = sa_adjustments.account_id`
	prep := runtimePrepare(t, session, updFromSQL)
	var images []capturedMutationImage
	if err := prep.CaptureMutationImagesInto(ctx, nil, func(key, before, after []byte) error {
		images = append(images, capturedMutationImage{
			key:    append([]byte(nil), key...),
			before: append([]byte(nil), before...),
			after:  append([]byte(nil), after...),
		})
		return nil
	}); err != nil {
		t.Fatalf("CaptureMutationImagesInto(UPDATE FROM): %v", err)
	}
	if len(images) != 2 {
		t.Fatalf("UPDATE FROM captured %d images, want 2", len(images))
	}
	for _, img := range images {
		if !bytes.Contains(img.after, []byte(`"tag":"reset"`)) {
			t.Fatalf("expected DEFAULT tag='reset' in after=%s", img.after)
		}
	}

	// 2. CaptureMutationInto MUST also succeed on non-computed UPDATE ... FROM and DELETE ... USING.
	simpleUpdPrep := runtimePrepare(t, session, `
		UPDATE sa_accounts SET tag = 'captured'
		FROM sa_adjustments
		WHERE sa_accounts.id = sa_adjustments.account_id`)
	var capturedKeys int
	if err := simpleUpdPrep.CaptureMutationInto(ctx, nil, func(key, before []byte) error {
		capturedKeys++
		return nil
	}); err != nil {
		t.Fatalf("CaptureMutationInto(UPDATE FROM): %v", err)
	}
	if capturedKeys != 2 {
		t.Fatalf("CaptureMutationInto(UPDATE FROM) count = %d, want 2", capturedKeys)
	}

	delPrep := runtimePrepare(t, session, `
		DELETE FROM sa_accounts USING sa_adjustments
		WHERE sa_accounts.id = sa_adjustments.account_id AND sa_adjustments.delta < 0`)
	var delImages int
	if err := delPrep.CaptureMutationImagesInto(ctx, nil, func(key, before, after []byte) error {
		if len(before) == 0 || after != nil {
			t.Fatalf("DELETE USING unexpected before=%s after=%s", before, after)
		}
		delImages++
		return nil
	}); err != nil {
		t.Fatalf("CaptureMutationImagesInto(DELETE USING): %v", err)
	}
	if delImages != 1 {
		t.Fatalf("DELETE USING captured %d images, want 1", delImages)
	}

	// 3. Execute UPDATE ... FROM ... RETURNING directly via database/sql (embedded).
	db := openTestDB(t)
	for _, stmt := range []string{
		`CREATE TABLE a (id BIGINT PRIMARY KEY, v BIGINT NOT NULL CHECK (v >= 0), tag TEXT DEFAULT 'def')`,
		`CREATE TABLE b (id BIGINT PRIMARY KEY, v BIGINT NOT NULL)`,
		`INSERT INTO a (id, v, tag) VALUES (1, 10, 'old'), (2, 20, 'old')`,
		`INSERT INTO b (id, v) VALUES (1, 100)`,
	} {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatal(err)
		}
	}
	var retID, retV int64
	var retTag string
	if err := db.QueryRow(`
		UPDATE a SET v = b.v, tag = DEFAULT
		FROM b
		WHERE a.id = b.id
		RETURNING a.id, a.v, a.tag`).Scan(&retID, &retV, &retTag); err != nil {
		t.Fatalf("UPDATE FROM RETURNING: %v", err)
	}
	if retID != 1 || retV != 100 || retTag != "def" {
		t.Fatalf("UPDATE FROM RETURNING = (%d, %d, %q), want (1, 100, def)", retID, retV, retTag)
	}

	// 4. Self-join UPDATE ... FROM must deduplicate snapshot collection dependencies.
	if _, err := db.Exec(`UPDATE a SET v = a2.v + 5 FROM a AS a2 WHERE a.id = 2 AND a2.id = 1`); err != nil {
		t.Fatalf("self-join UPDATE FROM: %v", err)
	}
	if err := db.QueryRow(`SELECT v FROM a WHERE id = 2`).Scan(&retV); err != nil || retV != 105 {
		t.Fatalf("after self-join UPDATE FROM, v=%d err=%v; want 105", retV, err)
	}

	// 5. CHECK constraint violation during UPDATE ... FROM must fail cleanly.
	if _, err := db.Exec(`INSERT INTO b (id, v) VALUES (2, -999)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`UPDATE a SET v = b.v FROM b WHERE a.id = b.id AND b.id = 2`); err == nil {
		t.Fatal("expected CHECK constraint failure on negative v in UPDATE FROM")
	}
}

func TestLexSimplexSQLGap6_DriverInColsAndOnConflictUnique(t *testing.T) {
	db := openTestDB(t)
	for _, stmt := range []string{
		`CREATE TABLE gorm_users (
			id BIGSERIAL PRIMARY KEY,
			email TEXT NOT NULL UNIQUE,
			name TEXT NOT NULL,
			code TEXT UNIQUE,
			role TEXT NOT NULL DEFAULT 'member'
		)`,
		`CREATE TABLE tenant_items (
			id BIGINT PRIMARY KEY,
			tenant_id TEXT NOT NULL,
			sku TEXT,
			qty BIGINT NOT NULL,
			UNIQUE (tenant_id, sku)
		)`,
	} {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatal(err)
		}
	}

	// 1. Insert initial row omitting BIGSERIAL PK
	var id1 int64
	if err := db.QueryRow(`INSERT INTO gorm_users (email, name, code) VALUES ('u1@gorm.dev', 'Initial', 'C1') RETURNING id`).Scan(&id1); err != nil {
		t.Fatalf("initial insert: %v", err)
	}

	// 2. Exact GORM Upsert/OnConflictUniqueColumnDoUpdate: explicit conflicting email with different id
	var retID int64
	var retEmail, retName, retRole string
	if err := db.QueryRow(`
		INSERT INTO gorm_users (id, email, name, code)
		VALUES (500, 'u1@gorm.dev', 'Updated', 'C1-NEW')
		ON CONFLICT (email) DO UPDATE SET name = EXCLUDED.name, code = EXCLUDED.code
		RETURNING id, email, name, role`).Scan(&retID, &retEmail, &retName, &retRole); err != nil {
		t.Fatalf("ON CONFLICT (email) DO UPDATE: %v", err)
	}
	if retID != id1 || retEmail != "u1@gorm.dev" || retName != "Updated" || retRole != "member" {
		t.Fatalf("upsert RETURNING = (%d, %q, %q, %q), want (%d, u1@gorm.dev, Updated, member)",
			retID, retEmail, retName, retRole, id1)
	}

	// Verify secondary unique index on `code` was atomically updated (old 'C1' freed, 'C1-NEW' claimed)
	if _, err := db.Exec(`INSERT INTO gorm_users (id, email, name, code) VALUES (2, 'u2@gorm.dev', 'Second', 'C1')`); err != nil {
		t.Fatalf("old code 'C1' should be free after upsert update: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO gorm_users (id, email, name, code) VALUES (3, 'u3@gorm.dev', 'Third', 'C1-NEW')`); !errors.Is(err, ErrUniqueConstraint) {
		t.Fatalf("expected ErrUniqueConstraint for duplicate code 'C1-NEW', got %v", err)
	}

	// 3. PK conflict when targeting (email) MUST still fail with ErrDuplicatePrimaryKey!
	if _, err := db.Exec(`
		INSERT INTO gorm_users (id, email, name)
		VALUES (?, 'fresh@gorm.dev', 'DupPK')
		ON CONFLICT (email) DO UPDATE SET name = EXCLUDED.name`, id1); !errors.Is(err, ErrDuplicatePrimaryKey) {
		t.Fatalf("expected ErrDuplicatePrimaryKey when PK collides under ON CONFLICT (email), got %v", err)
	}

	// 4. Batch-local duplicate on unique target under DO UPDATE -> ErrUpsertCardinality; under DO NOTHING -> skips second
	if _, err := db.Exec(`
		INSERT INTO gorm_users (id, email, name)
		VALUES (10, 'batch@gorm.dev', 'First'), (11, 'batch@gorm.dev', 'Second')
		ON CONFLICT (email) DO UPDATE SET name = EXCLUDED.name`); !errors.Is(err, ErrUpsertCardinality) {
		t.Fatalf("expected ErrUpsertCardinality for batch duplicate email, got %v", err)
	}
	res, err := db.Exec(`
		INSERT INTO gorm_users (id, email, name)
		VALUES (10, 'batch@gorm.dev', 'First'), (11, 'batch@gorm.dev', 'Second'), (12, 'u1@gorm.dev', 'Existing')
		ON CONFLICT (email) DO NOTHING`)
	if err != nil {
		t.Fatalf("ON CONFLICT (email) DO NOTHING batch: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("DO NOTHING affected = %d, want 1", n)
	}

	// 5. Multi-column composite UNIQUE (tenant_id, sku) with reversed ON CONFLICT (sku, tenant_id) + NULL distinctness
	if _, err := db.Exec(`INSERT INTO tenant_items (id, tenant_id, sku, qty) VALUES (1, 't1', 'SKU-A', 5), (2, 't1', NULL, 1)`); err != nil {
		t.Fatal(err)
	}
	var gotQty int64
	if err := db.QueryRow(`
		INSERT INTO tenant_items (id, tenant_id, sku, qty) VALUES (99, 't1', 'SKU-A', 12)
		ON CONFLICT (sku, tenant_id) DO UPDATE SET qty = tenant_items.qty + EXCLUDED.qty
		RETURNING qty`).Scan(&gotQty); err != nil || gotQty != 17 {
		t.Fatalf("composite ON CONFLICT (sku, tenant_id) qty = %d, err=%v; want 17", gotQty, err)
	}
	// NULL in composite unique column never conflicts (PostgreSQL semantics).
	if _, err := db.Exec(`
		INSERT INTO tenant_items (id, tenant_id, sku, qty) VALUES (3, 't1', NULL, 2)
		ON CONFLICT (tenant_id, sku) DO UPDATE SET qty = EXCLUDED.qty`); err != nil {
		t.Fatalf("NULL composite unique insert should not conflict: %v", err)
	}
	var nullCount int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM tenant_items WHERE sku IS NULL`).Scan(&nullCount); err != nil || nullCount != 2 {
		t.Fatalf("NULL composite unique count = %d, err=%v; want 2", nullCount, err)
	}

	// 6. Non-unique column conflict target must fail with FeatureNotSupportedError
	_, err = db.Exec(`INSERT INTO gorm_users (id, email, name) VALUES (99, 'x@y.z', 'X') ON CONFLICT (name) DO NOTHING`)
	var unsupported *sqlast.FeatureNotSupportedError
	if !errors.As(err, &unsupported) {
		t.Fatalf("expected FeatureNotSupportedError for non-unique conflict target, got %v", err)
	}

	// 7. INSERT ... SELECT ... ON CONFLICT (email) DO NOTHING
	if _, err := db.Exec(`
		INSERT INTO gorm_users (id, email, name)
		SELECT 20, 'u1@gorm.dev', 'SkipMe'
		UNION ALL
		SELECT 21, 'fromselect@gorm.dev', 'KeepMe'
		ON CONFLICT (email) DO NOTHING`); err != nil {
		t.Fatalf("INSERT SELECT ON CONFLICT (email) DO NOTHING: %v", err)
	}
	var cnt int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM gorm_users WHERE email = 'fromselect@gorm.dev'`).Scan(&cnt); err != nil || cnt != 1 {
		t.Fatalf("INSERT SELECT unique upsert count = %d, err=%v; want 1", cnt, err)
	}

	// 8. CaptureMutationImagesInto for ON CONFLICT (email) DO UPDATE
	ctx := context.Background()
	database, session := openRuntimeSession(t)
	t.Cleanup(func() {
		_ = session.Close()
		_ = database.Close()
	})
	for _, stmt := range []string{
		`CREATE TABLE cap_users (id BIGINT PRIMARY KEY, email TEXT NOT NULL UNIQUE, name TEXT NOT NULL)`,
		`INSERT INTO cap_users (id, email, name) VALUES (1, 'a@example.com', 'Old')`,
	} {
		if err := testRuntimeExec(session, stmt, nil); err != nil {
			t.Fatal(err)
		}
	}
	capPrep := runtimePrepare(t, session, `
		INSERT INTO cap_users (id, email, name)
		VALUES (500, 'a@example.com', 'Updated'), (501, 'b@example.com', 'Fresh')
		ON CONFLICT (email) DO UPDATE SET name = EXCLUDED.name`)
	var capImgs []capturedMutationImage
	if err := capPrep.CaptureMutationImagesInto(ctx, nil, func(key, before, after []byte) error {
		var bCopy []byte
		if before != nil {
			bCopy = append([]byte(nil), before...)
		}
		capImgs = append(capImgs, capturedMutationImage{
			key:    append([]byte(nil), key...),
			before: bCopy,
			after:  append([]byte(nil), after...),
		})
		return nil
	}); err != nil {
		t.Fatalf("CaptureMutationImagesInto(ON CONFLICT (email)): %v", err)
	}
	if len(capImgs) != 2 {
		t.Fatalf("captured %d rows, want 2", len(capImgs))
	}
	if !strings.Contains(string(capImgs[0].after), `"id":1`) || !strings.Contains(string(capImgs[0].after), `"name":"Updated"`) {
		t.Fatalf("conflict image[0] after = %s, want id=1 name=Updated", capImgs[0].after)
	}
	if capImgs[1].before != nil || !strings.Contains(string(capImgs[1].after), `"id":501`) {
		t.Fatalf("fresh image[1] before=%s after=%s, want nil before and id=501", capImgs[1].before, capImgs[1].after)
	}

	// 9. Explicit transaction (BEGIN / SAVEPOINT / uncommitted overlay / COMMIT)
	//    for BOTH UPDATE ... FROM and INSERT ... ON CONFLICT (email) DO UPDATE.
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`INSERT INTO gorm_users (id, email, name) VALUES (70, 'txonly@gorm.dev', 'TxInitial')`); err != nil {
		t.Fatalf("tx initial insert: %v", err)
	}
	var txID int64
	var txName string
	if err := tx.QueryRow(`
		INSERT INTO gorm_users (id, email, name) VALUES (700, 'txonly@gorm.dev', 'TxUpdated')
		ON CONFLICT (email) DO UPDATE SET name = EXCLUDED.name
		RETURNING id, name`).Scan(&txID, &txName); err != nil {
		t.Fatalf("tx ON CONFLICT (email) DO UPDATE against uncommitted row: %v", err)
	}
	if txID != 70 || txName != "TxUpdated" {
		t.Fatalf("tx upsert RETURNING = (%d, %q), want (70, TxUpdated)", txID, txName)
	}
	if _, err := tx.Exec(`SAVEPOINT sp_upsert`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`
		INSERT INTO gorm_users (id, email, name) VALUES (701, 'txonly@gorm.dev', 'RolledBack')
		ON CONFLICT (email) DO UPDATE SET name = EXCLUDED.name`); err != nil {
		t.Fatalf("tx savepoint upsert: %v", err)
	}
	if _, err := tx.Exec(`ROLLBACK TO SAVEPOINT sp_upsert`); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("tx commit: %v", err)
	}
	if err := db.QueryRow(`SELECT name FROM gorm_users WHERE id = 70`).Scan(&txName); err != nil || txName != "TxUpdated" {
		t.Fatalf("after tx commit + savepoint rollback, name=%q err=%v; want TxUpdated", txName, err)
	}

	// Transactional UPDATE ... FROM seeing uncommitted joined rows + DELETE ... USING
	tx2, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx2.Rollback()
	if _, err := tx2.Exec(`INSERT INTO tenant_items (id, tenant_id, sku, qty) VALUES (50, 't2', 'SKU-X', 10)`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx2.Exec(`
		UPDATE tenant_items SET qty = tenant_items.qty + src.qty
		FROM tenant_items AS src
		WHERE tenant_items.id = 1 AND src.id = 50`); err != nil {
		t.Fatalf("tx UPDATE FROM: %v", err)
	}
	if err := tx2.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT qty FROM tenant_items WHERE id = 1`).Scan(&gotQty); err != nil || gotQty != 27 {
		t.Fatalf("after tx UPDATE FROM, qty=%d err=%v; want 27", gotQty, err)
	}
}

func TestScalarSubqueryPrepareValidatesMissingTables(t *testing.T) {
	db := openTestDB(t)
	if _, err := db.Exec(`CREATE TABLE existing_docs (id BIGINT PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name string
		sql  string
	}{
		{
			name: "select_projection_missing_table",
			sql:  `SELECT id, (SELECT v FROM missing_subquery_tbl WHERE k = existing_docs.id) FROM existing_docs`,
		},
		{
			name: "select_projection_unknown_pg_catalog_table",
			sql: `SELECT a.attname, (SELECT c.collname FROM pg_catalog.pg_collation c WHERE c.oid = a.attcollation) AS attcollation
				FROM pg_catalog.pg_attribute a`,
		},
		{
			name: "order_by_scalar_subquery_missing_table",
			sql:  `SELECT id FROM existing_docs ORDER BY (SELECT v FROM missing_order_tbl LIMIT 1)`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			st, err := db.Prepare(tc.sql)
			if err == nil {
				_ = st.Close()
				t.Fatalf("Prepare(%s) succeeded, want missing table error", tc.sql)
			}
			if !errors.Is(err, ErrTableNotFound) {
				t.Fatalf("Prepare(%s) err = %v, want ErrTableNotFound", tc.sql, err)
			}
		})
	}
}
