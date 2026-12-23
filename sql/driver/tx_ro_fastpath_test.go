package driver

import (
	"context"
	"database/sql"
	sqldriver "database/sql/driver"
	"fmt"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

func openTxROFixture(t *testing.T, accounts, entities, memberships int) (*sql.DB, func()) {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "txro.db")
	db, err := sql.Open("vibedb", dbPath)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	db.SetMaxOpenConns(2)
	ctx := context.Background()
	ddl := []string{
		`CREATE TABLE accounts (
			tenant_id integer NOT NULL,
			account_id text NOT NULL,
			name text NOT NULL,
			name_tsv tsvector NOT NULL,
			PRIMARY KEY (tenant_id, account_id)
		)`,
		`CREATE TABLE entities (
			tenant_id integer NOT NULL,
			entity_id text NOT NULL,
			kind text NOT NULL,
			title text NOT NULL,
			title_tsv tsvector NOT NULL,
			attrs jsonb NOT NULL,
			disabled boolean NOT NULL DEFAULT false,
			hidden boolean NOT NULL DEFAULT false,
			is_public boolean NOT NULL DEFAULT false,
			deleted_at bigint,
			last_event_at bigint,
			created_at bigint NOT NULL,
			PRIMARY KEY (tenant_id, entity_id)
		)`,
		`CREATE TABLE memberships (
			tenant_id integer NOT NULL,
			entity_id text NOT NULL,
			account_id text NOT NULL,
			deleted_at bigint,
			PRIMARY KEY (tenant_id, entity_id, account_id)
		)`,
		`CREATE TABLE notes (
			id integer PRIMARY KEY,
			body text NOT NULL
		)`,
	}
	for _, stmt := range ddl {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			_ = db.Close()
			t.Fatalf("ddl %q: %v", stmt, err)
		}
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		_ = db.Close()
		t.Fatalf("seed begin: %v", err)
	}
	for i := 0; i < accounts; i++ {
		name := fmt.Sprintf("person %05d", i)
		if i == 10 {
			name = "rareacct01 person"
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO accounts (tenant_id, account_id, name, name_tsv) VALUES (1, ?, ?, to_tsvector('simple', ?))`,
			fmt.Sprintf("acct-%05d", i), name, name); err != nil {
			_ = tx.Rollback()
			_ = db.Close()
			t.Fatalf("seed account %d: %v", i, err)
		}
	}
	for i := 0; i < entities; i++ {
		title := fmt.Sprintf("alpha item %05d", i)
		if i == 5 {
			title = "rareterm01 item"
		}
		tier := "silver"
		if i%2 == 0 {
			tier = "gold"
		}
		region := "us"
		if i%3 == 0 {
			region = "eu"
		}
		attrs := fmt.Sprintf(`{"tier":"%s","region":"%s"}`, tier, region)
		var lastEvent any
		if i%4 != 0 {
			lastEvent = int64(1000 + i)
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO entities (tenant_id, entity_id, kind, title, title_tsv, attrs, disabled, hidden, is_public, deleted_at, last_event_at, created_at) VALUES (1, ?, 'standard', ?, to_tsvector('simple', ?), ?::jsonb, ?, ?, ?, NULL, ?, ?)`,
			fmt.Sprintf("ent-%05d", i), title, title, attrs, i%20 == 0, i%25 == 0, i%5 == 0, lastEvent, int64(500+i)); err != nil {
			_ = tx.Rollback()
			_ = db.Close()
			t.Fatalf("seed entity %d: %v", i, err)
		}
	}
	for i := 0; i < memberships; i++ {
		e := i % entities
		a := (i*7 + 10) % accounts
		if i < 40 {
			a = 10
		}
		if i%3 == 0 {
			a = 1
		} else if i%3 == 1 {
			a = 2
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO memberships (tenant_id, entity_id, account_id, deleted_at) VALUES (1, ?, ?, NULL) ON CONFLICT DO NOTHING`,
			fmt.Sprintf("ent-%05d", e), fmt.Sprintf("acct-%05d", a)); err != nil {
			_ = tx.Rollback()
			_ = db.Close()
			t.Fatalf("seed membership %d: %v", i, err)
		}
	}
	if err := tx.Commit(); err != nil {
		_ = db.Close()
		t.Fatalf("seed commit: %v", err)
	}
	indexes := []string{
		`CREATE INDEX idx_accounts_name_tsv ON accounts USING gin (name_tsv)`,
		`CREATE INDEX idx_entities_title_tsv ON entities USING gin (title_tsv)`,
		`CREATE INDEX idx_entities_attrs ON entities USING gin (attrs)`,
		`CREATE INDEX idx_entities_sort ON entities (tenant_id, kind, last_event_at, created_at)`,
		`CREATE INDEX idx_memberships_account ON memberships (tenant_id, account_id, entity_id)`,
		`CREATE INDEX idx_memberships_entity ON memberships (tenant_id, entity_id)`,
	}
	for _, stmt := range indexes {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			_ = db.Close()
			t.Fatalf("index %q: %v", stmt, err)
		}
	}
	return db, func() { _ = db.Close() }
}

func txROPatterns() []struct {
	name string
	sql  string
} {
	return []struct {
		name string
		sql  string
	}{
		{
			name: "p1_rare",
			sql: `SELECT e.entity_id
FROM entities e
WHERE e.tenant_id = 1
  AND e.deleted_at IS NULL
  AND (
    e.title_tsv @@ to_tsquery('simple', 'rareterm01')
    OR EXISTS (
      SELECT 1
      FROM memberships m
      JOIN accounts a
        ON a.tenant_id = m.tenant_id AND a.account_id = m.account_id
      WHERE m.tenant_id = e.tenant_id
        AND m.entity_id = e.entity_id
        AND m.deleted_at IS NULL
        AND a.name_tsv @@ to_tsquery('simple', 'rareacct01')
    )
  )
ORDER BY GREATEST(e.last_event_at, e.created_at) DESC NULLS LAST, e.entity_id ASC
LIMIT 30`,
		},
		{
			name: "p2_semi_join",
			sql: `SELECT e.entity_id
FROM entities e
WHERE e.tenant_id = 1
  AND e.deleted_at IS NULL
  AND e.disabled IS NOT true
  AND e.hidden IS NOT true
  AND e.attrs @> '{"tier":"gold"}'::jsonb
  AND EXISTS (
    SELECT 1
    FROM memberships m
    WHERE m.tenant_id = e.tenant_id
      AND m.entity_id = e.entity_id
      AND m.account_id = 'acct-00010'
      AND m.deleted_at IS NULL
  )
ORDER BY GREATEST(e.last_event_at, e.created_at) DESC NULLS LAST, e.entity_id ASC
LIMIT 30`,
		},
		{
			name: "p3_cte_lateral",
			sql: `WITH filtered AS MATERIALIZED (
  SELECT
    e.tenant_id,
    e.entity_id,
    e.kind,
    ROW_NUMBER() OVER (
      ORDER BY GREATEST(e.last_event_at, e.created_at) DESC NULLS LAST, e.entity_id ASC
    ) AS _row_order
  FROM entities e
  WHERE e.tenant_id = 1
    AND e.deleted_at IS NULL
    AND EXISTS (
      SELECT 1
      FROM memberships m
      WHERE m.tenant_id = e.tenant_id
        AND m.entity_id = e.entity_id
        AND m.account_id = 'acct-00010'
        AND m.deleted_at IS NULL
    )
  ORDER BY GREATEST(e.last_event_at, e.created_at) DESC NULLS LAST, e.entity_id ASC
  LIMIT 30
)
SELECT f.entity_id, a.account_id
FROM filtered f
JOIN LATERAL (
  SELECT m.account_id
  FROM memberships m
  WHERE m.tenant_id = f.tenant_id
    AND m.entity_id = f.entity_id
    AND m.deleted_at IS NULL
  ORDER BY m.account_id ASC
  LIMIT 1
) a ON true
ORDER BY f._row_order`,
		},
		{
			name: "p4_multi_exists",
			sql: `SELECT e.entity_id
FROM entities e
WHERE e.tenant_id = 1
  AND e.deleted_at IS NULL
  AND EXISTS (
    SELECT 1
    FROM memberships m
    WHERE m.tenant_id = e.tenant_id
      AND m.entity_id = e.entity_id
      AND m.account_id = 'acct-00001'
      AND m.deleted_at IS NULL
  )
  AND EXISTS (
    SELECT 1
    FROM memberships m
    WHERE m.tenant_id = e.tenant_id
      AND m.entity_id = e.entity_id
      AND m.account_id = 'acct-00002'
      AND m.deleted_at IS NULL
  )
ORDER BY GREATEST(e.last_event_at, e.created_at) DESC NULLS LAST, e.entity_id ASC
LIMIT 30`,
		},
	}
}

func readAllIDs(t *testing.T, rows *sql.Rows) []string {
	t.Helper()
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		t.Fatalf("columns: %v", err)
	}
	var out []string
	for rows.Next() {
		vals := make([]sql.NullString, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatalf("scan: %v", err)
		}
		line := ""
		for i, v := range vals {
			if i > 0 {
				line += "|"
			}
			line += v.String
		}
		out = append(out, line)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows err: %v", err)
	}
	return out
}

func queryIDsDB(t *testing.T, ctx context.Context, db *sql.DB, q string) []string {
	t.Helper()
	rows, err := db.QueryContext(ctx, q)
	if err != nil {
		t.Fatalf("db query: %v", err)
	}
	return readAllIDs(t, rows)
}

func queryIDsTx(t *testing.T, ctx context.Context, tx *sql.Tx, q string) []string {
	t.Helper()
	rows, err := tx.QueryContext(ctx, q)
	if err != nil {
		t.Fatalf("tx query: %v", err)
	}
	return readAllIDs(t, rows)
}

func TestTxROFastPathDiagnostic(t *testing.T) {
	db, cleanup := openTxROFixture(t, 200, 600, 2000)
	defer cleanup()
	ctx := context.Background()

	for _, p := range txROPatterns() {
		t0 := time.Now()
		autoRes := queryIDsDB(t, ctx, db, p.sql)
		autoDur := time.Since(t0)

		t1 := time.Now()
		tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelDefault})
		if err != nil {
			t.Fatalf("%s begin: %v", p.name, err)
		}
		txRes := queryIDsTx(t, ctx, tx, p.sql)
		if err := tx.Commit(); err != nil {
			t.Fatalf("%s commit: %v", p.name, err)
		}
		txDur := time.Since(t1)

		t2 := time.Now()
		txRR, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
		if err != nil {
			t.Fatalf("%s begin rr: %v", p.name, err)
		}
		rrRes := queryIDsTx(t, ctx, txRR, p.sql)
		if err := txRR.Commit(); err != nil {
			t.Fatalf("%s rr commit: %v", p.name, err)
		}
		rrDur := time.Since(t2)

		if !slices.Equal(autoRes, txRes) || !slices.Equal(autoRes, rrRes) {
			t.Fatalf("%s mismatch:\nauto=%v\ntx  =%v\nrr  =%v", p.name, autoRes, txRes, rrRes)
		}
		t.Logf("%-16s rows=%2d auto=%8v tx_rc=%8v tx_rr_ro=%8v (rc/auto=%.1fx rr/auto=%.1fx)",
			p.name, len(autoRes), autoDur.Round(time.Microsecond), txDur.Round(time.Microsecond), rrDur.Round(time.Microsecond),
			float64(txDur)/float64(autoDur), float64(rrDur)/float64(autoDur))
	}

	// Verify routing flags and zero lease retention on every pattern.
	sqlConn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("db.Conn: %v", err)
	}
	defer sqlConn.Close()
	if err := sqlConn.Raw(func(driverConn any) error {
		c := driverConn.(*conn)
		tx, err := c.beginTx(ctx, sqldriver.TxOptions{}, nil)
		if err != nil {
			return err
		}
		c.tx = tx
		defer func() {
			_ = tx.Rollback()
			c.tx = nil
		}()
		for _, p := range txROPatterns() {
			rawSt, err := c.PrepareContext(ctx, p.sql)
			if err != nil {
				return fmt.Errorf("%s prepare: %w", p.name, err)
			}
			st := rawSt.(*stmt)
			if err := tx.refreshStatementCut(ctx, st.query.Table(), st.dependencies, nil); err != nil {
				_ = st.Close()
				return fmt.Errorf("%s refresh: %w", p.name, err)
			}
			if !st.txCleanDurableCatalogEligible() {
				_ = st.Close()
				return fmt.Errorf("%s: expected txCleanDurableCatalogEligible() == true", p.name)
			}
			_, handled, runErr := st.tryRunTxCleanDurableCatalog(ctx, nil)
			if runErr != nil {
				_ = st.Close()
				return fmt.Errorf("%s tryRunTxCleanDurableCatalog: %w", p.name, runErr)
			}
			if !handled {
				_ = st.Close()
				return fmt.Errorf("%s: expected handled == true", p.name)
			}
			if c.joinSnapshot.Len() != 0 {
				_ = st.Close()
				return fmt.Errorf("%s: leaked joinSnapshot len=%d", p.name, c.joinSnapshot.Len())
			}
			_ = st.Close()
		}
		return nil
	}); err != nil {
		t.Fatalf("conn.Raw: %v", err)
	}
}

func TestTxROFastPathDirtyAndUnrelatedIsolation(t *testing.T) {
	db, cleanup := openTxROFixture(t, 40, 120, 300)
	defer cleanup()
	ctx := context.Background()
	p1 := txROPatterns()[0].sql

	base := queryIDsDB(t, ctx, db, p1)
	if len(base) == 0 {
		t.Fatalf("expected non-empty baseline for p1_rare")
	}

	// 1. Dirty INSERT on entities must bypass fast path and be visible in tx only.
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin insert: %v", err)
	}
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO entities (tenant_id, entity_id, kind, title, title_tsv, attrs, disabled, hidden, is_public, deleted_at, last_event_at, created_at)
		 VALUES (1, 'ent-99999', 'standard', 'rareterm01 added', to_tsvector('simple', 'rareterm01 added'), '{"tier":"gold"}'::jsonb, false, false, false, NULL, 999999, 999999)`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("dirty insert: %v", err)
	}
	gotInsert := queryIDsTx(t, ctx, tx, p1)
	if len(gotInsert) == 0 || gotInsert[0] != "ent-99999" {
		_ = tx.Rollback()
		t.Fatalf("dirty insert not visible first: got=%v base=%v", gotInsert, base)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("rollback insert: %v", err)
	}
	if after := queryIDsDB(t, ctx, db, p1); !slices.Equal(after, base) {
		t.Fatalf("insert leaked after rollback: got=%v want=%v", after, base)
	}

	// 2. Dirty UPDATE (soft delete) on entities must be visible inside tx only.
	tx, err = db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin update: %v", err)
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE entities SET deleted_at = 12345 WHERE tenant_id = 1 AND entity_id = 'ent-00005'`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("dirty update: %v", err)
	}
	gotUpdate := queryIDsTx(t, ctx, tx, p1)
	if slices.Contains(gotUpdate, "ent-00005") {
		_ = tx.Rollback()
		t.Fatalf("soft-deleted entity still visible in tx: %v", gotUpdate)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("rollback update: %v", err)
	}
	if after := queryIDsDB(t, ctx, db, p1); !slices.Equal(after, base) {
		t.Fatalf("update leaked after rollback: got=%v want=%v", after, base)
	}

	// 3. Dirty DELETE on entities must be visible inside tx only.
	tx, err = db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin delete: %v", err)
	}
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM entities WHERE tenant_id = 1 AND entity_id = 'ent-00005'`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("dirty delete: %v", err)
	}
	gotDelete := queryIDsTx(t, ctx, tx, p1)
	if slices.Contains(gotDelete, "ent-00005") {
		_ = tx.Rollback()
		t.Fatalf("deleted entity still visible in tx: %v", gotDelete)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("rollback delete: %v", err)
	}

	// 4. Dirty TRUNCATE on memberships leaves only direct title_tsv match.
	tx, err = db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin truncate: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `TRUNCATE TABLE memberships`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("dirty truncate: %v", err)
	}
	gotTrunc := queryIDsTx(t, ctx, tx, p1)
	if !slices.Equal(gotTrunc, []string{"ent-00005"}) {
		_ = tx.Rollback()
		t.Fatalf("truncate mismatch: got=%v want=[ent-00005]", gotTrunc)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("rollback truncate: %v", err)
	}

	// 5. Dirty write on an unrelated table keeps p1 on the clean durable catalog fast path.
	sqlConn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("db.Conn: %v", err)
	}
	defer sqlConn.Close()
	if err := sqlConn.Raw(func(driverConn any) error {
		c := driverConn.(*conn)
		tx, err := c.beginTx(ctx, sqldriver.TxOptions{}, nil)
		if err != nil {
			return err
		}
		c.tx = tx
		defer func() {
			_ = tx.Rollback()
			c.tx = nil
		}()
		ins, err := c.PrepareContext(ctx, `INSERT INTO notes (id, body) VALUES (1, 'unrelated')`)
		if err != nil {
			return err
		}
		defer ins.Close()
		if _, err := ins.(sqldriver.StmtExecContext).ExecContext(ctx, nil); err != nil {
			return err
		}
		rawSt, err := c.PrepareContext(ctx, p1)
		if err != nil {
			return err
		}
		defer rawSt.Close()
		st := rawSt.(*stmt)
		if err := tx.refreshStatementCut(ctx, st.query.Table(), st.dependencies, nil); err != nil {
			return err
		}
		if !st.txCleanDurableCatalogEligible() {
			return fmt.Errorf("unrelated write unexpectedly disabled clean catalog fast path")
		}
		_, handled, err := st.tryRunTxCleanDurableCatalog(ctx, nil)
		if err != nil {
			return err
		}
		if !handled {
			return fmt.Errorf("expected handled == true with unrelated dirty table")
		}
		if c.joinSnapshot.Len() != 0 {
			return fmt.Errorf("leaked joinSnapshot len=%d", c.joinSnapshot.Len())
		}
		return nil
	}); err != nil {
		t.Fatalf("unrelated dirty write check: %v", err)
	}
}

func TestTxROFastPathConcurrentCommitSnapshotIsolation(t *testing.T) {
	db, cleanup := openTxROFixture(t, 40, 120, 300)
	defer cleanup()
	ctx := context.Background()
	p1 := txROPatterns()[0].sql

	for _, iso := range []struct {
		name  string
		level sql.IsolationLevel
	}{
		{"repeatable_read", sql.LevelRepeatableRead},
		{"serializable", sql.LevelSerializable},
	} {
		t.Run(iso.name, func(t *testing.T) {
			before := queryIDsDB(t, ctx, db, p1)
			tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: iso.level, ReadOnly: true})
			if err != nil {
				t.Fatalf("begin %s: %v", iso.name, err)
			}
			// Anchor snapshot before concurrent commit.
			first := queryIDsTx(t, ctx, tx, p1)
			if !slices.Equal(first, before) {
				_ = tx.Rollback()
				t.Fatalf("initial mismatch: got=%v want=%v", first, before)
			}

			// Commit a new matching row on another connection.
			entID := "ent-conc-" + iso.name
			if _, err := db.ExecContext(ctx,
				`INSERT INTO entities (tenant_id, entity_id, kind, title, title_tsv, attrs, disabled, hidden, is_public, deleted_at, last_event_at, created_at)
				 VALUES (1, ?, 'standard', 'rareterm01 concurrent', to_tsvector('simple', 'rareterm01 concurrent'), '{"tier":"gold"}'::jsonb, false, false, false, NULL, 999998, 999998)`,
				entID); err != nil {
				_ = tx.Rollback()
				t.Fatalf("concurrent insert: %v", err)
			}

			// Open snapshot tx must NOT observe the concurrently committed row.
			second := queryIDsTx(t, ctx, tx, p1)
			if !slices.Equal(second, before) {
				_ = tx.Rollback()
				t.Fatalf("%s broke snapshot isolation: got=%v want=%v", iso.name, second, before)
			}
			if err := tx.Commit(); err != nil {
				t.Fatalf("commit %s: %v", iso.name, err)
			}

			// Fresh READ COMMITTED tx MUST observe the committed row.
			txRC, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelDefault})
			if err != nil {
				t.Fatalf("begin rc: %v", err)
			}
			rcRows := queryIDsTx(t, ctx, txRC, p1)
			if err := txRC.Commit(); err != nil {
				t.Fatalf("commit rc: %v", err)
			}
			if !slices.Contains(rcRows, entID) {
				t.Fatalf("fresh rc tx did not observe %s: %v", entID, rcRows)
			}
		})
	}

	// Verify tryRunTxCleanDurableCatalog explicitly falls back (handled == false)
	// with zero leaked leases when a concurrent commit advances Generation().
	sqlConn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("db.Conn: %v", err)
	}
	defer sqlConn.Close()
	if err := sqlConn.Raw(func(driverConn any) error {
		c := driverConn.(*conn)
		tx, err := c.beginTx(ctx, sqldriver.TxOptions{Isolation: sqldriver.IsolationLevel(sql.LevelRepeatableRead), ReadOnly: true}, nil)
		if err != nil {
			return err
		}
		c.tx = tx
		defer func() {
			_ = tx.Rollback()
			c.tx = nil
		}()
		rawSt, err := c.PrepareContext(ctx, p1)
		if err != nil {
			return err
		}
		defer rawSt.Close()
		st := rawSt.(*stmt)
		if !st.txCleanDurableCatalogEligible() {
			return fmt.Errorf("expected clean RR tx to be eligible before concurrent commit")
		}
		// Commit through a second connection while tx stays pinned.
		if _, err := db.ExecContext(ctx,
			`INSERT INTO entities (tenant_id, entity_id, kind, title, title_tsv, attrs, disabled, hidden, is_public, deleted_at, last_event_at, created_at)
			 VALUES (1, 'ent-conc-gen-check', 'standard', 'rareterm01 race', to_tsvector('simple', 'rareterm01 race'), '{"tier":"gold"}'::jsonb, false, false, false, NULL, 999997, 999997)`); err != nil {
			return err
		}
		_, handled, err := st.tryRunTxCleanDurableCatalog(ctx, nil)
		if err != nil {
			return err
		}
		if handled {
			return fmt.Errorf("expected handled == false after concurrent commit advanced generation")
		}
		if c.joinSnapshot.Len() != 0 {
			return fmt.Errorf("leaked joinSnapshot len=%d after fallback", c.joinSnapshot.Len())
		}
		return nil
	}); err != nil {
		t.Fatalf("generation mismatch fallback check: %v", err)
	}
}
