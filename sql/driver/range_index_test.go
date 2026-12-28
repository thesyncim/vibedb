package driver

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
)

func TestRangeIdxExcludeAndGiSTEndToEnd(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "rangeidx.vdb")
	db, err := sql.Open("vibedb", dbPath)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	setup := []string{
		`CREATE EXTENSION IF NOT EXISTS btree_gist`,
		`CREATE TABLE article_versions (
			id BIGINT PRIMARY KEY,
			diploma_id BIGINT NOT NULL,
			article_key TEXT NOT NULL,
			valid_range DATERANGE NOT NULL,
			CONSTRAINT no_overlap EXCLUDE USING gist (
				diploma_id WITH =,
				article_key WITH =,
				valid_range WITH &&
			)
		)`,
		`CREATE INDEX idx_av_valid_range ON article_versions USING gist (valid_range)`,
	}
	for _, q := range setup {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("setup %q: %v", q, err)
		}
	}

	// Non-overlapping adjacent intervals on same partition succeed.
	if _, err := db.Exec(`INSERT INTO article_versions (id, diploma_id, article_key, valid_range) VALUES (1, 10, 'art_1', '[2020-01-01,2022-01-01)')`); err != nil {
		t.Fatalf("insert 1: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO article_versions (id, diploma_id, article_key, valid_range) VALUES (2, 10, 'art_1', '[2022-01-01,2025-01-01)')`); err != nil {
		t.Fatalf("insert 2 (adjacent): %v", err)
	}
	// Same range on a different partition succeeds.
	if _, err := db.Exec(`INSERT INTO article_versions (id, diploma_id, article_key, valid_range) VALUES (3, 10, 'art_2', '[2020-01-01,2022-01-01)')`); err != nil {
		t.Fatalf("insert 3 (different partition): %v", err)
	}

	// Overlapping interval on same partition MUST fail with ErrExclusionViolation (SQLSTATE 23P01).
	_, err = db.Exec(`INSERT INTO article_versions (id, diploma_id, article_key, valid_range) VALUES (4, 10, 'art_1', '[2021-06-01,2023-01-01)')`)
	if !errors.Is(err, ErrExclusionViolation) {
		t.Fatalf("overlapping INSERT err = %v, want ErrExclusionViolation", err)
	}
	var sqlstater interface{ SQLState() string }
	if !errors.As(err, &sqlstater) || sqlstater.SQLState() != "23P01" {
		t.Fatalf("SQLState = %v, want 23P01", err)
	}

	// UPDATE shifting row 1's own range without overlapping row 2 succeeds (self-exclusion).
	if _, err := db.Exec(`UPDATE article_versions SET valid_range = '[2019-01-01,2021-12-31)' WHERE id = 1`); err != nil {
		t.Fatalf("non-overlapping self UPDATE: %v", err)
	}
	// UPDATE expanding row 1 into row 2 MUST fail with 23P01.
	if _, err := db.Exec(`UPDATE article_versions SET valid_range = '[2019-01-01,2022-06-01)' WHERE id = 1`); !errors.Is(err, ErrExclusionViolation) {
		t.Fatalf("overlapping UPDATE err = %v, want ErrExclusionViolation", err)
	}

	// Transaction exclusion check + rollback safety.
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`INSERT INTO article_versions (id, diploma_id, article_key, valid_range) VALUES (5, 10, 'art_1', '[2025-01-01,2026-01-01)')`); err != nil {
		t.Fatalf("tx valid insert: %v", err)
	}
	if _, err := tx.Exec(`INSERT INTO article_versions (id, diploma_id, article_key, valid_range) VALUES (6, 10, 'art_1', '[2025-06-01,2026-06-01)')`); !errors.Is(err, ErrExclusionViolation) {
		t.Fatalf("tx intra-tx overlap err = %v, want ErrExclusionViolation", err)
	}
	_ = tx.Rollback()

	// Verify GiST index query pushdown for @> (point) and && (overlap).
	var gotID int64
	if err := db.QueryRow(`SELECT id FROM article_versions WHERE valid_range @> DATE '2023-06-01'`).Scan(&gotID); err != nil {
		t.Fatalf("point @> query: %v", err)
	}
	if gotID != 2 {
		t.Fatalf("point @> got id = %d, want 2", gotID)
	}
	// The cast spellings of the element operand name the same date.
	for _, q := range []struct {
		sql  string
		args []any
	}{
		{`SELECT id FROM article_versions WHERE valid_range @> '2023-06-01'::date`, nil},
		{`SELECT id FROM article_versions WHERE valid_range @> '2023-06-01'::pg_catalog.date`, nil},
		{`SELECT id FROM article_versions WHERE valid_range @> ?::date`, []any{"2023-06-01"}},
	} {
		gotID = 0
		if err := db.QueryRow(q.sql, q.args...).Scan(&gotID); err != nil {
			t.Fatalf("%s: %v", q.sql, err)
		}
		if gotID != 2 {
			t.Fatalf("%s got id = %d, want 2", q.sql, gotID)
		}
	}

	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM article_versions WHERE valid_range && '[2021-01-01,2021-06-01)'`).Scan(&count); err != nil {
		t.Fatalf("overlap && query: %v", err)
	}
	if count != 2 { // row 1 and row 3
		t.Fatalf("overlap && count = %d, want 2", count)
	}

	// Pure-equality EXCLUDE USING gist (col1 WITH =, col2 WITH =).
	if _, err := db.Exec(`CREATE TABLE eq_excl (id BIGINT PRIMARY KEY, a BIGINT NOT NULL, b TEXT NOT NULL, CONSTRAINT uq_ab EXCLUDE USING gist (a WITH =, b WITH =))`); err != nil {
		t.Fatalf("create pure-eq exclude: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO eq_excl (id, a, b) VALUES (1, 7, 'x')`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO eq_excl (id, a, b) VALUES (2, 7, 'x')`); !errors.Is(err, ErrExclusionViolation) {
		t.Fatalf("duplicate pure-eq exclude err = %v, want ErrExclusionViolation", err)
	}

	// Reopen and verify crash-safe .vrng persistence + zero-alloc warm rangeQuerySource!
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := sql.Open("vibedb", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()

	// Must still enforce 23P01 after reopen.
	if _, err := db2.Exec(`INSERT INTO article_versions (id, diploma_id, article_key, valid_range) VALUES (9, 10, 'art_1', '[2023-01-01,2024-01-01)')`); !errors.Is(err, ErrExclusionViolation) {
		t.Fatalf("post-reopen overlap err = %v, want ErrExclusionViolation", err)
	}

	rawConn, err := db2.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer rawConn.Close()
	if err := rawConn.Raw(func(driverConn any) error {
		c := driverConn.(*conn)
		st, err := c.prepareContext(context.Background(), `SELECT id FROM article_versions WHERE valid_range @> ?`)
		if err != nil {
			return err
		}
		defer st.Close()
		if st.sidecar == nil || st.sidecar.rangePlan == nil {
			t.Fatalf("expected rangePlan to compile")
		}
		c.db.mu.RLock()
		defer c.db.mu.RUnlock()
		tbl := c.db.tables.get("article_versions")
		args := []any{"2023-06-01"}
		_, used, qErr := c.rangeQuerySource(context.Background(), st.sidecar.rangePlan, tbl, nil, args)
		if qErr != nil || !used {
			t.Fatalf("warmup rangeQuerySource: used=%v err=%v", used, qErr)
		}
		allocs := testing.AllocsPerRun(50, func() {
			_, used, qErr = c.rangeQuerySource(context.Background(), st.sidecar.rangePlan, tbl, nil, args)
			if qErr != nil || !used {
				t.Fatalf("rangeQuerySource: used=%v err=%v", used, qErr)
			}
		})
		if allocs != 0 {
			t.Fatalf("warm rangeQuerySource allocs/op = %.2f, want 0", allocs)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
