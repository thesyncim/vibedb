package driver

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestPGFTSSQLAndGINIndexEndToEnd(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "pgfts.vdb")

	openDB := func() *sql.DB {
		db, err := sql.Open("vibedb", dbPath)
		if err != nil {
			t.Fatalf("open db: %v", err)
		}
		return db
	}

	db := openDB()
	defer db.Close()

	stmts := []string{
		`CREATE EXTENSION IF NOT EXISTS unaccent`,
		`CREATE TABLE articles (
			id BIGINT PRIMARY KEY,
			title TEXT NOT NULL,
			body TEXT NOT NULL,
			fts TSVECTOR GENERATED ALWAYS AS (
				setweight(to_tsvector('portuguese', immutable_unaccent(title)), 'A') ||
				setweight(to_tsvector('portuguese', immutable_unaccent(body)), 'B')
			) STORED
		)`,
		`CREATE INDEX idx_articles_fts ON articles USING gin (fts)`,
		`INSERT INTO articles (id, title, body) VALUES
			(1, 'Contrato Promessa', 'Incumprimento definitivo do contrato promessa de compra e venda com restituição do sinal em dobro.'),
			(2, 'Arrendamento Urbano', 'Resolução de contrato de arrendamento urbano por falta de pagamento de rendas ao senhorio.'),
			(3, 'Responsabilidade Civil', 'Obrigação de indemnização por danos patrimoniais e morais causados por factos ilícitos.')`,
	}
	for _, q := range stmts {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("setup %q: %v", q, err)
		}
	}

	// Verify websearch_to_tsquery + @@ + ts_rank + ts_rank_cd + ts_headline + strip.
	var id int64
	var rank, rankCD float64
	var headline, stripped string
	err := db.QueryRow(`
		SELECT id,
		       ts_rank(fts, websearch_to_tsquery('portuguese', 'contrato promessa')),
		       ts_rank_cd(fts, websearch_to_tsquery('portuguese', 'contrato promessa')),
		       ts_headline('portuguese', body, websearch_to_tsquery('portuguese', 'contrato promessa')),
		       strip(fts)
		FROM articles
		WHERE fts @@ websearch_to_tsquery('portuguese', 'contrato promessa')
		ORDER BY ts_rank(fts, websearch_to_tsquery('portuguese', 'contrato promessa')) DESC
		LIMIT 1
	`).Scan(&id, &rank, &rankCD, &headline, &stripped)
	if err != nil {
		t.Fatalf("pgfts query: %v", err)
	}
	if id != 1 {
		t.Fatalf("matched id = %d, want 1", id)
	}
	if rank <= 0 || rankCD <= 0 {
		t.Fatalf("ranks = (%v, %v), want > 0", rank, rankCD)
	}
	if !strings.Contains(headline, "<b>") {
		t.Fatalf("headline = %q, want <b> highlight markers", headline)
	}
	if strings.Contains(stripped, ":") {
		t.Fatalf("strip(fts) = %q, expected no positions/weights", stripped)
	}

	// Verify plainto_tsquery, phraseto_tsquery, and to_tsquery with negation.
	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM articles WHERE fts @@ to_tsquery('portuguese', 'contrato & !arrendamento')`).Scan(&count); err != nil {
		t.Fatalf("to_tsquery negation: %v", err)
	}
	if count != 1 {
		t.Fatalf("to_tsquery negation count = %d, want 1", count)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM articles WHERE fts @@ phraseto_tsquery('portuguese', 'arrendamento urbano')`).Scan(&count); err != nil {
		t.Fatalf("phraseto_tsquery: %v", err)
	}
	if count != 1 {
		t.Fatalf("phraseto_tsquery count = %d, want 1", count)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM articles WHERE fts @@ plainto_tsquery('portuguese', 'indemnização danos')`).Scan(&count); err != nil {
		t.Fatalf("plainto_tsquery: %v", err)
	}
	if count != 1 {
		t.Fatalf("plainto_tsquery count = %d, want 1", count)
	}

	// Verify UPDATE & DELETE maintain the GIN/TIN index live.
	if _, err := db.Exec(`UPDATE articles SET body = 'Execução de hipoteca sobre imóvel.' WHERE id = 1`); err != nil {
		t.Fatalf("update article: %v", err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM articles WHERE fts @@ plainto_tsquery('portuguese', 'hipoteca')`).Scan(&count); err != nil {
		t.Fatalf("after update query: %v", err)
	}
	if count != 1 {
		t.Fatalf("after update hipoteca count = %d, want 1", count)
	}

	// Verify reopen persistence of .vfts sidecar index.
	if err := db.Close(); err != nil {
		t.Fatalf("close db: %v", err)
	}
	db2 := openDB()
	defer db2.Close()

	if err := db2.QueryRow(`SELECT COUNT(*) FROM articles WHERE fts @@ plainto_tsquery('portuguese', 'hipoteca')`).Scan(&count); err != nil {
		t.Fatalf("after reopen query: %v", err)
	}
	if count != 1 {
		t.Fatalf("after reopen count = %d, want 1", count)
	}

	// Verify pgftsQuerySource actually accelerates the query.
	rawConn, err := db2.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer rawConn.Close()
	if err := rawConn.Raw(func(driverConn any) error {
		c := driverConn.(*conn)
		st, err := c.prepareContext(context.Background(), `SELECT id FROM articles WHERE fts @@ websearch_to_tsquery('portuguese', ?)`)
		if err != nil {
			return err
		}
		defer st.Close()
		if st.sidecar == nil || st.sidecar.pgftsPlan == nil {
			t.Fatalf("expected pgftsPlan to compile for @@ query")
		}
		c.db.mu.RLock()
		tbl := c.db.tables["articles"]
		_, used, qErr := c.pgftsQuerySource(context.Background(), st.sidecar.pgftsPlan, tbl, nil, []any{"hipoteca"})
		c.db.mu.RUnlock()
		if qErr != nil || !used {
			t.Fatalf("pgftsQuerySource: used=%v err=%v", used, qErr)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestPGFTSBP128LiveParityAndInvalidation(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "pgfts_bp128.vdb")
	openDB := func() *sql.DB {
		db, err := sql.Open("vibedb", dbPath)
		if err != nil {
			t.Fatalf("open db: %v", err)
		}
		return db
	}
	db := openDB()
	defer db.Close()

	// Create paired indexed and unindexed tables for exact parity comparisons.
	for _, tbl := range []string{"docs_idx", "docs_scan"} {
		q := fmt.Sprintf(`CREATE TABLE %s (
			id BIGINT PRIMARY KEY,
			tag TEXT NOT NULL,
			tsv TSVECTOR
		)`, tbl)
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("create %s: %v", tbl, err)
		}
	}
	if _, err := db.Exec(`CREATE INDEX idx_docs_bp128 ON docs_idx USING gin (tsv)`); err != nil {
		t.Fatalf("create gin index: %v", err)
	}

	insertBatch := func(start, end int) {
		t.Helper()
		tx, err := db.Begin()
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		for i := start; i < end; i++ {
			var tag, tsvExpr string
			switch {
			case i%17 == 0:
				tag = "null"
				tsvExpr = "NULL"
			case i%13 == 0:
				tag = "empty"
				tsvExpr = "''::tsvector"
			case i%10 == 0:
				tag = "core"
				tsvExpr = `setweight(to_tsvector('english', 'consensus raft'), 'A') || setweight(to_tsvector('english', 'quorum durability'), 'B')`
			case i%4 == 0:
				tag = "raft"
				tsvExpr = `to_tsvector('english', 'raft log compaction wal')`
			case i%3 == 0:
				tag = "cons"
				tsvExpr = `to_tsvector('english', 'paxos consensus protocol')`
			default:
				tag = "other"
				tsvExpr = `to_tsvector('english', 'columnar vector scan execution')`
			}
			for _, tbl := range []string{"docs_idx", "docs_scan"} {
				q := fmt.Sprintf(`INSERT INTO %s (id, tag, tsv) VALUES (%d, '%s', %s)`, tbl, i, tag, tsvExpr)
				if _, err := tx.Exec(q); err != nil {
					_ = tx.Rollback()
					t.Fatalf("insert %s/%d: %v", tbl, i, err)
				}
			}
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("commit: %v", err)
		}
	}

	assertParity := func(label string) {
		t.Helper()
		queries := []struct {
			name string
			tmpl string
			args []any
		}{
			{"and", `SELECT COUNT(*) FROM %s WHERE tsv @@ to_tsquery('english', 'consensus & raft')`, nil},
			{"or", `SELECT COUNT(*) FROM %s WHERE tsv @@ to_tsquery('english', 'consensus | paxos')`, nil},
			{"and_not", `SELECT COUNT(*) FROM %s WHERE tsv @@ to_tsquery('english', 'raft & !consensus')`, nil},
			{"pure_not", `SELECT COUNT(*) FROM %s WHERE tsv @@ to_tsquery('english', '!consensus')`, nil},
			{"plain", `SELECT COUNT(*) FROM %s WHERE tsv @@ plainto_tsquery('english', 'running consensus raft')`, nil},
			{"websearch", `SELECT COUNT(*) FROM %s WHERE tsv @@ websearch_to_tsquery('english', 'consensus -paxos')`, nil},
			{"phrase", `SELECT COUNT(*) FROM %s WHERE tsv @@ phraseto_tsquery('english', 'consensus raft')`, nil},
			{"prefix", `SELECT COUNT(*) FROM %s WHERE tsv @@ to_tsquery('english', 'consens:*')`, nil},
			{"weight_A", `SELECT COUNT(*) FROM %s WHERE tsv @@ to_tsquery('english', 'consensus:A')`, nil},
			{"weight_C", `SELECT COUNT(*) FROM %s WHERE tsv @@ to_tsquery('english', 'consensus:C')`, nil},
			{"empty_stop", `SELECT COUNT(*) FROM %s WHERE tsv @@ plainto_tsquery('english', 'the and of')`, nil},
			{"miss", `SELECT COUNT(*) FROM %s WHERE tsv @@ to_tsquery('english', 'nonexistenttermxyz')`, nil},
			{"param", `SELECT COUNT(*) FROM %s WHERE tsv @@ to_tsquery('english', ?)`, []any{"consensus & raft"}},
			{"extra_pred", `SELECT COUNT(*) FROM %s WHERE tsv @@ to_tsquery('english', 'consensus | raft') AND tag = 'core'`, nil},
			{"not_expr", `SELECT COUNT(*) FROM %s WHERE NOT (tsv @@ to_tsquery('english', 'consensus'))`, nil},
		}
		for _, qc := range queries {
			var gotIdx, gotScan int
			qIdx := fmt.Sprintf(qc.tmpl, "docs_idx")
			qScan := fmt.Sprintf(qc.tmpl, "docs_scan")
			if err := db.QueryRow(qIdx, qc.args...).Scan(&gotIdx); err != nil {
				t.Fatalf("%s/%s idx: %v", label, qc.name, err)
			}
			if err := db.QueryRow(qScan, qc.args...).Scan(&gotScan); err != nil {
				t.Fatalf("%s/%s scan: %v", label, qc.name, err)
			}
			if gotIdx != gotScan {
				t.Fatalf("%s/%s count mismatch: idx=%d scan=%d", label, qc.name, gotIdx, gotScan)
			}
		}
	}

	// Bulk insert (>= 32 rows after CREATE INDEX) triggers lazy BP128 build.
	insertBatch(1, 101)
	assertParity("bulk_insert")

	// Small UPDATE (< 32 ops) invalidates BP128 cleanly and stays exact.
	for _, tbl := range []string{"docs_idx", "docs_scan"} {
		if _, err := db.Exec(fmt.Sprintf(`UPDATE %s SET tsv = to_tsvector('english', 'consensus raft unique_marker') WHERE id = 2`, tbl)); err != nil {
			t.Fatalf("update %s: %v", tbl, err)
		}
	}
	assertParity("after_small_update")

	// Verify unique_marker is visible immediately after UPDATE.
	var markerCount int
	if err := db.QueryRow(`SELECT COUNT(*) FROM docs_idx WHERE tsv @@ to_tsquery('english', 'unique_marker')`).Scan(&markerCount); err != nil || markerCount != 1 {
		t.Fatalf("unique_marker count=%d err=%v", markerCount, err)
	}

	// DELETE marks BP128 tombstones and stays exact.
	for _, tbl := range []string{"docs_idx", "docs_scan"} {
		if _, err := db.Exec(fmt.Sprintf(`DELETE FROM %s WHERE id IN (10, 20, 30, 40)`, tbl)); err != nil {
			t.Fatalf("delete %s: %v", tbl, err)
		}
	}
	assertParity("after_delete")

	// Reopen persistence and fail-closed corrupt .vbp1 handling.
	if err := db.Close(); err != nil {
		t.Fatalf("close db: %v", err)
	}
	matches, _ := filepath.Glob(filepath.Join(dbPath, "*.vbp1"))
	for _, p := range matches {
		if err := os.WriteFile(p, []byte("corrupt-bp128-bytes"), 0o600); err != nil {
			t.Fatalf("corrupt %s: %v", p, err)
		}
	}
	db = openDB()
	defer db.Close()
	assertParity("after_corrupt_reopen")

	// DROP INDEX falls back cleanly to full scan with exact parity.
	if _, err := db.Exec(`DROP INDEX IF EXISTS idx_docs_bp128`); err != nil {
		t.Fatalf("drop index: %v", err)
	}
	rawConn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := rawConn.Raw(func(driverConn any) error {
		c := driverConn.(*conn)
		if c.db.pgftsIdx != nil && c.db.pgftsIdx.hasIndexName("idx_docs_bp128") {
			t.Fatalf("expected idx_docs_bp128 to be removed from pgftsIdx")
		}
		return nil
	}); err != nil {
		_ = rawConn.Close()
		t.Fatal(err)
	}
	_ = rawConn.Close()
	assertParity("after_drop_index")

	// Re-create index, TRUNCATE, verify count=0.
	if _, err := db.Exec(`CREATE INDEX idx_docs_bp128_2 ON docs_idx USING gin (tsv)`); err != nil {
		t.Fatalf("recreate index: %v", err)
	}
	if _, err := db.Exec(`TRUNCATE TABLE docs_idx`); err != nil {
		t.Fatalf("truncate: %v", err)
	}
	var afterTrunc int
	if err := db.QueryRow(`SELECT COUNT(*) FROM docs_idx WHERE tsv @@ to_tsquery('english', 'consensus & raft')`).Scan(&afterTrunc); err != nil || afterTrunc != 0 {
		t.Fatalf("after truncate count=%d err=%v", afterTrunc, err)
	}
}
