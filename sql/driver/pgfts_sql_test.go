package driver

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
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
		tbl := c.db.tables.get("articles")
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

func TestPGFTSDeferredFlushCrashRecoveryParity(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "pgfts_crash.vdb")

	openDB := func() *sql.DB {
		db, err := sql.Open("vibedb", dbPath)
		if err != nil {
			t.Fatalf("open db: %v", err)
		}
		return db
	}
	db := openDB()

	if _, err := db.Exec(`CREATE TABLE items (
		id BIGINT PRIMARY KEY,
		body TEXT NOT NULL,
		tsv TSVECTOR GENERATED ALWAYS AS (to_tsvector('english', body)) STORED
	)`); err != nil {
		_ = db.Close()
		t.Fatalf("create table: %v", err)
	}
	if _, err := db.Exec(`CREATE INDEX items_tsv_gin ON items USING gin (tsv)`); err != nil {
		_ = db.Close()
		t.Fatalf("create index: %v", err)
	}

	tx, err := db.Begin()
	if err != nil {
		_ = db.Close()
		t.Fatalf("begin: %v", err)
	}
	want := 0
	for i := 1; i <= 320; i++ {
		body := "columnar scan execution"
		if i%5 == 0 {
			body = "consensus raft quorum durability"
			want++
		}
		if _, err := tx.Exec(`INSERT INTO items (id, body) VALUES (?, ?)`, int64(i), body); err != nil {
			_ = tx.Rollback()
			_ = db.Close()
			t.Fatalf("insert %d: %v", i, err)
		}
	}
	if err := tx.Commit(); err != nil {
		_ = db.Close()
		t.Fatalf("commit: %v", err)
	}

	// Verify sidecar files were not synchronously flushed during DML (>256 ops).
	rawConn, err := db.Conn(context.Background())
	if err != nil {
		_ = db.Close()
		t.Fatalf("conn: %v", err)
	}
	var mapPath string
	if err := rawConn.Raw(func(driverConn any) error {
		c := driverConn.(*conn)
		if c.db.pgftsIdx == nil {
			t.Fatalf("expected pgftsIdx registry")
		}
		entries := c.db.pgftsIdx.tableEntries("items")
		if entries.len() != 1 {
			t.Fatalf("expected 1 pgfts entry, got %d", entries.len())
		}
		entries.at(0).mu.RLock()
		dirty := entries.at(0).dirty
		dirtyOps := entries.at(0).dirtyOps
		mapPath = entries.at(0).mapPath
		entries.at(0).mu.RUnlock()
		if !dirty || dirtyOps != 320 {
			t.Fatalf("expected dirty=true dirtyOps=320 before close, got dirty=%v dirtyOps=%d", dirty, dirtyOps)
		}
		return nil
	}); err != nil {
		_ = rawConn.Close()
		_ = db.Close()
		t.Fatalf("raw: %v", err)
	}
	_ = rawConn.Close()

	// Capture the pre-close (stale) .vfmap bytes, then check live query parity.
	staleMap, err := os.ReadFile(mapPath)
	if err != nil {
		_ = db.Close()
		t.Fatalf("read initial vfmap: %v", err)
	}
	var got int
	if err := db.QueryRow(`SELECT COUNT(*) FROM items WHERE tsv @@ to_tsquery('english', 'consensus & raft')`).Scan(&got); err != nil || got != want {
		_ = db.Close()
		t.Fatalf("live count=%d want=%d err=%v", got, want, err)
	}

	// Clean close flushes the dirty sidecar.
	if err := db.Close(); err != nil {
		t.Fatalf("close db: %v", err)
	}
	db = openDB()
	if err := db.QueryRow(`SELECT COUNT(*) FROM items WHERE tsv @@ to_tsquery('english', 'consensus & raft')`).Scan(&got); err != nil || got != want {
		_ = db.Close()
		t.Fatalf("after clean reopen count=%d want=%d err=%v", got, want, err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close db 2: %v", err)
	}

	// Simulate crash before sidecar flush: restore the stale pre-insert .vfmap.
	if err := os.WriteFile(mapPath, staleMap, 0o600); err != nil {
		t.Fatalf("restore stale vfmap: %v", err)
	}
	db = openDB()
	defer db.Close()
	if err := db.QueryRow(`SELECT COUNT(*) FROM items WHERE tsv @@ to_tsquery('english', 'consensus & raft')`).Scan(&got); err != nil || got != want {
		t.Fatalf("after crash-recovery reopen count=%d want=%d err=%v", got, want, err)
	}
}

func BenchmarkPGFTSAutocommitWrites(b *testing.B) {
	const numOps = 600
	runPhase := func(b *testing.B, isUpdate bool) {
		dir := b.TempDir()
		dbPath := filepath.Join(dir, "pgfts_ac.vdb")
		db, err := sql.Open("vibedb", dbPath)
		if err != nil {
			b.Fatalf("open db: %v", err)
		}
		defer db.Close()
		db.SetMaxOpenConns(1)

		if _, err := db.Exec(`CREATE TABLE items (
			id BIGINT PRIMARY KEY,
			body TEXT NOT NULL,
			tsv TSVECTOR GENERATED ALWAYS AS (to_tsvector('english', body)) STORED
		)`); err != nil {
			b.Fatalf("create table: %v", err)
		}
		if _, err := db.Exec(`CREATE INDEX items_tsv_gin ON items USING gin (tsv)`); err != nil {
			b.Fatalf("create index: %v", err)
		}
		if isUpdate {
			tx, err := db.Begin()
			if err != nil {
				b.Fatalf("begin seed: %v", err)
			}
			for i := 1; i <= numOps; i++ {
				if _, err := tx.Exec(`INSERT INTO items (id, body) VALUES (?, ?)`, int64(i), "consensus raft initial document"); err != nil {
					_ = tx.Rollback()
					b.Fatalf("seed %d: %v", i, err)
				}
			}
			if err := tx.Commit(); err != nil {
				b.Fatalf("commit seed: %v", err)
			}
		}

		b.ResetTimer()
		var maxDur time.Duration
		startAll := time.Now()
		for i := 1; i <= numOps; i++ {
			t0 := time.Now()
			if isUpdate {
				if _, err := db.Exec(`UPDATE items SET body = ? WHERE id = ?`, fmt.Sprintf("consensus raft updated %d", i), int64(i)); err != nil {
					b.Fatalf("update %d: %v", i, err)
				}
			} else {
				if _, err := db.Exec(`INSERT INTO items (id, body) VALUES (?, ?)`, int64(i), fmt.Sprintf("consensus raft inserted %d", i)); err != nil {
					b.Fatalf("insert %d: %v", i, err)
				}
			}
			if d := time.Since(t0); d > maxDur && i > 1 {
				maxDur = d
			}
		}
		total := time.Since(startAll)
		b.StopTimer()
		b.ReportMetric(float64(numOps)/total.Seconds(), "ops/s")
		b.ReportMetric(float64(maxDur)/float64(time.Millisecond), "max_ms")
	}

	b.Run("insert_600", func(b *testing.B) {
		for range b.N {
			runPhase(b, false)
		}
	})
	b.Run("update_600", func(b *testing.B) {
		for range b.N {
			runPhase(b, true)
		}
	})
}

func TestPGFTSInlineDeadCompactionShrinksAfter80PctDelete(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "pgfts_compact.vdb")
	db, err := sql.Open("vibedb", dbPath)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()

	for _, q := range []string{
		`CREATE TABLE entities (
			id BIGINT PRIMARY KEY,
			body TEXT NOT NULL,
			fts TSVECTOR GENERATED ALWAYS AS (to_tsvector('english', body)) STORED
		)`,
		`CREATE INDEX idx_entities_fts ON entities USING gin (fts)`,
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("setup %q: %v", q, err)
		}
	}

	const totalDocs = 300
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= totalDocs; i++ {
		body := fmt.Sprintf("tenant_%d distributed columnar index term_%d sharedtoken alpha_%d beta_%d", i%10, i, i*3, i*7)
		if _, err := tx.Exec(`INSERT INTO entities (id, body) VALUES (?, ?)`, int64(i), body); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	// Flush/close to measure baseline persisted FTS sidecar footprint.
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	sidecarBytes := func() int64 {
		var total int64
		err := filepath.WalkDir(dir, func(_ string, ent os.DirEntry, wErr error) error {
			if wErr != nil || ent.IsDir() {
				return wErr
			}
			name := ent.Name()
			if strings.HasSuffix(name, ".vfts") || strings.HasSuffix(name, ".vbp1") || strings.HasSuffix(name, ".vfmap") {
				fi, err := ent.Info()
				if err != nil {
					return err
				}
				total += fi.Size()
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return total
	}
	beforeBytes := sidecarBytes()
	if beforeBytes == 0 {
		t.Fatalf("expected non-zero persisted FTS footprint before delete")
	}

	// Reopen, delete 80% of rows (ids 1..240), and close (triggers flush boundary compaction).
	db, err = sql.Open("vibedb", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`DELETE FROM entities WHERE id <= 240`); err != nil {
		t.Fatalf("bulk delete: %v", err)
	}
	var liveCnt int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM entities WHERE fts @@ to_tsquery('english', 'sharedtoken')`).Scan(&liveCnt); err != nil {
		t.Fatalf("pre-close count: %v", err)
	}
	if liveCnt != 60 {
		t.Fatalf("pre-close live count = %d, want 60", liveCnt)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	afterBytes := sidecarBytes()
	t.Logf("FTS sidecar bytes: before_80pct_delete=%d after_inline_compact=%d (%.1f%% smaller)",
		beforeBytes, afterBytes, float64(beforeBytes-afterBytes)*100.0/float64(beforeBytes))
	if afterBytes >= beforeBytes/2 {
		t.Fatalf("expected FTS footprint to shrink by >50%% after 80%% delete: before=%d after=%d", beforeBytes, afterBytes)
	}

	// Reopen and verify exact query parity after compaction.
	db, err = sql.Open("vibedb", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.QueryRow(`SELECT COUNT(*) FROM entities WHERE fts @@ to_tsquery('english', 'sharedtoken')`).Scan(&liveCnt); err != nil {
		t.Fatalf("post-reopen count: %v", err)
	}
	if liveCnt != 60 {
		t.Fatalf("post-reopen live count = %d, want 60", liveCnt)
	}
	var deadCnt int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM entities WHERE fts @@ to_tsquery('english', 'term_10')`).Scan(&deadCnt); err != nil {
		t.Fatalf("post-reopen dead count: %v", err)
	}
	if deadCnt != 0 {
		t.Fatalf("deleted doc still matched after compact: count=%d", deadCnt)
	}
}

func TestPGFTSSkipsUnchangedColumnOnUpdate(t *testing.T) {
	ctx := context.Background()
	_, sess := openBenchSession(t, "pgfts_skip_unchanged.db")
	for _, q := range []string{
		`CREATE TABLE items (id INT PRIMARY KEY, val INT NOT NULL, body TEXT NOT NULL, tsv TSVECTOR GENERATED ALWAYS AS (to_tsvector('english', body)) STORED)`,
		`CREATE INDEX items_tsv_gin ON items USING gin (tsv)`,
		`INSERT INTO items (id, val, body) VALUES (1, 10, 'consensus raft quorum'), (2, 20, 'bitmap filter scan')`,
	} {
		if _, err := sess.Exec(ctx, q); err != nil {
			t.Fatalf("setup %q: %v", q, err)
		}
	}
	entries := sess.conn.db.pgftsIdx.tableEntries("items")
	if entries.len() != 1 {
		t.Fatalf("pgfts entries = %d, want 1", entries.len())
	}
	entry := entries.at(0)

	// Warm BP128 index via an FTS query so bp128Stale is false.
	var c Cursor
	p, err := sess.Prepare(ctx, `SELECT COUNT(*) FROM items WHERE tsv @@ to_tsquery('english', 'consensus')`)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if err := p.QueryInto(ctx, nil, &c); err != nil || !c.Next() {
		t.Fatalf("warmup query: %v", err)
	}
	cnt, _ := c.Cell(0).Int64()
	_ = c.Close()
	if cnt != 1 {
		t.Fatalf("initial count = %d, want 1", cnt)
	}

	entry.mu.RLock()
	dirtyBefore := entry.dirtyOps
	deadBefore := entry.deadDocs
	staleBefore := entry.bp128Stale
	entry.mu.RUnlock()
	if staleBefore {
		t.Fatalf("expected bp128Stale=false after FTS query")
	}

	// Updating an unrelated column must NOT touch pgfts or invalidate BP128.
	if _, err := sess.Exec(ctx, `UPDATE items SET val = val + 1 WHERE id = 1`); err != nil {
		t.Fatalf("update unrelated col: %v", err)
	}
	entry.mu.RLock()
	if entry.dirtyOps != dirtyBefore || entry.deadDocs != deadBefore || entry.bp128Stale {
		entry.mu.RUnlock()
		t.Fatalf("unrelated UPDATE touched pgfts: dirtyOps %d->%d deadDocs %d->%d stale=%v",
			dirtyBefore, entry.dirtyOps, deadBefore, entry.deadDocs, entry.bp128Stale)
	}
	entry.mu.RUnlock()

	// Updating the source column of the generated tsvector MUST update pgfts
	// incrementally via BP128DeltaOverlay without marking BP128 stale.
	if _, err := sess.Exec(ctx, `UPDATE items SET body = 'bitmap vector search' WHERE id = 1`); err != nil {
		t.Fatalf("update body col: %v", err)
	}
	entry.mu.RLock()
	if entry.dirtyOps != dirtyBefore+1 || entry.bp128Stale || entry.idx != nil {
		entry.mu.RUnlock()
		t.Fatalf("body UPDATE did not update pgfts via delta: dirtyOps %d->%d stale=%v idx=%v",
			dirtyBefore, entry.dirtyOps, entry.bp128Stale, entry.idx != nil)
	}
	entry.mu.RUnlock()
	if err := p.QueryInto(ctx, nil, &c); err != nil || !c.Next() {
		t.Fatalf("post-update query: %v", err)
	}
	cnt, _ = c.Cell(0).Int64()
	_ = c.Close()
	if cnt != 0 {
		t.Fatalf("post-update consensus count = %d, want 0", cnt)
	}
}

func TestPGFTSReleasesTINAfterBP128AndLazyReloadsOnWrite(t *testing.T) {
	ctx := context.Background()
	dbHandle, sess := openBenchSession(t, "pgfts_release_tin.db")
	_ = dbHandle
	for _, q := range []string{
		`CREATE TABLE docs (id INT PRIMARY KEY, body TEXT NOT NULL, tsv TSVECTOR GENERATED ALWAYS AS (to_tsvector('english', body)) STORED)`,
		`CREATE INDEX docs_tsv_gin ON docs USING gin (tsv)`,
		`INSERT INTO docs (id, body) VALUES (1, 'consensus raft quorum'), (2, 'bitmap filter scan')`,
	} {
		if _, err := sess.Exec(ctx, q); err != nil {
			t.Fatalf("setup %q: %v", q, err)
		}
	}
	entry := sess.conn.db.pgftsIdx.lookup("docs", "/tsv")
	if entry == nil {
		t.Fatal("missing pgfts entry")
	}

	var c Cursor
	p, err := sess.Prepare(ctx, `SELECT COUNT(*) FROM docs WHERE tsv @@ to_tsquery('english', 'consensus')`)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if err := p.QueryInto(ctx, nil, &c); err != nil || !c.Next() {
		t.Fatalf("query: %v", err)
	}
	cnt, _ := c.Cell(0).Int64()
	_ = c.Close()
	if cnt != 1 {
		t.Fatalf("initial count = %d, want 1", cnt)
	}
	entry.mu.RLock()
	idxAfterBP := entry.idx
	keyMapAfterBP := entry.keyToDocID
	entry.mu.RUnlock()
	if idxAfterBP != nil || keyMapAfterBP != nil {
		t.Fatalf("expected redundant tin.Index and keyToDocID released after BP128 build, got idx=%v keyMap=%v", idxAfterBP != nil, keyMapAfterBP != nil)
	}

	// Subsequent INSERT/DELETE must lazily rebuild tin.Index and keep exact results.
	if _, err := sess.Exec(ctx, `INSERT INTO docs (id, body) VALUES (3, 'consensus leader election')`); err != nil {
		t.Fatalf("insert after release: %v", err)
	}
	if _, err := sess.Exec(ctx, `DELETE FROM docs WHERE id = 1`); err != nil {
		t.Fatalf("delete after release: %v", err)
	}
	if err := p.QueryInto(ctx, nil, &c); err != nil || !c.Next() {
		t.Fatalf("post-write query: %v", err)
	}
	cnt, _ = c.Cell(0).Int64()
	_ = c.Close()
	if cnt != 1 {
		t.Fatalf("post-write count = %d, want 1", cnt)
	}

	// Verify a fresh FTS query after mutation re-builds BP128 and releases TIN again.
	entry.mu.RLock()
	idxAfterRebuild := entry.idx
	keyMapAfterRebuild := entry.keyToDocID
	entry.mu.RUnlock()
	if idxAfterRebuild != nil || keyMapAfterRebuild != nil {
		t.Fatalf("expected redundant tin.Index and keyToDocID released after rebuild, got idx=%v keyMap=%v", idxAfterRebuild != nil, keyMapAfterRebuild != nil)
	}
}

func TestPGFTSBP128DeltaNoTINRevival(t *testing.T) {
	ctx := context.Background()
	_, sess := openBenchSession(t, "pgfts_delta_no_tin.db")
	for _, q := range []string{
		`CREATE TABLE docs (id INT PRIMARY KEY, tag TEXT NOT NULL, body TEXT NOT NULL, tsv TSVECTOR GENERATED ALWAYS AS (to_tsvector('english', body)) STORED)`,
		`CREATE INDEX docs_tsv_gin ON docs USING gin (tsv)`,
	} {
		if _, err := sess.Exec(ctx, q); err != nil {
			t.Fatalf("setup %q: %v", q, err)
		}
	}
	var sb strings.Builder
	sb.WriteString(`INSERT INTO docs (id, tag, body) VALUES `)
	for i := 1; i <= 300; i++ {
		if i > 1 {
			sb.WriteByte(',')
		}
		body := "alpha common document"
		if i%3 == 0 {
			body = "beta common document"
		}
		fmt.Fprintf(&sb, "(%d, 'seed', '%s')", i, body)
	}
	if _, err := sess.Exec(ctx, sb.String()); err != nil {
		t.Fatalf("seed batch: %v", err)
	}

	entry := sess.conn.db.pgftsIdx.lookup("docs", "/tsv")
	if entry == nil {
		t.Fatal("missing pgfts entry")
	}
	queryCount := func(term string) int64 {
		t.Helper()
		var c Cursor
		p, err := sess.Prepare(ctx, fmt.Sprintf(`SELECT COUNT(*) FROM docs WHERE tsv @@ to_tsquery('english', '%s')`, term))
		if err != nil {
			t.Fatalf("prepare count %q: %v", term, err)
		}
		defer p.Close()
		if err := p.QueryInto(ctx, nil, &c); err != nil || !c.Next() {
			t.Fatalf("query count %q: %v", term, err)
		}
		cnt, _ := c.Cell(0).Int64()
		_ = c.Close()
		return cnt
	}
	assertNoTIN := func(step string) {
		t.Helper()
		entry.mu.RLock()
		defer entry.mu.RUnlock()
		if entry.idx != nil {
			t.Fatalf("%s: tin.Index was revived", step)
		}
		if entry.keyToDocID != nil {
			t.Fatalf("%s: keyToDocID was rebuilt", step)
		}
		if entry.bp128Stale {
			t.Fatalf("%s: bp128 was marked stale", step)
		}
	}

	// Build clean dense BP128 and release duplicate tin.Index.
	if got := queryCount("alpha"); got != 200 {
		t.Fatalf("initial alpha count = %d, want 200", got)
	}
	assertNoTIN("initial BP128 build")

	// Single-row INSERT routes strictly to BP128DeltaOverlay.
	if _, err := sess.Exec(ctx, `INSERT INTO docs (id, tag, body) VALUES (301, 'new', 'zephyr alpha document')`); err != nil {
		t.Fatalf("insert 301: %v", err)
	}
	assertNoTIN("after INSERT")
	if got := queryCount("zephyr"); got != 1 {
		t.Fatalf("zephyr count = %d, want 1", got)
	}
	assertNoTIN("after COUNT zephyr")

	// UPDATE unrelated column leaves index untouched.
	if _, err := sess.Exec(ctx, `UPDATE docs SET tag = 'upd-tag' WHERE id = 1`); err != nil {
		t.Fatalf("update tag: %v", err)
	}
	assertNoTIN("after unrelated UPDATE")

	// UPDATE indexed FTS column kills base doc and appends to delta overlay.
	if _, err := sess.Exec(ctx, `UPDATE docs SET body = 'quasar beta document' WHERE id = 2`); err != nil {
		t.Fatalf("update body: %v", err)
	}
	assertNoTIN("after indexed UPDATE")
	if got := queryCount("quasar"); got != 1 {
		t.Fatalf("quasar count = %d, want 1", got)
	}
	if got := queryCount("alpha"); got != 200 { // 200 base - 1 updated (id=2) + 1 inserted (id=301)
		t.Fatalf("alpha count after update = %d, want 200", got)
	}

	// DELETE both a base doc (id=3) and a delta doc (id=301).
	if _, err := sess.Exec(ctx, `DELETE FROM docs WHERE id IN (3, 301)`); err != nil {
		t.Fatalf("delete 3, 301: %v", err)
	}
	assertNoTIN("after DELETE")
	if got := queryCount("zephyr"); got != 0 {
		t.Fatalf("zephyr count after delete = %d, want 0", got)
	}
	if got := queryCount("beta"); got != 100 { // 100 base - 1 deleted (id=3) + 1 updated (id=2)
		t.Fatalf("beta count after delete = %d, want 100", got)
	}

	// SELECT rows via SearchBM25ExactWithDeltaInto path.
	var c Cursor
	pSel, err := sess.Prepare(ctx, `SELECT id FROM docs WHERE tsv @@ to_tsquery('english', 'quasar')`)
	if err != nil {
		t.Fatalf("prepare select: %v", err)
	}
	defer pSel.Close()
	if err := pSel.QueryInto(ctx, nil, &c); err != nil {
		t.Fatalf("select quasar: %v", err)
	}
	var ids []int64
	for c.Next() {
		id, _ := c.Cell(0).Int64()
		ids = append(ids, id)
	}
	_ = c.Close()
	if len(ids) != 1 || ids[0] != 2 {
		t.Fatalf("quasar ids = %v, want [2]", ids)
	}
	assertNoTIN("after SELECT")

	// Exceed DefaultBP128DeltaMaxDocs (1024) to exercise inline MergeBP128Delta without reviving tin.Index.
	sb.Reset()
	sb.WriteString(`INSERT INTO docs (id, tag, body) VALUES `)
	for i := 400; i < 1500; i++ {
		if i > 400 {
			sb.WriteByte(',')
		}
		fmt.Fprintf(&sb, "(%d, 'ovf', 'overflow common')", i)
	}
	if _, err := sess.Exec(ctx, sb.String()); err != nil {
		t.Fatalf("overflow insert batch: %v", err)
	}
	assertNoTIN("after overflow INSERTs")
	if got := queryCount("overflow"); got != 1100 {
		t.Fatalf("overflow count = %d, want 1100", got)
	}
}
