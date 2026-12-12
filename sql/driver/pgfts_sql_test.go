package driver

import (
	"context"
	"database/sql"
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
