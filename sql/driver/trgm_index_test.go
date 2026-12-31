package driver

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
)

func TestTrgmSQLAndGINIndexEndToEnd(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "trgm.vdb")
	db, err := sql.Open("vibedb", dbPath)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	setup := []string{
		`CREATE EXTENSION IF NOT EXISTS pg_trgm`,
		`CREATE EXTENSION IF NOT EXISTS fuzzystrmatch`,
		`CREATE TABLE legal_vocab (word TEXT PRIMARY KEY, doc_freq INT)`,
		`CREATE INDEX idx_vocab_trgm ON legal_vocab USING gin (word gin_trgm_ops)`,
		`INSERT INTO legal_vocab (word, doc_freq) VALUES
			('procuracao', 500),
			('procuradoria', 200),
			('contrato', 900),
			('arrendamento', 400),
			('indemnizacao', 350)`,
	}
	for _, q := range setup {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("setup %q: %v", q, err)
		}
	}

	// 1. Exact LexSimplex typo-correction query: % + similarity() + levenshtein()
	var word string
	var sim float64
	if err := db.QueryRow(`
		SELECT word, similarity(word, 'procuracao') AS sim
		FROM legal_vocab
		WHERE word % 'procurcao' AND levenshtein(word, 'procurcao') <= 1
		ORDER BY sim DESC
		LIMIT 5
	`).Scan(&word, &sim); err != nil {
		t.Fatalf("trgm typo query: %v", err)
	}
	if word != "procuracao" || sim < 0.99 {
		t.Fatalf("got (%q, %v), want ('procuracao', 1.0)", word, sim)
	}

	// 2. ILIKE substring query pushed into TrigramIndex.SearchSubstringInto
	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM legal_vocab WHERE word ILIKE '%procur%'`).Scan(&count); err != nil {
		t.Fatalf("trgm ILIKE: %v", err)
	}
	if count != 2 {
		t.Fatalf("ILIKE '%%procur%%' count = %d, want 2", count)
	}

	// 3. ORDER BY col <-> query LIMIT K pushed into TrigramIndex.SearchTopKInto
	if err := db.QueryRow(`SELECT word FROM legal_vocab ORDER BY word <-> 'procurcao' LIMIT 1`).Scan(&word); err != nil {
		t.Fatalf("trgm <-> topK: %v", err)
	}
	if word != "procuracao" {
		t.Fatalf("topK <-> got %q, want procuracao", word)
	}

	// 4. SET pg_trgm.similarity_threshold controls `%` operator dynamically
	cn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cn.ExecContext(context.Background(), `SET pg_trgm.similarity_threshold = 0.95`); err != nil {
		_ = cn.Close()
		t.Fatalf("SET pg_trgm.similarity_threshold: %v", err)
	}
	if err := cn.QueryRowContext(context.Background(), `SELECT COUNT(*) FROM legal_vocab WHERE word % 'procurcao'`).Scan(&count); err != nil {
		_ = cn.Close()
		t.Fatalf("high threshold query: %v", err)
	}
	if count != 0 {
		_ = cn.Close()
		t.Fatalf("threshold 0.95 count = %d, want 0", count)
	}
	if _, err := cn.ExecContext(context.Background(), `RESET pg_trgm.similarity_threshold`); err != nil {
		_ = cn.Close()
		t.Fatalf("RESET pg_trgm.similarity_threshold: %v", err)
	}
	_ = cn.Close()

	// 5. Reopen persistence + verify zero-alloc warm trgmQuerySource!
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := sql.Open("vibedb", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()

	rawConn, err := db2.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer rawConn.Close()
	if err := rawConn.Raw(func(driverConn any) error {
		c := driverConn.(*conn)
		st, err := c.prepareContext(context.Background(), `SELECT word FROM legal_vocab WHERE word ILIKE ?`)
		if err != nil {
			return err
		}
		defer st.Close()
		if st.sidecar == nil || st.sidecar.trgmPlan == nil {
			t.Fatalf("expected trgmPlan to compile")
		}
		c.db.mu.RLock()
		defer c.db.mu.RUnlock()
		tbl := c.db.tables.get("legal_vocab")
		args := []any{"%procur%"}
		_, used, qErr := c.trgmQuerySource(context.Background(), st.sidecar.trgmPlan, tbl, nil, args)
		if qErr != nil || !used {
			t.Fatalf("warmup trgmQuerySource: used=%v err=%v", used, qErr)
		}
		allocs := testing.AllocsPerRun(50, func() {
			_, used, qErr = c.trgmQuerySource(context.Background(), st.sidecar.trgmPlan, tbl, nil, args)
			if qErr != nil || !used {
				t.Fatalf("trgmQuerySource: used=%v err=%v", used, qErr)
			}
		})
		if allocs != 0 {
			t.Fatalf("warm trgmQuerySource allocs/op = %.2f, want 0", allocs)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
