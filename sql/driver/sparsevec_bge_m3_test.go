package driver

import (
	"context"
	"database/sql"
	"math"
	"path/filepath"
	"testing"
)

func TestSparseVecAndBGEM3HybridSQL(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "bgem3.vdb")
	db, err := sql.Open("vibedb", dbPath)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	setup := []string{
		`CREATE EXTENSION IF NOT EXISTS vector`,
		`CREATE TABLE bge_docs (
			id BIGINT PRIMARY KEY,
			body TEXT NOT NULL,
			dense_emb VECTOR(4),
			sparse_emb SPARSEVEC(250002),
			colbert_toks JSONB
		)`,
		`CREATE INDEX idx_bge_dense ON bge_docs USING hnsw (dense_emb vector_cosine_ops) WITH (m = 8, ef_construction = 32)`,
		`CREATE INDEX idx_bge_sparse ON bge_docs USING sparse (sparse_emb)`,
		`CREATE INDEX idx_bge_tin ON bge_docs USING tin (body)`,
		`INSERT INTO bge_docs (id, body, dense_emb, sparse_emb, colbert_toks) VALUES
			(1, 'contrato promessa compra venda sinal', '[1.0,0.0,0.0,0.0]', '{10:2.5,20:1.8,30:0.4}/250002', '[[1.0,0.0],[0.0,1.0]]'),
			(2, 'arrendamento urbano rendas senhorio', '[0.0,1.0,0.0,0.0]', '{40:3.0,50:1.2}/250002', '[[0.0,1.0],[0.5,0.5]]'),
			(3, 'contrato trabalho despedimento ilicito', '[0.7,0.7,0.0,0.0]', '{10:1.0,60:2.2}/250002', '[[0.8,0.2],[0.2,0.8]]')`,
	}
	for _, q := range setup {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("setup %q: %v", q, err)
		}
	}

	// 1. SparseVec <#> / <=> / <-> operators + ::sparsevec cast + SparseIndex Top-K pushdown.
	var topID int64
	var negIP float64
	if err := db.QueryRow(`
		SELECT id, (sparse_emb <#> '{10:2.0,20:1.5}/250002'::sparsevec) AS neg_ip
		FROM bge_docs
		ORDER BY sparse_emb <#> '{10:2.0,20:1.5}/250002'::sparsevec
		LIMIT 1
	`).Scan(&topID, &negIP); err != nil {
		t.Fatalf("sparsevec top-K query: %v", err)
	}
	if topID != 1 {
		t.Fatalf("sparsevec topID = %d, want 1", topID)
	}
	// dot = 2.5*2.0 + 1.8*1.5 = 7.7 -> negIP = -7.7
	if math.Abs(negIP-(-7.7)) > 1e-4 {
		t.Fatalf("negIP = %v, want -7.7", negIP)
	}

	// 2. colbert_maxsim + rrf_score SQL scalar functions.
	var maxsim, rrf float64
	if err := db.QueryRow(`
		SELECT colbert_maxsim('[[1.0,0.0],[0.0,1.0]]', colbert_toks), rrf_score(1, 60)
		FROM bge_docs
		WHERE id = 1
	`).Scan(&maxsim, &rrf); err != nil {
		t.Fatalf("colbert_maxsim / rrf_score: %v", err)
	}
	if math.Abs(maxsim-2.0) > 1e-5 {
		t.Fatalf("colbert_maxsim = %v, want 2.0", maxsim)
	}
	if math.Abs(rrf-(1.0/61.0)) > 1e-9 {
		t.Fatalf("rrf_score(1, 60) = %v, want %v", rrf, 1.0/61.0)
	}

	// 3. Full 4-signal BGE-M3 hybrid SQL query (Dense + Sparse + TIN BM25 + ColBERT + RRF)!
	var hybridID int64
	var hybridScore float64
	if err := db.QueryRow(`
		WITH dense_r AS (
			SELECT id, ROW_NUMBER() OVER (ORDER BY dense_emb <=> '[1.0,0.0,0.0,0.0]'::vector) AS rk
			FROM bge_docs
			ORDER BY dense_emb <=> '[1.0,0.0,0.0,0.0]'::vector
			LIMIT 3
		),
		sparse_r AS (
			SELECT id, ROW_NUMBER() OVER (ORDER BY sparse_emb <#> '{10:2.0,20:1.5}/250002'::sparsevec) AS rk
			FROM bge_docs
			ORDER BY sparse_emb <#> '{10:2.0,20:1.5}/250002'::sparsevec
			LIMIT 3
		),
		bm25_scored AS (
			SELECT id, SCORE() AS sc
			FROM bge_docs
			WHERE body ==> 'contrato'
			ORDER BY SCORE() DESC
			LIMIT 3
		),
		bm25_r AS (
			SELECT id, ROW_NUMBER() OVER (ORDER BY sc DESC) AS rk
			FROM bm25_scored
		)
		SELECT d.id,
		       (rrf_score(dr.rk, 60) + rrf_score(sr.rk, 60) + COALESCE(rrf_score(br.rk, 60), 0.0) +
		        0.1 * colbert_maxsim('[[1.0,0.0],[0.0,1.0]]', d.colbert_toks)) AS fused
		FROM bge_docs d
		JOIN dense_r dr ON dr.id = d.id
		JOIN sparse_r sr ON sr.id = d.id
		LEFT JOIN bm25_r br ON br.id = d.id
		ORDER BY fused DESC
		LIMIT 1
	`).Scan(&hybridID, &hybridScore); err != nil {
		t.Fatalf("4-signal BGE-M3 hybrid SQL: %v", err)
	}
	if hybridID != 1 || hybridScore <= 0 {
		t.Fatalf("hybrid top = (%d, %v), want (1, >0)", hybridID, hybridScore)
	}

	// 4. Reopen persistence of .vspv sidecar + zero-alloc warm sparseQuerySource!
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
		st, err := c.prepareContext(context.Background(), `SELECT id FROM bge_docs ORDER BY sparse_emb <#> ? LIMIT 2`)
		if err != nil {
			return err
		}
		defer st.Close()
		if st.sidecar == nil || st.sidecar.sparsePlan == nil {
			t.Fatalf("expected sparsePlan to compile")
		}
		c.db.mu.RLock()
		defer c.db.mu.RUnlock()
		tbl := c.db.tables.get("bge_docs")
		args := []any{"{10:2.0,20:1.5}/250002"}
		snap, sErr := tbl.collection.Snapshot()
		if sErr != nil {
			return sErr
		}
		defer snap.Close()
		_, used, qErr := c.sparseQuerySource(context.Background(), st.sidecar.sparsePlan, tbl, snap, args)
		if qErr != nil || !used {
			t.Fatalf("warmup sparseQuerySource: used=%v err=%v", used, qErr)
		}
		allocs := testing.AllocsPerRun(50, func() {
			_, used, qErr = c.sparseQuerySource(context.Background(), st.sidecar.sparsePlan, tbl, snap, args)
			if qErr != nil || !used {
				t.Fatalf("sparseQuerySource: used=%v err=%v", used, qErr)
			}
		})
		if allocs != 0 {
			t.Fatalf("warm sparseQuerySource allocs/op = %.2f, want 0", allocs)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
