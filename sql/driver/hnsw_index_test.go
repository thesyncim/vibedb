//go:build !noext

package driver

import (
	"context"
	stdsql "database/sql"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	ext "github.com/thesyncim/vibedb-ext"
	"github.com/thesyncim/vibevec/hnsw"
)

func formatVecText(v []float32) string {
	var b strings.Builder
	b.Grow(len(v)*10 + 2)
	b.WriteByte('[')
	for i, x := range v {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(strconv.FormatFloat(float64(x), 'f', 6, 32))
	}
	b.WriteByte(']')
	return b.String()
}

func makeUnitVectors(n, dim int, seed int64) [][]float32 {
	rng := rand.New(rand.NewSource(seed))
	slab := make([]float32, n*dim)
	vecs := make([][]float32, n)
	for i := 0; i < n; i++ {
		v := slab[i*dim : (i+1)*dim]
		var sumSq float64
		for d := 0; d < dim; d++ {
			x := float32(rng.NormFloat64())
			v[d] = x
			sumSq += float64(x) * float64(x)
		}
		inv := float32(1.0 / math.Sqrt(sumSq))
		for d := 0; d < dim; d++ {
			v[d] *= inv
		}
		vecs[i] = v
	}
	return vecs
}

func insertVectorDataset(t testing.TB, db *stdsql.DB, vecs [][]float32, numCats int) {
	t.Helper()
	const batch = 50
	for start := 0; start < len(vecs); start += batch {
		end := start + batch
		if end > len(vecs) {
			end = len(vecs)
		}
		var sb strings.Builder
		sb.WriteString("INSERT INTO docs (id, category, embedding) VALUES ")
		args := make([]any, 0, (end-start)*3)
		for i := start; i < end; i++ {
			if i > start {
				sb.WriteByte(',')
			}
			sb.WriteString("(?, ?, ?)")
			args = append(args, i+1, fmt.Sprintf("cat_%d", i%numCats), formatVecText(vecs[i]))
		}
		if _, err := db.Exec(sb.String(), args...); err != nil {
			t.Fatalf("batch insert [%d:%d]: %v", start, end, err)
		}
	}
}

type scoredID struct {
	id   int
	dist float64
}

func bruteForceTopK(vecs [][]float32, q []float32, metric hnsw.Metric, k int, keep func(idx int) bool) []int {
	scores := make([]scoredID, 0, len(vecs))
	for i, v := range vecs {
		if keep != nil && !keep(i) {
			continue
		}
		var d float64
		switch metric {
		case hnsw.MetricCosine:
			d = ext.CosineDistanceF32(v, q)
		case hnsw.MetricL2:
			d = ext.L2DistanceF32(v, q)
		case hnsw.MetricInnerProduct:
			d = -ext.InnerProductF32(v, q)
		}
		scores = append(scores, scoredID{id: i + 1, dist: d})
	}
	slices.SortFunc(scores, func(a, b scoredID) int {
		if a.dist < b.dist {
			return -1
		}
		if a.dist > b.dist {
			return 1
		}
		return a.id - b.id
	})
	if len(scores) > k {
		scores = scores[:k]
	}
	out := make([]int, len(scores))
	for i := range scores {
		out[i] = scores[i].id
	}
	return out
}

func computeRecall(got, truth []int) float64 {
	if len(truth) == 0 {
		return 1.0
	}
	truthSet := make(map[int]struct{}, len(truth))
	for _, id := range truth {
		truthSet[id] = struct{}{}
	}
	hits := 0
	for _, id := range got {
		if _, ok := truthSet[id]; ok {
			hits++
		}
	}
	return float64(hits) / float64(len(truth))
}

func TestHNSWSQL2000Vectors128Dim(t *testing.T) {
	path := filepath.Join(t.TempDir(), "hnsw128.db")
	db, err := stdsql.Open("vibedb", path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	db.SetMaxOpenConns(1)
	closed := false
	defer func() {
		if !closed {
			_ = db.Close()
		}
	}()

	if _, err := db.Exec(`CREATE EXTENSION vector`); err != nil {
		t.Fatalf("CREATE EXTENSION vector: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE docs (id INTEGER PRIMARY KEY, category TEXT, embedding VECTOR(128))`); err != nil {
		t.Fatalf("CREATE TABLE docs: %v", err)
	}

	const (
		numVecs = 2000
		dim     = 128
		numCats = 10
		topK    = 10
	)
	vecs := makeUnitVectors(numVecs, dim, 42)
	insertVectorDataset(t, db, vecs, numCats)

	if _, err := db.Exec(`CREATE INDEX idx_docs_emb ON docs (embedding) USING hnsw WITH (m = 16, ef_construction = 64, quantization = 'sq8', metric = 'cosine')`); err != nil {
		t.Fatalf("CREATE INDEX USING hnsw: %v", err)
	}
	// IF NOT EXISTS succeeds idempotently.
	if _, err := db.Exec(`CREATE INDEX IF NOT EXISTS idx_docs_emb ON docs (embedding) USING hnsw`); err != nil {
		t.Fatalf("CREATE INDEX IF NOT EXISTS: %v", err)
	}

	// Verify pg_catalog.pg_indexes exposes the HNSW index.
	var idxName, idxDef string
	if err := db.QueryRow(`SELECT indexname, indexdef FROM pg_catalog.pg_indexes WHERE tablename = 'docs' AND indexname = 'idx_docs_emb'`).Scan(&idxName, &idxDef); err != nil {
		t.Fatalf("pg_catalog.pg_indexes query: %v", err)
	}
	if !strings.Contains(idxDef, "USING hnsw") {
		t.Fatalf("pg_indexes indexdef = %q, want USING hnsw", idxDef)
	}

	// Verify .vhnsw and .vhnsw.map sidecars were persisted alongside .vjc.
	tablesDir := path + ".tables"
	entries, err := os.ReadDir(tablesDir)
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", tablesDir, err)
	}
	var vhnswFile, mapFile string
	for _, ent := range entries {
		if strings.HasSuffix(ent.Name(), ".vhnsw") {
			vhnswFile = filepath.Join(tablesDir, ent.Name())
		}
		if strings.HasSuffix(ent.Name(), ".vhnsw.map") {
			mapFile = filepath.Join(tablesDir, ent.Name())
		}
	}
	if vhnswFile == "" || mapFile == "" {
		t.Fatalf("expected .vhnsw and .vhnsw.map in %s, got %d entries", tablesDir, len(entries))
	}

	qVec := makeUnitVectors(1, dim, 999)[0]
	qText := formatVecText(qVec)
	truth := bruteForceTopK(vecs, qVec, hnsw.MetricCosine, topK, nil)

	// 1. Test <=> operator + cosine_distance() + ORDER BY alias.
	queries := []string{
		`SELECT id, embedding <=> ? AS dist FROM docs ORDER BY embedding <=> ? LIMIT 10`,
		`SELECT id, cosine_distance(embedding, ?) AS dist FROM docs ORDER BY cosine_distance(embedding, ?) LIMIT 10`,
		`SELECT id, embedding <=> ? AS dist FROM docs ORDER BY dist LIMIT 10`,
	}
	for qi, qSQL := range queries {
		var gotIDs []int
		var prevDist float64 = -1
		var rows *stdsql.Rows
		if qi == 2 {
			rows, err = db.Query(qSQL, qText)
		} else {
			rows, err = db.Query(qSQL, qText, qText)
		}
		if err != nil {
			t.Fatalf("query[%d] failed: %v", qi, err)
		}
		for rows.Next() {
			var id int
			var dist float64
			if err := rows.Scan(&id, &dist); err != nil {
				_ = rows.Close()
				t.Fatalf("scan: %v", err)
			}
			if dist < prevDist-1e-9 {
				_ = rows.Close()
				t.Fatalf("query[%d] distances not ascending: %v < %v", qi, dist, prevDist)
			}
			prevDist = dist
			gotIDs = append(gotIDs, id)
		}
		_ = rows.Close()
		if len(gotIDs) != topK {
			t.Fatalf("query[%d] returned %d rows, want %d", qi, len(gotIDs), topK)
		}
		recall := computeRecall(gotIDs, truth)
		if recall < 0.90 {
			t.Fatalf("query[%d] recall@10 = %.2f (got=%v truth=%v), want >= 0.90", qi, recall, gotIDs, truth)
		}
	}

	// 2. Test SET hnsw.ef_search & SET LOCAL hnsw.ef_search & RESET hnsw.ef_search.
	if _, err := db.Exec(`SET hnsw.ef_search = 128`); err != nil {
		t.Fatalf("SET hnsw.ef_search: %v", err)
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin tx: %v", err)
	}
	if _, err := tx.Exec(`SET LOCAL hnsw.ef_search = 32`); err != nil {
		t.Fatalf("SET LOCAL hnsw.ef_search: %v", err)
	}
	var txTopID int
	if err := tx.QueryRow(`SELECT id FROM docs ORDER BY embedding <=> ? LIMIT 1`, qText).Scan(&txTopID); err != nil {
		t.Fatalf("tx HNSW query: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("tx Commit: %v", err)
	}
	if _, err := db.Exec(`RESET hnsw.ef_search`); err != nil {
		t.Fatalf("RESET hnsw.ef_search: %v", err)
	}

	// 3. Test filtered hybrid search: WHERE category = ? ORDER BY embedding <=> ? LIMIT 10.
	const targetCat = 3
	filteredTruth := bruteForceTopK(vecs, qVec, hnsw.MetricCosine, topK, func(idx int) bool {
		return idx%numCats == targetCat
	})
	fRows, err := db.Query(
		`SELECT id, category, embedding <=> ? AS dist FROM docs WHERE category = ? ORDER BY embedding <=> ? LIMIT 10`,
		qText, fmt.Sprintf("cat_%d", targetCat), qText,
	)
	if err != nil {
		t.Fatalf("filtered hybrid query: %v", err)
	}
	var filteredIDs []int
	for fRows.Next() {
		var id int
		var cat string
		var dist float64
		if err := fRows.Scan(&id, &cat, &dist); err != nil {
			_ = fRows.Close()
			t.Fatalf("filtered scan: %v", err)
		}
		if cat != fmt.Sprintf("cat_%d", targetCat) {
			_ = fRows.Close()
			t.Fatalf("filtered query returned wrong category %q", cat)
		}
		filteredIDs = append(filteredIDs, id)
	}
	_ = fRows.Close()
	if len(filteredIDs) != topK {
		t.Fatalf("filtered hybrid returned %d rows, want %d", len(filteredIDs), topK)
	}
	if fRecall := computeRecall(filteredIDs, filteredTruth); fRecall < 0.90 {
		t.Fatalf("filtered hybrid recall@10 = %.2f (got=%v truth=%v), want >= 0.90", fRecall, filteredIDs, filteredTruth)
	}

	// 4. Test live INSERT, UPDATE, and DELETE maintenance!
	if _, err := db.Exec(`INSERT INTO docs (id, category, embedding) VALUES (9999, 'cat_3', ?)`, qText); err != nil {
		t.Fatalf("live INSERT: %v", err)
	}
	var topID int
	var topDist float64
	if err := db.QueryRow(`SELECT id, embedding <=> ? FROM docs ORDER BY embedding <=> ? LIMIT 1`, qText, qText).Scan(&topID, &topDist); err != nil {
		t.Fatalf("post-INSERT top-1: %v", err)
	}
	if topID != 9999 || topDist > 1e-4 {
		t.Fatalf("after live INSERT exact match: got id=%d dist=%v, want id=9999 dist~0", topID, topDist)
	}

	// Live UPDATE: flip vector 9999 to opposite direction (-qVec -> cosine distance ~2.0).
	negQ := make([]float32, dim)
	for i := range qVec {
		negQ[i] = -qVec[i]
	}
	if _, err := db.Exec(`UPDATE docs SET embedding = ? WHERE id = 9999`, formatVecText(negQ)); err != nil {
		t.Fatalf("live UPDATE: %v", err)
	}
	if err := db.QueryRow(`SELECT id, embedding <=> ? FROM docs ORDER BY embedding <=> ? LIMIT 1`, qText, qText).Scan(&topID, &topDist); err != nil {
		t.Fatalf("post-UPDATE top-1: %v", err)
	}
	if topID == 9999 {
		t.Fatalf("after live UPDATE to opposite vector, id=9999 should no longer be rank-1")
	}
	if topID != truth[0] {
		t.Fatalf("after live UPDATE, top-1 = %d, want %d", topID, truth[0])
	}

	// Live DELETE: delete truth[0], verify truth[1] becomes top-1!
	if _, err := db.Exec(`DELETE FROM docs WHERE id = ?`, truth[0]); err != nil {
		t.Fatalf("live DELETE: %v", err)
	}
	if err := db.QueryRow(`SELECT id FROM docs ORDER BY embedding <=> ? LIMIT 1`, qText).Scan(&topID); err != nil {
		t.Fatalf("post-DELETE top-1: %v", err)
	}
	if topID == truth[0] {
		t.Fatalf("deleted id %d still returned as top-1", truth[0])
	}
	if topID != truth[1] {
		t.Fatalf("after deleting rank-1 (%d), top-1 = %d, want %d", truth[0], topID, truth[1])
	}

	// 5. Persistence across clean close + reopen (.vhnsw reload without rebuild).
	if err := db.Close(); err != nil {
		t.Fatalf("Close before reopen: %v", err)
	}
	closed = true

	db2, err := stdsql.Open("vibedb", path)
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	db2.SetMaxOpenConns(1)
	defer db2.Close()

	var reopenedTopID int
	if err := db2.QueryRow(`SELECT id FROM docs ORDER BY embedding <=> ? LIMIT 1`, qText).Scan(&reopenedTopID); err != nil {
		t.Fatalf("reopened HNSW query: %v", err)
	}
	if reopenedTopID != truth[1] {
		t.Fatalf("after reopen top-1 = %d, want %d", reopenedTopID, truth[1])
	}

	// 6. Crash-consistency auto-reconciliation: delete .vhnsw on disk, reopen -> auto-rebuild from .vjc!
	if err := db2.Close(); err != nil {
		t.Fatalf("Close before crash test: %v", err)
	}
	if err := os.Remove(vhnswFile); err != nil {
		t.Fatalf("remove vhnswFile to simulate crash: %v", err)
	}

	db3, err := stdsql.Open("vibedb", path)
	if err != nil {
		t.Fatalf("Reopen after simulated crash: %v", err)
	}
	db3.SetMaxOpenConns(1)
	defer db3.Close()

	if err := db3.QueryRow(`SELECT id FROM docs ORDER BY embedding <=> ? LIMIT 1`, qText).Scan(&reopenedTopID); err != nil {
		t.Fatalf("post-crash-recovery HNSW query: %v", err)
	}
	if reopenedTopID != truth[1] {
		t.Fatalf("after crash recovery top-1 = %d, want %d", reopenedTopID, truth[1])
	}
	if _, err := os.Stat(vhnswFile); err != nil {
		t.Fatalf("expected crash recovery to recreate %s: %v", vhnswFile, err)
	}

	// 7. TRUNCATE + DROP INDEX + DROP TABLE cleanup.
	if _, err := db3.Exec(`TRUNCATE TABLE docs`); err != nil {
		t.Fatalf("TRUNCATE TABLE docs: %v", err)
	}
	var cnt int
	if err := db3.QueryRow(`SELECT COUNT(*) FROM docs`).Scan(&cnt); err != nil || cnt != 0 {
		t.Fatalf("after TRUNCATE COUNT(*) = %d, err = %v", cnt, err)
	}
	if _, err := db3.Exec(`DROP INDEX idx_docs_emb`); err != nil {
		t.Fatalf("DROP INDEX idx_docs_emb: %v", err)
	}
	if _, err := os.Stat(vhnswFile); !os.IsNotExist(err) {
		t.Fatalf("expected DROP INDEX to remove %s, stat err = %v", vhnswFile, err)
	}
}

func TestHNSWSQL1024DimAndMetrics(t *testing.T) {
	path := filepath.Join(t.TempDir(), "hnsw1024.db")
	db, err := stdsql.Open("vibedb", path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	db.SetMaxOpenConns(1)
	defer db.Close()

	// Note: intentionally test WITHOUT explicit CREATE EXTENSION vector first
	// to verify HNSW-pushed vector search works out of the box too!
	if _, err := db.Exec(`CREATE TABLE docs (id INTEGER PRIMARY KEY, category TEXT, embedding VECTOR(1024))`); err != nil {
		t.Fatalf("CREATE TABLE docs: %v", err)
	}

	const (
		numVecs = 2000
		dim     = 1024
		topK    = 10
	)
	vecs := makeUnitVectors(numVecs, dim, 1024)
	insertVectorDataset(t, db, vecs, 5)

	if _, err := db.Exec(`CREATE INDEX idx_docs_1024 ON docs (embedding) USING hnsw WITH (m = 16, ef_construction = 100, quantization = 'sq8', metric = 'cosine')`); err != nil {
		t.Fatalf("CREATE INDEX 1024-dim: %v", err)
	}
	cn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatalf("db.Conn: %v", err)
	}
	defer cn.Close()
	if _, err := cn.ExecContext(context.Background(), `SET hnsw.ef_search = 128`); err != nil {
		t.Fatalf("SET hnsw.ef_search: %v", err)
	}

	qVec := makeUnitVectors(1, dim, 2048)[0]
	qText := formatVecText(qVec)
	truth := bruteForceTopK(vecs, qVec, hnsw.MetricCosine, topK, nil)

	stmt, err := cn.PrepareContext(context.Background(), `SELECT id, embedding <=> ? AS dist FROM docs ORDER BY dist LIMIT 10`)
	if err != nil {
		t.Fatalf("Prepare 1024-dim query: %v", err)
	}
	defer stmt.Close()

	// Warmup + measure latency.
	var gotIDs []int
	start := time.Now()
	const runs = 10
	for r := 0; r < runs; r++ {
		gotIDs = gotIDs[:0]
		rows, err := stmt.Query(qText)
		if err != nil {
			t.Fatalf("Query 1024-dim: %v", err)
		}
		for rows.Next() {
			var id int
			var dist float64
			if err := rows.Scan(&id, &dist); err != nil {
				_ = rows.Close()
				t.Fatalf("Scan: %v", err)
			}
			gotIDs = append(gotIDs, id)
		}
		_ = rows.Close()
	}
	avg := time.Since(start) / runs
	t.Logf("2000 x 1024-dim SQL HNSW Top-10 avg latency: %v", avg)

	if recall := computeRecall(gotIDs, truth); recall < 0.80 {
		t.Fatalf("1024-dim recall@10 = %.2f (got=%v truth=%v), want >= 0.80", recall, gotIDs, truth)
	}
	_ = stmt.Close()
	_ = cn.Close()

	// Test L2 (f32 + vector_l2_ops) and Inner Product (<#> + inner_product DESC) on an initially empty table (lazy Dim!).
	if _, err := db.Exec(`CREATE TABLE vec_metrics (id INTEGER PRIMARY KEY, vec VECTOR(16))`); err != nil {
		t.Fatalf("CREATE TABLE vec_metrics: %v", err)
	}
	if _, err := db.Exec(`CREATE INDEX idx_l2 ON vec_metrics USING hnsw (vec vector_l2_ops) WITH (m = 16, ef_construction = 64, quantization = 'f32')`); err != nil {
		t.Fatalf("CREATE INDEX l2: %v", err)
	}
	if _, err := db.Exec(`CREATE INDEX idx_ip ON vec_metrics (vec) USING hnsw WITH (metric = 'ip', quantization = 'f32')`); err != nil {
		t.Fatalf("CREATE INDEX ip: %v", err)
	}
	mVecs := makeUnitVectors(100, 16, 77)
	for i, v := range mVecs {
		if _, err := db.Exec(`INSERT INTO vec_metrics (id, vec) VALUES (?, ?)`, i+1, formatVecText(v)); err != nil {
			t.Fatalf("insert vec_metrics[%d]: %v", i, err)
		}
	}
	mq := makeUnitVectors(1, 16, 88)[0]
	mqText := formatVecText(mq)
	l2Truth := bruteForceTopK(mVecs, mq, hnsw.MetricL2, 5, nil)
	ipTruth := bruteForceTopK(mVecs, mq, hnsw.MetricInnerProduct, 5, nil)

	var l2Got []int
	rows, err := db.Query(`SELECT id FROM vec_metrics ORDER BY vec <-> ? LIMIT 5`, mqText)
	if err != nil {
		t.Fatalf("L2 <-> query: %v", err)
	}
	for rows.Next() {
		var id int
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		l2Got = append(l2Got, id)
	}
	_ = rows.Close()
	if computeRecall(l2Got, l2Truth) < 0.80 {
		t.Fatalf("L2 recall@5 low: got=%v truth=%v", l2Got, l2Truth)
	}

	var ipGot []int
	rows, err = db.Query(`SELECT id FROM vec_metrics ORDER BY vec <#> ? LIMIT 5`, mqText)
	if err != nil {
		t.Fatalf("IP <#> query: %v", err)
	}
	for rows.Next() {
		var id int
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		ipGot = append(ipGot, id)
	}
	_ = rows.Close()
	if computeRecall(ipGot, ipTruth) < 0.80 {
		t.Fatalf("IP recall@5 low: got=%v truth=%v", ipGot, ipTruth)
	}

	if _, err := db.Exec(`DROP TABLE vec_metrics`); err != nil {
		t.Fatalf("DROP TABLE vec_metrics: %v", err)
	}
}

func TestHNSWSQLZeroAlloc(t *testing.T) {
	if isDriverRaceDetector() {
		t.Skip("skipping strict 0-alloc check under -race detector")
	}
	path := filepath.Join(t.TempDir(), "hnsw_zeroalloc.db")
	db, err := openDatabase(path)
	if err != nil {
		t.Fatalf("openDatabase: %v", err)
	}
	defer db.close()

	conn := &conn{db: db}
	conn.exec.Options.Workers = 1
	conn.exec.Options.Extensions = db.extensions
	conn.exec.Options.CustomFuncs = db.wasmFuncs

	ctx := context.Background()
	execSQL := func(q string, args ...any) {
		t.Helper()
		s, err := conn.prepareContext(ctx, q)
		if err != nil {
			t.Fatalf("prepare %q: %v", q, err)
		}
		defer s.Close()
		if _, err := s.exec(ctx, args); err != nil {
			t.Fatalf("exec %q: %v", q, err)
		}
	}

	execSQL(`CREATE EXTENSION vector`)
	execSQL(`CREATE TABLE docs (id INTEGER PRIMARY KEY, embedding VECTOR(128))`)
	vecs := makeUnitVectors(500, 128, 314)
	for i, v := range vecs {
		execSQL(`INSERT INTO docs (id, embedding) VALUES (?, ?)`, int64(i+1), formatVecText(v))
	}
	execSQL(`CREATE INDEX idx_za ON docs (embedding) USING hnsw WITH (m = 16, ef_construction = 64, quantization = 'sq8', metric = 'cosine')`)

	s, err := conn.prepareContext(ctx, `SELECT id, embedding <=> ? AS dist FROM docs ORDER BY embedding <=> ? LIMIT 10`)
	if err != nil {
		t.Fatalf("prepare select: %v", err)
	}
	defer s.Close()
	if s.hnswPlan == nil {
		t.Fatal("expected s.hnswPlan to be compiled")
	}

	qVec := makeUnitVectors(1, 128, 271)[0]
	qText := formatVecText(qVec)
	args := []any{qText, qText}
	tbl := db.tables.get("docs")
	entry := db.hnsw.lookupForQuery("docs", "/embedding", hnsw.MetricCosine)
	if entry == nil || entry.idx == nil {
		t.Fatal("expected live HNSW index entry")
	}

	// 1. Warm SearchInto: 0 allocs/op.
	resBuf := make([]hnsw.SearchResult, 0, 10)
	for i := 0; i < 5; i++ {
		resBuf, err = entry.idx.SearchInto(qVec, 10, 64, resBuf[:0])
		if err != nil || len(resBuf) != 10 {
			t.Fatalf("warmup SearchInto: len=%d err=%v", len(resBuf), err)
		}
	}
	searchAllocs := testing.AllocsPerRun(50, func() {
		var err error
		resBuf, err = entry.idx.SearchInto(qVec, 10, 64, resBuf[:0])
		if err != nil {
			t.Fatalf("SearchInto: %v", err)
		}
	})
	if searchAllocs != 0 {
		t.Fatalf("warm hnsw.Index.SearchInto allocs/op = %.2f, want 0", searchAllocs)
	}

	// 2. Warm conn.hnswQuerySource (SQL param parse + HNSW SearchInto + Top-K doc fetch): 0 allocs/op!
	db.mu.RLock()
	defer db.mu.RUnlock()
	for i := 0; i < 5; i++ {
		_, used, _, err := conn.hnswQuerySource(ctx, s.hnswPlan, tbl, nil, args)
		if err != nil || !used {
			t.Fatalf("warmup hnswQuerySource: used=%v err=%v", used, err)
		}
	}
	sourceAllocs := testing.AllocsPerRun(50, func() {
		_, used, _, err := conn.hnswQuerySource(ctx, s.hnswPlan, tbl, nil, args)
		if err != nil || !used {
			t.Fatalf("hnswQuerySource: used=%v err=%v", used, err)
		}
	})
	if sourceAllocs != 0 {
		t.Fatalf("warm conn.hnswQuerySource allocs/op = %.2f, want 0", sourceAllocs)
	}
}

func benchmarkSQLHNSWHelper(b *testing.B, numVecs, dim int, filtered bool) {
	path := filepath.Join(b.TempDir(), fmt.Sprintf("bench_hnsw_%d_%d.db", numVecs, dim))
	db, err := stdsql.Open("vibedb", path)
	if err != nil {
		b.Fatalf("Open: %v", err)
	}
	db.SetMaxOpenConns(1)
	defer db.Close()

	if _, err := db.Exec(`CREATE EXTENSION vector`); err != nil {
		b.Fatalf("CREATE EXTENSION vector: %v", err)
	}
	if _, err := db.Exec(fmt.Sprintf(`CREATE TABLE docs (id INTEGER PRIMARY KEY, category TEXT, embedding VECTOR(%d))`, dim)); err != nil {
		b.Fatalf("CREATE TABLE: %v", err)
	}
	vecs := makeUnitVectors(numVecs, dim, int64(dim*7+13))
	insertVectorDataset(b, db, vecs, 10)

	if _, err := db.Exec(`CREATE INDEX idx_bench_emb ON docs (embedding) USING hnsw WITH (m = 16, ef_construction = 64, quantization = 'sq8', metric = 'cosine')`); err != nil {
		b.Fatalf("CREATE INDEX: %v", err)
	}

	qVec := makeUnitVectors(1, dim, 54321)[0]
	qText := formatVecText(qVec)

	var querySQL string
	if filtered {
		querySQL = `SELECT id, embedding <=> ? AS dist FROM docs WHERE category = ? ORDER BY dist LIMIT 10`
	} else {
		querySQL = `SELECT id, embedding <=> ? AS dist FROM docs ORDER BY dist LIMIT 10`
	}
	stmt, err := db.Prepare(querySQL)
	if err != nil {
		b.Fatalf("Prepare: %v", err)
	}
	defer stmt.Close()

	// Warmup.
	for i := 0; i < 3; i++ {
		var rows *stdsql.Rows
		if filtered {
			rows, err = stmt.Query(qText, "cat_3")
		} else {
			rows, err = stmt.Query(qText)
		}
		if err != nil {
			b.Fatalf("warmup Query: %v", err)
		}
		for rows.Next() {
			var id int
			var dist float64
			_ = rows.Scan(&id, &dist)
		}
		_ = rows.Close()
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var rows *stdsql.Rows
		if filtered {
			rows, err = stmt.Query(qText, "cat_3")
		} else {
			rows, err = stmt.Query(qText)
		}
		if err != nil {
			b.Fatalf("Query: %v", err)
		}
		var n int
		for rows.Next() {
			var id int
			var dist float64
			if err := rows.Scan(&id, &dist); err != nil {
				_ = rows.Close()
				b.Fatalf("Scan: %v", err)
			}
			n++
		}
		_ = rows.Close()
		if n != 10 {
			b.Fatalf("rows = %d, want 10", n)
		}
	}
}

func BenchmarkSQLHNSW2000x128CosineSQ8(b *testing.B) {
	benchmarkSQLHNSWHelper(b, 2000, 128, false)
}

func BenchmarkSQLHNSW2000x1024CosineSQ8(b *testing.B) {
	benchmarkSQLHNSWHelper(b, 2000, 1024, false)
}

func BenchmarkSQLHNSW2000x128FilteredHybrid(b *testing.B) {
	benchmarkSQLHNSWHelper(b, 2000, 128, true)
}

func BenchmarkSQLHNSW2000x128PushdownZeroAlloc(b *testing.B) {
	path := filepath.Join(b.TempDir(), "bench_hnsw_za.db")
	db, err := openDatabase(path)
	if err != nil {
		b.Fatalf("openDatabase: %v", err)
	}
	defer db.close()

	conn := &conn{db: db}
	conn.exec.Options.Workers = 1
	conn.exec.Options.Extensions = db.extensions
	conn.exec.Options.CustomFuncs = db.wasmFuncs

	ctx := context.Background()
	execSQL := func(q string, args ...any) {
		s, err := conn.prepareContext(ctx, q)
		if err != nil {
			b.Fatalf("prepare %q: %v", q, err)
		}
		defer s.Close()
		if _, err := s.exec(ctx, args); err != nil {
			b.Fatalf("exec %q: %v", q, err)
		}
	}

	execSQL(`CREATE EXTENSION vector`)
	execSQL(`CREATE TABLE docs (id INTEGER PRIMARY KEY, embedding VECTOR(128))`)
	vecs := makeUnitVectors(2000, 128, 777)
	const batch = 50
	for start := 0; start < len(vecs); start += batch {
		end := start + batch
		if end > len(vecs) {
			end = len(vecs)
		}
		var sb strings.Builder
		sb.WriteString("INSERT INTO docs (id, embedding) VALUES ")
		args := make([]any, 0, (end-start)*2)
		for i := start; i < end; i++ {
			if i > start {
				sb.WriteByte(',')
			}
			sb.WriteString("(?, ?)")
			args = append(args, int64(i+1), formatVecText(vecs[i]))
		}
		execSQL(sb.String(), args...)
	}
	execSQL(`CREATE INDEX idx_bench_za ON docs (embedding) USING hnsw WITH (m = 16, ef_construction = 64, quantization = 'sq8', metric = 'cosine')`)

	s, err := conn.prepareContext(ctx, `SELECT id, embedding <=> ? AS dist FROM docs ORDER BY dist LIMIT 10`)
	if err != nil {
		b.Fatalf("prepare: %v", err)
	}
	defer s.Close()

	qVec := makeUnitVectors(1, 128, 888)[0]
	qText := formatVecText(qVec)
	args := []any{qText}
	tbl := db.tables.get("docs")

	db.mu.RLock()
	defer db.mu.RUnlock()

	for i := 0; i < 5; i++ {
		if _, used, _, err := conn.hnswQuerySource(ctx, s.hnswPlan, tbl, nil, args); err != nil || !used {
			b.Fatalf("warmup: used=%v err=%v", used, err)
		}
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, used, _, err := conn.hnswQuerySource(ctx, s.hnswPlan, tbl, nil, args); err != nil || !used {
			b.Fatalf("hnswQuerySource: used=%v err=%v", used, err)
		}
	}
}

// TestHNSWRebuildParallelPipeline checks the chunked parallel rebuild across
// several pipeline chunks: docIDs are assigned densely in scan order skipping
// rows without a vector (exactly what a serial rebuild assigns), the
// key<->docID maps agree, every vector is findable under its own key, and the
// first failing row in scan order decides the error.
func TestHNSWRebuildParallelPipeline(t *testing.T) {
	path := filepath.Join(t.TempDir(), "hnsw_rebuild_pipeline.db")
	db, err := openDatabase(path)
	if err != nil {
		t.Fatalf("openDatabase: %v", err)
	}
	defer db.close()
	conn := &conn{db: db}
	conn.exec.Options.Workers = 1
	conn.exec.Options.Extensions = db.extensions
	conn.exec.Options.CustomFuncs = db.wasmFuncs
	ctx := context.Background()
	execSQL := func(q string, args ...any) error {
		t.Helper()
		s, err := conn.prepareContext(ctx, q)
		if err != nil {
			return err
		}
		defer s.Close()
		_, err = s.exec(ctx, args)
		return err
	}
	mustExec := func(q string, args ...any) {
		t.Helper()
		if err := execSQL(q, args...); err != nil {
			t.Fatalf("exec %q: %v", q, err)
		}
	}

	const dim = 8
	numRows := 2*hnswBuildChunkRows + 1300
	if isDriverRaceDetector() {
		numRows = hnswBuildChunkRows + 700
	}
	vecs := makeUnitVectors(numRows, dim, 8080)
	hasVec := func(i int) bool { return i%7 != 3 }

	mustExec(`CREATE EXTENSION vector`)
	mustExec(`CREATE TABLE docs (id INTEGER PRIMARY KEY, embedding VECTOR(8))`)
	mustExec(`CREATE TABLE raw (id INTEGER PRIMARY KEY, emb TEXT)`)
	const batch = 64 // durable write-batch bound
	for start := 0; start < numRows; start += batch {
		end := min(start+batch, numRows)
		var docsSQL, rawSQL strings.Builder
		docsSQL.WriteString("INSERT INTO docs (id, embedding) VALUES ")
		rawSQL.WriteString("INSERT INTO raw (id, emb) VALUES ")
		var docsArgs, rawArgs []any
		for i := start; i < end; i++ {
			if i > start {
				docsSQL.WriteByte(',')
				rawSQL.WriteByte(',')
			}
			docsSQL.WriteString("(?, ?)")
			rawSQL.WriteString("(?, ?)")
			if hasVec(i) {
				docsArgs = append(docsArgs, int64(i+1), formatVecText(vecs[i]))
			} else {
				docsArgs = append(docsArgs, int64(i+1), nil)
			}
			text := formatVecText(vecs[i])
			switch i {
			case numRows - 900: // first failure in scan order: wrong dimension
				text = "[1,2,3]"
			case numRows - 400: // later failure: malformed
				text = "[1,2,oops]"
			}
			rawArgs = append(rawArgs, int64(i+1), text)
		}
		mustExec(docsSQL.String(), docsArgs...)
		mustExec(rawSQL.String(), rawArgs...)
	}

	mustExec(`CREATE INDEX idx_pipe ON docs (embedding) USING hnsw WITH (quantization = 'f32', metric = 'l2')`)
	entry := db.hnsw.lookupForQuery("docs", "/embedding", hnsw.MetricL2)
	if entry == nil || entry.idx == nil {
		t.Fatal("expected live HNSW index entry")
	}

	// Serial reference: scan order, rows with a vector only.
	tbl := db.tables.get("docs")
	limits, err := tbl.mutationLimits()
	if err != nil {
		t.Fatal(err)
	}
	snap, err := tbl.collection.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	var wantKeys []string
	var parseBuf []float32
	var strBuf []byte
	err = tbl.rangeSnapshotRaw(snap, limits.MaxKeyBytes, func(key, doc []byte) error {
		vec, sb, ok, perr := extractVectorFromJSON(entry.colPtr, doc, parseBuf, strBuf)
		parseBuf, strBuf = vec, sb
		if perr != nil {
			return perr
		}
		if ok {
			wantKeys = append(wantKeys, string(key))
		}
		return nil
	})
	snap.Close()
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(entry.docIDToKey[1:], wantKeys) {
		t.Fatalf("docIDToKey differs from serial scan order (%d vs %d keys)", len(entry.docIDToKey)-1, len(wantKeys))
	}
	if entry.nextDocID != uint64(len(wantKeys)) || entry.keyToDocID.Len() != len(wantKeys) || entry.idx.Len() != len(wantKeys) {
		t.Fatalf("nextDocID=%d keyToDocID=%d idx.Len=%d, want %d", entry.nextDocID, entry.keyToDocID.Len(), entry.idx.Len(), len(wantKeys))
	}
	for i, k := range wantKeys {
		if got, ok := entry.keyToDocID.Get([]byte(k)); !ok || got != uint64(i+1) {
			t.Fatalf("keyToDocID[%q] = (%d, %v), want (%d, true)", k, got, ok, i+1)
		}
	}
	// Every sampled vector must be its own nearest neighbour, and the docID
	// must map to the key of the row that stores that vector.
	snap, err = tbl.collection.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	var docBuf []byte
	for i := 0; i < numRows; i += 37 {
		if !hasVec(i) {
			continue
		}
		res, err := entry.idx.Search(vecs[i], 1, 64)
		if err != nil || len(res) != 1 {
			t.Fatalf("Search row %d: %v %v", i, res, err)
		}
		if res[0].Distance > 1e-5 {
			t.Fatalf("row %d nearest distance %g, want ~0", i, res[0].Distance)
		}
		var found bool
		docBuf, found, err = tbl.snapshotAppendRaw(snap, docBuf[:0], []byte(entry.docIDToKey[res[0].ID]))
		if err != nil || !found {
			t.Fatalf("row %d: key of docID %d not found: %v", i, res[0].ID, err)
		}
		stored, _, ok, err := extractVectorFromJSON(entry.colPtr, docBuf, nil, nil)
		if err != nil || !ok {
			t.Fatalf("row %d: stored vector: ok=%v err=%v", i, ok, err)
		}
		for d := range stored {
			if math.Abs(float64(stored[d]-vecs[i][d])) > 1e-5 {
				t.Fatalf("row %d: docID %d maps to a row holding a different vector", i, res[0].ID)
			}
		}
	}

	err = execSQL(`CREATE INDEX idx_raw ON raw (emb) USING hnsw WITH (quantization = 'f32', metric = 'l2')`)
	if err == nil || !strings.Contains(err.Error(), "dimension mismatch") {
		t.Fatalf("CREATE INDEX on raw = %v, want the first (dimension mismatch) error in scan order", err)
	}
}

func TestGUCSetLocalOverridesAndResetAll(t *testing.T) {
	db := OpenMemory()
	defer db.Close()
	ctx := context.Background()
	cn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer cn.Close()

	exec := func(q string) {
		t.Helper()
		if _, err := cn.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	check := func(label string, wantEF int, wantTh float32, wantThSet bool) {
		t.Helper()
		if err := cn.Raw(func(dc any) error {
			c := dc.(*conn)
			if got := c.effectiveHNSWEfSearch(); got != wantEF {
				return fmt.Errorf("%s: effective hnsw.ef_search = %d, want %d", label, got, wantEF)
			}
			gotTh, gotSet := c.effectiveTrgmSimilarityThreshold()
			if gotSet != wantThSet || math.Abs(float64(gotTh-wantTh)) > 1e-6 {
				return fmt.Errorf("%s: effective pg_trgm.similarity_threshold = (%v, %v), want (%v, %v)", label, gotTh, gotSet, wantTh, wantThSet)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}

	// BEGIN; SET LOCAL ...; SET ...;
	tx, err := cn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	txExec := func(q string) {
		t.Helper()
		if _, err := tx.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	txExec("SET LOCAL hnsw.ef_search = 16")
	txExec("SET LOCAL pg_trgm.similarity_threshold = 0.2")
	check("after SET LOCAL", 16, 0.2, true)
	txExec("SET hnsw.ef_search = 96")
	txExec("SET pg_trgm.similarity_threshold = 0.7")
	check("after SET overriding SET LOCAL", 96, 0.7, true)
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	check("after COMMIT", 96, 0.7, true)

	// BEGIN; SET LOCAL ...; RESET ...;
	tx, err = cn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	txExec("SET LOCAL hnsw.ef_search = 32")
	txExec("SET LOCAL pg_trgm.similarity_threshold = 0.4")
	check("after second SET LOCAL", 32, 0.4, true)
	txExec("RESET hnsw.ef_search")
	txExec("RESET pg_trgm.similarity_threshold")
	check("after RESET overriding SET LOCAL", 0, 0.3, false)
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	check("after ROLLBACK", 0, 0.3, false)

	// RESET ALL clears both session and tx-local GUC fields.
	exec("SET hnsw.ef_search = 64")
	exec("SET pg_trgm.similarity_threshold = 0.8")
	tx, err = cn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	txExec("SET LOCAL hnsw.ef_search = 24")
	txExec("SET LOCAL pg_trgm.similarity_threshold = 0.1")
	check("before RESET ALL", 24, 0.1, true)
	txExec("RESET ALL")
	check("after RESET ALL inside tx", 0, 0.3, false)
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	check("after RESET ALL commit", 0, 0.3, false)
}
