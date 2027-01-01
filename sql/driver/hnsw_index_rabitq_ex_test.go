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
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibevec/hnsw"
)

func makeClusteredUnitVectors(n, dim, clusters int, seed int64) [][]float32 {
	rng := rand.New(rand.NewSource(seed))
	centers := make([][]float32, clusters)
	for c := range clusters {
		v := make([]float32, dim)
		var s float64
		for d := range dim {
			x := float32(rng.NormFloat64())
			v[d] = x
			s += float64(x) * float64(x)
		}
		inv := float32(1.0 / math.Sqrt(s))
		for d := range dim {
			v[d] *= inv
		}
		centers[c] = v
	}
	vecs := make([][]float32, n)
	for i := range n {
		c := centers[i%clusters]
		v := make([]float32, dim)
		var s float64
		for d := range dim {
			x := c[d] + float32(0.18*rng.NormFloat64())
			v[d] = x
			s += float64(x) * float64(x)
		}
		inv := float32(1.0 / math.Sqrt(s))
		for d := range dim {
			v[d] *= inv
		}
		vecs[i] = v
	}
	return vecs
}

func findSidecarFile(t *testing.T, tablesDir, suffix string) string {
	t.Helper()
	entries, err := os.ReadDir(tablesDir)
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", tablesDir, err)
	}
	for _, ent := range entries {
		if len(ent.Name()) >= len(suffix) && ent.Name()[len(ent.Name())-len(suffix):] == suffix {
			return filepath.Join(tablesDir, ent.Name())
		}
	}
	return ""
}

func TestHNSWSQLRaBitQExRecallPersistAndRebuild(t *testing.T) {
	const (
		numVecs  = 1024
		dim      = 128
		clusters = 16
		topK     = 10
		numQ     = 20
	)
	vecs := makeClusteredUnitVectors(numVecs, dim, clusters, 707)
	queries := makeClusteredUnitVectors(numQ, dim, clusters, 808)

	for _, tc := range []struct {
		name      string
		quant     string
		metric    string
		op        string
		hnswM     hnsw.Metric
		keepF32   bool
		minRecall float64
	}{
		{"rabitq4_cosine_rerank", "rabitq4", "cosine", "<=>", hnsw.MetricCosine, true, 0.99},
		{"rabitq4_l2_rerank", "rabitq4", "l2", "<->", hnsw.MetricL2, true, 0.99},
		{"rabitq2_cosine_rerank", "rabitq2", "cosine", "<=>", hnsw.MetricCosine, true, 0.99},
		{"rabitq4_cosine_raw", "rabitq4", "cosine", "<=>", hnsw.MetricCosine, false, 0.85},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), tc.name+".db")
			db, err := stdsql.Open("vibedb", path)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			db.SetMaxOpenConns(1)
			defer func() {
				if db != nil {
					_ = db.Close()
				}
			}()

			if _, err := db.Exec(`CREATE EXTENSION vector`); err != nil {
				t.Fatalf("CREATE EXTENSION vector: %v", err)
			}
			if _, err := db.Exec(`CREATE TABLE docs (id INTEGER PRIMARY KEY, category TEXT, embedding VECTOR(128))`); err != nil {
				t.Fatalf("CREATE TABLE: %v", err)
			}
			insertVectorDataset(t, db, vecs, 8)

			ddl := fmt.Sprintf(
				`CREATE INDEX idx_docs_rbq ON docs (embedding) USING hnsw WITH (m = 16, ef_construction = 64, quantization = '%s', metric = '%s', keep_float32 = %t)`,
				tc.quant, tc.metric, tc.keepF32,
			)
			if _, err := db.Exec(ddl); err != nil {
				t.Fatalf("CREATE INDEX %s: %v", ddl, err)
			}

			tablesDir := path + ".tables"
			rbqFile := findSidecarFile(t, tablesDir, ".rbq2")
			if rbqFile == "" {
				t.Fatalf("expected .rbq2 sidecar in %s", tablesDir)
			}
			fi, err := os.Stat(rbqFile)
			if err != nil {
				t.Fatalf("stat .rbq2: %v", err)
			}

			querySQL := fmt.Sprintf(`SELECT id FROM docs ORDER BY embedding %s ? LIMIT %d`, tc.op, topK)
			checkRecall := func(label string) float64 {
				var sum float64
				for _, q := range queries {
					qText := formatVecText(q)
					truth := bruteForceTopK(vecs, q, tc.hnswM, topK, nil)
					rows, err := db.Query(querySQL, qText)
					if err != nil {
						t.Fatalf("%s query: %v", label, err)
					}
					var got []int
					for rows.Next() {
						var id int
						if err := rows.Scan(&id); err != nil {
							_ = rows.Close()
							t.Fatalf("scan: %v", err)
						}
						got = append(got, id)
					}
					_ = rows.Close()
					if len(got) != topK {
						t.Fatalf("%s returned %d rows, want %d", label, len(got), topK)
					}
					sum += computeRecall(got, truth)
				}
				return sum / float64(len(queries))
			}

			r1 := checkRecall("initial")
			t.Logf("%s: recall@10=%.4f rbq2=%d bytes (%.1f B/vec)", tc.name, r1, fi.Size(), float64(fi.Size())/float64(numVecs))
			if r1 < tc.minRecall {
				t.Fatalf("%s initial recall@10=%.4f < %.2f", tc.name, r1, tc.minRecall)
			}

			// Verify close/reopen loads valid .rbq2 cleanly.
			if err := db.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			db, err = stdsql.Open("vibedb", path)
			if err != nil {
				t.Fatalf("reopen: %v", err)
			}
			db.SetMaxOpenConns(1)
			r2 := checkRecall("reopen")
			if r2 < tc.minRecall {
				t.Fatalf("%s reopen recall@10=%.4f < %.2f", tc.name, r2, tc.minRecall)
			}

			// Corrupt .rbq2 (bit flip in payload) -> fail-closed detect & auto-rebuild.
			if err := db.Close(); err != nil {
				t.Fatalf("Close before corrupt: %v", err)
			}
			raw, err := os.ReadFile(rbqFile)
			if err != nil {
				t.Fatalf("ReadFile .rbq2: %v", err)
			}
			raw[len(raw)-1] ^= 0xff
			if err := os.WriteFile(rbqFile, raw, 0o600); err != nil {
				t.Fatalf("WriteFile corrupt .rbq2: %v", err)
			}
			db, err = stdsql.Open("vibedb", path)
			if err != nil {
				t.Fatalf("reopen after corrupt: %v", err)
			}
			db.SetMaxOpenConns(1)
			r3 := checkRecall("after_corrupt_rebuild")
			if r3 < tc.minRecall {
				t.Fatalf("%s after-corrupt recall@10=%.4f < %.2f", tc.name, r3, tc.minRecall)
			}
			if _, err := hnsw.LoadIVFRaBitQExFromFile(rbqFile); err != nil {
				t.Fatalf("rebuilt .rbq2 failed fail-closed validation: %v", err)
			}

			// Verify DROP INDEX removes .rbq2.
			if _, err := db.Exec(`DROP INDEX idx_docs_rbq`); err != nil {
				t.Fatalf("DROP INDEX: %v", err)
			}
			if left := findSidecarFile(t, tablesDir, ".rbq2"); left != "" {
				t.Fatalf("expected .rbq2 removed after DROP INDEX, found %s", left)
			}
		})
	}
}

func TestHNSWSQLRaBitQExLiveDMLConsistency(t *testing.T) {
	const (
		numVecs = 256
		dim     = 64
	)
	vecs := makeClusteredUnitVectors(numVecs, dim, 8, 919)
	path := filepath.Join(t.TempDir(), "rbq_dml.db")
	db, err := stdsql.Open("vibedb", path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	db.SetMaxOpenConns(1)
	defer func() {
		if db != nil {
			_ = db.Close()
		}
	}()

	if _, err := db.Exec(`CREATE EXTENSION vector`); err != nil {
		t.Fatalf("CREATE EXTENSION vector: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE docs (id INTEGER PRIMARY KEY, category TEXT, embedding VECTOR(64))`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	insertVectorDataset(t, db, vecs, 4)
	if _, err := db.Exec(`CREATE INDEX idx_docs_rbq ON docs (embedding) USING hnsw WITH (quantization = 'rabitq4', metric = 'l2')`); err != nil {
		t.Fatalf("CREATE INDEX: %v", err)
	}

	// Insert exact match vector id=999, update id=1 away, delete id=2.
	target := make([]float32, dim)
	target[0] = 1.0
	targetText := formatVecText(target)
	if _, err := db.Exec(`INSERT INTO docs (id, category, embedding) VALUES (999, 'new', ?)`, targetText); err != nil {
		t.Fatalf("INSERT 999: %v", err)
	}
	away := make([]float32, dim)
	away[1] = 1.0
	if _, err := db.Exec(`UPDATE docs SET embedding = ? WHERE id = 1`, formatVecText(away)); err != nil {
		t.Fatalf("UPDATE 1: %v", err)
	}
	if _, err := db.Exec(`DELETE FROM docs WHERE id = 2`); err != nil {
		t.Fatalf("DELETE 2: %v", err)
	}

	var topID int
	if err := db.QueryRow(`SELECT id FROM docs ORDER BY embedding <-> ? LIMIT 1`, targetText).Scan(&topID); err != nil {
		t.Fatalf("query after DML: %v", err)
	}
	if topID != 999 {
		t.Fatalf("topID after DML = %d, want 999", topID)
	}

	// Close & reopen: stale .rbq2 must be rebuilt cleanly with id=999 present and id=2 gone.
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	db, err = stdsql.Open("vibedb", path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	db.SetMaxOpenConns(1)
	if err := db.QueryRow(`SELECT id FROM docs ORDER BY embedding <-> ? LIMIT 1`, targetText).Scan(&topID); err != nil {
		t.Fatalf("query after reopen: %v", err)
	}
	if topID != 999 {
		t.Fatalf("topID after reopen = %d, want 999", topID)
	}
	rbqFile := findSidecarFile(t, path+".tables", ".rbq2")
	if rbqFile == "" {
		t.Fatalf("expected rebuilt .rbq2 after reopen")
	}
	rbq, err := hnsw.LoadIVFRaBitQExFromFile(rbqFile)
	if err != nil {
		t.Fatalf("LoadIVFRaBitQExFromFile: %v", err)
	}
	if rbq.Len() != numVecs { // +1 insert (999) -1 delete (2) = numVecs
		t.Fatalf("rebuilt rbq.Len() = %d, want %d", rbq.Len(), numVecs)
	}
}

func TestHNSWRaBitQExSearchZeroAllocsWarm(t *testing.T) {
	const (
		numVecs = 1024
		dim     = 128
	)
	vecs := makeClusteredUnitVectors(numVecs, dim, 16, 333)
	path := filepath.Join(t.TempDir(), "rbq_zero.db")
	db, err := stdsql.Open("vibedb", path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	db.SetMaxOpenConns(1)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE EXTENSION vector`); err != nil {
		t.Fatalf("CREATE EXTENSION vector: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE docs (id INTEGER PRIMARY KEY, category TEXT, embedding VECTOR(128))`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	insertVectorDataset(t, db, vecs, 4)
	if _, err := db.Exec(`CREATE INDEX idx_docs_rbq ON docs (embedding) USING hnsw WITH (quantization = 'rabitq4', metric = 'cosine', keep_float32 = true)`); err != nil {
		t.Fatalf("CREATE INDEX: %v", err)
	}

	rawConn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatalf("Conn: %v", err)
	}
	defer func() { _ = rawConn.Close() }()

	var entry *hnswIndexEntry
	if err := rawConn.Raw(func(driverConn any) error {
		c := driverConn.(*conn)
		entry = c.db.hnsw.lookupForQuery("docs", "/embedding", hnsw.MetricCosine)
		return nil
	}); err != nil {
		t.Fatalf("Raw: %v", err)
	}
	if entry == nil || entry.rbqEx == nil || entry.rbqDirty {
		t.Fatalf("expected clean entry.rbqEx")
	}

	q := vecs[0]
	var scratch rbqEntryScratch
	dst := make([]hnsw.SearchResult, 0, 64)
	dst, err = entry.searchRBQExWithScratch(q, 10, 0, &scratch, dst)
	if err != nil {
		t.Fatalf("warm searchRBQExWithScratch: %v", err)
	}
	allocs := testing.AllocsPerRun(200, func() {
		var err error
		dst, err = entry.searchRBQExWithScratch(q, 10, 0, &scratch, dst)
		if err != nil {
			t.Fatalf("searchRBQExWithScratch: %v", err)
		}
	})
	if allocs != 0 {
		t.Fatalf("entry.searchRBQExWithScratch allocs/run = %.2f, want 0", allocs)
	}
}

func BenchmarkHNSWRaBitQExVsF32(b *testing.B) {
	const (
		numVecs  = 2048
		dim      = 128
		clusters = 32
		topK     = 10
	)
	all := makeClusteredUnitVectors(numVecs+64, dim, clusters, 555)
	vecs := all[:numVecs]
	queries := all[numVecs:]

	for _, tc := range []struct {
		name    string
		quant   string
		keepF32 bool
	}{
		{"sq8_keepf32", "sq8", true},
		{"rabitq4_keepf32", "rabitq4", true},
		{"rabitq2_keepf32", "rabitq2", true},
		{"rabitq4_raw", "rabitq4", false},
	} {
		b.Run(tc.name, func(b *testing.B) {
			path := filepath.Join(b.TempDir(), tc.name+".db")
			db, err := stdsql.Open("vibedb", path)
			if err != nil {
				b.Fatalf("Open: %v", err)
			}
			db.SetMaxOpenConns(1)
			defer func() { _ = db.Close() }()
			if _, err := db.Exec(`CREATE EXTENSION vector`); err != nil {
				b.Fatalf("CREATE EXTENSION: %v", err)
			}
			if _, err := db.Exec(`CREATE TABLE docs (id INTEGER PRIMARY KEY, category TEXT, embedding VECTOR(128))`); err != nil {
				b.Fatalf("CREATE TABLE: %v", err)
			}
			insertVectorDataset(b, db, vecs, 8)
			ddl := fmt.Sprintf(`CREATE INDEX idx_b ON docs (embedding) USING hnsw WITH (m = 16, ef_construction = 64, quantization = '%s', metric = 'cosine', keep_float32 = %t)`, tc.quant, tc.keepF32)
			if _, err := db.Exec(ddl); err != nil {
				b.Fatalf("CREATE INDEX: %v", err)
			}

			rawConn, err := db.Conn(context.Background())
			if err != nil {
				b.Fatalf("Conn: %v", err)
			}
			defer func() { _ = rawConn.Close() }()
			var entry *hnswIndexEntry
			_ = rawConn.Raw(func(driverConn any) error {
				c := driverConn.(*conn)
				entry = c.db.hnsw.lookupForQuery("docs", "/embedding", hnsw.MetricCosine)
				return nil
			})
			var recallSum float64
			dst := make([]hnsw.SearchResult, 0, 128)
			for i := range 32 {
				q := queries[i]
				truth := bruteForceTopK(vecs, q, hnsw.MetricCosine, topK, nil)
				if entry.rbqEx != nil {
					dst, err = entry.searchRBQExInto(q, topK, 0, dst[:0])
				} else {
					dst, err = entry.idx.SearchInto(q, topK, 0, dst[:0])
				}
				if err != nil {
					b.Fatalf("recall search: %v", err)
				}
				got := make([]int, len(dst))
				for j, r := range dst {
					got[j] = int(r.ID)
				}
				recallSum += computeRecall(got, truth)
			}
			b.ReportMetric(recallSum/32.0, "recall@10")
			if fi, err := os.Stat(entry.vhnswPath); err == nil {
				b.ReportMetric(float64(fi.Size()), "vhnswB")
			}
			if entry.rbqEx != nil {
				b.ReportMetric(float64(entry.rbqEx.ApproxBytes()), "rbqB")
				if fi, err := os.Stat(entry.rbqPath); err == nil {
					b.ReportMetric(float64(fi.Size()), "rbqDiskB")
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				q := queries[i%len(queries)]
				if entry.rbqEx != nil {
					dst, err = entry.searchRBQExInto(q, topK, 0, dst[:0])
				} else {
					dst, err = entry.idx.SearchInto(q, topK, 0, dst[:0])
				}
				if err != nil {
					b.Fatalf("search: %v", err)
				}
			}
		})
	}
}

func TestHNSWIndexVVR1LiveAndPersistence(t *testing.T) {
	const (
		numVecs  = 512
		dim      = 128
		clusters = 16
		topK     = 10
	)
	all := makeClusteredUnitVectors(numVecs+24, dim, clusters, 777)
	vecs := all[:numVecs]
	queries := all[numVecs:]

	dbPath := filepath.Join(t.TempDir(), "vvr1.db")
	db, err := stdsql.Open("vibedb", dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(`CREATE EXTENSION vector`); err != nil {
		t.Fatalf("CREATE EXTENSION: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE docs (id INTEGER PRIMARY KEY, category TEXT, embedding VECTOR(128))`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	insertVectorDataset(t, db, vecs, 8)
	if _, err := db.Exec(`CREATE INDEX idx_docs_vvr1 ON docs (embedding) USING hnsw WITH (m = 16, ef_construction = 80, quantization = 'vamana4', metric = 'cosine', keep_float32 = true)`); err != nil {
		t.Fatalf("CREATE INDEX vamana4: %v", err)
	}

	rawConn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatalf("Conn: %v", err)
	}
	var entry *hnswIndexEntry
	if err := rawConn.Raw(func(driverConn any) error {
		c := driverConn.(*conn)
		entry = c.db.hnsw.lookupForQuery("docs", "/embedding", hnsw.MetricCosine)
		return nil
	}); err != nil {
		t.Fatalf("Raw: %v", err)
	}
	_ = rawConn.Close()
	if entry == nil || entry.vvr1 == nil || entry.vvr1Dirty || len(entry.vvr1DocIDs) != numVecs {
		t.Fatalf("expected clean live entry.vvr1 with %d docIDs", numVecs)
	}

	// Verify Recall@10 >= 0.95 via live database/sql ORDER BY <=> LIMIT.
	var recallSum float64
	for qi := range 16 {
		qv := queries[qi]
		truth := bruteForceTopK(vecs, qv, hnsw.MetricCosine, topK, nil)
		rows, err := db.Query(fmt.Sprintf(`SELECT id FROM docs ORDER BY embedding <=> '%s' LIMIT %d`, formatVecText(qv), topK))
		if err != nil {
			t.Fatalf("SELECT q=%d: %v", qi, err)
		}
		var got []int
		for rows.Next() {
			var id int
			if err := rows.Scan(&id); err != nil {
				_ = rows.Close()
				t.Fatal(err)
			}
			got = append(got, id)
		}
		_ = rows.Close()
		recallSum += computeRecall(got, truth)
	}
	avgRecall := recallSum / 16.0
	t.Logf("VVR1 live SQL recall@10 = %.3f (bytes=%d, B/vec=%d)", avgRecall, entry.vvr1.Bytes(), entry.vvr1.Bytes()/numVecs)
	if avgRecall < 0.95 {
		t.Fatalf("VVR1 live SQL recall@10 = %.3f, want >= 0.95", avgRecall)
	}

	vvrPath := entry.vvr1Path
	vvrMapPath := entry.vvr1MapPath
	if _, err := os.Stat(vvrPath); err != nil {
		t.Fatalf("expected persisted .vvr1 file: %v", err)
	}
	if _, err := os.Stat(vvrMapPath); err != nil {
		t.Fatalf("expected persisted .vvr1map file: %v", err)
	}
	_ = db.Close()

	// Reopen DB and verify zero-copy VVR1 reload.
	db2, err := stdsql.Open("vibedb", dbPath)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	db2.SetMaxOpenConns(1)
	defer func() { _ = db2.Close() }()
	rawConn2, err := db2.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var entry2 *hnswIndexEntry
	if err := rawConn2.Raw(func(driverConn any) error {
		c := driverConn.(*conn)
		entry2 = c.db.hnsw.lookupForQuery("docs", "/embedding", hnsw.MetricCosine)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	_ = rawConn2.Close()
	if entry2 == nil || entry2.vvr1 == nil || entry2.vvr1Dirty {
		t.Fatalf("expected zero-copy reloaded VVR1 after reopen")
	}

	// Verify write invalidation marks vvr1Dirty cleanly.
	if _, err := db2.Exec(fmt.Sprintf(`INSERT INTO docs (id, category, embedding) VALUES (%d, 'fresh', '%s')`, numVecs+100, formatVecText(queries[0]))); err != nil {
		t.Fatalf("INSERT after reopen: %v", err)
	}
	if !entry2.vvr1Dirty {
		t.Fatalf("expected entry2.vvr1Dirty=true after INSERT")
	}
	var topID int
	if err := db2.QueryRow(fmt.Sprintf(`SELECT id FROM docs ORDER BY embedding <=> '%s' LIMIT 1`, formatVecText(queries[0]))).Scan(&topID); err != nil {
		t.Fatal(err)
	}
	if topID != numVecs+100 {
		t.Fatalf("expected newly inserted exact match id=%d, got %d", numVecs+100, topID)
	}

	// Verify DROP INDEX removes .vvr1 and .vvr1map files.
	if _, err := db2.Exec(`DROP INDEX idx_docs_vvr1`); err != nil {
		t.Fatalf("DROP INDEX: %v", err)
	}
	if _, err := os.Stat(vvrPath); !os.IsNotExist(err) {
		t.Fatalf("expected .vvr1 removed on DROP INDEX")
	}
	if _, err := os.Stat(vvrMapPath); !os.IsNotExist(err) {
		t.Fatalf("expected .vvr1map removed on DROP INDEX")
	}
}

func TestHNSWIndexVVR1TruncateAndOrphanCleanup(t *testing.T) {
	const (
		numVecs  = 64
		dim      = 16
		clusters = 4
	)
	vecs := makeClusteredUnitVectors(numVecs, dim, clusters, 911)
	dbPath := filepath.Join(t.TempDir(), "vvr1_trunc.db")
	db, err := stdsql.Open("vibedb", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)

	if _, err := db.Exec(`CREATE TABLE docs (id INTEGER PRIMARY KEY, embedding VECTOR(16))`); err != nil {
		t.Fatal(err)
	}
	for i, v := range vecs {
		if _, err := db.Exec(`INSERT INTO docs (id, embedding) VALUES (?, ?)`, i+1, formatVecText(v)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Exec(`CREATE INDEX idx_docs_vvr1 ON docs (embedding) USING hnsw WITH (m = 16, ef_construction = 64, quantization = 'vamana4', metric = 'cosine', keep_float32 = true)`); err != nil {
		t.Fatal(err)
	}

	rawConn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var entry *hnswIndexEntry
	var catalogPath, vvrPath, vvrMapPath string
	if err := rawConn.Raw(func(driverConn any) error {
		c := driverConn.(*conn)
		entry = c.db.hnsw.lookupForQuery("docs", "/embedding", hnsw.MetricCosine)
		catalogPath = c.db.hnswCatalogPath()
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	_ = rawConn.Close()
	if entry == nil || entry.vvr1 == nil || entry.vvr1Dirty || len(entry.vvr1DocIDs) != numVecs {
		t.Fatalf("expected clean live VVR1 entry before truncate")
	}
	vvrPath, vvrMapPath = entry.vvr1Path, entry.vvr1MapPath
	savedCatalog, err := os.ReadFile(catalogPath)
	if err != nil {
		t.Fatalf("read HNSW catalog: %v", err)
	}

	// TRUNCATE must clear vvr1 state in memory and remove persisted .vvr1/.vvr1map files.
	if _, err := db.Exec(`TRUNCATE TABLE docs`); err != nil {
		t.Fatalf("TRUNCATE TABLE docs: %v", err)
	}
	entry.mu.RLock()
	gotVVR1, gotDocIDs, gotDirty := entry.vvr1, entry.vvr1DocIDs, entry.vvr1Dirty
	entry.mu.RUnlock()
	if gotVVR1 != nil || gotDocIDs != nil || gotDirty {
		t.Fatalf("after TRUNCATE: vvr1=%v docIDs=%v dirty=%v, want nil/nil/false", gotVVR1, gotDocIDs, gotDirty)
	}
	if _, err := os.Stat(vvrPath); !os.IsNotExist(err) {
		t.Fatalf("expected .vvr1 removed on TRUNCATE, stat err=%v", err)
	}
	if _, err := os.Stat(vvrMapPath); !os.IsNotExist(err) {
		t.Fatalf("expected .vvr1map removed on TRUNCATE, stat err=%v", err)
	}

	// Drop table, close, restore stale catalog + orphan .vvr1/.vvr1map, reopen -> orphan cleanup must delete them.
	if _, err := db.Exec(`DROP TABLE docs`); err != nil {
		t.Fatalf("DROP TABLE docs: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(catalogPath, savedCatalog, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(vvrPath, []byte("orphan"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(vvrMapPath, []byte("orphan"), 0o644); err != nil {
		t.Fatal(err)
	}

	db2, err := stdsql.Open("vibedb", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	rawConn2, err := db2.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	err = rawConn2.Raw(func(driverConn any) error {
		c := driverConn.(*conn)
		c.db.mu.Lock()
		defer c.db.mu.Unlock()
		_, regErr := c.db.hnswRegistryLocked()
		return regErr
	})
	_ = rawConn2.Close()
	if err != nil {
		t.Fatalf("hnswRegistryLocked: %v", err)
	}
	if _, err := os.Stat(vvrPath); !os.IsNotExist(err) {
		t.Fatalf("expected orphan .vvr1 removed on reopen, stat err=%v", err)
	}
	if _, err := os.Stat(vvrMapPath); !os.IsNotExist(err) {
		t.Fatalf("expected orphan .vvr1map removed on reopen, stat err=%v", err)
	}
}

func TestHNSWExtractDistanceOrderNonNumericSubtract(t *testing.T) {
	col := &sqlast.ScalarExpr{
		Kind: sqlast.ScalarPath,
		Path: &sqlast.PathExpr{Source: 0, Segments: []sqlast.Segment{{Key: "embedding"}}},
	}
	vecLit := &sqlast.ScalarExpr{
		Kind:  sqlast.ScalarLiteral,
		Value: sqlast.Operand{Kind: sqlast.OperandString, Text: "[1,0,0]"},
	}
	dist := &sqlast.ScalarExpr{
		Kind:  sqlast.ScalarBinary,
		Op:    sqlast.ScalarVecCosineDist,
		Left:  col,
		Right: vecLit,
	}
	check := func(left sqlast.Operand, wantOK bool) {
		t.Helper()
		sel := &sqlast.SelectStmt{
			OrderBy: []sqlast.OrderTerm{{
				Desc: true,
				Scalar: &sqlast.ScalarExpr{
					Kind:  sqlast.ScalarBinary,
					Op:    sqlast.ScalarSubtract,
					Left:  &sqlast.ScalarExpr{Kind: sqlast.ScalarLiteral, Value: left},
					Right: dist,
				},
			}},
		}
		_, _, _, ok := extractHNSWDistanceOrder(sel)
		if ok != wantOK {
			t.Fatalf("left=%+v: ok=%v, want %v", left, ok, wantOK)
		}
	}
	check(sqlast.Operand{Kind: sqlast.OperandNumber, Text: "1.0"}, true)
	check(sqlast.Operand{Kind: sqlast.OperandString, Text: "1.0"}, false)
	check(sqlast.Operand{Kind: sqlast.OperandBool, Bool: true}, false)
	check(sqlast.Operand{Kind: sqlast.OperandNull}, false)
}

func TestTxDDLTruncateAndRenameDropsStaleHNSW(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "tx_trunc_rename_hnsw.db")
	db, err := stdsql.Open("vibedb", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	defer db.Close()

	if _, err := db.Exec(`CREATE TABLE items (id INTEGER PRIMARY KEY, embedding VECTOR(3))`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO items (id, embedding) VALUES (1, '[1,0,0]')`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE INDEX idx_items_emb ON items (embedding) USING hnsw WITH (metric = 'cosine')`); err != nil {
		t.Fatal(err)
	}

	rawConn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var vhnswPath string
	if err := rawConn.Raw(func(driverConn any) error {
		c := driverConn.(*conn)
		e := c.db.hnsw.lookupForQuery("items", "/embedding", hnsw.MetricCosine)
		if e == nil {
			return fmt.Errorf("expected HNSW entry for items")
		}
		vhnswPath = e.vhnswPath
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	_ = rawConn.Close()

	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`TRUNCATE TABLE items`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("TRUNCATE items: %v", err)
	}
	if _, err := tx.Exec(`ALTER TABLE items RENAME TO items_old`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("RENAME items: %v", err)
	}
	if _, err := tx.Exec(`CREATE TABLE items (id INTEGER PRIMARY KEY, embedding VECTOR(3))`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("recreate items: %v", err)
	}
	if _, err := tx.Exec(`INSERT INTO items (id, embedding) VALUES (42, '[0,1,0]')`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("insert new items: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	rawConn2, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var stale, renamed *hnswIndexEntry
	var renamedCount uint64
	if err := rawConn2.Raw(func(driverConn any) error {
		c := driverConn.(*conn)
		stale = c.db.hnsw.lookupForQuery("items", "/embedding", hnsw.MetricCosine)
		renamed = c.db.hnsw.lookupForQuery("items_old", "/embedding", hnsw.MetricCosine)
		if renamed != nil {
			renamed.mu.RLock()
			renamedCount = renamed.nextDocID
			renamed.mu.RUnlock()
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	_ = rawConn2.Close()
	if stale != nil {
		t.Fatalf("expected stale HNSW entry for renamed origin table items to be moved, got %+v", stale.meta)
	}
	if renamed == nil {
		t.Fatalf("expected HNSW entry preserved under renamed table items_old")
	}
	if renamedCount != 0 {
		t.Fatalf("expected truncated HNSW entry on items_old (nextDocID=0), got %d", renamedCount)
	}
	if _, err := os.Stat(vhnswPath); err != nil {
		t.Fatalf("expected .vhnsw file retained for renamed table items_old, stat err=%v", err)
	}
}

func TestHNSWIndexVVR1ZeroAllocsWarm(t *testing.T) {
	const (
		numVecs  = 256
		dim      = 128
		clusters = 8
	)
	vecs := makeClusteredUnitVectors(numVecs, dim, clusters, 314)
	path := filepath.Join(t.TempDir(), "vvr1_alloc.db")
	db, err := stdsql.Open("vibedb", path)
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	defer func() { _ = db.Close() }()
	if _, err := db.Exec(`CREATE EXTENSION vector`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE docs (id INTEGER PRIMARY KEY, category TEXT, embedding VECTOR(128))`); err != nil {
		t.Fatal(err)
	}
	insertVectorDataset(t, db, vecs, 8)
	if _, err := db.Exec(`CREATE INDEX idx_docs_vvr1 ON docs (embedding) USING hnsw WITH (quantization = 'vamana4', metric = 'cosine', keep_float32 = true)`); err != nil {
		t.Fatal(err)
	}
	rawConn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rawConn.Close() }()
	var entry *hnswIndexEntry
	if err := rawConn.Raw(func(driverConn any) error {
		c := driverConn.(*conn)
		entry = c.db.hnsw.lookupForQuery("docs", "/embedding", hnsw.MetricCosine)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if entry == nil || entry.vvr1 == nil || entry.vvr1Dirty {
		t.Fatalf("expected clean entry.vvr1")
	}
	q := vecs[0]
	var sc vvr1EntryScratch
	dst := make([]hnsw.SearchResult, 0, 64)
	for range 5 {
		dst, err = entry.searchVVR1WithScratch(q, 10, 0, &sc, dst)
		if err != nil {
			t.Fatal(err)
		}
	}
	if allocs := testing.AllocsPerRun(200, func() {
		var sErr error
		dst, sErr = entry.searchVVR1WithScratch(q, 10, 0, &sc, dst)
		if sErr != nil {
			t.Fatal(sErr)
		}
	}); allocs != 0 {
		t.Fatalf("entry.searchVVR1WithScratch allocs/run = %.2f, want 0", allocs)
	}
}

func BenchmarkHNSWIndexVVR1VsF32(b *testing.B) {
	const (
		numVecs  = 1024
		dim      = 128
		clusters = 16
		topK     = 10
	)
	all := makeClusteredUnitVectors(numVecs+32, dim, clusters, 555)
	vecs := all[:numVecs]
	queries := all[numVecs:]

	for _, tc := range []struct {
		name    string
		quant   string
		keepF32 bool
	}{
		{"f32", "f32", false},
		{"vamana4_keepf32", "vamana4", true},
		{"vamana4_raw", "vamana4", false},
	} {
		b.Run(tc.name, func(b *testing.B) {
			path := filepath.Join(b.TempDir(), tc.name+".db")
			db, err := stdsql.Open("vibedb", path)
			if err != nil {
				b.Fatal(err)
			}
			db.SetMaxOpenConns(1)
			defer func() { _ = db.Close() }()
			if _, err := db.Exec(`CREATE EXTENSION vector`); err != nil {
				b.Fatal(err)
			}
			if _, err := db.Exec(`CREATE TABLE docs (id INTEGER PRIMARY KEY, category TEXT, embedding VECTOR(128))`); err != nil {
				b.Fatal(err)
			}
			insertVectorDataset(b, db, vecs, 8)
			ddl := fmt.Sprintf(`CREATE INDEX idx_b ON docs (embedding) USING hnsw WITH (m = 16, ef_construction = 64, quantization = '%s', metric = 'cosine', keep_float32 = %t)`, tc.quant, tc.keepF32)
			if _, err := db.Exec(ddl); err != nil {
				b.Fatal(err)
			}
			rawConn, err := db.Conn(context.Background())
			if err != nil {
				b.Fatal(err)
			}
			var entry *hnswIndexEntry
			if err := rawConn.Raw(func(driverConn any) error {
				c := driverConn.(*conn)
				entry = c.db.hnsw.lookupForQuery("docs", "/embedding", hnsw.MetricCosine)
				return nil
			}); err != nil {
				b.Fatal(err)
			}
			defer func() { _ = rawConn.Close() }()

			var recallSum float64
			dst := make([]hnsw.SearchResult, 0, 64)
			for i := range 32 {
				q := queries[i]
				truth := bruteForceTopK(vecs, q, hnsw.MetricCosine, topK, nil)
				if entry.vvr1 != nil {
					dst, err = entry.searchVVR1Into(q, topK, 0, dst[:0])
				} else {
					dst, err = entry.idx.SearchInto(q, topK, 0, dst[:0])
				}
				if err != nil {
					b.Fatal(err)
				}
				got := make([]int, len(dst))
				for j, r := range dst {
					got[j] = int(r.ID)
				}
				recallSum += computeRecall(got, truth)
			}
			b.ReportMetric(recallSum/32.0, "recall@10")
			if entry.vvr1 != nil {
				b.ReportMetric(float64(entry.vvr1.Bytes())/float64(numVecs), "vvr1B/vec")
			}
			if fi, err := os.Stat(entry.vhnswPath); err == nil {
				b.ReportMetric(float64(fi.Size())/float64(numVecs), "vhnswB/vec")
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				q := queries[i%len(queries)]
				if entry.vvr1 != nil {
					dst, err = entry.searchVVR1Into(q, topK, 0, dst[:0])
				} else {
					dst, err = entry.idx.SearchInto(q, topK, 0, dst[:0])
				}
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
