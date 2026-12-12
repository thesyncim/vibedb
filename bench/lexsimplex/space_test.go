package lexsimplex_test

import (
	"database/sql"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/bench/lexsimplex"
)

type diskBreakdown struct {
	TotalBytes   int64
	VJCBytes     int64
	JournalBytes int64
	TinBytes     int64
	OtherBytes   int64
	FileCount    int
}

func measureDirBytes(root string) (diskBreakdown, error) {
	var b diskBreakdown
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		sz := info.Size()
		b.TotalBytes += sz
		b.FileCount++
		name := d.Name()
		switch {
		case strings.HasSuffix(name, ".vjc"):
			b.VJCBytes += sz
		case strings.HasSuffix(name, ".rjournal"):
			b.JournalBytes += sz
		case strings.HasSuffix(name, ".tin") || strings.Contains(name, ".tin."):
			b.TinBytes += sz
		default:
			b.OtherBytes += sz
		}
		return nil
	})
	return b, err
}

func heapSnapshotBytes() (alloc, inuse, objs uint64) {
	runtime.GC()
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.HeapAlloc, m.HeapInuse, m.HeapObjects
}

func createSharedTempDir(pattern string) (string, error) {
	return os.MkdirTemp("", pattern)
}

func TestMain(m *testing.M) {
	code := m.Run()
	if benchEnv.rowDB != nil {
		_ = benchEnv.rowDB.Close()
	}
	if benchEnv.colDB != nil {
		_ = benchEnv.colDB.Close()
	}
	if benchEnv.tinDB != nil {
		_ = benchEnv.tinDB.Close()
	}
	if benchEnv.dir != "" {
		_ = os.RemoveAll(benchEnv.dir)
	}
	os.Exit(code)
}

// TestLexSimplexSpaceEfficiency measures exact on-disk bytes (.vjc, .rjournal,
// .tin, catalog/txn.vtm) and live Go heap across VibeDB Row (VCS1), Row+Indexes+TIN,
// Columnar (VCSB), and 1024-dim vector encoding options, comparing directly against
// LexSimplex's real PostgreSQL 16 (27.44 GiB, 687.8 MiB RAM) baseline.
func TestLexSimplexSpaceEfficiency(t *testing.T) {
	cfg := lexsimplex.SpaceScaleConfig()

	// === Profile A: VibeDB Row (VCS1) + Exact Indexes (NO TIN) ===
	dirRow := filepath.Join(t.TempDir(), "row_exact")
	if err := os.MkdirAll(dirRow, 0o755); err != nil {
		t.Fatal(err)
	}
	rowPath := filepath.Join(dirRow, "lex.vdb")
	beforeAlloc, _, _ := heapSnapshotBytes()
	tLoadStart := time.Now()
	rowDB, err := sql.Open("vibedb", rowPath)
	if err != nil {
		t.Fatal(err)
	}
	rowStats, err := lexsimplex.PopulateLexSimplexRowDB(rowDB, dirRow, cfg, false)
	if err != nil {
		_ = rowDB.Close()
		t.Fatalf("populate row no-tin: %v", err)
	}
	loadRowDur := time.Since(tLoadStart)
	afterRowLoadAlloc, afterRowLoadInuse, _ := heapSnapshotBytes()
	if err := rowDB.Close(); err != nil {
		t.Fatal(err)
	}
	diskRowExact, err := measureDirBytes(dirRow)
	if err != nil {
		t.Fatal(err)
	}

	// Measure cold reopen latency + resident heap on Row+Exact
	tReopen := time.Now()
	rowDB2, err := sql.Open("vibedb", rowPath)
	if err != nil {
		t.Fatal(err)
	}
	var chkID int64
	if err := rowDB2.QueryRow(`SELECT id FROM article_versions WHERE id = 1`).Scan(&chkID); err != nil {
		_ = rowDB2.Close()
		t.Fatal(err)
	}
	reopenRowDur := time.Since(tReopen)
	reopenRowAlloc, reopenRowInuse, _ := heapSnapshotBytes()
	_ = rowDB2.Close()

	// === Profile B: VibeDB Row (VCS1) + Exact Indexes + TIN FTS Sidecars ===
	dirTin := filepath.Join(t.TempDir(), "row_tin")
	if err := os.MkdirAll(dirTin, 0o755); err != nil {
		t.Fatal(err)
	}
	tinPath := filepath.Join(dirTin, "lex.vdb")
	tinDB, err := sql.Open("vibedb", tinPath)
	if err != nil {
		t.Fatal(err)
	}
	tinStats, err := lexsimplex.PopulateLexSimplexRowDB(tinDB, dirTin, cfg, true)
	if err != nil {
		_ = tinDB.Close()
		t.Fatalf("populate row+tin: %v", err)
	}
	// Trigger all 4 TIN sidecar builds & flush cleanly on close.
	for _, warm := range []string{
		`SELECT id FROM article_versions WHERE body ==> 'contrato promessa' ORDER BY SCORE() DESC LIMIT 5`,
		`SELECT id FROM court_decisions WHERE summary ==> 'despedimento justa causa' ORDER BY SCORE() DESC LIMIT 5`,
		`SELECT id FROM court_decisions WHERE full_text ==> 'despedimento justa causa' ORDER BY SCORE() DESC LIMIT 5`,
		`SELECT id FROM doctrine_citations WHERE verbatim_quote ==> 'obrigacoes contrato' ORDER BY SCORE() DESC LIMIT 5`,
	} {
		rows, qErr := tinDB.Query(warm)
		if qErr != nil {
			_ = tinDB.Close()
			t.Fatalf("warm tin %q: %v", warm, qErr)
		}
		for rows.Next() {
		}
		_ = rows.Close()
	}
	if err := tinDB.Close(); err != nil {
		t.Fatal(err)
	}
	diskRowTin, err := measureDirBytes(dirTin)
	if err != nil {
		t.Fatal(err)
	}

	// Measure cold reopen + warm TIN query heap
	tReopenTin := time.Now()
	tinDB2, err := sql.Open("vibedb", tinPath)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := tinDB2.Query(`SELECT id, SCORE() FROM article_versions WHERE body ==> 'contrato AND promessa' ORDER BY SCORE() DESC LIMIT 20`)
	if err != nil {
		_ = tinDB2.Close()
		t.Fatal(err)
	}
	for rows.Next() {
	}
	_ = rows.Close()
	reopenTinDur := time.Since(tReopenTin)
	reopenTinAlloc, reopenTinInuse, _ := heapSnapshotBytes()
	_ = tinDB2.Close()

	// === Profile C: VibeDB Columnar (USING columnar / VCSB) ===
	dirCol := filepath.Join(t.TempDir(), "columnar")
	if err := os.MkdirAll(dirCol, 0o755); err != nil {
		t.Fatal(err)
	}
	colPath := filepath.Join(dirCol, "lex_col.vdb")
	colDB, err := sql.Open("vibedb", colPath)
	if err != nil {
		t.Fatal(err)
	}
	colLogical, err := lexsimplex.PopulateLexSimplexColumnarTables(colDB, cfg)
	if err != nil {
		_ = colDB.Close()
		t.Fatalf("populate columnar: %v", err)
	}
	if err := colDB.Close(); err != nil {
		t.Fatal(err)
	}
	diskCol, err := measureDirBytes(dirCol)
	if err != nil {
		t.Fatal(err)
	}

	// === Profile D: 1024-dim Embedding Vector Storage Audit (1,000 vectors) ===
	// Measures exact on-disk cost of storing 1024-dim float32 vectors in VibeDB
	// as JSON float arrays vs packed base64 binary strings (vs PG16 pgvector binary + HNSW).
	const vecN = 1000
	dirVecJSON := filepath.Join(t.TempDir(), "vec_json")
	dirVecB64 := filepath.Join(t.TempDir(), "vec_b64")
	_ = os.MkdirAll(dirVecJSON, 0o755)
	_ = os.MkdirAll(dirVecB64, 0o755)

	vJSONDB, err := sql.Open("vibedb", filepath.Join(dirVecJSON, "v.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := vJSONDB.Exec(`CREATE TABLE vec_json (id BIGINT PRIMARY KEY, embedding JSONB NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	var jsonVecRows []string
	for i := 1; i <= vecN; i++ {
		jsonVecRows = append(jsonVecRows, fmt.Sprintf("(%d,'%s')", i, lexsimplex.SyntheticVectorJSON(int64(i), 1024)))
	}
	for i := 0; i < len(jsonVecRows); i += 10 {
		end := min(i+10, len(jsonVecRows))
		if _, err := vJSONDB.Exec(`INSERT INTO vec_json (id, embedding) VALUES ` + strings.Join(jsonVecRows[i:end], ",")); err != nil {
			t.Fatal(err)
		}
	}
	_ = vJSONDB.Close()
	diskVecJSON, _ := measureDirBytes(dirVecJSON)

	vB64DB, err := sql.Open("vibedb", filepath.Join(dirVecB64, "v.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := vB64DB.Exec(`CREATE TABLE vec_b64 (id BIGINT PRIMARY KEY, embedding TEXT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	var b64VecRows []string
	for i := 1; i <= vecN; i++ {
		b64VecRows = append(b64VecRows, fmt.Sprintf("(%d,'%s')", i, lexsimplex.SyntheticVectorBase64(int64(i), 1024)))
	}
	for i := 0; i < len(b64VecRows); i += 16 {
		end := min(i+16, len(b64VecRows))
		if _, err := vB64DB.Exec(`INSERT INTO vec_b64 (id, embedding) VALUES ` + strings.Join(b64VecRows[i:end], ",")); err != nil {
			t.Fatal(err)
		}
	}
	_ = vB64DB.Close()
	diskVecB64, _ := measureDirBytes(dirVecB64)

	// === Per-table exact VibeDB disk size breakdown (measured individually for exact bytes/row!) ===
	type tableSpaceRow struct {
		Name         string
		Rows         int
		LogicalBytes int64
		VibeBytes    int64
		VibeTinBytes int64
		PGBytesPerR  float64
	}
	pgByName := map[string]lexsimplex.LivePG16TableStats{}
	for _, s := range lexsimplex.LivePG16Baseline {
		pgByName[s.Table] = s
	}

	// Measure per-table exact disk footprint by walking dirTin's individual collection files
	// AND computing per-table isolated measurements for the 3 largest tables (court_decisions, article_versions, diplomas)
	// plus columnar article_versions_col!
	var colLogicalTotal int64
	for _, v := range colLogical {
		colLogicalTotal += v
	}

	// Measure per-table exact disk size using the captured <64-hex> storage stems.
	measureSingleTable := func(name string, rows int, logical int64, vjcAndTinDir string) tableSpaceRow {
		var pgBPR float64
		if pg, ok := pgByName[name]; ok && pg.Rows > 0 {
			pgBPR = float64(pg.TotalBytes) / float64(pg.Rows)
		}
		stem := tinStats.StorageIDByTable[name]
		var vBytes, tinBytes int64
		if stem != "" {
			_ = filepath.WalkDir(vjcAndTinDir, func(path string, d fs.DirEntry, err error) error {
				if err != nil || d.IsDir() {
					return nil
				}
				base := d.Name()
				if !strings.HasPrefix(base, stem+".") {
					return nil
				}
				if info, iErr := d.Info(); iErr == nil {
					switch {
					case strings.HasSuffix(base, ".vjc"):
						vBytes += info.Size()
					case strings.Contains(base, ".tin"):
						tinBytes += info.Size()
					}
				}
				return nil
			})
		}
		return tableSpaceRow{
			Name:         name,
			Rows:         rows,
			LogicalBytes: logical,
			VibeBytes:    vBytes,
			VibeTinBytes: tinBytes,
			PGBytesPerR:  pgBPR,
		}
	}

	var sb strings.Builder
	sb.WriteString("\n=== LEXSIMPLEX SPACE EFFICIENCY AUDIT (VIBEDB vs LIVE PG16) ===\n")
	fmt.Fprintf(&sb, "Synthetic full-width corpus: %d total rows, %.2f MiB raw logical payload\n",
		rowStats.TotalRows, float64(rowStats.TotalLogicalBytes)/(1024*1024))
	fmt.Fprintf(&sb, "Load time (Row+Exact): %v | Cold reopen (Row+Exact): %v | Cold reopen + 1st TIN FTS query: %v\n",
		loadRowDur.Round(time.Millisecond), reopenRowDur.Round(time.Millisecond), reopenTinDur.Round(time.Millisecond))
	fmt.Fprintf(&sb, "Go Heap delta: baseline=%.2f MiB | after load=%.2f MiB (inuse %.2f MiB) | reopened Row=%.2f MiB (inuse %.2f MiB) | reopened Row+TIN=%.2f MiB (inuse %.2f MiB)\n\n",
		float64(beforeAlloc)/(1024*1024),
		float64(afterRowLoadAlloc)/(1024*1024), float64(afterRowLoadInuse)/(1024*1024),
		float64(reopenRowAlloc)/(1024*1024), float64(reopenRowInuse)/(1024*1024),
		float64(reopenTinAlloc)/(1024*1024), float64(reopenTinInuse)/(1024*1024),
	)

	fmt.Fprintf(&sb, "| %-34s | %10s | %10s | %10s | %10s | %10s | %7s |\n",
		"VibeDB Profile", "Logical", "Total Disk", ".vjc", ".rjournal", ".tin", "Amp(x)")
	sb.WriteString("|" + strings.Repeat("-", 36) + "|" + strings.Repeat("-", 12) + "|" + strings.Repeat("-", 12) + "|" + strings.Repeat("-", 12) + "|" + strings.Repeat("-", 12) + "|" + strings.Repeat("-", 12) + "|" + strings.Repeat("-", 9) + "|\n")
	printRow := func(label string, logical int64, d diskBreakdown) {
		amp := 0.0
		if logical > 0 {
			amp = float64(d.TotalBytes) / float64(logical)
		}
		fmt.Fprintf(&sb, "| %-34s | %7.2f MB | %7.2f MB | %7.2f MB | %7.2f MB | %7.2f MB | %6.2fx |\n",
			label,
			float64(logical)/(1024*1024),
			float64(d.TotalBytes)/(1024*1024),
			float64(d.VJCBytes)/(1024*1024),
			float64(d.JournalBytes)/(1024*1024),
			float64(d.TinBytes)/(1024*1024),
			amp,
		)
	}
	printRow("Row (VCS1) + Exact Indexes", rowStats.TotalLogicalBytes, diskRowExact)
	printRow("Row (VCS1) + Exact + TIN FTS", rowStats.TotalLogicalBytes, diskRowTin)
	printRow("Columnar (VCSB) Analytics (3 tbls)", colLogicalTotal, diskCol)
	printRow("1024-dim Vectors (1k JSON array)", int64(vecN*4096), diskVecJSON)
	printRow("1024-dim Vectors (1k Base64 f32)", int64(vecN*4096), diskVecB64)

	// Per-table filename check + exact per-table breakdown
	sb.WriteString("\n--- Collection Files in Row+Exact+TIN Directory ---\n")
	_ = filepath.WalkDir(dirTin, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if info, iErr := d.Info(); iErr == nil && info.Size() >= 32*1024 {
			fmt.Fprintf(&sb, "  %-42s %8.2f MiB\n", d.Name(), float64(info.Size())/(1024*1024))
		}
		return nil
	})

	sb.WriteString("\n--- Per-Table Bytes/Row & Full-Scale Projection: VibeDB (.vjc + .tin) vs Live PG16 (27.44 GiB actual) ---\n")
	fmt.Fprintf(&sb, "| %-28s | %8s | %11s | %11s | %11s | %10s | %10s |\n",
		"Table", "PG Rows", "PG B/row", "Vibe .vjc/r", "Vibe+TIN/r", "PG Total", "Vibe Proj")
	sb.WriteString("|" + strings.Repeat("-", 30) + "|" + strings.Repeat("-", 10) + "|" + strings.Repeat("-", 13) + "|" + strings.Repeat("-", 13) + "|" + strings.Repeat("-", 13) + "|" + strings.Repeat("-", 12) + "|" + strings.Repeat("-", 12) + "|\n")
	var totalPGBytes, totalVibeProjBytes int64
	for _, tbl := range []string{
		"court_decisions", "article_versions", "diplomas", "doctrine_citations",
		"decision_citations", "decision_precedence_metrics", "legal_edges",
		"diploma_temporal_state", "article_correlation_edges", "article_authority_stats",
		"article_revocation_graph",
	} {
		r := measureSingleTable(tbl, rowStats.RowsByTable[tbl], rowStats.LogicalBytesByTable[tbl], dirTin)
		if r.Rows == 0 {
			continue
		}
		pg := pgByName[tbl]
		vBPR := float64(r.VibeBytes) / float64(r.Rows)
		vtBPR := float64(r.VibeBytes+r.VibeTinBytes) / float64(r.Rows)
		projBytes := int64(vtBPR * float64(pg.Rows))
		totalPGBytes += pg.TotalBytes
		totalVibeProjBytes += projBytes
		fmt.Fprintf(&sb, "| %-28s | %8d | %9.0f B | %9.0f B | %9.0f B | %7.2f GB | %7.2f GB |\n",
			tbl, pg.Rows, r.PGBytesPerR, vBPR, vtBPR,
			float64(pg.TotalBytes)/(1024*1024*1024),
			float64(projBytes)/(1024*1024*1024))
	}
	fmt.Fprintf(&sb, "| %-28s | %8s | %11s | %11s | %11s | %7.2f GB | %7.2f GB |\n",
		"SUBTOTAL (11 tables, no vec)", "", "", "", "",
		float64(totalPGBytes)/(1024*1024*1024),
		float64(totalVibeProjBytes)/(1024*1024*1024))
	// Add 730k 1024-dim vectors (495,600 decisions + 234,639 articles) to VibeDB projection for apples-to-apples total!
	const totalVecs = 495_600 + 234_639
	vecJSONProj := int64(totalVecs) * (diskVecJSON.VJCBytes / vecN)
	vecB64Proj := int64(totalVecs) * (diskVecB64.VJCBytes / vecN)
	fmt.Fprintf(&sb, "Projected Full LexSimplex on VibeDB (11 core tables + 730k vectors, NO HNSW index):\n")
	fmt.Fprintf(&sb, "  With JSON float arrays: %.2f GiB (tables+TIN %.2f GiB + vectors %.2f GiB)\n",
		float64(totalVibeProjBytes+vecJSONProj)/(1024*1024*1024),
		float64(totalVibeProjBytes)/(1024*1024*1024),
		float64(vecJSONProj)/(1024*1024*1024))
	fmt.Fprintf(&sb, "  With Base64 f32 strings: %.2f GiB (tables+TIN %.2f GiB + vectors %.2f GiB)\n",
		float64(totalVibeProjBytes+vecB64Proj)/(1024*1024*1024),
		float64(totalVibeProjBytes)/(1024*1024*1024),
		float64(vecB64Proj)/(1024*1024*1024))
	fmt.Fprintf(&sb, "  Live PG16 Actual (all 35 tables + TOAST LZ4/pglz + GIN + GiST + 5.59 GiB HNSW): 27.44 GiB\n")

	fmt.Fprintf(&sb, "\nVector Storage Comparison (per 1024-dim float32 vector):\n")
	fmt.Fprintf(&sb, "  Raw IEEE-754 float32:             4,096 B/vec\n")
	fmt.Fprintf(&sb, "  PG16 pgvector TOAST + HNSW idx:  ~12,289 B/vec (4,100B column + ~8,189B HNSW index on 495.6k decisions)\n")
	fmt.Fprintf(&sb, "  VibeDB JSON float array (no idx): %d B/vec (%.2fx raw; uncompressed JSON overflow pages)\n",
		diskVecJSON.TotalBytes/vecN, float64(diskVecJSON.TotalBytes)/float64(vecN*4096))
	fmt.Fprintf(&sb, "  VibeDB Base64 f32 string (no idx):%d B/vec (%.2fx raw; uncompressed overflow pages)\n",
		diskVecB64.TotalBytes/vecN, float64(diskVecB64.TotalBytes)/float64(vecN*4096))

	t.Log(sb.String())

	if diskRowExact.TotalBytes <= 0 || diskRowTin.TinBytes <= 0 || diskCol.TotalBytes <= 0 {
		t.Fatalf("unexpected zero disk measurements: row=%+v tin=%+v col=%+v", diskRowExact, diskRowTin, diskCol)
	}
}
