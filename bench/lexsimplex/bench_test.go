package lexsimplex_test

import (
	"database/sql"
	"fmt"
	"path/filepath"
	"sync"
	"testing"

	vibedb "github.com/thesyncim/vibedb/documents"
	"github.com/thesyncim/vibedb/bench/lexsimplex"
)

type sharedBenchEnv struct {
	once    sync.Once
	err     error
	dir     string
	rowDB   *sql.DB
	colDB   *sql.DB
	tinDB   *vibedb.Database
	tinColl *vibedb.Collection
	stats   *lexsimplex.CorpusStats
}

var benchEnv sharedBenchEnv

func getBenchEnv(b *testing.B) *sharedBenchEnv {
	b.Helper()
	benchEnv.once.Do(func() {
		dir, err := makeTempBenchDir()
		if err != nil {
			benchEnv.err = err
			return
		}
		benchEnv.dir = dir
		cfg := lexsimplex.BenchScaleConfig()

		// 1. Row + Exact Indexes + TIN FTS SQL database
		rowPath := filepath.Join(dir, "lexsimplex_row.vdb")
		rowDB, err := sql.Open("vibedb", rowPath)
		if err != nil {
			benchEnv.err = fmt.Errorf("open row db: %w", err)
			return
		}
		rowDB.SetMaxOpenConns(1)
		stats, err := lexsimplex.PopulateLexSimplexRowDB(rowDB, "", cfg, true)
		if err != nil {
			_ = rowDB.Close()
			benchEnv.err = fmt.Errorf("populate row db: %w", err)
			return
		}
		// Warm TIN sidecars once so benchmarks measure steady-state sealed search latency.
		for _, warmSQL := range []string{
			`SELECT id FROM article_versions WHERE body ==> 'contrato promessa' ORDER BY SCORE() DESC LIMIT 5`,
			`SELECT id FROM court_decisions WHERE summary ==> 'despedimento justa causa' ORDER BY SCORE() DESC LIMIT 5`,
			`SELECT id FROM court_decisions WHERE full_text ==> 'despedimento justa causa' ORDER BY SCORE() DESC LIMIT 5`,
			`SELECT id FROM doctrine_citations WHERE verbatim_quote ==> 'obrigacoes contrato' ORDER BY SCORE() DESC LIMIT 5`,
		} {
			rows, qErr := rowDB.Query(warmSQL)
			if qErr != nil {
				_ = rowDB.Close()
				benchEnv.err = fmt.Errorf("warm tin %q: %w", warmSQL, qErr)
				return
			}
			for rows.Next() {
			}
			_ = rows.Close()
		}
		// Close and reopen rowDB so durable `.tin` sidecars are persisted and served zero-scan!
		if err := rowDB.Close(); err != nil {
			benchEnv.err = err
			return
		}
		rowDB, err = sql.Open("vibedb", rowPath)
		if err != nil {
			benchEnv.err = err
			return
		}
		rowDB.SetMaxOpenConns(1)
		benchEnv.rowDB = rowDB
		benchEnv.stats = stats

		// 2. Columnar (USING columnar / VCSB) analytical database
		colPath := filepath.Join(dir, "lexsimplex_col.vdb")
		colDB, err := sql.Open("vibedb", colPath)
		if err != nil {
			benchEnv.err = fmt.Errorf("open col db: %w", err)
			return
		}
		colDB.SetMaxOpenConns(1)
		if _, err := lexsimplex.PopulateLexSimplexColumnarTables(colDB, cfg); err != nil {
			_ = colDB.Close()
			benchEnv.err = fmt.Errorf("populate col db: %w", err)
			return
		}
		benchEnv.colDB = colDB

		// 3. Native VibeDB facade collection with TinIndex for zero-overhead BM25 comparison
		nativePath := filepath.Join(dir, "lexsimplex_native.vdb")
		ndb, err := vibedb.Open(nativePath, vibedb.WithDurability(vibedb.Durable))
		if err != nil {
			benchEnv.err = fmt.Errorf("open native db: %w", err)
			return
		}
		coll := ndb.Collection("articles")
		if err := coll.CreateTinIndex("body_tin", "/body"); err != nil {
			_ = ndb.Close()
			benchEnv.err = fmt.Errorf("create native tin: %w", err)
			return
		}
		// Mirror the exact 4,000 synthetic article rows into the native collection.
		rows, err := rowDB.Query(`SELECT id, body FROM article_versions`)
		if err != nil {
			_ = ndb.Close()
			benchEnv.err = err
			return
		}
		type artPair struct {
			id   int64
			body string
		}
		var batch []artPair
		for rows.Next() {
			var p artPair
			if sErr := rows.Scan(&p.id, &p.body); sErr == nil {
				batch = append(batch, p)
			}
		}
		_ = rows.Close()
		for i := 0; i < len(batch); i += 64 {
			end := min(i+64, len(batch))
			if err := ndb.Update(func(tx *vibedb.Tx) error {
				txColl := tx.Collection("articles")
				for _, p := range batch[i:end] {
					key := fmt.Sprintf("art_%06d", p.id)
					doc := fmt.Appendf(nil, `{"id":%d,"body":%q}`, p.id, p.body)
					if _, pErr := txColl.Put(key, doc); pErr != nil {
						return pErr
					}
				}
				return nil
			}); err != nil {
				_ = ndb.Close()
				benchEnv.err = fmt.Errorf("populate native tin: %w", err)
				return
			}
		}
		if err := coll.Flush(); err != nil {
			_ = ndb.Close()
			benchEnv.err = err
			return
		}
		// Warm native TIN sidecar & reopen so sealed reader serves zero-scan.
		if _, err := coll.TinSearch("/body", "contrato promessa sinal", 20); err != nil {
			_ = ndb.Close()
			benchEnv.err = err
			return
		}
		if err := ndb.Close(); err != nil {
			benchEnv.err = err
			return
		}
		ndb, err = vibedb.Open(nativePath, vibedb.WithDurability(vibedb.Durable))
		if err != nil {
			benchEnv.err = err
			return
		}
		benchEnv.tinDB = ndb
		benchEnv.tinColl = ndb.Collection("articles")
	})
	if benchEnv.err != nil {
		b.Fatalf("bench env init: %v", benchEnv.err)
	}
	return &benchEnv
}

func makeTempBenchDir() (string, error) {
	return createSharedTempDir("vibedb-lexsimplex-bench-*")
}

func reportQPS(b *testing.B) {
	sec := b.Elapsed().Seconds()
	if sec > 0 {
		b.ReportMetric(float64(b.N)/sec, "qps")
	}
}

// === 1. POINT & INDEXED LOOKUPS ===

func BenchmarkLexSimplex_PointPK_ArticleVersion(b *testing.B) {
	env := getBenchEnv(b)
	stmt, err := env.rowDB.Prepare(`SELECT id, diploma_id, article_key, article_label, status, left(body, 200) FROM article_versions WHERE id = ?`)
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Close()

	var id, dipID int64
	var key, lbl, status, excerpt string
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		targetID := int64(1 + (i % 4000))
		if err := stmt.QueryRow(targetID).Scan(&id, &dipID, &key, &lbl, &status, &excerpt); err != nil {
			b.Fatal(err)
		}
	}
	reportQPS(b)
}

func BenchmarkLexSimplex_GetArticle_DirectJoin(b *testing.B) {
	env := getBenchEnv(b)
	stmt, err := env.rowDB.Prepare(`
		SELECT d.short_code, d.official_ref, d.title, d.eli, a.article_key, a.article_label, a.status, left(a.body, 200)
		FROM diplomas d
		JOIN article_versions a ON a.diploma_id = d.id
		WHERE d.short_code_upper = ?
		  AND a.article_key = ?
		  AND a.valid_to IS NULL
		LIMIT 1
	`)
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Close()

	var code, ref, title, eli, aKey, aLbl, status, body string
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := stmt.QueryRow("CC", "art_442").Scan(&code, &ref, &title, &eli, &aKey, &aLbl, &status, &body); err != nil {
			b.Fatal(err)
		}
	}
	reportQPS(b)
}

func BenchmarkLexSimplex_GetArticle_TwoStepIndexed(b *testing.B) {
	env := getBenchEnv(b)
	// Two-step indexed lookup bypasses VibeDB's 64 MiB join materialization limit
	// (which currently rejects `diplomas JOIN article_versions` — tested in TestLexSimplexJoinAndPlanAudit).
	dipStmt, err := env.rowDB.Prepare(`SELECT id, short_code, official_ref, title, eli FROM diplomas WHERE short_code_upper = ? LIMIT 1`)
	if err != nil {
		b.Fatal(err)
	}
	defer dipStmt.Close()
	artStmt, err := env.rowDB.Prepare(`
		SELECT article_key, article_label, status, left(body, 200)
		FROM article_versions
		WHERE diploma_id = ? AND article_key = ? AND valid_to IS NULL
		LIMIT 1
	`)
	if err != nil {
		b.Fatal(err)
	}
	defer artStmt.Close()

	var dipID int64
	var code, ref, title, eli, aKey, aLbl, status, body string
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := dipStmt.QueryRow("CC").Scan(&dipID, &code, &ref, &title, &eli); err != nil {
			b.Fatal(err)
		}
		if err := artStmt.QueryRow(dipID, "art_442").Scan(&aKey, &aLbl, &status, &body); err != nil {
			b.Fatal(err)
		}
	}
	reportQPS(b)
}

func BenchmarkLexSimplex_GetArticle_AsOfDate_TwoStepIndexed(b *testing.B) {
	env := getBenchEnv(b)
	dipStmt, err := env.rowDB.Prepare(`SELECT id, short_code FROM diplomas WHERE short_code_upper = ? LIMIT 1`)
	if err != nil {
		b.Fatal(err)
	}
	defer dipStmt.Close()
	artStmt, err := env.rowDB.Prepare(`
		SELECT article_key, status, valid_from, left(body, 200)
		FROM article_versions
		WHERE diploma_id = ?
		  AND article_key = ?
		  AND valid_from <= ?
		  AND (valid_to IS NULL OR valid_to > ?)
		ORDER BY valid_from DESC
		LIMIT 1
	`)
	if err != nil {
		b.Fatal(err)
	}
	defer artStmt.Close()

	var dipID int64
	var code, aKey, status, vf, body string
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := dipStmt.QueryRow("CC").Scan(&dipID, &code); err != nil {
			b.Fatal(err)
		}
		if err := artStmt.QueryRow(dipID, "art_442", "2018-06-15", "2018-06-15").Scan(&aKey, &status, &vf, &body); err != nil {
			b.Fatal(err)
		}
	}
	reportQPS(b)
}

func BenchmarkLexSimplex_LookupDiplomaTemporalState(b *testing.B) {
	env := getBenchEnv(b)
	stmt, err := env.rowDB.Prepare(`
		SELECT dts.vigencia_status, COALESCE(dts.superseded_by_ref, ''), COALESCE(dts.superseded_effective_date, ''), COALESCE(df.short_code, '')
		FROM diploma_temporal_state dts
		LEFT JOIN diplomas df ON df.id = dts.final_successor_diploma_id
		WHERE dts.canonical_ref = ?
		ORDER BY dts.effective_precedence DESC
		LIMIT 1
	`)
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Close()

	var vig, supRef, supDt, code string
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := stmt.QueryRow(env.stats.HotCanonicalRef).Scan(&vig, &supRef, &supDt, &code); err != nil {
			b.Fatal(err)
		}
	}
	reportQPS(b)
}

func BenchmarkLexSimplex_GetDecisionByProcess(b *testing.B) {
	env := getBenchEnv(b)
	stmt, err := env.rowDB.Prepare(`
		SELECT process_number, court, decision_date, is_auj, left(summary, 200)
		FROM court_decisions
		WHERE proc_upper = ?
		LIMIT 1
	`)
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Close()

	var proc, court, dt, summary string
	var isAUJ bool
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := stmt.QueryRow(env.stats.HotProcessNumber).Scan(&proc, &court, &dt, &isAUJ, &summary); err != nil {
			b.Fatal(err)
		}
	}
	reportQPS(b)
}

func BenchmarkLexSimplex_Shepardize_PrecomputedDPM(b *testing.B) {
	env := getBenchEnv(b)
	stmt, err := env.rowDB.Prepare(`
		SELECT proc_upper, court_rank, cited_by_count, stj_cited_by_count, precedence_score, has_superseded_law
		FROM decision_precedence_metrics
		WHERE proc_upper = ?
		LIMIT 1
	`)
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Close()

	var proc string
	var rank, cites, stj int
	var score float64
	var stale bool
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := stmt.QueryRow(env.stats.HotProcessNumber).Scan(&proc, &rank, &cites, &stj, &score, &stale); err != nil {
			b.Fatal(err)
		}
	}
	reportQPS(b)
}

func BenchmarkLexSimplex_OfficialTable_Lookup(b *testing.B) {
	env := getBenchEnv(b)
	stmt, err := env.rowDB.Prepare(`
		SELECT table_code, year, period, key_label, value_json
		FROM official_legal_tables
		WHERE table_code = ?
		ORDER BY year DESC, key_label ASC
		LIMIT 25
	`)
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Close()

	var tc, per, lbl, val string
	var yr int
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := stmt.Query("IMT_HABITACAO_PROPRIA")
		if err != nil {
			b.Fatal(err)
		}
		cnt := 0
		for rows.Next() {
			if err := rows.Scan(&tc, &yr, &per, &lbl, &val); err != nil {
				_ = rows.Close()
				b.Fatal(err)
			}
			cnt++
		}
		_ = rows.Close()
		if cnt == 0 {
			b.Fatal("expected official table rows")
		}
	}
	reportQPS(b)
}

func BenchmarkLexSimplex_AuthSession_Join(b *testing.B) {
	env := getBenchEnv(b)
	stmt, err := env.rowDB.Prepare(`
		SELECT u.id, u.email, u.role, w.id, w.name, w.plan
		FROM user_sessions s
		JOIN users u ON u.id = s.user_id
		JOIN workspaces w ON w.id = s.workspace_id
		WHERE s.token_hash = ?
		LIMIT 1
	`)
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Close()

	var uid, email, role, wid, wname, plan string
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := stmt.QueryRow(env.stats.HotSessionToken).Scan(&uid, &email, &role, &wid, &wname, &plan); err != nil {
			b.Fatal(err)
		}
	}
	reportQPS(b)
}

// === 2. GRAPH & MULTI-TABLE JOINS ===

func BenchmarkLexSimplex_DecisionCitedBy_DirectJoin(b *testing.B) {
	env := getBenchEnv(b)
	stmt, err := env.rowDB.Prepare(`
		SELECT d.process_number, d.court, d.decision_date, d.is_auj
		FROM decision_citations c
		JOIN court_decisions d ON d.proc_upper = c.citing_proc
		WHERE c.cited_proc = ?
		LIMIT 10
	`)
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Close()

	var proc, court, dt string
	var isAUJ bool
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := stmt.Query(env.stats.HotProcessNumber)
		if err != nil {
			b.Fatal(err)
		}
		cnt := 0
		for rows.Next() {
			if err := rows.Scan(&proc, &court, &dt, &isAUJ); err != nil {
				_ = rows.Close()
				b.Fatal(err)
			}
			cnt++
		}
		_ = rows.Close()
		if cnt == 0 {
			b.Fatal("expected citing decisions")
		}
	}
	reportQPS(b)
}

func BenchmarkLexSimplex_DecisionCitedBy_TwoStepIndexed(b *testing.B) {
	env := getBenchEnv(b)
	// Two-step indexed lookup bypasses VibeDB's 64 MiB join materialization cap on `court_decisions`.
	edgeStmt, err := env.rowDB.Prepare(`SELECT citing_proc FROM decision_citations WHERE cited_proc = ? LIMIT 10`)
	if err != nil {
		b.Fatal(err)
	}
	defer edgeStmt.Close()
	decStmt, err := env.rowDB.Prepare(`SELECT process_number, court, decision_date, is_auj FROM court_decisions WHERE proc_upper = ? LIMIT 1`)
	if err != nil {
		b.Fatal(err)
	}
	defer decStmt.Close()

	var citingProcs [10]string
	var proc, court, dt string
	var isAUJ bool
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := edgeStmt.Query(env.stats.HotProcessNumber)
		if err != nil {
			b.Fatal(err)
		}
		n := 0
		for rows.Next() && n < len(citingProcs) {
			if err := rows.Scan(&citingProcs[n]); err != nil {
				_ = rows.Close()
				b.Fatal(err)
			}
			n++
		}
		_ = rows.Close()
		if n == 0 {
			b.Fatal("expected citing processes")
		}
		for j := 0; j < n; j++ {
			if err := decStmt.QueryRow(citingProcs[j]).Scan(&proc, &court, &dt, &isAUJ); err != nil {
				b.Fatal(err)
			}
		}
	}
	reportQPS(b)
}

func BenchmarkLexSimplex_FetchRevocationCompanions(b *testing.B) {
	env := getBenchEnv(b)
	stmt, err := env.rowDB.Prepare(`
		SELECT g.target_canonical_ref, g.target_article_key, g.revoking_official_ref, d.short_code, a.article_key, a.article_label
		FROM article_revocation_graph g
		JOIN diplomas d ON d.id = g.revoking_diploma_id
		JOIN article_versions a ON a.diploma_id = g.revoking_diploma_id
		WHERE g.target_canonical_ref = ?
		  AND a.valid_to IS NULL
		  AND a.status = 'em_vigor'
		  AND (a.article_key = g.revoking_article_key OR a.article_key = g.entry_force_article_key)
		ORDER BY g.effective_date DESC
		LIMIT 6
	`)
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Close()

	var canon, tgtArt, revRef, code, aKey, aLbl string
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := stmt.Query(env.stats.HotCanonicalRef)
		if err != nil {
			b.Fatal(err)
		}
		cnt := 0
		for rows.Next() {
			if err := rows.Scan(&canon, &tgtArt, &revRef, &code, &aKey, &aLbl); err != nil {
				_ = rows.Close()
				b.Fatal(err)
			}
			cnt++
		}
		_ = rows.Close()
		if cnt == 0 {
			b.Fatal("expected revocation companion articles")
		}
	}
	reportQPS(b)
}

func BenchmarkLexSimplex_ExpandCorrelatedArticles(b *testing.B) {
	env := getBenchEnv(b)
	stmt, err := env.rowDB.Prepare(`
		SELECT e.src_ref, e.dst_ref, e.co_cite_count, e.cond_prob, e.pmi_score
		FROM article_correlation_edges e
		WHERE e.src_ref IN (?, ?)
		  AND e.correlation_rank <= 6
		  AND e.pmi_score >= 3.0
		  AND e.cond_prob >= 0.16
		ORDER BY e.pmi_score DESC, e.stj_co_cite_count DESC
		LIMIT 12
	`)
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Close()

	var src, dst string
	var co int
	var cp, pmi float64
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := stmt.Query("CC:ART_1097", "CT:ART_387")
		if err != nil {
			b.Fatal(err)
		}
		cnt := 0
		for rows.Next() {
			if err := rows.Scan(&src, &dst, &co, &cp, &pmi); err != nil {
				_ = rows.Close()
				b.Fatal(err)
			}
			cnt++
		}
		_ = rows.Close()
		if cnt == 0 {
			b.Fatal("expected correlated companion articles")
		}
	}
	reportQPS(b)
}

func BenchmarkLexSimplex_LegalEdges_DiplomaTargetPrefix2of3(b *testing.B) {
	env := getBenchEnv(b)
	stmt, err := env.rowDB.Prepare(`
		SELECT relation, source_type, source_id, effective_date
		FROM legal_edges
		WHERE target_type = 'diploma' AND target_id = ?
		ORDER BY effective_date DESC
		LIMIT 20
	`)
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Close()

	var rel, st, dt string
	var sid int64
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := stmt.Query(int64(1 + (i % 50)))
		if err != nil {
			b.Fatal(err)
		}
		for rows.Next() {
			if err := rows.Scan(&rel, &st, &sid, &dt); err != nil {
				_ = rows.Close()
				b.Fatal(err)
			}
		}
		_ = rows.Close()
	}
	reportQPS(b)
}

func BenchmarkLexSimplex_LegalEdges_DiplomaTargetExact3of3(b *testing.B) {
	env := getBenchEnv(b)
	stmt, err := env.rowDB.Prepare(`
		SELECT relation, source_type, source_id, effective_date
		FROM legal_edges
		WHERE target_type = 'diploma' AND target_id = ? AND relation = 'ALTERA'
		ORDER BY effective_date DESC
		LIMIT 20
	`)
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Close()

	var rel, st, dt string
	var sid int64
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := stmt.Query(int64(1 + (i % 50)))
		if err != nil {
			b.Fatal(err)
		}
		for rows.Next() {
			if err := rows.Scan(&rel, &st, &sid, &dt); err != nil {
				_ = rows.Close()
				b.Fatal(err)
			}
		}
		_ = rows.Close()
	}
	reportQPS(b)
}

// === 3. FULL-TEXT SEARCH (VibeDB TIN BM25 + SIMD Block-Max WAND) ===

func BenchmarkLexSimplex_ArticleFTS_TIN_SQL_Top20(b *testing.B) {
	env := getBenchEnv(b)
	stmt, err := env.rowDB.Prepare(`
		SELECT id, diploma_id, article_key, SCORE()
		FROM article_versions
		WHERE body ==> ?
		ORDER BY SCORE() DESC
		LIMIT 20
	`)
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Close()

	var id, dipID int64
	var key string
	var score float64
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := stmt.Query("contrato AND promessa AND sinal AND execucao")
		if err != nil {
			b.Fatal(err)
		}
		cnt := 0
		for rows.Next() {
			if err := rows.Scan(&id, &dipID, &key, &score); err != nil {
				_ = rows.Close()
				b.Fatal(err)
			}
			cnt++
		}
		_ = rows.Close()
		if cnt == 0 {
			b.Fatal("expected TIN FTS hits")
		}
	}
	reportQPS(b)
}

func BenchmarkLexSimplex_ArticleFTS_TIN_Native_Top20(b *testing.B) {
	env := getBenchEnv(b)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		hits, err := env.tinColl.TinSearch("/body", "contrato AND promessa AND sinal AND execucao", 20)
		if err != nil {
			b.Fatal(err)
		}
		if len(hits) == 0 {
			b.Fatal("expected native TIN hits")
		}
	}
	reportQPS(b)
}

func BenchmarkLexSimplex_DecisionFTS_TIN_Headline_Top20(b *testing.B) {
	env := getBenchEnv(b)
	stmt, err := env.rowDB.Prepare(`
		SELECT court, process_number, decision_date, SCORE()
		FROM court_decisions
		WHERE summary ==> ?
		ORDER BY SCORE() DESC
		LIMIT 20
	`)
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Close()

	var court, proc, dt string
	var score float64
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := stmt.Query("despedimento AND justa AND causa AND indemnizacao")
		if err != nil {
			b.Fatal(err)
		}
		cnt := 0
		for rows.Next() {
			if err := rows.Scan(&court, &proc, &dt, &score); err != nil {
				_ = rows.Close()
				b.Fatal(err)
			}
			cnt++
		}
		_ = rows.Close()
		if cnt == 0 {
			b.Fatal("expected decision summary TIN hits")
		}
	}
	reportQPS(b)
}

func BenchmarkLexSimplex_DecisionFTS_TIN_FullText_Top20(b *testing.B) {
	env := getBenchEnv(b)
	stmt, err := env.rowDB.Prepare(`
		SELECT court, process_number, decision_date, SCORE()
		FROM court_decisions
		WHERE full_text ==> ?
		ORDER BY SCORE() DESC
		LIMIT 20
	`)
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Close()

	var court, proc, dt string
	var score float64
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := stmt.Query("despedimento AND justa AND causa AND indemnizacao")
		if err != nil {
			b.Fatal(err)
		}
		cnt := 0
		for rows.Next() {
			if err := rows.Scan(&court, &proc, &dt, &score); err != nil {
				_ = rows.Close()
				b.Fatal(err)
			}
			cnt++
		}
		_ = rows.Close()
		if cnt == 0 {
			b.Fatal("expected decision full_text TIN hits")
		}
	}
	reportQPS(b)
}

func BenchmarkLexSimplex_DoctrineFTS_TIN_Top10(b *testing.B) {
	env := getBenchEnv(b)
	stmt, err := env.rowDB.Prepare(`
		SELECT author_display, work_title, citing_court, SCORE()
		FROM doctrine_citations
		WHERE verbatim_quote ==> ?
		ORDER BY SCORE() DESC
		LIMIT 10
	`)
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Close()

	var auth, work, court string
	var score float64
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := stmt.Query("obrigacoes AND contrato AND promessa")
		if err != nil {
			b.Fatal(err)
		}
		cnt := 0
		for rows.Next() {
			if err := rows.Scan(&auth, &work, &court, &score); err != nil {
				_ = rows.Close()
				b.Fatal(err)
			}
			cnt++
		}
		_ = rows.Close()
		if cnt == 0 {
			b.Fatal("expected doctrine TIN hits")
		}
	}
	reportQPS(b)
}

// === 4. ANALYTICAL AGGREGATIONS: ROW (VCS1) vs COLUMNAR (VCSB) ===

func BenchmarkLexSimplex_Analytics_CourtOutcome_Row(b *testing.B) {
	env := getBenchEnv(b)
	stmt, err := env.rowDB.Prepare(`
		SELECT court, COUNT(*) AS total,
		       COUNT(*) FILTER (WHERE is_auj = true) AS auj_cnt,
		       COUNT(*) FILTER (WHERE outcome = 'procedente') AS proc_cnt,
		       COUNT(*) FILTER (WHERE decision_year >= 2020) AS recent_cnt
		FROM court_decisions
		GROUP BY court
		ORDER BY total DESC
		LIMIT 15
	`)
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Close()

	var court string
	var total, auj, proc, recent int64
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := stmt.Query()
		if err != nil {
			b.Fatal(err)
		}
		for rows.Next() {
			if err := rows.Scan(&court, &total, &auj, &proc, &recent); err != nil {
				_ = rows.Close()
				b.Fatal(err)
			}
		}
		_ = rows.Close()
	}
	reportQPS(b)
}

func BenchmarkLexSimplex_Analytics_CourtOutcome_Columnar(b *testing.B) {
	env := getBenchEnv(b)
	stmt, err := env.colDB.Prepare(`
		SELECT court, COUNT(*) AS total,
		       COUNT(*) FILTER (WHERE is_auj = true) AS auj_cnt,
		       COUNT(*) FILTER (WHERE outcome = 'procedente') AS proc_cnt,
		       COUNT(*) FILTER (WHERE decision_year >= 2020) AS recent_cnt
		FROM court_decisions_col
		GROUP BY court
		ORDER BY total DESC
		LIMIT 15
	`)
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Close()

	var court string
	var total, auj, proc, recent int64
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := stmt.Query()
		if err != nil {
			b.Fatal(err)
		}
		for rows.Next() {
			if err := rows.Scan(&court, &total, &auj, &proc, &recent); err != nil {
				_ = rows.Close()
				b.Fatal(err)
			}
		}
		_ = rows.Close()
	}
	reportQPS(b)
}

func BenchmarkLexSimplex_Analytics_PrecedenceAgg_Row(b *testing.B) {
	env := getBenchEnv(b)
	stmt, err := env.rowDB.Prepare(`
		SELECT COUNT(*), SUM(cited_by_count), AVG(precedence_score), MAX(precedence_score)
		FROM decision_precedence_metrics
		WHERE court_rank >= 75
	`)
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Close()

	var cnt, sum int64
	var avg, mx float64
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := stmt.QueryRow().Scan(&cnt, &sum, &avg, &mx); err != nil {
			b.Fatal(err)
		}
	}
	reportQPS(b)
}

func BenchmarkLexSimplex_Analytics_PrecedenceAgg_Columnar(b *testing.B) {
	env := getBenchEnv(b)
	stmt, err := env.colDB.Prepare(`
		SELECT COUNT(*), SUM(cited_by_count), AVG(precedence_score), MAX(precedence_score)
		FROM decision_precedence_metrics_col
		WHERE court_rank >= 75
	`)
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Close()

	var cnt, sum int64
	var avg, mx float64
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := stmt.QueryRow().Scan(&cnt, &sum, &avg, &mx); err != nil {
			b.Fatal(err)
		}
	}
	reportQPS(b)
}

// === 5. OLTP WRITES & UPSERTS (Durable Sync-Journal) ===

func BenchmarkLexSimplex_Write_UpsertRankingSnapshot(b *testing.B) {
	dbPath := filepath.Join(b.TempDir(), "write_upsert.vdb")
	db, err := sql.Open("vibedb", dbPath)
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE ranking_snapshots (key TEXT PRIMARY KEY, payload JSONB NOT NULL, updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW())`); err != nil {
		b.Fatal(err)
	}
	stmt, err := db.Prepare(`INSERT INTO ranking_snapshots (key, payload, updated_at) VALUES (?, ?, NOW()) ON CONFLICT (key) DO UPDATE SET payload = EXCLUDED.payload, updated_at = NOW()`)
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Close()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		payload := fmt.Sprintf(`{"rank_version":%d,"stj_total":72115,"sta_total":90580}`, i)
		if _, err := stmt.Exec("latest", payload); err != nil {
			b.Fatal(err)
		}
	}
	reportQPS(b)
}

func BenchmarkLexSimplex_Write_InsertCaseItemFK(b *testing.B) {
	dbPath := filepath.Join(b.TempDir(), "write_case_fk.vdb")
	db, err := sql.Open("vibedb", dbPath)
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE legal_cases (id TEXT PRIMARY KEY, name TEXT NOT NULL)`); err != nil {
		b.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE case_items (id TEXT PRIMARY KEY, case_id TEXT NOT NULL REFERENCES legal_cases(id) ON DELETE CASCADE, kind TEXT NOT NULL, title TEXT NOT NULL, meta JSONB NOT NULL)`); err != nil {
		b.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO legal_cases (id, name) VALUES ('case_bench', 'Processo Benchmark')`); err != nil {
		b.Fatal(err)
	}
	stmt, err := db.Prepare(`INSERT INTO case_items (id, case_id, kind, title, meta) VALUES (?, 'case_bench', 'article', 'Artigo 442.º CC', '{"score":9.8}')`)
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Close()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := stmt.Exec(fmt.Sprintf("item_%08d", i)); err != nil {
			b.Fatal(err)
		}
	}
	reportQPS(b)
}

// === 6. PGWIRE END-TO-END PROTOCOL OVERHEAD ===

func BenchmarkLexSimplex_PGWire_LookupTemporalState(b *testing.B) {
	cli := openPGWireClient(b, "pgwire_bench")
	defer cli.Close()
	for _, ddl := range []string{
		`CREATE TABLE diplomas (id BIGINT PRIMARY KEY, short_code TEXT NOT NULL)`,
		`CREATE TABLE diploma_temporal_state (diploma_id BIGINT PRIMARY KEY, canonical_ref TEXT, vigencia_status TEXT NOT NULL, final_successor_diploma_id BIGINT, effective_precedence REAL NOT NULL)`,
		`CREATE INDEX idx_dts_canon ON diploma_temporal_state (canonical_ref)`,
		`INSERT INTO diplomas (id, short_code) VALUES (1, 'DL_10_2024')`,
		`INSERT INTO diploma_temporal_state (diploma_id, canonical_ref, vigencia_status, final_successor_diploma_id, effective_precedence) VALUES (10, 'decreto-lei:68/2004', 'revogado_parcial', 1, 80.5)`,
	} {
		if _, err := cli.SimpleQuery(ddl); err != nil {
			b.Fatalf("setup %q: %v", ddl, err)
		}
	}

	const q = `SELECT dts.vigencia_status, COALESCE(df.short_code, '') FROM diploma_temporal_state dts LEFT JOIN diplomas df ON df.id = dts.final_successor_diploma_id WHERE dts.canonical_ref = $1 LIMIT 1`
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := cli.ExtendedQuery(q, "decreto-lei:68/2004")
		if err != nil {
			b.Fatal(err)
		}
		if len(res.Rows) != 1 {
			b.Fatalf("got %d rows, want 1", len(res.Rows))
		}
	}
	reportQPS(b)
}
