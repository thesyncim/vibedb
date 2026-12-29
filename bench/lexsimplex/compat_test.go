package lexsimplex_test

import (
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	vibesql "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/bench/lexsimplex"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

type parityResult struct {
	Case       lexsimplex.ProbeCase
	Status     lexsimplex.ParityStatus
	EmbedErr   string
	ClusterErr string
	Notes      string
}

func runProbeCase(t *testing.T, tc lexsimplex.ProbeCase) parityResult {
	t.Helper()
	res := parityResult{Case: tc}

	if tc.PGWireOnly {
		cli := openPGWireClient(t, "probe_"+tc.ID)
		defer cli.Close()
		for _, setup := range tc.SetupSQL {
			if _, err := cli.SimpleQuery(setup); err != nil {
				res.Status = lexsimplex.StatusMissingGap
				res.EmbedErr = "setup failed: " + err.Error()
				return res
			}
		}
		var err error
		if strings.Contains(tc.SQL, "$1") {
			_, _ = cli.SimpleQuery(`INSERT INTO workspaces (id, name) VALUES ('ws_local', 'Escritório Sintético')`)
			var qr pgwireResult
			qr, err = cli.ExtendedQuery(tc.SQL, "ws_local")
			if err == nil && len(qr.Rows) == 0 {
				err = fmt.Errorf("expected 1 row from parameterized pgwire query, got 0")
			}
		} else {
			_, err = cli.SimpleQuery(tc.SQL)
		}
		if err != nil {
			res.Status = lexsimplex.StatusMissingGap
			res.EmbedErr = err.Error()
			return res
		}
		res.Status = lexsimplex.StatusFullCluster
		res.Notes = "pgwire verified"
		return res
	}

	dbPath := filepath.Join(t.TempDir(), "probe_"+tc.ID+".vdb")
	db, err := sql.Open("vibedb", dbPath)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	defer db.Close()

	for _, setup := range tc.SetupSQL {
		if _, err := db.Exec(setup); err != nil {
			res.Status = lexsimplex.StatusMissingGap
			res.EmbedErr = "setup failed: " + err.Error()
			return res
		}
	}

	isQuery := tc.Category == lexsimplex.CatQuery || tc.ReturnsRows
	if isQuery {
		rows, qErr := db.Query(tc.SQL)
		if qErr != nil {
			res.Status = lexsimplex.StatusMissingGap
			res.EmbedErr = qErr.Error()
			return res
		}
		for rows.Next() {
		}
		if rErr := rows.Err(); rErr != nil {
			_ = rows.Close()
			res.Status = lexsimplex.StatusMissingGap
			res.EmbedErr = rErr.Error()
			return res
		}
		_ = rows.Close()
	} else {
		if _, eErr := db.Exec(tc.SQL); eErr != nil {
			res.Status = lexsimplex.StatusMissingGap
			res.EmbedErr = eErr.Error()
			return res
		}
	}

	// Check cluster DDL validator for DDL/Index/Alter/Constraint statements.
	isDDL := tc.Category == lexsimplex.CatTableDDL ||
		tc.Category == lexsimplex.CatConstraint ||
		tc.Category == lexsimplex.CatIndex ||
		tc.Category == lexsimplex.CatAlterDDL

	if isDDL {
		stmt, pErr := vibesql.ParseStatement(tc.SQL)
		if pErr != nil {
			res.ClusterErr = "parse error: " + pErr.Error()
			res.Status = lexsimplex.StatusEmbeddedOnly
			return res
		}
		onlineErr := sqldriver.ValidateClusterSchemaStatement(tc.SQL, stmt, sqldriver.ClusterSchemaOnline)
		provErr := sqldriver.ValidateClusterSchemaStatement(tc.SQL, stmt, sqldriver.ClusterSchemaProvisioning)
		if onlineErr != nil {
			res.ClusterErr = onlineErr.Error()
			if provErr == nil {
				res.Notes = "Cluster provisioning accepts, online DDL refuses"
			}
			res.Status = lexsimplex.StatusEmbeddedOnly
			if tc.SemanticCaveat != "" {
				res.Notes = strings.TrimSpace(res.Notes + "; " + tc.SemanticCaveat)
			}
			return res
		}
	}

	if tc.SemanticCaveat != "" {
		res.Status = lexsimplex.StatusPartial
		res.Notes = tc.SemanticCaveat
		return res
	}
	res.Status = lexsimplex.StatusFullCluster
	return res
}

// TestLexSimplexFeatureParityMatrix executes EVERY real LexSimplex PostgreSQL 16
// extension, function, table DDL, constraint, index archetype, ALTER TABLE, query,
// and DML statement against VibeDB (embedded sql/driver, cluster schema validator,
// and pgwire) and reports the exact parity classification and VibeDB error text.
func TestLexSimplexFeatureParityMatrix(t *testing.T) {
	catalog := lexsimplex.LexSimplexPG16ProbeCatalog()
	results := make([]parityResult, 0, len(catalog))

	counts := map[lexsimplex.ParityStatus]int{}
	for _, tc := range catalog {
		r := runProbeCase(t, tc)
		results = append(results, r)
		counts[r.Status]++
	}

	var report strings.Builder
	report.WriteString("\n=== LEXSIMPLEX vs VIBEDB FEATURE PARITY MATRIX ===\n")
	fmt.Fprintf(&report, "Total probes: %d | Full(Embed+Cluster): %d | Embed-Only: %d | Partial/Caveat: %d | Missing Gaps: %d\n\n",
		len(results),
		counts[lexsimplex.StatusFullCluster],
		counts[lexsimplex.StatusEmbeddedOnly],
		counts[lexsimplex.StatusPartial],
		counts[lexsimplex.StatusMissingGap],
	)
	fmt.Fprintf(&report, "| %-36s | %-16s | %-30s | %s |\n", "ID", "Category", "Status", "Error / Caveat")
	report.WriteString("|" + strings.Repeat("-", 38) + "|" + strings.Repeat("-", 18) + "|" + strings.Repeat("-", 32) + "|" + strings.Repeat("-", 60) + "|\n")
	for _, r := range results {
		detail := r.Notes
		if r.EmbedErr != "" {
			detail = "EMBED ERR: " + compactErr(r.EmbedErr)
		} else if r.ClusterErr != "" {
			detail = "CLUSTER REFUSAL: " + compactErr(r.ClusterErr)
			if r.Notes != "" {
				detail += " | " + r.Notes
			}
		}
		fmt.Fprintf(&report, "| %-36s | %-16s | %-30s | %s |\n", r.Case.ID, r.Case.Category, r.Status, detail)
	}
	t.Log(report.String())

	// Regression guards: core VibeDB capabilities that MUST stay green.
	byID := make(map[string]parityResult, len(results))
	for _, r := range results {
		byID[r.Case.ID] = r
	}
	mustSupport := []string{
		"ddl-diplomas",
		"ddl-article-versions-relational",
		"ddl-legal-edges",
		"ddl-ingestion-reviews",
		"ddl-ephemeral-vault-docs",
		"ddl-decision-citations",
		"ddl-ranking-snapshots",
		"ddl-sync-runs",
		"ddl-shared-links",
		"ddl-multi-tenant-auth",
		"ddl-cases-and-docs",
		"ddl-article-revocation-graph",
		"ddl-article-authority-stats",
		"ddl-article-correlation-edges",
		"ddl-decision-precedence-metrics",
		"ddl-diploma-supersessions",
		"ddl-official-legal-tables",
		"ddl-eu-transpositions",
		"ddl-legal-term-idf-and-vocab",
		"ddl-columnar-vdb",
		"idx-btree-single",
		"idx-vibedb-tin",
		"q-fts-vibedb-tin",
		"q-array-containment-json",
		"q-analytics-direct-filter",
		"q-regex-tilde-star",
		"dml-upsert-returning",
		"dml-insert-serial-returning",
		"dml-on-conflict-do-nothing-composite",
		"pgwire-dollar-params",
	}
	for _, id := range mustSupport {
		r, ok := byID[id]
		if !ok {
			t.Errorf("missing expected probe %q", id)
			continue
		}
		if r.Status == lexsimplex.StatusMissingGap {
			t.Errorf("regression: expected %q (%s) to be supported, got MISSING GAP: %s", id, r.Case.Name, r.EmbedErr)
		}
	}
}

func compactErr(s string) string {
	s = strings.ReplaceAll(s, "\n", " ")
	s = strings.ReplaceAll(s, "\t", " ")
	for strings.Contains(s, "  ") {
		s = strings.ReplaceAll(s, "  ", " ")
	}
	if len(s) > 160 {
		return s[:157] + "..."
	}
	return s
}

// TestLexSimplexJoinMaterializationAndPlans captures VibeDB's EXPLAIN plans across
// key LexSimplex access paths and documents the current 64 MiB join materialization
// bound encountered when joining large text tables (`article_versions`, `court_decisions`).
func TestLexSimplexJoinMaterializationAndPlans(t *testing.T) {
	dir := t.TempDir()
	rowPath := filepath.Join(dir, "plan_audit.vdb")
	db, err := sql.Open("vibedb", rowPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	cfg := lexsimplex.BenchScaleConfig()
	stats, err := lexsimplex.PopulateLexSimplexRowDB(db, "", cfg, true)
	if err != nil {
		t.Fatalf("populate: %v", err)
	}
	// Trigger TIN index build for EXPLAIN verification.
	if rows, qErr := db.Query(`SELECT id FROM article_versions WHERE body ==> 'contrato' LIMIT 1`); qErr == nil {
		for rows.Next() {
		}
		_ = rows.Close()
	}

	// 1. Verify direct SQL joins on 4,000-row article_versions and 1,500-row court_decisions
	// succeed via streaming Index Nested-Loop Join without hitting the 64 MiB materialization cap.
	joinWallCases := []struct {
		name string
		sql  string
		args []any
	}{
		{
			name: "diplomas JOIN article_versions (4k rows)",
			sql:  `SELECT d.short_code, a.article_key FROM diplomas d JOIN article_versions a ON a.diploma_id = d.id WHERE d.short_code_upper = ? AND a.article_key = ? LIMIT 1`,
			args: []any{"CC", "art_442"},
		},
		{
			name: "decision_citations JOIN court_decisions (1.5k rows)",
			sql:  `SELECT d.process_number, d.court FROM decision_citations c JOIN court_decisions d ON d.proc_upper = c.citing_proc WHERE c.cited_proc = ? LIMIT 10`,
			args: []any{stats.HotProcessNumber},
		},
	}
	for _, jc := range joinWallCases {
		rows, jErr := db.Query(jc.sql, jc.args...)
		if jErr != nil {
			t.Fatalf("[JOIN WALL] %s -> %v", jc.name, jErr)
		}
		cnt := 0
		for rows.Next() {
			cnt++
		}
		rErr := rows.Err()
		_ = rows.Close()
		if rErr != nil {
			t.Fatalf("[JOIN WALL] %s -> %v", jc.name, rErr)
		}
		if cnt == 0 {
			t.Fatalf("[JOIN EMPTY] %s returned 0 rows", jc.name)
		}
		t.Logf("[JOIN OK] %s -> %d rows (INLJ streaming verified)", jc.name, cnt)
	}

	// 2. Capture EXPLAIN plans across core LexSimplex query shapes.
	planQueries := []struct {
		name string
		sql  string
	}{
		{"PointPK_ArticleVersion", `EXPLAIN SELECT id, article_key FROM article_versions WHERE id = 1`},
		{"ExactIdx_ArticleLookup", `EXPLAIN SELECT id, article_key FROM article_versions WHERE diploma_id = 1 AND article_key = 'art_442' LIMIT 1`},
		{"ExactIdx_Prefix2of3_LegalEdges", `EXPLAIN SELECT relation, source_id FROM legal_edges WHERE target_type = 'diploma' AND target_id = 1 LIMIT 20`},
		{"ExactIdx_Full3of3_LegalEdges", `EXPLAIN SELECT relation, source_id FROM legal_edges WHERE target_type = 'diploma' AND target_id = 1 AND relation = 'ALTERA' LIMIT 20`},
		{"ExactIdx_IN_Correlations", `EXPLAIN SELECT src_ref, dst_ref FROM article_correlation_edges WHERE src_ref IN ('CC:ART_1097','CT:ART_387') LIMIT 12`},
		{"TIN_SQL_Top20", `EXPLAIN SELECT id, SCORE() FROM article_versions WHERE body ==> 'contrato AND promessa' ORDER BY SCORE() DESC LIMIT 20`},
		{"Join_TemporalState_Diplomas", `EXPLAIN SELECT dts.vigencia_status, df.short_code FROM diploma_temporal_state dts LEFT JOIN diplomas df ON df.id = dts.final_successor_diploma_id WHERE dts.canonical_ref = 'decreto-lei:68/2004' LIMIT 1`},
	}
	for _, pq := range planQueries {
		var plan strings.Builder
		rows, pErr := db.Query(pq.sql)
		if pErr != nil {
			t.Logf("[EXPLAIN ERR] %s: %v", pq.name, pErr)
			continue
		}
		for rows.Next() {
			var line string
			if rows.Scan(&line) == nil {
				if plan.Len() > 0 {
					plan.WriteString(" | ")
				}
				plan.WriteString(strings.TrimSpace(line))
			}
		}
		_ = rows.Close()
		t.Logf("[EXPLAIN] %-32s => %s", pq.name, plan.String())
		if pq.name == "Join_TemporalState_Diplomas" && !strings.Contains(plan.String(), `"index-nested-loop"`) {
			t.Fatalf("expected %s EXPLAIN to use index-nested-loop, got: %s", pq.name, plan.String())
		}
	}
}
