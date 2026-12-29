package sql

import (
	"errors"
	"strings"
	"testing"
)

func TestLexSimplexCreateIndexMethodsOpClassesAndWithParams(t *testing.T) {
	t.Run("USING btree normalized to exact index", func(t *testing.T) {
		for _, src := range []string{
			`CREATE INDEX idx_diplomas_short_code ON diplomas USING btree (short_code)`,
			`CREATE INDEX idx_diplomas_short_code ON diplomas USING BTREE (short_code)`,
			`CREATE UNIQUE INDEX idx_diplomas_eli ON diplomas USING btree (eli)`,
			`CREATE INDEX idx_post_btree ON diplomas (short_code) USING btree`,
		} {
			stmt, err := ParseStatement(src)
			if err != nil {
				t.Fatalf("ParseStatement(%q): %v", src, err)
			}
			if stmt.Kind != KindCreateIndex || stmt.CreateIndex.Method != "" {
				t.Fatalf("ParseStatement(%q): kind=%v method=%q, want exact index (Method==\"\")",
					src, stmt.Kind, stmt.CreateIndex.Method)
			}
			checkCreateIndex(t, stmt.CreateIndex)
		}
	})

	t.Run("USING hnsw gin gist with opclasses and WITH params", func(t *testing.T) {
		cases := []struct {
			src       string
			method    string
			paths     []string
			opClasses []string
			params    []IndexStorageParam
		}{
			{
				src:       `CREATE INDEX IF NOT EXISTS idx_articles_fts ON article_versions USING gin (fts)`,
				method:    "gin",
				paths:     []string{"fts"},
				opClasses: nil,
			},
			{
				src:       `CREATE INDEX IF NOT EXISTS idx_diplomas_title_trgm ON diplomas USING GIN (title gin_trgm_ops)`,
				method:    "gin",
				paths:     []string{"title"},
				opClasses: []string{"gin_trgm_ops"},
			},
			{
				src:       `CREATE INDEX IF NOT EXISTS idx_decisions_cited_articles ON court_decisions USING gin (cited_articles)`,
				method:    "gin",
				paths:     []string{"cited_articles"},
				opClasses: nil,
			},
			{
				src:       `CREATE INDEX IF NOT EXISTS idx_articles_valid ON article_versions USING gist (valid_range)`,
				method:    "gist",
				paths:     []string{"valid_range"},
				opClasses: nil,
			},
			{
				src:       `CREATE INDEX IF NOT EXISTS idx_articles_vec ON article_versions USING hnsw (embedding vector_cosine_ops)`,
				method:    "hnsw",
				paths:     []string{"embedding"},
				opClasses: []string{"vector_cosine_ops"},
			},
			{
				src:       `CREATE INDEX idx_articles_vec_tuned ON article_versions USING HNSW (embedding vector_cosine_ops) WITH (m = 16, ef_construction = 64)`,
				method:    "hnsw",
				paths:     []string{"embedding"},
				opClasses: []string{"vector_cosine_ops"},
				params: []IndexStorageParam{
					{Name: "m", Value: "16"},
					{Name: "ef_construction", Value: "64"},
				},
			},
			{
				src:       `CREATE INDEX idx_gin_fastupdate ON court_decisions USING gin (cited_articles) WITH (fastupdate = off) WHERE is_auj = TRUE`,
				method:    "gin",
				paths:     []string{"cited_articles"},
				opClasses: nil,
				params: []IndexStorageParam{
					{Name: "fastupdate", Value: "off"},
				},
			},
		}
		for _, tc := range cases {
			stmt, err := ParseStatement(tc.src)
			if err != nil {
				t.Fatalf("ParseStatement(%q): %v", tc.src, err)
			}
			idx := stmt.CreateIndex
			if idx.Method != tc.method {
				t.Fatalf("%q: Method = %q, want %q", tc.src, idx.Method, tc.method)
			}
			if len(idx.Paths) != len(tc.paths) {
				t.Fatalf("%q: len(Paths) = %d, want %d", tc.src, len(idx.Paths), len(tc.paths))
			}
			for i, want := range tc.paths {
				if idx.Paths[i].Spec() != want {
					t.Fatalf("%q: Paths[%d] = %q, want %q", tc.src, i, idx.Paths[i].Spec(), want)
				}
			}
			if len(idx.OpClasses) != len(tc.opClasses) {
				t.Fatalf("%q: OpClasses = %v, want %v", tc.src, idx.OpClasses, tc.opClasses)
			}
			for i, want := range tc.opClasses {
				if idx.OpClasses[i] != want {
					t.Fatalf("%q: OpClasses[%d] = %q, want %q", tc.src, i, idx.OpClasses[i], want)
				}
			}
			if len(idx.WithParams) != len(tc.params) {
				t.Fatalf("%q: WithParams = %+v, want %+v", tc.src, idx.WithParams, tc.params)
			}
			for i, want := range tc.params {
				if idx.WithParams[i].Name != want.Name || idx.WithParams[i].Value != want.Value {
					t.Fatalf("%q: WithParams[%d] = %+v, want %+v", tc.src, i, idx.WithParams[i], want)
				}
			}
			checkCreateIndex(t, idx)
		}
	})

	t.Run("duplicate USING and invalid WITH rejected", func(t *testing.T) {
		for _, bad := range []string{
			`CREATE INDEX idx_dup ON t USING btree (a) USING btree`,
			`CREATE INDEX idx_dup2 ON t USING btree (a) USING tin`,
			`CREATE INDEX idx_empty_with ON t USING hnsw (v) WITH ()`,
			`CREATE INDEX idx_dup_with ON t USING hnsw (v) WITH (m = 16) WITH (ef_construction = 64)`,
			`CREATE INDEX idx_bad_method ON t USING hash (a)`,
		} {
			if _, err := ParseStatement(bad); err == nil {
				t.Fatalf("ParseStatement(%q) succeeded, want error", bad)
			}
		}
	})
}

func TestLexSimplexColumnTypesAndPGDumpCasts(t *testing.T) {
	ddl := `CREATE TABLE article_versions_pg (
		id BIGINT PRIMARY KEY,
		valid_range DATERANGE NOT NULL,
		fts TSVECTOR,
		embedding vector(1024),
		unbounded_vec VECTOR,
		tags TEXT[] NOT NULL DEFAULT '{}'::text[],
		status TEXT NOT NULL CHECK (status = ANY (ARRAY['em_vigor'::text, 'revogado'::text]))
	)`
	stmt, err := ParseStatement(ddl)
	if err != nil {
		t.Fatalf("ParseStatement DDL: %v", err)
	}
	if stmt.Kind != KindCreateTable {
		t.Fatalf("Kind = %v, want KindCreateTable", stmt.Kind)
	}
	cols := stmt.CreateTable.Columns
	if len(cols) != 7 {
		t.Fatalf("len(Columns) = %d, want 7", len(cols))
	}
	if cols[1].SQLType != "DATERANGE" || cols[1].Type != TypeString || !cols[1].Required {
		t.Fatalf("valid_range col = %+v", cols[1])
	}
	if cols[2].SQLType != "TSVECTOR" || cols[2].Type != TypeString|TypeNull {
		t.Fatalf("fts col = %+v", cols[2])
	}
	if cols[3].SQLType != "VECTOR(1024)" || cols[3].Type != TypeArray|TypeNull || cols[3].VectorDim != 1024 {
		t.Fatalf("embedding col = %+v", cols[3])
	}
	if cols[4].SQLType != "VECTOR" || cols[4].Type != TypeArray|TypeNull || cols[4].VectorDim != 0 {
		t.Fatalf("unbounded_vec col = %+v", cols[4])
	}
	if !cols[5].HasDefault || cols[5].DefaultExpr == nil ||
		cols[5].DefaultExpr.Kind != ScalarCast || cols[5].DefaultExpr.Cast != ScalarCastArray ||
		cols[5].DefaultSQL != `'{}'::text[]` {
		t.Fatalf("tags default = %+v (expr=%+v)", cols[5], cols[5].DefaultExpr)
	}
	if cols[6].CheckExpr == nil || cols[6].CheckExpr.Kind != ExprIn || len(cols[6].CheckExpr.List) != 2 ||
		cols[6].CheckExpr.List[0].Text != "em_vigor" || cols[6].CheckExpr.List[1].Text != "revogado" {
		t.Fatalf("status CHECK = %+v", cols[6].CheckExpr)
	}
	checkCreateTable(t, stmt.CreateTable)

	// Also verify pg_dump parenthesized character varying casts inside CHECK ANY(ARRAY[...]).
	pgDumpCheck := `CREATE TABLE t_chk (
		id BIGINT PRIMARY KEY,
		status TEXT NOT NULL CHECK (status = ANY (ARRAY[('em_vigor'::character varying)::text, ('revogado'::character varying)::text]))
	)`
	stmt2, err := ParseStatement(pgDumpCheck)
	if err != nil {
		t.Fatalf("ParseStatement pg_dump CHECK: %v", err)
	}
	if stmt2.CreateTable.Columns[1].CheckExpr == nil || stmt2.CreateTable.Columns[1].CheckExpr.Kind != ExprIn {
		t.Fatalf("pg_dump CHECK AST = %+v", stmt2.CreateTable.Columns[1].CheckExpr)
	}

	// Reject invalid VECTOR dimensions.
	for _, bad := range []string{
		`CREATE TABLE bad_v0 (v vector(0))`,
		`CREATE TABLE bad_vneg (v vector(-4))`,
		`CREATE TABLE bad_v2arg (v vector(10, 2))`,
		`CREATE TABLE bad_vbig (v vector(999999))`,
	} {
		if _, err := ParseStatement(bad); err == nil {
			t.Fatalf("ParseStatement(%q) succeeded, want error", bad)
		}
	}
}

func TestLexSimplexMultiActionAlterTable(t *testing.T) {
	t.Run("multi-action migration 004", func(t *testing.T) {
		src := `ALTER TABLE court_decisions
			ADD COLUMN IF NOT EXISTS doc_id TEXT,
			ADD COLUMN IF NOT EXISTS section TEXT DEFAULT '',
			DROP COLUMN IF EXISTS legacy_blob,
			ALTER COLUMN court SET NOT NULL,
			ALTER COLUMN embedding SET DATA TYPE vector(1024)`
		stmt, err := ParseStatement(src)
		if err != nil {
			t.Fatalf("ParseStatement multi-action ALTER: %v", err)
		}
		alt := stmt.AlterTable
		if alt.Table != "court_decisions" {
			t.Fatalf("Table = %q, want court_decisions", alt.Table)
		}
		if len(alt.Actions) != 5 {
			t.Fatalf("len(Actions) = %d, want 5", len(alt.Actions))
		}
		// Primary top-level fields mirror Actions[0] for backward compatibility.
		if alt.Action != AlterAddColumn || !alt.IfNotExists || alt.Column.Path.Spec() != "doc_id" {
			t.Fatalf("top-level mirror = %+v", alt)
		}
		if alt.Actions[0].Action != AlterAddColumn || !alt.Actions[0].IfNotExists || alt.Actions[0].Column.Path.Spec() != "doc_id" {
			t.Fatalf("Actions[0] = %+v", alt.Actions[0])
		}
		if alt.Actions[1].Action != AlterAddColumn || !alt.Actions[1].Column.HasDefault || alt.Actions[1].Column.Path.Spec() != "section" {
			t.Fatalf("Actions[1] = %+v", alt.Actions[1])
		}
		if alt.Actions[2].Action != AlterDropColumn || !alt.Actions[2].IfExists || alt.Actions[2].Column.Path.Spec() != "legacy_blob" {
			t.Fatalf("Actions[2] = %+v", alt.Actions[2])
		}
		if alt.Actions[3].Action != AlterSetNotNull || alt.Actions[3].Column.Path.Spec() != "court" {
			t.Fatalf("Actions[3] = %+v", alt.Actions[3])
		}
		if alt.Actions[4].Action != AlterSetType || alt.Actions[4].Column.SQLType != "VECTOR(1024)" || alt.Actions[4].Column.VectorDim != 1024 {
			t.Fatalf("Actions[4] = %+v", alt.Actions[4])
		}
		// Verify all paths were resolved to Source == 0.
		for i, op := range alt.Actions {
			if op.Column.Path != nil && op.Column.Path.Source != 0 {
				t.Fatalf("Actions[%d].Column.Path.Source = %d, want 0", i, op.Column.Path.Source)
			}
		}
	})

	t.Run("ALTER TABLE IF EXISTS with single action preserves TableIfExists", func(t *testing.T) {
		src := `ALTER TABLE IF EXISTS legal_cases ADD COLUMN IF NOT EXISTS workspace_id TEXT NOT NULL DEFAULT 'ws_local'`
		stmt, err := ParseStatement(src)
		if err != nil {
			t.Fatalf("ParseStatement: %v", err)
		}
		alt := stmt.AlterTable
		if !alt.TableIfExists || !alt.IfExists || !alt.IfNotExists || len(alt.Actions) != 1 {
			t.Fatalf("unexpected AlterTable: %+v", alt)
		}
	})

	t.Run("RENAME cannot be comma-chained", func(t *testing.T) {
		for _, bad := range []string{
			`ALTER TABLE t ADD COLUMN a TEXT, RENAME TO t2`,
			`ALTER TABLE t RENAME TO t2, ADD COLUMN a TEXT`,
		} {
			if _, err := ParseStatement(bad); err == nil {
				t.Fatalf("ParseStatement(%q) succeeded, want error", bad)
			}
		}
	})
}

func TestLexSimplexVectorAndRangeOperatorsAndFunctions(t *testing.T) {
	t.Run("pgvector cosine, L2, and inner product operators", func(t *testing.T) {
		src := `SELECT id, (1.0 - (embedding <=> '[0.1,0.2,0.3]'::vector)) AS sim,
			embedding <-> '[0.1,0.2,0.3]'::vector AS l2,
			embedding <#> '[0.1,0.2,0.3]'::vector AS neg_ip
			FROM article_versions
			WHERE embedding <=> '[0.1,0.2,0.3]'::vector < 0.25
			ORDER BY embedding <=> '[0.1,0.2,0.3]'::vector LIMIT 10`
		stmt, err := Parse(src)
		if err != nil {
			t.Fatalf("Parse vector query: %v", err)
		}
		checkStatementInvariants(t, stmt)
		simExpr := stmt.Columns[1].Scalar
		if simExpr == nil || simExpr.Op != ScalarSubtract || simExpr.Right.Op != ScalarVecCosineDist ||
			simExpr.Right.Right.Kind != ScalarCast || simExpr.Right.Right.Cast != ScalarCastVector {
			t.Fatalf("sim AST = %+v", simExpr)
		}
		if stmt.Columns[2].Scalar.Op != ScalarVecL2Dist {
			t.Fatalf("l2 Op = %v, want ScalarVecL2Dist", stmt.Columns[2].Scalar.Op)
		}
		if stmt.Columns[3].Scalar.Op != ScalarVecInnerProduct {
			t.Fatalf("neg_ip Op = %v, want ScalarVecInnerProduct", stmt.Columns[3].Scalar.Op)
		}
		if stmt.Where == nil || stmt.Where.Kind != ExprScalarCompare ||
			stmt.Where.ScalarLeft.Op != ScalarVecCosineDist {
			t.Fatalf("WHERE AST = %+v", stmt.Where)
		}
		if len(stmt.OrderBy) != 1 || stmt.OrderBy[0].Scalar == nil ||
			stmt.OrderBy[0].Scalar.Op != ScalarVecCosineDist {
			t.Fatalf("ORDER BY AST = %+v", stmt.OrderBy)
		}
	})

	t.Run("a < -1 is still less-than negative number, not L2", func(t *testing.T) {
		stmt, err := Parse(`SELECT id FROM docs WHERE score<-1`)
		if err != nil {
			t.Fatalf("Parse score<-1: %v", err)
		}
		if stmt.Where.Kind != ExprCompare || stmt.Where.Op != OpLt || stmt.Where.Value.Text != "-1" {
			t.Fatalf("score<-1 AST = %+v", stmt.Where)
		}
	})

	t.Run("range and array overlaps && operator", func(t *testing.T) {
		for _, src := range []string{
			`SELECT id FROM article_versions WHERE valid_range && '[2020-01-01,2021-01-01)'::daterange`,
			`SELECT a.id FROM article_versions a JOIN article_versions b ON a.diploma_id = b.diploma_id WHERE a.valid_range && b.valid_range`,
			`SELECT id FROM article_versions WHERE daterange(valid_from, valid_to) && '[2020-01-01,2021-01-01)'::daterange`,
			`SELECT id FROM court_decisions WHERE cited_articles && ARRAY['CC:art_442'::text]`,
			`SELECT (valid_range && '[2020-01-01,2021-01-01)'::daterange) AS hit FROM article_versions`,
		} {
			stmt, err := Parse(src)
			if err != nil {
				t.Fatalf("Parse(%q): %v", src, err)
			}
			checkStatementInvariants(t, stmt)
		}
		// Single '&' now parses as bitwise AND; '^' remains refused.
		if _, err := Parse(`SELECT id FROM docs WHERE flags & 1 = 1`); err != nil {
			t.Fatalf("single & parse error = %v", err)
		}
		if _, err := Parse(`SELECT id FROM docs WHERE flags ^ 1 = 1`); err == nil || !strings.Contains(err.Error(), "bitwise") {
			t.Fatalf("single ^ error = %v, want bitwise refusal", err)
		}
	})

	t.Run("daterange and array @> containment + LexSimplex scalar functions", func(t *testing.T) {
		queries := []string{
			`SELECT d.short_code, a.article_key FROM diplomas d JOIN article_versions a ON a.diploma_id = d.id WHERE a.valid_range @> DATE '2018-06-15' LIMIT 1`,
			`SELECT id FROM article_versions WHERE valid_range @> '[2018-01-01,2019-01-01)'::daterange`,
			`SELECT id FROM court_decisions WHERE cited_articles @> ARRAY['CC:art_442']`,
			`SELECT d.short_code, a.article_key, a.body FROM diplomas d JOIN article_versions a ON a.diploma_id = d.id WHERE upper(d.short_code) = 'CC' AND a.article_key = 'art_442' ORDER BY upper_inf(a.valid_range) DESC, lower(a.valid_range) DESC LIMIT 1`,
			`SELECT dts.vigencia_status, COALESCE(to_char(dts.superseded_effective_date, 'YYYY-MM-DD'), '') FROM diploma_temporal_state dts WHERE dts.canonical_ref = 'decreto-lei:68/2004'`,
			`SELECT word, similarity(word, 'procuracao') AS sim FROM legal_vocab WHERE levenshtein(word, 'procurcao') <= 1 AND levenshtein_less_equal(word, 'procurcao', 2) <= 1 ORDER BY sim DESC LIMIT 5`,
			`SELECT unaccent(body), soundex(short_code), dmetaphone(short_code), isempty(valid_range), lower_inf(valid_range), upper_inf(valid_range) FROM article_versions`,
			`SELECT id FROM decision_citations WHERE upper(cited_proc) = ANY(ARRAY['100/20.1T8LSB.L1.S1'::text])`,
		}
		for _, q := range queries {
			stmt, err := Parse(q)
			if err != nil {
				t.Fatalf("Parse(%q): %v", q, err)
			}
			checkStatementInvariants(t, stmt)
		}

		// Verify ARRAY['CC:art_442'] lowered directly to JSON containment needle.
		stmt, err := Parse(`SELECT id FROM court_decisions WHERE cited_articles @> ARRAY['CC:art_442']`)
		if err != nil {
			t.Fatal(err)
		}
		if stmt.Where.Kind != ExprContains || stmt.Where.Value.Kind != OperandJSON || stmt.Where.Value.Text != `["CC:art_442"]` {
			t.Fatalf("ARRAY @> AST = %+v", stmt.Where)
		}
	})

	t.Run("multi-dimensional array cast stays refused as 0A000", func(t *testing.T) {
		src := `SELECT a::text[][] FROM docs`
		_, err := Parse(src)
		var unsupported *FeatureNotSupportedError
		if !errors.As(err, &unsupported) || unsupported.Pos != strings.LastIndex(src, "[") {
			t.Fatalf("Parse(%q) = %T %v, want 0A000 at second '['", src, err, err)
		}
	})
}

func TestLexSimplexWarmParseZeroAllocs(t *testing.T) {
	cases := []struct {
		name string
		src  string
	}{
		{"create index using btree", `CREATE INDEX idx_sc ON diplomas USING btree (short_code)`},
		{"single action alter table", `ALTER TABLE diplomas ADD COLUMN IF NOT EXISTS canonical_ref TEXT`},
		{"vector cosine order by", `SELECT id, embedding <=> '[0.1,0.2,0.3]'::vector FROM article_versions ORDER BY embedding <=> '[0.1,0.2,0.3]'::vector LIMIT 10`},
		{"daterange overlaps", `SELECT id FROM article_versions WHERE valid_range && '[2020-01-01,2021-01-01)'::daterange`},
		{"daterange contains date", `SELECT id FROM article_versions WHERE valid_range @> DATE '2018-06-15'`},
		{"daterange contains cast date", `SELECT id FROM article_versions WHERE valid_range @> '2018-06-15'::date`},
		{"daterange contains cast parameter", `SELECT id FROM article_versions WHERE valid_range @> ?::date`},
		{"array contains literal", `SELECT id FROM court_decisions WHERE cited_articles @> ARRAY['CC:art_442']`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var p Parser
			var stmt Statement
			for i := 0; i < 2; i++ {
				if err := p.ParseStatement(&stmt, tc.src); err != nil {
					t.Fatalf("warm-up ParseStatement: %v", err)
				}
			}
			allocs := testing.AllocsPerRun(200, func() {
				if err := p.ParseStatement(&stmt, tc.src); err != nil {
					t.Fatalf("ParseStatement: %v", err)
				}
			})
			if allocs != 0 {
				t.Fatalf("%s allocated %.2f allocs/op, want 0", tc.name, allocs)
			}
		})
	}
}
