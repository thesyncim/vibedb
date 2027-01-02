package main

import (
	"fmt"
	"slices"
	"strings"
)

// compareMode selects how a query's two result sets are judged.
type compareMode string

const (
	// compareOrdered requires identical rows in identical order. Every
	// ORDER BY ... LIMIT in the suite ends with a unique tiebreaker so the
	// order is fully determined.
	compareOrdered compareMode = "ordered"
	// compareTopK reports key-column overlap (recall against PostgreSQL)
	// for ranked or approximate results whose scores may legitimately
	// differ: FTS ranking functions and HNSW nearest-neighbour search.
	compareTopK compareMode = "topk"
)

// step is one statement of a query. args derives the statement's arguments
// from the sampled parameter tuple and the previous step's rows; nil passes
// the sampled tuple unchanged. With each, the step runs once per previous
// row (the application's N+1 two-step pattern) and the results concatenate.
type step struct {
	sql  string
	args func(p []any, prev []any) []any
	each bool
}

type querySpec struct {
	name    string
	pattern string
	tables  []string
	// indexes are the PostgreSQL indexes the access pattern is built on;
	// --explain verifies the PG plan names every one of them. An entry may
	// list alternatives as "a|b" when the schema has several indexes that
	// serve the same access path (PG then picks by cost).
	// heavy marks full scans and large FTS rankings; they run
	// --heavy-iterations instead of --iterations.
	indexes []string
	compare compareMode
	keyCols []int
	heavy   bool
	steps   []step
	sample  func(s *sampler) ([][]any, error)
}

func single(sql string) []step { return []step{{sql: sql}} }

// featureProbe is a FROM-less expression used to isolate which SQL feature a
// failing suite query depends on. Each runs on both engines.
type featureProbe struct {
	name string
	sql  string
}

func featureProbes() []featureProbe {
	return []featureProbe{
		{"placeholder_int", `SELECT $1::bigint + 1`},
		{"left", `SELECT left('abcdef', 3)`},
		{"upper", `SELECT upper('abc')`},
		{"immutable_unaccent", `SELECT immutable_unaccent('ação Sé')`},
		{"immutable_join_arr", `SELECT immutable_join_arr(ARRAY['a','b'])`},
		{"to_tsvector", `SELECT to_tsvector('portuguese', 'contratos de arrendamento')::text`},
		{"websearch_to_tsquery", `SELECT websearch_to_tsquery('portuguese', 'contrato or arrendamento -renda')::text`},
		{"tsquery_match", `SELECT to_tsvector('portuguese', 'contratos de arrendamento') @@ websearch_to_tsquery('portuguese', 'contrato')`},
		{"ts_rank_cd", `SELECT round(ts_rank_cd(to_tsvector('portuguese', 'contrato contrato arrendamento'), websearch_to_tsquery('portuguese', 'contrato'))::numeric, 4)`},
		{"ts_rank_weighted", `SELECT round(ts_rank(setweight(to_tsvector('portuguese', 'contrato'), 'A'), websearch_to_tsquery('portuguese', 'contrato'))::numeric, 4)`},
		{"similarity", `SELECT round(similarity('arrendamento', 'arendamento')::numeric, 4)`},
		{"trgm_op", `SELECT 'arrendamento' % 'arendamento'`},
		{"ilike_concat", `SELECT 'Código Civil' ILIKE '%' || $1 || '%'`},
		{"daterange_contains", `SELECT daterange('2020-01-01', '2021-01-01') @> $1::date`},
		{"array_contains", `SELECT ARRAY['a','b']::text[] @> ARRAY[$1]::text[]`},
		{"unnest", `SELECT count(*) FROM unnest(ARRAY['a','b','c']) AS d`},
		{"count_filter", `SELECT count(*) FILTER (WHERE x > 1) FROM unnest(ARRAY[1, 2, 3]) AS x`},
		{"values_in_from", `SELECT count(*) FROM (VALUES (1), (2), (3)) AS t(x)`},
		{"table_function_in_from", `SELECT q::text FROM websearch_to_tsquery('portuguese', 'contrato') AS q`},
		{"comma_join_table_function", `SELECT count(*) FROM unnest(ARRAY['a']) AS t, websearch_to_tsquery('portuguese', 'contrato') AS q`},
		{"lateral_unnest_column", `SELECT count(*) FROM (SELECT ARRAY['a','b']::text[] AS d) AS c, unnest(c.d) AS e`},
		{"text_order_collation", `SELECT string_agg(x, ',' ORDER BY x) FROM unnest(ARRAY['Azz', 'Açz', 'Abz', 'a-c', 'ab']) AS x`},
		{"text_param_numeric_looking", `SELECT count(*) FROM unnest(ARRAY['9.76', 'abc']) AS x WHERE x = $1`},
		{"vector_null_order", `SELECT string_agg(coalesce(i::text, 'null'), ',' ORDER BY v <=> '[1,0]'::vector) FROM (SELECT 1 AS i, '[1,0]'::vector AS v UNION ALL SELECT 2, NULL::vector UNION ALL SELECT 3, '[0,1]'::vector) AS t`},
		{"vector_cosine", `SELECT round(('[1,0,0]'::vector <=> '[0,1,0]'::vector)::numeric, 4)`},
		{"vector_l2", `SELECT round(('[1,0,0]'::vector <-> '[0,1,0]'::vector)::numeric, 4)`},
		{"vector_param", `SELECT round(('[1,2,3]'::vector <=> $1::vector)::numeric, 4)`},
	}
}

// probeArgs supplies the single parameter some feature probes take.
func probeArgs(p featureProbe) []any {
	switch {
	case strings.Contains(p.sql, "$1::bigint"):
		return []any{int64(41)}
	case strings.Contains(p.sql, "$1::date"):
		return []any{"2020-06-01"}
	case strings.Contains(p.sql, "$1::vector"):
		return []any{"[3,2,1]"}
	case strings.Contains(p.sql, "ARRAY['9.76'"):
		return []any{"9.76"}
	case strings.Contains(p.sql, "$1"):
		return []any{"digo"}
	}
	return nil
}

// buildSuite returns the LexSimplex access patterns, written once in
// PostgreSQL SQL against the real schema and run verbatim on both engines.
func buildSuite() []querySpec {
	return slices.Concat(
		pointLookupSpecs(),
		compositeIndexSpecs(),
		joinSpecs(),
		citationSpecs(),
		fullTextAndTrigramSpecs(),
		vectorSpecs(),
		analyticsSpecs(),
	)
}

func noSample(s *sampler) ([][]any, error) { return s.none(), nil }

func pointLookupSpecs() []querySpec {
	return []querySpec{
		// ---- point lookups: primary and unique keys ----
		{
			name: "pk_article_version", pattern: "point lookup by bigint PK",
			tables: []string{"article_versions"}, indexes: []string{"article_versions_pkey"},
			steps: single(`SELECT id, diploma_id, article_key, article_label, status, left(body, 200) FROM article_versions WHERE id = $1`),
			sample: func(s *sampler) ([][]any, error) {
				return s.probe("article_versions", "id", `SELECT id FROM article_versions WHERE id >= $1 ORDER BY id LIMIT 1`)
			},
		},
		{
			name: "pk_court_decision", pattern: "point lookup by bigint PK (wide TOASTed row)",
			tables: []string{"court_decisions"}, indexes: []string{"court_decisions_pkey"},
			steps: single(`SELECT id, court, process_number, decision_date, is_auj, left(summary, 200) FROM court_decisions WHERE id = $1`),
			sample: func(s *sampler) ([][]any, error) {
				return s.probe("court_decisions", "id", `SELECT id FROM court_decisions WHERE id >= $1 ORDER BY id LIMIT 1`)
			},
		},
		{
			name: "pk_decision_analytics_facts", pattern: "point lookup by PK (numeric/real/smallint columns)",
			tables: []string{"decision_analytics_facts"}, indexes: []string{"decision_analytics_facts_pkey"},
			steps: single(`SELECT decision_id, court, court_group, decision_year, outcome_bucket, vote_bucket, cited_by_count, precedence_score, primary_money_eur FROM decision_analytics_facts WHERE decision_id = $1`),
			sample: func(s *sampler) ([][]any, error) {
				return s.probe("decision_analytics_facts", "decision_id", `SELECT decision_id FROM decision_analytics_facts WHERE decision_id >= $1 ORDER BY decision_id LIMIT 1`)
			},
		},
		{
			name: "unique_diploma_eli", pattern: "point lookup by UNIQUE text key",
			tables: []string{"diplomas"}, indexes: []string{"diplomas_eli_key"},
			steps: single(`SELECT id, short_code, official_ref, title, published_at, norm_rank FROM diplomas WHERE eli = $1`),
			sample: func(s *sampler) ([][]any, error) {
				return s.probe("diplomas", "id", `SELECT eli FROM diplomas WHERE id >= $1 ORDER BY id LIMIT 1`)
			},
		},
		{
			name: "unique_decision_source_url", pattern: "point lookup by UNIQUE text key (long URL)",
			tables: []string{"court_decisions"}, indexes: []string{"court_decisions_source_url_key"},
			steps: single(`SELECT id, court, process_number, decision_date FROM court_decisions WHERE source_url = $1`),
			sample: func(s *sampler) ([][]any, error) {
				return s.probe("court_decisions", "id", `SELECT source_url FROM court_decisions WHERE id >= $1 ORDER BY id LIMIT 1`)
			},
		},
		{
			name: "pk_legal_term_idf", pattern: "point lookup by text PK",
			tables: []string{"legal_term_idf"}, indexes: []string{"legal_term_idf_pkey"},
			steps: single(`SELECT stem, ndoc, idf FROM legal_term_idf WHERE stem = $1`),
			sample: func(s *sampler) ([][]any, error) {
				return s.pool(`SELECT stem FROM legal_term_idf ORDER BY stem`)
			},
		},
		{
			name: "pk_entity_graph_5col", pattern: "point lookup by 5-column composite PK",
			tables: []string{"entity_relation_graph"}, indexes: []string{"entity_relation_graph_pkey|idx_erg_rel_src"},
			steps: single(`SELECT edge_count, stj_sta_count, weight, positive_rate, median_eur FROM entity_relation_graph WHERE src_type = $1 AND src_key = $2 AND relation = $3 AND dst_type = $4 AND dst_key = $5`),
			sample: func(s *sampler) ([][]any, error) {
				return s.tablesample("entity_relation_graph", "src_type, src_key, relation, dst_type, dst_key", "", 1)
			},
		},
		// ---- expression-index lookups ----
		{
			name: "decision_by_process_upper", pattern: "lookup via expression index upper(process_number)",
			tables: []string{"court_decisions"}, indexes: []string{"idx_decisions_proc"},
			steps: single(`SELECT id, court, process_number, decision_date, is_auj FROM court_decisions WHERE upper(process_number) = upper($1) ORDER BY id`),
			sample: func(s *sampler) ([][]any, error) {
				return s.probe("court_decisions", "id", `SELECT lower(process_number) FROM court_decisions WHERE id >= $1 ORDER BY id LIMIT 1`)
			},
		},
		{
			name: "precedence_by_process_upper", pattern: "shepardize: precomputed metrics via upper() expression index",
			tables: []string{"decision_precedence_metrics"}, indexes: []string{"idx_dpm_proc_upper"},
			steps: single(`SELECT decision_id, court, court_rank, cited_by_count, stj_cited_by_count, precedence_score, has_superseded_law FROM decision_precedence_metrics WHERE upper(process_number) = upper($1) ORDER BY decision_id`),
			sample: func(s *sampler) ([][]any, error) {
				return s.probe("decision_precedence_metrics", "decision_id", `SELECT process_number FROM decision_precedence_metrics WHERE decision_id >= $1 ORDER BY decision_id LIMIT 1`)
			},
		},
	}
}

func compositeIndexSpecs() []querySpec {
	return []querySpec{
		// ---- composite / prefix index lookups ----
		{
			name: "diplomas_by_short_code", pattern: "non-unique btree equality",
			tables: []string{"diplomas"}, indexes: []string{"idx_diplomas_short_code"},
			steps: single(`SELECT id, eli, official_ref, published_at FROM diplomas WHERE short_code = $1 ORDER BY id LIMIT 20`),
			sample: func(s *sampler) ([][]any, error) {
				return s.probe("diplomas", "id", `SELECT short_code FROM diplomas WHERE id >= $1 ORDER BY id LIMIT 1`)
			},
		},
		{
			name: "article_by_diploma_key", pattern: "composite index, full key (diploma_id, article_key)",
			tables: []string{"article_versions"}, indexes: []string{"idx_articles_lookup|no_overlapping_article_versions"},
			steps: single(`SELECT id, article_label, status, valid_range, left(body, 120) FROM article_versions WHERE diploma_id = $1 AND article_key = $2 ORDER BY id`),
			sample: func(s *sampler) ([][]any, error) {
				return s.probe("article_versions", "id", `SELECT diploma_id, article_key FROM article_versions WHERE id >= $1 ORDER BY id LIMIT 1`)
			},
		},
		{
			name: "articles_in_force_by_diploma", pattern: "composite index (diploma_id, status) with constant",
			tables: []string{"article_versions"}, indexes: []string{"idx_articles_diploma_status"},
			steps: single(`SELECT id, article_key, status FROM article_versions WHERE diploma_id = $1 AND status = 'em_vigor' ORDER BY id LIMIT 50`),
			sample: func(s *sampler) ([][]any, error) {
				return s.probe("article_versions", "id", `SELECT diploma_id FROM article_versions WHERE id >= $1 AND status = 'em_vigor' ORDER BY id LIMIT 1`)
			},
		},
		{
			name: "legal_edges_target_prefix", pattern: "composite index prefix 2 of 3 + ORDER BY/LIMIT",
			tables: []string{"legal_edges"}, indexes: []string{"idx_legal_edges_target_rel"},
			steps: single(`SELECT id, relation, source_type, source_id, effective_date FROM legal_edges WHERE target_type = 'diploma' AND target_id = $1 ORDER BY effective_date DESC NULLS LAST, id LIMIT 50`),
			sample: func(s *sampler) ([][]any, error) {
				return s.probe("legal_edges", "id", `SELECT target_id FROM legal_edges WHERE id >= $1 AND target_type = 'diploma' ORDER BY id LIMIT 1`)
			},
		},
		{
			name: "legal_edges_target_exact", pattern: "composite index full key 3 of 3",
			tables: []string{"legal_edges"}, indexes: []string{"idx_legal_edges_target_rel"},
			steps: single(`SELECT id, source_type, source_id, effective_date FROM legal_edges WHERE target_type = 'diploma' AND target_id = $1 AND relation = $2 ORDER BY effective_date DESC NULLS LAST, id LIMIT 50`),
			sample: func(s *sampler) ([][]any, error) {
				return s.probe("legal_edges", "id", `SELECT target_id, relation FROM legal_edges WHERE id >= $1 AND target_type = 'diploma' ORDER BY id LIMIT 1`)
			},
		},
		{
			name: "legal_edges_source_prefix", pattern: "composite index prefix (source_type, source_id)",
			tables: []string{"legal_edges"}, indexes: []string{"idx_legal_edges_source_rel|idx_legal_edges_unique"},
			steps: single(`SELECT id, target_type, target_id, relation FROM legal_edges WHERE source_type = $1 AND source_id = $2 ORDER BY id`),
			sample: func(s *sampler) ([][]any, error) {
				return s.probe("legal_edges", "id", `SELECT source_type, source_id FROM legal_edges WHERE id >= $1 ORDER BY id LIMIT 1`)
			},
		},
		{
			name: "entity_graph_out_edges", pattern: "graph adjacency: index (src_type, src_key, weight DESC) top-K",
			tables: []string{"entity_relation_graph"}, indexes: []string{"idx_erg_src"},
			steps: single(`SELECT dst_type, dst_key, dst_label, relation, weight, edge_count FROM entity_relation_graph WHERE src_type = $1 AND src_key = $2 ORDER BY weight DESC, relation, dst_type, dst_key LIMIT 25`),
			sample: func(s *sampler) ([][]any, error) {
				return s.tablesample("entity_relation_graph", "src_type, src_key", "", 1)
			},
		},
		{
			name: "entity_graph_in_edges", pattern: "graph reverse adjacency: index (dst_type, dst_key, weight DESC)",
			tables: []string{"entity_relation_graph"}, indexes: []string{"idx_erg_dst"},
			steps: single(`SELECT src_type, src_key, src_label, relation, weight FROM entity_relation_graph WHERE dst_type = $1 AND dst_key = $2 ORDER BY weight DESC, relation, src_type, src_key LIMIT 25`),
			sample: func(s *sampler) ([][]any, error) {
				return s.tablesample("entity_relation_graph", "dst_type, dst_key", "", 1)
			},
		},
		{
			name: "correlated_articles", pattern: "index (src_ref, pmi_score DESC, co_cite_count DESC) top-K",
			tables: []string{"article_correlation_edges"}, indexes: []string{"idx_ace_src_score"},
			steps: single(`SELECT dst_ref, co_cite_count, cond_prob, pmi_score FROM article_correlation_edges WHERE src_ref = $1 ORDER BY pmi_score DESC, co_cite_count DESC, dst_ref LIMIT 20`),
			sample: func(s *sampler) ([][]any, error) {
				return s.pool(`SELECT DISTINCT src_ref FROM article_correlation_edges ORDER BY src_ref`)
			},
		},
		{
			name: "official_table_lookup", pattern: "index (table_code, year DESC) + jsonb payload",
			tables: []string{"official_legal_tables"}, indexes: []string{"idx_official_legal_tables_code_year"},
			steps: single(`SELECT year, period, key_label, value_json FROM official_legal_tables WHERE table_code = $1 ORDER BY year DESC, period, key_label LIMIT 100`),
			sample: func(s *sampler) ([][]any, error) {
				return s.pool(`SELECT DISTINCT table_code FROM official_legal_tables ORDER BY table_code`)
			},
		},
		{
			name: "decisions_latest_by_court", pattern: "index (court, decision_date DESC) top-K",
			tables: []string{"court_decisions"}, indexes: []string{"idx_decisions_court"},
			steps: single(`SELECT id, process_number, decision_date FROM court_decisions WHERE court = $1 ORDER BY decision_date DESC, id DESC LIMIT 20`),
			sample: func(s *sampler) ([][]any, error) {
				return s.pool(`SELECT DISTINCT court FROM decision_analytics_facts ORDER BY court`)
			},
		},
		{
			name: "auj_latest", pattern: "partial index WHERE is_auj = true",
			tables: []string{"court_decisions"}, indexes: []string{"idx_decisions_auj"},
			steps:  single(`SELECT id, court, process_number, decision_date FROM court_decisions WHERE is_auj = true ORDER BY decision_date DESC, id DESC LIMIT 20`),
			sample: noSample,
		},
	}
}

func joinSpecs() []querySpec {
	return []querySpec{
		// ---- joins: direct and two-step ----
		{
			name: "article_direct_join", pattern: "GetArticle direct join diplomas -> article_versions",
			tables: []string{"diplomas", "article_versions"}, indexes: []string{"diplomas_eli_key", "idx_articles_lookup"},
			steps: single(`SELECT d.short_code, d.official_ref, a.id, a.article_key, a.article_label, a.status, left(a.body, 200) FROM diplomas d JOIN article_versions a ON a.diploma_id = d.id WHERE d.eli = $1 AND a.article_key = $2 ORDER BY a.id`),
			sample: func(s *sampler) ([][]any, error) {
				return s.probe("article_versions", "id", `SELECT d.eli, a.article_key FROM article_versions a JOIN diplomas d ON d.id = a.diploma_id WHERE a.id >= $1 ORDER BY a.id LIMIT 1`)
			},
		},
		{
			name: "article_two_step", pattern: "GetArticle two-step: unique eli -> composite key",
			tables: []string{"diplomas", "article_versions"}, indexes: []string{"diplomas_eli_key"},
			steps: []step{
				{sql: `SELECT id FROM diplomas WHERE eli = $1`, args: func(p, _ []any) []any { return p[:1] }},
				{sql: `SELECT id, article_key, article_label, status, left(body, 200) FROM article_versions WHERE diploma_id = $1 AND article_key = $2 ORDER BY id`,
					args: func(p, prev []any) []any { return []any{prev[0], p[1]} }},
			},
			sample: func(s *sampler) ([][]any, error) {
				return s.probe("article_versions", "id", `SELECT d.eli, a.article_key FROM article_versions a JOIN diplomas d ON d.id = a.diploma_id WHERE a.id >= $1 ORDER BY a.id LIMIT 1`)
			},
		},
		{
			name: "article_as_of_date", pattern: "temporal: version valid at a date (daterange @> date, btree_gist EXCLUDE index)",
			tables: []string{"article_versions"}, indexes: []string{"no_overlapping_article_versions|idx_articles_lookup"},
			steps: single(`SELECT id, article_key, status, valid_range, left(body, 200) FROM article_versions WHERE diploma_id = $1 AND article_key = $2 AND valid_range @> $3::date ORDER BY lower(valid_range) DESC, id DESC LIMIT 1`),
			sample: func(s *sampler) ([][]any, error) {
				return s.probe("article_versions", "id", `SELECT diploma_id, article_key, (lower(valid_range) + 1)::text FROM article_versions WHERE id >= $1 AND NOT lower_inf(valid_range) ORDER BY id LIMIT 1`)
			},
		},
		{
			name: "article_as_of_two_step", pattern: "temporal two-step: eli -> version as of date",
			tables: []string{"diplomas", "article_versions"}, indexes: []string{"diplomas_eli_key"},
			steps: []step{
				{sql: `SELECT id FROM diplomas WHERE eli = $1`, args: func(p, _ []any) []any { return p[:1] }},
				{sql: `SELECT id, article_key, status, valid_range FROM article_versions WHERE diploma_id = $1 AND article_key = $2 AND valid_range @> $3::date ORDER BY lower(valid_range) DESC, id DESC LIMIT 1`,
					args: func(p, prev []any) []any { return []any{prev[0], p[1], p[2]} }},
			},
			sample: func(s *sampler) ([][]any, error) {
				return s.probe("article_versions", "id", `SELECT d.eli, a.article_key, (lower(a.valid_range) + 1)::text FROM article_versions a JOIN diplomas d ON d.id = a.diploma_id WHERE a.id >= $1 AND NOT lower_inf(a.valid_range) ORDER BY a.id LIMIT 1`)
			},
		},
		{
			name: "diploma_temporal_state", pattern: "temporal state by canonical_ref + LEFT JOIN successor",
			tables: []string{"diploma_temporal_state", "diplomas"}, indexes: []string{"idx_dts_canonical_ref"},
			steps: single(`SELECT dts.diploma_id, dts.vigencia_status, dts.superseded_by_ref, dts.superseded_effective_date, df.short_code FROM diploma_temporal_state dts LEFT JOIN diplomas df ON df.id = dts.final_successor_diploma_id WHERE dts.canonical_ref = $1 ORDER BY dts.effective_precedence DESC, dts.diploma_id LIMIT 5`),
			sample: func(s *sampler) ([][]any, error) {
				return s.probe("diploma_temporal_state", "diploma_id", `SELECT canonical_ref FROM diploma_temporal_state WHERE diploma_id >= $1 AND canonical_ref IS NOT NULL ORDER BY diploma_id LIMIT 1`)
			},
		},
		{
			name: "revocation_companions", pattern: "revocation graph join diplomas",
			tables: []string{"article_revocation_graph", "diplomas"}, indexes: []string{"idx_arg_canonical_lookup", "diplomas_pkey"},
			steps: single(`SELECT g.target_article_key, g.revoking_official_ref, g.effective_date, d.short_code, d.official_ref FROM article_revocation_graph g JOIN diplomas d ON d.id = g.revoking_diploma_id WHERE g.target_canonical_ref = $1 ORDER BY g.effective_date DESC NULLS LAST, g.target_article_key, g.revoking_diploma_id LIMIT 50`),
			sample: func(s *sampler) ([][]any, error) {
				return s.pool(`SELECT DISTINCT target_canonical_ref FROM article_revocation_graph ORDER BY target_canonical_ref`)
			},
		},
	}
}

func citationSpecs() []querySpec {
	return []querySpec{
		// ---- citation fan-out ----
		{
			name: "cited_by_direct_join", pattern: "citation fan-in: citations join decisions on upper(process_number)",
			tables: []string{"decision_citations", "court_decisions"}, indexes: []string{"idx_dec_cites_cited", "idx_decisions_proc"},
			steps: single(`SELECT d.id, d.process_number, d.court, d.decision_date, d.is_auj FROM decision_citations c JOIN court_decisions d ON upper(d.process_number) = upper(c.citing_proc) WHERE c.cited_proc = $1 ORDER BY d.decision_date DESC, d.id DESC LIMIT 20`),
			sample: func(s *sampler) ([][]any, error) {
				return s.tablesample("decision_citations", "cited_proc", "", 1)
			},
		},
		{
			name: "cited_by_two_step", pattern: "citation fan-in two-step (N+1 point lookups)",
			tables: []string{"decision_citations", "court_decisions"}, indexes: []string{"idx_dec_cites_cited"},
			steps: []step{
				{sql: `SELECT citing_proc FROM decision_citations WHERE cited_proc = $1 ORDER BY citing_proc LIMIT 10`},
				{sql: `SELECT id, process_number, court, decision_date, is_auj FROM court_decisions WHERE upper(process_number) = upper($1) ORDER BY id LIMIT 1`,
					args: func(_, prev []any) []any { return prev[:1] }, each: true},
			},
			sample: func(s *sampler) ([][]any, error) {
				return s.tablesample("decision_citations", "cited_proc", "", 1)
			},
		},
		{
			name: "citation_two_hop", pattern: "2-hop fan-out self-join + GROUP BY",
			tables: []string{"decision_citations"}, indexes: []string{"idx_dec_cites_cited"},
			steps: single(`SELECT c2.citing_proc, count(*) AS n FROM decision_citations c1 JOIN decision_citations c2 ON c2.cited_proc = c1.citing_proc WHERE c1.cited_proc = $1 GROUP BY c2.citing_proc ORDER BY n DESC, c2.citing_proc LIMIT 20`),
			sample: func(s *sampler) ([][]any, error) {
				return s.tablesample("decision_citations", "cited_proc", "", 1)
			},
		},
		{
			name: "cited_by_precedence", pattern: "citation fan-in joined to precedence metrics, ranked",
			tables: []string{"decision_citations", "decision_precedence_metrics"}, indexes: []string{"idx_dec_cites_cited", "idx_dpm_proc_upper"},
			steps: single(`SELECT m.decision_id, m.process_number, m.precedence_score FROM decision_citations c JOIN decision_precedence_metrics m ON upper(m.process_number) = upper(c.citing_proc) WHERE c.cited_proc = $1 ORDER BY m.precedence_score DESC, m.decision_id LIMIT 20`),
			sample: func(s *sampler) ([][]any, error) {
				return s.tablesample("decision_citations", "cited_proc", "", 1)
			},
		},
		{
			name: "decisions_citing_article", pattern: "GIN array containment cited_articles @> ARRAY[$1]",
			tables: []string{"court_decisions"}, indexes: []string{"idx_decisions_cited_articles"},
			steps: single(`SELECT id, process_number, decision_date FROM court_decisions WHERE cited_articles @> ARRAY[$1]::text[] ORDER BY decision_date DESC, id DESC LIMIT 20`),
			sample: func(s *sampler) ([][]any, error) {
				return s.probe("court_decisions", "id", `SELECT cited_articles[1] FROM court_decisions WHERE id >= $1 AND cardinality(cited_articles) > 0 ORDER BY id LIMIT 1`)
			},
		},
	}
}

func fullTextAndTrigramSpecs() []querySpec {
	return []querySpec{
		// ---- full-text search (generated tsvector + GIN) ----
		{
			name: "fts_articles_top20", pattern: "FTS top-K: fts @@ websearch_to_tsquery, ts_rank_cd",
			tables: []string{"article_versions"}, indexes: []string{"idx_articles_fts"},
			compare: compareTopK, keyCols: []int{0}, heavy: true,
			steps:  single(`SELECT a.id, a.diploma_id, a.article_key, ts_rank_cd(a.fts, q) AS rank FROM article_versions a, websearch_to_tsquery('portuguese', immutable_unaccent($1)) AS q WHERE a.fts @@ q ORDER BY rank DESC, a.id LIMIT 20`),
			sample: vocabTerms(200, 5000, false),
		},
		{
			name: "fts_articles_count", pattern: "FTS match count (exact semantics check)",
			tables: []string{"article_versions"}, indexes: []string{"idx_articles_fts"}, heavy: true,
			steps:  single(`SELECT count(*) FROM article_versions WHERE fts @@ websearch_to_tsquery('portuguese', immutable_unaccent($1))`),
			sample: vocabTerms(20, 200, false),
		},
		{
			name: "fts_decisions_top20", pattern: "FTS top-K on 15 GB decisions (summary || full_text)",
			tables: []string{"court_decisions"}, indexes: []string{"idx_decisions_fts"},
			compare: compareTopK, keyCols: []int{0}, heavy: true,
			steps:  single(`SELECT d.id, d.court, d.process_number, ts_rank_cd(d.fts, q) AS rank FROM court_decisions d, websearch_to_tsquery('portuguese', immutable_unaccent($1)) AS q WHERE d.fts @@ q ORDER BY rank DESC, d.id LIMIT 20`),
			sample: vocabTerms(200, 5000, false),
		},
		{
			name: "fts_decisions_headline_latest", pattern: "FTS on expression GIN index (descriptors || summary), latest-first",
			tables: []string{"court_decisions"}, indexes: []string{"idx_decisions_headline_fts"},
			steps:  single(`SELECT id, court, process_number, decision_date FROM court_decisions WHERE to_tsvector('portuguese'::regconfig, immutable_unaccent(((immutable_join_arr(descriptors) || ' '::text) || COALESCE(summary, ''::text)))) @@ websearch_to_tsquery('portuguese', immutable_unaccent($1)) ORDER BY decision_date DESC, id DESC LIMIT 20`),
			sample: vocabTerms(200, 5000, false),
		},
		{
			name: "fts_doctrine_weighted_top10", pattern: "FTS top-K over setweight A/B/C tsvector, ts_rank",
			tables: []string{"doctrine_citations"}, indexes: []string{"idx_doctrine_fts"},
			compare: compareTopK, keyCols: []int{0},
			steps:  single(`SELECT c.id, c.author_display, c.work_title, ts_rank(c.fts, q) AS rank FROM doctrine_citations c, websearch_to_tsquery('portuguese', immutable_unaccent($1)) AS q WHERE c.fts @@ q ORDER BY rank DESC, c.id LIMIT 10`),
			sample: vocabTerms(200, 5000, true),
		},
		// ---- trigram ----
		{
			name: "trgm_diploma_title_ilike", pattern: "pg_trgm GIN: title ILIKE '%term%'",
			tables: []string{"diplomas"}, indexes: []string{"idx_diplomas_title_trgm"},
			steps:  single(`SELECT id, short_code, title, published_at FROM diplomas WHERE title ILIKE '%' || $1 || '%' ORDER BY published_at DESC, id DESC LIMIT 20`),
			sample: titleSubstrings,
		},
		{
			name: "trgm_diploma_title_unaccent", pattern: "pg_trgm GIN on immutable_unaccent(lower(title)) LIKE",
			tables: []string{"diplomas"}, indexes: []string{"idx_diplomas_title_unacc_trgm"},
			steps:  single(`SELECT id, short_code, title, published_at FROM diplomas WHERE immutable_unaccent(lower(title)) LIKE '%' || immutable_unaccent(lower($1)) || '%' ORDER BY published_at DESC, id DESC LIMIT 20`),
			sample: titleSubstrings,
		},
		{
			name: "trgm_rapporteur_like", pattern: "pg_trgm GIN on unaccent(lower(coalesce(rapporteur)))",
			tables: []string{"court_decisions"}, indexes: []string{"idx_decisions_rapporteur_trgm"},
			steps: single(`SELECT id, rapporteur, decision_date FROM court_decisions WHERE immutable_unaccent(lower(COALESCE(rapporteur, ''::text))) LIKE '%' || $1 || '%' ORDER BY decision_date DESC, id DESC LIMIT 20`),
			sample: func(s *sampler) ([][]any, error) {
				rows, err := s.probe("court_decisions", "id", `SELECT immutable_unaccent(lower(rapporteur)) FROM court_decisions WHERE id >= $1 AND rapporteur IS NOT NULL AND length(rapporteur) >= 8 ORDER BY id LIMIT 1`)
				if err != nil {
					return nil, err
				}
				for _, r := range rows {
					r[0] = s.substring(r[0].(string))
				}
				return rows, nil
			},
		},
		{
			name: "trgm_vocab_similarity", pattern: "pg_trgm similarity: word % $1 ORDER BY similarity",
			tables: []string{"legal_vocab"}, indexes: []string{"idx_legal_vocab_trgm"},
			steps: single(`SELECT word, similarity(word, $1) AS sim FROM legal_vocab WHERE word % $1 ORDER BY sim DESC, word LIMIT 10`),
			sample: func(s *sampler) ([][]any, error) {
				rows, err := s.pool(`SELECT word FROM legal_vocab WHERE length(word) >= 7 AND doc_freq >= 20 ORDER BY word`)
				if err != nil {
					return nil, err
				}
				out := make([][]any, len(rows))
				for i, r := range rows {
					out[i] = []any{s.typo(r[0].(string))}
				}
				return out, nil
			},
		},
		{
			name: "trgm_doctrine_author", pattern: "pg_trgm similarity on author_norm",
			tables: []string{"doctrine_citations"}, indexes: []string{"idx_doctrine_author_trgm"},
			steps: single(`SELECT id, author_norm, work_title FROM doctrine_citations WHERE author_norm % $1 ORDER BY similarity(author_norm, $1) DESC, id LIMIT 10`),
			sample: func(s *sampler) ([][]any, error) {
				return s.probe("doctrine_citations", "id", `SELECT author_norm FROM doctrine_citations WHERE id >= $1 ORDER BY id LIMIT 1`)
			},
		},
	}
}

func vectorSpecs() []querySpec {
	return []querySpec{
		// ---- vector nearest neighbour (pgvector HNSW, vector(1024)) ----
		{
			name: "vec_articles_cosine_top10", pattern: "HNSW cosine kNN on article_versions.embedding",
			tables: []string{"article_versions"}, indexes: []string{"idx_articles_vec"},
			compare: compareTopK, keyCols: []int{0},
			steps: single(`SELECT id, embedding <=> $1::vector AS dist FROM article_versions ORDER BY embedding <=> $1::vector LIMIT 10`),
			sample: func(s *sampler) ([][]any, error) {
				return s.probe("article_versions", "id", `SELECT embedding::text FROM article_versions WHERE id >= $1 AND embedding IS NOT NULL ORDER BY id LIMIT 1`)
			},
		},
		{
			name: "vec_decisions_cosine_top10", pattern: "HNSW cosine kNN on court_decisions.summary_vec",
			tables: []string{"court_decisions"}, indexes: []string{"idx_decisions_vec"},
			compare: compareTopK, keyCols: []int{0},
			steps: single(`SELECT id, summary_vec <=> $1::vector AS dist FROM court_decisions ORDER BY summary_vec <=> $1::vector LIMIT 10`),
			sample: func(s *sampler) ([][]any, error) {
				return s.probe("court_decisions", "id", `SELECT summary_vec::text FROM court_decisions WHERE id >= $1 AND summary_vec IS NOT NULL ORDER BY id LIMIT 1`)
			},
		},
		{
			name: "vec_decisions_l2_by_court", pattern: "exact L2 kNN (<->) with btree prefilter on court",
			tables: []string{"court_decisions"}, indexes: []string{"idx_decisions_court"},
			compare: compareTopK, keyCols: []int{0}, heavy: true,
			steps: single(`SELECT id, summary_vec <-> $1::vector AS dist FROM court_decisions WHERE court = $2 AND summary_vec IS NOT NULL ORDER BY dist, id LIMIT 10`),
			sample: func(s *sampler) ([][]any, error) {
				return s.probe("court_decisions", "id", `SELECT summary_vec::text, court FROM court_decisions WHERE id >= $1 AND summary_vec IS NOT NULL AND court IN (SELECT court FROM decision_analytics_facts GROUP BY court HAVING count(*) BETWEEN 300 AND 3000) ORDER BY id LIMIT 1`)
			},
		},
	}
}

func analyticsSpecs() []querySpec {
	return []querySpec{
		// ---- analytics ----
		{
			name: "agg_outcome_by_court_group", pattern: "GROUP BY 2 keys, FILTER, avg over partial-index predicate",
			tables: []string{"decision_analytics_facts"},
			steps:  single(`SELECT court_group, outcome_bucket, count(*) AS n, count(*) FILTER (WHERE is_auj) AS auj, avg(precedence_score) AS avg_prec FROM decision_analytics_facts WHERE is_canonical GROUP BY court_group, outcome_bucket ORDER BY court_group, outcome_bucket`),
			sample: noSample,
		},
		{
			name: "agg_court_yearly", pattern: "per-court yearly series via partial index (court, decision_year DESC)",
			tables: []string{"decision_analytics_facts"}, indexes: []string{"idx_daf_canon_court_yr"},
			steps: single(`SELECT decision_year, count(*) AS n, sum(cited_by_count) AS cites, avg(precedence_score) AS avg_prec FROM decision_analytics_facts WHERE is_canonical AND court = $1 GROUP BY decision_year ORDER BY decision_year DESC NULLS LAST`),
			sample: func(s *sampler) ([][]any, error) {
				return s.pool(`SELECT DISTINCT court FROM decision_analytics_facts ORDER BY court`)
			},
		},
		{
			name: "agg_rapporteur_profile", pattern: "per-judge outcome profile via partial index (rapporteur_norm, ...)",
			tables: []string{"decision_analytics_facts"}, indexes: []string{"idx_daf_canon_rap"},
			steps: single(`SELECT outcome_bucket, vote_bucket, count(*) AS n FROM decision_analytics_facts WHERE is_canonical AND rapporteur_norm = $1 GROUP BY outcome_bucket, vote_bucket ORDER BY outcome_bucket, vote_bucket`),
			sample: func(s *sampler) ([][]any, error) {
				return s.probe("decision_analytics_facts", "decision_id", `SELECT rapporteur_norm FROM decision_analytics_facts WHERE decision_id >= $1 AND is_canonical AND rapporteur_norm IS NOT NULL ORDER BY decision_id LIMIT 1`)
			},
		},
		{
			name: "topn_money_by_kind", pattern: "top-N via partial index (primary_money_kind, primary_money_eur DESC)",
			tables: []string{"decision_analytics_facts"}, indexes: []string{"idx_daf_canon_money"},
			steps: single(`SELECT decision_id, court, primary_money_eur FROM decision_analytics_facts WHERE is_canonical AND primary_money_eur IS NOT NULL AND primary_money_kind = $1 ORDER BY primary_money_eur DESC, decision_id LIMIT 20`),
			sample: func(s *sampler) ([][]any, error) {
				return s.pool(`SELECT DISTINCT primary_money_kind FROM decision_analytics_facts WHERE primary_money_kind IS NOT NULL ORDER BY 1`)
			},
		},
		{
			name: "agg_precedence_scan", pattern: "scan aggregate COUNT/SUM/AVG/MAX with range filter",
			tables: []string{"decision_precedence_metrics"},
			steps:  single(`SELECT count(*), sum(cited_by_count), avg(precedence_score), max(precedence_score) FROM decision_precedence_metrics WHERE court_rank >= 75`),
			sample: noSample,
		},
		{
			name: "topn_precedence", pattern: "global top-N by precedence_score",
			tables: []string{"decision_precedence_metrics"}, indexes: []string{"idx_dpm_precedence"},
			steps:  single(`SELECT decision_id, process_number, precedence_score FROM decision_precedence_metrics ORDER BY precedence_score DESC, decision_id LIMIT 20`),
			sample: noSample,
		},
		{
			name: "agg_citation_indegree_top", pattern: "GROUP BY over 569k edges, top-N by count",
			tables: []string{"decision_citations"},
			steps:  single(`SELECT cited_proc, count(*) AS n FROM decision_citations GROUP BY cited_proc ORDER BY n DESC, cited_proc LIMIT 20`),
			sample: noSample,
		},
		{
			name: "agg_legal_edges_histogram", pattern: "GROUP BY 3 low-cardinality keys",
			tables: []string{"legal_edges"},
			steps:  single(`SELECT relation, source_type, target_type, count(*) AS n FROM legal_edges GROUP BY relation, source_type, target_type ORDER BY relation, source_type, target_type`),
			sample: noSample,
		},
		{
			name: "agg_entity_graph_relations", pattern: "GROUP BY with avg(real)/sum(int)",
			tables: []string{"entity_relation_graph"},
			steps:  single(`SELECT src_type, relation, count(*) AS n, avg(weight) AS w, sum(edge_count) AS edges FROM entity_relation_graph GROUP BY src_type, relation ORDER BY src_type, relation`),
			sample: noSample,
		},
		{
			name: "agg_temporal_state_counts", pattern: "GROUP BY on temporal-state table",
			tables: []string{"diploma_temporal_state"},
			steps:  single(`SELECT vigencia_status, norm_kind, count(*) AS n FROM diploma_temporal_state GROUP BY vigencia_status, norm_kind ORDER BY vigencia_status, norm_kind`),
			sample: noSample,
		},
		{
			name: "agg_decisions_by_court", pattern: "full scan GROUP BY on 15 GB court_decisions",
			tables: []string{"court_decisions"}, heavy: true,
			steps:  single(`SELECT court, count(*) AS n, count(*) FILTER (WHERE is_auj) AS auj, min(decision_date) AS first, max(decision_date) AS last FROM court_decisions GROUP BY court ORDER BY n DESC, court`),
			sample: noSample,
		},
		{
			name: "agg_descriptors_unnest", pattern: "unnest(text[]) + GROUP BY within one court",
			tables: []string{"court_decisions"}, indexes: []string{"idx_decisions_court"}, heavy: true,
			steps: single(`SELECT d, count(*) AS n FROM court_decisions c, unnest(c.descriptors) AS d WHERE c.court = $1 GROUP BY d ORDER BY n DESC, d LIMIT 20`),
			sample: func(s *sampler) ([][]any, error) {
				return s.pool(`SELECT court FROM decision_analytics_facts GROUP BY court HAVING count(*) BETWEEN 300 AND 20000 ORDER BY court`)
			},
		},
	}
}

// vocabTerms samples single search words whose vocabulary document frequency
// lies in [lo, hi]; with or, two such words joined by websearch's "or"
// operator.
func vocabTerms(lo, hi int, or bool) func(s *sampler) ([][]any, error) {
	return func(s *sampler) ([][]any, error) {
		rows, err := s.rows(`SELECT word FROM legal_vocab WHERE doc_freq BETWEEN $1 AND $2 AND length(word) >= 6 AND word ~ '^[a-záàâãéêíóôõúç]+$' ORDER BY word`, lo, hi)
		if err != nil {
			return nil, err
		}
		if len(rows) == 0 {
			return nil, fmt.Errorf("legal_vocab has no words with doc_freq in [%d, %d]", lo, hi)
		}
		out := make([][]any, s.n)
		for i := range out {
			w := rows[s.rng.IntN(len(rows))][0].(string)
			if or {
				w += " or " + rows[s.rng.IntN(len(rows))][0].(string)
			}
			out[i] = []any{w}
		}
		return out, nil
	}
}

func titleSubstrings(s *sampler) ([][]any, error) {
	rows, err := s.probe("diplomas", "id", `SELECT title FROM diplomas WHERE id >= $1 ORDER BY id LIMIT 1`)
	if err != nil {
		return nil, err
	}
	out := make([][]any, len(rows))
	for i, r := range rows {
		out[i] = []any{s.substring(r[0].(string))}
	}
	return out, nil
}
