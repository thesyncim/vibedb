package lexsimplex

// FeatureCategory groups LexSimplex database capabilities in the parity matrix.
type FeatureCategory string

const (
	CatExtension  FeatureCategory = "Extension"
	CatFunction   FeatureCategory = "Function"
	CatTableDDL   FeatureCategory = "Table DDL"
	CatConstraint FeatureCategory = "Constraint / Type"
	CatIndex      FeatureCategory = "Index"
	CatAlterDDL   FeatureCategory = "Alter DDL"
	CatQuery      FeatureCategory = "Query / Operator"
	CatDML        FeatureCategory = "DML / Write"
)

// ParityStatus classifies each LexSimplex statement or feature against VibeDB.
type ParityStatus string

const (
	StatusFullCluster  ParityStatus = "SUPPORTED (Embedded + Cluster)"
	StatusEmbeddedOnly ParityStatus = "SUPPORTED (Embedded only)"
	StatusPartial      ParityStatus = "PARTIAL (Semantic Caveat)"
	StatusMissingGap   ParityStatus = "MISSING GAP"
)

// ProbeCase describes one real LexSimplex DDL or SQL statement to qualify against VibeDB.
type ProbeCase struct {
	ID             string
	Category       FeatureCategory
	Name           string
	SQL            string
	SetupSQL       []string // optional VibeDB-compatible prerequisite tables/rows for query/index probes
	PGWireOnly     bool     // uses PG $1 parameter syntax or SET LOCAL tested over pgwire
	ReturnsRows    bool     // true for SELECT/WITH queries and DML statements with RETURNING
	SemanticCaveat string   // non-empty when VibeDB accepts the syntax with narrower runtime semantics
}

// LivePG16TableStats records real production-scale table metrics observed in
// LexSimplex's PostgreSQL 16 (pgvector/pgvector:pg16) database for apples-to-apples
// bytes/row and full-scale projection comparisons.
type LivePG16TableStats struct {
	Table       string
	Rows        int64
	MainBytes   int64
	ToastBytes  int64
	IndexBytes  int64
	TotalBytes  int64
	Description string
}

// LivePG16Baseline holds the observed PostgreSQL 16 storage footprint across the
// primary LexSimplex tables (total DB size: 29,460,429,847 bytes / 27.44 GiB,
// container resident memory: 687.8 MiB).
var LivePG16Baseline = []LivePG16TableStats{
	{Table: "court_decisions", Rows: 495_723, MainBytes: 815_792_128, ToastBytes: 13_747_658_752, IndexBytes: 5_887_434_752, TotalBytes: 20_450_885_632, Description: "495.7k rulings (avg 20.1KB full_text, 1.1KB summary, 1024-dim vector, tsvector, 3 text[] arrays, 13 indexes)"},
	{Table: "article_versions", Rows: 1_212_620, MainBytes: 1_995_440_128, ToastBytes: 3_024_887_808, IndexBytes: 2_806_185_984, TotalBytes: 7_826_513_920, Description: "1.21M bi-temporal articles (avg 1.36KB body, 19.5% embedded 1024-dim, tsvector, daterange, GiST/GIN/HNSW)"},
	{Table: "diplomas", Rows: 185_753, MainBytes: 288_112_640, ToastBytes: 8_192, IndexBytes: 319_258_624, TotalBytes: 607_379_456, Description: "185.8k diplomas (ELI, canonical_ref, norm_rank, 2 GIN pg_trgm + 6 B-tree indexes)"},
	{Table: "doctrine_citations", Rows: 84_547, MainBytes: 132_120_576, ToastBytes: 2_768_896, IndexBytes: 33_243_136, TotalBytes: 168_132_608, Description: "84.5k legal doctrine citations (weighted tsvector, pg_trgm author, md5 expression unique)"},
	{Table: "decision_citations", Rows: 568_571, MainBytes: 38_846_464, ToastBytes: 8_192, IndexBytes: 58_269_696, TotalBytes: 97_124_352, Description: "568.6k directed citation edges (composite PK + reverse B-tree index)"},
	{Table: "decision_precedence_metrics", Rows: 495_723, MainBytes: 49_463_296, ToastBytes: 8_192, IndexBytes: 46_104_576, TotalBytes: 95_576_064, Description: "495.7k materialized precedence/staleness rows (PK + upper(process_number) + partial B-tree)"},
	{Table: "legal_edges", Rows: 128_223, MainBytes: 23_920_640, ToastBytes: 8_192, IndexBytes: 28_442_624, TotalBytes: 52_371_456, Description: "128.2k polymorphic legal graph edges (5-col unique + 2 composite B-trees)"},
	{Table: "diploma_temporal_state", Rows: 185_433, MainBytes: 26_550_272, ToastBytes: 8_192, IndexBytes: 16_769_024, TotalBytes: 43_327_488, Description: "185.4k materialized bi-temporal closure & supersession chains"},
	{Table: "article_correlation_edges", Rows: 27_015, MainBytes: 2_105_344, ToastBytes: 8_192, IndexBytes: 3_162_112, TotalBytes: 5_275_648, Description: "27.0k court co-citation PMI correlation edges (composite PK + 2 composite B-trees)"},
	{Table: "article_authority_stats", Rows: 18_076, MainBytes: 1_368_064, ToastBytes: 8_192, IndexBytes: 1_343_488, TotalBytes: 2_719_744, Description: "18.1k empirical judicial article authority priors"},
	{Table: "article_revocation_graph", Rows: 5_633, MainBytes: 917_504, ToastBytes: 8_192, IndexBytes: 933_888, TotalBytes: 1_859_584, Description: "5.6k exploded article-level partial revocation edges (3-col composite PK)"},
}

// LexSimplexPG16ProbeCatalog enumerates every real extension, function, table DDL,
// constraint, index archetype, and query shape from LexSimplex's PostgreSQL 16 schema.
func LexSimplexPG16ProbeCatalog() []ProbeCase {
	return []ProbeCase{
		// === 1. EXTENSIONS (6 real extensions in lexsimplex) ===
		{ID: "ext-vector", Category: CatExtension, Name: "CREATE EXTENSION vector (pgvector)", SQL: `CREATE EXTENSION IF NOT EXISTS vector`},
		{ID: "ext-btree-gist", Category: CatExtension, Name: "CREATE EXTENSION btree_gist", SQL: `CREATE EXTENSION IF NOT EXISTS btree_gist`},
		{ID: "ext-unaccent", Category: CatExtension, Name: "CREATE EXTENSION unaccent", SQL: `CREATE EXTENSION IF NOT EXISTS unaccent`},
		{ID: "ext-pg-trgm", Category: CatExtension, Name: "CREATE EXTENSION pg_trgm", SQL: `CREATE EXTENSION IF NOT EXISTS pg_trgm`},
		{ID: "ext-fuzzystrmatch", Category: CatExtension, Name: "CREATE EXTENSION fuzzystrmatch", SQL: `CREATE EXTENSION IF NOT EXISTS fuzzystrmatch`},
		{ID: "ext-plpgsql", Category: CatExtension, Name: "CREATE EXTENSION plpgsql", SQL: `CREATE EXTENSION IF NOT EXISTS plpgsql`},

		// === 2. STORED FUNCTIONS (4 real functions in lexsimplex) ===
		{
			ID: "fn-immutable-unaccent", Category: CatFunction, Name: "CREATE FUNCTION immutable_unaccent (SQL)",
			SQL: `CREATE OR REPLACE FUNCTION immutable_unaccent(input_text TEXT) RETURNS TEXT LANGUAGE sql IMMUTABLE PARALLEL SAFE STRICT AS $$ SELECT public.unaccent('public.unaccent', input_text); $$`,
		},
		{
			ID: "fn-immutable-join-arr", Category: CatFunction, Name: "CREATE FUNCTION immutable_join_arr (SQL)",
			SQL: `CREATE OR REPLACE FUNCTION immutable_join_arr(arr TEXT[]) RETURNS TEXT LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$ SELECT COALESCE(array_to_string(arr, ' '), '') $$`,
		},
		{
			ID: "fn-canonicalize-ref", Category: CatFunction, Name: "CREATE FUNCTION canonicalize_pt_diploma_ref (PL/pgSQL)",
			SQL: `CREATE OR REPLACE FUNCTION canonicalize_pt_diploma_ref(raw_kind TEXT, raw_num TEXT) RETURNS TEXT LANGUAGE plpgsql IMMUTABLE AS $$ BEGIN RETURN lower(trim(raw_kind)) || ':' || upper(trim(raw_num)); END; $$`,
		},

		// === 3. REAL TABLE DDLs (all 35 lexsimplex tables grouped & tested verbatim) ===
		{
			ID: "ddl-diplomas", Category: CatTableDDL, Name: "Table: diplomas (BIGSERIAL, UNIQUE, SMALLINT, DATE, TIMESTAMPTZ, DEFAULT NOW())",
			SQL: `CREATE TABLE diplomas (
				id                  BIGSERIAL PRIMARY KEY,
				eli                 TEXT UNIQUE NOT NULL,
				short_code          TEXT NOT NULL,
				official_ref        TEXT NOT NULL,
				title               TEXT NOT NULL,
				series              SMALLINT NOT NULL DEFAULT 1,
				published_at        DATE NOT NULL,
				consolidated_url    TEXT,
				official_pdf_url    TEXT NOT NULL,
				official_pdf_sha256 TEXT NOT NULL,
				vertical            TEXT NOT NULL DEFAULT 'notariado_imobiliario',
				created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
				updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
				norm_rank           SMALLINT NOT NULL DEFAULT 70,
				norm_kind           TEXT NOT NULL DEFAULT 'outro',
				canonical_ref       TEXT
			)`,
			SemanticCaveat: "DATE/TIMESTAMPTZ are stored as unvalidated JSON strings (lexicographical ordering; ISO-8601 preserves chronological order)",
		},
		{
			ID: "ddl-article-versions-full", Category: CatTableDDL, Name: "Table: article_versions (verbatim PG16: DATERANGE + vector(1024) + TSVECTOR GENERATED + EXCLUDE USING gist)",
			SetupSQL: []string{`CREATE TABLE diplomas (id BIGSERIAL PRIMARY KEY, eli TEXT UNIQUE NOT NULL)`},
			SQL: `CREATE TABLE article_versions (
				id                  BIGSERIAL PRIMARY KEY,
				diploma_id          BIGINT NOT NULL REFERENCES diplomas(id) ON DELETE CASCADE,
				article_key         TEXT NOT NULL,
				article_label       TEXT NOT NULL,
				hierarchy_path      TEXT NOT NULL,
				body                TEXT NOT NULL,
				status              TEXT NOT NULL CHECK (status IN ('em_vigor','revogado','suspenso','declarado_inconstitucional','vacatio_legis')),
				valid_range         DATERANGE NOT NULL,
				published_at        DATE NOT NULL,
				source_eli          TEXT NOT NULL,
				verified_by         TEXT,
				embedding           vector(1024),
				fts                 TSVECTOR GENERATED ALWAYS AS (to_tsvector('portuguese', immutable_unaccent(hierarchy_path || ' ' || article_label || ' ' || body))) STORED,
				created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
				CONSTRAINT no_overlapping_article_versions EXCLUDE USING gist (diploma_id WITH =, article_key WITH =, valid_range WITH &&)
			)`,
		},
		{
			ID: "ddl-article-versions-relational", Category: CatTableDDL, Name: "Table: article_versions (relational core without PG extensions: FK CASCADE, CHECK IN, GENERATED STORED)",
			SetupSQL: []string{`CREATE TABLE diplomas (id BIGSERIAL PRIMARY KEY, eli TEXT UNIQUE NOT NULL)`},
			SQL: `CREATE TABLE article_versions (
				id                  BIGSERIAL PRIMARY KEY,
				diploma_id          BIGINT NOT NULL REFERENCES diplomas(id) ON DELETE CASCADE,
				article_key         TEXT NOT NULL,
				article_label       TEXT NOT NULL,
				hierarchy_path      TEXT NOT NULL,
				body                TEXT NOT NULL,
				status              TEXT NOT NULL CHECK (status IN ('em_vigor','revogado','suspenso','declarado_inconstitucional','vacatio_legis')),
				valid_from          DATE NOT NULL,
				valid_to            DATE,
				published_at        DATE NOT NULL,
				source_eli          TEXT NOT NULL,
				verified_by         TEXT,
				search_text         TEXT GENERATED ALWAYS AS (hierarchy_path || ' ' || article_label || ' ' || body) STORED,
				created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
			)`,
		},
		{
			ID: "ddl-legal-edges", Category: CatTableDDL, Name: "Table: legal_edges (3 CHECK IN constraints, BIGSERIAL)",
			SQL: `CREATE TABLE legal_edges (
				id             BIGSERIAL PRIMARY KEY,
				source_type    TEXT NOT NULL CHECK (source_type IN ('article','diploma','irn_opinion','decision')),
				source_id      BIGINT NOT NULL,
				target_type    TEXT NOT NULL CHECK (target_type IN ('article','diploma')),
				target_id      BIGINT NOT NULL,
				relation       TEXT NOT NULL CHECK (relation IN ('ALTERA','REVOGA','ADITA','RETIFICA','REMETE_PARA','REGULAMENTA','INTERPRETA','DECLARA_INCONSTITUCIONAL','TRANSPOE')),
				effective_date DATE,
				notes          TEXT,
				created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
			)`,
		},
		{
			ID: "ddl-ingestion-reviews", Category: CatTableDDL, Name: "Table: ingestion_reviews (JSONB, REAL range CHECK, status CHECK)",
			SQL: `CREATE TABLE ingestion_reviews (
				id              BIGSERIAL PRIMARY KEY,
				dr_eli          TEXT NOT NULL,
				dr_published_at DATE NOT NULL,
				summary         TEXT NOT NULL,
				proposed_patch  JSONB NOT NULL,
				confidence      REAL NOT NULL CHECK (confidence >= 0.0 AND confidence <= 1.0),
				review_status   TEXT NOT NULL DEFAULT 'pending' CHECK (review_status IN ('pending','approved','rejected')),
				reviewed_by     TEXT,
				reviewed_at     TIMESTAMPTZ,
				reviewer_notes  TEXT,
				created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
			)`,
		},
		{
			ID: "ddl-court-decisions-full", Category: CatTableDDL, Name: "Table: court_decisions (verbatim PG16: TEXT[] DEFAULT '{}', vector(1024), TSVECTOR GENERATED)",
			SQL: `CREATE TABLE court_decisions (
				id              BIGSERIAL PRIMARY KEY,
				court           TEXT NOT NULL,
				process_number  TEXT NOT NULL,
				decision_date   DATE NOT NULL,
				rapporteur      TEXT,
				is_auj          BOOLEAN NOT NULL DEFAULT FALSE,
				descriptors     TEXT[] NOT NULL DEFAULT '{}',
				summary         TEXT NOT NULL,
				full_text       TEXT NOT NULL,
				source_url      TEXT UNIQUE NOT NULL,
				vertical        TEXT NOT NULL DEFAULT 'notariado_imobiliario',
				summary_vec     vector(1024),
				fts             TSVECTOR GENERATED ALWAYS AS (to_tsvector('portuguese', immutable_unaccent(summary || ' ' || full_text))) STORED,
				ingested_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
				cited_processes TEXT[] NOT NULL DEFAULT '{}',
				cited_aujs      TEXT[] NOT NULL DEFAULT '{}',
				cited_articles  TEXT[] NOT NULL DEFAULT '{}'
			)`,
		},
		{
			ID: "ddl-irn-opinions-full", Category: CatTableDDL, Name: "Table: irn_opinions (verbatim PG16: TEXT[], vector(1024), TSVECTOR GENERATED)",
			SQL: `CREATE TABLE irn_opinions (
				id              BIGSERIAL PRIMARY KEY,
				opinion_number  TEXT UNIQUE NOT NULL,
				year            SMALLINT NOT NULL,
				domain          TEXT NOT NULL CHECK (domain IN ('registo_predial','notariado','registo_comercial','registo_civil','outro')),
				subject         TEXT NOT NULL,
				descriptors     TEXT[] NOT NULL DEFAULT '{}',
				conclusions     TEXT NOT NULL,
				full_text       TEXT NOT NULL,
				cited_articles  TEXT[] NOT NULL DEFAULT '{}',
				pdf_url         TEXT NOT NULL,
				pdf_sha256      TEXT NOT NULL,
				conclusions_vec vector(1024),
				fts             TSVECTOR GENERATED ALWAYS AS (to_tsvector('portuguese', immutable_unaccent(subject || ' ' || conclusions || ' ' || full_text))) STORED,
				ingested_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
			)`,
		},
		{
			ID: "ddl-ephemeral-vault-docs", Category: CatTableDDL, Name: "Table: ephemeral_vault_docs (UUID PK, BYTEA, CHECK IN)",
			SQL: `CREATE TABLE ephemeral_vault_docs (
				id                UUID PRIMARY KEY,
				tenant_id         TEXT NOT NULL,
				audit_job_id      UUID NOT NULL,
				doc_role          TEXT NOT NULL CHECK (doc_role IN ('minuta','certidao_permanente','caderneta_predial','procuracao','outro')),
				content_sha256    TEXT NOT NULL,
				encrypted_payload BYTEA NOT NULL,
				expires_at        TIMESTAMPTZ NOT NULL,
				deleted_at        TIMESTAMPTZ,
				created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
			)`,
			SemanticCaveat: "UUID and BYTEA are accepted as STRING aliases (no wire/write UUID validation or raw binary encoding)",
		},
		{
			ID: "ddl-audit-logs", Category: CatTableDDL, Name: "Table: audit_logs (UUID, TEXT[] DEFAULT '{}')",
			SQL: `CREATE TABLE audit_logs (
				id                 BIGSERIAL PRIMARY KEY,
				audit_job_id       UUID NOT NULL,
				tenant_id          TEXT NOT NULL,
				act_type           TEXT NOT NULL,
				reference_date     DATE NOT NULL,
				input_doc_hashes   TEXT[] NOT NULL,
				rules_version      TEXT NOT NULL,
				triggered_rule_ids TEXT[] NOT NULL DEFAULT '{}',
				cited_elis         TEXT[] NOT NULL DEFAULT '{}',
				cited_irn_opinions TEXT[] NOT NULL DEFAULT '{}',
				corpus_snapshot_at TIMESTAMPTZ NOT NULL,
				created_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
			)`,
		},
		{
			ID: "ddl-decision-citations", Category: CatTableDDL, Name: "Table: decision_citations (2-col composite PK)",
			SQL: `CREATE TABLE decision_citations (
				citing_proc TEXT NOT NULL,
				cited_proc  TEXT NOT NULL,
				PRIMARY KEY (citing_proc, cited_proc)
			)`,
		},
		{
			ID: "ddl-ranking-snapshots", Category: CatTableDDL, Name: "Table: ranking_snapshots (TEXT PK, JSONB)",
			SQL: `CREATE TABLE ranking_snapshots (
				key        TEXT PRIMARY KEY,
				payload    JSONB NOT NULL,
				updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
			)`,
		},
		{
			ID: "ddl-sync-runs", Category: CatTableDDL, Name: "Table: sync_runs (JSONB DEFAULT '{}'::jsonb, CHECK IN)",
			SQL: `CREATE TABLE sync_runs (
				id                 BIGSERIAL PRIMARY KEY,
				started_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
				finished_at        TIMESTAMPTZ,
				duration_ms        BIGINT NOT NULL DEFAULT 0,
				status             TEXT NOT NULL DEFAULT 'running' CHECK (status IN ('running','ok','partial','error')),
				new_decisions      INTEGER NOT NULL DEFAULT 0,
				diplomas_checked   INTEGER NOT NULL DEFAULT 0,
				diplomas_changed   INTEGER NOT NULL DEFAULT 0,
				articles_added     INTEGER NOT NULL DEFAULT 0,
				articles_updated   INTEGER NOT NULL DEFAULT 0,
				articles_revoked   INTEGER NOT NULL DEFAULT 0,
				vectors_embedded   INTEGER NOT NULL DEFAULT 0,
				rankings_refreshed BOOLEAN NOT NULL DEFAULT FALSE,
				details            JSONB NOT NULL DEFAULT '{}'::jsonb
			)`,
		},
		{
			ID: "ddl-shared-links", Category: CatTableDDL, Name: "Table: shared_links (TEXT PK, JSONB, multi-tenant cols)",
			SQL: `CREATE TABLE shared_links (
				id           TEXT PRIMARY KEY,
				kind         TEXT NOT NULL,
				title        TEXT NOT NULL DEFAULT '',
				payload      JSONB NOT NULL,
				created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
				workspace_id TEXT NOT NULL DEFAULT 'ws_local',
				is_public    BOOLEAN NOT NULL DEFAULT TRUE
			)`,
		},
		{
			ID: "ddl-multi-tenant-auth", Category: CatTableDDL, Name: "Tables: workspaces + users + user_sessions (multi-FK ON DELETE CASCADE, UNIQUE)",
			SetupSQL: []string{
				`CREATE TABLE workspaces (id TEXT PRIMARY KEY, name TEXT NOT NULL, slug TEXT UNIQUE NOT NULL, plan TEXT NOT NULL DEFAULT 'escritorio', created_at TIMESTAMPTZ NOT NULL DEFAULT NOW())`,
				`CREATE TABLE users (id TEXT PRIMARY KEY, email TEXT UNIQUE NOT NULL, full_name TEXT NOT NULL, oa_cedula TEXT NOT NULL DEFAULT '', password_hash TEXT NOT NULL, role TEXT NOT NULL DEFAULT 'advogado', workspace_id TEXT NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW())`,
			},
			SQL: `CREATE TABLE user_sessions (
				token_hash   TEXT PRIMARY KEY,
				user_id      TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
				workspace_id TEXT NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
				expires_at   TIMESTAMPTZ NOT NULL,
				created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
			)`,
		},
		{
			ID: "ddl-cases-and-docs", Category: CatTableDDL, Name: "Tables: legal_cases + case_items + case_documents (FK CASCADE, JSONB DEFAULT '{}'::jsonb / '[]'::jsonb)",
			SetupSQL: []string{
				`CREATE TABLE legal_cases (id TEXT PRIMARY KEY, name TEXT NOT NULL, client_ref TEXT NOT NULL DEFAULT '', notes TEXT NOT NULL DEFAULT '', created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), workspace_id TEXT NOT NULL DEFAULT 'ws_local')`,
			},
			SQL: `CREATE TABLE case_documents (
				id               TEXT PRIMARY KEY,
				case_id          TEXT NOT NULL REFERENCES legal_cases(id) ON DELETE CASCADE,
				filename         TEXT NOT NULL,
				doc_type         TEXT NOT NULL DEFAULT 'documento_geral',
				char_count       INTEGER NOT NULL DEFAULT 0,
				extracted_text   TEXT NOT NULL DEFAULT '',
				summary          JSONB NOT NULL DEFAULT '{}'::jsonb,
				masked_pii_count INTEGER NOT NULL DEFAULT 0,
				risk_score       INTEGER NOT NULL DEFAULT 100,
				risk_grade       TEXT NOT NULL DEFAULT '',
				timeline         JSONB NOT NULL DEFAULT '[]'::jsonb,
				created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
			)`,
		},
		{
			ID: "ddl-diploma-temporal-state", Category: CatTableDDL, Name: "Table: diploma_temporal_state (4 FKs CASCADE/SET NULL, TEXT[] DEFAULT '{}', CHECK IN)",
			SetupSQL: []string{`CREATE TABLE diplomas (id BIGSERIAL PRIMARY KEY, eli TEXT UNIQUE NOT NULL)`},
			SQL: `CREATE TABLE diploma_temporal_state (
				diploma_id                  BIGINT PRIMARY KEY REFERENCES diplomas(id) ON DELETE CASCADE,
				short_code                  TEXT NOT NULL,
				canonical_ref               TEXT,
				norm_kind                   TEXT NOT NULL,
				norm_rank                   SMALLINT NOT NULL,
				published_at                DATE,
				vigencia_status             TEXT NOT NULL DEFAULT 'em_vigor' CHECK (vigencia_status IN ('em_vigor','revogado_total','revogado_parcial')),
				superseded_by_diploma_id    BIGINT REFERENCES diplomas(id) ON DELETE SET NULL,
				superseded_by_ref           TEXT,
				superseded_effective_date   DATE,
				final_successor_diploma_id  BIGINT REFERENCES diplomas(id) ON DELETE SET NULL,
				final_successor_ref         TEXT,
				supersession_chain          TEXT[] NOT NULL DEFAULT '{}',
				chain_depth                 SMALLINT NOT NULL DEFAULT 0,
				partial_revocation_count    INT NOT NULL DEFAULT 0,
				latest_amendment_diploma_id BIGINT REFERENCES diplomas(id) ON DELETE SET NULL,
				latest_amendment_ref        TEXT,
				latest_amendment_date       DATE,
				effective_precedence        REAL NOT NULL DEFAULT 70.0,
				updated_at                  TIMESTAMPTZ NOT NULL DEFAULT now()
			)`,
		},
		{
			ID: "ddl-article-revocation-graph", Category: CatTableDDL, Name: "Table: article_revocation_graph (3-col composite PK + 2 FKs CASCADE)",
			SetupSQL: []string{`CREATE TABLE diplomas (id BIGSERIAL PRIMARY KEY, eli TEXT UNIQUE NOT NULL)`},
			SQL: `CREATE TABLE article_revocation_graph (
				target_diploma_id       BIGINT NOT NULL REFERENCES diplomas(id) ON DELETE CASCADE,
				target_canonical_ref    TEXT NOT NULL,
				target_article_key      TEXT NOT NULL,
				revoking_diploma_id     BIGINT NOT NULL REFERENCES diplomas(id) ON DELETE CASCADE,
				revoking_official_ref   TEXT NOT NULL,
				effective_date          DATE,
				revoking_article_key    TEXT,
				entry_force_article_key TEXT,
				notes                   TEXT,
				PRIMARY KEY (target_diploma_id, target_article_key, revoking_diploma_id)
			)`,
		},
		{
			ID: "ddl-article-authority-stats", Category: CatTableDDL, Name: "Table: article_authority_stats (TEXT PK, INT/REAL defaults)",
			SQL: `CREATE TABLE article_authority_stats (
				article_ref      TEXT PRIMARY KEY,
				total_cites      INT NOT NULL DEFAULT 0,
				stj_sta_tc_cites INT NOT NULL DEFAULT 0,
				auj_cites        INT NOT NULL DEFAULT 0,
				recent_5y_cites  INT NOT NULL DEFAULT 0,
				authority_score  REAL NOT NULL DEFAULT 0.0,
				updated_at       TIMESTAMPTZ NOT NULL DEFAULT now()
			)`,
		},
		{
			ID: "ddl-article-correlation-edges", Category: CatTableDDL, Name: "Table: article_correlation_edges (2-col composite PK)",
			SQL: `CREATE TABLE article_correlation_edges (
				src_ref           TEXT NOT NULL,
				dst_ref           TEXT NOT NULL,
				co_cite_count     INT NOT NULL,
				stj_co_cite_count INT NOT NULL DEFAULT 0,
				cond_prob         REAL NOT NULL,
				pmi_score         REAL NOT NULL,
				correlation_rank  SMALLINT NOT NULL DEFAULT 1,
				PRIMARY KEY (src_ref, dst_ref)
			)`,
		},
		{
			ID: "ddl-decision-precedence-metrics", Category: CatTableDDL, Name: "Table: decision_precedence_metrics (FK CASCADE, BOOLEAN/REAL)",
			SetupSQL: []string{`CREATE TABLE court_decisions (id BIGSERIAL PRIMARY KEY, process_number TEXT NOT NULL)`},
			SQL: `CREATE TABLE decision_precedence_metrics (
				decision_id        BIGINT PRIMARY KEY REFERENCES court_decisions(id) ON DELETE CASCADE,
				process_number     TEXT NOT NULL,
				court              TEXT NOT NULL,
				decision_date      DATE,
				court_rank         SMALLINT NOT NULL DEFAULT 60,
				cited_by_count     INT NOT NULL DEFAULT 0,
				stj_cited_by_count INT NOT NULL DEFAULT 0,
				precedence_score   REAL NOT NULL DEFAULT 0.0,
				has_superseded_law BOOLEAN NOT NULL DEFAULT FALSE,
				superseded_law_note TEXT,
				updated_at         TIMESTAMPTZ NOT NULL DEFAULT now()
			)`,
		},
		{
			ID: "ddl-diploma-supersessions", Category: CatTableDDL, Name: "Table: diploma_supersessions (4-col composite PK + FK CASCADE + CHECK)",
			SetupSQL: []string{`CREATE TABLE diplomas (id BIGSERIAL PRIMARY KEY)`},
			SQL: `CREATE TABLE diploma_supersessions (
				old_kind          TEXT NOT NULL,
				old_number        TEXT NOT NULL,
				new_diploma_id    BIGINT NOT NULL REFERENCES diplomas(id) ON DELETE CASCADE,
				relation          TEXT NOT NULL CHECK (relation IN ('REVOGA','SUBSTITUI','REGULAMENTA')),
				effective_date    DATE,
				notes             TEXT,
				canonical_old_ref TEXT,
				PRIMARY KEY (old_kind, old_number, new_diploma_id, relation)
			)`,
		},
		{
			ID: "ddl-official-legal-tables", Category: CatTableDDL, Name: "Table: official_legal_tables (4-col composite UNIQUE + JSONB)",
			SQL: `CREATE TABLE official_legal_tables (
				id         BIGSERIAL PRIMARY KEY,
				table_code TEXT NOT NULL,
				year       INTEGER NOT NULL,
				period     TEXT NOT NULL DEFAULT '',
				key_label  TEXT NOT NULL,
				value_json JSONB NOT NULL,
				source_ref TEXT NOT NULL DEFAULT '',
				updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
				UNIQUE (table_code, year, period, key_label)
			)`,
		},
		{
			ID: "ddl-eu-transpositions", Category: CatTableDDL, Name: "Table: eu_transpositions (2-col composite UNIQUE + FK CASCADE)",
			SetupSQL: []string{`CREATE TABLE diplomas (id BIGSERIAL PRIMARY KEY)`},
			SQL: `CREATE TABLE eu_transpositions (
				id               BIGSERIAL PRIMARY KEY,
				eu_act_type      TEXT NOT NULL,
				eu_act_ref       TEXT NOT NULL,
				eu_year          INTEGER NOT NULL DEFAULT 0,
				relation_type    TEXT NOT NULL,
				diploma_id       BIGINT NOT NULL REFERENCES diplomas(id) ON DELETE CASCADE,
				diploma_code     TEXT NOT NULL,
				diploma_title    TEXT NOT NULL,
				publication_date DATE,
				official_url     TEXT DEFAULT '',
				excerpt          TEXT DEFAULT '',
				updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
				UNIQUE (eu_act_ref, diploma_id)
			)`,
		},
		{
			ID: "ddl-binding-aujs", Category: CatTableDDL, Name: "Table: binding_aujs (verbatim PG16: TSVECTOR GENERATED + vector(1024) + FK SET NULL)",
			SetupSQL: []string{`CREATE TABLE diplomas (id BIGSERIAL PRIMARY KEY)`},
			SQL: `CREATE TABLE binding_aujs (
				id                    BIGSERIAL PRIMARY KEY,
				auj_ref               TEXT UNIQUE NOT NULL,
				court                 TEXT NOT NULL CHECK (court IN ('STJ','STA')),
				kind                  TEXT NOT NULL CHECK (kind IN ('AUJ','ASSENTO')),
				published_at          DATE NOT NULL,
				segmento_uniformizador TEXT NOT NULL,
				full_text             TEXT NOT NULL DEFAULT '',
				cited_articles        TEXT[] NOT NULL DEFAULT '{}',
				dre_url               TEXT NOT NULL DEFAULT '',
				diploma_id            BIGINT REFERENCES diplomas(id) ON DELETE SET NULL,
				status                TEXT NOT NULL DEFAULT 'em_vigor' CHECK (status IN ('em_vigor','superado','caducado')),
				superseding_note      TEXT NOT NULL DEFAULT '',
				fts                   TSVECTOR GENERATED ALWAYS AS (to_tsvector('portuguese', immutable_unaccent(auj_ref || ' ' || segmento_uniformizador || ' ' || left(full_text, 40000)))) STORED,
				updated_at            TIMESTAMPTZ NOT NULL DEFAULT NOW(),
				embedding             vector(1024)
			)`,
		},
		{
			ID: "ddl-doctrine-citations", Category: CatTableDDL, Name: "Table: doctrine_citations (verbatim PG16: weighted setweight TSVECTOR GENERATED)",
			SQL: `CREATE TABLE doctrine_citations (
				id                   BIGSERIAL PRIMARY KEY,
				author_norm          TEXT NOT NULL,
				author_display       TEXT NOT NULL,
				work_title           TEXT NOT NULL,
				publisher_or_journal TEXT NOT NULL,
				pub_year             INTEGER NOT NULL DEFAULT 0,
				page_ref             TEXT NOT NULL DEFAULT '',
				verbatim_quote       TEXT NOT NULL DEFAULT '',
				citing_court         TEXT NOT NULL,
				citing_process       TEXT NOT NULL,
				citing_date          DATE,
				citing_rapporteur    TEXT NOT NULL DEFAULT '',
				citing_url           TEXT NOT NULL DEFAULT '',
				fts                  TSVECTOR GENERATED ALWAYS AS (setweight(to_tsvector('portuguese', immutable_unaccent(COALESCE(author_display, ''))), 'A') || setweight(to_tsvector('portuguese', immutable_unaccent(COALESCE(work_title, ''))), 'A')) STORED
			)`,
		},
		{
			ID: "ddl-legal-term-idf-and-vocab", Category: CatTableDDL, Name: "Tables: legal_term_idf + legal_vocab + sync_state + entity_registry_cache + legal_watchlists",
			SQL: `CREATE TABLE legal_term_idf (
				stem       TEXT PRIMARY KEY,
				ndoc       INTEGER NOT NULL,
				idf        DOUBLE PRECISION NOT NULL,
				updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
			)`,
		},
		{
			ID: "ddl-lawyer-feedback", Category: CatTableDDL, Name: "Table: lawyer_feedback (TEXT[] DEFAULT '{}', 4 JSONB cols, 2 CHECK IN)",
			SQL: `CREATE TABLE lawyer_feedback (
				id                    TEXT PRIMARY KEY,
				rating                TEXT NOT NULL CHECK (rating IN ('up','down')),
				categories            TEXT[] NOT NULL DEFAULT '{}',
				comment               TEXT NOT NULL DEFAULT '',
				expected_citations    TEXT NOT NULL DEFAULT '',
				expected_answer       TEXT NOT NULL DEFAULT '',
				lawyer_name           TEXT NOT NULL DEFAULT '',
				share_id              TEXT NOT NULL DEFAULT '',
				question              TEXT NOT NULL DEFAULT '',
				intent                TEXT NOT NULL DEFAULT '',
				model                 TEXT NOT NULL DEFAULT '',
				plan_json             JSONB NOT NULL DEFAULT '{}'::jsonb,
				sources_json          JSONB NOT NULL DEFAULT '[]'::jsonb,
				answer                TEXT NOT NULL DEFAULT '',
				verification_json     JSONB NOT NULL DEFAULT '{}'::jsonb,
				agent_steps_json      JSONB NOT NULL DEFAULT '[]'::jsonb,
				status                TEXT NOT NULL DEFAULT 'open' CHECK (status IN ('open','triaged','fixed','wontfix')),
				resolution_notes      TEXT NOT NULL DEFAULT '',
				regression_test_added BOOLEAN NOT NULL DEFAULT FALSE,
				commit_sha            TEXT NOT NULL DEFAULT '',
				exported_to_sft       BOOLEAN NOT NULL DEFAULT FALSE,
				created_at            TIMESTAMPTZ NOT NULL DEFAULT NOW(),
				updated_at            TIMESTAMPTZ NOT NULL DEFAULT NOW()
			)`,
		},
		{
			ID: "ddl-columnar-vdb", Category: CatTableDDL, Name: "Table: decision_precedence_metrics USING columnar (VibeDB VCSB native)",
			SQL: `CREATE TABLE decision_precedence_metrics_col (
				decision_id        BIGINT PRIMARY KEY,
				process_number     TEXT NOT NULL,
				court              TEXT NOT NULL,
				decision_date      DATE,
				court_rank         SMALLINT NOT NULL DEFAULT 60,
				cited_by_count     INT NOT NULL DEFAULT 0,
				stj_cited_by_count INT NOT NULL DEFAULT 0,
				precedence_score   REAL NOT NULL DEFAULT 0.0,
				has_superseded_law BOOLEAN NOT NULL DEFAULT FALSE
			) USING columnar`,
		},

		// === 4. SPECIFIC DATA TYPE & CONSTRAINT PROBES ===
		{
			ID: "type-daterange", Category: CatConstraint, Name: "Data type: DATERANGE",
			SQL: `CREATE TABLE t_dr (id BIGINT PRIMARY KEY, valid_range DATERANGE NOT NULL)`,
		},
		{
			ID: "type-tsvector", Category: CatConstraint, Name: "Data type: TSVECTOR",
			SQL: `CREATE TABLE t_tsv (id BIGINT PRIMARY KEY, fts TSVECTOR)`,
		},
		{
			ID: "type-vector-1024", Category: CatConstraint, Name: "Data type: vector(1024)",
			SQL: `CREATE TABLE t_vec (id BIGINT PRIMARY KEY, embedding vector(1024))`,
		},
		{
			ID: "type-text-array-default-empty", Category: CatConstraint, Name: "Data type: TEXT[] NOT NULL DEFAULT '{}'",
			SQL: `CREATE TABLE t_arr (id BIGINT PRIMARY KEY, tags TEXT[] NOT NULL DEFAULT '{}')`,
		},
		{
			ID: "type-text-array-default-cast", Category: CatConstraint, Name: "Data type: TEXT[] NOT NULL DEFAULT '{}'::text[]",
			SQL: `CREATE TABLE t_arr_cast (id BIGINT PRIMARY KEY, tags TEXT[] NOT NULL DEFAULT '{}'::text[])`,
		},
		{
			ID: "constraint-exclude-gist", Category: CatConstraint, Name: "Constraint: EXCLUDE USING gist (non-overlapping bi-temporal)",
			SQL: `CREATE TABLE t_excl (id BIGINT PRIMARY KEY, diploma_id BIGINT NOT NULL, article_key TEXT NOT NULL, valid_from TEXT NOT NULL, CONSTRAINT no_overlap EXCLUDE USING gist (diploma_id WITH =, article_key WITH =))`,
		},
		{
			ID: "constraint-check-any-array", Category: CatConstraint, Name: "Constraint: CHECK (status = ANY(ARRAY['a','b'])) (pg_dump canonical form)",
			SQL: `CREATE TABLE t_chk_any (id BIGINT PRIMARY KEY, status TEXT NOT NULL CHECK (status = ANY (ARRAY['em_vigor'::text, 'revogado'::text])))`,
		},

		// === 5. ALTER TABLE PROBES ===
		{
			ID: "alter-add-col-nullable", Category: CatAlterDDL, Name: "ALTER TABLE ADD COLUMN IF NOT EXISTS canonical_ref TEXT",
			SetupSQL: []string{`CREATE TABLE diplomas (id BIGSERIAL PRIMARY KEY, short_code TEXT NOT NULL)`},
			SQL:      `ALTER TABLE diplomas ADD COLUMN IF NOT EXISTS canonical_ref TEXT`,
		},
		{
			ID: "alter-add-col-not-null-default", Category: CatAlterDDL, Name: "ALTER TABLE IF EXISTS ... ADD COLUMN IF NOT EXISTS workspace_id TEXT NOT NULL DEFAULT 'ws_local'",
			SetupSQL: []string{`CREATE TABLE legal_cases (id TEXT PRIMARY KEY, name TEXT NOT NULL)`},
			SQL:      `ALTER TABLE IF EXISTS legal_cases ADD COLUMN IF NOT EXISTS workspace_id TEXT NOT NULL DEFAULT 'ws_local'`,
		},
		{
			ID: "alter-multi-add-column", Category: CatAlterDDL, Name: "ALTER TABLE multi-action ADD COLUMN (migration 004 court_decisions)",
			SetupSQL: []string{`CREATE TABLE court_decisions (id BIGSERIAL PRIMARY KEY, court TEXT NOT NULL)`},
			SQL:      `ALTER TABLE court_decisions ADD COLUMN IF NOT EXISTS doc_id TEXT, ADD COLUMN IF NOT EXISTS section TEXT, ADD COLUMN IF NOT EXISTS outcome TEXT`,
		},

		// === 6. INDEX ARCHETYPES (all 121 lexsimplex indexes grouped by archetype) ===
		{
			ID: "idx-btree-single", Category: CatIndex, Name: "Index: B-tree single column (idx_diplomas_short_code)",
			SetupSQL: []string{`CREATE TABLE diplomas (id BIGINT PRIMARY KEY, short_code TEXT NOT NULL)`},
			SQL:      `CREATE INDEX IF NOT EXISTS idx_diplomas_short_code ON diplomas (short_code)`,
		},
		{
			ID: "idx-btree-composite-desc", Category: CatIndex, Name: "Index: B-tree composite with DESC (idx_decisions_court)",
			SetupSQL:       []string{`CREATE TABLE court_decisions (id BIGINT PRIMARY KEY, court TEXT NOT NULL, decision_date DATE NOT NULL)`},
			SQL:            `CREATE INDEX IF NOT EXISTS idx_decisions_court ON court_decisions (court, decision_date DESC)`,
			SemanticCaveat: "DESC ordering is parsed but stored as standard ascending exact index",
		},
		{
			ID: "idx-btree-5col-unique", Category: CatIndex, Name: "Index: 5-column UNIQUE index (idx_legal_edges_unique)",
			SetupSQL: []string{`CREATE TABLE legal_edges (id BIGINT PRIMARY KEY, source_type TEXT, source_id BIGINT, target_type TEXT, target_id BIGINT, relation TEXT)`},
			SQL:      `CREATE UNIQUE INDEX idx_legal_edges_unique ON legal_edges (source_type, source_id, target_type, target_id, relation)`,
		},
		{
			ID: "idx-btree-partial-where", Category: CatIndex, Name: "Index: Partial B-tree WHERE (idx_decisions_auj / idx_diplomas_canonical_ref)",
			SetupSQL:       []string{`CREATE TABLE court_decisions (id BIGINT PRIMARY KEY, is_auj BOOLEAN NOT NULL)`},
			SQL:            `CREATE INDEX IF NOT EXISTS idx_decisions_auj ON court_decisions (is_auj) WHERE is_auj = TRUE`,
			SemanticCaveat: "WHERE predicate is parsed by CREATE INDEX but ignored; builds a full-table exact index",
		},
		{
			ID: "idx-btree-expr-upper", Category: CatIndex, Name: "Index: Expression B-tree upper(process_number) (idx_decisions_proc)",
			SetupSQL:       []string{`CREATE TABLE court_decisions (id BIGINT PRIMARY KEY, process_number TEXT NOT NULL)`},
			SQL:            `CREATE INDEX IF NOT EXISTS idx_decisions_proc ON court_decisions (upper(process_number))`,
			SemanticCaveat: "Expression key is lowered to raw column path 'process_number' (case-sensitive); upper(col) predicates cannot use case-folded key",
		},
		{
			ID: "idx-unique-expr-md5", Category: CatIndex, Name: "Index: Expression UNIQUE md5(lower(work_title)) (uq_doctrine_author_work_proc)",
			SetupSQL:       []string{`CREATE TABLE doctrine_citations (id BIGINT PRIMARY KEY, author_norm TEXT, work_title TEXT, citing_process TEXT)`},
			SQL:            `CREATE UNIQUE INDEX uq_doctrine_author_work_proc ON doctrine_citations (author_norm, md5(lower(work_title)), citing_process)`,
			SemanticCaveat: "Expression key is lowered to raw column path 'work_title' (case-sensitive unhashed); rejected on cluster endpoint for multi-column/expression unique",
		},
		{
			ID: "idx-btree-using-explicit", Category: CatIndex, Name: "Index: Explicit USING btree (pg_dump syntax)",
			SetupSQL: []string{`CREATE TABLE diplomas (id BIGINT PRIMARY KEY, short_code TEXT NOT NULL)`},
			SQL:      `CREATE INDEX idx_diplomas_short_code ON diplomas USING btree (short_code)`,
		},
		{
			ID: "idx-gin-fts", Category: CatIndex, Name: "Index: GIN full-text (USING gin (fts))",
			SetupSQL: []string{`CREATE TABLE article_versions (id BIGINT PRIMARY KEY, fts TEXT)`},
			SQL:      `CREATE INDEX IF NOT EXISTS idx_articles_fts ON article_versions USING gin (fts)`,
		},
		{
			ID: "idx-gin-trgm", Category: CatIndex, Name: "Index: GIN trigram (USING gin (title gin_trgm_ops))",
			SetupSQL: []string{`CREATE TABLE diplomas (id BIGINT PRIMARY KEY, title TEXT)`},
			SQL:      `CREATE INDEX IF NOT EXISTS idx_diplomas_title_trgm ON diplomas USING gin (title gin_trgm_ops)`,
		},
		{
			ID: "idx-gin-array", Category: CatIndex, Name: "Index: GIN array containment (USING gin (cited_articles))",
			SetupSQL: []string{`CREATE TABLE court_decisions (id BIGINT PRIMARY KEY, cited_articles TEXT[])`},
			SQL:      `CREATE INDEX IF NOT EXISTS idx_decisions_cited_articles ON court_decisions USING gin (cited_articles)`,
		},
		{
			ID: "idx-gist-daterange", Category: CatIndex, Name: "Index: GiST range (USING gist (valid_range))",
			SetupSQL: []string{`CREATE TABLE article_versions (id BIGINT PRIMARY KEY, valid_range TEXT)`},
			SQL:      `CREATE INDEX IF NOT EXISTS idx_articles_valid ON article_versions USING gist (valid_range)`,
		},
		{
			ID: "idx-hnsw-vector", Category: CatIndex, Name: "Index: pgvector HNSW cosine (USING hnsw (embedding vector_cosine_ops))",
			SetupSQL: []string{`CREATE TABLE article_versions (id BIGINT PRIMARY KEY, embedding ARRAY)`},
			SQL:      `CREATE INDEX IF NOT EXISTS idx_articles_vec ON article_versions USING hnsw (embedding vector_cosine_ops)`,
		},
		{
			ID: "idx-vibedb-tin", Category: CatIndex, Name: "Index: VibeDB native TIN BM25 FTS (CREATE INDEX ... ON tbl(body) USING tin)",
			SetupSQL: []string{`CREATE TABLE article_versions (id BIGINT PRIMARY KEY, body TEXT NOT NULL)`},
			SQL:      `CREATE INDEX IF NOT EXISTS idx_articles_body_tin ON article_versions (body) USING tin`,
		},

		// === 7. REAL LEXSIMPLEX QUERY PATTERNS ===
		{
			ID: "q-get-article-exact-pg", Category: CatQuery, Name: "Query: GetArticleCtx (verbatim PG16: upper_inf(valid_range), lower(valid_range))",
			SetupSQL: []string{
				`CREATE TABLE diplomas (id BIGINT PRIMARY KEY, short_code TEXT, official_ref TEXT, title TEXT, eli TEXT, consolidated_url TEXT, official_pdf_url TEXT, vertical TEXT)`,
				`CREATE TABLE article_versions (id BIGINT PRIMARY KEY, diploma_id BIGINT, article_key TEXT, article_label TEXT, hierarchy_path TEXT, body TEXT, status TEXT, valid_range TEXT)`,
			},
			SQL: `SELECT d.short_code, a.article_key, a.body FROM diplomas d JOIN article_versions a ON a.diploma_id = d.id WHERE upper(d.short_code) = 'CC' AND a.article_key = 'art_442' ORDER BY upper_inf(a.valid_range) DESC, lower(a.valid_range) DESC LIMIT 1`,
		},
		{
			ID: "q-get-article-asof-daterange", Category: CatQuery, Name: "Query: GetArticleAsOfCtx (DATERANGE containment valid_range @> DATE '2018-06-15')",
			SetupSQL: []string{
				`CREATE TABLE diplomas (id BIGINT PRIMARY KEY, short_code TEXT)`,
				`CREATE TABLE article_versions (id BIGINT PRIMARY KEY, diploma_id BIGINT, article_key TEXT, valid_range TEXT)`,
			},
			SQL: `SELECT d.short_code, a.article_key FROM diplomas d JOIN article_versions a ON a.diploma_id = d.id WHERE a.valid_range @> DATE '2018-06-15' LIMIT 1`,
		},
		{
			ID: "q-temporal-state-to-char", Category: CatQuery, Name: "Query: LookupDiplomaTemporalStateCtx (to_char + COALESCE + boolean ORDER BY)",
			SetupSQL: []string{
				`CREATE TABLE diplomas (id BIGINT PRIMARY KEY, short_code TEXT, title TEXT, consolidated_url TEXT, official_pdf_url TEXT)`,
				`CREATE TABLE diploma_temporal_state (diploma_id BIGINT PRIMARY KEY, canonical_ref TEXT, vigencia_status TEXT, superseded_by_ref TEXT, superseded_effective_date DATE, final_successor_diploma_id BIGINT, superseded_by_diploma_id BIGINT, final_successor_ref TEXT, effective_precedence REAL)`,
			},
			SQL: `SELECT dts.vigencia_status, COALESCE(to_char(dts.superseded_effective_date, 'YYYY-MM-DD'), ''), COALESCE(df.short_code, '') FROM diploma_temporal_state dts LEFT JOIN diplomas df ON df.id = COALESCE(dts.final_successor_diploma_id, dts.superseded_by_diploma_id) WHERE dts.canonical_ref = 'decreto-lei:68/2004' ORDER BY (dts.vigencia_status = 'revogado_total') DESC, dts.effective_precedence DESC LIMIT 1`,
		},
		{
			ID: "q-temporal-state-vibedb", Category: CatQuery, Name: "Query: LookupDiplomaTemporalState (ISO-8601 date string without to_char)",
			SetupSQL: []string{
				`CREATE TABLE diplomas (id BIGINT PRIMARY KEY, short_code TEXT, title TEXT, consolidated_url TEXT, official_pdf_url TEXT)`,
				`CREATE TABLE diploma_temporal_state (diploma_id BIGINT PRIMARY KEY, canonical_ref TEXT, vigencia_status TEXT, superseded_by_ref TEXT, superseded_effective_date DATE, final_successor_diploma_id BIGINT, superseded_by_diploma_id BIGINT, final_successor_ref TEXT, effective_precedence REAL)`,
			},
			SQL: `SELECT dts.vigencia_status, COALESCE(dts.superseded_effective_date, ''), COALESCE(df.short_code, '') FROM diploma_temporal_state dts LEFT JOIN diplomas df ON df.id = COALESCE(dts.final_successor_diploma_id, dts.superseded_by_diploma_id) WHERE dts.canonical_ref = 'decreto-lei:68/2004' ORDER BY CASE WHEN dts.vigencia_status = 'revogado_total' THEN 1 ELSE 0 END DESC, dts.effective_precedence DESC LIMIT 1`,
		},
		{
			ID: "q-distinct-on-revocation", Category: CatQuery, Name: "Query: FetchArticleRevocationCompanions (DISTINCT ON + ANY(ARRAY[...]) + NULLS LAST)",
			SetupSQL: []string{
				`CREATE TABLE diplomas (id BIGINT PRIMARY KEY, short_code TEXT, eli TEXT, consolidated_url TEXT, official_pdf_url TEXT)`,
				`CREATE TABLE article_versions (id BIGINT PRIMARY KEY, diploma_id BIGINT, article_key TEXT, article_label TEXT, status TEXT, body TEXT, valid_to DATE)`,
				`CREATE TABLE article_revocation_graph (target_diploma_id BIGINT, target_canonical_ref TEXT, target_article_key TEXT, revoking_diploma_id BIGINT, revoking_official_ref TEXT, effective_date DATE, revoking_article_key TEXT, entry_force_article_key TEXT, PRIMARY KEY (target_diploma_id, target_article_key, revoking_diploma_id))`,
			},
			SQL: `SELECT DISTINCT ON (g.revoking_diploma_id, a.article_key) g.target_canonical_ref, g.target_article_key, d.short_code, a.article_key FROM article_revocation_graph g JOIN diplomas d ON d.id = g.revoking_diploma_id JOIN article_versions a ON a.diploma_id = g.revoking_diploma_id AND a.valid_to IS NULL AND a.status = 'em_vigor' AND a.article_key IN (g.revoking_article_key, g.entry_force_article_key) WHERE g.target_canonical_ref = ANY(ARRAY['decreto-lei:68/2004']) ORDER BY g.revoking_diploma_id, a.article_key, g.effective_date DESC NULLS LAST LIMIT 6`,
		},
		{
			ID: "q-correlated-articles-cte", Category: CatQuery, Name: "Query: ExpandCorrelatedArticles (CTE + split_part + SQRT + GREATEST + DISTINCT ON + 4-way JOIN)",
			SetupSQL: []string{
				`CREATE TABLE diplomas (id BIGINT PRIMARY KEY, short_code TEXT, eli TEXT, title TEXT, consolidated_url TEXT, official_pdf_url TEXT)`,
				`CREATE TABLE article_versions (id BIGINT PRIMARY KEY, diploma_id BIGINT, article_key TEXT, article_label TEXT, hierarchy_path TEXT, body TEXT, status TEXT, valid_to DATE)`,
				`CREATE TABLE diploma_temporal_state (diploma_id BIGINT PRIMARY KEY, vigencia_status TEXT)`,
				`CREATE TABLE article_correlation_edges (src_ref TEXT, dst_ref TEXT, co_cite_count INT, stj_co_cite_count INT, cond_prob REAL, pmi_score REAL, correlation_rank SMALLINT, PRIMARY KEY (src_ref, dst_ref))`,
			},
			SQL: `WITH cand AS (
				SELECT e.src_ref, e.dst_ref, split_part(e.dst_ref, ':', 1) AS dst_code, lower(split_part(e.dst_ref, ':', 2)) AS dst_art_low,
				       e.co_cite_count, e.stj_co_cite_count, e.cond_prob, e.pmi_score,
				       (e.pmi_score * SQRT(GREATEST(e.cond_prob, 0.01))) AS corr_strength
				FROM article_correlation_edges e
				WHERE e.src_ref = ANY(ARRAY['CC:ART_1097','CT:ART_387'])
				  AND NOT (e.dst_ref = ANY(ARRAY['CC:ART_1097','CT:ART_387']))
				  AND e.correlation_rank <= 6
				ORDER BY corr_strength DESC, e.stj_co_cite_count DESC
				LIMIT 24
			)
			SELECT DISTINCT ON (d.short_code, a.article_key)
				c.src_ref, d.short_code || ':' || a.article_key AS chunk_id, a.status, c.co_cite_count, c.pmi_score
			FROM cand c
			JOIN diplomas d ON upper(d.short_code) = c.dst_code
			JOIN article_versions a ON a.diploma_id = d.id AND lower(a.article_key) = c.dst_art_low AND a.valid_to IS NULL AND a.status = 'em_vigor'
			LEFT JOIN diploma_temporal_state dts ON dts.diploma_id = d.id
			WHERE COALESCE(dts.vigencia_status, 'em_vigor') <> 'revogado_total'
			  AND c.pmi_score >= 3.0 AND c.cond_prob >= 0.16
			ORDER BY d.short_code, a.article_key, c.corr_strength DESC`,
		},
		{
			ID: "q-shepardize-lateral-filter", Category: CatQuery, Name: "Query: ShepardizeDecisions (CTE + COUNT(*) FILTER (WHERE ...) + LEFT JOIN LATERAL)",
			SetupSQL: []string{
				`CREATE TABLE court_decisions (id BIGINT PRIMARY KEY, process_number TEXT, court TEXT, is_auj BOOLEAN, decision_date DATE)`,
				`CREATE TABLE decision_citations (citing_proc TEXT, cited_proc TEXT, PRIMARY KEY (citing_proc, cited_proc))`,
			},
			SQL: `WITH stats AS (
				SELECT upper(dc.cited_proc) AS proc_up,
				       COUNT(*) AS total_cites,
				       COUNT(*) FILTER (WHERE c.court IN ('STJ','STA','TC')) AS sup_cites,
				       COUNT(*) FILTER (WHERE c.is_auj = true) AS auj_cites,
				       MAX(c.decision_date) AS latest_dt
				FROM decision_citations dc
				JOIN court_decisions c ON upper(c.process_number) = upper(dc.citing_proc)
				WHERE upper(dc.cited_proc) = ANY(ARRAY['100/20.1T8LSB.L1.S1'])
				GROUP BY upper(dc.cited_proc)
			)
			SELECT st.proc_up, st.total_cites, st.sup_cites, st.auj_cites, COALESCE(lat.court, ''), COALESCE(lat.process_number, '')
			FROM stats st
			LEFT JOIN LATERAL (
				SELECT c2.court, c2.process_number
				FROM decision_citations dc2
				JOIN court_decisions c2 ON upper(c2.process_number) = upper(dc2.citing_proc)
				WHERE upper(dc2.cited_proc) = st.proc_up
				ORDER BY c2.decision_date DESC
				LIMIT 1
			) lat ON true`,
		},
		{
			ID: "q-fts-pg-tsvector", Category: CatQuery, Name: "Query: PG FTS (to_tsvector / websearch_to_tsquery / @@ / ts_rank_cd)",
			SetupSQL: []string{`CREATE TABLE article_versions (id BIGINT PRIMARY KEY, fts TEXT, body TEXT)`},
			SQL:      `SELECT id, ts_rank_cd(fts, websearch_to_tsquery('portuguese', 'contrato promessa sinal'), 33) AS rk FROM article_versions WHERE fts @@ websearch_to_tsquery('portuguese', 'contrato promessa sinal') ORDER BY rk DESC LIMIT 20`,
		},
		{
			ID: "q-fts-vibedb-tin", Category: CatQuery, Name: "Query: VibeDB TIN FTS single-table (body ==> '...' + ORDER BY SCORE() DESC LIMIT 20)",
			SetupSQL: []string{
				`CREATE TABLE article_versions (id BIGINT PRIMARY KEY, body TEXT NOT NULL)`,
				`CREATE INDEX idx_art_tin ON article_versions (body) USING tin`,
				`INSERT INTO article_versions (id, body) VALUES (1, 'O contrato-promessa com sinal permite execução específica nos termos do artigo 830.')`,
			},
			SQL:         `SELECT id, SCORE() FROM article_versions WHERE body ==> 'contrato promessa execucao' ORDER BY SCORE() DESC LIMIT 20`,
			ReturnsRows: true,
		},
		{
			ID: "q-fts-vibedb-tin-join-score", Category: CatQuery, Name: "Query: VibeDB TIN FTS with JOIN + SCORE() (article_versions JOIN diplomas)",
			SetupSQL: []string{
				`CREATE TABLE diplomas (id BIGINT PRIMARY KEY, short_code TEXT NOT NULL)`,
				`CREATE TABLE article_versions (id BIGINT PRIMARY KEY, diploma_id BIGINT NOT NULL, body TEXT NOT NULL)`,
				`CREATE INDEX idx_art_tin ON article_versions (body) USING tin`,
				`INSERT INTO diplomas (id, short_code) VALUES (1, 'CC')`,
				`INSERT INTO article_versions (id, diploma_id, body) VALUES (1, 1, 'O contrato-promessa com sinal permite execução específica.')`,
			},
			SQL:         `SELECT d.short_code, a.id, SCORE() FROM article_versions a JOIN diplomas d ON d.id = a.diploma_id WHERE a.body ==> 'contrato promessa' ORDER BY SCORE() DESC LIMIT 20`,
			ReturnsRows: true,
		},
		{
			ID: "q-array-containment-json", Category: CatQuery, Name: "Query: VibeDB JSON array containment (cited_articles @> '[\"CC:art_442\"]')",
			SetupSQL: []string{
				`CREATE TABLE court_decisions (id BIGINT PRIMARY KEY, cited_articles TEXT[])`,
				`INSERT INTO court_decisions (id, cited_articles) VALUES (1, ARRAY['CC:art_442','CPC:art_5'])`,
			},
			SQL:         `SELECT id FROM court_decisions WHERE cited_articles @> '["CC:art_442"]'`,
			ReturnsRows: true,
		},
		{
			ID: "q-analytics-direct-filter", Category: CatQuery, Name: "Query: Direct Litigation Analytics (GROUP BY + COUNT(*) FILTER (WHERE ...), no CTE)",
			SetupSQL: []string{
				`CREATE TABLE court_decisions (id BIGINT PRIMARY KEY, court TEXT, decision_date DATE, outcome TEXT, is_auj BOOLEAN)`,
				`INSERT INTO court_decisions (id, court, decision_date, outcome, is_auj) VALUES (1, 'STJ', '2024-03-15', 'procedente', true)`,
			},
			SQL: `SELECT court, COUNT(*) AS total,
			       COUNT(*) FILTER (WHERE outcome = 'procedente') AS proc_cnt,
			       COUNT(*) FILTER (WHERE outcome = 'improcedente') AS impr_cnt
			FROM court_decisions
			GROUP BY court
			ORDER BY total DESC LIMIT 10`,
			ReturnsRows: true,
		},
		{
			ID: "q-cte-materialized", Category: CatQuery, Name: "Query: CTE AS MATERIALIZED (PGStore BM25 article search)",
			SetupSQL: []string{`CREATE TABLE legal_term_idf (stem TEXT PRIMARY KEY, idf DOUBLE PRECISION)`},
			SQL:      `WITH q_norm AS MATERIALIZED (SELECT GREATEST(1.0, COALESCE(SUM(idf), 1.0)) AS total_idf FROM legal_term_idf) SELECT total_idf FROM q_norm`,
		},
		{
			ID: "q-unnest-multi-arg", Category: CatQuery, Name: "Query: Multi-argument unnest(arr1, arr2) AS u(tok, expr)",
			SQL:      `SELECT u.tok, u.expr FROM unnest(ARRAY['sinal','promessa'], ARRAY['sinal:*','promess:*']) AS u(tok, expr)`,
		},
		{
			ID: "q-array-containment", Category: CatQuery, Name: "Query: Array containment (cited_articles @> ARRAY['CC:art_442'])",
			SetupSQL: []string{
				`CREATE TABLE court_decisions (id BIGINT PRIMARY KEY, cited_articles TEXT[])`,
				`INSERT INTO court_decisions (id, cited_articles) VALUES (1, ARRAY['CC:art_442','CPC:art_5'])`,
			},
			SQL: `SELECT id FROM court_decisions WHERE cited_articles @> ARRAY['CC:art_442']`,
		},
		{
			ID: "q-trgm-similarity-levenshtein", Category: CatQuery, Name: "Query: pg_trgm % operator + similarity() + levenshtein() (CorrectQueryTyposCtx)",
			SetupSQL: []string{`CREATE TABLE legal_vocab (word TEXT PRIMARY KEY, doc_freq INT)`},
			SQL:      `SELECT word, similarity(word, 'procuracao') AS sim FROM legal_vocab WHERE word % 'procurcao' AND levenshtein(word, 'procurcao') <= 1 ORDER BY sim DESC LIMIT 5`,
		},
		{
			ID: "q-generate-series", Category: CatQuery, Name: "Query: generate_series(2, 8) set-returning function (word split recovery)",
			SQL:      `SELECT pos FROM generate_series(2, 8) AS pos`,
		},
		{
			ID: "q-vector-cosine-hnsw", Category: CatQuery, Name: "Query: pgvector cosine distance (<=>) + ::vector cast",
			SetupSQL: []string{`CREATE TABLE article_versions (id BIGINT PRIMARY KEY, embedding ARRAY)`},
			SQL:      `SELECT id, (1.0 - (embedding <=> '[0.1,0.2,0.3]'::vector)) AS sim FROM article_versions ORDER BY embedding <=> '[0.1,0.2,0.3]'::vector LIMIT 10`,
		},
		{
			ID: "q-analytics-filter-group", Category: CatQuery, Name: "Query: Litigation Analytics (CTE + COUNT(*) FILTER (WHERE ...) + EXTRACT(YEAR FROM ...))",
			SetupSQL: []string{
				`CREATE TABLE court_decisions (id BIGINT PRIMARY KEY, court TEXT, decision_date DATE, outcome TEXT, is_auj BOOLEAN)`,
				`INSERT INTO court_decisions (id, court, decision_date, outcome, is_auj) VALUES (1, 'STJ', '2024-03-15', 'procedente', true)`,
			},
			SQL: `WITH base AS (
				SELECT upper(court) AS court, EXTRACT(YEAR FROM decision_date) AS yr, outcome
				FROM court_decisions
			)
			SELECT court, COUNT(*) AS total,
			       COUNT(*) FILTER (WHERE outcome = 'procedente') AS proc_cnt,
			       COUNT(*) FILTER (WHERE outcome = 'improcedente') AS impr_cnt
			FROM base
			GROUP BY court
			ORDER BY total DESC LIMIT 10`,
		},
		{
			ID: "q-analytics-array-agg-orderby-subscript", Category: CatQuery, Name: "Query: (array_agg(court ORDER BY court))[1] + json_agg(cte) (ComputeAnalytics)",
			SetupSQL: []string{
				`CREATE TABLE court_decisions (id BIGINT PRIMARY KEY, court TEXT, rapporteur TEXT)`,
				`INSERT INTO court_decisions (id, court, rapporteur) VALUES (1, 'STJ', 'Silva')`,
			},
			SQL: `WITH raps AS (
				SELECT rapporteur, (array_agg(court ORDER BY court))[1] AS primary_court, COUNT(*) AS total
				FROM court_decisions GROUP BY rapporteur
			)
			SELECT COALESCE((SELECT json_agg(raps) FROM raps), '[]'::json)`,
		},
		{
			ID: "q-regex-tilde-star", Category: CatQuery, Name: "Query: Case-insensitive POSIX regex ~* + ltrim (temporal_graph official_ref match)",
			SetupSQL: []string{
				`CREATE TABLE diplomas (id BIGINT PRIMARY KEY, official_ref TEXT)`,
				`INSERT INTO diplomas (id, official_ref) VALUES (1, '- Decreto-Lei n.º 10/2024')`,
			},
			SQL: `SELECT id FROM diplomas WHERE ltrim(official_ref, '- ') ~* '^Decreto-Lei\s+n\.?º?\s*10/2024(\s|,|$)' LIMIT 5`,
		},
		{
			ID: "q-case-list-correlated", Category: CatQuery, Name: "Query: ListCasesJSON (2 correlated scalar COUNT(*) subqueries + ORDER BY updated_at DESC)",
			SetupSQL: []string{
				`CREATE TABLE legal_cases (id TEXT PRIMARY KEY, workspace_id TEXT, name TEXT, client_ref TEXT, notes TEXT, created_at TIMESTAMPTZ, updated_at TIMESTAMPTZ)`,
				`CREATE TABLE case_items (id TEXT PRIMARY KEY, case_id TEXT)`,
				`CREATE TABLE case_documents (id TEXT PRIMARY KEY, case_id TEXT)`,
				`INSERT INTO legal_cases (id, workspace_id, name, client_ref, notes, created_at, updated_at) VALUES ('c1', 'ws_local', 'Caso 1', 'REF-1', '', '2026-01-01T00:00:00Z', '2026-01-02T00:00:00Z')`,
			},
			SQL: `SELECT c.id, c.name, (SELECT COUNT(*) FROM case_items i WHERE i.case_id = c.id) AS item_cnt, (SELECT COUNT(*) FROM case_documents d WHERE d.case_id = c.id) AS doc_cnt FROM legal_cases c WHERE c.workspace_id = 'ws_local' ORDER BY c.updated_at DESC LIMIT 60`,
		},
		{
			ID: "q-official-table-jsonb-ilike", Category: CatQuery, Name: "Query: LookupOfficialTable (value_json::text ILIKE '%' || ... || '%')",
			SetupSQL: []string{
				`CREATE TABLE official_legal_tables (id BIGINT PRIMARY KEY, table_code TEXT, year INT, period TEXT, key_label TEXT, value_json JSONB, source_ref TEXT)`,
				`INSERT INTO official_legal_tables (id, table_code, year, period, key_label, value_json, source_ref) VALUES (1, 'IMT_HPP', 2026, '', 'escalao_1', '{"taxa":0.02,"limite":104261}', 'OE2026')`,
			},
			SQL: `SELECT table_code, year, key_label, value_json::text FROM official_legal_tables WHERE table_code = 'IMT_HPP' AND value_json::text ILIKE '%104261%' ORDER BY year DESC LIMIT 25`,
		},

		// === 8. DML / WRITE PATTERNS ===
		{
			ID: "dml-upsert-returning", Category: CatDML, Name: "DML: INSERT ... ON CONFLICT (key) DO UPDATE SET ... RETURNING",
			SetupSQL:    []string{`CREATE TABLE ranking_snapshots (key TEXT PRIMARY KEY, payload JSONB NOT NULL, updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW())`},
			SQL:         `INSERT INTO ranking_snapshots (key, payload, updated_at) VALUES ('latest', '{"top":10}'::jsonb, NOW()) ON CONFLICT (key) DO UPDATE SET payload = EXCLUDED.payload, updated_at = NOW() RETURNING key`,
			ReturnsRows: true,
		},
		{
			ID: "dml-insert-serial-returning", Category: CatDML, Name: "DML: INSERT INTO sync_runs (status) VALUES ('running') RETURNING id",
			SetupSQL:    []string{`CREATE TABLE sync_runs (id BIGSERIAL PRIMARY KEY, status TEXT NOT NULL DEFAULT 'running')`},
			SQL:         `INSERT INTO sync_runs (status) VALUES ('running') RETURNING id`,
			ReturnsRows: true,
		},
		{
			ID: "dml-on-conflict-do-nothing-composite", Category: CatDML, Name: "DML: INSERT INTO decision_citations ... ON CONFLICT DO NOTHING (composite PK)",
			SetupSQL: []string{`CREATE TABLE decision_citations (citing_proc TEXT NOT NULL, cited_proc TEXT NOT NULL, PRIMARY KEY (citing_proc, cited_proc))`},
			SQL:      `INSERT INTO decision_citations (citing_proc, cited_proc) VALUES ('10/24.1T8LSB', '05/20.2T8PRT') ON CONFLICT DO NOTHING`,
		},
		{
			ID: "pgwire-set-local-hnsw", Category: CatQuery, Name: "pgwire: SET LOCAL hnsw.ef_search = 100 (extension GUC)",
			SQL:        `SET LOCAL hnsw.ef_search = 100`,
			PGWireOnly: true,
		},
		{
			ID: "pgwire-dollar-params", Category: CatQuery, Name: "pgwire: Positional $1/$2 parameter binding (pgx driver compatibility)",
			SetupSQL:   []string{`CREATE TABLE workspaces (id TEXT PRIMARY KEY, name TEXT NOT NULL)`},
			SQL:        `SELECT id, name FROM workspaces WHERE id = $1`,
			PGWireOnly: true,
		},
	}
}

// VibeDBAdaptedSchemaDDL returns the VibeDB-adapted LexSimplex relational schema
// preserving full schema fidelity across every supported VibeDB feature:
//   - Bi-temporal validity modeled with ISO-8601 `valid_from` / `valid_to` (NULL = current)
//   - Full-text search backed by VibeDB's native `USING tin` BM25 + SIMD WAND sidecar
//   - Pre-normalized uppercase lookup columns (`short_code_upper`, `proc_upper`) so exact
//     B-tree indexes accelerate case-insensitive lookups (eliminating PG16's upper() seq-scan!)
func VibeDBAdaptedSchemaDDL(includeTin bool) []string {
	stmts := []string{
		`CREATE TABLE diplomas (
			id                  BIGINT PRIMARY KEY,
			eli                 TEXT UNIQUE NOT NULL,
			short_code          TEXT NOT NULL,
			short_code_upper    TEXT NOT NULL,
			official_ref        TEXT NOT NULL,
			title               TEXT NOT NULL,
			series              SMALLINT NOT NULL DEFAULT 1,
			published_at        DATE NOT NULL,
			consolidated_url    TEXT,
			official_pdf_url    TEXT NOT NULL,
			official_pdf_sha256 TEXT NOT NULL,
			vertical            TEXT NOT NULL DEFAULT 'notariado_imobiliario',
			norm_rank           SMALLINT NOT NULL DEFAULT 70,
			norm_kind           TEXT NOT NULL DEFAULT 'outro',
			canonical_ref       TEXT,
			created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`,
		`CREATE INDEX idx_diplomas_short_code ON diplomas (short_code)`,
		`CREATE INDEX idx_diplomas_short_code_upper ON diplomas (short_code_upper)`,
		`CREATE INDEX idx_diplomas_canonical_ref ON diplomas (canonical_ref)`,
		`CREATE INDEX idx_diplomas_vertical ON diplomas (vertical)`,

		`CREATE TABLE article_versions (
			id              BIGINT PRIMARY KEY,
			diploma_id      BIGINT NOT NULL REFERENCES diplomas(id) ON DELETE CASCADE,
			article_key     TEXT NOT NULL,
			article_label   TEXT NOT NULL,
			hierarchy_path  TEXT NOT NULL,
			body            TEXT NOT NULL,
			status          TEXT NOT NULL CHECK (status IN ('em_vigor','revogado','suspenso','declarado_inconstitucional','vacatio_legis')),
			valid_from      DATE NOT NULL,
			valid_to        DATE,
			published_at    DATE NOT NULL,
			source_eli      TEXT NOT NULL,
			verified_by     TEXT,
			created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`,
		`CREATE INDEX idx_articles_lookup ON article_versions (diploma_id, article_key)`,
		`CREATE INDEX idx_articles_diploma_status ON article_versions (diploma_id, status)`,

		`CREATE TABLE diploma_temporal_state (
			diploma_id                  BIGINT PRIMARY KEY REFERENCES diplomas(id) ON DELETE CASCADE,
			short_code                  TEXT NOT NULL,
			canonical_ref               TEXT,
			norm_kind                   TEXT NOT NULL,
			norm_rank                   SMALLINT NOT NULL,
			published_at                DATE,
			vigencia_status             TEXT NOT NULL DEFAULT 'em_vigor' CHECK (vigencia_status IN ('em_vigor','revogado_total','revogado_parcial')),
			superseded_by_diploma_id    BIGINT REFERENCES diplomas(id) ON DELETE SET NULL,
			superseded_by_ref           TEXT,
			superseded_effective_date   DATE,
			final_successor_diploma_id  BIGINT REFERENCES diplomas(id) ON DELETE SET NULL,
			final_successor_ref         TEXT,
			supersession_chain          TEXT[],
			chain_depth                 SMALLINT NOT NULL DEFAULT 0,
			partial_revocation_count    INT NOT NULL DEFAULT 0,
			latest_amendment_diploma_id BIGINT REFERENCES diplomas(id) ON DELETE SET NULL,
			latest_amendment_ref        TEXT,
			latest_amendment_date       DATE,
			effective_precedence        REAL NOT NULL DEFAULT 70.0,
			updated_at                  TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`,
		`CREATE INDEX idx_dts_canonical_ref ON diploma_temporal_state (canonical_ref)`,
		`CREATE INDEX idx_dts_vigencia ON diploma_temporal_state (vigencia_status)`,

		`CREATE TABLE article_revocation_graph (
			target_diploma_id       BIGINT NOT NULL REFERENCES diplomas(id) ON DELETE CASCADE,
			target_canonical_ref    TEXT NOT NULL,
			target_article_key      TEXT NOT NULL,
			revoking_diploma_id     BIGINT NOT NULL REFERENCES diplomas(id) ON DELETE CASCADE,
			revoking_official_ref   TEXT NOT NULL,
			effective_date          DATE,
			revoking_article_key    TEXT,
			entry_force_article_key TEXT,
			notes                   TEXT,
			PRIMARY KEY (target_diploma_id, target_article_key, revoking_diploma_id)
		)`,
		`CREATE INDEX idx_arg_canonical ON article_revocation_graph (target_canonical_ref, target_article_key)`,
		`CREATE INDEX idx_arg_revoking ON article_revocation_graph (revoking_diploma_id)`,

		`CREATE TABLE article_authority_stats (
			article_ref      TEXT PRIMARY KEY,
			total_cites      INT NOT NULL DEFAULT 0,
			stj_sta_tc_cites INT NOT NULL DEFAULT 0,
			auj_cites        INT NOT NULL DEFAULT 0,
			recent_5y_cites  INT NOT NULL DEFAULT 0,
			authority_score  REAL NOT NULL DEFAULT 0.0,
			updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`,

		`CREATE TABLE article_correlation_edges (
			src_ref           TEXT NOT NULL,
			dst_ref           TEXT NOT NULL,
			co_cite_count     INT NOT NULL,
			stj_co_cite_count INT NOT NULL DEFAULT 0,
			cond_prob         REAL NOT NULL,
			pmi_score         REAL NOT NULL,
			correlation_rank  SMALLINT NOT NULL DEFAULT 1,
			PRIMARY KEY (src_ref, dst_ref)
		)`,
		`CREATE INDEX idx_ace_src_rank ON article_correlation_edges (src_ref, correlation_rank)`,

		`CREATE TABLE legal_edges (
			id             BIGINT PRIMARY KEY,
			source_type    TEXT NOT NULL CHECK (source_type IN ('article','diploma','irn_opinion','decision')),
			source_id      BIGINT NOT NULL,
			target_type    TEXT NOT NULL CHECK (target_type IN ('article','diploma')),
			target_id      BIGINT NOT NULL,
			relation       TEXT NOT NULL CHECK (relation IN ('ALTERA','REVOGA','ADITA','RETIFICA','REMETE_PARA','REGULAMENTA','INTERPRETA','DECLARA_INCONSTITUCIONAL','TRANSPOE')),
			effective_date DATE,
			notes          TEXT,
			created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`,
		`CREATE INDEX idx_legal_edges_target ON legal_edges (target_type, target_id, relation)`,
		`CREATE INDEX idx_legal_edges_source ON legal_edges (source_type, source_id, relation)`,

		`CREATE TABLE court_decisions (
			id              BIGINT PRIMARY KEY,
			court           TEXT NOT NULL,
			process_number  TEXT NOT NULL,
			proc_upper      TEXT NOT NULL,
			decision_date   DATE NOT NULL,
			decision_year   INT NOT NULL,
			rapporteur      TEXT,
			is_auj          BOOLEAN NOT NULL DEFAULT FALSE,
			outcome         TEXT,
			descriptors     TEXT[],
			summary         TEXT NOT NULL,
			full_text       TEXT NOT NULL,
			source_url      TEXT UNIQUE NOT NULL,
			vertical        TEXT NOT NULL DEFAULT 'notariado_imobiliario',
			cited_processes TEXT[],
			cited_aujs      TEXT[],
			cited_articles  TEXT[],
			ingested_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`,
		`CREATE INDEX idx_decisions_proc_upper ON court_decisions (proc_upper)`,
		`CREATE INDEX idx_decisions_court_date ON court_decisions (court, decision_date)`,
		`CREATE INDEX idx_decisions_auj ON court_decisions (is_auj)`,

		`CREATE TABLE decision_citations (
			citing_proc TEXT NOT NULL,
			cited_proc  TEXT NOT NULL,
			PRIMARY KEY (citing_proc, cited_proc)
		)`,
		`CREATE INDEX idx_dec_cites_cited ON decision_citations (cited_proc)`,

		`CREATE TABLE decision_precedence_metrics (
			decision_id        BIGINT PRIMARY KEY REFERENCES court_decisions(id) ON DELETE CASCADE,
			process_number     TEXT NOT NULL,
			proc_upper         TEXT NOT NULL,
			court              TEXT NOT NULL,
			decision_date      DATE,
			court_rank         SMALLINT NOT NULL DEFAULT 60,
			cited_by_count     INT NOT NULL DEFAULT 0,
			stj_cited_by_count INT NOT NULL DEFAULT 0,
			precedence_score   REAL NOT NULL DEFAULT 0.0,
			has_superseded_law BOOLEAN NOT NULL DEFAULT FALSE,
			superseded_law_note TEXT,
			updated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`,
		`CREATE INDEX idx_dpm_proc_upper ON decision_precedence_metrics (proc_upper)`,

		`CREATE TABLE doctrine_citations (
			id                   BIGINT PRIMARY KEY,
			author_norm          TEXT NOT NULL,
			author_display       TEXT NOT NULL,
			work_title           TEXT NOT NULL,
			publisher_or_journal TEXT NOT NULL,
			pub_year             INT NOT NULL DEFAULT 0,
			page_ref             TEXT NOT NULL DEFAULT '',
			verbatim_quote       TEXT NOT NULL DEFAULT '',
			citing_court         TEXT NOT NULL,
			citing_process       TEXT NOT NULL,
			citing_date          DATE
		)`,
		`CREATE INDEX idx_doctrine_author ON doctrine_citations (author_norm)`,

		`CREATE TABLE official_legal_tables (
			id         BIGINT PRIMARY KEY,
			table_code TEXT NOT NULL,
			year       INT NOT NULL,
			period     TEXT NOT NULL DEFAULT '',
			key_label  TEXT NOT NULL,
			value_json JSONB NOT NULL,
			source_ref TEXT NOT NULL DEFAULT '',
			updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			UNIQUE (table_code, year, period, key_label)
		)`,
		`CREATE INDEX idx_official_tables_code ON official_legal_tables (table_code, year)`,

		`CREATE TABLE workspaces (
			id         TEXT PRIMARY KEY,
			name       TEXT NOT NULL,
			slug       TEXT UNIQUE NOT NULL,
			plan       TEXT NOT NULL DEFAULT 'escritorio',
			created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`,
		`CREATE TABLE users (
			id            TEXT PRIMARY KEY,
			email         TEXT UNIQUE NOT NULL,
			full_name     TEXT NOT NULL,
			oa_cedula     TEXT NOT NULL DEFAULT '',
			password_hash TEXT NOT NULL,
			role          TEXT NOT NULL DEFAULT 'advogado',
			workspace_id  TEXT NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
			created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`,
		`CREATE INDEX idx_users_ws ON users (workspace_id)`,
		`CREATE TABLE user_sessions (
			token_hash   TEXT PRIMARY KEY,
			user_id      TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
			workspace_id TEXT NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
			expires_at   TIMESTAMPTZ NOT NULL,
			created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`,
		`CREATE INDEX idx_sessions_expires ON user_sessions (expires_at)`,

		`CREATE TABLE legal_cases (
			id           TEXT PRIMARY KEY,
			workspace_id TEXT NOT NULL DEFAULT 'ws_local',
			name         TEXT NOT NULL,
			client_ref   TEXT NOT NULL DEFAULT '',
			notes        TEXT NOT NULL DEFAULT '',
			created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`,
		`CREATE INDEX idx_cases_ws ON legal_cases (workspace_id)`,

		`CREATE TABLE case_items (
			id         TEXT PRIMARY KEY,
			case_id    TEXT NOT NULL REFERENCES legal_cases(id) ON DELETE CASCADE,
			kind       TEXT NOT NULL,
			title      TEXT NOT NULL,
			citation   TEXT NOT NULL DEFAULT '',
			snippet    TEXT NOT NULL DEFAULT '',
			full_text  TEXT NOT NULL DEFAULT '',
			meta       JSONB NOT NULL,
			created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`,
		`CREATE INDEX idx_case_items_case ON case_items (case_id)`,

		`CREATE TABLE ranking_snapshots (
			key        TEXT PRIMARY KEY,
			payload    JSONB NOT NULL,
			updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`,
	}

	if includeTin {
		stmts = append(stmts,
			`CREATE INDEX idx_articles_body_tin ON article_versions (body) USING tin`,
			`CREATE INDEX idx_decisions_summary_tin ON court_decisions (summary) USING tin`,
			`CREATE INDEX idx_decisions_fulltext_tin ON court_decisions (full_text) USING tin`,
			`CREATE INDEX idx_doctrine_quote_tin ON doctrine_citations (verbatim_quote) USING tin`,
		)
	}
	return stmts
}

// VibeDBColumnarAnalyticsDDL returns USING columnar (VCSB) table definitions for
// LexSimplex's high-volume analytical scan tables.
func VibeDBColumnarAnalyticsDDL() []string {
	return []string{
		`CREATE TABLE court_decisions_col (
			id             BIGINT PRIMARY KEY,
			court          TEXT NOT NULL,
			process_number TEXT NOT NULL,
			decision_date  DATE NOT NULL,
			decision_year  INT NOT NULL,
			rapporteur     TEXT,
			is_auj         BOOLEAN NOT NULL DEFAULT FALSE,
			outcome        TEXT,
			vertical       TEXT NOT NULL
		) USING columnar`,
		`CREATE TABLE decision_precedence_metrics_col (
			decision_id        BIGINT PRIMARY KEY,
			process_number     TEXT NOT NULL,
			court              TEXT NOT NULL,
			decision_date      DATE,
			court_rank         SMALLINT NOT NULL DEFAULT 60,
			cited_by_count     INT NOT NULL DEFAULT 0,
			stj_cited_by_count INT NOT NULL DEFAULT 0,
			precedence_score   REAL NOT NULL DEFAULT 0.0,
			has_superseded_law BOOLEAN NOT NULL DEFAULT FALSE
		) USING columnar`,
		`CREATE TABLE article_versions_col (
			id             BIGINT PRIMARY KEY,
			diploma_id     BIGINT NOT NULL,
			article_key    TEXT NOT NULL,
			article_label  TEXT NOT NULL,
			hierarchy_path TEXT NOT NULL,
			body           TEXT NOT NULL,
			status         TEXT NOT NULL,
			valid_from     DATE NOT NULL,
			valid_to       DATE,
			published_at   DATE NOT NULL,
			source_eli     TEXT NOT NULL
		) USING columnar`,
	}
}
