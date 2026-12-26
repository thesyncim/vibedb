package lexsimplex

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/pgdump"
	"github.com/thesyncim/vibedb/pgwire"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// PGDumpManifest holds exact ground-truth row counts, sequence high-water marks,
// per-table SHA-256 content hashes, and planted query targets for verifying
// 100% fidelity after importing a generated PostgreSQL 16 pg_dump.
type PGDumpManifest struct {
	RowCounts      map[string]int
	TableSHA256    map[string]string
	MaxIDByTable   map[string]int64
	TotalRows      int
	TargetDenseID  int64
	TargetDenseQ   string
	TargetSparseID int64
	TargetSparseQ  string
}

// GenerateLexSimplexPGDump writes a 100% verbatim PostgreSQL 16 pg_dump file
// (preamble GUCs, CREATE EXTENSION ... WITH SCHEMA public, 3 SQL/PLpgSQL UDFs,
// PK-less CREATE TABLE + CREATE SEQUENCE + ALTER SEQUENCE ... OWNED BY +
// ALTER TABLE ONLY ... SET DEFAULT nextval(...), COPY ... FROM stdin; ... \.
// TSV data blocks with Portuguese UTF-8 diacritics, \N NULLs, \n/\t/\\ escapes,
// TEXT[], JSONB, 1024-dim vectors, 250002-dim sparse vectors, DATERANGE,
// TSVECTOR GENERATED, setval, post-data PRIMARY KEY / UNIQUE / FOREIGN KEY /
// EXCLUDE USING gist constraints, btree/hnsw/gin/gist/sparse indexes,
// ALTER ... OWNER TO, and COMMENT ON) into w.
func GenerateLexSimplexPGDump(w io.Writer, cfg ScaleConfig) (*PGDumpManifest, error) {
	return generateLexSimplexPGDump(w, cfg, false)
}

func generateLexSimplexPGDump(w io.Writer, cfg ScaleConfig, useInserts bool) (*PGDumpManifest, error) {
	bw := bufio.NewWriterSize(w, 128<<10)
	var writeErr error
	emit := func(s string) {
		if writeErr != nil {
			return
		}
		_, writeErr = bw.WriteString(s)
	}
	emitf := func(format string, args ...any) {
		if writeErr != nil {
			return
		}
		_, writeErr = fmt.Fprintf(bw, format, args...)
	}

	if cfg.Diplomas <= 0 {
		cfg.Diplomas = 20
	}
	if cfg.Articles <= 0 {
		cfg.Articles = 60
	}
	if cfg.Decisions <= 0 {
		cfg.Decisions = 20
	}
	if cfg.LegalEdges <= 0 {
		cfg.LegalEdges = 40
	}
	if cfg.Citations <= 0 {
		cfg.Citations = 40
	}
	numWorkspaces := 5
	numCases := max(10, cfg.Diplomas/2)

	manifest := &PGDumpManifest{
		RowCounts:      make(map[string]int, 7),
		TableSHA256:    make(map[string]string, 7),
		MaxIDByTable:   make(map[string]int64, 4),
		TargetDenseID:  1,
		TargetSparseID: 2,
	}
	if cfg.Articles < 2 {
		manifest.TargetSparseID = 1
	}

	// Deterministic planted 1024-dim query vector matching article #1 (cosine ~ 1.0)
	// and orthogonal to all other articles.
	manifest.TargetDenseQ = formatDenseVector1024(0)
	manifest.TargetSparseQ = "{1001:3.0,2002:2.5,3003:1.8}/250002"

	// === 1. VERBATIM PG16/17 pg_dump PREAMBLE ===
	emit(`--
-- PostgreSQL database dump
--

-- Dumped from database version 16.4 (Debian 16.4-1.pgdg120+2)
-- Dumped by pg_dump version 16.10

\restrict lexsimplex_pg16_dump_guard

SET statement_timeout = 0;
SET lock_timeout = 0;
SET idle_in_transaction_session_timeout = 0;
SET transaction_timeout = 0;
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
SELECT pg_catalog.set_config('search_path', '', false);
SET check_function_bodies = false;
SET xmloption = content;
SET client_min_messages = warning;
SET row_security = off;

--
-- Name: vector; Type: EXTENSION; Schema: -; Owner: -
--

CREATE EXTENSION IF NOT EXISTS vector WITH SCHEMA public;
COMMENT ON EXTENSION vector IS 'vector data type and ivfflat and hnsw access methods';

CREATE EXTENSION IF NOT EXISTS btree_gist WITH SCHEMA public;
COMMENT ON EXTENSION btree_gist IS 'support for indexing common datatypes in GiST';

CREATE EXTENSION IF NOT EXISTS unaccent WITH SCHEMA public;
COMMENT ON EXTENSION unaccent IS 'text search dictionary that removes accents';

CREATE EXTENSION IF NOT EXISTS pg_trgm WITH SCHEMA public;
COMMENT ON EXTENSION pg_trgm IS 'text similarity measurement and index searching based on trigrams';

CREATE EXTENSION IF NOT EXISTS fuzzystrmatch WITH SCHEMA public;
COMMENT ON EXTENSION fuzzystrmatch IS 'determine similarities and distance between strings';

CREATE EXTENSION IF NOT EXISTS plpgsql WITH SCHEMA public;
COMMENT ON EXTENSION plpgsql IS 'PL/pgSQL procedural language';

--
-- LexSimplex SQL & PL/pgSQL UDFs
--

CREATE FUNCTION public.immutable_unaccent(input_text text) RETURNS text
    LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE
    AS $$
    SELECT public.unaccent('public.unaccent', input_text);
$$;
ALTER FUNCTION public.immutable_unaccent(input_text text) OWNER TO lexsimplex;
COMMENT ON FUNCTION public.immutable_unaccent(text) IS 'Immutable wrapper over unaccent for generated TSVECTOR columns';

CREATE FUNCTION public.immutable_join_arr(arr text[]) RETURNS text
    LANGUAGE sql IMMUTABLE PARALLEL SAFE
    AS $$
    SELECT COALESCE(array_to_string(arr, ' '), '');
$$;
ALTER FUNCTION public.immutable_join_arr(arr text[]) OWNER TO lexsimplex;

CREATE FUNCTION public.canonicalize_pt_diploma_ref(raw_kind text, raw_num text) RETURNS text
    LANGUAGE plpgsql IMMUTABLE
    AS $$
BEGIN
    RETURN lower(trim(raw_kind)) || ':' || upper(trim(raw_num));
END;
$$;
ALTER FUNCTION public.canonicalize_pt_diploma_ref(raw_kind text, raw_num text) OWNER TO lexsimplex;

SET default_tablespace = '';
SET default_table_access_method = heap;

--
-- Table: public.diplomas (PK added post-data, verbatim pg_dump style)
--

CREATE TABLE public.diplomas (
    id bigint NOT NULL,
    eli text NOT NULL,
    short_code text NOT NULL,
    official_ref text NOT NULL,
    title text NOT NULL,
    series smallint DEFAULT 1 NOT NULL,
    published_at date NOT NULL,
    consolidated_url text,
    official_pdf_url text NOT NULL,
    official_pdf_sha256 text NOT NULL,
    vertical text DEFAULT 'notariado_imobiliario'::text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    norm_rank smallint DEFAULT 70 NOT NULL,
    norm_kind text DEFAULT 'outro'::text NOT NULL,
    canonical_ref text
);
ALTER TABLE public.diplomas OWNER TO lexsimplex;

CREATE SEQUENCE public.diplomas_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;
ALTER SEQUENCE public.diplomas_id_seq OWNER TO lexsimplex;
ALTER SEQUENCE public.diplomas_id_seq OWNED BY public.diplomas.id;
ALTER TABLE ONLY public.diplomas ALTER COLUMN id SET DEFAULT nextval('public.diplomas_id_seq'::regclass);

--
-- Table: public.article_versions
--

CREATE TABLE public.article_versions (
    id bigint NOT NULL,
    diploma_id bigint NOT NULL,
    article_key text NOT NULL,
    article_label text NOT NULL,
    hierarchy_path text NOT NULL,
    body text NOT NULL,
    status text NOT NULL,
    valid_range daterange NOT NULL,
    published_at date NOT NULL,
    source_eli text NOT NULL,
    verified_by text,
    embedding public.vector(1024),
    sparse_vec public.sparsevec(250002),
    fts tsvector GENERATED ALWAYS AS (to_tsvector('portuguese', public.immutable_unaccent((((hierarchy_path || ' ') || article_label) || ' ') || body))) STORED,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT article_versions_status_check CHECK ((status IN ('em_vigor', 'revogado', 'suspenso', 'declarado_inconstitucional', 'vacatio_legis')))
);
ALTER TABLE public.article_versions OWNER TO lexsimplex;

CREATE SEQUENCE public.article_versions_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;
ALTER SEQUENCE public.article_versions_id_seq OWNER TO lexsimplex;
ALTER SEQUENCE public.article_versions_id_seq OWNED BY public.article_versions.id;
ALTER TABLE ONLY public.article_versions ALTER COLUMN id SET DEFAULT nextval('public.article_versions_id_seq'::regclass);

--
-- Table: public.court_decisions
--

CREATE TABLE public.court_decisions (
    id bigint NOT NULL,
    court text NOT NULL,
    process_number text NOT NULL,
    decision_date date NOT NULL,
    rapporteur text,
    is_auj boolean DEFAULT false NOT NULL,
    descriptors text[] DEFAULT '{}'::text[] NOT NULL,
    summary text NOT NULL,
    full_text text NOT NULL,
    source_url text NOT NULL,
    vertical text DEFAULT 'notariado_imobiliario'::text NOT NULL,
    summary_vec public.vector(1024),
    fts tsvector GENERATED ALWAYS AS (to_tsvector('portuguese', public.immutable_unaccent((summary || ' ') || full_text))) STORED,
    ingested_at timestamp with time zone DEFAULT now() NOT NULL,
    cited_processes text[] DEFAULT '{}'::text[] NOT NULL,
    cited_aujs text[] DEFAULT '{}'::text[] NOT NULL,
    cited_articles text[] DEFAULT '{}'::text[] NOT NULL
);
ALTER TABLE public.court_decisions OWNER TO lexsimplex;

CREATE SEQUENCE public.court_decisions_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;
ALTER SEQUENCE public.court_decisions_id_seq OWNER TO lexsimplex;
ALTER SEQUENCE public.court_decisions_id_seq OWNED BY public.court_decisions.id;
ALTER TABLE ONLY public.court_decisions ALTER COLUMN id SET DEFAULT nextval('public.court_decisions_id_seq'::regclass);

--
-- Table: public.legal_edges
--

CREATE TABLE public.legal_edges (
    id bigint NOT NULL,
    source_type text NOT NULL,
    source_id bigint NOT NULL,
    target_type text NOT NULL,
    target_id bigint NOT NULL,
    relation text NOT NULL,
    effective_date date,
    notes text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT legal_edges_source_check CHECK ((source_type IN ('article', 'diploma', 'irn_opinion', 'decision'))),
    CONSTRAINT legal_edges_target_check CHECK ((target_type IN ('article', 'diploma'))),
    CONSTRAINT legal_edges_rel_check CHECK ((relation IN ('ALTERA', 'REVOGA', 'ADITA', 'RETIFICA', 'REMETE_PARA', 'REGULAMENTA', 'INTERPRETA', 'DECLARA_INCONSTITUCIONAL', 'TRANSPOE')))
);
ALTER TABLE public.legal_edges OWNER TO lexsimplex;

CREATE SEQUENCE public.legal_edges_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;
ALTER SEQUENCE public.legal_edges_id_seq OWNER TO lexsimplex;
ALTER SEQUENCE public.legal_edges_id_seq OWNED BY public.legal_edges.id;
ALTER TABLE ONLY public.legal_edges ALTER COLUMN id SET DEFAULT nextval('public.legal_edges_id_seq'::regclass);

--
-- Table: public.decision_citations (composite PK added post-data)
--

CREATE TABLE public.decision_citations (
    citing_proc text NOT NULL,
    cited_proc text NOT NULL
);
ALTER TABLE public.decision_citations OWNER TO lexsimplex;

--
-- Table: public.workspaces
--

CREATE TABLE public.workspaces (
    id text NOT NULL,
    name text NOT NULL,
    slug text NOT NULL,
    plan text DEFAULT 'escritorio'::text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);
ALTER TABLE public.workspaces OWNER TO lexsimplex;

--
-- Table: public.cases
--

CREATE TABLE public.cases (
    id text NOT NULL,
    workspace_id text NOT NULL,
    name text NOT NULL,
    client_ref text DEFAULT ''::text NOT NULL,
    notes text DEFAULT ''::text NOT NULL,
    tags text[] DEFAULT '{}'::text[] NOT NULL,
    metadata jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);
ALTER TABLE public.cases OWNER TO lexsimplex;

`)

	// === 2. DATA SECTION (COPY ... FROM stdin OR --inserts) ===
	// 2a. diplomas
	{
		h := sha256.New()
		cols := []string{
			"id", "eli", "short_code", "official_ref", "title", "series",
			"published_at", "consolidated_url", "official_pdf_url", "official_pdf_sha256",
			"vertical", "created_at", "updated_at", "norm_rank", "norm_kind", "canonical_ref",
		}
		if !useInserts {
			emit("COPY public.diplomas (" + strings.Join(cols, ", ") + ") FROM stdin;\n")
		}
		for i := 1; i <= cfg.Diplomas; i++ {
			id := int64(i)
			var shortCode, officialRef, title, vertical, canonicalRef, normKind string
			var normRank int
			if i <= len(ptCoreCodes) {
				cc := ptCoreCodes[i-1]
				shortCode = cc.code
				officialRef = cc.ref
				title = cc.title
				vertical = cc.vert
				canonicalRef = cc.canon
				normKind = "codigo_consolidado"
				normRank = 90
			} else {
				nk := ptNormKinds[i%len(ptNormKinds)]
				shortCode = fmt.Sprintf("DL-%d", i)
				officialRef = fmt.Sprintf("Decreto-Lei n.º %d/%d", 100+i, 1980+(i%45))
				title = fmt.Sprintf("Regime Jurídico da Contratação e Registo n.º %d — Obrigações e Garantias", i)
				vertical = "notariado_imobiliario"
				canonicalRef = fmt.Sprintf("decreto-lei:%d/%d", 100+i, 1980+(i%45))
				normKind = nk.kind
				normRank = nk.rank
			}
			eli := fmt.Sprintf("https://diariodarepublica.pt/eli/dl/%d/%d", 1966+(i%58), i)
			pubDate := fmt.Sprintf("%04d-%02d-%02d", 1966+(i%58), 1+(i%12), 1+(i%28))
			var consURL *string
			if i%3 != 0 {
				u := fmt.Sprintf("https://diariodarepublica.pt/dr/legislacao-consolidada/%d", i)
				consURL = &u
			}
			pdfURL := fmt.Sprintf("https://files.diariodarepublica.pt/1s/%d.pdf", i)
			pdfSHA := fmt.Sprintf("%064x", i*7919)
			ts := "2025-01-15T10:00:00Z"

			hashFields(h, strconv.FormatInt(id, 10), eli, shortCode, officialRef, title, optStr(consURL), canonicalRef)
			if useInserts {
				emitf("INSERT INTO public.diplomas (%s) VALUES (%d, %s, %s, %s, %s, %d, %s, %s, %s, %s, %s, %s, %s, %d, %s, %s);\n",
					strings.Join(cols, ", "),
					id, sqlQuote(eli), sqlQuote(shortCode), sqlQuote(officialRef), sqlQuote(title), 1,
					sqlQuote(pubDate), sqlOptLit(consURL), sqlQuote(pdfURL), sqlQuote(pdfSHA),
					sqlQuote(vertical), sqlQuote(ts), sqlQuote(ts), normRank, sqlQuote(normKind), sqlQuote(canonicalRef),
				)
			} else {
				emit(joinCopyRow(
					strconv.FormatInt(id, 10), copyEsc(eli), copyEsc(shortCode), copyEsc(officialRef),
					copyEsc(title), "1", pubDate, copyOptEsc(consURL), copyEsc(pdfURL), copyEsc(pdfSHA),
					copyEsc(vertical), ts, ts, strconv.Itoa(normRank), copyEsc(normKind), copyEsc(canonicalRef),
				))
			}
		}
		if !useInserts {
			emit("\\.\n\n")
		}
		manifest.RowCounts["diplomas"] = cfg.Diplomas
		manifest.TableSHA256["diplomas"] = hex.EncodeToString(h.Sum(nil))
		manifest.MaxIDByTable["diplomas"] = int64(cfg.Diplomas)
		manifest.TotalRows += cfg.Diplomas
	}

	// 2b. article_versions (with DATERANGE, 1024-dim VECTOR, 250002-dim SPARSEVEC, TSVECTOR GENERATED)
	{
		h := sha256.New()
		cols := []string{
			"id", "diploma_id", "article_key", "article_label", "hierarchy_path", "body",
			"status", "valid_range", "published_at", "source_eli", "verified_by",
			"embedding", "sparse_vec", "created_at",
		}
		if !useInserts {
			emit("COPY public.article_versions (" + strings.Join(cols, ", ") + ") FROM stdin;\n")
		}
		for i := 1; i <= cfg.Articles; i++ {
			id := int64(i)
			diplomaID := int64(((i - 1) % cfg.Diplomas) + 1)
			artNum := ((i - 1) / cfg.Diplomas) + 1
			artKey := fmt.Sprintf("art_%d", artNum)
			artLabel := fmt.Sprintf("Artigo %d.º", artNum)
			hier := fmt.Sprintf("Livro II > Título I > Capítulo %d", 1+(i%6))
			para := ptLegalParagraphs[(i-1)%len(ptLegalParagraphs)]
			body := para + "\n§1 — Anotação consolidada\tRef: \\\\art_" + strconv.Itoa(artNum)
			if i == 1 {
				body = "Incumprimento definitivo do contrato-promessa de compra e venda com restituição do sinal em dobro e execução específica.\n§1 — Regime do Código Civil\tRef: \\\\art_442"
			}
			status := "em_vigor"
			validRange := "[2018-01-01,)"
			if i%5 == 0 {
				status = "revogado"
				validRange = "[2005-01-01,2017-12-31)"
			}
			pubDate := "2018-01-01"
			sourceELI := fmt.Sprintf("https://diariodarepublica.pt/eli/dl/2018/%d", diplomaID)
			var verifiedBy *string
			if i%2 == 0 {
				v := "equipa_editorial_pt"
				verifiedBy = &v
			}
			// Dense 1024-dim vector: article #1 is cluster 0 (matches TargetDenseQ),
			// others occupy clusters 1..63 so nearest-neighbor ranking is deterministic.
			cluster := 1 + (i % 63)
			if id == manifest.TargetDenseID {
				cluster = 0
			}
			denseVec := formatDenseVector1024(cluster)

			// BGE-M3 250002-dim sparse vector: article #2 has highest dot product with TargetSparseQ.
			var sparseVec string
			if id == manifest.TargetSparseID {
				sparseVec = "{1001:4.2,2002:3.6,3003:2.4,4004:0.9}/250002"
			} else {
				baseTok := 10000 + (i * 17 % 200000)
				sparseVec = fmt.Sprintf("{%d:1.25,%d:0.85,%d:0.45}/250002", baseTok, baseTok+3, baseTok+7)
			}
			ts := "2025-01-15T10:05:00Z"

			hashFields(h, strconv.FormatInt(id, 10), strconv.FormatInt(diplomaID, 10), artKey, artLabel, hier, body, status, validRange, optStr(verifiedBy), sparseVec)
			if useInserts {
				emitf("INSERT INTO public.article_versions (%s) VALUES (%d, %d, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s);\n",
					strings.Join(cols, ", "),
					id, diplomaID, sqlQuote(artKey), sqlQuote(artLabel), sqlQuote(hier), sqlQuote(body),
					sqlQuote(status), sqlQuote(validRange), sqlQuote(pubDate), sqlQuote(sourceELI), sqlOptLit(verifiedBy),
					sqlQuote(denseVec), sqlQuote(sparseVec), sqlQuote(ts),
				)
			} else {
				emit(joinCopyRow(
					strconv.FormatInt(id, 10), strconv.FormatInt(diplomaID, 10),
					copyEsc(artKey), copyEsc(artLabel), copyEsc(hier), copyEsc(body),
					status, validRange, pubDate, copyEsc(sourceELI), copyOptEsc(verifiedBy),
					denseVec, sparseVec, ts,
				))
			}
		}
		if !useInserts {
			emit("\\.\n\n")
		}
		manifest.RowCounts["article_versions"] = cfg.Articles
		manifest.TableSHA256["article_versions"] = hex.EncodeToString(h.Sum(nil))
		manifest.MaxIDByTable["article_versions"] = int64(cfg.Articles)
		manifest.TotalRows += cfg.Articles
	}

	// 2c. court_decisions (TEXT[], 1024-dim vector, TSVECTOR GENERATED, \N, escapes)
	{
		h := sha256.New()
		cols := []string{
			"id", "court", "process_number", "decision_date", "rapporteur", "is_auj",
			"descriptors", "summary", "full_text", "source_url", "vertical",
			"summary_vec", "ingested_at", "cited_processes", "cited_aujs", "cited_articles",
		}
		if !useInserts {
			emit("COPY public.court_decisions (" + strings.Join(cols, ", ") + ") FROM stdin;\n")
		}
		for i := 1; i <= cfg.Decisions; i++ {
			id := int64(i)
			court := ptCourts[(i-1)%len(ptCourts)].code
			proc := fmt.Sprintf("%d/24.8T8LSB.L1.S1", 1000+i)
			decDate := fmt.Sprintf("%04d-%02d-%02d", 2015+(i%10), 1+(i%12), 1+(i%28))
			var rapp *string
			if i%4 != 0 {
				r := fmt.Sprintf("Conselheiro Dr. João Silva %d", i%15)
				rapp = &r
			}
			isAUJ := i%10 == 0
			d1 := ptDescriptors[(i-1)%len(ptDescriptors)]
			d2 := ptDescriptors[(i+3)%len(ptDescriptors)]
			descPG := formatPGTextArray(d1, d2)
			summary := fmt.Sprintf("Acórdão %s — %s e %s no ordenamento jurídico português.", proc, d1, d2)
			var fullText string
			if cfg.FullWidthBodies {
				fullText = strings.Repeat(ptLegalParagraphs[(i-1)%len(ptLegalParagraphs)]+"\n", 16)
			} else {
				fullText = ptLegalParagraphs[(i-1)%len(ptLegalParagraphs)] + "\nII — Fundamentação:\tDecisão transitada em julgado."
			}
			srcURL := fmt.Sprintf("https://www.dgsi.pt/jstj.nsf/%d", i)
			vert := "contencioso"
			sumVec := formatDenseVector1024(1 + (i % 63))
			ts := "2025-01-15T10:10:00Z"
			citedProcs := formatPGTextArray(fmt.Sprintf("%d/23.1T8PRT.P1", 100+i%50))
			citedAUJs := "{}"
			if isAUJ {
				citedAUJs = formatPGTextArray("AUJ 4/2014", "AUJ 8/2022")
			}
			citedArts := formatPGTextArray("CC:art_442", "CPC:art_674")

			hashFields(h, strconv.FormatInt(id, 10), court, proc, decDate, optStr(rapp), strconv.FormatBool(isAUJ), summary, fullText, srcURL)
			if useInserts {
				emitf("INSERT INTO public.court_decisions (%s) VALUES (%d, %s, %s, %s, %s, %t, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s);\n",
					strings.Join(cols, ", "),
					id, sqlQuote(court), sqlQuote(proc), sqlQuote(decDate), sqlOptLit(rapp), isAUJ,
					sqlQuote(descPG), sqlQuote(summary), sqlQuote(fullText), sqlQuote(srcURL), sqlQuote(vert),
					sqlQuote(sumVec), sqlQuote(ts), sqlQuote(citedProcs), sqlQuote(citedAUJs), sqlQuote(citedArts),
				)
			} else {
				emit(joinCopyRow(
					strconv.FormatInt(id, 10), copyEsc(court), copyEsc(proc), decDate, copyOptEsc(rapp),
					copyBool(isAUJ), copyEsc(descPG), copyEsc(summary), copyEsc(fullText), copyEsc(srcURL),
					vert, sumVec, ts, copyEsc(citedProcs), copyEsc(citedAUJs), copyEsc(citedArts),
				))
			}
		}
		if !useInserts {
			emit("\\.\n\n")
		}
		manifest.RowCounts["court_decisions"] = cfg.Decisions
		manifest.TableSHA256["court_decisions"] = hex.EncodeToString(h.Sum(nil))
		manifest.MaxIDByTable["court_decisions"] = int64(cfg.Decisions)
		manifest.TotalRows += cfg.Decisions
	}

	// 2d. legal_edges
	{
		h := sha256.New()
		cols := []string{"id", "source_type", "source_id", "target_type", "target_id", "relation", "effective_date", "notes", "created_at"}
		rels := []string{"ALTERA", "REVOGA", "ADITA", "REMETE_PARA", "REGULAMENTA", "INTERPRETA"}
		if !useInserts {
			emit("COPY public.legal_edges (" + strings.Join(cols, ", ") + ") FROM stdin;\n")
		}
		for i := 1; i <= cfg.LegalEdges; i++ {
			id := int64(i)
			srcID := int64(1 + (i % cfg.Articles))
			tgtID := int64(1 + ((i * 7) % cfg.Diplomas))
			rel := rels[i%len(rels)]
			var effDate, notes *string
			if i%2 == 0 {
				d := fmt.Sprintf("%04d-03-01", 2010+(i%14))
				effDate = &d
				n := fmt.Sprintf("Nota de vigência #%d\tAlteração parcial", i)
				notes = &n
			}
			ts := "2025-01-15T10:15:00Z"
			hashFields(h, strconv.FormatInt(id, 10), "article", strconv.FormatInt(srcID, 10), "diploma", strconv.FormatInt(tgtID, 10), rel, optStr(effDate), optStr(notes))
			if useInserts {
				emitf("INSERT INTO public.legal_edges (%s) VALUES (%d, %s, %d, %s, %d, %s, %s, %s, %s);\n",
					strings.Join(cols, ", "),
					id, sqlQuote("article"), srcID, sqlQuote("diploma"), tgtID, sqlQuote(rel),
					sqlOptLit(effDate), sqlOptLit(notes), sqlQuote(ts),
				)
			} else {
				emit(joinCopyRow(
					strconv.FormatInt(id, 10), "article", strconv.FormatInt(srcID, 10),
					"diploma", strconv.FormatInt(tgtID, 10), rel, copyOptEsc(effDate), copyOptEsc(notes), ts,
				))
			}
		}
		if !useInserts {
			emit("\\.\n\n")
		}
		manifest.RowCounts["legal_edges"] = cfg.LegalEdges
		manifest.TableSHA256["legal_edges"] = hex.EncodeToString(h.Sum(nil))
		manifest.MaxIDByTable["legal_edges"] = int64(cfg.LegalEdges)
		manifest.TotalRows += cfg.LegalEdges
	}

	// 2e. decision_citations (composite PK)
	{
		h := sha256.New()
		cols := []string{"citing_proc", "cited_proc"}
		if !useInserts {
			emit("COPY public.decision_citations (citing_proc, cited_proc) FROM stdin;\n")
		}
		for i := 1; i <= cfg.Citations; i++ {
			citing := fmt.Sprintf("%06d/24.8T8LSB.L1.S1", i)
			cited := fmt.Sprintf("%06d/20.1T8PRT.P1.S1", 1+(i%max(1, cfg.Decisions)))
			hashFields(h, citing, cited)
			if useInserts {
				emitf("INSERT INTO public.decision_citations (%s) VALUES (%s, %s);\n", strings.Join(cols, ", "), sqlQuote(citing), sqlQuote(cited))
			} else {
				emit(joinCopyRow(copyEsc(citing), copyEsc(cited)))
			}
		}
		if !useInserts {
			emit("\\.\n\n")
		}
		manifest.RowCounts["decision_citations"] = cfg.Citations
		manifest.TableSHA256["decision_citations"] = hex.EncodeToString(h.Sum(nil))
		manifest.TotalRows += cfg.Citations
	}

	// 2f. workspaces
	{
		h := sha256.New()
		cols := []string{"id", "name", "slug", "plan", "created_at"}
		if !useInserts {
			emit("COPY public.workspaces (" + strings.Join(cols, ", ") + ") FROM stdin;\n")
		}
		for i := 1; i <= numWorkspaces; i++ {
			id := fmt.Sprintf("ws_%02d", i)
			name := fmt.Sprintf("Escritório Jurídico Lisboa %d", i)
			slug := fmt.Sprintf("escritorio-%02d", i)
			plan := "escritorio"
			ts := "2025-01-01T00:00:00Z"
			hashFields(h, id, name, slug, plan)
			if useInserts {
				emitf("INSERT INTO public.workspaces (%s) VALUES (%s, %s, %s, %s, %s);\n",
					strings.Join(cols, ", "), sqlQuote(id), sqlQuote(name), sqlQuote(slug), sqlQuote(plan), sqlQuote(ts))
			} else {
				emit(joinCopyRow(id, copyEsc(name), slug, plan, ts))
			}
		}
		if !useInserts {
			emit("\\.\n\n")
		}
		manifest.RowCounts["workspaces"] = numWorkspaces
		manifest.TableSHA256["workspaces"] = hex.EncodeToString(h.Sum(nil))
		manifest.TotalRows += numWorkspaces
	}

	// 2g. cases (FK -> workspaces, TEXT[], JSONB)
	{
		h := sha256.New()
		cols := []string{"id", "workspace_id", "name", "client_ref", "notes", "tags", "metadata", "created_at", "updated_at"}
		if !useInserts {
			emit("COPY public.cases (" + strings.Join(cols, ", ") + ") FROM stdin;\n")
		}
		for i := 1; i <= numCases; i++ {
			id := fmt.Sprintf("case_%04d", i)
			wsID := fmt.Sprintf("ws_%02d", 1+((i-1)%numWorkspaces))
			name := fmt.Sprintf("Processo de Execução Específica #%d — Sinal", i)
			clientRef := fmt.Sprintf("CLI-%04d", i)
			notes := fmt.Sprintf("Observações iniciais do dossiê %d\nPrioridade:\tAlta", i)
			tagsPG := formatPGTextArray("imobiliário", "sinal", fmt.Sprintf("lote_%d", i%4))
			metaJSON := fmt.Sprintf(`{"priority":%d,"vertical":"notariado_imobiliario","verified":true}`, 1+(i%3))
			ts := "2025-01-10T09:00:00Z"
			hashFields(h, id, wsID, name, clientRef, notes)
			if useInserts {
				emitf("INSERT INTO public.cases (%s) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s);\n",
					strings.Join(cols, ", "),
					sqlQuote(id), sqlQuote(wsID), sqlQuote(name), sqlQuote(clientRef), sqlQuote(notes),
					sqlQuote(tagsPG), sqlQuote(metaJSON), sqlQuote(ts), sqlQuote(ts))
			} else {
				emit(joinCopyRow(id, wsID, copyEsc(name), clientRef, copyEsc(notes), copyEsc(tagsPG), copyEsc(metaJSON), ts, ts))
			}
		}
		if !useInserts {
			emit("\\.\n\n")
		}
		manifest.RowCounts["cases"] = numCases
		manifest.TableSHA256["cases"] = hex.EncodeToString(h.Sum(nil))
		manifest.TotalRows += numCases
	}

	// === 3. SEQUENCE HIGH-WATER MARKS (setval) ===
	emitf("SELECT pg_catalog.setval('public.diplomas_id_seq', %d, true);\n", cfg.Diplomas)
	emitf("SELECT pg_catalog.setval('public.article_versions_id_seq', %d, true);\n", cfg.Articles)
	emitf("SELECT pg_catalog.setval('public.court_decisions_id_seq', %d, true);\n", cfg.Decisions)
	emitf("SELECT pg_catalog.setval('public.legal_edges_id_seq', %d, true);\n\n", cfg.LegalEdges)

	// === 4. POST-DATA CONSTRAINTS & INDEXES & COMMENTS ===
	emit(`--
-- Post-data PRIMARY KEY, UNIQUE, EXCLUDE, FOREIGN KEY constraints
--

ALTER TABLE ONLY public.diplomas
    ADD CONSTRAINT diplomas_pkey PRIMARY KEY (id);
ALTER TABLE ONLY public.diplomas
    ADD CONSTRAINT diplomas_eli_key UNIQUE (eli);

ALTER TABLE ONLY public.article_versions
    ADD CONSTRAINT article_versions_pkey PRIMARY KEY (id);
ALTER TABLE ONLY public.article_versions
    ADD CONSTRAINT no_overlapping_article_versions EXCLUDE USING gist (diploma_id WITH =, article_key WITH =, valid_range WITH &&);

ALTER TABLE ONLY public.court_decisions
    ADD CONSTRAINT court_decisions_pkey PRIMARY KEY (id);
ALTER TABLE ONLY public.court_decisions
    ADD CONSTRAINT court_decisions_source_url_key UNIQUE (source_url);

ALTER TABLE ONLY public.legal_edges
    ADD CONSTRAINT legal_edges_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.decision_citations
    ADD CONSTRAINT decision_citations_pkey PRIMARY KEY (citing_proc, cited_proc);

ALTER TABLE ONLY public.workspaces
    ADD CONSTRAINT workspaces_pkey PRIMARY KEY (id);
ALTER TABLE ONLY public.workspaces
    ADD CONSTRAINT workspaces_slug_key UNIQUE (slug);

ALTER TABLE ONLY public.cases
    ADD CONSTRAINT cases_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.article_versions
    ADD CONSTRAINT article_versions_diploma_id_fkey FOREIGN KEY (diploma_id) REFERENCES public.diplomas(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.cases
    ADD CONSTRAINT cases_workspace_id_fkey FOREIGN KEY (workspace_id) REFERENCES public.workspaces(id) ON DELETE CASCADE;

--
-- Post-data Indexes (btree, hnsw, sparse, gin fts, gin pg_trgm, gist daterange)
--

CREATE INDEX idx_diplomas_canonical_ref ON public.diplomas USING btree (canonical_ref);
CREATE INDEX idx_diplomas_title_trgm ON public.diplomas USING gin (title public.gin_trgm_ops);

CREATE INDEX idx_av_diploma_key ON public.article_versions USING btree (diploma_id, article_key);
CREATE INDEX idx_av_valid_range ON public.article_versions USING gist (valid_range);
CREATE INDEX idx_av_fts ON public.article_versions USING gin (fts);
CREATE INDEX idx_av_embedding_hnsw ON public.article_versions USING hnsw (embedding public.vector_cosine_ops) WITH (m = 8, ef_construction = 32);
CREATE INDEX idx_av_sparse_vec ON public.article_versions USING sparse (sparse_vec);

CREATE INDEX idx_decisions_fts ON public.court_decisions USING gin (fts);
CREATE INDEX idx_legal_edges_src ON public.legal_edges USING btree (source_type, source_id);
CREATE INDEX idx_decision_citations_cited ON public.decision_citations USING btree (cited_proc);

--
-- Catalog comments
--

COMMENT ON TABLE public.diplomas IS 'Portuguese legal diplomas catalog';
COMMENT ON COLUMN public.diplomas.eli IS 'European Legislation Identifier';
COMMENT ON INDEX public.idx_diplomas_title_trgm IS 'Trigram fuzzy title index';
COMMENT ON SEQUENCE public.diplomas_id_seq IS 'Primary key sequence for diplomas';

\unrestrict lexsimplex_pg16_dump_guard
`)

	if writeErr != nil {
		return nil, writeErr
	}
	if err := bw.Flush(); err != nil {
		return nil, err
	}
	return manifest, nil
}

func formatDenseVector1024(cluster int) string {
	// 1024-dim unit-normalized sparse-block dense vector so cluster k has
	// non-zero energy in coordinates [16*k .. 16*k+15] (disjoint across 64 clusters).
	var sb strings.Builder
	sb.Grow(1024*3 + 128)
	sb.WriteByte('[')
	blockStart := (cluster % 64) * 16
	blockEnd := blockStart + 16
	val := fmt.Sprintf("%.4f", 1.0/math.Sqrt(16.0))
	for d := 0; d < 1024; d++ {
		if d > 0 {
			sb.WriteByte(',')
		}
		if d >= blockStart && d < blockEnd {
			sb.WriteString(val)
		} else {
			sb.WriteByte('0')
		}
	}
	sb.WriteByte(']')
	return sb.String()
}

func copyEsc(s string) string {
	var sb strings.Builder
	sb.Grow(len(s) + 8)
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '\\':
			sb.WriteString(`\\`)
		case '\t':
			sb.WriteString(`\t`)
		case '\n':
			sb.WriteString(`\n`)
		case '\r':
			sb.WriteString(`\r`)
		default:
			sb.WriteByte(s[i])
		}
	}
	return sb.String()
}

func copyOptEsc(s *string) string {
	if s == nil {
		return `\N`
	}
	return copyEsc(*s)
}

func copyBool(b bool) string {
	if b {
		return "t"
	}
	return "f"
}

func joinCopyRow(fields ...string) string {
	return strings.Join(fields, "\t") + "\n"
}

func formatPGTextArray(elems ...string) string {
	if len(elems) == 0 {
		return "{}"
	}
	var sb strings.Builder
	sb.WriteByte('{')
	for i, e := range elems {
		if i > 0 {
			sb.WriteByte(',')
		}
		sb.WriteByte('"')
		for j := 0; j < len(e); j++ {
			if e[j] == '"' || e[j] == '\\' {
				sb.WriteByte('\\')
			}
			sb.WriteByte(e[j])
		}
		sb.WriteByte('"')
	}
	sb.WriteByte('}')
	return sb.String()
}

func sqlOptLit(s *string) string {
	if s == nil {
		return "NULL"
	}
	return sqlQuote(*s)
}

func optStr(s *string) string {
	if s == nil {
		return "<NULL>"
	}
	return *s
}

func hashFields(h io.Writer, fields ...string) {
	for i, f := range fields {
		if i > 0 {
			_, _ = h.Write([]byte{0x1f})
		}
		_, _ = io.WriteString(h, f)
	}
	_, _ = h.Write([]byte{0x1e})
}

func verifyManifestParity(t *testing.T, db *sql.DB, m *PGDumpManifest) {
	t.Helper()
	for table, wantCount := range m.RowCounts {
		var got int
		if err := db.QueryRow("SELECT COUNT(*) FROM " + table).Scan(&got); err != nil {
			t.Fatalf("COUNT(%s): %v", table, err)
		}
		if got != wantCount {
			t.Fatalf("table %s count = %d, want %d", table, got, wantCount)
		}
	}

	// Verify exact SHA-256 content parity across every table sorted by PK.
	verifyHash := func(table, query string, scanFn func(*sql.Rows) ([]string, error)) {
		rows, err := db.Query(query)
		if err != nil {
			t.Fatalf("hash query %s: %v", table, err)
		}
		defer rows.Close()
		h := sha256.New()
		for rows.Next() {
			fields, err := scanFn(rows)
			if err != nil {
				t.Fatalf("scan %s: %v", table, err)
			}
			hashFields(h, fields...)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("rows %s: %v", table, err)
		}
		got := hex.EncodeToString(h.Sum(nil))
		if got != m.TableSHA256[table] {
			t.Fatalf("table %s SHA-256 mismatch:\n got  %s\n want %s", table, got, m.TableSHA256[table])
		}
	}

	nullStr := func(ns sql.NullString) string {
		if !ns.Valid {
			return "<NULL>"
		}
		return ns.String
	}

	verifyHash("diplomas",
		`SELECT id, eli, short_code, official_ref, title, consolidated_url, canonical_ref FROM diplomas ORDER BY id`,
		func(r *sql.Rows) ([]string, error) {
			var id int64
			var eli, sc, ref, title, canon string
			var cons sql.NullString
			if err := r.Scan(&id, &eli, &sc, &ref, &title, &cons, &canon); err != nil {
				return nil, err
			}
			return []string{strconv.FormatInt(id, 10), eli, sc, ref, title, nullStr(cons), canon}, nil
		},
	)
	verifyHash("article_versions",
		`SELECT id, diploma_id, article_key, article_label, hierarchy_path, body, status, valid_range, verified_by, sparse_vec FROM article_versions ORDER BY id`,
		func(r *sql.Rows) ([]string, error) {
			var id, did int64
			var key, label, hier, body, status, vr, sp string
			var vb sql.NullString
			if err := r.Scan(&id, &did, &key, &label, &hier, &body, &status, &vr, &vb, &sp); err != nil {
				return nil, err
			}
			return []string{strconv.FormatInt(id, 10), strconv.FormatInt(did, 10), key, label, hier, body, status, vr, nullStr(vb), sp}, nil
		},
	)
	verifyHash("court_decisions",
		`SELECT id, court, process_number, decision_date, rapporteur, is_auj, summary, full_text, source_url FROM court_decisions ORDER BY id`,
		func(r *sql.Rows) ([]string, error) {
			var id int64
			var court, proc, dt, summary, fullText, url string
			var rapp sql.NullString
			var auj bool
			if err := r.Scan(&id, &court, &proc, &dt, &rapp, &auj, &summary, &fullText, &url); err != nil {
				return nil, err
			}
			return []string{strconv.FormatInt(id, 10), court, proc, dt, nullStr(rapp), strconv.FormatBool(auj), summary, fullText, url}, nil
		},
	)
	verifyHash("legal_edges",
		`SELECT id, source_type, source_id, target_type, target_id, relation, effective_date, notes FROM legal_edges ORDER BY id`,
		func(r *sql.Rows) ([]string, error) {
			var id, sid, tid int64
			var st, tt, rel string
			var eff, notes sql.NullString
			if err := r.Scan(&id, &st, &sid, &tt, &tid, &rel, &eff, &notes); err != nil {
				return nil, err
			}
			return []string{strconv.FormatInt(id, 10), st, strconv.FormatInt(sid, 10), tt, strconv.FormatInt(tid, 10), rel, nullStr(eff), nullStr(notes)}, nil
		},
	)
	verifyHash("decision_citations",
		`SELECT citing_proc, cited_proc FROM decision_citations ORDER BY citing_proc, cited_proc`,
		func(r *sql.Rows) ([]string, error) {
			var a, b string
			if err := r.Scan(&a, &b); err != nil {
				return nil, err
			}
			return []string{a, b}, nil
		},
	)
	verifyHash("workspaces",
		`SELECT id, name, slug, plan FROM workspaces ORDER BY id`,
		func(r *sql.Rows) ([]string, error) {
			var id, name, slug, plan string
			if err := r.Scan(&id, &name, &slug, &plan); err != nil {
				return nil, err
			}
			return []string{id, name, slug, plan}, nil
		},
	)
	verifyHash("cases",
		`SELECT id, workspace_id, name, client_ref, notes FROM cases ORDER BY id`,
		func(r *sql.Rows) ([]string, error) {
			var id, ws, name, ref, notes string
			if err := r.Scan(&id, &ws, &name, &ref, &notes); err != nil {
				return nil, err
			}
			return []string{id, ws, name, ref, notes}, nil
		},
	)
}

func verifyLivePostImportQueries(t *testing.T, db *sql.DB, m *PGDumpManifest) {
	t.Helper()

	// 1. Sequence setval continuity: inserting omitting id -> max_id + 1.
	if _, err := db.Exec(`INSERT INTO public.diplomas (eli, short_code, official_ref, title, published_at, official_pdf_url, official_pdf_sha256) VALUES ('https://diariodarepublica.pt/eli/post-import', 'PI-1', 'Lei n.º 999/2025', 'Diploma Pós-Importação', '2025-02-01', 'https://files.dr/pi.pdf', 'abc123')`); err != nil {
		t.Fatalf("post-import diploma insert: %v", err)
	}
	var gotDiplomaID int64
	if err := db.QueryRow(`SELECT id FROM diplomas WHERE short_code = 'PI-1'`).Scan(&gotDiplomaID); err != nil {
		t.Fatalf("select post-import diploma id: %v", err)
	}
	if want := m.MaxIDByTable["diplomas"] + 1; gotDiplomaID != want {
		t.Fatalf("setval continuity diplomas id = %d, want %d", gotDiplomaID, want)
	}

	// 2. Bi-temporal DATERANGE @> query + EXCLUDE USING gist 23P01 rejection.
	var rangeCount int
	if err := db.QueryRow(`SELECT COUNT(*) FROM article_versions WHERE valid_range @> DATE '2020-06-15'`).Scan(&rangeCount); err != nil {
		t.Fatalf("daterange @> query: %v", err)
	}
	if rangeCount == 0 {
		t.Fatalf("daterange @> returned 0 rows, want > 0")
	}
	_, overlapErr := db.Exec(
		`INSERT INTO article_versions (diploma_id, article_key, article_label, hierarchy_path, body, status, valid_range, published_at, source_eli) VALUES (1, 'art_1', 'Artigo 1.º', 'Livro II', 'Sobreposição temporal', 'em_vigor', '[2021-01-01,2022-01-01)', '2021-01-01', 'https://diariodarepublica.pt/eli/overlap')`,
	)
	if overlapErr == nil {
		t.Fatal("expected EXCLUDE USING gist 23P01 violation on overlapping valid_range insert")
	}
	type sqlStater interface{ SQLState() string }
	var st sqlStater
	if !errors.As(overlapErr, &st) || st.SQLState() != "23P01" {
		t.Fatalf("overlap error = %v (SQLState=%v), want 23P01", overlapErr, st)
	}

	// 3. Portuguese FTS (to_tsvector / @@ / ts_rank_cd) on generated fts column.
	var ftsID int64
	var ftsRank float64
	if err := db.QueryRow(`
		SELECT id, ts_rank_cd(fts, websearch_to_tsquery('portuguese', 'restituicao sinal dobro'))
		FROM article_versions
		WHERE fts @@ websearch_to_tsquery('portuguese', 'restituicao sinal dobro')
		ORDER BY ts_rank_cd(fts, websearch_to_tsquery('portuguese', 'restituicao sinal dobro')) DESC
		LIMIT 1
	`).Scan(&ftsID, &ftsRank); err != nil {
		t.Fatalf("Portuguese FTS query: %v", err)
	}
	if ftsID != 1 || ftsRank <= 0 {
		t.Fatalf("FTS top match = (id=%d, rank=%v), want id=1 rank>0", ftsID, ftsRank)
	}

	// 4. HNSW 1024-dim dense cosine search (ORDER BY embedding <=> ? LIMIT 10).
	hnswRows, err := db.Query(`SELECT id FROM article_versions ORDER BY embedding <=> ? LIMIT 10`, m.TargetDenseQ)
	if err != nil {
		t.Fatalf("HNSW query: %v", err)
	}
	var hnswTopID int64
	if hnswRows.Next() {
		if err := hnswRows.Scan(&hnswTopID); err != nil {
			hnswRows.Close()
			t.Fatalf("HNSW scan: %v", err)
		}
	}
	hnswRows.Close()
	if hnswTopID != m.TargetDenseID {
		t.Fatalf("HNSW top-1 id = %d, want %d", hnswTopID, m.TargetDenseID)
	}

	// 5. SparseIndex BGE-M3 250002-dim sparse search (ORDER BY sparse_vec <#> ? LIMIT 10).
	sparseRows, err := db.Query(`SELECT id FROM article_versions ORDER BY sparse_vec <#> ? LIMIT 10`, m.TargetSparseQ)
	if err != nil {
		t.Fatalf("SparseIndex query: %v", err)
	}
	var sparseTopID int64
	if sparseRows.Next() {
		if err := sparseRows.Scan(&sparseTopID); err != nil {
			sparseRows.Close()
			t.Fatalf("SparseIndex scan: %v", err)
		}
	}
	sparseRows.Close()
	if sparseTopID != m.TargetSparseID {
		t.Fatalf("SparseIndex top-1 id = %d, want %d", sparseTopID, m.TargetSparseID)
	}

	// 6. pg_trgm ILIKE '%...%' + % similarity search on diplomas.title.
	var ilikeCount int
	if err := db.QueryRow(`SELECT COUNT(*) FROM diplomas WHERE title ILIKE '%Obrigações%'`).Scan(&ilikeCount); err != nil {
		t.Fatalf("pg_trgm ILIKE query: %v", err)
	}
	if ilikeCount == 0 {
		t.Fatalf("pg_trgm ILIKE returned 0 rows, want > 0")
	}
	var simCount int
	if err := db.QueryRow(`SELECT COUNT(*) FROM diplomas WHERE title % 'Código Civil Português — Regime das Obrigações'`).Scan(&simCount); err != nil {
		t.Fatalf("pg_trgm %% similarity query: %v", err)
	}
	if simCount == 0 {
		t.Fatalf("pg_trgm %% similarity returned 0 rows, want > 0")
	}

	// 7. Custom SQL & PL/pgSQL UDFs persisted in sql_functions.json.
	var unacc, canon string
	if err := db.QueryRow(`SELECT immutable_unaccent('Código Civil — Obrigações'), canonicalize_pt_diploma_ref(' Decreto-Lei ', ' 47344/1966 ')`).Scan(&unacc, &canon); err != nil {
		t.Fatalf("custom UDF query: %v", err)
	}
	if unacc != "Codigo Civil — Obrigacoes" {
		t.Fatalf("immutable_unaccent = %q, want %q", unacc, "Codigo Civil — Obrigacoes")
	}
	if canon != "decreto-lei:47344/1966" {
		t.Fatalf("canonicalize_pt_diploma_ref = %q, want %q", canon, "decreto-lei:47344/1966")
	}
}

func checkDurabilityArtifacts(t *testing.T, dir string) int64 {
	t.Helper()
	wantSuffixes := map[string]bool{
		".vjc":               false,
		".vhnsw":             false,
		".vspv":              false,
		".vtrgm":             false,
		".vrng":              false,
		".vbp1":              false,
		"sql_functions.json": false,
	}
	var totalBytes int64
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		if info, sErr := d.Info(); sErr == nil {
			totalBytes += info.Size()
		}
		name := d.Name()
		for suf := range wantSuffixes {
			if strings.HasSuffix(name, suf) {
				wantSuffixes[suf] = true
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", dir, err)
	}
	for suf, found := range wantSuffixes {
		if !found {
			t.Errorf("expected persisted durability artifact %q under %s", suf, dir)
		}
	}
	return totalBytes
}

func dirTotalBytes(dir string) int64 {
	var total int64
	_ = filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if info, sErr := d.Info(); sErr == nil {
			total += info.Size()
		}
		return nil
	})
	return total
}

func TestLexSimplexPGDumpImportEndToEnd(t *testing.T) {
	ctx := context.Background()
	cfg := ScaleConfig{
		Diplomas:   25,
		Articles:   75,
		Decisions:  25,
		LegalEdges: 50,
		Citations:  50,
	}

	var dumpBuf bytes.Buffer
	manifest, err := GenerateLexSimplexPGDump(&dumpBuf, cfg)
	if err != nil {
		t.Fatalf("GenerateLexSimplexPGDump: %v", err)
	}
	dumpBytes := dumpBuf.Bytes()
	t.Logf("Generated verbatim PG16 pg_dump: %.2f MiB (%d total rows across 7 LexSimplex tables)",
		float64(len(dumpBytes))/(1024*1024), manifest.TotalRows)

	// === 1. Embedded Import + Close + On-Disk Durability Audit + Clean Reopen ===
	t.Run("Embedded_COPY_Durability_And_Queries", func(t *testing.T) {
		dbDir := t.TempDir()
		dbPath := filepath.Join(dbDir, "lexsimplex_embedded.vdb")
		db, err := sql.Open("vibedb", dbPath)
		if err != nil {
			t.Fatalf("sql.Open: %v", err)
		}

		stats, err := pgdump.Import(ctx, db, bytes.NewReader(dumpBytes))
		if err != nil {
			_ = db.Close()
			t.Fatalf("pgdump.Import: %v", err)
		}
		if stats.CopyTables != 7 || stats.RowsImported != int64(manifest.TotalRows) {
			_ = db.Close()
			t.Fatalf("stats = %+v, want CopyTables=7 RowsImported=%d", stats, manifest.TotalRows)
		}
		if err := db.Close(); err != nil {
			t.Fatalf("db.Close: %v", err)
		}

		diskBytes := checkDurabilityArtifacts(t, dbDir)
		t.Logf("Embedded import: %d rows in %s (%.1f rows/s, %.2f MiB/s) | dump=%.2f MiB -> disk=%.2f MiB (%.2fx)",
			stats.RowsImported, stats.Duration.Round(time.Millisecond),
			float64(stats.RowsImported)/stats.Duration.Seconds(),
			(float64(stats.BytesRead)/(1024*1024))/stats.Duration.Seconds(),
			float64(len(dumpBytes))/(1024*1024), float64(diskBytes)/(1024*1024),
			float64(diskBytes)/float64(len(dumpBytes)),
		)

		reopened, err := sql.Open("vibedb", dbPath)
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		defer reopened.Close()

		verifyManifestParity(t, reopened, manifest)
		verifyLivePostImportQueries(t, reopened, manifest)
	})

	// === 2. Live pgwire TCP Server Import (native PG v3 CopyIn) ===
	t.Run("PGWire_TCP_CopyIn_And_Queries", func(t *testing.T) {
		dbDir := t.TempDir()
		dbPath := filepath.Join(dbDir, "lexsimplex_pgwire.vdb")
		drvDB, err := sqldriver.Open(dbPath)
		if err != nil {
			t.Fatalf("sqldriver.Open: %v", err)
		}
		srv, err := pgwire.NewServer(drvDB, pgwire.Options{
			Database: "lexsimplex",
			Auth:     pgwire.Trust(),
		})
		if err != nil {
			_ = drvDB.Close()
			t.Fatalf("pgwire.NewServer: %v", err)
		}
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			_ = srv.Close()
			_ = drvDB.Close()
			t.Fatalf("net.Listen: %v", err)
		}
		go func() { _ = srv.Serve(ln) }()

		dsn := "postgres://lexsimplex@" + ln.Addr().String() + "/lexsimplex?sslmode=disable"
		stats, err := pgdump.ImportPGWire(ctx, dsn, bytes.NewReader(dumpBytes))
		_ = ln.Close()
		_ = srv.Close()
		closeErr := drvDB.Close()
		if err != nil {
			t.Fatalf("pgdump.ImportPGWire: %v", err)
		}
		if closeErr != nil {
			t.Fatalf("drvDB.Close: %v", closeErr)
		}
		if stats.CopyTables != 7 || stats.RowsImported != int64(manifest.TotalRows) {
			t.Fatalf("pgwire stats = %+v, want CopyTables=7 RowsImported=%d", stats, manifest.TotalRows)
		}
		t.Logf("PGWire TCP import: %d rows in %s (%.1f rows/s, %.2f MiB/s)",
			stats.RowsImported, stats.Duration.Round(time.Millisecond),
			float64(stats.RowsImported)/stats.Duration.Seconds(),
			(float64(stats.BytesRead)/(1024*1024))/stats.Duration.Seconds(),
		)

		reopened, err := sql.Open("vibedb", dbPath)
		if err != nil {
			t.Fatalf("reopen pgwire db: %v", err)
		}
		defer reopened.Close()

		verifyManifestParity(t, reopened, manifest)
		verifyLivePostImportQueries(t, reopened, manifest)
	})

	// === 3. --inserts Mode Qualification ===
	t.Run("Embedded_Inserts_Mode_Parity", func(t *testing.T) {
		smallCfg := ScaleConfig{Diplomas: 10, Articles: 20, Decisions: 10, LegalEdges: 15, Citations: 15}
		var insBuf bytes.Buffer
		insManifest, err := generateLexSimplexPGDump(&insBuf, smallCfg, true)
		if err != nil {
			t.Fatalf("generateLexSimplexPGDump(--inserts): %v", err)
		}
		dbPath := filepath.Join(t.TempDir(), "lexsimplex_inserts.vdb")
		db, err := sql.Open("vibedb", dbPath)
		if err != nil {
			t.Fatalf("sql.Open: %v", err)
		}
		defer db.Close()

		stats, err := pgdump.Import(ctx, db, bytes.NewReader(insBuf.Bytes()))
		if err != nil {
			t.Fatalf("pgdump.Import(--inserts): %v", err)
		}
		if stats.RowsImported != int64(insManifest.TotalRows) {
			t.Fatalf("--inserts RowsImported = %d, want %d", stats.RowsImported, insManifest.TotalRows)
		}
		verifyManifestParity(t, db, insManifest)
	})
}

// TestLexSimplexLivePGDumpPipe spawns a real `pg_dump --no-owner --no-privileges`
// process against $LEXSIMPLEX_PG_URL and pipes stdout straight into pgdump.Import.
// Skipped cleanly when LEXSIMPLEX_PG_URL is unset.
func TestLexSimplexLivePGDumpPipe(t *testing.T) {
	pgURL := strings.TrimSpace(os.Getenv("LEXSIMPLEX_PG_URL"))
	if pgURL == "" {
		t.Skip("set LEXSIMPLEX_PG_URL to run live PostgreSQL 16 pg_dump pipe qualification")
	}
	ctx := context.Background()
	cmd := exec.CommandContext(ctx, "pg_dump", "--no-owner", "--no-privileges", pgURL)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("StdoutPipe: %v", err)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("start pg_dump: %v", err)
	}

	dbDir := t.TempDir()
	dbPath := filepath.Join(dbDir, "live_lexsimplex.vdb")
	db, err := sql.Open("vibedb", dbPath)
	if err != nil {
		_ = cmd.Process.Kill()
		t.Fatalf("sql.Open: %v", err)
	}
	defer db.Close()

	stats, importErr := pgdump.Import(ctx, db, stdout,
		pgdump.WithSkipUnsupported(true),
		pgdump.WithProgress(5*time.Second, func(p pgdump.Progress) {
			t.Logf("[live pipe] table=%s rows=%d bytes=%.2fMiB elapsed=%s",
				p.Table, p.RowsImported, float64(p.BytesRead)/(1024*1024), p.Elapsed.Round(time.Millisecond))
		}),
	)
	waitErr := cmd.Wait()
	if importErr != nil {
		t.Fatalf("pgdump.Import(live pipe): %v (pg_dump stderr: %s)", importErr, stderr.String())
	}
	if waitErr != nil {
		t.Fatalf("pg_dump exited with error: %v (stderr: %s)", waitErr, stderr.String())
	}
	diskBytes := dirTotalBytes(dbDir)
	t.Logf("Live pg_dump pipe complete: rows=%d copy_tables=%d stmts=%d skipped=%d raw=%.2fMiB disk=%.2fMiB dur=%s",
		stats.RowsImported, stats.CopyTables, stats.Statements, stats.SkippedStatements,
		float64(stats.BytesRead)/(1024*1024), float64(diskBytes)/(1024*1024), stats.Duration.Round(time.Millisecond))
}

func BenchmarkLexSimplex_PGDumpImport(b *testing.B) {
	benchmarkLexSimplexPGDumpImport(b)
}

// BenchmarkLexSimplex_PGDumpImportBulk is the same import with
// pgdump.WithBulk(true): per-commit barriers deferred, one fence at the end.
func BenchmarkLexSimplex_PGDumpImportBulk(b *testing.B) {
	benchmarkLexSimplexPGDumpImport(b, pgdump.WithBulk(true))
}

func benchmarkLexSimplexPGDumpImport(b *testing.B, opts ...pgdump.Option) {
	ctx := context.Background()
	cfg := ScaleConfig{
		Diplomas:   200,
		Articles:   600,
		Decisions:  200,
		LegalEdges: 400,
		Citations:  400,
	}
	var dumpBuf bytes.Buffer
	manifest, err := GenerateLexSimplexPGDump(&dumpBuf, cfg)
	if err != nil {
		b.Fatalf("GenerateLexSimplexPGDump: %v", err)
	}
	dumpBytes := dumpBuf.Bytes()

	b.ReportAllocs()
	b.SetBytes(int64(len(dumpBytes)))

	var (
		totalRows   int64
		totalMalloc uint64
		lastDisk    int64
		totalDur    time.Duration
	)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		dbDir := b.TempDir()
		dbPath := filepath.Join(dbDir, "bench_import.vdb")
		db, err := sql.Open("vibedb", dbPath)
		if err != nil {
			b.Fatalf("sql.Open: %v", err)
		}
		var mBefore, mAfter runtime.MemStats
		runtime.ReadMemStats(&mBefore)
		t0 := time.Now()
		stats, err := pgdump.Import(ctx, db, bytes.NewReader(dumpBytes), opts...)
		elapsed := time.Since(t0)
		runtime.ReadMemStats(&mAfter)
		if err != nil {
			_ = db.Close()
			b.Fatalf("pgdump.Import: %v", err)
		}
		if err := db.Close(); err != nil {
			b.Fatalf("db.Close: %v", err)
		}
		if stats.RowsImported != int64(manifest.TotalRows) {
			b.Fatalf("RowsImported = %d, want %d", stats.RowsImported, manifest.TotalRows)
		}
		totalRows += stats.RowsImported
		if mAfter.Mallocs >= mBefore.Mallocs {
			totalMalloc += mAfter.Mallocs - mBefore.Mallocs
		}
		totalDur += elapsed
		lastDisk = dirTotalBytes(dbDir)
	}
	b.StopTimer()

	sec := totalDur.Seconds()
	if sec <= 0 {
		sec = 1e-9
	}
	rowsPerSec := float64(totalRows) / sec
	mbPerSec := (float64(int64(len(dumpBytes))*int64(b.N)) / (1024 * 1024)) / sec
	b.ReportMetric(rowsPerSec, "rows/s")
	b.ReportMetric(mbPerSec, "MB/s")
	b.ReportMetric(float64(totalMalloc)/float64(max(1, totalRows)), "allocs/row")
	b.ReportMetric(float64(lastDisk), "disk_B")
	b.ReportMetric(float64(len(dumpBytes)), "dump_B")
	b.ReportMetric(float64(lastDisk)/float64(len(dumpBytes)), "disk/dump")
}
