package sql_test

import (
	"errors"
	"testing"

	sqlast "github.com/thesyncim/vibedb/sql"
)

func TestPGDumpPreambleGUCsAndDirectives(t *testing.T) {
	stmts := []string{
		`SET statement_timeout = 0`,
		`SET lock_timeout = 0`,
		`SET idle_in_transaction_session_timeout = 0`,
		`SET transaction_timeout = 0`,
		`SET client_encoding = 'UTF8'`,
		`SET standard_conforming_strings = on`,
		`SET check_function_bodies = false`,
		`SET xmloption = content`,
		`SET client_min_messages = warning`,
		`SET row_security = off`,
		`SET default_tablespace = ''`,
		`SET default_table_access_method = heap`,
		`SET search_path = public, pg_catalog`,
		`SET hnsw.ef_search = 100`,
		`SET pg_trgm.similarity_threshold = 0.25`,
		`RESET ALL`,
		`CREATE EXTENSION IF NOT EXISTS vector WITH SCHEMA public`,
		`CREATE EXTENSION IF NOT EXISTS btree_gist WITH SCHEMA public`,
		`CREATE EXTENSION IF NOT EXISTS unaccent WITH SCHEMA public`,
		`CREATE EXTENSION IF NOT EXISTS pg_trgm WITH SCHEMA public`,
		`CREATE EXTENSION IF NOT EXISTS fuzzystrmatch WITH SCHEMA public`,
		`CREATE EXTENSION IF NOT EXISTS plpgsql WITH SCHEMA pg_catalog`,
		`CREATE INDEX CONCURRENTLY idx_diplomas_ref ON public.diplomas USING btree (canonical_ref)`,
	}
	for _, src := range stmts {
		stmt, err := sqlast.ParseStatement(src)
		if err != nil {
			t.Fatalf("ParseStatement(%q): %v", src, err)
		}
		if stmt.Kind.IsQuery() != sqlast.KindOf(src).IsQuery() {
			t.Fatalf("KindOf(%q).IsQuery() = %v, ParseStatement = %v", src, sqlast.KindOf(src).IsQuery(), stmt.Kind.IsQuery())
		}
	}
}

func TestSetConfigAndSetValParsing(t *testing.T) {
	for _, src := range []string{
		`SELECT pg_catalog.set_config('search_path', '', false)`,
		`SELECT pg_catalog.setval('public.diplomas_id_seq', 600, true)`,
		`SELECT pg_catalog.setval('public.diplomas_id_seq', 1, false)`,
	} {
		stmt, err := sqlast.ParseStatement(src)
		if err != nil {
			t.Fatalf("ParseStatement(%q): %v", src, err)
		}
		if stmt.Kind != sqlast.KindSelect {
			t.Fatalf("Kind(%q) = %v, want Select", src, stmt.Kind)
		}
	}
}

func TestCreateSequenceOwnedByAndOwnerParsing(t *testing.T) {
	cs, err := sqlast.ParseStatement(`CREATE SEQUENCE IF NOT EXISTS public.diplomas_id_seq AS bigint START WITH 1 INCREMENT BY 1 NO MINVALUE NO MAXVALUE CACHE 1`)
	if err != nil {
		t.Fatalf("CREATE SEQUENCE: %v", err)
	}
	if cs.Kind != sqlast.KindCreateSequence || cs.CreateSequence.Name != "diplomas_id_seq" {
		t.Fatalf("CreateSequence = %+v", cs.CreateSequence)
	}

	asOwned, err := sqlast.ParseStatement(`ALTER SEQUENCE public.diplomas_id_seq OWNED BY public.diplomas.id`)
	if err != nil {
		t.Fatalf("ALTER SEQUENCE OWNED BY: %v", err)
	}
	if !asOwned.AlterSequence.Options.HasOwnedBy ||
		asOwned.AlterSequence.Options.OwnedByTable != "diplomas" ||
		asOwned.AlterSequence.Options.OwnedByColumn != "id" {
		t.Fatalf("AlterSequence OWNED BY = %+v", asOwned.AlterSequence)
	}

	asOwner, err := sqlast.ParseStatement(`ALTER SEQUENCE public.diplomas_id_seq OWNER TO lexsimplex`)
	if err != nil {
		t.Fatalf("ALTER SEQUENCE OWNER TO: %v", err)
	}
	if !asOwner.AlterSequence.HasOwnerTo || asOwner.AlterSequence.OwnerTo != "lexsimplex" {
		t.Fatalf("AlterSequence OWNER TO = %+v", asOwner.AlterSequence)
	}
}

func TestAlterTableOnlyConstraintsAndOwners(t *testing.T) {
	cases := []struct {
		src  string
		kind sqlast.Kind
	}{
		{`ALTER TABLE ONLY public.diplomas ALTER COLUMN id SET DEFAULT nextval('public.diplomas_id_seq'::regclass)`, sqlast.KindAlterTable},
		{`ALTER TABLE ONLY public.diplomas ADD CONSTRAINT diplomas_pkey PRIMARY KEY (id)`, sqlast.KindAlterTable},
		{`ALTER TABLE ONLY public.diplomas ADD CONSTRAINT diplomas_eli_key UNIQUE (eli)`, sqlast.KindAlterTable},
		{`ALTER TABLE ONLY public.article_versions ADD CONSTRAINT av_diploma_fk FOREIGN KEY (diploma_id) REFERENCES public.diplomas(id) ON DELETE CASCADE`, sqlast.KindAlterTable},
		{`ALTER TABLE ONLY public.article_versions ADD CONSTRAINT no_overlap EXCLUDE USING gist (diploma_id WITH =, article_key WITH =, valid_range WITH &&)`, sqlast.KindAlterTable},
		{`ALTER TABLE ONLY public.diplomas ADD CONSTRAINT chk_rank CHECK (norm_rank >= 0)`, sqlast.KindAlterTable},
		{`ALTER TABLE public.diplomas OWNER TO lexsimplex`, sqlast.KindAlterTable},
		{`ALTER TABLE ONLY public.diplomas OWNER TO lexsimplex`, sqlast.KindAlterTable},
		{`ALTER FUNCTION public.immutable_unaccent(text) OWNER TO lexsimplex`, sqlast.KindAlterOwner},
		{`ALTER VIEW public.active_diplomas OWNER TO lexsimplex`, sqlast.KindAlterOwner},
		{`ALTER MATERIALIZED VIEW public.mv_stats OWNER TO lexsimplex`, sqlast.KindAlterOwner},
	}
	for _, tc := range cases {
		stmt, err := sqlast.ParseStatement(tc.src)
		if err != nil {
			t.Fatalf("ParseStatement(%q): %v", tc.src, err)
		}
		if stmt.Kind != tc.kind {
			t.Fatalf("Kind(%q) = %v, want %v", tc.src, stmt.Kind, tc.kind)
		}
	}
}

func TestCommentOnParsing(t *testing.T) {
	cases := []string{
		`COMMENT ON EXTENSION vector IS 'vector data type and ivfflat and hnsw access methods'`,
		`COMMENT ON TABLE public.diplomas IS 'Portuguese legal diplomas'`,
		`COMMENT ON COLUMN public.diplomas.eli IS 'European Legislation Identifier'`,
		`COMMENT ON INDEX public.idx_diplomas_eli IS 'ELI lookup index'`,
		`COMMENT ON FUNCTION public.immutable_unaccent(text) IS 'Immutable unaccent wrapper'`,
		`COMMENT ON SEQUENCE public.diplomas_id_seq IS 'Diploma ID sequence'`,
		`COMMENT ON TABLE public.diplomas IS NULL`,
	}
	for _, src := range cases {
		stmt, err := sqlast.ParseStatement(src)
		if err != nil {
			t.Fatalf("ParseStatement(%q): %v", src, err)
		}
		if stmt.Kind != sqlast.KindComment || stmt.Comment == nil {
			t.Fatalf("Kind(%q) = %v, want Comment", src, stmt.Kind)
		}
	}
}

func TestTriggerDDLFailsClosed(t *testing.T) {
	for _, src := range []string{
		`CREATE TRIGGER audit BEFORE TRUNCATE ON events FOR EACH ROW EXECUTE FUNCTION audit_event()`,
		`CREATE CONSTRAINT TRIGGER audit AFTER INSERT ON events FOR EACH ROW EXECUTE FUNCTION audit_event()`,
		`CREATE EVENT TRIGGER audit ON ddl_command_end EXECUTE FUNCTION audit_event()`,
		`DROP EVENT TRIGGER audit`,
		`ALTER TABLE ONLY public.events DISABLE TRIGGER ALL`,
		`ALTER TABLE ONLY public.events ENABLE TRIGGER ALL`,
		`ALTER TABLE public.events ENABLE ALWAYS TRIGGER audit`,
		`ALTER TABLE public.events ENABLE REPLICA TRIGGER audit`,
		`ALTER TABLE public.events ADD COLUMN x int, DISABLE TRIGGER USER`,
	} {
		_, err := sqlast.ParseStatement(src)
		var unsupported *sqlast.FeatureNotSupportedError
		if !errors.As(err, &unsupported) {
			t.Fatalf("%s: %v", src, err)
		}
	}
}
