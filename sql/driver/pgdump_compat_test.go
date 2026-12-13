package driver_test

import (
	"database/sql"
	"path/filepath"
	"testing"

	_ "github.com/thesyncim/vibedb/sql/driver"
)

func TestPGDumpSetConfigSetValAndAlterTableOnly(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "pgdump_driver.vdb")
	db, err := sql.Open("vibedb", dbPath)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	defer db.Close()

	// 1. Standard PG16/17 pg_dump preamble GUCs.
	for _, guc := range []string{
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
		`SET hnsw.ef_search = 64`,
		`SET pg_trgm.similarity_threshold = 0.25`,
	} {
		if _, err := db.Exec(guc); err != nil {
			t.Fatalf("Exec(%q): %v", guc, err)
		}
	}

	// 2. SELECT pg_catalog.set_config('search_path', '', false).
	var scVal string
	if err := db.QueryRow(`SELECT pg_catalog.set_config('search_path', '', false)`).Scan(&scVal); err != nil {
		t.Fatalf("set_config: %v", err)
	}
	if scVal != "" {
		t.Fatalf("set_config returned %q, want empty", scVal)
	}

	// 3. PK-less CREATE TABLE + sequence + OWNED BY + SET DEFAULT nextval('public.seq'::regclass).
	ddl := []string{
		`CREATE EXTENSION IF NOT EXISTS unaccent WITH SCHEMA public`,
		`CREATE EXTENSION IF NOT EXISTS btree_gist WITH SCHEMA public`,
		`CREATE FUNCTION public.clean_ref(s text) RETURNS text LANGUAGE sql IMMUTABLE STRICT AS $$ SELECT lower(public.unaccent(s)); $$`,
		`ALTER FUNCTION public.clean_ref(text) OWNER TO lexsimplex`,
		`CREATE TABLE public.diplomas (id bigint NOT NULL, eli text NOT NULL, tags text[] NOT NULL DEFAULT '{}'::text[])`,
		`ALTER TABLE public.diplomas OWNER TO lexsimplex`,
		`CREATE SEQUENCE public.diplomas_id_seq AS bigint START WITH 1 INCREMENT BY 1 NO MINVALUE NO MAXVALUE CACHE 1`,
		`ALTER SEQUENCE public.diplomas_id_seq OWNER TO lexsimplex`,
		`ALTER SEQUENCE public.diplomas_id_seq OWNED BY public.diplomas.id`,
		`ALTER TABLE ONLY public.diplomas ALTER COLUMN id SET DEFAULT nextval('public.diplomas_id_seq'::regclass)`,
		`INSERT INTO public.diplomas (id, eli, tags) VALUES (10, 'eli/10', '{direito,"código civil"}')`,
		`INSERT INTO public.diplomas (id, eli, tags) VALUES (20, 'eli/20', '{trabalho}')`,
		`ALTER TABLE ONLY public.diplomas ADD CONSTRAINT diplomas_pkey PRIMARY KEY (id)`,
		`ALTER TABLE ONLY public.diplomas ADD CONSTRAINT diplomas_eli_key UNIQUE (eli)`,
		`COMMENT ON TABLE public.diplomas IS 'Diplomas table'`,
		`COMMENT ON COLUMN public.diplomas.eli IS 'ELI identifier'`,
		`COMMENT ON SEQUENCE public.diplomas_id_seq IS 'Diploma ID sequence'`,
		`COMMENT ON FUNCTION public.clean_ref(text) IS 'Ref normalizer'`,
	}
	for _, stmt := range ddl {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("Exec(%q): %v", stmt, err)
		}
	}

	// 4. setval('public.diplomas_id_seq', 20, true) must advance real sequence to 21 on next INSERT.
	var sv int64
	if err := db.QueryRow(`SELECT pg_catalog.setval('public.diplomas_id_seq', 20, true)`).Scan(&sv); err != nil {
		t.Fatalf("setval: %v", err)
	}
	if sv != 20 {
		t.Fatalf("setval = %d, want 20", sv)
	}
	if _, err := db.Exec(`INSERT INTO public.diplomas (eli) VALUES ('eli/21')`); err != nil {
		t.Fatalf("insert omitting id after setval: %v", err)
	}
	var gotID int64
	var gotTags string
	if err := db.QueryRow(`SELECT id, tags FROM public.diplomas WHERE eli = 'eli/21'`).Scan(&gotID, &gotTags); err != nil {
		t.Fatalf("query inserted row: %v", err)
	}
	if gotID != 21 {
		t.Fatalf("generated id = %d, want 21", gotID)
	}
	if gotTags != "[]" {
		t.Fatalf("default tags = %q, want []", gotTags)
	}

	// 5. Verify PK & UNIQUE constraints enforced after promotion.
	if _, err := db.Exec(`INSERT INTO public.diplomas (id, eli) VALUES (10, 'eli/dup-pk')`); err == nil {
		t.Fatal("expected duplicate PK error after ADD CONSTRAINT PRIMARY KEY")
	}
	if _, err := db.Exec(`INSERT INTO public.diplomas (id, eli) VALUES (99, 'eli/10')`); err == nil {
		t.Fatal("expected duplicate UNIQUE error after ADD CONSTRAINT UNIQUE")
	}

	// 6. Close and reopen to confirm full catalog + sequence + rekeyed storage durability.
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	reopened, err := sql.Open("vibedb", dbPath)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()

	if _, err := reopened.Exec(`INSERT INTO public.diplomas (eli) VALUES ('eli/22')`); err != nil {
		t.Fatalf("insert after reopen: %v", err)
	}
	if err := reopened.QueryRow(`SELECT id FROM public.diplomas WHERE eli = 'eli/22'`).Scan(&gotID); err != nil {
		t.Fatalf("select after reopen: %v", err)
	}
	// Sequences persist a SEQ_LOG_VALS (32) durable high-water window on first nextval;
	// post-reopen nextval must advance strictly past prior max ID without collision.
	if gotID <= 21 {
		t.Fatalf("post-reopen generated id = %d, want > 21", gotID)
	}
}
