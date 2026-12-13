package pgwire

import (
	"testing"
)

func TestPGDumpStatementsOverPGWire(t *testing.T) {
	c := connectSQLCatalog(t)

	stmts := []string{
		`SET statement_timeout = 0`,
		`SET lock_timeout = 0`,
		`SET idle_in_transaction_session_timeout = 0`,
		`SET transaction_timeout = 0`,
		`SET client_encoding = 'UTF8'`,
		`SET standard_conforming_strings = on`,
		`SELECT pg_catalog.set_config('search_path', '', false)`,
		`SET check_function_bodies = false`,
		`SET xmloption = content`,
		`SET client_min_messages = warning`,
		`SET row_security = off`,
		`SET default_tablespace = ''`,
		`SET default_table_access_method = heap`,
		`CREATE EXTENSION IF NOT EXISTS unaccent WITH SCHEMA public`,
		`COMMENT ON EXTENSION unaccent IS 'removes accents'`,
		`CREATE FUNCTION public.norm_pt(s text) RETURNS text LANGUAGE sql IMMUTABLE STRICT AS $$ SELECT lower(public.unaccent(s)); $$`,
		`ALTER FUNCTION public.norm_pt(text) OWNER TO postgres`,
		`CREATE TABLE public.diplomas (id bigint NOT NULL, eli text NOT NULL, tags text[] NOT NULL DEFAULT '{}'::text[])`,
		`ALTER TABLE public.diplomas OWNER TO postgres`,
		`CREATE SEQUENCE public.diplomas_id_seq START WITH 1 INCREMENT BY 1 NO MINVALUE NO MAXVALUE CACHE 1`,
		`ALTER SEQUENCE public.diplomas_id_seq OWNER TO postgres`,
		`ALTER SEQUENCE public.diplomas_id_seq OWNED BY public.diplomas.id`,
		`ALTER TABLE ONLY public.diplomas ALTER COLUMN id SET DEFAULT nextval('public.diplomas_id_seq'::regclass)`,
		`INSERT INTO public.diplomas (id, eli, tags) VALUES (5, 'eli/5', '{civil,"registo predial"}')`,
		`SELECT pg_catalog.setval('public.diplomas_id_seq', 5, true)`,
		`ALTER TABLE ONLY public.diplomas ADD CONSTRAINT diplomas_pkey PRIMARY KEY (id)`,
		`ALTER TABLE ONLY public.diplomas ADD CONSTRAINT diplomas_eli_key UNIQUE (eli)`,
		`COMMENT ON TABLE public.diplomas IS 'Portuguese legal diplomas'`,
		`INSERT INTO public.diplomas (eli) VALUES ('eli/6')`,
	}

	for _, q := range stmts {
		msgs := c.query(q)
		if has(msgs, msgErrorResponse) {
			t.Fatalf("query %q failed with PG error: %s", q, formatError(find(t, msgs, msgErrorResponse).body))
		}
	}

	// Verify nextval advanced to 6 and norm_pt UDF executes cleanly over pgwire.
	msgs := requireSelect(t, c, `SELECT id, norm_pt('Código') FROM public.diplomas WHERE eli = 'eli/6'`)
	rows := rowsOf(t, msgs)
	if len(rows) != 1 || len(rows[0]) != 2 || string(rows[0][0]) != "6" || string(rows[0][1]) != `"codigo"` {
		t.Fatalf("rows = %q, want [[6 \"codigo\"]]", rows)
	}
}
