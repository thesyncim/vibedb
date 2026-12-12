package driver

import (
	"database/sql"
	"path/filepath"
	"testing"
)

func TestSQLFuncLiveEndToEnd(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "sqlfunc.vdb")
	db, err := sql.Open("vibedb", dbPath)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	setup := []string{
		`CREATE EXTENSION IF NOT EXISTS unaccent`,
		`CREATE EXTENSION IF NOT EXISTS plpgsql`,
		`CREATE OR REPLACE FUNCTION immutable_unaccent(input_text TEXT) RETURNS TEXT LANGUAGE sql IMMUTABLE PARALLEL SAFE STRICT AS $$ SELECT public.unaccent('public.unaccent', input_text); $$`,
		`CREATE OR REPLACE FUNCTION immutable_join_arr(arr TEXT[]) RETURNS TEXT LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$ SELECT COALESCE(array_to_string(arr, ' '), '') $$`,
		`CREATE OR REPLACE FUNCTION canonicalize_pt_diploma_ref(raw_kind TEXT, raw_num TEXT) RETURNS TEXT LANGUAGE plpgsql IMMUTABLE AS $$ BEGIN RETURN lower(trim(raw_kind)) || ':' || upper(trim(raw_num)); END; $$`,
	}
	for _, q := range setup {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("exec %q: %v", q, err)
		}
	}

	var out string
	if err := db.QueryRow(`SELECT immutable_unaccent('Acórdão Resolução')`).Scan(&out); err != nil {
		t.Fatalf("immutable_unaccent: %v", err)
	}
	if out != "Acordao Resolucao" {
		t.Fatalf("immutable_unaccent = %q, want %q", out, "Acordao Resolucao")
	}

	if err := db.QueryRow(`SELECT immutable_join_arr(ARRAY['civil', 'penal', 'fiscal'])`).Scan(&out); err != nil {
		t.Fatalf("immutable_join_arr: %v", err)
	}
	if out != "civil penal fiscal" {
		t.Fatalf("immutable_join_arr = %q, want %q", out, "civil penal fiscal")
	}

	if err := db.QueryRow(`SELECT canonicalize_pt_diploma_ref('  Lei ', ' 48/2024 ')`).Scan(&out); err != nil {
		t.Fatalf("canonicalize_pt_diploma_ref: %v", err)
	}
	if out != "lei:48/2024" {
		t.Fatalf("canonicalize_pt_diploma_ref = %q, want %q", out, "lei:48/2024")
	}

	// Test inside GENERATED ALWAYS AS (...) STORED column + persistence across reopen!
	if _, err := db.Exec(`
		CREATE TABLE diplomas (
			id BIGINT PRIMARY KEY,
			kind TEXT NOT NULL,
			num TEXT NOT NULL,
			tags TEXT[] NOT NULL DEFAULT ('{}'::text[]),
			canonical_ref TEXT GENERATED ALWAYS AS (canonicalize_pt_diploma_ref(kind, num)) STORED,
			fts TSVECTOR GENERATED ALWAYS AS (to_tsvector('portuguese', immutable_unaccent(immutable_join_arr(tags)))) STORED
		)
	`); err != nil {
		t.Fatalf("create table with sqlfunc generated cols: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO diplomas (id, kind, num, tags) VALUES (1, 'Decreto-Lei', '10/2025', ARRAY['resolução', 'arrendamento'])`); err != nil {
		t.Fatalf("insert diplomas: %v", err)
	}

	var ref, fts string
	if err := db.QueryRow(`SELECT canonical_ref, fts FROM diplomas WHERE id = 1`).Scan(&ref, &fts); err != nil {
		t.Fatalf("select generated cols: %v", err)
	}
	if ref != "decreto-lei:10/2025" {
		t.Fatalf("canonical_ref = %q, want %q", ref, "decreto-lei:10/2025")
	}
	if fts == "" {
		t.Fatalf("expected non-empty generated fts")
	}

	// Reopen and verify persisted SQL/PLpgSQL functions work + DROP FUNCTION signature parsing.
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := sql.Open("vibedb", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()

	if err := db2.QueryRow(`SELECT canonicalize_pt_diploma_ref('DL', '99/2024')`).Scan(&out); err != nil {
		t.Fatalf("after reopen canonicalize_pt_diploma_ref: %v", err)
	}
	if out != "dl:99/2024" {
		t.Fatalf("after reopen = %q, want dl:99/2024", out)
	}
	if _, err := db2.Exec(`DROP FUNCTION IF EXISTS public.canonicalize_pt_diploma_ref(text, text)`); err != nil {
		t.Fatalf("DROP FUNCTION with signature: %v", err)
	}
}
