package main

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/pgdump"
	"github.com/thesyncim/vibedb/pgwire"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

const testCLIDump = `
SET statement_timeout = 0;
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
SELECT pg_catalog.set_config('search_path', '', false);

CREATE TABLE public.articles (
    id bigint NOT NULL,
    title text NOT NULL,
    tags text[] NOT NULL DEFAULT '{}'::text[]
);
CREATE SEQUENCE public.articles_id_seq START WITH 1 INCREMENT BY 1 NO MINVALUE NO MAXVALUE CACHE 1;
ALTER SEQUENCE public.articles_id_seq OWNED BY public.articles.id;
ALTER TABLE ONLY public.articles ALTER COLUMN id SET DEFAULT nextval('public.articles_id_seq'::regclass);

COPY public.articles (id, title, tags) FROM stdin;
1	Artigo 1.º	{civil,geral}
2	Artigo 2.º	{trabalho}
\.

SELECT pg_catalog.setval('public.articles_id_seq', 2, true);
ALTER TABLE ONLY public.articles ADD CONSTRAINT articles_pkey PRIMARY KEY (id);
COMMENT ON TABLE public.articles IS 'Legal articles';
`

func TestPGDumpImportCLIEmbeddedAndStdin(t *testing.T) {
	dir := t.TempDir()
	dumpFile := filepath.Join(dir, "dump.sql")
	if err := os.WriteFile(dumpFile, []byte(testCLIDump), 0o600); err != nil {
		t.Fatal(err)
	}

	// 1. Import from --file into --db with --json output.
	dbPath1 := filepath.Join(dir, "file.vdb")
	var out1, err1 bytes.Buffer
	code := runImportIO([]string{"--db", dbPath1, "--file", dumpFile, "--json"}, strings.NewReader(""), &out1, &err1)
	if code != 0 {
		t.Fatalf("runImportIO(--file) exit=%d stderr=%s", code, err1.String())
	}
	var stats pgdump.Stats
	if err := json.Unmarshal(out1.Bytes(), &stats); err != nil {
		t.Fatalf("decode json stats: %v (%s)", err, out1.String())
	}
	if stats.CopyTables != 1 || stats.RowsImported != 2 {
		t.Fatalf("stats = %+v", stats)
	}

	// 2. Import from stdin pipe (`-`) with --progress and --skip-unsupported.
	dbPath2 := filepath.Join(dir, "pipe.vdb")
	var out2, err2 bytes.Buffer
	piped := testCLIDump + "\nCREATE POLICY p_art ON public.articles FOR SELECT USING (true);\n"
	code = runImportIO(
		[]string{"--db", dbPath2, "--batch-size", "1", "--skip-unsupported", "--progress", "--progress-interval", "1ms", "-"},
		strings.NewReader(piped), &out2, &err2,
	)
	if code != 0 {
		t.Fatalf("runImportIO(stdin) exit=%d stderr=%s", code, err2.String())
	}
	if !strings.Contains(out2.String(), "2 rows") || !strings.Contains(out2.String(), "1 skipped") {
		t.Fatalf("unexpected stdout: %s", out2.String())
	}
	if !strings.Contains(err2.String(), "[vibedb import]") {
		t.Fatalf("expected progress log on stderr, got: %s", err2.String())
	}

	db, err := sql.Open("vibedb", dbPath2)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var n int
	if err := db.QueryRow(`SELECT COUNT(*) FROM articles`).Scan(&n); err != nil || n != 2 {
		t.Fatalf("count=%d err=%v, want 2", n, err)
	}
}

func TestPGDumpImportCLIPGWireDSN(t *testing.T) {
	dir := t.TempDir()
	db, err := sqldriver.Open(filepath.Join(dir, "srv.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	srv, err := pgwire.NewServer(db, pgwire.Options{Database: "lexsimplex", Auth: pgwire.Trust()})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() { _ = srv.Serve(ln) }()

	dsn := "postgres://postgres@" + ln.Addr().String() + "/lexsimplex"
	var out, errBuf bytes.Buffer
	code := runImportIO([]string{"--dsn", dsn, "-"}, strings.NewReader(testCLIDump), &out, &errBuf)
	if code != 0 {
		t.Fatalf("runImportIO(--dsn) exit=%d stderr=%s", code, errBuf.String())
	}
	_ = ln.Close()
	_ = srv.Close()
	if err := db.Close(); err != nil {
		t.Fatalf("db.Close: %v", err)
	}
	stdDB, err := sql.Open("vibedb", filepath.Join(dir, "srv.vdb"))
	if err != nil {
		t.Fatalf("sql.Open reopened: %v", err)
	}
	defer stdDB.Close()
	var count int
	if err := stdDB.QueryRow(`SELECT COUNT(*) FROM articles`).Scan(&count); err != nil || count != 2 {
		t.Fatalf("count=%d err=%v, want 2", count, err)
	}
}

func TestPGDumpImportCLIBulk(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "bulk.vdb")
	var out, errBuf bytes.Buffer
	code := runImportIO([]string{"--db", dbPath, "--bulk", "-"}, strings.NewReader(testCLIDump), &out, &errBuf)
	if code != 0 {
		t.Fatalf("runImportIO(--bulk) exit=%d stderr=%s", code, errBuf.String())
	}
	if _, err := os.Stat(dbPath + ".bulkload"); !os.IsNotExist(err) {
		t.Fatalf("bulk marker after successful import: %v", err)
	}
	db, err := sql.Open("vibedb", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var n int
	if err := db.QueryRow(`SELECT COUNT(*) FROM articles`).Scan(&n); err != nil || n != 2 {
		t.Fatalf("count=%d err=%v, want 2", n, err)
	}

	// A pgwire server owns its own durability: --bulk with --dsn is a usage error
	// reported before any connection is attempted.
	out.Reset()
	errBuf.Reset()
	code = runImportIO([]string{"--dsn", "postgres://postgres@127.0.0.1:1/db", "--bulk", "-"}, strings.NewReader(testCLIDump), &out, &errBuf)
	if code != 2 || !strings.Contains(errBuf.String(), "--bulk requires --db") {
		t.Fatalf("--bulk --dsn exit=%d stderr=%s", code, errBuf.String())
	}
}
