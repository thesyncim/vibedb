//go:build !norepl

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

	// Schema first: the post-data index is deferred and its replay is shown
	// by --progress, and the primary key rewrites no table.
	schema := testCLIDump[:strings.Index(testCLIDump, "COPY public.articles")]
	data := testCLIDump[strings.Index(testCLIDump, "COPY public.articles"):strings.Index(testCLIDump, "ALTER TABLE ONLY public.articles ADD CONSTRAINT")]
	post := "ALTER TABLE ONLY public.articles ADD CONSTRAINT articles_pkey PRIMARY KEY (id);\nCREATE INDEX articles_title_idx ON public.articles USING btree (title);\n"
	out.Reset()
	errBuf.Reset()
	firstPath := filepath.Join(dir, "first.vdb")
	code = runImportIO([]string{"--db", firstPath, "--bulk", "--progress", "--progress-interval", "1h", "-"}, strings.NewReader(schema+post+data), &out, &errBuf)
	if code != 0 {
		t.Fatalf("runImportIO(--bulk schema first) exit=%d stderr=%s", code, errBuf.String())
	}
	if !strings.Contains(errBuf.String(), "phase=post-data stmt=1/1 rows=2: CREATE INDEX articles_title_idx") {
		t.Fatalf("progress lacks the post-data replay line:\n%s", errBuf.String())
	}
	if strings.Contains(errBuf.String(), "rewritten to add a primary key") || !strings.Contains(out.String(), "1 post-data deferred") {
		t.Fatalf("schema-first summary stdout=%q stderr=%q", out.String(), errBuf.String())
	}
	out.Reset()
	errBuf.Reset()
	code = runImportIO([]string{"--db", filepath.Join(dir, "classic.vdb"), "--bulk", "-"}, strings.NewReader(schema+data+post), &out, &errBuf)
	if code != 0 || !strings.Contains(errBuf.String(), "1 table(s) were rewritten to add a primary key") {
		t.Fatalf("classic order exit=%d stderr=%s", code, errBuf.String())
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

func TestPGDumpImportCLIContinueOnError(t *testing.T) {
	dump := `CREATE TABLE public.kept (
    id bigint NOT NULL,
    v text
);

COPY public.never_created (id) FROM stdin;
1
2
\.

COPY public.kept (id, v) FROM stdin;
1	one
2	two
\.

CREATE INDEX never_created_idx ON public.never_created USING btree (id);
`
	dir := t.TempDir()
	var out, errBuf bytes.Buffer
	code := runImportIO([]string{"--db", filepath.Join(dir, "strict.vdb"), "-"}, strings.NewReader(dump), &out, &errBuf)
	if code != 1 || !strings.Contains(errBuf.String(), "never_created") || out.Len() != 0 {
		t.Fatalf("strict import exit=%d stdout=%q stderr=%q", code, out.String(), errBuf.String())
	}

	out.Reset()
	errBuf.Reset()
	dbPath := filepath.Join(dir, "continue.vdb")
	code = runImportIO([]string{"--db", dbPath, "--continue-on-error", "--json", "-"}, strings.NewReader(dump), &out, &errBuf)
	if code != 1 {
		t.Fatalf("--continue-on-error exit=%d, want 1 after passed-over failures; stderr=%s", code, errBuf.String())
	}
	for _, want := range []string{
		"failed, continuing: COPY never_created (kept 0 rows):",
		"failed, continuing: CREATE INDEX never_created_idx",
		"2 statement(s) or COPY block(s) failed and were passed over (--continue-on-error)",
	} {
		if !strings.Contains(errBuf.String(), want) {
			t.Fatalf("stderr lacks %q:\n%s", want, errBuf.String())
		}
	}
	var stats pgdump.Stats
	if err := json.Unmarshal(out.Bytes(), &stats); err != nil {
		t.Fatalf("stats JSON: %v\n%s", err, out.String())
	}
	if stats.FailureCount != 2 || len(stats.Failures) != 2 || stats.RowsImported != 2 || stats.CopyTables != 1 {
		t.Fatalf("stats = %+v", stats)
	}
	db, err := sql.Open("vibedb", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var n int
	if err := db.QueryRow(`SELECT COUNT(*) FROM kept`).Scan(&n); err != nil || n != 2 {
		t.Fatalf("kept count=%d err=%v, want 2", n, err)
	}

	errBuf.Reset()
	code = runImportIO([]string{"--dsn", "postgres://u@127.0.0.1:1/d", "--continue-on-error", "-"}, strings.NewReader(dump), &out, &errBuf)
	if code != 2 || !strings.Contains(errBuf.String(), "--continue-on-error requires --db") {
		t.Fatalf("--dsn with --continue-on-error exit=%d stderr=%q", code, errBuf.String())
	}
}
