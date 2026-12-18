package pgdump_test

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"io"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/pgdump"
	"github.com/thesyncim/vibedb/pgwire"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func TestDecodeCopyRowZeroAlloc(t *testing.T) {
	line := []byte("42\tCódigo Civil\\nArtigo 442.º\\tSinal\\r\\\\ok\\b\\f\\v\\040\\x41\t\\N\t{direito,\"código civil\",NULL}\t[0.25,0.5,0.75]\t{\"k\":\"v\"}\n")
	var scratch pgdump.CopyRowScratch
	if err := pgdump.DecodeCopyRow(line, &scratch); err != nil {
		t.Fatalf("DecodeCopyRow warmup: %v", err)
	}
	if len(scratch.Fields) != 6 {
		t.Fatalf("fields = %d, want 6", len(scratch.Fields))
	}
	if string(scratch.Fields[0].Data) != "42" || scratch.Fields[0].IsNull {
		t.Fatalf("field[0] = %q null=%v", scratch.Fields[0].Data, scratch.Fields[0].IsNull)
	}
	wantEscaped := "Código Civil\nArtigo 442.º\tSinal\r\\ok\b\f\v A"
	if string(scratch.Fields[1].Data) != wantEscaped {
		t.Fatalf("field[1] = %q, want %q", scratch.Fields[1].Data, wantEscaped)
	}
	if !scratch.Fields[2].IsNull {
		t.Fatalf("field[2] IsNull = false, want true")
	}
	if string(scratch.Fields[3].Data) != `{direito,"código civil",NULL}` {
		t.Fatalf("field[3] = %q", scratch.Fields[3].Data)
	}

	// Verify AppendPGArrayToJSON correctness and zero allocs when dst is warm.
	arrBuf := make([]byte, 0, 128)
	var err error
	arrBuf, err = pgdump.AppendPGArrayToJSON(arrBuf[:0], scratch.Fields[3].Data)
	if err != nil {
		t.Fatalf("AppendPGArrayToJSON: %v", err)
	}
	if string(arrBuf) != `["direito","código civil",null]` {
		t.Fatalf("AppendPGArrayToJSON = %s", arrBuf)
	}

	if testing.Short() {
		return
	}
	allocs := testing.AllocsPerRun(100, func() {
		if err := pgdump.DecodeCopyRow(line, &scratch); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("DecodeCopyRow allocs/run = %.2f, want 0", allocs)
	}
	arrAllocs := testing.AllocsPerRun(100, func() {
		var aErr error
		arrBuf, aErr = pgdump.AppendPGArrayToJSON(arrBuf[:0], scratch.Fields[3].Data)
		if aErr != nil {
			t.Fatal(aErr)
		}
	})
	if arrAllocs != 0 {
		t.Fatalf("AppendPGArrayToJSON allocs/run = %.2f, want 0", arrAllocs)
	}
}

func BenchmarkDecodeCopyRow(b *testing.B) {
	line := []byte("1024\tDecreto-Lei n.º 47344/1966\\nArtigo 442.º — Sinal e execução específica\\t§1\\r\\\\ref\t\\N\t{CONTRATO-PROMESSA,\"EXECUÇÃO ESPECÍFICA\",SINAL}\t{\"norm_rank\":90,\"vertical\":\"notariado\"}\t[1966-11-25,)\n")
	var scratch pgdump.CopyRowScratch
	if err := pgdump.DecodeCopyRow(line, &scratch); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.SetBytes(int64(len(line)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := pgdump.DecodeCopyRow(line, &scratch); err != nil {
			b.Fatal(err)
		}
	}
}

func TestStreamReaderPGDumpIdiomsAndLargeRow(t *testing.T) {
	hugeText := strings.Repeat("Acórdão do Supremo Tribunal de Justiça — Jurisprudência Consolidada. ", 8000) // ~560 KiB single row!
	dump := strings.Join([]string{
		"--",
		"-- PostgreSQL database dump",
		"--",
		`\restrict 9f8e7d6c5b4a`,
		`SET statement_timeout = 0;`,
		`SET transaction_timeout = 0;`,
		`/* outer /* nested ; comment */ still comment */`,
		`CREATE FUNCTION public.fn_semi(a text) RETURNS text LANGUAGE sql AS $$`,
		`    SELECT a || '; inside dollar quote';`,
		`$$;`,
		`CREATE FUNCTION public.fn_tag(a text) RETURNS text LANGUAGE plpgsql AS $body$`,
		`BEGIN`,
		`    RETURN E'escaped \' quote; ' || a;`,
		`END;`,
		`$body$;`,
		`COPY public.docs (id, body) FROM stdin;`,
		"1\t" + hugeText,
		"2\tline1\\nline2\\tcol2",
		`\.`,
		`\unrestrict 9f8e7d6c5b4a`,
		`SELECT pg_catalog.setval('public.docs_id_seq', 2, true);`,
		"",
	}, "\n")

	sr := pgdump.NewStreamReader(strings.NewReader(dump))
	var sqlStmts []string
	var copyRows [][]string
	var scratch pgdump.CopyRowScratch

	for {
		kind, sqlBytes, hdr, err := sr.NextStatement()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("NextStatement: %v", err)
		}
		switch kind {
		case pgdump.ChunkSQL:
			sqlStmts = append(sqlStmts, string(sqlBytes))
		case pgdump.ChunkCopy:
			if hdr.Table != "docs" || hdr.Schema != "public" || len(hdr.Columns) != 2 {
				t.Fatalf("unexpected CopyHeader: %+v", hdr)
			}
			for {
				line, err := sr.ReadCopyLine()
				if err != nil {
					t.Fatalf("ReadCopyLine: %v", err)
				}
				if pgdump.IsCopyTerminator(line) {
					break
				}
				if err := pgdump.DecodeCopyRow(line, &scratch); err != nil {
					t.Fatalf("DecodeCopyRow: %v", err)
				}
				row := make([]string, len(scratch.Fields))
				for i, f := range scratch.Fields {
					row[i] = string(f.Data)
				}
				copyRows = append(copyRows, row)
			}
		}
	}

	if len(sqlStmts) != 5 {
		t.Fatalf("sqlStmts = %d (%v), want 5", len(sqlStmts), sqlStmts)
	}
	if !strings.Contains(sqlStmts[2], "inside dollar quote") {
		t.Fatalf("dollar-quoted function split unexpectedly: %q", sqlStmts[2])
	}
	if !strings.Contains(sqlStmts[3], "$body$") {
		t.Fatalf("tagged dollar-quoted function split unexpectedly: %q", sqlStmts[3])
	}
	if len(copyRows) != 2 {
		t.Fatalf("copyRows = %d, want 2", len(copyRows))
	}
	if copyRows[0][0] != "1" || copyRows[0][1] != hugeText {
		t.Fatalf("huge 560 KiB COPY row mismatch: len=%d want=%d", len(copyRows[0][1]), len(hugeText))
	}
	if copyRows[1][1] != "line1\nline2\tcol2" {
		t.Fatalf("row 2 = %q", copyRows[1][1])
	}
	if sr.BytesRead() != int64(len(dump)) {
		t.Fatalf("BytesRead = %d, want %d", sr.BytesRead(), len(dump))
	}
}

const samplePG16Dump = `
--
-- PostgreSQL database dump
--
\restrict pgdump_test_token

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
SET default_tablespace = '';
SET default_table_access_method = heap;

CREATE EXTENSION IF NOT EXISTS unaccent WITH SCHEMA public;
COMMENT ON EXTENSION unaccent IS 'text search dictionary that removes accents';

CREATE FUNCTION public.norm_label(s text) RETURNS text LANGUAGE sql IMMUTABLE STRICT AS $$
    SELECT lower(public.unaccent(s));
$$;
ALTER FUNCTION public.norm_label(text) OWNER TO postgres;

CREATE TABLE public.items (
    id bigint NOT NULL,
    code text NOT NULL,
    title text NOT NULL,
    tags text[] NOT NULL DEFAULT '{}'::text[],
    meta jsonb,
    vec public.vector(4),
    valid_range daterange NOT NULL
);
ALTER TABLE public.items OWNER TO postgres;

CREATE SEQUENCE public.items_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;
ALTER SEQUENCE public.items_id_seq OWNER TO postgres;
ALTER SEQUENCE public.items_id_seq OWNED BY public.items.id;
ALTER TABLE ONLY public.items ALTER COLUMN id SET DEFAULT nextval('public.items_id_seq'::regclass);

COPY public.items (id, code, title, tags, meta, vec, valid_range) FROM stdin;
1	CC-442	Código Civil\nArtigo 442.º\tSinal	{sinal,"execução específica"}	{"rank":90}	[1,0,0,0]	[1966-11-25,)
2	CT-351	Código do Trabalho\\Rev	{despedimento,indemnização}	\N	[0,1,0,0]	[2009-02-12,2024-01-01)
\.

SELECT pg_catalog.setval('public.items_id_seq', 2, true);

ALTER TABLE ONLY public.items ADD CONSTRAINT items_pkey PRIMARY KEY (id);
ALTER TABLE ONLY public.items ADD CONSTRAINT items_code_key UNIQUE (code);
ALTER TABLE ONLY public.items ADD CONSTRAINT items_no_overlap EXCLUDE USING gist (code WITH =, valid_range WITH &&);
CREATE INDEX idx_items_vec ON public.items USING hnsw (vec public.vector_cosine_ops);
COMMENT ON TABLE public.items IS 'Legal items table';
COMMENT ON COLUMN public.items.title IS 'Article title';
\unrestrict pgdump_test_token
`

func TestImportEmbeddedPGDumpAndSkipUnsupported(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "import.vdb")
	db, err := sql.Open("vibedb", dbPath)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	defer db.Close()

	// Exercise two unsupported statements outside a transaction.
	dumpWithExtras := samplePG16Dump + "\nCREATE POLICY p_items ON public.items FOR SELECT USING (true);\nALTER TABLE ONLY public.items DISABLE TRIGGER ALL;\n"

	var progressCalls int
	stats, err := pgdump.Import(ctx, db, strings.NewReader(dumpWithExtras),
		pgdump.WithBatchSize(1),
		pgdump.WithSkipUnsupported(true),
		pgdump.WithProgress(0, func(p pgdump.Progress) { progressCalls++ }),
	)
	if err != nil {
		t.Fatalf("pgdump.Import: %v", err)
	}
	if stats.CopyTables != 1 || stats.RowsImported != 2 {
		t.Fatalf("stats = %+v, want CopyTables=1 RowsImported=2", stats)
	}
	if stats.SkippedStatements != 2 {
		t.Fatalf("SkippedStatements = %d, want 2", stats.SkippedStatements)
	}
	if progressCalls == 0 {
		t.Fatalf("expected progress callbacks")
	}

	// Verify sequence setval continuity: omitting id produces id = 3.
	if _, err := db.ExecContext(ctx,
		`INSERT INTO public.items (code, title, tags, vec, valid_range) VALUES ('NRAU-1', 'Arrendamento', '{arrendamento}', '[0,0,1,0]', '[2006-06-27,)')`,
	); err != nil {
		t.Fatalf("post-import insert: %v", err)
	}
	var nextID int64
	var normTitle string
	if err := db.QueryRowContext(ctx, `SELECT id, norm_label(title) FROM items WHERE code = 'NRAU-1'`).Scan(&nextID, &normTitle); err != nil {
		t.Fatalf("select post-import row: %v", err)
	}
	if nextID != 3 || normTitle != "arrendamento" {
		t.Fatalf("got id=%d normTitle=%q, want 3 / arrendamento", nextID, normTitle)
	}

	// Verify EXCLUDE constraint rejects overlapping insert on existing code.
	if _, err := db.ExecContext(ctx,
		`INSERT INTO items (code, title, valid_range) VALUES ('CC-442', 'Overlap', '[2020-01-01,2025-01-01)')`,
	); err == nil {
		t.Fatal("expected EXCLUDE/UNIQUE violation on overlapping code")
	}
}

func TestImportPGWireTCP(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	dbPath := filepath.Join(t.TempDir(), "pgwire_import.vdb")
	db, err := sqldriver.Open(dbPath)
	if err != nil {
		t.Fatalf("sqldriver.Open: %v", err)
	}
	defer db.Close()

	srv, err := pgwire.NewServer(db, pgwire.Options{
		Database: "lexsimplex",
		Auth:     pgwire.Trust(),
	})
	if err != nil {
		t.Fatalf("pgwire.NewServer: %v", err)
	}
	defer srv.Close()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	defer ln.Close()
	go func() {
		_ = srv.Serve(ln)
	}()

	dsn := "postgres://postgres@" + ln.Addr().String() + "/lexsimplex?sslmode=disable"
	stats, err := pgdump.ImportPGWire(ctx, dsn, bytes.NewBufferString(samplePG16Dump),
		pgdump.WithBatchSize(100),
	)
	if err != nil {
		t.Fatalf("ImportPGWire: %v", err)
	}
	if stats.CopyTables != 1 || stats.RowsImported != 2 {
		t.Fatalf("pgwire stats = %+v, want CopyTables=1 RowsImported=2", stats)
	}

	for _, tc := range []struct {
		sql         string
		skip        bool
		wantSkipped int64
	}{
		{"ALTER TABLE ONLY public.items ENABLE TRIGGER ALL;", false, 0},
		{"ALTER TABLE ONLY public.items DISABLE TRIGGER ALL;", true, 1},
		{"BEGIN; ALTER TABLE public.items ENABLE TRIGGER audit; COMMIT;", true, 0},
	} {
		got, e := pgdump.ImportPGWire(ctx, dsn, strings.NewReader(tc.sql), pgdump.WithSkipUnsupported(tc.skip))
		var pgErr *pgdump.PGError
		if got.SkippedStatements != tc.wantSkipped || (tc.wantSkipped == 0 && (!errors.As(e, &pgErr) || pgErr.Code != "0A000")) || tc.wantSkipped != 0 && e != nil {
			t.Fatalf("%s: %+v %v", tc.sql, got, e)
		}
	}
	// Close server + database and reopen via database/sql to prove full durability
	// of pgwire-imported tables, sequences, indexes, and functions.
	_ = ln.Close()
	_ = srv.Close()
	if err := db.Close(); err != nil {
		t.Fatalf("db.Close: %v", err)
	}
	stdDB, err := sql.Open("vibedb", dbPath)
	if err != nil {
		t.Fatalf("sql.Open reopened: %v", err)
	}
	defer stdDB.Close()
	var count int
	if err := stdDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM items`).Scan(&count); err != nil {
		t.Fatalf("count: %v", err)
	}
	if count != 2 {
		t.Fatalf("count = %d, want 2", count)
	}
	// Verify setval continuity on imported sequence.
	if _, err := stdDB.ExecContext(ctx, `INSERT INTO items (code, title, valid_range) VALUES ('CPC-1', 'Processo', '[2013-09-01,)')`); err != nil {
		t.Fatalf("insert after pgwire import: %v", err)
	}
	var id int64
	if err := stdDB.QueryRowContext(ctx, `SELECT id FROM items WHERE code = 'CPC-1'`).Scan(&id); err != nil {
		t.Fatalf("select id: %v", err)
	}
	if id != 3 {
		t.Fatalf("post-pgwire-import id = %d, want 3", id)
	}
}

func TestImportTriggerDirectives(t *testing.T) {
	for _, bulk := range []bool{false, true} {
		for _, skip := range []bool{false, true} {
			db, err := sql.Open("vibedb", filepath.Join(t.TempDir(), "triggers.vdb"))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			const dump = "CREATE TABLE events (id INTEGER PRIMARY KEY); ALTER TABLE ONLY public.events DISABLE TRIGGER ALL; ALTER TABLE public.events ENABLE ALWAYS TRIGGER audit;"
			n := 0
			stats, err := pgdump.Import(t.Context(), db, strings.NewReader(dump), pgdump.WithBulk(bulk), pgdump.WithSkipUnsupported(skip), pgdump.WithOnSkipped(func(sql string, e error) {
				if !strings.Contains(sql, "TRIGGER") || e == nil {
					t.Fatalf("skip: %s %v", sql, e)
				}
				n++
			}))
			if skip && (err != nil || n != 2 || stats.SkippedStatements != 2) || !skip && (err == nil || n != 0 || stats.SkippedStatements != 0) {
				t.Fatalf("bulk=%v skip=%v stats=%+v err=%v", bulk, skip, stats, err)
			}
		}
	}
}

func TestImportMissingTriggerFunctionIsNotSkipped(t *testing.T) {
	const dump = `CREATE TABLE items (id INTEGER PRIMARY KEY);
CREATE TRIGGER trg_items BEFORE INSERT ON items FOR EACH ROW EXECUTE FUNCTION missing_guard();`
	for _, bulk := range []bool{false, true} {
		db, err := sql.Open("vibedb", filepath.Join(t.TempDir(), "missing.vdb"))
		if err != nil {
			t.Fatal(err)
		}
		stats, err := pgdump.Import(t.Context(), db, strings.NewReader(dump), pgdump.WithBulk(bulk), pgdump.WithSkipUnsupported(true))
		db.Close()
		if err == nil || !strings.Contains(err.Error(), "trigger function does not exist: missing_guard") || stats.SkippedStatements != 0 {
			t.Fatalf("bulk=%v: skipped=%d err=%v", bulk, stats.SkippedStatements, err)
		}
	}
}
