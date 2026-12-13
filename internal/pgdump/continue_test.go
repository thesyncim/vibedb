package pgdump_test

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/pgdump"
)

// continueTestDump renders a dump with four failures between tables that
// load cleanly: a CHECK violation in the middle of a COPY block, a COPY into
// a table that does not exist, a statement on a missing table, and a
// post-data statement on a missing table.
func continueTestDump(badRow int) string {
	var b strings.Builder
	b.WriteString(`SET client_encoding = 'UTF8';

CREATE TABLE public.before_failures (
    id bigint NOT NULL,
    v text
);

CREATE TABLE public.checked (
    id bigint NOT NULL,
    lo bigint NOT NULL,
    hi bigint NOT NULL,
    CONSTRAINT lo_before_hi CHECK ((lo < hi))
);

CREATE TABLE public.after_failures (
    id bigint NOT NULL,
    v text
);

COPY public.before_failures (id, v) FROM stdin;
`)
	for i := 1; i <= 300; i++ {
		fmt.Fprintf(&b, "%d\tbefore %d\n", i, i)
	}
	b.WriteString("\\.\n\nCOPY public.checked (id, lo, hi) FROM stdin;\n")
	for i := 1; i <= 500; i++ {
		lo, hi := i, i+1
		if i == badRow {
			lo, hi = hi, lo
		}
		fmt.Fprintf(&b, "%d\t%d\t%d\n", i, lo, hi)
	}
	b.WriteString("\\.\n\nCOPY public.never_created (id) FROM stdin;\n1\n2\n3\n\\.\n\n")
	b.WriteString("INSERT INTO public.never_created VALUES (1);\n\n")
	b.WriteString("COPY public.after_failures (id, v) FROM stdin;\n")
	for i := 1; i <= 200; i++ {
		fmt.Fprintf(&b, "%d\tafter %d\n", i, i)
	}
	b.WriteString(`\.

ALTER TABLE ONLY public.after_failures
    ADD CONSTRAINT after_failures_pkey PRIMARY KEY (id);

CREATE INDEX never_created_idx ON public.never_created USING btree (id);

CREATE INDEX after_failures_v_idx ON public.after_failures USING btree (v);
`)
	return b.String()
}

func TestImportContinueOnErrorPassesOverFailures(t *testing.T) {
	const badRow = 333
	for _, bulk := range []bool{false, true} {
		t.Run(fmt.Sprintf("bulk=%t", bulk), func(t *testing.T) {
			dump := continueTestDump(badRow)
			dbPath := filepath.Join(t.TempDir(), "continue.vdb")
			var reported []pgdump.Failure
			stats := importDumpFile(t, dbPath, dump,
				pgdump.WithBulk(bulk),
				pgdump.WithContinueOnError(true),
				pgdump.WithOnFailure(func(f pgdump.Failure) { reported = append(reported, f) }),
			)
			if stats.FailureCount != 4 || len(stats.Failures) != 4 || len(reported) != 4 {
				t.Fatalf("failures count=%d recorded=%d reported=%d: %+v",
					stats.FailureCount, len(stats.Failures), len(reported), stats.Failures)
			}
			checked, missingCopy, missingInsert, missingIndex := stats.Failures[0], stats.Failures[1], stats.Failures[2], stats.Failures[3]
			if !strings.Contains(checked.Table, "checked") || !strings.Contains(checked.Error, "CHECK") ||
				checked.RowsKept <= 0 || checked.RowsKept >= badRow {
				t.Fatalf("checked failure = %+v", checked)
			}
			if !strings.Contains(missingCopy.Table, "never_created") || missingCopy.RowsKept != 0 {
				t.Fatalf("missing-table COPY failure = %+v", missingCopy)
			}
			if missingInsert.Table != "" || !strings.Contains(missingInsert.Statement, "INSERT INTO public.never_created") {
				t.Fatalf("missing-table INSERT failure = %+v", missingInsert)
			}
			if !strings.Contains(missingIndex.Statement, "never_created_idx") {
				t.Fatalf("post-data failure = %+v", missingIndex)
			}
			if wantPhase := map[bool]string{false: "", true: pgdump.PhasePostData}[bulk]; missingIndex.Phase != wantPhase {
				t.Fatalf("post-data failure phase = %q, want %q", missingIndex.Phase, wantPhase)
			}
			if stats.CopyTables != 2 || stats.RowsImported != 300+checked.RowsKept+200 {
				t.Fatalf("copy tables=%d rows=%d kept=%d", stats.CopyTables, stats.RowsImported, checked.RowsKept)
			}
			if _, err := os.Stat(dbPath + ".bulkload"); !os.IsNotExist(err) {
				t.Fatalf("bulk load marker present after a completed import: %v", err)
			}

			db, err := sql.Open("vibedb", dbPath)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			// The stream resynchronised after each failed block: the tables on
			// both sides hold every row, and the failed block left exactly the
			// committed prefix.
			for query, want := range map[string]string{
				`SELECT COUNT(*) FROM before_failures`:                  "300",
				`SELECT COUNT(*) FROM after_failures`:                   "200",
				`SELECT COUNT(*), MAX(id) FROM checked`:                 fmt.Sprintf("%d\t%d", checked.RowsKept, checked.RowsKept),
				`SELECT COUNT(*) FROM checked WHERE lo >= hi`:           "0",
				`SELECT id FROM after_failures WHERE v = 'after 77'`:    "77",
				`SELECT v FROM after_failures WHERE id = 200`:           "after 200",
				`SELECT v FROM before_failures WHERE id = 300`:          "before 300",
				`SELECT COUNT(*) FROM after_failures WHERE v > 'after'`: "200",
			} {
				if got := strings.TrimSpace(queryText(t, db, query)); got != want {
					t.Fatalf("%s = %q, want %q", query, got, want)
				}
			}
		})
	}
}

func TestImportStopsAtFirstFailureByDefault(t *testing.T) {
	db, err := sql.Open("vibedb", filepath.Join(t.TempDir(), "strict.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	stats, err := pgdump.Import(context.Background(), db, strings.NewReader(continueTestDump(333)))
	if err == nil || !strings.Contains(err.Error(), "checked") || !strings.Contains(err.Error(), "CHECK") {
		t.Fatalf("Import err = %v, want the CHECK violation in checked", err)
	}
	if stats.FailureCount != 0 || len(stats.Failures) != 0 {
		t.Fatalf("failures recorded without WithContinueOnError: %+v", stats.Failures)
	}
}

func TestImportContinueOnErrorStopsOnTruncatedCopyBlock(t *testing.T) {
	dump := continueTestDump(333)
	// Cut the stream inside the failing block, after its violating row: the
	// block has no terminator to skip to.
	cut := strings.Index(dump, "\n400\t400\t401\n")
	if cut < 0 {
		t.Fatal("row 400 not found in the test dump")
	}
	db, err := sql.Open("vibedb", filepath.Join(t.TempDir(), "truncated.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	_, err = pgdump.Import(context.Background(), db, strings.NewReader(dump[:cut+1]),
		pgdump.WithContinueOnError(true))
	if err == nil || !strings.Contains(err.Error(), "unexpected EOF before COPY terminator") {
		t.Fatalf("Import err = %v, want the missing COPY terminator", err)
	}
}

func TestImportContinueOnErrorInsertStatements(t *testing.T) {
	var b strings.Builder
	b.WriteString("CREATE TABLE public.items (\n    id bigint NOT NULL,\n    qty bigint NOT NULL,\n    CONSTRAINT qty_positive CHECK ((qty > 0))\n);\n\n")
	for i := 1; i <= 150; i++ {
		qty := i
		if i == 40 || i == 110 {
			qty = -i
		}
		fmt.Fprintf(&b, "INSERT INTO public.items (id, qty) VALUES (%d, %d);\n", i, qty)
	}
	dbPath := filepath.Join(t.TempDir(), "inserts.vdb")
	stats := importDumpFile(t, dbPath, b.String(), pgdump.WithContinueOnError(true))
	if stats.FailureCount != 2 || stats.RowsImported != 148 {
		t.Fatalf("failures=%d rows=%d: %+v", stats.FailureCount, stats.RowsImported, stats.Failures)
	}
	db, err := sql.Open("vibedb", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if got := strings.TrimSpace(queryText(t, db, `SELECT COUNT(*), MIN(qty) FROM items`)); got != "148\t1" {
		t.Fatalf("items = %q, want 148 rows with a positive minimum", got)
	}
}

// The embedded target has no SQL-level BEGIN, so a transaction block fails at
// its first statement; nothing inside a block is passed over.
func TestImportContinueOnErrorStopsAtTransactionBlock(t *testing.T) {
	dump := `CREATE TABLE public.ledger (
    id bigint NOT NULL
);

BEGIN;
INSERT INTO public.ledger (id) VALUES (1);
COMMIT;
`
	db, err := sql.Open("vibedb", filepath.Join(t.TempDir(), "txblock.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	stats, err := pgdump.Import(context.Background(), db, strings.NewReader(dump),
		pgdump.WithContinueOnError(true))
	if err == nil || !strings.Contains(err.Error(), "BEGIN") {
		t.Fatalf("Import err = %v, want the import to stop at BEGIN", err)
	}
	if stats.FailureCount != 0 {
		t.Fatalf("a failure of a transaction block was passed over: %+v", stats.Failures)
	}
}

func TestImportContinueOnErrorRejectedOverPGWire(t *testing.T) {
	var conn bytes.Buffer
	_, err := pgdump.ImportPGWireConn(context.Background(), &conn, "u", "d", "", strings.NewReader(""),
		pgdump.WithContinueOnError(true))
	if !errors.Is(err, pgdump.ErrContinueOnErrorUnsupported) {
		t.Fatalf("ImportPGWireConn err = %v, want ErrContinueOnErrorUnsupported", err)
	}
	if conn.Len() != 0 {
		t.Fatalf("the rejection wrote %d bytes to the server", conn.Len())
	}
}
