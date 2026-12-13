package pgdump_test

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/pgdump"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// bulkTestDump renders a pg_dump-shaped script: PK-less pre-data tables, COPY
// data, then post-data PRIMARY KEY, UNIQUE, FOREIGN KEY, and CREATE INDEX, the
// order a real pg_dump emits.
func bulkTestDump(rows int) string {
	var b strings.Builder
	b.WriteString(`SET statement_timeout = 0;
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
SELECT pg_catalog.set_config('search_path', '', false);

CREATE TABLE public.accounts (
    id bigint NOT NULL,
    email text NOT NULL,
    region text NOT NULL
);

CREATE TABLE public.events (
    id bigint NOT NULL,
    account_id bigint NOT NULL,
    kind text NOT NULL,
    amount numeric,
    note text
);

COPY public.accounts (id, email, region) FROM stdin;
`)
	accounts := rows/10 + 1
	for i := 1; i <= accounts; i++ {
		fmt.Fprintf(&b, "%d\tuser%d@example.com\tregion-%d\n", i, i, i%7)
	}
	b.WriteString("\\.\n\nCOPY public.events (id, account_id, kind, amount, note) FROM stdin;\n")
	kinds := []string{"deposit", "withdrawal", "transfer", "fee"}
	for i := 1; i <= rows; i++ {
		note := fmt.Sprintf("note %d", i)
		if i%13 == 0 {
			note = `\N`
		}
		fmt.Fprintf(&b, "%d\t%d\t%s\t%d.%02d\t%s\n", i, 1+(i*7919)%accounts, kinds[i%4], i%1000, i%100, note)
	}
	b.WriteString(`\.

ALTER TABLE ONLY public.accounts
    ADD CONSTRAINT accounts_pkey PRIMARY KEY (id);
ALTER TABLE ONLY public.accounts
    ADD CONSTRAINT accounts_email_key UNIQUE (email);
ALTER TABLE ONLY public.events
    ADD CONSTRAINT events_pkey PRIMARY KEY (id);
CREATE INDEX idx_events_account ON public.events USING btree (account_id);
CREATE INDEX idx_events_kind ON public.events USING btree (kind);
ALTER TABLE ONLY public.events
    ADD CONSTRAINT events_account_fk FOREIGN KEY (account_id) REFERENCES public.accounts(id);

CREATE TABLE public.notes (
    id bigint NOT NULL,
    body text
);
INSERT INTO public.notes (id, body) VALUES (1, 'first');
INSERT INTO public.notes (id, body) VALUES (2, 'second');
INSERT INTO public.notes (id, body) VALUES (3, 'third');
INSERT INTO public.notes (id, body) VALUES (4, NULL);
ALTER TABLE ONLY public.notes
    ADD CONSTRAINT notes_pkey PRIMARY KEY (id);

CREATE MATERIALIZED VIEW kind_totals AS
 SELECT kind, count(*) AS n FROM public.events GROUP BY kind
  WITH NO DATA;
REFRESH MATERIALIZED VIEW kind_totals;
`)
	return b.String()
}

func importDumpFile(t *testing.T, dbPath, dump string, opts ...pgdump.Option) pgdump.Stats {
	t.Helper()
	db, err := sql.Open("vibedb", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	stats, err := pgdump.Import(context.Background(), db, strings.NewReader(dump), opts...)
	if closeErr := db.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		t.Fatalf("Import(%s): %v", dbPath, err)
	}
	return stats
}

// queryText renders every row of query as tab-separated text.
func queryText(t *testing.T, db *sql.DB, query string) string {
	t.Helper()
	rows, err := db.Query(query)
	if err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	values := make([]sql.NullString, len(cols))
	dest := make([]any, len(cols))
	for i := range values {
		dest[i] = &values[i]
	}
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			t.Fatal(err)
		}
		for i, v := range values {
			if i > 0 {
				out.WriteByte('\t')
			}
			if v.Valid {
				out.WriteString(v.String)
			} else {
				out.WriteString("NULL")
			}
		}
		out.WriteByte('\n')
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out.String()
}

func TestImportBulkMatchesOrdinaryImport(t *testing.T) {
	const rows = 3000
	dump := bulkTestDump(rows)
	dir := t.TempDir()
	plainPath := filepath.Join(dir, "plain.vdb")
	bulkPath := filepath.Join(dir, "bulk.vdb")
	plainStats := importDumpFile(t, plainPath, dump)
	bulkStats := importDumpFile(t, bulkPath, dump, pgdump.WithBulk(true))
	if plainStats.RowsImported != bulkStats.RowsImported || bulkStats.RowsImported != rows+rows/10+1+4 {
		t.Fatalf("rows plain=%d bulk=%d", plainStats.RowsImported, bulkStats.RowsImported)
	}
	if _, err := os.Stat(bulkPath + ".bulkload"); !os.IsNotExist(err) {
		t.Fatalf("bulk load marker still present after success: %v", err)
	}

	plain, err := sql.Open("vibedb", plainPath)
	if err != nil {
		t.Fatal(err)
	}
	defer plain.Close()
	bulk, err := sql.Open("vibedb", bulkPath)
	if err != nil {
		t.Fatal(err)
	}
	defer bulk.Close()

	for _, q := range []string{
		`SELECT id, email, region FROM accounts ORDER BY id`,
		`SELECT id, account_id, kind, amount, note FROM events ORDER BY id`,
		`SELECT id, amount FROM events WHERE account_id = 17 ORDER BY id`,
		`SELECT COUNT(*) FROM events WHERE kind = 'fee'`,
		`SELECT id FROM accounts WHERE email = 'user42@example.com'`,
		`SELECT kind, COUNT(*) FROM events GROUP BY kind ORDER BY kind`,
		`SELECT id, body FROM notes ORDER BY id`,
		`SELECT kind, n FROM kind_totals ORDER BY kind`,
	} {
		want := queryText(t, plain, q)
		got := queryText(t, bulk, q)
		if got != want {
			t.Fatalf("%s: bulk result differs from ordinary import\nbulk:\n%.400s\nplain:\n%.400s", q, got, want)
		}
		if want == "" {
			t.Fatalf("%s: empty result", q)
		}
	}

	// Constraints are enforced after a bulk load exactly as after an ordinary one.
	for _, stmt := range []string{
		`INSERT INTO events (id, account_id, kind) VALUES (1, 1, 'dup')`,
		`INSERT INTO accounts (id, email, region) VALUES (999999, 'user1@example.com', 'r')`,
		`INSERT INTO events (id, account_id, kind) VALUES (999999, 987654321, 'orphan')`,
	} {
		_, plainErr := plain.Exec(stmt)
		_, bulkErr := bulk.Exec(stmt)
		if plainErr == nil || bulkErr == nil {
			t.Fatalf("%s: plain err=%v bulk err=%v, want both rejected", stmt, plainErr, bulkErr)
		}
	}

	// Bulk-loaded tables are ordinary transaction participants after reopen.
	tx, err := bulk.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`INSERT INTO accounts (id, email, region) VALUES (900001, 'tx@example.com', 'r')`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`INSERT INTO events (id, account_id, kind) VALUES (900001, 900001, 'tx')`); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("multi-table commit after bulk load: %v", err)
	}
	var n int
	if err := bulk.QueryRow(`SELECT COUNT(*) FROM events WHERE account_id = 900001`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("committed rows=%d err=%v", n, err)
	}
}

// cancelAfterReader cancels its context once more than limit bytes were read,
// simulating an import interrupted mid-COPY.
type cancelAfterReader struct {
	r      io.Reader
	n      int
	limit  int
	cancel context.CancelFunc
}

func (c *cancelAfterReader) Read(p []byte) (int, error) {
	if len(p) > 4096 {
		p = p[:4096]
	}
	n, err := c.r.Read(p)
	c.n += n
	if c.n > c.limit {
		c.cancel()
	}
	return n, err
}

func TestImportBulkInterruptedDatabaseRefusesOpen(t *testing.T) {
	dump := bulkTestDump(4000)
	dbPath := filepath.Join(t.TempDir(), "interrupted.vdb")
	db, err := sql.Open("vibedb", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reader := &cancelAfterReader{r: strings.NewReader(dump), limit: len(dump) / 2, cancel: cancel}
	_, importErr := pgdump.Import(ctx, db, reader, pgdump.WithBulk(true))
	if !errors.Is(importErr, context.Canceled) {
		t.Fatalf("Import err = %v, want context.Canceled", importErr)
	}
	// Closing after the failure must not clear the marker.
	_ = db.Close()
	if _, err := os.Stat(dbPath + ".bulkload"); err != nil {
		t.Fatalf("bulk load marker missing after interrupted import: %v", err)
	}

	reopened, err := sql.Open("vibedb", dbPath)
	if err == nil {
		err = reopened.Ping()
		_ = reopened.Close()
	}
	if !errors.Is(err, sqldriver.ErrBulkLoadIncomplete) {
		t.Fatalf("reopen err = %v, want ErrBulkLoadIncomplete", err)
	}
}

func TestImportBulkRequiresEmptyDatabase(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "existing.vdb")
	db, err := sql.Open("vibedb", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE kept (id BIGINT PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	if _, err := pgdump.Import(context.Background(), db, strings.NewReader(bulkTestDump(10)), pgdump.WithBulk(true)); !errors.Is(err, sqldriver.ErrBulkLoadState) {
		t.Fatalf("Import err = %v, want ErrBulkLoadState", err)
	}
	if _, err := os.Stat(dbPath + ".bulkload"); !os.IsNotExist(err) {
		t.Fatalf("refused bulk load left a marker: %v", err)
	}
}

func TestImportBulkRejectedOverPGWire(t *testing.T) {
	var conn bytes.Buffer
	_, err := pgdump.ImportPGWireConn(context.Background(), &conn, "u", "d", "", strings.NewReader(""), pgdump.WithBulk(true))
	if !errors.Is(err, pgdump.ErrBulkUnsupported) {
		t.Fatalf("ImportPGWireConn err = %v, want ErrBulkUnsupported", err)
	}
	if conn.Len() != 0 {
		t.Fatalf("bulk rejection wrote %d bytes to the server", conn.Len())
	}
}

// BenchmarkImportPGDumpShape imports a 200,000-event pg_dump-shaped script
// (PK-less pre-data tables, COPY, post-data PRIMARY KEY/UNIQUE/FOREIGN KEY and
// two CREATE INDEX) into a fresh embedded database per iteration, ordinary
// and with WithBulk(true). Run with -benchtime=1x.
func BenchmarkImportPGDumpShape(b *testing.B) {
	const rows = 200000
	dump := bulkTestDump(rows)
	for _, mode := range []struct {
		name string
		opts []pgdump.Option
	}{
		{"ordinary", nil},
		{"bulk", []pgdump.Option{pgdump.WithBulk(true)}},
	} {
		b.Run(mode.name, func(b *testing.B) {
			b.SetBytes(int64(len(dump)))
			var imported int64
			for b.Loop() {
				b.StopTimer()
				dbPath := filepath.Join(b.TempDir(), "bench.vdb")
				db, err := sql.Open("vibedb", dbPath)
				if err != nil {
					b.Fatal(err)
				}
				b.StartTimer()
				stats, err := pgdump.Import(context.Background(), db, strings.NewReader(dump), mode.opts...)
				if err != nil {
					b.Fatal(err)
				}
				b.StopTimer()
				if err := db.Close(); err != nil {
					b.Fatal(err)
				}
				imported += stats.RowsImported
				b.StartTimer()
			}
			b.ReportMetric(float64(imported)/b.Elapsed().Seconds(), "rows/s")
		})
	}
}
