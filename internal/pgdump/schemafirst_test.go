package pgdump_test

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/pgdump"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// dumpHeader is the session header pg_dump writes at the top of every
// --schema-only, --data-only and --section script.
const dumpHeader = `SET statement_timeout = 0;
SET lock_timeout = 0;
SET idle_in_transaction_session_timeout = 0;
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
SELECT pg_catalog.set_config('search_path', '', false);
SET check_function_bodies = false;
SET xmloption = content;
SET client_min_messages = warning;
SET row_security = off;
`

// splitDump is a synthetic pg_dump in its three sections.
type splitDump struct{ pre, data, post string }

func (d splitDump) classic() string     { return d.pre + d.data + d.post }
func (d splitDump) schemaFirst() string { return d.pre + d.post + d.data }

// schemaFirstTestDump builds a dump with a primary key, a UNIQUE constraint, a
// foreign key, an expression index, a trigger, a materialized view with its
// REFRESH and a COMMENT ON INDEX. dupEmail and orphan plant a UNIQUE and a
// FOREIGN KEY violation in the data. The trigger function belongs to pre-data
// so it is available when either import order applies the trigger.
func schemaFirstTestDump(rows int, dupEmail, orphan bool) splitDump {
	var pre, data, post strings.Builder
	pre.WriteString(dumpHeader)
	pre.WriteString(`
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

CREATE FUNCTION public.audit_event() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.id < 0 THEN RAISE EXCEPTION 'negative event id'; END IF;
    RETURN NEW;
END;
$$;

CREATE SEQUENCE public.events_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

CREATE MATERIALIZED VIEW kind_totals AS
 SELECT kind, count(*) AS n FROM public.events GROUP BY kind
  WITH NO DATA;
`)

	data.WriteString(dumpHeader)
	data.WriteString("\nCOPY public.accounts (id, email, region) FROM stdin;\n")
	accounts := rows/10 + 1
	for i := 1; i <= accounts; i++ {
		email := fmt.Sprintf("user%d@example.com", i)
		if dupEmail && i == accounts {
			email = "user1@example.com"
		}
		fmt.Fprintf(&data, "%d\t%s\tregion-%d\n", i, email, i%7)
	}
	data.WriteString("\\.\n\nCOPY public.events (id, account_id, kind, amount, note) FROM stdin;\n")
	kinds := []string{"Deposit", "withdrawal", "Transfer", "fee"}
	for i := 1; i <= rows; i++ {
		// Ids arrive in a scrambled order, as a heap-ordered dump does.
		id := 1 + (i*7919)%rows
		account := 1 + (i*31)%accounts
		if orphan && i == rows {
			account = accounts + 1000
		}
		note := fmt.Sprintf("note %d", id)
		if id%13 == 0 {
			note = `\N`
		}
		fmt.Fprintf(&data, "%d\t%d\t%s\t%d.%02d\t%s\n", id, account, kinds[id%4], id%1000, id%100, note)
	}
	fmt.Fprintf(&data, "\\.\n\nSELECT pg_catalog.setval('public.events_id_seq', %d, true);\n", rows)

	post.WriteString(dumpHeader)
	post.WriteString(`
ALTER TABLE ONLY public.accounts
    ADD CONSTRAINT accounts_email_key UNIQUE (email);

ALTER TABLE ONLY public.accounts
    ADD CONSTRAINT accounts_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.events
    ADD CONSTRAINT events_pkey PRIMARY KEY (id);

CREATE INDEX idx_events_account ON public.events USING btree (account_id);

CREATE INDEX idx_events_lower_kind ON public.events USING btree (lower(kind));

ALTER TABLE ONLY public.events
    ADD CONSTRAINT events_account_fk FOREIGN KEY (account_id) REFERENCES public.accounts(id);

CREATE TRIGGER events_audit BEFORE INSERT ON public.events FOR EACH ROW EXECUTE FUNCTION public.audit_event();

COMMENT ON INDEX public.idx_events_account IS 'events by account';

REFRESH MATERIALIZED VIEW kind_totals;
`)
	return splitDump{pre: pre.String(), data: data.String(), post: post.String()}
}

type importResult struct {
	stats   pgdump.Stats
	skipped []string
	err     error
}

func importStream(t *testing.T, dbPath, dump string, opts ...pgdump.Option) importResult {
	t.Helper()
	db, err := sql.Open("vibedb", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	var res importResult
	opts = append(opts, pgdump.WithOnSkipped(func(sqlText string, _ error) {
		res.skipped = append(res.skipped, sqlText)
	}))
	res.stats, res.err = pgdump.Import(context.Background(), db, strings.NewReader(dump), opts...)
	if closeErr := db.Close(); res.err == nil && closeErr != nil {
		t.Fatal(closeErr)
	}
	return res
}

// catalogSnapshot renders every table's primary key, columns, indexes, checks
// and foreign keys as a comparable value.
func catalogSnapshot(t *testing.T, db *sql.DB) string {
	t.Helper()
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	var tables []sqldriver.TableInfo
	if err := conn.Raw(func(dc any) error {
		intro, ok := dc.(interface {
			Tables(context.Context) ([]sqldriver.TableInfo, error)
		})
		if !ok {
			return fmt.Errorf("driver conn %T has no Tables", dc)
		}
		tables, err = intro.Tables(context.Background())
		return err
	}); err != nil {
		t.Fatal(err)
	}
	sort.Slice(tables, func(i, j int) bool { return tables[i].Name < tables[j].Name })
	var b strings.Builder
	for _, tbl := range tables {
		fmt.Fprintf(&b, "%s pk=%s %v cols=%+v checks=%v fks=%+v columnar=%v mv=%v\n",
			tbl.Name, tbl.PrimaryKey, tbl.PrimaryKeys, tbl.Columns, tbl.Checks, tbl.ForeignKeys, tbl.Columnar, tbl.MaterializedView != nil)
		idx := append([]sqldriver.IndexInfo(nil), tbl.Indexes...)
		sort.Slice(idx, func(i, j int) bool { return fmt.Sprint(idx[i]) < fmt.Sprint(idx[j]) })
		for _, ix := range idx {
			fmt.Fprintf(&b, "  index %+v\n", ix)
		}
	}
	return b.String()
}

func TestImportBulkSchemaFirstMatchesClassicOrder(t *testing.T) {
	const rows = 3000
	dump := schemaFirstTestDump(rows, false, false)
	dir := t.TempDir()
	classicPath := filepath.Join(dir, "classic.vdb")
	firstPath := filepath.Join(dir, "first.vdb")
	plainPath := filepath.Join(dir, "plain.vdb")
	classic := importStream(t, classicPath, dump.classic(), pgdump.WithBulk(true), pgdump.WithSkipUnsupported(true))
	first := importStream(t, firstPath, dump.schemaFirst(), pgdump.WithBulk(true), pgdump.WithSkipUnsupported(true))
	plain := importStream(t, plainPath, dump.classic(), pgdump.WithSkipUnsupported(true))
	for name, r := range map[string]importResult{"classic": classic, "schema-first": first, "ordinary": plain} {
		if r.err != nil {
			t.Fatalf("%s import: %v", name, r.err)
		}
	}
	wantRows := int64(rows + rows/10 + 1)
	if classic.stats.RowsImported != wantRows || first.stats.RowsImported != wantRows || plain.stats.RowsImported != wantRows {
		t.Fatalf("rows classic=%d schema-first=%d ordinary=%d, want %d",
			classic.stats.RowsImported, first.stats.RowsImported, plain.stats.RowsImported, wantRows)
	}

	// The primary keys of the classic order rewrite both loaded tables; in the
	// schema-first order they reach empty tables and rewrite nothing.
	if classic.stats.PrimaryKeyRewrites != 2 {
		t.Fatalf("classic order PrimaryKeyRewrites = %d, want 2", classic.stats.PrimaryKeyRewrites)
	}
	if first.stats.PrimaryKeyRewrites != 0 {
		t.Fatalf("schema-first PrimaryKeyRewrites = %d, want 0", first.stats.PrimaryKeyRewrites)
	}
	// The data-only header and setval never force an early replay, and every
	// post-data statement except the two primary keys was deferred.
	for name, r := range map[string]importResult{"classic": classic, "schema-first": first} {
		if r.stats.EarlyReplays != 0 {
			t.Fatalf("%s: EarlyReplays = %d (cause %q), want 0", name, r.stats.EarlyReplays, r.stats.EarlyReplayCause)
		}
		if r.stats.DeferredStatements != 7 {
			t.Fatalf("%s: DeferredStatements = %d, want 7", name, r.stats.DeferredStatements)
		}
	}
	if plain.stats.DeferredStatements != 0 || plain.stats.PrimaryKeyRewrites != 2 {
		t.Fatalf("ordinary import deferred %d statements, rewrote %d tables; want 0 and 2",
			plain.stats.DeferredStatements, plain.stats.PrimaryKeyRewrites)
	}
	if !reflect.DeepEqual(classic.skipped, first.skipped) || !reflect.DeepEqual(classic.skipped, plain.skipped) {
		t.Fatalf("skipped statements differ:\nclassic: %q\nschema-first: %q\nordinary: %q", classic.skipped, first.skipped, plain.skipped)
	}
	if classic.stats.Statements != first.stats.Statements || classic.stats.SkippedStatements != first.stats.SkippedStatements {
		t.Fatalf("statements classic=%d/%d skipped, schema-first=%d/%d skipped",
			classic.stats.Statements, classic.stats.SkippedStatements, first.stats.Statements, first.stats.SkippedStatements)
	}

	dbs := map[string]*sql.DB{}
	for name, path := range map[string]string{"classic": classicPath, "schema-first": firstPath, "ordinary": plainPath} {
		db, err := sql.Open("vibedb", path)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		dbs[name] = db
	}
	wantCatalog := catalogSnapshot(t, dbs["ordinary"])
	for _, name := range []string{"classic", "schema-first"} {
		if got := catalogSnapshot(t, dbs[name]); got != wantCatalog {
			t.Fatalf("%s catalog differs from the ordinary import\n%s:\n%s\nordinary:\n%s", name, name, got, wantCatalog)
		}
	}
	if !strings.Contains(wantCatalog, "idx_events_lower_kind") || !strings.Contains(wantCatalog, "accounts_email_key") {
		t.Fatalf("catalog lacks the post-data indexes:\n%s", wantCatalog)
	}

	for _, q := range []string{
		`SELECT id, email, region FROM accounts ORDER BY id`,
		`SELECT id, account_id, kind, amount, note FROM events ORDER BY id`,
		`SELECT id, amount FROM events WHERE account_id = 17 ORDER BY id`,
		`SELECT id FROM events WHERE lower(kind) = 'deposit' ORDER BY id`,
		`SELECT id FROM accounts WHERE email = 'user42@example.com'`,
		`SELECT id, kind FROM events WHERE id = 1234`,
		`SELECT kind, n FROM kind_totals ORDER BY kind`,
	} {
		want := queryText(t, dbs["ordinary"], q)
		if want == "" {
			t.Fatalf("%s: empty result", q)
		}
		for _, name := range []string{"classic", "schema-first"} {
			if got := queryText(t, dbs[name], q); got != want {
				t.Fatalf("%s: %s result differs from the ordinary import\n%s:\n%.400s\nordinary:\n%.400s", q, name, name, got, want)
			}
		}
	}

	// The trigger must still fire after reopening each imported database.
	for name, db := range dbs {
		if _, err := db.Exec("INSERT INTO events (id, account_id, kind) VALUES (-1, 1, 'invalid')"); err == nil || !strings.Contains(err.Error(), "negative event id") {
			t.Fatalf("%s: expected validation trigger, got %v", name, err)
		}
	}

	// Constraints replayed after the data are enforced like ordinary ones.
	for _, stmt := range []string{
		`INSERT INTO events (id, account_id, kind) VALUES (1, 1, 'dup')`,
		`INSERT INTO accounts (id, email, region) VALUES (999999, 'user1@example.com', 'r')`,
		`INSERT INTO events (id, account_id, kind) VALUES (999999, 987654321, 'orphan')`,
	} {
		for name, db := range dbs {
			if _, err := db.Exec(stmt); err == nil {
				t.Fatalf("%s: %s succeeded, want a constraint violation", name, stmt)
			}
		}
	}
}

func TestImportBulkSchemaFirstReportsViolationsAtReplay(t *testing.T) {
	for _, tc := range []struct {
		name             string
		dupEmail, orphan bool
		want             string
	}{
		{"unique", true, false, "accounts_email_key"},
		{"foreign-key", false, true, "events_account_fk"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dump := schemaFirstTestDump(500, tc.dupEmail, tc.orphan)
			dir := t.TempDir()
			plain := importStream(t, filepath.Join(dir, "plain.vdb"), dump.classic(), pgdump.WithSkipUnsupported(true))
			first := importStream(t, filepath.Join(dir, "first.vdb"), dump.schemaFirst(), pgdump.WithBulk(true), pgdump.WithSkipUnsupported(true))
			if plain.err == nil || first.err == nil {
				t.Fatalf("ordinary err=%v schema-first err=%v, want both to fail", plain.err, first.err)
			}
			if !strings.Contains(plain.err.Error(), tc.want) {
				t.Fatalf("ordinary err = %v, want it to name %s", plain.err, tc.want)
			}
			msg := first.err.Error()
			if !strings.Contains(msg, "deferred post-data statement") || !strings.Contains(msg, tc.want) {
				t.Fatalf("schema-first err = %v, want a deferred replay failure naming %s", first.err, tc.want)
			}
			// Every row was loaded before the replay reported the violation.
			if first.stats.RowsImported != plain.stats.RowsImported {
				t.Fatalf("rows before failure schema-first=%d ordinary=%d", first.stats.RowsImported, plain.stats.RowsImported)
			}
		})
	}
}

func TestImportBulkSchemaFirstDuplicatePrimaryKeyInCopy(t *testing.T) {
	dump := schemaFirstTestDump(200, false, false)
	data := strings.Replace(dump.data, "\\.\n\nSELECT pg_catalog.setval", "7\t1\tfee\t1.00\tdup\n\\.\n\nSELECT pg_catalog.setval", 1)
	res := importStream(t, filepath.Join(t.TempDir(), "dup.vdb"), dump.pre+dump.post+data,
		pgdump.WithBulk(true), pgdump.WithSkipUnsupported(true))
	if res.err == nil || !strings.Contains(res.err.Error(), "COPY events") || !strings.Contains(res.err.Error(), "primary key already exists") {
		t.Fatalf("err = %v, want the COPY of public.events to reject a duplicate primary key", res.err)
	}
}

func TestImportBulkEarlyReplayBeforeObservingStatement(t *testing.T) {
	dump := schemaFirstTestDump(300, false, false)
	// An UPDATE in the data section can observe indexes and constraints, so
	// the queue replays before it; the INSERT that follows then hits the live
	// UNIQUE constraint instead of loading a duplicate.
	data := dump.data + `UPDATE public.events SET note = 'touched' WHERE id = 5;
INSERT INTO public.accounts (id, email, region) VALUES (900001, 'user2@example.com', 'r');
`
	res := importStream(t, filepath.Join(t.TempDir(), "valve.vdb"), dump.pre+dump.post+data,
		pgdump.WithBulk(true), pgdump.WithSkipUnsupported(true))
	if res.err == nil || !strings.Contains(res.err.Error(), "INSERT INTO public.accounts") {
		t.Fatalf("err = %v, want the INSERT to violate the replayed UNIQUE constraint", res.err)
	}
	if res.stats.EarlyReplays != 1 || !strings.HasPrefix(res.stats.EarlyReplayCause, "UPDATE public.events") {
		t.Fatalf("EarlyReplays=%d cause=%q, want 1 forced by the UPDATE", res.stats.EarlyReplays, res.stats.EarlyReplayCause)
	}
	if res.stats.DeferredStatements != 7 {
		t.Fatalf("DeferredStatements = %d, want 7", res.stats.DeferredStatements)
	}

	// After the replay, later post-data statements are queued again and
	// replayed at the end; the database matches the classic order.
	ok := dump.data + `UPDATE public.events SET note = 'touched' WHERE id = 5;
`
	dir := t.TempDir()
	first := importStream(t, filepath.Join(dir, "first.vdb"), dump.pre+dump.post+ok+"CREATE INDEX idx_late ON public.events USING btree (kind);\n",
		pgdump.WithBulk(true), pgdump.WithSkipUnsupported(true))
	plain := importStream(t, filepath.Join(dir, "plain.vdb"), dump.pre+ok+dump.post+"CREATE INDEX idx_late ON public.events USING btree (kind);\n",
		pgdump.WithSkipUnsupported(true))
	if first.err != nil || plain.err != nil {
		t.Fatalf("schema-first err=%v ordinary err=%v", first.err, plain.err)
	}
	if first.stats.EarlyReplays != 1 || first.stats.DeferredStatements != 8 {
		t.Fatalf("EarlyReplays=%d DeferredStatements=%d, want 1 and 8", first.stats.EarlyReplays, first.stats.DeferredStatements)
	}
	a, err := sql.Open("vibedb", filepath.Join(dir, "first.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	b, err := sql.Open("vibedb", filepath.Join(dir, "plain.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	if got, want := catalogSnapshot(t, a), catalogSnapshot(t, b); got != want || !strings.Contains(got, "idx_late") {
		t.Fatalf("catalog after early replay differs\nschema-first:\n%s\nordinary:\n%s", got, want)
	}
	q := `SELECT id, note FROM events WHERE id IN (5, 6) ORDER BY id`
	if got, want := queryText(t, a, q), queryText(t, b, q); got != want {
		t.Fatalf("%s: schema-first %q ordinary %q", q, got, want)
	}
}

func TestImportBulkDeferredQueueBound(t *testing.T) {
	dump := schemaFirstTestDump(10, false, false)
	res := importStream(t, filepath.Join(t.TempDir(), "bound.vdb"), dump.schemaFirst(),
		pgdump.WithBulk(true), pgdump.WithSkipUnsupported(true), pgdump.WithMaxDeferredBytes(200))
	if res.err == nil || !strings.Contains(res.err.Error(), "deferred post-data statements exceed 200 bytes") {
		t.Fatalf("err = %v, want the deferred queue bound", res.err)
	}
}

func TestImportBulkReplayProgress(t *testing.T) {
	dump := schemaFirstTestDump(50, false, false)
	var replays []string
	res := importStream(t, filepath.Join(t.TempDir(), "progress.vdb"), dump.schemaFirst(),
		pgdump.WithBulk(true), pgdump.WithSkipUnsupported(true),
		pgdump.WithProgress(0, func(p pgdump.Progress) {
			if p.Phase == pgdump.PhasePostData {
				replays = append(replays, fmt.Sprintf("%d/%d %s", p.Replay, p.ReplayTotal, strings.Fields(p.Statement)[0]))
			}
		}))
	if res.err != nil {
		t.Fatal(res.err)
	}
	want := []string{"1/7 ALTER", "2/7 CREATE", "3/7 CREATE", "4/7 ALTER", "5/7 CREATE", "6/7 COMMENT", "7/7 REFRESH"}
	if !reflect.DeepEqual(replays, want) {
		t.Fatalf("replay progress = %q, want %q", replays, want)
	}
}

func TestImportOrdinaryDoesNotDefer(t *testing.T) {
	dump := schemaFirstTestDump(50, true, false)
	// Without bulk mode the schema-first order applies UNIQUE before the data,
	// so the duplicate fails in COPY exactly as before.
	res := importStream(t, filepath.Join(t.TempDir(), "plain.vdb"), dump.schemaFirst(), pgdump.WithSkipUnsupported(true))
	if res.err == nil || !strings.Contains(res.err.Error(), "COPY accounts") || !strings.Contains(res.err.Error(), "accounts_email_key") {
		t.Fatalf("err = %v, want COPY public.accounts to violate the UNIQUE constraint", res.err)
	}
	if res.stats.DeferredStatements != 0 {
		t.Fatalf("DeferredStatements = %d, want 0", res.stats.DeferredStatements)
	}
}

// BenchmarkImportBulkStreamOrder imports a 200,000-event dump (narrow rows in
// a scrambled id order, post-data PK/UNIQUE/FK, a plain and an expression
// index) with WithBulk(true) in pg_dump's own order and schema first. Run with
// -benchtime=1x.
func BenchmarkImportBulkStreamOrder(b *testing.B) {
	dump := schemaFirstTestDump(200000, false, false)
	for _, order := range []struct {
		name   string
		stream string
	}{
		{"classic", dump.classic()},
		{"schema-first", dump.schemaFirst()},
	} {
		b.Run(order.name, func(b *testing.B) {
			b.SetBytes(int64(len(order.stream)))
			var imported int64
			for b.Loop() {
				b.StopTimer()
				dbPath := filepath.Join(b.TempDir(), "bench.vdb")
				db, err := sql.Open("vibedb", dbPath)
				if err != nil {
					b.Fatal(err)
				}
				b.StartTimer()
				stats, err := pgdump.Import(context.Background(), db, strings.NewReader(order.stream),
					pgdump.WithBulk(true), pgdump.WithSkipUnsupported(true))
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

// A trigger followed by ALTER on the same table is a dependency error.
// Replaying constraints before their original position would change which
// objects survive a failed ordinary import and the first error reported.
func TestImportTriggerBeforeForeignKeyFailsClosed(t *testing.T) {
	const dump = `CREATE TABLE accounts (id INTEGER PRIMARY KEY);
CREATE TABLE events (id INTEGER PRIMARY KEY, account_id INTEGER);
CREATE FUNCTION audit_event() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.id < 0 THEN RAISE EXCEPTION 'negative event id'; END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER events_audit BEFORE INSERT ON events FOR EACH ROW EXECUTE FUNCTION audit_event();
ALTER TABLE events ADD CONSTRAINT events_account_fk FOREIGN KEY (account_id) REFERENCES accounts(id);`
	for _, bulk := range []bool{false, true} {
		res := importStream(t, filepath.Join(t.TempDir(), "dependency.vdb"), dump, pgdump.WithBulk(bulk), pgdump.WithSkipUnsupported(true))
		if res.err == nil || !strings.Contains(res.err.Error(), "events_account_fk") || !strings.Contains(res.err.Error(), "drop dependent triggers") {
			t.Fatalf("bulk=%v: expected trigger dependency error, got %v", bulk, res.err)
		}
	}
}
