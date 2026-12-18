package gateway

import (
	"fmt"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/sql/driver"
)

func TestDistributedProcedureExportedCursors(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	var store procedureTestStore
	c := procedureTestClient(t, h, &store)
	other := procedureTestClient(t, h, &store)
	exec := func(sql, tag string, status byte) { t.Helper(); procedureTestExec(t, c, sql, tag, status) }
	rows := func(sql, tag string, want ...string) {
		t.Helper()
		r := c.query(t, sql)
		wireRequireOK(t, r, 'T')
		if len(r['C']) != 1 || string(r['C'][0]) != tag+"\x00" {
			t.Fatalf("%s tag: %q", sql, r)
		}
		got := wireRows(t, r)
		if len(got) != len(want) {
			t.Fatalf("%s rows %v want %v", sql, got, want)
		}
		for i, row := range got {
			if !slices.Equal(row, []string{want[i]}) {
				t.Fatalf("%s row %d: %v", sql, i, row)
			}
		}
	}
	missing := func(sql string) {
		t.Helper()
		if code := wireErrorSQLState(t, c.query(t, sql)); code != "34000" {
			t.Fatalf("%s state %s", sql, code)
		}
	}
	exec(postPairSQL, "CREATE PROCEDURE", 'I')
	exec(fmt.Sprintf("CALL post_pair('%s','%s')", h.leftKey, h.rightKey), "CALL", 'I')
	exec(`CREATE PROCEDURE get_numbers(INOUT c REFCURSOR) LANGUAGE plpgsql AS $$
 BEGIN
 OPEN c FOR SELECT n FROM messages ORDER BY n;
 END; $$`, "CREATE PROCEDURE", 'I')
	exec("BEGIN", "BEGIN", 'T')
	rows("CALL get_numbers('first_set')", "CALL", "first_set")
	if code := wireErrorSQLState(t, other.query(t, "FETCH ALL FROM first_set")); code != "34000" {
		t.Fatalf("cross-session state %s", code)
	}
	exec("SAVEPOINT mark", "SAVEPOINT", 'T')
	rows("CALL get_numbers('second_set')", "CALL", "second_set")
	rows("FETCH NEXT FROM first_set", "FETCH 1", "1")
	rows("FETCH ALL FROM second_set", "FETCH 2", "1", "2")
	exec("ROLLBACK TO SAVEPOINT mark", "ROLLBACK", 'T')
	missing("FETCH ALL FROM second_set")
	exec("ROLLBACK TO SAVEPOINT mark", "ROLLBACK", 'T')
	rows("FETCH ALL FROM first_set", "FETCH 1", "2")
	rows("FETCH ALL FROM first_set", "FETCH 0")
	exec("CLOSE first_set", "CLOSE CURSOR", 'T')
	missing("FETCH ALL FROM first_set")
	exec("ROLLBACK TO SAVEPOINT mark", "ROLLBACK", 'T')
	rows("CALL get_numbers('last_set')", "CALL", "last_set")
	exec("COMMIT", "COMMIT", 'I')
	missing("FETCH ALL FROM last_set")
}

func BenchmarkDistributedProcedureExportedFetch(b *testing.B) {
	s := prepareOutputSession(b)
	st := outputStatement(b, s, `CREATE PROCEDURE export_result(INOUT c REFCURSOR) LANGUAGE plpgsql AS $$
 BEGIN
 INSERT INTO messages(id,n) VALUES('sample',42);
 OPEN c FOR SELECT n FROM messages;
 END; $$`, "CALL export_result('report')")
	ctx := b.Context()
	if err := s.Begin(ctx, driver.TxOptions{}); err != nil {
		b.Fatal(err)
	}
	defer s.Rollback(ctx)
	var rows pgwire.BackendRows
	if err := st.QueryInto(ctx, nil, &rows); err != nil {
		b.Fatal(err)
	}
	if err := rows.Close(); err != nil {
		b.Fatal(err)
	}
	fetch, err := s.Prepare(ctx, "FETCH FIRST FROM report")
	if err != nil {
		b.Fatal(err)
	}
	defer fetch.Close()
	b.ReportAllocs()
	for b.Loop() {
		if err := fetch.QueryInto(ctx, nil, &rows); err != nil {
			b.Fatal(err)
		}
		if !rows.Next() || string(rows.Cell(0).JSON()) != "42" {
			b.Fatal("bad fetch")
		}
		if err := rows.Close(); err != nil {
			b.Fatal(err)
		}
	}
}

func TestDistributedNativeProcedureResultSets(t *testing.T) {
	s := prepareOutputSession(t).(*postgresSession)
	db := &SQLSession{session: s, plans: make(map[*sqlPlan]struct{})}
	ctx := t.Context()
	if _, err := db.Exec(ctx, `CREATE PROCEDURE read_sets(OUT first_set REFCURSOR,OUT last_set REFCURSOR) LANGUAGE plpgsql AS $$
 BEGIN
 OPEN first_set FOR SELECT n FROM messages WHERE n=123;
 OPEN last_set FOR SELECT n FROM messages;
 END; $$`); err != nil {
		t.Fatal(err)
	}
	if err := db.Begin(ctx, driver.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO messages(id,n) VALUES ('a',42)"); err != nil {
		t.Fatal(err)
	}
	rows, err := db.Query(ctx, "CALL read_sets(NULL,NULL)")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatal("missing names")
	}
	if ok, err := rows.NextResultSet(); !ok || err != nil || rows.Next() {
		t.Fatal("expected empty set", ok, err)
	}
	if ok, err := rows.NextResultSet(); !ok || err != nil || !rows.Next() || string(rows.Cell(0).JSON()) != "42" {
		t.Fatal("expected 42", ok, err)
	}
	if err = rows.Close(); err != nil {
		t.Fatal(err)
	}
	if err = db.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
}

func BenchmarkDistributedNativeProcedureResults(b *testing.B) {
	s := prepareOutputSession(b).(*postgresSession)
	db := &SQLSession{session: s, plans: make(map[*sqlPlan]struct{})}
	ctx := b.Context()
	if _, err := db.Exec(ctx, `CREATE PROCEDURE read_sets(OUT first_set REFCURSOR,OUT last_set REFCURSOR) LANGUAGE plpgsql AS $$
 BEGIN
 OPEN first_set FOR SELECT n FROM messages WHERE n=123;
 OPEN last_set FOR SELECT n FROM messages;
 END; $$`); err != nil {
		b.Fatal(err)
	}
	if err := db.Begin(ctx, driver.TxOptions{}); err != nil {
		b.Fatal(err)
	}
	defer db.Rollback(ctx)
	if _, err := db.Exec(ctx, "INSERT INTO messages(id,n) VALUES ('a',42)"); err != nil {
		b.Fatal(err)
	}
	p, err := db.Prepare(ctx, "CALL read_sets(NULL,NULL)")
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()
	closeAll, err := db.Prepare(ctx, "CLOSE ALL")
	if err != nil {
		b.Fatal(err)
	}
	defer closeAll.Close()
	var c driver.Cursor
	b.ReportAllocs()
	for b.Loop() {
		if err := p.QueryInto(ctx, nil, &c); err != nil {
			b.Fatal(err)
		}
		if !c.Next() || len(c.Columns()) != 2 {
			b.Fatal("missing cursor names")
		}
		if ok, err := c.NextResultSet(); !ok || err != nil || c.Next() {
			b.Fatal("expected empty set", ok, err)
		}
		if ok, err := c.NextResultSet(); !ok || err != nil || !c.Next() || string(c.Cell(0).JSON()) != "42" {
			b.Fatal("expected 42", ok, err)
		}
		if err := c.Close(); err != nil {
			b.Fatal(err)
		}
		if _, err := closeAll.Exec(ctx, nil); err != nil {
			b.Fatal(err)
		}
	}
}
