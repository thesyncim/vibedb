package vibedb_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"runtime"
	"testing"
	"time"

	"github.com/thesyncim/vibedb"
	"github.com/thesyncim/vibedb/internal/benchalloc"
	"github.com/thesyncim/vibedb/sql/driver"
)

func nativeTCP(t testing.TB, db vibedb.DB) *vibedb.Remote {
	t.Helper()
	r, closeRemote := openNativeTCP(t, db)
	t.Cleanup(closeRemote)
	return r
}

func openNativeTCP(t testing.TB, db vibedb.DB) (*vibedb.Remote, func()) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	done := make(chan error, 1)
	go func() {
		c, e := l.Accept()
		if e == nil {
			e = vibedb.ServeRemote(context.Background(), c, db)
		}
		done <- e
	}()
	c, err := net.DialTimeout("tcp", l.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	r, err := vibedb.OpenRemote(t.Context(), c)
	if err != nil {
		t.Fatal(err)
	}
	return r, func() {
		r.Close()
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(5 * time.Second):
			t.Error("remote server leaked")
		}
	}
}

func TestRemoteSQL(t *testing.T) {
	for _, mode := range []string{"memory", "file"} {
		t.Run(mode, func(t *testing.T) {
			path := ":memory:"
			if mode == "file" {
				path = t.TempDir() + "/test.vdb"
			}
			s, err := vibedb.Open(path)
			if err != nil {
				t.Fatal(err)
			}
			db := nativeTCP(t, s)
			ctx := t.Context()
			if _, err = db.Exec(ctx, "CREATE TABLE scores (id INTEGER PRIMARY KEY, score INTEGER NOT NULL, team STRING)"); err != nil {
				t.Fatal(err)
			}
			tables, err := db.Tables(ctx)
			if err != nil || len(tables) != 1 || tables[0].Name != "scores" {
				t.Fatal(tables, err)
			}
			w, err := db.PrepareInsert(ctx, "scores", "id", "score", "team")
			if err != nil {
				t.Fatal(err)
			}
			defer w.Close()
			if w.NumParams() != 3 || w.ReturnsRows() {
				t.Fatal("writer metadata")
			}
			var id int64
			args := []any{&id, 42, "blue"}
			for id = 1; id <= 300; id++ {
				res, err := w.Exec(ctx, args)
				if err != nil || res.RowsAffected != 1 {
					t.Fatal(id, res, err)
				}
			}
			id = 2
			if _, err = w.Exec(ctx, args); !errors.Is(err, driver.ErrDuplicatePrimaryKey) {
				t.Fatal(err)
			}
			const q = "SELECT id, team FROM scores WHERE id = ?"
			p, err := db.Prepare(ctx, q)
			if err != nil {
				t.Fatal(err)
			}
			defer p.Close()
			if !p.ReturnsRows() || p.NumParams() != 1 || len(p.Columns()) != 2 || len(p.AppendSchema(nil)) != 2 {
				t.Fatal("metadata")
			}
			var rows vibedb.Cursor
			for id = 1; id <= 300; id++ {
				if err = p.QueryInto(ctx, args[:1], &rows); err != nil {
					t.Fatal(err)
				}
				if _, err = w.Exec(ctx, args); !errors.Is(err, driver.ErrCursorOpen) {
					t.Fatal(err)
				}
				if !rows.Next() {
					t.Fatal("missing row", id)
				}
				if v, ok := rows.Cell(0).Int64(); !ok || v != id {
					t.Fatal(id, v)
				}
				if v, ok := rows.Cell(1).Text(); !ok || v != "blue" {
					t.Fatal(v, ok)
				}
				if rows.Next() {
					t.Fatal("extra row")
				}
				if err = rows.Close(); err != nil {
					t.Fatal(err)
				}
			}
			if err = db.Begin(ctx, vibedb.TxOptions{}); err != nil {
				t.Fatal(err)
			}
			if err = db.Savepoint(ctx, "start"); err != nil {
				t.Fatal(err)
			}
			if _, err = w.Exec(ctx, args); err != nil {
				t.Fatal(err)
			}
			if err = db.RollbackTo(ctx, "start"); err != nil {
				t.Fatal(err)
			}
			if err = db.ReleaseSavepoint(ctx, "start"); err != nil {
				t.Fatal(err)
			}
			if err = db.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			if err = db.QueryInto(ctx, q, args[:1], &rows); err != nil {
				t.Fatal(err)
			}
			if rows.Next() || len(rows.AppendSchema(nil)) != 2 {
				t.Fatal("rollback or schema")
			}
			rows.Close()
			if err = db.QueryInto(ctx, "SELECT id, team FROM scores ORDER BY id", nil, &rows); err != nil {
				t.Fatal(err)
			}
			if err = w.Close(); err != nil {
				t.Fatal(err)
			}
			n := 0
			for rows.Next() {
				n++
				if v, _ := rows.Cell(0).Int64(); v != int64(n) {
					t.Fatal(v)
				}
			}
			if n != 300 {
				t.Fatal(n)
			}
			if err = db.Close(); err != nil {
				t.Fatal(err)
			}
			if rows.Next() {
				t.Fatal("cursor survived close")
			}
			if _, err = p.Query(ctx, args[:1]); !errors.Is(err, driver.ErrPreparedClosed) {
				t.Fatal(err)
			}
		})
	}
}

func BenchmarkRemoteTCP(b *testing.B) {
	for _, mode := range []string{"memory", "file"} {
		b.Run(mode, func(b *testing.B) {
			path := ":memory:"
			if mode == "file" {
				path = b.TempDir() + "/test.vdb"
			}
			s, err := vibedb.Open(path)
			if err != nil {
				b.Fatal(err)
			}
			db := nativeTCP(b, s)
			ctx := b.Context()
			if _, err = db.Exec(ctx, "CREATE TABLE scores (id INTEGER PRIMARY KEY, score INTEGER NOT NULL, team STRING)"); err != nil {
				b.Fatal(err)
			}
			w, err := db.PrepareInsert(ctx, "scores", "id", "score", "team")
			if err != nil {
				b.Fatal(err)
			}
			defer w.Close()
			var id int64
			args := []any{&id, 42, "blue"}
			if _, err = w.Exec(ctx, args); err != nil {
				b.Fatal(err)
			}
			const q = "SELECT score FROM scores WHERE id = ?"
			p, err := db.Prepare(ctx, q)
			if err != nil {
				b.Fatal(err)
			}
			defer p.Close()
			var rows vibedb.Cursor
			for _, kind := range []string{"QueryInto", "Prepared", "Insert"} {
				b.Run(kind, func(b *testing.B) {
					run := func() {
						if kind == "Insert" {
							id++
							if _, err := w.Exec(ctx, args); err != nil {
								b.Fatal(err)
							}
							return
						}
						var err error
						if kind == "Prepared" {
							err = p.QueryInto(ctx, args[:1], &rows)
						} else {
							err = db.QueryInto(ctx, q, args[:1], &rows)
						}
						if err != nil || !rows.Next() {
							b.Fatal(err)
						}
						if v, ok := rows.Cell(0).Int64(); !ok || v != 42 {
							b.Fatal(v)
						}
						if err = rows.Close(); err != nil {
							b.Fatal(err)
						}
					}
					run()
					b.ReportAllocs()
					var before, after runtime.MemStats
					runtime.ReadMemStats(&before)
					for b.Loop() {
						run()
					}
					runtime.ReadMemStats(&after)
					b.ReportMetric(float64(after.Mallocs-before.Mallocs)/float64(b.N), "mallocs/call")
				})
			}
		})
	}
}

func TestSchemaJobs(t *testing.T) {
	for _, mode := range []string{"memory", "file", "remote"} {
		t.Run(mode, func(t *testing.T) {
			path := ":memory:"
			if mode == "file" {
				path = t.TempDir() + "/jobs"
			}
			local, err := vibedb.Open(path)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { local.Close() })
			var db vibedb.DB = local
			if mode == "remote" {
				db = nativeTCP(t, db)
			}
			ctx := t.Context()
			if _, err = db.Exec(ctx, "CREATE TABLE scores (id INTEGER PRIMARY KEY, score INTEGER NOT NULL)"); err != nil {
				t.Fatal(err)
			}
			jobs, err := db.Jobs(ctx)
			if err != nil || len(jobs) != 1 || jobs[0].State != "succeeded" || jobs[0].Table != "scores" {
				t.Fatalf("jobs=%+v err=%v", jobs, err)
			}
			if ok, err := db.CancelJob(ctx, jobs[0].ID); ok || err != nil {
				t.Fatalf("cancel completed: %v %v", ok, err)
			}
		})
	}
}

func TestSchemaJobDurableHistory(t *testing.T) {
	ctx := t.Context()
	path := t.TempDir() + "/db"
	db, err := vibedb.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, text := range []string{"CREATE TABLE employees (id INTEGER PRIMARY KEY, score INTEGER)", "CREATE INDEX by_score ON employees (score)", "ALTER TABLE employees ADD COLUMN city TEXT", "CREATE VIEW scores AS SELECT score FROM employees", "DROP VIEW scores", "DROP INDEX by_score ON employees"} {
		stmt, err := db.Prepare(ctx, text)
		if err != nil {
			t.Fatalf("%s: %v", text, err)
		}
		if _, err := stmt.Exec(ctx, nil); err != nil {
			t.Fatalf("%s: %v", text, err)
		}
		stmt.Close()
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := vibedb.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	jobs, err := reopened.Jobs(ctx)
	if err != nil || len(jobs) != 6 {
		t.Fatalf("jobs=%+v err=%v", jobs, err)
	}
	for i, op := range []string{"CREATE TABLE", "CREATE INDEX", "ALTER TABLE", "CREATE VIEW", "DROP VIEW", "DROP INDEX"} {
		if jobs[i].Operation != op || jobs[i].State != "succeeded" {
			t.Fatalf("job %d=%+v", i, jobs[i])
		}
	}
}

func remoteReport(t testing.TB) (*vibedb.Remote, *vibedb.Prepared, string) {
	t.Helper()
	db := nativeTCP(t, vibedb.OpenMemory())
	p, sql := prepareRemoteReport(t, db)
	t.Cleanup(func() { p.Close() })
	return db, p, sql
}

func prepareRemoteReport(t testing.TB, db *vibedb.Remote) (*vibedb.Prepared, string) {
	t.Helper()
	ctx := t.Context()
	for _, text := range []string{"CREATE TABLE tickets(id INTEGER PRIMARY KEY, label TEXT)", "INSERT INTO tickets(id,label) VALUES (1,'one'),(2,'two')",
		`CREATE PROCEDURE list_tickets(INOUT ids REFCURSOR, OUT empty_set REFCURSOR, OUT details REFCURSOR) LANGUAGE plpgsql AS $$
 BEGIN
  OPEN details FOR SELECT id,label FROM tickets ORDER BY id;
  OPEN ids FOR SELECT id FROM tickets ORDER BY id;
  OPEN empty_set FOR SELECT label FROM tickets WHERE id=99;
 END; $$`} {
		if _, err := db.Exec(ctx, text); err != nil {
			t.Fatal(err)
		}
	}
	const sql = `CALL list_tickets('a"b',NULL,NULL)`
	p, err := db.Prepare(ctx, sql)
	if err != nil {
		t.Fatal(err)
	}
	return p, sql
}

func TestRemoteProcedureResultSets(t *testing.T) {
	db, p, sql := remoteReport(t)
	ctx := t.Context()
	var err error
	for _, prepared := range []bool{false, true, true} {
		if err = db.Begin(ctx, vibedb.TxOptions{}); err != nil {
			t.Fatal(err)
		}
		var rows vibedb.Cursor
		if prepared {
			err = p.QueryInto(ctx, nil, &rows)
		} else {
			err = db.QueryInto(ctx, sql, nil, &rows)
		}
		if err != nil {
			t.Fatal(err)
		}
		for i, n := range []int{1, 2, 0, 2} {
			if i != 0 {
				if ok, err := rows.NextResultSet(); !ok || err != nil {
					t.Fatalf("set %d: %t %v", i, ok, err)
				}
			}
			if got := len(rows.Columns()); got != []int{3, 1, 1, 2}[i] {
				t.Fatalf("set %d columns: %v", i, rows.Columns())
			}
			seen := 0
			for rows.Next() {
				seen++
				if i == 3 && seen == 2 {
					if value, _ := rows.Cell(1).Text(); value != "two" {
						t.Fatalf("bad row %q", value)
					}
				}
			}
			if seen != n {
				t.Fatalf("set %d: %d rows", i, seen)
			}
		}
		if ok, err := rows.NextResultSet(); ok || err != nil {
			t.Fatal(ok, err)
		}
		if err = rows.Close(); err != nil {
			t.Fatal(err)
		}
		if err = db.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}
}

func runRemoteReport(b *testing.B, ctx context.Context, db *vibedb.Remote, p *vibedb.Prepared, c *vibedb.Cursor) {
	if err := executeRemoteReport(ctx, db, p, c); err != nil {
		b.Fatal(err)
	}
}

func executeRemoteReport(ctx context.Context, db *vibedb.Remote, p *vibedb.Prepared, c *vibedb.Cursor) error {
	if err := db.Begin(ctx, vibedb.TxOptions{}); err != nil {
		return err
	}
	if err := p.QueryInto(ctx, nil, c); err != nil {
		return err
	}
	for set := 0; set < 4; set++ {
		n := 0
		for c.Next() {
			n++
		}
		if n != [4]int{1, 2, 0, 2}[set] {
			return fmt.Errorf("set %d returned %d rows", set, n)
		}
		if ok, err := c.NextResultSet(); err != nil || ok != (set < 3) {
			return fmt.Errorf("set %d next=%t: %v", set, ok, err)
		}
	}
	if err := c.Close(); err != nil {
		return err
	}
	if err := db.Rollback(ctx); err != nil {
		return err
	}
	return nil
}

// Each iteration includes one transaction per independently prepared
// loopback session. The barrier and worker join are part of the batch.
func BenchmarkRemoteReportsConcurrent(b *testing.B) {
	for _, n := range []int{8, 16, 32} {
		b.Run(fmt.Sprintf("sessions=%d", n), func(b *testing.B) {
			ctx := b.Context()
			sessions := make([]*vibedb.Remote, n)
			plans := make([]*vibedb.Prepared, n)
			cursors := make([]vibedb.Cursor, n)
			for i := range sessions {
				sessions[i], plans[i], _ = remoteReport(b)
			}
			benchalloc.Concurrent(b, n, func(i int) error {
				return executeRemoteReport(ctx, sessions[i], plans[i], &cursors[i])
			})
			b.ReportMetric(float64(b.N)*float64(n)/b.Elapsed().Seconds(), "tx/s")
		})
	}
}

func BenchmarkRemoteProcedureResultSets(b *testing.B) { benchmarkRemoteProcedureResultSets(b, false) }
func BenchmarkRemoteProcedureResultSetsWarm(b *testing.B) {
	benchmarkRemoteProcedureResultSets(b, true)
}
func benchmarkRemoteProcedureResultSets(b *testing.B, warm bool) {
	db, p, _ := remoteReport(b)
	ctx := b.Context()
	var c vibedb.Cursor
	benchalloc.Run(b, warm, func() {
		runRemoteReport(b, ctx, db, p, &c)
	})
}

// Each iteration executes the first CALL on a new loopback connection.
// Setup, DDL, preparation and connection teardown are outside the timer.
func BenchmarkRemoteProcedureResultSetsCold(b *testing.B) {
	ctx := b.Context()
	b.ReportAllocs()
	// Keep the clock stopped across teardown and setup. B.Loop requires
	// restarting it after close, counting work outside the transaction.
	b.StopTimer()
	b.ResetTimer()
	for range b.N {
		db, closeRemote := openNativeTCP(b, vibedb.OpenMemory())
		p, _ := prepareRemoteReport(b, db)
		var c vibedb.Cursor
		b.StartTimer()
		runRemoteReport(b, ctx, db, p, &c)
		b.StopTimer()
		if err := p.Close(); err != nil {
			b.Fatal(err)
		}
		closeRemote()
	}
}

// A caller may leave a result chain early, mix explicit FETCH commands
// with NextResultSet, or roll back without consuming any portal.
func TestRemoteProcedurePartialResults(t *testing.T) {
	db, p, _ := remoteReport(t)
	ctx := t.Context()
	for i := 0; i < 3; i++ {
		if err := db.Begin(ctx, vibedb.TxOptions{}); err != nil {
			t.Fatal(err)
		}
		var c vibedb.Cursor
		if err := p.QueryInto(ctx, nil, &c); err != nil {
			t.Fatal(err)
		}
		if !c.Next() {
			t.Fatal("missing CALL result")
		}
		name, _ := c.Cell(0).Text()
		if name != `a"b` {
			t.Fatalf("escaped name %q", name)
		}
		if i == 1 {
			if ok, err := c.NextResultSet(); !ok || err != nil {
				t.Fatal(ok, err)
			}
		}
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
		if i != 2 {
			if err := db.QueryInto(ctx, `FETCH FORWARD 1 FROM "a""b"`, nil, &c); err != nil {
				t.Fatal(err)
			}
			if c.Next() != (i == 0) || c.Next() {
				t.Fatalf("portal position after iteration %d", i)
			}
			if err := c.Close(); err != nil {
				t.Fatal(err)
			}
		}
		if err := db.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
	}
}

func TestNativeRollbackReleasesOpenCursor(t *testing.T) {
	for _, mode := range []string{"memory", "file", "tcp"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			path := ":memory:"
			if mode == "file" {
				path = t.TempDir() + "/test.vdb"
			}
			s, err := vibedb.Open(path)
			if err != nil {
				t.Fatal(err)
			}
			var db vibedb.DB = s
			if mode == "tcp" {
				db = nativeTCP(t, s)
			} else {
				defer s.Close()
			}
			if _, err := db.Exec(ctx, "CREATE TABLE r (id INTEGER PRIMARY KEY)"); err != nil {
				t.Fatal(err)
			}
			p, err := db.Prepare(ctx, "SELECT id FROM r")
			if err != nil {
				t.Fatal(err)
			}
			defer p.Close()
			rejected := errors.New("reject transaction")
			var old vibedb.Cursor
			err = vibedb.WithTx(ctx, db, vibedb.TxOptions{}, func(tx vibedb.DB) error {
				if _, err := tx.Exec(ctx, "INSERT INTO r (id) VALUES (1)"); err != nil {
					return err
				}
				if err := p.QueryInto(ctx, nil, &old); err != nil {
					return err
				}
				return rejected
			})
			if err != rejected || db.State() != driver.SessionIdle || old.Next() {
				t.Fatalf("rollback: %v state=%v", err, db.State())
			}
			var current vibedb.Cursor
			if err := p.QueryInto(ctx, nil, &current); err != nil {
				t.Fatal(err)
			}
			defer current.Close()
			if current.Next() {
				t.Fatal("rolled back row is visible")
			}
		})
	}
}
