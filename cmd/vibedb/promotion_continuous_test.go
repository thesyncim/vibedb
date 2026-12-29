//go:build !norepl

package main

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"net"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/dbimage"
	"github.com/thesyncim/vibedb/snapshot"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

type promotionWorkload struct {
	multi, atomic, restart, procedure, columnar, emptyColumnar bool
}

func TestPromotionContinuous(t *testing.T) { testPromotionContinuous(t, promotionWorkload{}) }
func TestPromotionContinuousColumnarFirstInsert(t *testing.T) {
	testPromotionContinuous(t, promotionWorkload{emptyColumnar: true})
}

func TestPromotionContinuousColumnar(t *testing.T) {
	testPromotionContinuous(t, promotionWorkload{columnar: true})
}

func TestPromotionContinuousMultiTable(t *testing.T) {
	testPromotionContinuous(t, promotionWorkload{multi: true})
}
func TestPromotionContinuousAtomic(t *testing.T) {
	testPromotionContinuous(t, promotionWorkload{multi: true, atomic: true})
}

// Exercise the deployed catalog and transaction backend through separate
// client connections, after both groups have replayed the source journal.
func TestPromotionContinuousProcedure(t *testing.T) {
	testPromotionContinuous(t, promotionWorkload{multi: true, atomic: true, procedure: true})
}
func TestPromotionContinuousResume(t *testing.T) {
	testPromotionContinuous(t, promotionWorkload{multi: true, atomic: true, restart: true})
}

type promotionTimings struct {
	active, firstWrite time.Duration
}

// Include the public client connection and an acknowledged write. The
// non-serving BenchmarkPromotionOnline stops before either one is possible.
func BenchmarkPromotionContinuous(b *testing.B) {
	for _, tc := range []struct {
		name                    string
		multi, atomic, columnar bool
	}{{"single", false, false, false}, {"two_tables", true, false, false}, {"atomic", true, true, false}, {"columnar", false, false, true}} {
		b.Run(tc.name, func(b *testing.B) {
			var total promotionTimings
			for b.Loop() {
				r := testPromotionContinuous(b, promotionWorkload{multi: tc.multi, atomic: tc.atomic, columnar: tc.columnar})
				total.active += r.active
				total.firstWrite += r.firstWrite
			}
			b.ReportMetric(float64(total.active.Microseconds())/float64(b.N), "active-us")
			b.ReportMetric(float64(total.firstWrite.Microseconds())/float64(b.N), "first-write-us")
		})
	}
}

func testPromotionContinuous(t testing.TB, work promotionWorkload) promotionTimings {
	multi, atomic := work.multi, work.atomic
	shard := os.Getenv("VIBEDB_PHYSICAL_TEST_SHARD_BINARY")
	if shard == "" {
		t.Skip("requires vibedb-shard")
	}
	if _, err := exec.LookPath("psql"); err != nil {
		t.Skip("requires psql")
	}
	dir, e := os.MkdirTemp("/tmp", "vpc-")
	if e != nil {
		t.Fatal(e)
	}
	defer os.RemoveAll(dir)
	fixture := promotionFixture
	if work.columnar {
		fixture = columnarSource
	} else if work.emptyColumnar {
		fixture = emptyColumnarSource
	}
	path, schema := fixture(t, dir)
	schemas := []string{schema}
	if multi {
		const ddl = "CREATE TABLE dev_second (id TEXT PRIMARY KEY, kind TEXT NOT NULL)"
		extra := filepath.Join(dir, "second.sql")
		localExec(t, path, ddl, "INSERT INTO dev_second (id,kind) VALUES ('second','seed')")
		if e := os.WriteFile(extra, []byte(ddl), 0600); e != nil {
			t.Fatal(e)
		}
		schemas = append(schemas, extra)
	}
	if work.procedure || work.restart {
		localExec(t, path, `CREATE FUNCTION inherited_guard() RETURNS trigger LANGUAGE plpgsql AS $$
		 BEGIN IF NEW.id = 'forbidden' THEN RAISE EXCEPTION 'inherited validation'; END IF; RETURN NEW; END; $$`,
			"CREATE TRIGGER inherited_key BEFORE INSERT OR UPDATE ON dev_second FOR EACH ROW EXECUTE FUNCTION inherited_guard()",
			`CREATE PROCEDURE from_local(k TEXT) LANGUAGE SQL AS $$
		 INSERT INTO dev_local (id,kind) VALUES ($1,'migrated');
		 INSERT INTO dev_second (id,kind) VALUES ($1,'migrated');
		 $$`)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	open := func(path string) (*sqldriver.Session, *sqldriver.Session) {
		d, e := sqldriver.Open(path)
		if e != nil {
			t.Fatal(e)
		}
		defer d.Close()
		a, e := d.NewSession(ctx)
		if e != nil {
			t.Fatal(e)
		}
		b, e := d.NewSession(ctx)
		if e != nil {
			t.Fatal(e)
		}
		return a, b
	}
	src, writer := open(path)
	defer src.Close()
	defer writer.Close()
	ctl, remote := open(filepath.Join(dir, "control"))
	defer ctl.Close()
	defer remote.Close()
	if e = snapshot.InitLedger(ctx, ctl); e != nil {
		t.Fatal(e)
	}
	pub, e := (snapshot.Source{DB: src, Name: "test"}).OpenCursor(ctx, filepath.Join(dir, "source"))
	if e != nil {
		t.Fatal(e)
	}
	defer pub.Close()
	server := httptest.NewTLSServer(pub.Handler("key"))
	defer server.Close()
	ports, e := reserveDevPorts(1)
	if e != nil {
		t.Fatal(e)
	}
	nodes := &promotionNodes{}
	defer func() { nodes.close() }()
	p := onlinePromotion{nodes: nodes, root: filepath.Join(dir, "work"), source: snapshot.Source{URL: server.URL, Token: "key", Client: server.Client()}, listen: ports[0], schemas: schemas, shard: shard, handoff: snapshot.Handoff{Name: "live", Ledger: remote}}
	stmt, e := writer.Prepare(ctx, "UPDATE dev_local SET kind = ? WHERE id = 'a'")
	if e != nil {
		t.Fatal(e)
	}
	defer stmt.Close()
	commit := func(value string) error {
		if atomic {
			if err := writer.Begin(ctx, sqldriver.TxOptions{}); err != nil {
				return err
			}
			if _, err := writer.Exec(ctx, "UPDATE dev_second SET kind = ? WHERE id = 'second'", value); err != nil {
				_ = writer.Rollback(ctx)
				return err
			}
		}
		_, err := stmt.Exec(ctx, []any{value})
		if atomic {
			if err != nil {
				_ = writer.Rollback(ctx)
				return err
			}
			return writer.Commit(ctx)
		}
		return err
	}
	type result struct {
		count int
		last  time.Time
		err   error
	}
	writes := make(chan result, 1)
	begin := make(chan struct{})
	go func() {
		r := result{}
		select {
		case <-begin:
		case <-ctx.Done():
			writes <- r
			return
		}
		for {
			err := commit(fmt.Sprintf("v%d", r.count+1))
			if err != nil {
				r.err = err
				writes <- r
				return
			}
			r.count++
			r.last = time.Now()
			time.Sleep(10 * time.Millisecond)
		}
	}()
	done := make(chan error, 1)
	go func() {
		e := (snapshot.Handoff{Name: "live", Ledger: ctl}).Cutover(ctx, pub, 5*time.Millisecond)
		if e != nil {
			cancel()
		}
		done <- e
	}()
	seeds, advances := 0, 0
	lostCheckpoint := errors.New("stop before saving replicated cut")
	checked := false
	p.hook = func(phase string) error {
		switch phase {
		case "seed":
			seeds++
			if seeds == 1 {
				if work.emptyColumnar {
					if _, err := writer.Exec(ctx, "INSERT INTO dev_local (id,kind) VALUES ('a','b')"); err != nil {
						return err
					}
				}
				close(begin)
			}
		case "ready":
			if !checked {
				if len(nodes.gates) != 3 {
					return errors.New("source handoff started before preflight")
				}
				if c, err := net.DialTimeout("tcp", p.listen, 100*time.Millisecond); err == nil {
					c.Close()
					return errors.New("SQL listener opened before activation")
				}
				checked = true
			}
		case "advanced":
			advances++
			if work.restart && advances == 1 {
				return lostCheckpoint
			}
		}
		return nil
	}
	var active string
	run := func() error { var err error; active, err = p.run(ctx); return err }
	e = superviseRoot(ctx, p.root, false, run)
	if work.restart && errors.Is(e, lostCheckpoint) {
		// Stop all three processes after the quorum write, before the
		// supervisor durably advances CaughtUp. Reopen with empty caches.
		nodes.close()
		nodes = &promotionNodes{}
		p.nodes = nodes
		e = superviseRoot(ctx, p.root, true, run)
	}
	if e != nil {
		cancel()
	}
	cutErr := <-done
	r := <-writes
	if e != nil || cutErr != nil || r.count < 2 || (!errors.Is(r.err, sqldriver.ErrDatabaseClosed) && !errors.Is(r.err, driver.ErrBadConn)) {
		t.Fatalf("promotion=%v cut=%v writes=%d writer=%v", e, cutErr, r.count, r.err)
	}
	activeDelay := time.Since(r.last)
	if !checked || seeds != 3*len(schemas) || advances < 1 || (work.restart && advances < 2) {
		t.Fatalf("seed calls=%d member updates=%d", seeds, advances)
	}
	j, e := dbimage.ReadJob(active)
	if e != nil || j.Pending != "" || !j.RaftTail || j.CaughtUp != pub.Position().String() || j.JournalCheckpoint[0] != dbimage.JournalCheckpointVersion {
		t.Fatal(j, e)
	}
	if e = nodes.activate(); e != nil {
		t.Fatal(e)
	}
	uri := "postgresql://local@" + p.listen + "/vibedb?sslmode=disable"
	sql := func(q string) (string, error) {
		out, err := exec.CommandContext(ctx, "psql", "-XAt", "-v", "ON_ERROR_STOP=1", uri, "-c", q).CombinedOutput()
		return strings.Trim(strings.TrimSpace(string(out)), "\""), err
	}
	attempts := 0
	for i := 0; ; i++ {
		attempts++
		out, e := sql(fmt.Sprintf("INSERT INTO dev_local (id,kind) VALUES ('target%d','new')", i))
		if e == nil {
			break
		}
		select {
		case exit := <-nodes.exits:
			t.Fatal(exit.name, exit.err)
		default:
		}
		if i >= 100 || ctx.Err() != nil {
			t.Fatalf("target write %v %s", e, out)
		}
		time.Sleep(20 * time.Millisecond)
	}
	downtime := time.Since(r.last)
	out, e := sql(fmt.Sprintf("SELECT id FROM dev_local WHERE kind = 'v%d'", r.count))
	if e != nil || out != "a" {
		t.Fatalf("last acknowledged update %d missing: %v %s", r.count, e, out)
	}
	if multi {
		second := "seed"
		if atomic {
			second = fmt.Sprintf("v%d", r.count)
		}
		if out, e := sql(fmt.Sprintf("SELECT id FROM dev_second WHERE kind = '%s'", second)); e != nil || out != "second" {
			t.Fatalf("missing second table: %v %s", e, out)
		}
	}
	t.Logf("source_commits=%d advance_events=%d last_source_ack_to_active=%v last_source_ack_to_first_rf3_ack=%v client_attempts=%d", r.count, advances, activeDelay, downtime, attempts)
	if work.procedure || work.restart {
		if out, err := sql("CALL from_local('forbidden')"); err == nil || !strings.Contains(out, "inherited validation") {
			t.Fatalf("migrated trigger: %v %s", err, out)
		}
		if out, err := sql("SELECT kind FROM dev_local WHERE id = 'forbidden'"); err != nil || out != "" {
			t.Fatalf("partial migrated write: %v %s", err, out)
		}
		if out, err := sql("CALL from_local('inherited')"); err != nil {
			t.Fatalf("migrated procedure: %v %s", err, out)
		}
		for _, table := range []string{"dev_local", "dev_second"} {
			if out, err := sql("SELECT kind FROM " + table + " WHERE id = 'inherited'"); err != nil || out != "migrated" {
				t.Fatalf("migrated procedure on %s: %v %s", table, err, out)
			}
		}
	}
	if work.procedure {
		for _, q := range []string{
			`CREATE PROCEDURE post_pair(k TEXT) LANGUAGE SQL AS $$
			 INSERT INTO dev_local (id,kind) VALUES ($1,'pair');
			 INSERT INTO dev_second (id,kind) VALUES ($1,'pair');
			 $$`,
			"CALL post_pair('posted')",
		} {
			if out, err := sql(q); err != nil {
				t.Fatalf("%s: %v %s", q, err, out)
			}
		}
		for _, table := range []string{"dev_local", "dev_second"} {
			if out, err := sql("SELECT kind FROM " + table + " WHERE id = 'posted'"); err != nil || out != "pair" {
				t.Fatalf("%s: %v %s", table, err, out)
			}
		}
		// The second table already has 'second'. A conflict there must
		// undo the first insert, including across independent connections.
		if out, err := sql("CALL post_pair('second')"); err == nil {
			t.Fatalf("duplicate accepted: %s", out)
		}
		if out, err := sql("SELECT kind FROM dev_local WHERE id = 'second'"); err != nil || out != "" {
			t.Fatalf("partial procedure write: %v %s", err, out)
		}
		if out, err := sql("DROP PROCEDURE post_pair(TEXT)"); err != nil {
			t.Fatalf("drop: %v %s", err, out)
		}
		if out, err := sql("CALL post_pair('dropped')"); err == nil || !strings.Contains(out, "procedure") {
			t.Fatalf("dropped CALL: %v %s", err, out)
		}
		// Target the second mutation of the migrated procedure. The first
		// mutation must not survive a failed validation on another group.
		for _, q := range []string{
			`CREATE FUNCTION guard_key() RETURNS trigger LANGUAGE plpgsql AS $$
			 BEGIN IF NEW.id = 'denied' THEN RAISE EXCEPTION 'blocked key'; END IF; RETURN NEW; END; $$`,
			"CREATE TRIGGER reject_key BEFORE INSERT OR UPDATE ON dev_second FOR EACH ROW EXECUTE FUNCTION guard_key()",
		} {
			if out, err := sql(q); err != nil {
				t.Fatalf("%s: %v %s", q, err, out)
			}
		}
		for _, q := range []string{"INSERT INTO dev_second (id,kind) VALUES ('denied','direct')", "CALL from_local('denied')"} {
			if out, err := sql(q); err == nil || !strings.Contains(out, "blocked key") {
				t.Fatalf("expected trigger error for %s: %v %s", q, err, out)
			}
		}
		for _, table := range []string{"dev_local", "dev_second"} {
			if out, err := sql("SELECT kind FROM " + table + " WHERE id = 'denied'"); err != nil || out != "" {
				t.Fatalf("trigger leaked row on %s: %v %s", table, err, out)
			}
		}
		for _, q := range []string{"DROP TRIGGER reject_key ON dev_second", "DROP FUNCTION guard_key()", "CALL from_local('denied')"} {
			if out, err := sql(q); err != nil {
				t.Fatalf("%s: %v %s", q, err, out)
			}
		}
	}
	return promotionTimings{activeDelay, downtime}
}
