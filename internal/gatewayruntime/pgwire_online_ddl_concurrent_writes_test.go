//go:build darwin || linux

package gatewayruntime

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/loopbackport"
	"github.com/thesyncim/vibedb/internal/rf3testfixture"
)

// TestPostgreSQLDevOnlineIndexDDLWithConcurrentWriter pins that online global
// index DDL on an RF3 cluster succeeds while another connection keeps
// writing the same table. Writers may wait behind the schema write fence;
// the DDL itself must not fail for ordinary write traffic.
func TestPostgreSQLDevOnlineIndexDDLWithConcurrentWriter(t *testing.T) {
	root, err := os.MkdirTemp("/tmp", "vdb-ddlw-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	vibedbBinary, _ := buildDevClusterBinaries(t, root)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	defer cancel()
	address, err := loopbackport.Reserve()
	if err != nil {
		t.Fatal(err)
	}
	process := &rf3testfixture.ExternalProcess{
		Binary: vibedbBinary,
		Args:   []string{"cluster", "dev", "--root", filepath.Join(root, "state"), "--pg-listen", address, "--diagnostics-on-exit"},
	}
	if err := process.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer stopCancel()
		if err := process.Stop(stopCtx); err != nil {
			t.Errorf("cluster cleanup: %v", err)
		}
		if t.Failed() {
			t.Log(process.Diagnostics())
		}
	})
	if err := process.WaitReady(ctx, "VibeDB development RF3 physical cluster ready:"); err != nil {
		t.Fatalf("startup: %v\n%s", err, process.Diagnostics())
	}
	conn := openDDLWire(t, ctx, address)
	defer conn.Close()
	exec := func(sql string) {
		t.Helper()
		if res := ddlWireQuery(t, conn, sql, false); res.code != "" {
			t.Fatalf("%s: code=%s %s", sql, res.code, res.message)
		}
	}
	// Each DDL is the first global index of its table, so the concurrent
	// writer's statements are single-group direct applies throughout.
	cases := []struct{ table, ddl string }{
		{"accounts", `CREATE UNIQUE INDEX accounts_email_key ON accounts (email)`},
		{"ledger", `CREATE INDEX ledger_balance_cover ON ledger (balance) INCLUDE (email)`},
	}
	for _, c := range cases {
		exec(fmt.Sprintf(`CREATE TABLE %s (id INTEGER PRIMARY KEY, email TEXT NOT NULL, balance INTEGER NOT NULL)`, c.table))
		for i := 0; i < 20; i++ {
			exec(fmt.Sprintf(`INSERT INTO %s (id, email, balance) VALUES (%d, 'u%d@example.test', 100)`, c.table, i, i))
		}
	}
	for _, c := range cases {
		runOnlineDDLWithConcurrentWriter(t, ctx, address, conn, c.table, c.ddl)
		res := ddlWireQuery(t, conn, fmt.Sprintf(`SELECT id FROM %s WHERE email = 'u3@example.test'`, c.table), false)
		if res.code != "" || len(res.rows) != 1 || res.rows[0][0] != "3" {
			t.Fatalf("%s lookup after DDL: %+v", c.table, res)
		}
	}
	if res := ddlWireQuery(t, conn, `INSERT INTO accounts (id, email, balance) VALUES (99999, 'u3@example.test', 1)`, false); res.code == "" {
		t.Fatalf("duplicate email accepted after unique index: %+v", res)
	}
}

// runOnlineDDLWithConcurrentWriter runs ddl on conn while a second connection
// keeps updating and inserting rows of table, and fails if the DDL fails or
// the writer makes no progress before and after it.
func runOnlineDDLWithConcurrentWriter(t *testing.T, ctx context.Context, address string, conn net.Conn, table, ddl string) {
	t.Helper()
	writer := openDDLWire(t, ctx, address)
	defer writer.Close()
	stop := make(chan struct{})
	var wg sync.WaitGroup
	var writes, rejected atomic.Int64
	var writerErr, firstRejection atomic.Value
	wg.Add(1)
	go func() {
		defer wg.Done()
		next := 1000
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			var sql string
			if i%2 == 0 {
				sql = fmt.Sprintf(`UPDATE %s SET balance = balance + 1 WHERE id = %d`, table, i%20)
			} else {
				sql = fmt.Sprintf(`INSERT INTO %s (id, email, balance) VALUES (%d, 'w%d@example.test', 1)`, table, next, next)
				next++
			}
			res, err := ddlWireQueryResult(writer, sql, false)
			if err != nil {
				writerErr.Store(err)
				return
			}
			if res.code != "" {
				// The test's bar is the DDL; writer refusals are counted and
				// reported, not hidden.
				if rejected.Add(1) == 1 {
					firstRejection.Store(fmt.Sprintf("%s: code=%s %s", sql, res.code, res.message))
				}
				continue
			}
			writes.Add(1)
		}
	}()
	defer func() {
		close(stop)
		wg.Wait()
	}()
	waitWrites := func(min int64) {
		t.Helper()
		deadline := time.Now().Add(time.Minute)
		for writes.Load() < min {
			if err, _ := writerErr.Load().(error); err != nil {
				t.Fatalf("writer transport: %v", err)
			}
			if time.Now().After(deadline) {
				t.Fatalf("writer made %d writes, want %d", writes.Load(), min)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	waitWrites(5)
	before := writes.Load()
	if res := ddlWireQuery(t, conn, ddl, false); res.code != "" {
		t.Fatalf("%s with concurrent writer: code=%s %s", ddl, res.code, res.message)
	}
	waitWrites(before + 5)
	t.Logf("%s: writer %d writes, %d rejected (first: %v)", table, writes.Load(), rejected.Load(), firstRejection.Load())
}
