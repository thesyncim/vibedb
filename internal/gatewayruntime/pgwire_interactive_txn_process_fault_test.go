//go:build linux || darwin

package gatewayruntime

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/loopbackport"
	"github.com/thesyncim/vibedb/internal/rf3testfixture"
)

// TestPostgreSQLDevInteractiveMultiShardTxnProcessFault proves that interactive
// multi-shard transactions (`BEGIN ... COMMIT` / `ROLLBACK`) over the cluster's
// PostgreSQL wire endpoint preserve cross-shard atomicity, rollback semantics,
// and durability across a full multi-process cluster stop and restart.
func TestPostgreSQLDevInteractiveMultiShardTxnProcessFault(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()

	root, err := os.MkdirTemp("/tmp", "vdb-itxn-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	bin := filepath.Join(root, "bin")
	if err := os.Mkdir(bin, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, command := range []string{"vibedb", "vibedb-shard", "vibedb-gateway"} {
		replicaProcessBuild(t, ctx, filepath.Join(bin, command), "./cmd/"+command)
	}
	address, err := loopbackport.Reserve()
	if err != nil {
		t.Fatal(err)
	}
	args := []string{"cluster", "dev", "--root", filepath.Join(root, "state"), "--pg-listen", address, "--diagnostics-on-exit"}
	stopCluster := func(process *rf3testfixture.ExternalProcess) error {
		stopCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		return process.Stop(stopCtx)
	}
	start := func() *rf3testfixture.ExternalProcess {
		process := &rf3testfixture.ExternalProcess{Binary: filepath.Join(bin, "vibedb"), Args: args}
		if err := process.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := stopCluster(process); err != nil {
				t.Errorf("cluster cleanup: %v", err)
			}
			if t.Failed() {
				t.Log(process.Diagnostics())
			}
		})
		if err := process.WaitReady(ctx, "VibeDB development RF3 physical cluster ready:"); err != nil {
			t.Fatalf("startup: %v\n%s", err, process.Diagnostics())
		}
		return process
	}

	mustExec := func(conn net.Conn, sql string) ddlWireResult {
		t.Helper()
		res := ddlWireQuery(t, conn, sql, false)
		if res.code != "" {
			t.Fatalf("SQL %q failed: %+v", sql, res)
		}
		return res
	}
	queryBalance := func(conn net.Conn, table, id string) int {
		t.Helper()
		deadline := time.Now().Add(15 * time.Second)
		for {
			res := ddlWireQuery(t, conn, fmt.Sprintf("SELECT bal FROM %s WHERE id = '%s'", table, id), false)
			if res.code == "" && len(res.rows) == 1 && len(res.rows[0]) == 1 {
				v, convErr := strconv.Atoi(res.rows[0][0])
				if convErr != nil {
					t.Fatalf("parse balance %q: %v", res.rows[0][0], convErr)
				}
				return v
			}
			if res.code != "" && !strings.Contains(res.message, "no reachable leader") && !strings.Contains(res.message, "unavailable") {
				t.Fatalf("SELECT %s(%s) failed: %+v", table, id, res)
			}
			if time.Now().After(deadline) {
				t.Fatalf("timed out reading %s(%s): %+v", table, id, res)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}

	process := start()
	conn := openDDLWire(t, ctx, address)
	defer conn.Close()

	// Create two independent tables across separate RF3 shard groups.
	mustExec(conn, `CREATE TABLE acct_a (id TEXT PRIMARY KEY, bal INTEGER NOT NULL)`)
	mustExec(conn, `CREATE TABLE acct_b (id TEXT PRIMARY KEY, bal INTEGER NOT NULL)`)
	mustExec(conn, `INSERT INTO acct_a (id, bal) VALUES ('a1', 1000)`)
	mustExec(conn, `INSERT INTO acct_b (id, bal) VALUES ('b1', 1000)`)

	// 1. Atomic multi-shard transfer: transfer 250 from acct_a to acct_b via BEGIN ... COMMIT.
	mustExec(conn, `BEGIN`)
	mustExec(conn, `UPDATE acct_a SET bal = 750 WHERE id = 'a1'`)
	mustExec(conn, `UPDATE acct_b SET bal = 1250 WHERE id = 'b1'`)
	mustExec(conn, `COMMIT`)

	if a, b := queryBalance(conn, "acct_a", "a1"), queryBalance(conn, "acct_b", "b1"); a != 750 || b != 1250 {
		t.Fatalf("after committed transfer: a=%d b=%d, want 750/1250", a, b)
	}

	// 2. Rolled-back multi-shard transaction leaves neither shard mutated.
	mustExec(conn, `BEGIN`)
	mustExec(conn, `UPDATE acct_a SET bal = 1 WHERE id = 'a1'`)
	mustExec(conn, `UPDATE acct_b SET bal = 9999 WHERE id = 'b1'`)
	mustExec(conn, `ROLLBACK`)

	if a, b := queryBalance(conn, "acct_a", "a1"), queryBalance(conn, "acct_b", "b1"); a != 750 || b != 1250 {
		t.Fatalf("after rollback: a=%d b=%d, want 750/1250", a, b)
	}

	// 3. Uncommitted open multi-shard transaction abandoned across a process-level cluster stop/restart.
	mustExec(conn, `BEGIN`)
	mustExec(conn, `UPDATE acct_a SET bal = 500 WHERE id = 'a1'`)
	mustExec(conn, `UPDATE acct_b SET bal = 1500 WHERE id = 'b1'`)
	// Drop client connection and stop all cluster OS processes without COMMIT.
	_ = conn.Close()
	if err := stopCluster(process); err != nil {
		t.Fatalf("stop cluster: %v", err)
	}

	// 4. Restart the full multi-process cluster from the persisted state directory.
	process2 := start()
	_ = process2
	conn2 := openDDLWire(t, ctx, address)
	defer conn2.Close()

	// Conservation invariant holds with zero torn writes and no abandoned staged mutations visible.
	if a, b := queryBalance(conn2, "acct_a", "a1"), queryBalance(conn2, "acct_b", "b1"); a != 750 || b != 1250 {
		t.Fatalf("after process restart: a=%d b=%d, want 750/1250", a, b)
	}

	// 5. Post-restart multi-shard interactive transaction commits cleanly.
	mustExec(conn2, `BEGIN`)
	mustExec(conn2, `UPDATE acct_a SET bal = 650 WHERE id = 'a1'`)
	mustExec(conn2, `UPDATE acct_b SET bal = 1350 WHERE id = 'b1'`)
	mustExec(conn2, `COMMIT`)

	if a, b := queryBalance(conn2, "acct_a", "a1"), queryBalance(conn2, "acct_b", "b1"); a != 650 || b != 1350 {
		t.Fatalf("after post-restart transfer: a=%d b=%d, want 650/1350", a, b)
	}
}
