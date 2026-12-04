//go:build linux || darwin

package gatewayruntime

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/loopbackport"
	"github.com/thesyncim/vibedb/internal/rf3testfixture"
)

// TestPostgreSQLDevClusterConstraintsAndMultiGroupAsOf verifies two end-to-end
// cluster capabilities against a live 3-node RF3 `vibedb cluster dev` process
// cluster over PostgreSQL wire:
//
//  1. Cluster DDL DEFAULT and CHECK constraints (column-level and table-level)
//     are applied on gateway INSERTs, enforced at the replicated apply point
//     (returning SQLSTATE 23514 on violation for INSERT, UPDATE, and interactive
//     BEGIN...COMMIT transactions), and preserved across ALTER TABLE ADD COLUMN.
//  2. Multi-group SELECT ... JOIN ... AS OF SYSTEM TIME propagates a single
//     pinned gateway HLC read cut across independent RF3 groups and returns a
//     consistent historical snapshot after subsequent mutations on both groups.
func TestPostgreSQLDevClusterConstraintsAndMultiGroupAsOf(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()

	root, err := os.MkdirTemp("/tmp", "vdb-constr-asof-")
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
	process := &rf3testfixture.ExternalProcess{
		Binary: filepath.Join(bin, "vibedb"),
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

	mustExec := func(c net.Conn, sql string) ddlWireResult {
		t.Helper()
		res := ddlWireQuery(t, c, sql, false)
		if res.code != "" {
			t.Fatalf("SQL %q failed: %+v", sql, res)
		}
		return res
	}
	mustFailCode := func(c net.Conn, sql, wantCode string) {
		t.Helper()
		res := ddlWireQuery(t, c, sql, false)
		if res.code != wantCode {
			t.Fatalf("SQL %q returned code=%q msg=%q, want SQLSTATE %s", sql, res.code, res.message, wantCode)
		}
	}

	// --- Part 1: Cluster DEFAULT and CHECK constraints end-to-end ---
	mustExec(conn, `CREATE TABLE accounts (id TEXT PRIMARY KEY, status TEXT DEFAULT 'active', balance INTEGER NOT NULL DEFAULT 100 CHECK (balance >= 0), CHECK (balance <= 10000))`)

	// Omitted defaulted columns receive their declared defaults.
	mustExec(conn, `INSERT INTO accounts (id) VALUES ('a1')`)
	res := mustExec(conn, `SELECT status, balance FROM accounts WHERE id = 'a1'`)
	if len(res.rows) != 1 || res.rows[0][0] != `"active"` || res.rows[0][1] != `100` {
		t.Fatalf("defaulted row = %v, want [\"active\" 100]", res.rows)
	}

	// Explicit NULL is preserved and not overwritten by DEFAULT.
	mustExec(conn, `INSERT INTO accounts (id, status, balance) VALUES ('a2', NULL, 250)`)
	res = mustExec(conn, `SELECT status, balance FROM accounts WHERE id = 'a2'`)
	if len(res.rows) != 1 || res.rows[0][0] != "" || res.rows[0][1] != `250` {
		t.Fatalf("explicit NULL row = %v, want [\"\" 250]", res.rows)
	}

	// Column-level and table-level CHECK violations fail with SQLSTATE 23514.
	mustFailCode(conn, `INSERT INTO accounts (id, balance) VALUES ('a3', -5)`, "23514")
	mustFailCode(conn, `INSERT INTO accounts (id, balance) VALUES ('a4', 20000)`, "23514")
	mustFailCode(conn, `UPDATE accounts SET balance = -1 WHERE id = 'a1'`, "23514")
	mustFailCode(conn, `UPDATE accounts SET balance = 50000 WHERE id = 'a1'`, "23514")

	// Valid UPDATE still succeeds.
	mustExec(conn, `UPDATE accounts SET balance = 500 WHERE id = 'a1'`)
	res = mustExec(conn, `SELECT balance FROM accounts WHERE id = 'a1'`)
	if len(res.rows) != 1 || res.rows[0][0] != `500` {
		t.Fatalf("updated balance = %v, want 500", res.rows)
	}

	// ALTER TABLE ADD COLUMN preserves existing DEFAULT and CHECK constraints.
	mustExec(conn, `ALTER TABLE accounts ADD COLUMN note TEXT`)
	mustExec(conn, `INSERT INTO accounts (id, note) VALUES ('a5', 'after-alter')`)
	res = mustExec(conn, `SELECT status, balance, note FROM accounts WHERE id = 'a5'`)
	if len(res.rows) != 1 || res.rows[0][0] != `"active"` || res.rows[0][1] != `100` || res.rows[0][2] != `"after-alter"` {
		t.Fatalf("post-alter defaulted row = %v, want [\"active\" 100 \"after-alter\"]", res.rows)
	}
	mustFailCode(conn, `INSERT INTO accounts (id, balance) VALUES ('a6', -10)`, "23514")

	// Interactive BEGIN ... COMMIT transaction enforces DEFAULT and CHECK.
	mustExec(conn, `BEGIN`)
	mustExec(conn, `INSERT INTO accounts (id) VALUES ('a7')`)
	mustFailCode(conn, `UPDATE accounts SET balance = -99 WHERE id = 'a7'`, "23514")
	mustExec(conn, `ROLLBACK`)

	mustExec(conn, `BEGIN`)
	mustExec(conn, `INSERT INTO accounts (id) VALUES ('a7')`)
	mustExec(conn, `COMMIT`)
	res = mustExec(conn, `SELECT status, balance FROM accounts WHERE id = 'a7'`)
	if len(res.rows) != 1 || res.rows[0][0] != `"active"` || res.rows[0][1] != `100` {
		t.Fatalf("interactive txn defaulted row = %v, want [\"active\" 100]", res.rows)
	}

	// --- Part 2: Live multi-group RF3 AS OF SYSTEM TIME snapshot ---
	mustExec(conn, `CREATE TABLE snap_left (id TEXT PRIMARY KEY, val INTEGER NOT NULL)`)
	mustExec(conn, `CREATE TABLE snap_right (id TEXT PRIMARY KEY, val INTEGER NOT NULL)`)
	mustExec(conn, `INSERT INTO snap_left (id, val) VALUES ('k1', 10)`)
	mustExec(conn, `INSERT INTO snap_right (id, val) VALUES ('k1', 20)`)

	// Warm up AS OF on both groups so both arm their before-image history windows.
	_ = ddlWireQuery(t, conn, `SELECT val FROM snap_left AS OF SYSTEM TIME '-2s'`, false)
	_ = ddlWireQuery(t, conn, `SELECT val FROM snap_right AS OF SYSTEM TIME '-2s'`, false)

	// Wait briefly so arming floor is strictly below t1, then capture t1.
	time.Sleep(150 * time.Millisecond)
	t1 := time.Now().UTC()

	// Wait past MinReadStaleness so closed timestamps on both RF3 groups advance past t1.
	time.Sleep(gateway.MinReadStaleness + 600*time.Millisecond)

	// Mutate both independent RF3 groups AFTER t1.
	mustExec(conn, `UPDATE snap_left SET val = 100 WHERE id = 'k1'`)
	mustExec(conn, `UPDATE snap_right SET val = 200 WHERE id = 'k1'`)

	// Current strong read sees the post-mutation values (100, 200).
	cur := mustExec(conn, `SELECT l.val, r.val FROM snap_left l JOIN snap_right r ON l.id = r.id WHERE l.id = 'k1'`)
	if len(cur.rows) != 1 || cur.rows[0][0] != `100` || cur.rows[0][1] != `200` {
		t.Fatalf("current cross-group join = %v, want [100 200]", cur.rows)
	}

	// Historical AS OF SYSTEM TIME join across both RF3 groups returns the exact pre-mutation snapshot (10, 20).
	asOfSQL := fmt.Sprintf(
		`SELECT l.val, r.val FROM snap_left l JOIN snap_right r ON l.id = r.id AS OF SYSTEM TIME '%s' WHERE l.id = 'k1'`,
		t1.Format(time.RFC3339Nano),
	)
	deadline := time.Now().Add(15 * time.Second)
	for {
		hist := ddlWireQuery(t, conn, asOfSQL, false)
		if hist.code == "" {
			if len(hist.rows) != 1 || hist.rows[0][0] != `10` || hist.rows[0][1] != `20` {
				t.Fatalf("AS OF SYSTEM TIME cross-group join = %v, want historical snapshot [10 20]", hist.rows)
			}
			break
		}
		if !strings.Contains(hist.message, "closed timestamp") && !strings.Contains(hist.message, "behind") {
			t.Fatalf("AS OF SYSTEM TIME failed unexpectedly: %+v", hist)
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for closed timestamp past t1: %+v", hist)
		}
		time.Sleep(150 * time.Millisecond)
	}
}
