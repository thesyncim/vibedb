//go:build linux || darwin

package gatewayruntime

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/loopbackport"
	"github.com/thesyncim/vibedb/internal/rf3testfixture"
)

// On the RF3 cluster a declared table binds names exactly as PostgreSQL does:
// a reference to a column the table does not declare returns 42703 (or 42P01
// for an unknown qualifier) in every clause, over the simple and extended
// protocols, in autocommit and inside BEGIN, and stores nothing.
func TestPostgreSQLDevUndeclaredColumnIsUndefined(t *testing.T) {
	root, err := os.MkdirTemp("/tmp", "vdb-undef-")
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
	process := &rf3testfixture.ExternalProcess{Binary: vibedbBinary, Args: []string{
		"cluster", "dev", "--root", filepath.Join(root, "state"), "--pg-listen", address,
		"--diagnostics-on-exit", "--node-disk-soft-pressure-pct", "0", "--node-disk-hard-reserve-pct", "0",
		"--node-disk-min-free-bytes", "0",
	}}
	if err := process.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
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
	connection := openDDLWire(t, ctx, address)
	defer connection.Close()
	exec := func(sql, tag string) {
		t.Helper()
		if result := diskReserveQuery(t, connection, sql); result.code != "" || result.tag != tag {
			t.Fatalf("%s: %+v, want %s", sql, result, tag)
		}
	}
	exec("CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER)", "CREATE TABLE")
	exec("INSERT INTO t (id, a) VALUES (1, 2)", "INSERT 0 1")

	cases := []struct{ sql, code, message string }{
		{`INSERT INTO t (id, nope) VALUES (2, 3)`, "42703", `column "nope" of relation "t" does not exist`},
		{`SELECT nope FROM t`, "42703", `column "nope" does not exist`},
		{`SELECT t.nope FROM t`, "42703", `column t.nope does not exist`},
		{`SELECT x.a FROM t`, "42P01", `missing FROM-clause entry for table "x"`},
		{`UPDATE t SET nope = 1`, "42703", `column "nope" of relation "t" does not exist`},
		{`UPDATE t SET a = 1 WHERE nope = 1`, "42703", `column "nope" does not exist`},
		{`DELETE FROM t WHERE nope = 1`, "42703", `column "nope" does not exist`},
		{`INSERT INTO t (id, a) VALUES (3, 5) RETURNING nope`, "42703", `column "nope" does not exist`},
		{`UPDATE t SET a = 3 WHERE id = 1 RETURNING nope`, "42703", `column "nope" does not exist`},
		{`INSERT INTO t (id, a) VALUES (1, 5) ON CONFLICT (nope) DO NOTHING`, "42703", `column "nope" does not exist`},
		{`INSERT INTO t (id, a) VALUES (1, 5) ON CONFLICT (id) DO UPDATE SET nope = 1`, "42703", `column "nope" of relation "t" does not exist`},
		{`INSERT INTO t (id, a) VALUES (1, 5) ON CONFLICT (id) DO UPDATE SET a = excluded.nope`, "42703", `column excluded.nope does not exist`},
	}
	for _, extended := range []bool{false, true} {
		for _, inTransaction := range []bool{false, true} {
			for _, tc := range cases {
				if inTransaction {
					exec("BEGIN", "BEGIN")
				}
				result := ddlWireQuery(t, connection, tc.sql, extended)
				if result.code != tc.code || result.message != tc.message {
					t.Errorf("%s (extended=%t, transaction=%t): %+v, want %s %q",
						tc.sql, extended, inTransaction, result, tc.code, tc.message)
				}
				if inTransaction {
					exec("ROLLBACK", "ROLLBACK")
				}
			}
		}
	}

	// DDL staged in the open transaction is what binds there.
	exec("BEGIN", "BEGIN")
	exec("ALTER TABLE t ADD COLUMN fresh INTEGER", "ALTER TABLE")
	exec("INSERT INTO t (id, fresh) VALUES (5, 1)", "INSERT 0 1")
	if result := ddlWireQuery(t, connection, "INSERT INTO t (id, nope) VALUES (6, 1)", false); result.code != "42703" {
		t.Errorf("undeclared column after staged DDL: %+v", result)
	}
	exec("ROLLBACK", "ROLLBACK")

	// A temporary table binds against its own declaration.
	exec("CREATE TEMP TABLE tt (id INTEGER PRIMARY KEY, x INTEGER)", "CREATE TABLE")
	if result := ddlWireQuery(t, connection, "INSERT INTO tt (id, nope) VALUES (1, 1)", false); result.code != "42703" {
		t.Errorf("undeclared temporary column: %+v", result)
	}

	result := diskReserveQuery(t, connection, `SELECT "$doc" FROM t`)
	if result.code != "" || len(result.rows) != 1 || result.rows[0][0] != `{"a":2,"id":1}` {
		t.Fatalf("stored rows: %+v", result)
	}
}
