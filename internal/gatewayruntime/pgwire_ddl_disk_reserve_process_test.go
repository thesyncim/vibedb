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

	"github.com/thesyncim/vibedb/internal/loopbackport"
	"github.com/thesyncim/vibedb/internal/rf3testfixture"
)

// At the disk hard reserve the cluster refuses DDL that consumes space with
// 53100, exactly as it refuses INSERT, and still admits the DDL an operator
// needs to recover space: DROP INDEX, TRUNCATE and DROP TABLE.
//
// The guard is driven by node flags, never by the host's real disk: the first
// boot disables it, the restart sets a free-byte floor no filesystem can meet.
func TestPostgreSQLDevDiskHardReserveRefusesConsumingDDL(t *testing.T) {
	root, err := os.MkdirTemp("/tmp", "vdb-dfull-")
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
	base := []string{"cluster", "dev", "--root", filepath.Join(root, "state"), "--pg-listen", address,
		"--diagnostics-on-exit", "--node-disk-soft-pressure-pct", "0", "--node-disk-hard-reserve-pct", "0"}
	start := func(minFree string) *rf3testfixture.ExternalProcess {
		args := append(append([]string(nil), base...), "--node-disk-min-free-bytes", minFree)
		process := &rf3testfixture.ExternalProcess{Binary: vibedbBinary, Args: args}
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
		return process
	}
	exec := func(connection net.Conn, sql, tag string) {
		t.Helper()
		result := diskReserveQuery(t, connection, sql)
		if result.code != "" || result.tag != tag {
			t.Fatalf("%s: %+v, want %s", sql, result, tag)
		}
	}

	process := start("0")
	connection := openDDLWire(t, ctx, address)
	for _, table := range []string{"kept", "dropped", "truncated"} {
		exec(connection, fmt.Sprintf("CREATE TABLE %s (id TEXT PRIMARY KEY, v TEXT NOT NULL)", table), "CREATE TABLE")
		exec(connection, fmt.Sprintf("INSERT INTO %s (id,v) VALUES ('a','x'),('b','y')", table), "INSERT 0 2")
	}
	exec(connection, "CREATE INDEX kept_v ON kept (v)", "CREATE INDEX")
	if err := connection.Close(); err != nil {
		t.Fatal(err)
	}
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 15*time.Second)
	err = process.Stop(stopCtx)
	stopCancel()
	if err != nil {
		t.Fatalf("cluster shutdown before restart: %v\n%s", err, process.Diagnostics())
	}

	// No filesystem has 2^62 free bytes: every node is at the hard reserve.
	start(fmt.Sprint(uint64(1) << 62))
	connection = openDDLWire(t, ctx, address)
	defer connection.Close()
	refused := func(sql string) {
		t.Helper()
		result := diskReserveQuery(t, connection, sql)
		if result.code != "53100" {
			t.Fatalf("%s at the disk hard reserve: %+v, want SQLSTATE 53100", sql, result)
		}
	}
	// The control: user writes are refused at this tier.
	refused("INSERT INTO kept (id,v) VALUES ('c','z')")
	refused("CREATE TABLE refused (id TEXT PRIMARY KEY)")
	refused("CREATE INDEX kept_id_v ON kept (id, v)")
	refused("ALTER TABLE kept ADD COLUMN extra TEXT DEFAULT 'filled'")
	refused("ALTER TABLE dropped RENAME COLUMN v TO renamed")
	// Reads still work, and nothing above changed the schema.
	result := diskReserveQuery(t, connection, "SELECT id,v FROM kept ORDER BY id")
	if result.code != "" || len(result.rows) != 2 || len(result.rows[0]) != 2 {
		t.Fatalf("read at the disk hard reserve: %+v", result)
	}
	// Space-freeing DDL is admitted so an operator can recover.
	exec(connection, "DROP TABLE dropped", "DROP TABLE")
	exec(connection, "DROP INDEX kept_v", "DROP INDEX")
	exec(connection, "TRUNCATE truncated", "TRUNCATE TABLE")
	result = diskReserveQuery(t, connection, "SELECT COUNT(*) FROM truncated")
	if result.code != "" || len(result.rows) != 1 || result.rows[0][0] != "0" {
		t.Fatalf("truncated table: %+v", result)
	}
	// A table whose index was dropped, or whose shard was truncated, leaves
	// the catalog's lineage above every live descriptor; dropping it must
	// still certify.
	exec(connection, "DROP TABLE kept", "DROP TABLE")
	exec(connection, "DROP TABLE truncated", "DROP TABLE")
}

// diskReserveQuery retries only the leader-discovery errors a fresh restart
// can return before every group has elected.
func diskReserveQuery(t *testing.T, connection net.Conn, sql string) ddlWireResult {
	t.Helper()
	started := time.Now()
	deadline := started.Add(20 * time.Second)
	for {
		result := ddlWireQuery(t, connection, sql, false)
		if result.code != "XX000" || !strings.Contains(result.message, "leader") || time.Now().After(deadline) {
			t.Logf("%s: %s %s in %s", sql, result.code, result.tag, time.Since(started).Round(time.Millisecond))
			return result
		}
		time.Sleep(50 * time.Millisecond)
	}
}
