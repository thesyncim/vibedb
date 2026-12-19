//go:build darwin || linux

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

// TestPostgreSQLDevClusterGuardedUpdateMatchesNoRow pins the "sell the last
// seat" statement: a keyed UPDATE whose extra predicate is false matches no
// row. It must report UPDATE 0, leave the row unchanged and keep the table
// writable.
func TestPostgreSQLDevClusterGuardedUpdateMatchesNoRow(t *testing.T) {
	root, err := os.MkdirTemp("/tmp", "vdb-guarded-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	vibedbBinary, _ := buildDevClusterBinaries(t, root)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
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
	exec := func(sql, wantTag string) ddlWireResult {
		t.Helper()
		res := ddlWireQuery(t, conn, sql, false)
		if res.code != "" {
			t.Fatalf("%s: code=%s %s", sql, res.code, res.message)
		}
		if wantTag != "" && res.tag != wantTag {
			t.Fatalf("%s: tag %q, want %q", sql, res.tag, wantTag)
		}
		return res
	}
	exec(`CREATE TABLE trains (id INTEGER PRIMARY KEY, seats INTEGER NOT NULL)`, "")
	exec(`INSERT INTO trains (id, seats) VALUES (7, 1), (8, 5)`, "INSERT 0 2")
	exec(`UPDATE trains SET seats = seats - 1 WHERE id = 7 AND seats > 0`, "UPDATE 1")
	exec(`UPDATE trains SET seats = seats - 1 WHERE id = 7 AND seats > 0`, "UPDATE 0")
	res := exec(`UPDATE trains SET seats = seats - 1 WHERE id = 7 AND seats > 0 RETURNING seats`, "UPDATE 0")
	if len(res.rows) != 0 {
		t.Fatalf("RETURNING rows = %v, want none", res.rows)
	}
	exec(`UPDATE trains SET seats = seats - 1 WHERE id = 8 AND seats > 0`, "UPDATE 1")
	res = exec(`SELECT id, seats FROM trains ORDER BY id`, "")
	if len(res.rows) != 2 || res.rows[0][1] != "0" || res.rows[1][1] != "4" {
		t.Fatalf("rows = %v, want [[7 0] [8 4]]", res.rows)
	}
}
