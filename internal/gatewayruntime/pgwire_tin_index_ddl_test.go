package gatewayruntime

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/loopbackport"
	"github.com/thesyncim/vibedb/internal/rf3testfixture"
)

// TestPostgreSQLDevTinIndexDDLAcrossRestart pins that CREATE INDEX ... USING
// tin builds online on an RF3 development cluster, that a text search is
// answered from it (a ==> predicate requires a tin index over its path), and
// that the index and its postings survive a supervisor restart.
func TestPostgreSQLDevTinIndexDDLAcrossRestart(t *testing.T) {
	root, err := os.MkdirTemp("/tmp", "vdb-tin-")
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
	args := []string{"cluster", "dev", "--root", filepath.Join(root, "state"), "--pg-listen", address, "--diagnostics-on-exit"}
	stopCluster := func(process *rf3testfixture.ExternalProcess) error {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer stopCancel()
		return process.Stop(stopCtx)
	}
	start := func() *rf3testfixture.ExternalProcess {
		process := &rf3testfixture.ExternalProcess{Binary: vibedbBinary, Args: args}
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
	process := start()
	conn := openDDLWire(t, ctx, address)
	defer conn.Close()
	exec := func(sql string) {
		t.Helper()
		var res ddlWireResult
		for deadline := time.Now().Add(15 * time.Second); ; {
			res = ddlWireQuery(t, conn, sql, false)
			if !retryablePostRestartDDLLeaderResult(res) || time.Now().After(deadline) {
				break
			}
			time.Sleep(25 * time.Millisecond)
		}
		if res.code != "" {
			t.Fatalf("%s: code=%s %s", sql, res.code, res.message)
		}
	}
	search := func(term, want string) {
		t.Helper()
		sql := fmt.Sprintf(`SELECT id FROM stations WHERE guide ==> '%s' ORDER BY id`, term)
		res := ddlWireQuery(t, conn, sql, false)
		if res.code != "" {
			t.Fatalf("%s: code=%s %s", sql, res.code, res.message)
		}
		ids := make([]string, len(res.rows))
		for i, row := range res.rows {
			ids[i] = row[0]
		}
		if got := strings.Join(ids, ","); got != want {
			t.Fatalf("%s ids = %q, want %q", sql, got, want)
		}
	}
	exec(`CREATE TABLE stations (id INTEGER PRIMARY KEY, guide TEXT NOT NULL)`)
	for i, guide := range []string{"quiet harbor lighthouse", "mountain pass weather", "harbor ferry schedule"} {
		exec(fmt.Sprintf(`INSERT INTO stations (id, guide) VALUES (%d, '%s')`, i+1, guide))
	}
	if res := ddlWireQuery(t, conn, `SELECT id FROM stations WHERE guide ==> 'harbor'`, false); res.code == "" {
		t.Fatalf("text search without a tin index was answered: %+v", res)
	}
	exec(`CREATE INDEX stations_guide ON stations(guide) USING tin`)
	exec(`INSERT INTO stations (id, guide) VALUES (4, 'harbor seal colony')`)
	// Rows written before the build and after it are both indexed.
	search("harbor", "1,3,4")
	search("weather", "2")
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	if err := stopCluster(process); err != nil {
		t.Fatalf("cluster shutdown before restart: %v\n%s", err, process.Diagnostics())
	}
	start()
	conn = openDDLWire(t, ctx, address)
	defer conn.Close()
	exec(`UPDATE stations SET guide = 'mountain harbor pass' WHERE id = 2`)
	exec(`DELETE FROM stations WHERE id = 1`)
	search("harbor", "2,3,4")
	search("weather", "")
}
