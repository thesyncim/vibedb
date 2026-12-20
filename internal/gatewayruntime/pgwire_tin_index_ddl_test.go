//go:build linux || darwin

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

// TestPostgreSQLDevTinSearchComposesWithPrimaryKeyAccess pins that a ==>
// predicate is a residual over whatever rows the primary-key access path
// reads on an RF3 cluster: a point lookup, an IN list and a key range,
// including a key whose text does not match (no rows), a missing key, a
// missing tin index, and rows rewritten just before the search.
func TestPostgreSQLDevTinSearchComposesWithPrimaryKeyAccess(t *testing.T) {
	root, err := os.MkdirTemp("/tmp", "vdb-tinpk-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	vibedbBinary, _ := buildDevClusterBinaries(t, root)
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Minute)
	defer cancel()
	address, err := loopbackport.Reserve()
	if err != nil {
		t.Fatal(err)
	}
	process := &rf3testfixture.ExternalProcess{Binary: vibedbBinary, Args: []string{
		"cluster", "dev", "--root", filepath.Join(root, "state"), "--pg-listen", address, "--diagnostics-on-exit",
	}}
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
	// query runs sql over both wire protocols, three times each so the warm
	// (reused prepared) lanes run as well as the cold ones.
	query := func(sql string) (string, string) {
		t.Helper()
		var first string
		for round := 0; round < 3; round++ {
			for _, extended := range []bool{false, true} {
				res := ddlWireQuery(t, conn, sql, extended)
				got := "ERROR " + res.code + " " + res.message
				if res.code == "" {
					ids := make([]string, len(res.rows))
					for i, row := range res.rows {
						ids[i] = row[0]
					}
					got = strings.Join(ids, ",")
				}
				if round == 0 && !extended {
					first = got
				} else if got != first {
					return first, fmt.Sprintf("round %d extended=%v answered %q", round, extended, got)
				}
			}
		}
		return first, ""
	}
	expect := func(sql, want string) {
		t.Helper()
		if got, unstable := query(sql); got != want || unstable != "" {
			t.Errorf("%s = %q, want %q %s", sql, got, want, unstable)
		}
	}
	exec(`CREATE TABLE lounges (id INTEGER PRIMARY KEY, guide TEXT NOT NULL)`)
	for i, guide := range []string{"airport lounge access", "quiet lounge upstairs", "harbor ferry schedule"} {
		exec(fmt.Sprintf(`INSERT INTO lounges (id, guide) VALUES (%d, '%s')`, i+1, guide))
	}
	// A search still requires a tin index whatever the access path.
	for _, sql := range []string{
		`SELECT id FROM lounges WHERE id = 2 AND guide ==> 'lounge'`,
		`SELECT id FROM lounges WHERE id IN (1, 2) AND guide ==> 'lounge'`,
	} {
		if got, _ := query(sql); !strings.Contains(got, "requires a tin index") {
			t.Errorf("%s without a tin index = %q, want the missing-index error", sql, got)
		}
	}
	exec(`CREATE INDEX lounges_guide ON lounges(guide) USING tin`)
	expect(`SELECT id FROM lounges WHERE guide ==> 'lounge' ORDER BY id`, "1,2")
	expect(`SELECT id FROM lounges WHERE id = 2 AND guide ==> 'lounge'`, "2")
	expect(`SELECT id FROM lounges WHERE id = 3 AND guide ==> 'lounge'`, "")
	expect(`SELECT id FROM lounges WHERE id = 99 AND guide ==> 'lounge'`, "")
	expect(`SELECT id FROM lounges WHERE id = 2 AND guide ==> 'lou*'`, "2")
	expect(`SELECT id FROM lounges WHERE id = 1 AND guide ==> 'airport'`, "1")
	expect(`SELECT id FROM lounges WHERE id IN (1, 2, 3) AND guide ==> 'lounge' ORDER BY id`, "1,2")
	expect(`SELECT id FROM lounges WHERE id IN (3) AND guide ==> 'lounge'`, "")
	expect(`SELECT id FROM lounges WHERE id >= 2 AND id <= 3 AND guide ==> 'lounge' ORDER BY id`, "2")
	expect(`SELECT id FROM lounges WHERE id >= 3 AND id <= 3 AND guide ==> 'lounge'`, "")
	// A row written just before the search is matched by its new text.
	exec(`INSERT INTO lounges (id, guide) VALUES (4, 'rooftop lounge cabanas')`)
	exec(`UPDATE lounges SET guide = 'closed for renovation' WHERE id = 1`)
	expect(`SELECT id FROM lounges WHERE id = 4 AND guide ==> 'cabana*'`, "4")
	expect(`SELECT id FROM lounges WHERE id = 1 AND guide ==> 'airport'`, "")
	expect(`SELECT id FROM lounges WHERE id IN (1, 4) AND guide ==> 'lounge' ORDER BY id`, "4")
}
