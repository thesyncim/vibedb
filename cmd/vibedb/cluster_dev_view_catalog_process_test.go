//go:build !norepl

package main

import (
	"fmt"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"
)

// Views and ANALYZE statistics are cluster catalog objects: a view created
// on one gateway is queryable on every other gateway at once, DROP VIEW is
// cluster-wide, both survive a restart, and no gateway keeps a view or
// statistics file.
func TestClusterDevViewsAndStatisticsAreCatalogObjects(t *testing.T) {
	if testing.Short() {
		t.Skip("builds the vibedb binaries and runs a three-node development cluster")
	}
	start, addrs, root := newDevCatalogCluster(t, "vdbview")
	query := func(t *testing.T, gateway int, sql string) ([][]string, error) {
		t.Helper()
		conn := dialDevPG(t, addrs[gateway])
		defer conn.close()
		return conn.query(sql)
	}
	run := func(t *testing.T, gateway int, statements ...string) {
		t.Helper()
		for _, sql := range statements {
			if _, err := query(t, gateway, sql); err != nil {
				t.Fatalf("gateway %d: %s: %v", gateway+1, sql, err)
			}
		}
	}
	wantView := func(t *testing.T, gateway int) {
		t.Helper()
		rows, err := query(t, gateway, `SELECT id FROM big WHERE id IN ('b', 'c') ORDER BY id`)
		if err != nil || fmt.Sprint(rows) != `[["b"] ["c"]]` {
			t.Fatalf("gateway %d SELECT from view: rows %v, err %v", gateway+1, rows, err)
		}
	}
	sidecars := func(t *testing.T) []string {
		t.Helper()
		var found []string
		_ = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if err == nil && !d.IsDir() && (strings.HasSuffix(path, ".views") || strings.HasSuffix(path, ".stats")) {
				found = append(found, path)
			}
			return nil
		})
		return found
	}

	supervisor := start()
	run(t, 0,
		`CREATE TABLE t (id TEXT PRIMARY KEY, n INTEGER)`,
		`INSERT INTO t (id, n) VALUES ('a', 1)`,
		`INSERT INTO t (id, n) VALUES ('b', 2)`,
		`INSERT INTO t (id, n) VALUES ('c', 3)`,
		`CREATE VIEW big AS SELECT id FROM t WHERE n > 1`,
		`ANALYZE t`,
		// A later table step republishes the catalog head and keeps them.
		`CREATE TABLE later (id TEXT PRIMARY KEY)`,
	)
	// The first statement on each other gateway names a view it has not
	// seen: a catalog miss, refreshed before it is refused.
	for gateway := range addrs {
		wantView(t, gateway)
	}
	if _, err := query(t, 1, `CREATE VIEW big AS SELECT id FROM t`); err == nil || !strings.HasPrefix(err.Error(), "42P07:") {
		t.Fatalf("CREATE VIEW big on gateway 2: %v, want SQLSTATE 42P07", err)
	}
	run(t, 2, `CREATE VIEW small AS SELECT id FROM t WHERE n = 1`)
	rows, err := query(t, 0, `SELECT id FROM small`)
	if err != nil || fmt.Sprint(rows) != `[["a"]]` {
		t.Fatalf("gateway 1 SELECT from a view created on gateway 3: rows %v, err %v", rows, err)
	}
	// A table cannot take a view's name, whichever gateway asks.
	if _, err := query(t, 1, `CREATE TABLE small (id TEXT PRIMARY KEY)`); err == nil || !strings.HasPrefix(err.Error(), "42P07:") {
		t.Fatalf("CREATE TABLE small on gateway 2: %v, want SQLSTATE 42P07", err)
	}
	// A materialized view created on one gateway is read and refreshed on
	// the others.
	run(t, 0, `CREATE MATERIALIZED VIEW totals AS SELECT COUNT(*) AS c FROM t`)
	rows, err = query(t, 1, `SELECT c FROM totals`)
	if err != nil || fmt.Sprint(rows) != `[[3]]` {
		t.Fatalf("gateway 2 SELECT from a materialized view created on gateway 1: rows %v, err %v", rows, err)
	}
	run(t, 2, `INSERT INTO t (id, n) VALUES ('d', 4)`, `REFRESH MATERIALIZED VIEW totals`)
	rows, err = query(t, 0, `SELECT c FROM totals`)
	if err != nil || fmt.Sprint(rows) != `[[4]]` {
		t.Fatalf("gateway 1 SELECT after REFRESH on gateway 3: rows %v, err %v", rows, err)
	}
	run(t, 1, `DROP VIEW small`)
	if _, err := query(t, 2, `DROP VIEW small`); err == nil || !strings.HasPrefix(err.Error(), "42P01:") {
		t.Fatalf("DROP VIEW small again on gateway 3: %v, want SQLSTATE 42P01", err)
	}
	supervisor.stop(t)

	if files := sidecars(t); len(files) != 0 {
		t.Fatalf("cluster gateways keep view or statistics files %v; the replicated catalog is the only authority", files)
	}
	supervisor = start()
	defer supervisor.stop(t)
	for gateway := range addrs {
		wantView(t, gateway)
	}
	if _, err := query(t, 0, `SELECT id FROM small`); err == nil || !strings.HasPrefix(err.Error(), "42P01:") {
		t.Fatalf("dropped view after restart: %v, want SQLSTATE 42P01", err)
	}
	rows, err = query(t, 2, `SELECT c FROM totals`)
	if err != nil || fmt.Sprint(rows) != `[[4]]` {
		t.Fatalf("materialized view after restart: rows %v, err %v", rows, err)
	}
}
