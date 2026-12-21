package main

import (
	"fmt"
	"io/fs"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Roles, grants and ALTER ROLE ... SET defaults are cluster catalog state:
// what one gateway creates every other gateway enforces, and it survives
// the loss of every gateway's local state. No gateway keeps a role file.
func TestClusterDevRoleCatalogIsSharedAndSurvivesGatewayLoss(t *testing.T) {
	if testing.Short() {
		t.Skip("builds the vibedb binaries and runs a three-node development cluster")
	}
	start, addrs, root := newDevCatalogCluster(t, "vdbrole")
	run := func(t *testing.T, gateway int, statements ...string) {
		t.Helper()
		conn := dialDevPG(t, addrs[gateway])
		defer conn.close()
		for _, sql := range statements {
			if _, err := conn.query(sql); err != nil {
				t.Fatalf("gateway %d: %s: %v", gateway+1, sql, err)
			}
		}
	}
	// asReader runs sql as role reader on gateway and returns its rows or
	// SQLSTATE-prefixed error.
	asReader := func(t *testing.T, gateway int, sql string) ([][]string, error) {
		t.Helper()
		conn := dialDevPG(t, addrs[gateway])
		defer conn.close()
		if _, err := conn.query(`SET ROLE reader`); err != nil {
			return nil, fmt.Errorf("SET ROLE reader: %w", err)
		}
		return conn.query(sql)
	}
	wantRows := func(t *testing.T, label string, rows [][]string, err error, want string) {
		t.Helper()
		if err != nil || fmt.Sprint(rows) != want {
			t.Fatalf("%s: rows %v, err %v; want %s", label, rows, err, want)
		}
	}
	wantDenied := func(t *testing.T, label string, err error) {
		t.Helper()
		if err == nil || !strings.HasPrefix(err.Error(), "42501:") {
			t.Fatalf("%s: err %v, want SQLSTATE 42501", label, err)
		}
	}
	shared := func(t *testing.T, gateway int) {
		t.Helper()
		conn := dialDevPG(t, addrs[gateway])
		rows, err := conn.query(`SELECT rolname FROM pg_roles WHERE rolname = 'reader'`)
		wantRows(t, fmt.Sprintf("gateway %d pg_roles", gateway+1), rows, err, "[[reader]]")
		rows, err = conn.query(`SELECT setconfig FROM pg_db_role_setting`)
		if err != nil || !strings.Contains(fmt.Sprint(rows), "statement_timeout=7s") {
			t.Fatalf("gateway %d pg_db_role_setting: rows %v, err %v; want statement_timeout=7s", gateway+1, rows, err)
		}
		conn.close()
		rows, err = asReader(t, gateway, `SELECT id FROM t`)
		wantRows(t, fmt.Sprintf("gateway %d SELECT as reader", gateway+1), rows, err, `[["a"]]`)
		_, err = asReader(t, gateway, `SELECT id FROM secret`)
		wantDenied(t, fmt.Sprintf("gateway %d ungranted SELECT as reader", gateway+1), err)
	}
	roleFiles := func(t *testing.T) []string {
		t.Helper()
		var found []string
		_ = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if err == nil && !d.IsDir() && strings.HasSuffix(path, ".rbac") {
				found = append(found, path)
			}
			return nil
		})
		return found
	}

	supervisor := start()
	run(t, 0,
		`CREATE TABLE t (id TEXT PRIMARY KEY)`,
		`CREATE TABLE secret (id TEXT PRIMARY KEY)`,
		`INSERT INTO t (id) VALUES ('a')`,
		`INSERT INTO secret (id) VALUES ('s')`,
		`CREATE ROLE reader`,
		`GRANT SELECT ON t TO reader`,
		`ALTER ROLE reader SET statement_timeout = '7s'`,
		// A later table step republishes the catalog head and keeps roles.
		`CREATE TABLE later (id TEXT PRIMARY KEY)`,
	)
	for gateway := range addrs {
		shared(t, gateway)
	}
	// A duplicate is a duplicate on every gateway.
	conn := dialDevPG(t, addrs[1])
	if _, err := conn.query(`CREATE ROLE reader`); err == nil || !strings.HasPrefix(err.Error(), "42710:") {
		t.Fatalf("CREATE ROLE reader on gateway 2: %v, want SQLSTATE 42710", err)
	}
	conn.close()
	// A grant on gateway 2 is enforced by gateway 3 for its next statement.
	run(t, 1, `GRANT SELECT ON secret TO reader`)
	rows, err := asReader(t, 2, `SELECT id FROM secret`)
	wantRows(t, "gateway 3 SELECT granted on gateway 2", rows, err, `[["s"]]`)
	run(t, 2, `REVOKE SELECT ON secret FROM reader`)
	supervisor.stop(t)

	if files := roleFiles(t); len(files) != 0 {
		t.Fatalf("cluster gateways keep role files %v; the replicated catalog is the only authority", files)
	}
	supervisor = start()
	defer supervisor.stop(t)
	for gateway := range addrs {
		shared(t, gateway)
	}
	// A revocation reaches the other gateways through their catalog refresh.
	run(t, 0, `GRANT SELECT ON secret TO reader`)
	rows, err = asReader(t, 1, `SELECT id FROM secret`)
	wantRows(t, "gateway 2 SELECT granted on gateway 1", rows, err, `[["s"]]`)
	run(t, 2, `REVOKE SELECT ON secret FROM reader`)
	for gateway := range addrs {
		deadline := time.Now().Add(30 * time.Second)
		for {
			_, err := asReader(t, gateway, `SELECT id FROM secret`)
			if err != nil && strings.HasPrefix(err.Error(), "42501:") {
				break
			}
			if gateway == 2 || time.Now().After(deadline) {
				t.Fatalf("gateway %d SELECT after REVOKE: %v, want SQLSTATE 42501", gateway+1, err)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
}

// newDevCatalogCluster builds the binaries and returns a starter for a
// three-gateway development cluster with the nodes' disk reserve off.
func newDevCatalogCluster(t *testing.T, prefix string) (func() *devSupervisorProcess, []string, string) {
	t.Helper()
	goTool, err := exec.LookPath("go")
	if err != nil {
		t.Skip("go tool not on PATH")
	}
	bin := t.TempDir()
	for _, target := range []struct{ out, pkg string }{
		{"vibedb", "."},
		{"vibedb-shard-real", "../vibedb-shard"},
	} {
		build := exec.Command(goTool, "build", "-o", filepath.Join(bin, target.out), target.pkg)
		if out, err := build.CombinedOutput(); err != nil {
			t.Fatalf("go build %s: %v\n%s", target.pkg, err, out)
		}
	}
	wrapper := "#!/bin/sh\nif [ \"$1\" = serve-node ]; then exec '" + filepath.Join(bin, "vibedb-shard-real") +
		"' \"$@\" -disk-hard-reserve-pct 0 -disk-min-free-bytes 0; fi\n" +
		"exec '" + filepath.Join(bin, "vibedb-shard-real") + "' \"$@\"\n"
	if err := os.WriteFile(filepath.Join(bin, "vibedb-shard"), []byte(wrapper), 0o700); err != nil {
		t.Fatal(err)
	}
	root, err := os.MkdirTemp("/tmp", prefix)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	root = filepath.Join(root, "r")
	addrs := make([]string, 3)
	for i := range addrs {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		addrs[i] = listener.Addr().String()
		_ = listener.Close()
	}
	start := func() *devSupervisorProcess {
		return startDevSupervisor(t, filepath.Join(bin, "vibedb"), "cluster", "dev", "--replicas", "3",
			"--physical-nodes", "3", "--root", root, "--pg-listens", strings.Join(addrs, ","),
			"--node-disk-hard-reserve-pct", "0", "--node-disk-min-free-bytes", "0")
	}
	return start, addrs, root
}
