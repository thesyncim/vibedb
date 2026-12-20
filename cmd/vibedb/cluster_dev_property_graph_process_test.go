package main

import (
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestClusterDevPropertyGraphStateIsSharedAndPersistent verifies that
// persistent CREATE PROPERTY GRAPH and DROP PROPERTY GRAPH are replicated
// cluster catalog state: visible across all gateways (simple and extended
// protocol), reflected in pg_class (relkind = 'g'), durable across full
// cluster restart, and enforced on DROP TABLE.
func TestClusterDevPropertyGraphStateIsSharedAndPersistent(t *testing.T) {
	if testing.Short() {
		t.Skip("builds the vibedb binaries and runs a three-node development cluster")
	}
	goTool, err := exec.LookPath("go")
	if err != nil {
		t.Skip("go tool not on PATH")
	}
	bin := t.TempDir()
	for _, target := range []struct{ out, pkg string }{
		{"vibedb", "."},
		{"vibedb-shard", "../vibedb-shard"},
	} {
		build := exec.Command(goTool, "build", "-o", filepath.Join(bin, target.out), target.pkg)
		if out, err := build.CombinedOutput(); err != nil {
			t.Fatalf("go build %s: %v\n%s", target.pkg, err, out)
		}
	}
	root, err := os.MkdirTemp("/tmp", "vdbpg")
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
			"--node-disk-soft-pressure-pct", "0", "--node-disk-hard-reserve-pct", "0", "--node-disk-min-free-bytes", "0")
	}
	const distSQL = `SELECT graph_distance('rail', 10, 30)`
	const pathSQL = `SELECT graph_path('rail', 10, 30)`
	checkAll := func(t *testing.T, label string) {
		t.Helper()
		for i := range addrs {
			conn := dialDevPG(t, addrs[i])
			rows, err := conn.query(distSQL)
			if err != nil || fmt.Sprint(rows) != "[[2]]" {
				t.Errorf("%s gateway %d simple distance: rows=%v err=%v", label, i+1, rows, err)
			}
			rows, err = conn.extendedQuery(distSQL)
			if err != nil || fmt.Sprint(rows) != "[[2]]" {
				t.Errorf("%s gateway %d extended distance: rows=%v err=%v", label, i+1, rows, err)
			}
			rows, err = conn.query(pathSQL)
			if err != nil || fmt.Sprint(rows) != "[[[10,20,30]]]" {
				t.Errorf("%s gateway %d path: rows=%v err=%v", label, i+1, rows, err)
			}
			rows, err = conn.query(`SELECT relkind FROM pg_catalog.pg_class WHERE relname = 'rail'`)
			if err != nil || fmt.Sprint(rows) != "[[g]]" {
				t.Errorf("%s gateway %d pg_class: rows=%v err=%v", label, i+1, rows, err)
			}
			conn.close()
		}
	}

	supervisor := start()
	first := dialDevPG(t, addrs[0])
	for _, sql := range []string{
		`CREATE TABLE cities (id INTEGER PRIMARY KEY, name TEXT NOT NULL)`,
		`CREATE TABLE services (id INTEGER PRIMARY KEY, origin INTEGER NOT NULL REFERENCES cities(id), destination INTEGER NOT NULL REFERENCES cities(id))`,
		`CREATE INDEX outgoing ON services(origin)`,
		`INSERT INTO cities (id, name) VALUES (10, 'Porto'), (20, 'Coimbra'), (30, 'Lisbon')`,
		`INSERT INTO services (id, origin, destination) VALUES (1, 10, 20), (2, 20, 30)`,
		`CREATE PROPERTY GRAPH rail VERTEX TABLES (cities) EDGE TABLES (services SOURCE KEY (origin) REFERENCES cities DESTINATION KEY (destination) REFERENCES cities)`,
	} {
		if _, err := first.query(sql); err != nil {
			first.close()
			supervisor.stop(t)
			t.Fatalf("%s: %v", sql, err)
		}
	}
	first.close()

	checkAll(t, "before restart")

	// Restart the entire 3-node cluster and verify persistence on all gateways.
	supervisor.stop(t)
	supervisor = start()
	defer supervisor.stop(t)

	checkAll(t, "after restart")

	// DROP TABLE cities is refused while rail depends on it, and wrong-object-type
	// refusals return SQLSTATE 42809.
	g2 := dialDevPG(t, addrs[1])
	defer g2.close()
	if _, err := g2.query(`DROP TABLE cities`); err == nil || !strings.HasPrefix(err.Error(), "2BP01:") {
		t.Fatalf("DROP TABLE cities with dependent graph: err=%v, want SQLSTATE 2BP01", err)
	}
	if _, err := g2.query(`DROP TABLE rail`); err == nil || !strings.HasPrefix(err.Error(), "42809:") {
		t.Fatalf("DROP TABLE rail: err=%v, want SQLSTATE 42809", err)
	}
	if _, err := g2.query(`DROP PROPERTY GRAPH cities`); err == nil || !strings.HasPrefix(err.Error(), "42809:") {
		t.Fatalf("DROP PROPERTY GRAPH cities: err=%v, want SQLSTATE 42809", err)
	}

	// TEMP graph shadows persistent rail in this session; DROP removes TEMP first.
	if _, err := g2.query(`CREATE TEMP PROPERTY GRAPH rail VERTEX TABLES (cities) EDGE TABLES (services WHERE origin = 999 SOURCE KEY (origin) REFERENCES cities DESTINATION KEY (destination) REFERENCES cities)`); err != nil {
		t.Fatalf("CREATE TEMP PROPERTY GRAPH rail: %v", err)
	}
	if rows, err := g2.query(distSQL); err != nil || (fmt.Sprint(rows) != "[[NULL]]" && fmt.Sprint(rows) != "[[<nil>]]" && fmt.Sprint(rows) != "[[]]") {
		t.Fatalf("shadowed temp rail distance: rows=%v err=%v", rows, err)
	}
	if _, err := g2.query(`DROP PROPERTY GRAPH rail`); err != nil {
		t.Fatalf("DROP TEMP PROPERTY GRAPH rail: %v", err)
	}
	if rows, err := g2.query(distSQL); err != nil || fmt.Sprint(rows) != "[[2]]" {
		t.Fatalf("uncovered persistent rail distance: rows=%v err=%v, want [[2]]", rows, err)
	}

	// DROP PROPERTY GRAPH on gateway 2 propagates to all gateways.
	if _, err := g2.query(`DROP PROPERTY GRAPH rail`); err != nil {
		t.Fatalf("DROP PROPERTY GRAPH rail: %v", err)
	}
	// The dropping gateway (gateway 2) observes the new generation before DROP returns;
	// the others observe it through their catalog refresh.
	for i := range addrs {
		conn := dialDevPG(t, addrs[i])
		deadline := time.Now().Add(30 * time.Second)
		for {
			_, err := conn.query(distSQL)
			if err != nil {
				break
			}
			if i == 1 || time.Now().After(deadline) {
				t.Errorf("gateway %d still resolved dropped graph rail", i+1)
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		conn.close()
	}

	// Recreate and verify DROP TABLE ... CASCADE removes dependent persistent graph.
	if _, err := g2.query(`CREATE PROPERTY GRAPH rail2 VERTEX TABLES (cities) EDGE TABLES (services SOURCE KEY (origin) REFERENCES cities DESTINATION KEY (destination) REFERENCES cities)`); err != nil {
		t.Fatalf("CREATE PROPERTY GRAPH rail2: %v", err)
	}
	if _, err := g2.query(`DROP TABLE services CASCADE`); err != nil {
		t.Fatalf("DROP TABLE services CASCADE: %v", err)
	}
	if _, err := g2.query(`DROP PROPERTY GRAPH rail2`); err == nil || !strings.HasPrefix(err.Error(), "42704:") {
		t.Fatalf("rail2 survived DROP TABLE services CASCADE: err=%v, want SQLSTATE 42704", err)
	}
}
