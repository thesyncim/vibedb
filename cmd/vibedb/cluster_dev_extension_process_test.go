package main

import (
	"encoding/binary"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// CREATE EXTENSION is cluster catalog state: once one gateway runs it, a
// distance over a cluster table works on every gateway, in autocommit
// (simple and extended protocol) and inside BEGIN, and it survives a full
// cluster restart. DROP EXTENSION is just as cluster-wide.
func TestClusterDevExtensionStateIsSharedAndPersistent(t *testing.T) {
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
		{"vibedb-shard-real", "../vibedb-shard"},
	} {
		build := exec.Command(goTool, "build", "-o", filepath.Join(bin, target.out), target.pkg)
		if out, err := build.CombinedOutput(); err != nil {
			t.Fatalf("go build %s: %v\n%s", target.pkg, err, out)
		}
	}
	// The test writes a few rows; keep the nodes' disk hard reserve from
	// refusing them on a nearly full development volume.
	wrapper := "#!/bin/sh\nif [ \"$1\" = serve-node ]; then exec '" + filepath.Join(bin, "vibedb-shard-real") +
		"' \"$@\" -disk-hard-reserve-pct 0 -disk-min-free-bytes 0; fi\n" +
		"exec '" + filepath.Join(bin, "vibedb-shard-real") + "' \"$@\"\n"
	if err := os.WriteFile(filepath.Join(bin, "vibedb-shard"), []byte(wrapper), 0o700); err != nil {
		t.Fatal(err)
	}
	root, err := os.MkdirTemp("/tmp", "vdbext")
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
	const distance = `SELECT id, vibe <-> '[1,0,0]' AS d FROM v2 ORDER BY d`
	// Text arrives JSON-quoted: the endpoint's default JSON result type.
	want := [][]string{{`"a"`, "0"}, {`"b"`, "1"}}
	check := func(t *testing.T, label string, rows [][]string, err error) {
		t.Helper()
		if err != nil || fmt.Sprint(rows) != fmt.Sprint(want) {
			t.Errorf("%s: rows %v, err %v; want %v", label, rows, err, want)
		}
	}
	allPaths := func(t *testing.T, gateway int) {
		t.Helper()
		conn := dialDevPG(t, addrs[gateway])
		defer conn.close()
		rows, err := conn.query(distance)
		check(t, fmt.Sprintf("gateway %d autocommit simple query", gateway+1), rows, err)
		rows, err = conn.extendedQuery(distance)
		check(t, fmt.Sprintf("gateway %d autocommit extended query", gateway+1), rows, err)
		rows, err = conn.query(`SELECT id, vibe <-> '[1,0,0]' FROM v2 WHERE id = 'b'`)
		if err != nil || fmt.Sprint(rows) != `[["b" 1]]` {
			t.Errorf("gateway %d primary-key read: rows %v, err %v", gateway+1, rows, err)
		}
		rows, err = conn.query(`SELECT extname FROM pg_extension WHERE extname = 'vector'`)
		if err != nil || fmt.Sprint(rows) != "[[vector]]" {
			t.Errorf("gateway %d pg_extension: rows %v, err %v", gateway+1, rows, err)
		}
		if _, err := conn.query(`BEGIN`); err != nil {
			t.Fatal(err)
		}
		rows, err = conn.query(distance)
		check(t, fmt.Sprintf("gateway %d inside BEGIN", gateway+1), rows, err)
		if _, err := conn.query(`COMMIT`); err != nil {
			t.Fatal(err)
		}
	}

	supervisor := start()
	first := dialDevPG(t, addrs[0])
	for _, sql := range []string{
		`CREATE TABLE v2 (id TEXT PRIMARY KEY, vibe VECTOR(3))`,
		`INSERT INTO v2 (id, vibe) VALUES ('a', '[1,0,0]')`,
		`INSERT INTO v2 (id, vibe) VALUES ('b', '[1,1,0]')`,
	} {
		if _, err := first.query(sql); err != nil {
			supervisor.stop(t)
			t.Fatalf("%s: %v", sql, err)
		}
	}
	if _, err := first.query(distance); err == nil || !strings.HasPrefix(err.Error(), "42883:") {
		t.Fatalf("distance before CREATE EXTENSION: %v, want SQLSTATE 42883", err)
	}
	if _, err := first.query(`DROP EXTENSION vector`); err == nil || !strings.HasPrefix(err.Error(), "42704:") {
		t.Fatalf("DROP EXTENSION of a missing extension: %v, want SQLSTATE 42704", err)
	}
	if _, err := first.query(`DROP EXTENSION IF EXISTS vector`); err != nil {
		t.Fatalf("DROP EXTENSION IF EXISTS: %v", err)
	}
	if _, err := first.query(`CREATE EXTENSION no_such_extension`); err == nil || !strings.HasPrefix(err.Error(), "0A000:") {
		t.Fatalf("CREATE EXTENSION of an unknown extension: %v, want SQLSTATE 0A000", err)
	}
	if _, err := first.query(`CREATE EXTENSION vector`); err != nil {
		t.Fatal(err)
	}
	if _, err := first.query(`CREATE EXTENSION vector`); err == nil || !strings.HasPrefix(err.Error(), "42710:") {
		t.Fatalf("second CREATE EXTENSION: %v, want SQLSTATE 42710", err)
	}
	if _, err := first.query(`CREATE EXTENSION IF NOT EXISTS vector`); err != nil {
		t.Fatalf("CREATE EXTENSION IF NOT EXISTS: %v", err)
	}
	// A later catalog change (a table step) keeps the extension.
	if _, err := first.query(`CREATE TABLE later (id TEXT PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	first.close()
	for gateway := range addrs {
		allPaths(t, gateway)
	}
	// The other gateways learn the extension from the catalog: a second
	// gateway also sees the duplicate.
	second := dialDevPG(t, addrs[1])
	if _, err := second.query(`CREATE EXTENSION vector`); err == nil || !strings.HasPrefix(err.Error(), "42710:") {
		t.Fatalf("CREATE EXTENSION on gateway 2: %v, want SQLSTATE 42710", err)
	}
	second.close()
	supervisor.stop(t)

	supervisor = start()
	defer supervisor.stop(t)
	for gateway := range addrs {
		allPaths(t, gateway)
	}
	third := dialDevPG(t, addrs[2])
	if _, err := third.query(`DROP EXTENSION vector`); err != nil {
		t.Fatal(err)
	}
	third.close()
	// The dropping gateway observes the new generation before DROP returns;
	// the others observe it through their catalog refresh.
	for gateway := range addrs {
		conn := dialDevPG(t, addrs[gateway])
		deadline := time.Now().Add(30 * time.Second)
		for {
			_, err := conn.query(distance)
			if err != nil && strings.HasPrefix(err.Error(), "42883:") {
				t.Logf("gateway %d refuses the distance %v after DROP EXTENSION", gateway+1, time.Since(deadline.Add(-30*time.Second)))
				break
			}
			if gateway == 2 || time.Now().After(deadline) {
				t.Fatalf("gateway %d distance after DROP EXTENSION: %v, want SQLSTATE 42883", gateway+1, err)
			}
			time.Sleep(100 * time.Millisecond)
		}
		conn.close()
	}
}

// extendedQuery runs sql through the extended query protocol: Parse, Bind,
// Describe, Execute, Sync, as drivers that prepare statements do.
func (c *devPGConn) extendedQuery(sql string) ([][]string, error) {
	var out []byte
	frame := func(typ byte, body []byte) {
		out = append(out, typ)
		out = binary.BigEndian.AppendUint32(out, uint32(len(body)+4))
		out = append(out, body...)
	}
	parse := append(append([]byte{0}, sql...), 0) // unnamed statement
	parse = binary.BigEndian.AppendUint16(parse, 0)
	frame('P', parse)
	bind := []byte{0, 0} // unnamed portal, unnamed statement
	bind = binary.BigEndian.AppendUint16(bind, 0)
	bind = binary.BigEndian.AppendUint16(bind, 0)
	bind = binary.BigEndian.AppendUint16(bind, 0)
	frame('B', bind)
	frame('D', []byte{'P', 0})
	frame('E', []byte{0, 0, 0, 0, 0})
	frame('S', nil)
	_ = c.c.SetDeadline(time.Now().Add(2 * time.Minute))
	if _, err := c.c.Write(out); err != nil {
		return nil, err
	}
	return c.readUntilReady()
}
