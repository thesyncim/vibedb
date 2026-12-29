//go:build !norepl

package main

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/loopbackport"
)

// A CREATE TABLE whose provisioning fails must leave no durable half-state:
// the next CREATE TABLE succeeds, a restart succeeds, and the failed table
// never materializes. The shard binary is wrapped so that preparing any
// member of table "doomed" fails, as a real preparation error does.
func TestClusterDevFailedCreateTableRollsBackAcrossRestart(t *testing.T) {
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
	wrapper := "#!/bin/sh\ncase \"$3\" in *prepare-table-doomed-*) echo 'injected preparation failure' >&2; exit 79;; esac\n" +
		"if [ \"$1\" = serve-node ]; then exec '" + filepath.Join(bin, "vibedb-shard-real") + "' \"$@\" -disk-hard-reserve-pct 0 -disk-min-free-bytes 0; fi\n" +
		"exec '" + filepath.Join(bin, "vibedb-shard-real") + "' \"$@\"\n"
	if err := os.WriteFile(filepath.Join(bin, "vibedb-shard"), []byte(wrapper), 0o700); err != nil {
		t.Fatal(err)
	}
	// The DDL Unix socket lives under the root, so keep the path short.
	root, err := os.MkdirTemp("/tmp", "vdbddl")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	root = filepath.Join(root, "r")
	pgAddr, err := loopbackport.Reserve()
	if err != nil {
		t.Fatal(err)
	}

	start := func() *devSupervisorProcess {
		return startDevSupervisor(t, filepath.Join(bin, "vibedb"), "cluster", "dev", "--replicas", "3",
			"--physical-nodes", "3", "--root", root, "--pg-listen", pgAddr,
			"--node-disk-soft-pressure-pct", "0", "--node-disk-hard-reserve-pct", "0", "--node-disk-min-free-bytes", "0")
	}
	supervisor := start()
	conn := dialDevPG(t, pgAddr)
	if _, err := conn.query(`CREATE TABLE doomed (id TEXT PRIMARY KEY, n INTEGER)`); err == nil {
		t.Fatal("CREATE TABLE doomed succeeded despite the injected preparation failure")
	}
	// Nothing of the first attempt survives: a retry reaches provisioning
	// again instead of finding the name taken.
	if _, err := conn.query(`CREATE TABLE doomed (id TEXT PRIMARY KEY, n INTEGER)`); err == nil ||
		!strings.Contains(err.Error(), "injected preparation failure") {
		t.Fatalf("retried CREATE TABLE doomed: %v", err)
	}
	if _, err := conn.query(`CREATE TABLE kept (id TEXT PRIMARY KEY, n INTEGER)`); err != nil {
		t.Fatalf("CREATE TABLE after a failed CREATE TABLE: %v", err)
	}
	if _, err := conn.query(`INSERT INTO kept (id, n) VALUES ('a', 1)`); err != nil {
		t.Fatal(err)
	}
	// VECTOR columns provision on RF3 and check their dimension.
	if _, err := conn.query(`CREATE TABLE items (id TEXT PRIMARY KEY, embedding VECTOR(3))`); err != nil {
		t.Fatalf("CREATE TABLE with a VECTOR column: %v", err)
	}
	if _, err := conn.query(`INSERT INTO items (id, embedding) VALUES ('v', '[1, 2.5, 3]')`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.query(`INSERT INTO items (id, embedding) VALUES ('w', '[1,2]')`); err == nil ||
		!strings.HasPrefix(err.Error(), "22000:") {
		t.Fatalf("wrong-length vector: %v, want SQLSTATE 22000", err)
	}
	conn.close()
	supervisor.stop(t)

	supervisor = start()
	defer supervisor.stop(t)
	conn = dialDevPG(t, pgAddr)
	defer conn.close()
	rows, err := conn.query(`SELECT id, n FROM kept`)
	if err != nil || len(rows) != 1 || rows[0][1] != "1" {
		t.Fatalf("kept after restart = %v, %v", rows, err)
	}
	rows, err = conn.query(`SELECT id, embedding FROM items`)
	if err != nil || len(rows) != 1 || rows[0][1] != "[1,2.5,3]" {
		t.Fatalf("items after restart = %v, %v", rows, err)
	}
	if _, err := conn.query(`SELECT id FROM doomed`); err == nil {
		t.Fatal("the failed table materialized after restart")
	}
	if _, err := conn.query(`CREATE TABLE later (id TEXT PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE TABLE after restart: %v", err)
	}
}

type devSupervisorProcess struct {
	cmd     *exec.Cmd
	done    chan struct{}
	waitErr error
	mu      sync.Mutex
	out     bytes.Buffer
}

func (p *devSupervisorProcess) Write(b []byte) (int, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.out.Write(b)
}

func (p *devSupervisorProcess) output() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.out.String()
}

func startDevSupervisor(t *testing.T, binary string, args ...string) *devSupervisorProcess {
	t.Helper()
	p := &devSupervisorProcess{cmd: exec.Command(binary, args...), done: make(chan struct{})}
	p.cmd.Stdout, p.cmd.Stderr = p, p
	if err := p.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() {
		p.waitErr = p.cmd.Wait()
		close(p.done)
	}()
	timer := time.NewTimer(3 * time.Minute)
	defer timer.Stop()
	poll := time.NewTicker(100 * time.Millisecond)
	defer poll.Stop()
	for !strings.Contains(p.output(), "cluster ready") {
		select {
		case <-p.done:
			t.Fatalf("supervisor exited before ready: %v\n%s", p.waitErr, p.output())
		case <-timer.C:
			p.killAndWait()
			t.Fatalf("supervisor not ready\n%s", p.output())
		case <-poll.C:
		}
	}
	return p
}

func (p *devSupervisorProcess) killAndWait() {
	_ = p.cmd.Process.Kill()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	select {
	case <-p.done:
	case <-timer.C:
	}
}

func (p *devSupervisorProcess) stop(t *testing.T) {
	t.Helper()
	select {
	case <-p.done:
		return
	default:
	}
	_ = p.cmd.Process.Signal(syscall.SIGINT)
	timer := time.NewTimer(time.Minute)
	defer timer.Stop()
	select {
	case <-p.done:
		if p.waitErr != nil {
			t.Fatalf("supervisor exit: %v\n%s", p.waitErr, p.output())
		}
	case <-timer.C:
		p.killAndWait()
		t.Fatalf("supervisor did not stop\n%s", p.output())
	}
}

// devPGConn is the smallest PostgreSQL simple-query client the process test
// needs: trust startup, then one statement at a time.
type devPGConn struct {
	c net.Conn
	r *bufio.Reader
}

func dialDevPG(t *testing.T, addr string) *devPGConn {
	t.Helper()
	c, err := net.DialTimeout("tcp", addr, 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	conn := &devPGConn{c: c, r: bufio.NewReader(c)}
	var startup []byte
	startup = binary.BigEndian.AppendUint32(startup, 196608)
	for _, kv := range []string{"user", "local", "database", "vibedb"} {
		startup = append(append(startup, kv...), 0)
	}
	startup = append(startup, 0)
	msg := binary.BigEndian.AppendUint32(nil, uint32(len(startup)+4))
	if _, err := c.Write(append(msg, startup...)); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.readUntilReady(); err != nil {
		t.Fatal(err)
	}
	return conn
}

func (c *devPGConn) close() {
	_, _ = c.c.Write([]byte{'X', 0, 0, 0, 4})
	_ = c.c.Close()
}

func (c *devPGConn) query(sql string) ([][]string, error) {
	msg := []byte{'Q'}
	msg = binary.BigEndian.AppendUint32(msg, uint32(len(sql)+5))
	msg = append(append(msg, sql...), 0)
	_ = c.c.SetDeadline(time.Now().Add(2 * time.Minute))
	if _, err := c.c.Write(msg); err != nil {
		return nil, err
	}
	return c.readUntilReady()
}

func (c *devPGConn) readUntilReady() ([][]string, error) {
	var rows [][]string
	var failure error
	for {
		typ, err := c.r.ReadByte()
		if err != nil {
			return nil, err
		}
		var size uint32
		if err := binary.Read(c.r, binary.BigEndian, &size); err != nil {
			return nil, err
		}
		body := make([]byte, size-4)
		if _, err := io.ReadFull(c.r, body); err != nil {
			return nil, err
		}
		switch typ {
		case 'R':
			if binary.BigEndian.Uint32(body) != 0 {
				return nil, errors.New("server asked for authentication")
			}
		case 'D':
			n := int(binary.BigEndian.Uint16(body))
			row, rest := make([]string, n), body[2:]
			for i := range row {
				length := int32(binary.BigEndian.Uint32(rest))
				rest = rest[4:]
				if length >= 0 {
					row[i], rest = string(rest[:length]), rest[length:]
				}
			}
			rows = append(rows, row)
		case 'E':
			fields := map[byte]string{}
			for len(body) > 1 {
				end := bytes.IndexByte(body[1:], 0) + 1
				fields[body[0]], body = string(body[1:end]), body[end+1:]
			}
			failure = fmt.Errorf("%s: %s", fields['C'], fields['M'])
		case 'Z':
			return rows, failure
		}
	}
}
