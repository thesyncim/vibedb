//go:build linux || darwin

package gatewayruntime

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/loopbackport"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/rf3testfixture"
)

// TestSchemaChangeSurvivesLeaderChangeAndRollingRestart freezes one physical
// node of a development cluster as soon as a member records that it is about to
// propose an ALTER TABLE. When that node led the table's group, the new
// leader's empty entry takes the log position the record expected and the
// change commits later. It then restarts every replica, one at a time: each
// must find the change where it committed.
func TestSchemaChangeSurvivesLeaderChangeAndRollingRestart(t *testing.T) {
	root, err := os.MkdirTemp("/tmp", "vdb-slc-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	vibedbBinary, shardBinary := buildDevClusterBinaries(t, root)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	address, err := loopbackport.Reserve()
	if err != nil {
		t.Fatal(err)
	}
	state := filepath.Join(root, "state")
	start := func(process *rf3testfixture.ExternalProcess, marker string) {
		t.Helper()
		if err := process.Start(); err != nil {
			t.Fatal(err)
		}
		if err := process.WaitReady(ctx, marker); err != nil {
			t.Fatalf("startup: %v\n%s", err, process.Diagnostics())
		}
	}
	stop := func(process *rf3testfixture.ExternalProcess) {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer stopCancel()
		if err := process.Stop(stopCtx); err != nil {
			t.Errorf("stop: %v\n%s", err, process.Diagnostics())
		}
	}
	cluster := &rf3testfixture.ExternalProcess{Binary: vibedbBinary,
		Args: []string{"cluster", "dev", "--root", state, "--pg-listen", address, "--shard-binary", shardBinary}}
	t.Cleanup(func() { stop(cluster) })
	start(cluster, "VibeDB development RF3 physical cluster ready:")
	nodes := schemaLeaderChangeNodes(t, cluster.PID(), shardBinary)

	conn := openDDLWire(t, ctx, address)
	exec := func(sql string) ddlWireResult {
		t.Helper()
		for deadline := time.Now().Add(time.Minute); ; time.Sleep(100 * time.Millisecond) {
			result, err := ddlWireQueryResult(conn, sql, false)
			if err == nil && result.code == "" {
				return result
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s: %+v %v", sql, result, err)
			}
			if err != nil {
				_ = conn.Close()
				conn = openDDLWire(t, ctx, address)
			}
		}
	}
	defer func() { _ = conn.Close() }()
	exec(`CREATE TABLE moved (id INTEGER PRIMARY KEY)`)
	exec(`INSERT INTO moved (id) VALUES (0)`)

	columns := 0
	for moved := false; !moved; columns++ {
		// Only every third try freezes the leader, and it must do so between the
		// member's record and its proposal.
		if columns == 48 {
			t.Fatal("no leader change moved a schema change in the log")
		}
		watch := watchSchemaActivations(t, state)
		done := make(chan struct{})
		frozen := nodes[columns%len(nodes)].pid
		go func() {
			defer close(done)
			if !watch.waitRecorded(ctx) {
				return
			}
			if err := syscall.Kill(frozen, syscall.SIGSTOP); err != nil {
				t.Errorf("freeze: %v", err)
				return
			}
			watch.observe(ctx, 5*time.Second)
			if err := syscall.Kill(frozen, syscall.SIGCONT); err != nil {
				t.Errorf("resume: %v", err)
			}
		}()
		exec(fmt.Sprintf(`ALTER TABLE moved ADD COLUMN IF NOT EXISTS c%d INTEGER DEFAULT %d`, columns, columns+100))
		<-done
		if t.Failed() {
			t.FailNow()
		}
		// Every member binds its own record; the frozen one does so last.
		moved = watch.observe(ctx, 5*time.Second)
		if watch.unreadable != nil {
			t.Fatalf("read activation record: %v", watch.unreadable)
		}
		exec(fmt.Sprintf(`INSERT INTO moved (id) VALUES (%d)`, columns+1))
	}
	t.Logf("a schema change moved after %d ALTER statements", columns)
	verify := func(when string) {
		t.Helper()
		result := exec(`SELECT * FROM moved ORDER BY id`)
		if len(result.rows) != columns+1 {
			t.Fatalf("%s: %d rows, want %d: %v", when, len(result.rows), columns+1, result.rows)
		}
		for id, row := range result.rows {
			if len(row) != columns+1 || row[0] != strconv.Itoa(id) {
				t.Fatalf("%s: row %d = %v", when, id, row)
			}
			for column, value := range row[1:] {
				if value != strconv.Itoa(column+100) {
					t.Fatalf("%s: row %d = %v", when, id, row)
				}
			}
		}
	}
	verify("before restart")

	// The development supervisor stops with any of its nodes, so run the same
	// node commands without it.
	_ = conn.Close()
	stop(cluster)
	if t.Failed() {
		t.FailNow()
	}
	replicas := make([]*rf3testfixture.ExternalProcess, len(nodes))
	for i, node := range nodes {
		replicas[i] = &rf3testfixture.ExternalProcess{Binary: shardBinary, Args: node.args}
		if err := replicas[i].Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { stop(replicas[i]) })
	}
	for i, replica := range replicas {
		if err := replica.WaitReady(ctx, "vibedb-shard RF3 ready"); err != nil {
			t.Fatalf("replica %d after a full stop: %v\n%s", i+1, err, replica.Diagnostics())
		}
	}
	conn = openDDLWire(t, ctx, address)
	verify("after a full stop")
	for i, replica := range replicas {
		stop(replica)
		if err := replica.Start(); err != nil {
			t.Fatal(err)
		}
		if err := replica.WaitReady(ctx, "vibedb-shard RF3 ready"); err != nil {
			t.Fatalf("replica %d restart: %v\n%s", i+1, err, replica.Diagnostics())
		}
		// The replica that serves PostgreSQL drops the connection.
		_ = conn.Close()
		conn = openDDLWire(t, ctx, address)
		verify(fmt.Sprintf("after replica %d restarted", i+1))
	}
}

type schemaLeaderChangeNode struct {
	pid  int
	args []string
}

// schemaLeaderChangeNodes lists the node processes a development supervisor
// started, with their arguments.
func schemaLeaderChangeNodes(t *testing.T, supervisor int, binary string) []schemaLeaderChangeNode {
	t.Helper()
	raw, err := exec.Command("ps", "-A", "-ww", "-o", "pid=,ppid=,command=").Output()
	if err != nil {
		t.Fatal(err)
	}
	var nodes []schemaLeaderChangeNode
	for line := range strings.Lines(string(raw)) {
		fields := strings.Fields(line)
		if len(fields) < 4 || fields[1] != strconv.Itoa(supervisor) || fields[2] != binary || fields[3] != "serve-node" {
			continue
		}
		pid, err := strconv.Atoi(fields[0])
		if err != nil {
			t.Fatal(err)
		}
		nodes = append(nodes, schemaLeaderChangeNode{pid: pid, args: fields[3:]})
	}
	if len(nodes) != 3 {
		t.Fatalf("found %d node processes, want 3:\n%s", len(nodes), raw)
	}
	return nodes
}

// schemaActivationWatch follows the activation records of one schema change.
type schemaActivationWatch struct {
	root  string
	first map[string][]byte // the first record of this change, by path
	prior map[string][]byte // the record each member held before it
	moved bool
	// unreadable is the last record that did not parse; the test must not
	// mistake it for a change that stayed in place.
	unreadable error
}

func watchSchemaActivations(t *testing.T, root string) *schemaActivationWatch {
	t.Helper()
	watch := &schemaActivationWatch{root: root, first: map[string][]byte{}}
	watch.prior = watch.read()
	return watch
}

func (watch *schemaActivationWatch) read() map[string][]byte {
	records := map[string][]byte{}
	_ = filepath.WalkDir(watch.root, func(path string, entry fs.DirEntry, err error) error {
		if err == nil && entry.Name() == ".schema-activation" {
			if raw, err := os.ReadFile(path); err == nil && len(raw) > 56+sha256.Size {
				records[path] = raw
			}
		}
		return nil
	})
	return records
}

func (watch *schemaActivationWatch) poll() {
	for path, raw := range watch.read() {
		if first, found := watch.first[path]; found {
			// Bytes 16 to 48 name the target schema, 48 to 56 the entry its
			// change committed at, and the change follows. An election between
			// the cut the target was built from and that entry moves it.
			committed := binary.LittleEndian.Uint64(raw[48:56])
			if committed == 0 || !bytes.Equal(first[16:48], raw[16:48]) {
				continue
			}
			change, err := replicatedstate.OpenSchemaTransition(raw[56 : len(raw)-sha256.Size])
			if err != nil {
				watch.unreadable = err
			} else if committed > change.SourceApplied+1 {
				watch.moved = true
			}
		} else if prior := watch.prior[path]; prior == nil || !bytes.Equal(prior[16:48], raw[16:48]) {
			watch.first[path] = raw
		}
	}
}

func (watch *schemaActivationWatch) waitRecorded(ctx context.Context) bool {
	for deadline := time.Now().Add(time.Minute); ctx.Err() == nil && time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		if watch.poll(); len(watch.first) != 0 {
			return true
		}
	}
	return false
}

func (watch *schemaActivationWatch) observe(ctx context.Context, period time.Duration) bool {
	for deadline := time.Now().Add(period); ctx.Err() == nil && time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		watch.poll()
	}
	return watch.moved
}
