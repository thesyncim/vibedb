//go:build darwin || linux

package gatewayruntime

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/rf3testfixture"
)

// devNodes is a development cluster with a frontend on each of its three
// nodes, whose node processes a test can freeze.
type devNodes struct {
	listens []string
	pids    []int
}

func startDevNodes(t *testing.T, ctx context.Context) *devNodes {
	t.Helper()
	root, err := os.MkdirTemp("/tmp", "vdb-nodes-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	vibedbBinary, _ := buildDevClusterBinaries(t, root)
	reserved, err := rf3testfixture.ReserveLoopbackAddresses(3)
	if err != nil {
		t.Fatal(err)
	}
	nodes := &devNodes{listens: append([]string(nil), reserved.Addresses...)}
	if err := reserved.Close(); err != nil {
		t.Fatal(err)
	}
	process := &rf3testfixture.ExternalProcess{Binary: vibedbBinary, Args: append([]string{
		"cluster", "dev", "--replicas", "3", "--physical-nodes", "3", "--root", filepath.Join(root, "state"),
		"--pg-listens", strings.Join(nodes.listens, ","), "--diagnostics-on-exit",
	}, strings.Fields(os.Getenv("VIBEDB_TEST_CLUSTER_ARGS"))...)}
	if err := process.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		for node := range nodes.pids {
			nodes.signal(t, node, syscall.SIGCONT)
		}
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
	// A node is the child of this test's supervisor that owns the frontend's
	// port, so a signal cannot reach another cluster.
	children, err := exec.Command("pgrep", "-P", strconv.Itoa(process.PID())).Output()
	if err != nil {
		t.Fatalf("list the cluster's processes: %v", err)
	}
	for _, listen := range nodes.listens {
		_, port, _ := net.SplitHostPort(listen)
		owner, err := exec.Command("lsof", "-nP", "-a", "-p", strings.Join(strings.Fields(string(children)), ","),
			"-iTCP:"+port, "-sTCP:LISTEN", "-t").Output()
		if err != nil {
			t.Fatalf("find the process on %s: %v", listen, err)
		}
		pid, err := strconv.Atoi(strings.TrimSpace(string(owner)))
		if err != nil {
			t.Fatalf("processes on %s: %q", listen, owner)
		}
		nodes.pids = append(nodes.pids, pid)
	}
	return nodes
}

func (n *devNodes) signal(t *testing.T, node int, signal syscall.Signal) {
	t.Helper()
	if err := syscall.Kill(n.pids[node], signal); err != nil {
		t.Errorf("%v node %d: %v", signal, node, err)
	}
}

func (n *devNodes) connect(t *testing.T, ctx context.Context, node int) *engineParityEngine {
	t.Helper()
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", n.listens[node])
	if err != nil {
		t.Fatal(err)
	}
	return engineParityConnect(t, ctx, fmt.Sprintf("node %d", node), conn)
}
