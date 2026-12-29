//go:build !norepl

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestDevDiagnosticsKeepsBoundedTailWithoutWarmAllocations(t *testing.T) {
	diagnostics := &devDiagnostics{maximum: 31}
	var all []byte
	for _, length := range []int{0, 7, 15, 1, 31, 5, 80, 2} {
		chunk := bytes.Repeat([]byte{byte('a' + length%26)}, length)
		all = append(all, chunk...)
		if n, err := diagnostics.Write(chunk); n != length || err != nil {
			t.Fatalf("write=%d err=%v", n, err)
		}
		if got, want := diagnostics.String(), string(all[max(0, len(all)-31):]); got != want {
			t.Fatalf("tail=%q want=%q", got, want)
		}
		if len(diagnostics.data) > 31 || cap(diagnostics.data) > 31 {
			t.Fatal("diagnostic storage exceeds fixed bound")
		}
	}
	chunk := []byte("more output\n")
	if allocations := testing.AllocsPerRun(1000, func() { _, _ = diagnostics.Write(chunk) }); allocations != 0 {
		t.Fatalf("warm write allocations=%g", allocations)
	}
}

type devChunkReader struct{ chunks [][]byte }

func (r *devChunkReader) Read(dst []byte) (int, error) {
	if len(r.chunks) == 0 {
		return 0, io.EOF
	}
	n := copy(dst, r.chunks[0])
	r.chunks[0] = r.chunks[0][n:]
	if len(r.chunks[0]) == 0 {
		r.chunks = r.chunks[1:]
	}
	return n, nil
}

func TestDevChildOutputFindsSplitMarkerAndRetainsLongFatalLine(t *testing.T) {
	diagnostics := &devDiagnostics{maximum: devChildDiagnosticBytes}
	ready := make(chan error, 1)
	reader := &devChunkReader{chunks: [][]byte{[]byte("boot RE"), []byte("AD"), []byte("Y\n"), bytes.Repeat([]byte("x"), 128<<10), []byte("fatal-final-without-newline")}}
	captureDevChildOutput(reader, diagnostics, "READY", ready)
	if err := <-ready; err != nil {
		t.Fatal(err)
	}
	if !strings.HasSuffix(diagnostics.String(), "fatal-final-without-newline") || diagnostics.count != devChildDiagnosticBytes {
		t.Fatal("final output was not retained within fixed bound")
	}
}

func TestDevDiagnosticChildHelper(t *testing.T) {
	if len(os.Args) < 2 {
		return
	}
	mode := os.Args[len(os.Args)-1]
	if mode != "dev-diagnostic-fatal" && mode != "dev-diagnostic-held-pipe" {
		return
	}
	if mode == "dev-diagnostic-held-pipe" {
		child := exec.Command("/bin/sleep", "30")
		child.Stdout, child.Stderr = os.Stdout, os.Stderr
		if err := child.Start(); err != nil {
			os.Exit(18)
		}
		fmt.Fprintf(os.Stderr, "DESCENDANT_PID=%d\n", child.Process.Pid)
	}
	fmt.Fprintln(os.Stdout, "READY")
	if mode == "dev-diagnostic-fatal" {
		_, _ = os.Stderr.Write(bytes.Repeat([]byte("x"), 128<<10))
	}
	fmt.Fprint(os.Stderr, "fatal-after-readiness-without-newline")
	os.Exit(17)
}

func TestDevSupervisorExitIncludesDrainedFinalTail(t *testing.T) {
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	child, err := startDevChild(binary, []string{"-test.run=^TestDevDiagnosticChildHelper$", "--", "dev-diagnostic-fatal"}, "READY")
	if err != nil {
		t.Fatal(err)
	}
	defer stopDevChildren([]*devChild{child})
	exits := make(chan devChildExit, 1)
	watchDevChildExit(exits, "request-ledger shard member 2", child)
	select {
	case exit := <-exits:
		if exit.name != "request-ledger shard member 2" || exit.err == nil || !strings.Contains(exit.err.Error(), "fatal-after-readiness-without-newline") {
			t.Fatalf("fatal tail missing: %+v", exit)
		}
		if len(exit.err.Error()) > devChildDiagnosticBytes+256 {
			t.Fatal("exit diagnostics exceed fixed envelope")
		}
		var status *exec.ExitError
		if !errors.As(exit.err, &status) || status.ExitCode() != 17 {
			t.Fatalf("original child status lost: %v", exit.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("child exit was not reported")
	}
}

func TestDevSupervisorBoundsInheritedPipeDrain(t *testing.T) {
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	child, err := startDevChild(binary, []string{"-test.run=^TestDevDiagnosticChildHelper$", "--", "dev-diagnostic-held-pipe"}, "READY")
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		// Keep the failure path bounded too: reap the deliberately inherited
		// pipe holder even if this regression reintroduces a hung Wait.
		for _, line := range strings.Split(child.diagnostics.String(), "\n") {
			if text, ok := strings.CutPrefix(line, "DESCENDANT_PID="); ok {
				if pid, err := strconv.Atoi(text); err == nil {
					if process, err := os.FindProcess(pid); err == nil {
						_ = process.Kill()
					}
				}
			}
		}
		stopDevChildren([]*devChild{child})
	}()
	started := time.Now()
	select {
	case <-child.done:
		if time.Since(started) > 3*time.Second {
			t.Fatal("descendant pipe delayed child exit")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("inherited pipe hung process wait")
	}
	diagnostic := child.diagnostics.String()
	for _, line := range strings.Split(diagnostic, "\n") {
		if text, ok := strings.CutPrefix(line, "DESCENDANT_PID="); ok {
			pid, err := strconv.Atoi(text)
			if err != nil || pid <= 0 {
				t.Fatal(err)
			}
			if !strings.HasSuffix(diagnostic, "fatal-after-readiness-without-newline") {
				t.Fatal("bounded drain dropped final fatal output")
			}
			return
		}
	}
	t.Fatal("missing bounded descendant diagnostic")
}

func TestDevSupervisorBoundsInheritedPipeDrainAcrossChildren(t *testing.T) {
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	const childCount = 6
	children := make([]*devChild, 0, childCount)
	defer func() {
		// The helper deliberately leaves a process holding the supervised
		// child's output pipe. Reap those processes on every failure path so
		// this regression cannot leak a pipe holder into later tests.
		for _, child := range children {
			if child == nil {
				continue
			}
			for _, line := range strings.Split(child.diagnostics.String(), "\n") {
				text, ok := strings.CutPrefix(line, "DESCENDANT_PID=")
				if !ok {
					continue
				}
				pid, err := strconv.Atoi(text)
				if err != nil || pid <= 0 {
					continue
				}
				if process, err := os.FindProcess(pid); err == nil {
					_ = process.Kill()
				}
			}
		}
		stopDevChildren(children)
	}()
	for i := 0; i < childCount; i++ {
		child, err := startDevChild(binary, []string{"-test.run=^TestDevDiagnosticChildHelper$", "--", "dev-diagnostic-held-pipe"}, "READY")
		if err != nil {
			t.Fatalf("start child %d: %v", i, err)
		}
		children = append(children, child)
	}
	for i, child := range children {
		if err := waitDevReady(t.Context(), child); err != nil {
			t.Fatalf("child %d readiness: %v", i, err)
		}
	}
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	for i, child := range children {
		select {
		case <-child.done:
		case <-deadline.C:
			t.Fatalf("child %d inherited pipe delayed bounded reap", i)
		}
	}
	for i, child := range children {
		diagnostic := child.diagnostics.String()
		if !strings.Contains(diagnostic, "DESCENDANT_PID=") || !strings.HasSuffix(diagnostic, "fatal-after-readiness-without-newline") {
			t.Fatalf("child %d lost bounded-drain diagnostics: %q", i, diagnostic)
		}
	}
}

func TestDevSupervisorRejectsRF3WithoutPhysicalNodes(t *testing.T) {
	m := devClusterManifest{Nodes: devClusterRF3}
	if err := serveDevCluster(t.Context(), m, "unused", nil, nil, nil); !errors.Is(err, errDevCluster) {
		t.Fatalf("RF3 without node manifests: %v", err)
	}
}

func TestDevSupervisorStopsChildrenAppendedAfterDeferredCleanup(t *testing.T) {
	for _, physical := range []int{0, 3, 6} {
		t.Run("physical-"+strconv.Itoa(physical), func(t *testing.T) {
			testDevSupervisorReapsChildren(t, physical)
		})
	}
}

func testDevSupervisorReapsChildren(t *testing.T, physical int) {
	root := t.TempDir()
	count := max(3, physical)
	reaped := make([]bool, count)
	// Register cleanup before starting any child and inspect every recorded
	// PID independently, even if the first assertion exposes a regression.
	t.Cleanup(func() {
		for i := range count {
			if reaped[i] {
				continue
			}
			raw, err := os.ReadFile(filepath.Join(root, strconv.Itoa(i)+".pid"))
			if err != nil {
				continue
			}
			pid, err := strconv.Atoi(strings.TrimSpace(string(raw)))
			if err != nil || pid <= 0 {
				continue
			}
			if process, err := os.FindProcess(pid); err == nil {
				_ = process.Kill()
			}
		}
	})
	binary := filepath.Join(root, "fake-shard")
	m := devClusterManifest{Nodes: devClusterRF1}
	expected, marker := "serve-rf3", "vibedb-shard RF1-development-only-no-HA ready"
	if physical == 0 {
		for i, target := range []*[]devClusterMember{&m.Members, &m.LedgerMembers, &m.DataMembers} {
			*target = []devClusterMember{{Member: 1, ServeManifest: filepath.Join(root, strconv.Itoa(i))}}
		}
	} else {
		m.Nodes, m.PhysicalNodes = devClusterRF3, uint8(physical)
		expected, marker = "serve-node", "vibedb-shard RF3 ready"
		for i := range physical {
			path := filepath.Join(root, strconv.Itoa(i))
			if err := os.WriteFile(path, []byte(`{"gateway":{}}`), 0o600); err != nil {
				t.Fatal(err)
			}
			m.NodeManifests = append(m.NodeManifests, devPhysicalNode{ServeManifest: path})
		}
	}
	script := fmt.Sprintf(`#!/bin/sh
[ "$1" = %s ] && [ "$2" = "-manifest" ] || exit 1
echo $$ > "$3.pid"
echo '%s' >&2
trap 'exit 0' TERM
while :; do sleep 0.05; done
`, expected, marker)
	if err := os.WriteFile(binary, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	result := make(chan error, 1)
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		result <- serveDevCluster(ctx, m, binary, nil, nil, nil)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-stopped:
		case <-time.After(5 * time.Second):
			t.Error("supervisor did not stop after cancellation")
		}
	})
	// Wait for actual child startup, not a fixed sleep that can expire before
	// readiness is consumed on a busy test host. Cancellation may reach either
	// the readiness wait or the serving wait; both must reap every child.
	deadline := time.Now().Add(10 * time.Second)
	for {
		started := 0
		for i := range count {
			if raw, err := os.ReadFile(filepath.Join(root, strconv.Itoa(i)+".pid")); err == nil {
				if pid, err := strconv.Atoi(strings.TrimSpace(string(raw))); err == nil && pid > 0 {
					started++
				}
			}
		}
		if started == count {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("supervisor started %d of %d children", started, count)
		}
		select {
		case err := <-result:
			t.Fatalf("supervisor stopped before child startup: %v", err)
		case <-time.After(10 * time.Millisecond):
		}
	}
	cancel()
	var stopErr error
	select {
	case stopErr = <-result:
	case <-time.After(5 * time.Second):
		t.Fatal("supervisor did not reap children")
	}
	if err := stopErr; err != nil && !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	for i := range count {
		raw, err := os.ReadFile(filepath.Join(root, strconv.Itoa(i)+".pid"))
		if err != nil {
			t.Fatal(err)
		}
		pid, err := strconv.Atoi(strings.TrimSpace(string(raw)))
		if err != nil {
			t.Fatal(err)
		}
		process, err := os.FindProcess(pid)
		if err != nil {
			t.Fatal(err)
		}
		if err := process.Signal(syscall.Signal(0)); err == nil {
			t.Fatalf("supervisor left child %d running", pid)
		}
		reaped[i] = true
	}
}
