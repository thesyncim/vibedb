package main

import (
	"encoding/json"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// A fresh development cluster is discoverable from its root alone and its
// newly issued certificates are healthy: cluster doctor --cluster-root
// probes every metrics endpoint the supervisor serves, and the
// tls_cert_expiry finding is OK on each.
func TestClusterDoctorDiscoversFreshDevCluster(t *testing.T) {
	if testing.Short() {
		t.Skip("builds the vibedb binaries and runs a three-node development cluster")
	}
	goTool, err := exec.LookPath("go")
	if err != nil {
		t.Skip("go tool not on PATH")
	}
	bin := t.TempDir()
	for _, target := range []struct{ out, pkg string }{{"vibedb", "."}, {"vibedb-shard", "../vibedb-shard"}} {
		build := exec.Command(goTool, "build", "-o", filepath.Join(bin, target.out), target.pkg)
		if out, err := build.CombinedOutput(); err != nil {
			t.Fatalf("go build %s: %v\n%s", target.pkg, err, out)
		}
	}
	root, err := os.MkdirTemp("/tmp", "vdbdoc")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	root = filepath.Join(root, "r")
	free := func() string {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer l.Close()
		return l.Addr().String()
	}
	metrics := []string{free(), free(), free()}
	pgAddr := free() // retained by the root: a restart must reuse it
	vibedbBin := filepath.Join(bin, "vibedb")
	doctor := func() (int, string, string) {
		cmd := exec.Command(vibedbBin, "cluster", "doctor", "--cluster-root", root, "--json")
		var stdout, stderr strings.Builder
		cmd.Stdout, cmd.Stderr = &stdout, &stderr
		err := cmd.Run()
		code := 0
		if exit, ok := err.(*exec.ExitError); ok {
			code = exit.ExitCode()
		} else if err != nil {
			t.Fatal(err)
		}
		return code, stdout.String(), stderr.String()
	}

	supervisor := startDevSupervisor(t, vibedbBin, "cluster", "dev", "--replicas", "3", "--physical-nodes", "3",
		"--root", root, "--pg-listen", pgAddr, "--metrics-http-listens", strings.Join(metrics, ","))
	code, stdout, stderr := doctor()
	var report DoctorReport
	if err := json.Unmarshal([]byte(stdout), &report); err != nil {
		supervisor.stop(t)
		t.Fatalf("doctor --cluster-root exit %d: %v\nstdout:\n%s\nstderr:\n%s", code, err, stdout, stderr)
	}
	tls := 0
	for _, f := range report.Findings {
		if f.Check != "tls_cert_expiry" {
			continue
		}
		tls++
		if f.Status != DoctorOK {
			t.Errorf("fresh development cluster: %+v", f)
		}
	}
	// The host's disk guard may warn, so only the certificate findings are
	// asserted, one per metrics endpoint.
	if tls != len(metrics) {
		t.Errorf("tls_cert_expiry findings = %d, want %d: %+v", tls, len(metrics), report.Findings)
	}
	supervisor.stop(t)

	// Restarted without metrics endpoints, the root no longer names the old
	// ones, and doctor says why it has nothing to probe.
	supervisor = startDevSupervisor(t, vibedbBin, "cluster", "dev", "--replicas", "3", "--physical-nodes", "3",
		"--root", root, "--pg-listen", pgAddr)
	defer supervisor.stop(t)
	if code, _, stderr := doctor(); code != 2 || !strings.Contains(stderr, "--metrics-http-listens") {
		t.Fatalf("doctor on a root without metrics endpoints: exit %d stderr %q", code, stderr)
	}
}
