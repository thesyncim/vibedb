//go:build !norepl

package main

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

const cliUsageChildEnv = "VIBEDB_CLI_USAGE_CHILD"

// TestCLIUsageChildHelper runs the real vibedb entry point in a child process
// so the sweep below observes exactly what an operator sees on stderr,
// whichever writer a subcommand uses.
func TestCLIUsageChildHelper(t *testing.T) {
	if os.Getenv(cliUsageChildEnv) != "1" {
		t.Skip("child helper")
	}
	args := []string{"vibedb"}
	for i, arg := range os.Args {
		if arg == "--" {
			args = append(args, os.Args[i+1:]...)
			break
		}
	}
	os.Exit(run(args))
}

// TestCLIUsageErrorsExplainThemselves sweeps every vibedb subcommand with a
// bad flag, a missing required flag, a stray positional argument or a
// contradictory flag combination. Each must exit 2 and print the reason and
// the command's usage on stderr, never fail silently.
func TestCLIUsageErrorsExplainThemselves(t *testing.T) {
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cases := [][]string{
		{},
		{"bogus"},
		{"cluster"},
		{"cluster", "bogus"},
		{"snapshot"},
		{"snapshot", "--bogus"},
		{"snapshot", "--root", "/nonexistent-snapshot-root"},
		{"snapshot", "--root", "/nonexistent-snapshot-root", "stray"},
		{"snapshot", "--root", "/nonexistent-snapshot-root", "--db", "a.vdb", "--restore", "/nonexistent-out"},
		{"snapshot", "--root", "/nonexistent-snapshot-root", "--db", "a.vdb", "--version", "abc"},
		{"snapshot", "--root", "/nonexistent-snapshot-root", "--db", "a.vdb", "--cert", "c.pem"},
		{"snapshot", "--root", "/nonexistent-snapshot-root", "--restore", "/nonexistent-out", "--every", "1s"},
		{"snapshot", "--root", "/nonexistent-snapshot-root", "--db", "a.vdb", "--every", "-1s"},
		{"import"},
		{"import", "--bogus"},
		{"cluster", "promote"},
		{"cluster", "promote", "--bogus"},
		{"cluster", "promote", "--root", "/nonexistent-promotion-root", "stray"},
		{"cluster", "promote", "--root", "/nonexistent-promotion-root", "--status", "--cancel"},
		{"cluster", "promote", "--root", "/nonexistent-promotion-root", "--serve"},
		{"cluster", "promote", "--root", "/nonexistent-promotion-root", "--from", "https://127.0.0.1:1"},
		{"cluster", "dev"},
		{"cluster", "dev", "--bogus"},
		{"cluster", "dev", "--root", "/nonexistent-dev-root", "--replicas", "2"},
		{"cluster", "dev", "--root", "/nonexistent-dev-root", "--tls-ca-certificate", "/ca.pem"},
		{"cluster", "dev", "--root", "/nonexistent-dev-root", "--replicas", "1", "--physical-nodes", "3"},
		{"cluster", "init-operator"},
		{"cluster", "init-operator", "--bogus"},
		{"cluster", "init-operator", "stray"},
		{"cluster", "init-node"},
		{"cluster", "init-node", "--bogus"},
		{"cluster", "init-node", "stray"},
		{"cluster", "rotate-cert"},
		{"cluster", "rotate-cert", "--bogus"},
		{"cluster", "policy"},
		{"cluster", "policy", "show"},
		{"cluster", "policy", "show", "--bogus"},
		{"cluster", "policy", "grant"},
		{"cluster", "policy", "revoke"},
		{"cluster", "version", "--bogus"},
		{"cluster", "upgrade"},
		{"cluster", "upgrade", "status", "--bogus"},
		{"cluster", "pitr"},
		{"cluster", "pitr", "status"},
		{"cluster", "pitr", "status", "--bogus"},
		{"cluster", "backup", "--bogus"},
		{"cluster", "backup"},
		{"cluster", "doctor", "--bogus"},
		{"cluster", "nodes"},
		{"cluster", "nodes", "--bogus"},
		{"cluster", "nodes", "--profile", "p.vibejson", "stray"},
		{"cluster", "join", "--profile", "p.vibejson"},
		{"cluster", "rebalance", "--bogus"},
		{"cluster", "decommission", "--profile", "p.vibejson"},
		{"cluster", "status", "--profile", "p.vibejson"},
	}
	for _, args := range cases {
		name := strings.Join(append([]string{"vibedb"}, args...), " ")
		cmd := exec.Command(binary, append([]string{"-test.run=^TestCLIUsageChildHelper$", "--"}, args...)...)
		cmd.Env = append(os.Environ(), cliUsageChildEnv+"=1")
		var stdout, stderr bytes.Buffer
		cmd.Stdout, cmd.Stderr = &stdout, &stderr
		cmd.WaitDelay = 5 * time.Second
		err := cmd.Run()
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.ExitCode() != 2 {
			t.Errorf("%s: exit = %v, want status 2 (stderr %q)", name, err, stderr.String())
			continue
		}
		text := stderr.String()
		if !strings.Contains(strings.ToLower(text), "usage") {
			t.Errorf("%s: stderr has no usage:\n%s", name, text)
			continue
		}
		// The reason must precede the usage text: a bare usage dump does
		// not tell the operator which flag was wrong.
		first, _, _ := strings.Cut(strings.TrimSpace(text), "\n")
		if len(args) > 0 && strings.HasPrefix(strings.ToLower(first), "usage") {
			t.Errorf("%s: stderr gives usage without a reason:\n%s", name, text)
		}
		if stdout.Len() != 0 {
			t.Errorf("%s: usage error wrote stdout %q", name, stdout.String())
		}
	}
}
