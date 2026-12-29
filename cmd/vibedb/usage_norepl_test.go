//go:build norepl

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

const cliUsageNoReplChildEnv = "VIBEDB_CLI_USAGE_NOREPL_CHILD"

func TestCLIUsageNoReplChildHelper(t *testing.T) {
	if os.Getenv(cliUsageNoReplChildEnv) != "1" {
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

func TestCLIUsageNoRepl(t *testing.T) {
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	runChild := func(args []string) (int, string, string) {
		cmd := exec.Command(binary, append([]string{"-test.run=^TestCLIUsageNoReplChildHelper$", "--"}, args...)...)
		cmd.Env = append(os.Environ(), cliUsageNoReplChildEnv+"=1")
		var stdout, stderr bytes.Buffer
		cmd.Stdout, cmd.Stderr = &stdout, &stderr
		cmd.WaitDelay = 5 * time.Second
		err := cmd.Run()
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			return exit.ExitCode(), stdout.String(), stderr.String()
		}
		if err != nil {
			t.Fatalf("unexpected error for %v: %v", args, err)
		}
		return 0, stdout.String(), stderr.String()
	}

	usageCases := [][]string{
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
	}
	for _, args := range usageCases {
		name := strings.Join(append([]string{"vibedb"}, args...), " ")
		code, stdout, stderr := runChild(args)
		if code != 2 {
			t.Errorf("%s: exit = %d, want 2 (stderr %q)", name, code, stderr)
			continue
		}
		if !strings.Contains(strings.ToLower(stderr), "usage") {
			t.Errorf("%s: stderr has no usage:\n%s", name, stderr)
		}
		if stdout != "" {
			t.Errorf("%s: usage error wrote stdout %q", name, stdout)
		}
	}

	unavailableCases := [][]string{
		{"import"},
		{"cluster", "promote"},
		{"cluster", "dev"},
		{"cluster", "init-operator"},
		{"cluster", "init-node"},
		{"cluster", "rotate-cert"},
		{"cluster", "policy"},
		{"cluster", "version"},
		{"cluster", "upgrade"},
		{"cluster", "pitr"},
		{"cluster", "backup"},
		{"cluster", "doctor"},
		{"cluster", "nodes"},
		{"cluster", "join"},
		{"cluster", "rebalance"},
		{"cluster", "decommission"},
		{"cluster", "status"},
	}
	for _, args := range unavailableCases {
		name := strings.Join(append([]string{"vibedb"}, args...), " ")
		code, stdout, stderr := runChild(args)
		if code != 1 {
			t.Errorf("%s: exit = %d, want 1 (stderr %q)", name, code, stderr)
			continue
		}
		if !strings.Contains(stderr, "unavailable in norepl builds") {
			t.Errorf("%s: stderr missing unavailable message: %q", name, stderr)
		}
		if stdout != "" {
			t.Errorf("%s: unavailable error wrote stdout %q", name, stdout)
		}
	}
}
