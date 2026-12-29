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
// so the sweep below observes exactly what an operator sees on stderr.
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
		first, _, _ := strings.Cut(strings.TrimSpace(text), "\n")
		if len(args) > 0 && strings.HasPrefix(strings.ToLower(first), "usage") {
			t.Errorf("%s: stderr gives usage without a reason:\n%s", name, text)
		}
		if stdout.Len() != 0 {
			t.Errorf("%s: usage error wrote stdout %q", name, stdout.String())
		}
	}
}
