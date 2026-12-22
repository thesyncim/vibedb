//go:build darwin || linux

package gatewayruntime

import (
	"context"
	"fmt"
	"syscall"
	"testing"
	"time"
)

// A node freezes at each stage of a CREATE TABLE sent to another node, and
// at last never comes back. Whatever is reported must be what happened: after
// success the table is usable and creating it again says that it exists;
// after a retryable error it does not exist.
func TestCreateTableWithFrozenNodeReportsWhatHappened(t *testing.T) {
	if testing.Short() {
		t.Skip("starts a development RF3 cluster")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Minute)
	defer cancel()
	nodes := startDevNodes(t, ctx)
	client := nodes.connect(t, ctx, 0)
	const frozen = 2

	start := time.Now()
	if result := client.run(t, `CREATE TABLE healthy (id INTEGER PRIMARY KEY)`); result.sqlstate != "" {
		t.Fatalf("CREATE TABLE on a healthy cluster: %s", result)
	}
	healthy := time.Since(start)
	t.Logf("healthy CREATE TABLE: %v", healthy.Round(time.Millisecond))

	const steps = 12
	seen := map[string]int{}
	for step := range steps + 1 {
		name := fmt.Sprintf("t%d", step)
		create := `CREATE TABLE ` + name + ` (id INTEGER PRIMARY KEY)`
		forever := step == steps
		delay := healthy * time.Duration(step) / (steps - 1)
		if forever {
			delay = 0
		}
		freeze := make(chan struct{})
		go func() {
			defer close(freeze)
			time.Sleep(delay)
			_ = syscall.Kill(nodes.pids[frozen], syscall.SIGSTOP)
		}()
		if delay == 0 {
			<-freeze
		}
		start := time.Now()
		result := client.run(t, create)
		took := time.Since(start)
		<-freeze
		seen[result.sqlstate]++
		t.Logf("frozen after %v: %q %s in %v", delay.Round(time.Millisecond), result.sqlstate, result.message, took.Round(time.Millisecond))

		if result.sqlstate == "" {
			// While the node is still frozen.
			if read := client.run(t, `SELECT id FROM `+name); read.sqlstate != "" {
				t.Errorf("%s was reported as created: SELECT: %s", name, read)
			}
			if again := client.run(t, create); again.sqlstate != "42P07" {
				t.Errorf("creating %s again after success: %s, want 42P07", name, again)
			}
		}
		if !forever {
			nodes.signal(t, frozen, syscall.SIGCONT)
		}
		switch result.sqlstate {
		case "":
		case "57P03":
			if read := client.run(t, `SELECT id FROM `+name); read.sqlstate != "42P01" {
				t.Errorf("%s was reported as not created: SELECT: %s", name, read)
			}
			fallthrough
		case "40003":
			// The client tries again until the cluster gives a final answer.
			deadline := time.Now().Add(time.Minute)
			for {
				again := client.run(t, create)
				if again.sqlstate == "" || again.sqlstate == "42P07" && result.sqlstate == "40003" {
					break
				}
				if again.sqlstate != "57P03" && again.sqlstate != "40003" || time.Now().After(deadline) {
					t.Errorf("creating %s again after %s: %s", name, result.sqlstate, again)
					break
				}
				time.Sleep(200 * time.Millisecond)
			}
		default:
			t.Errorf("CREATE TABLE %s: %s", name, result)
		}
	}
	t.Logf("results by SQLSTATE: %v", seen)

	// The other two nodes hold a quorum of every group.
	if result := client.run(t, `INSERT INTO healthy (id) VALUES (1)`); result.sqlstate != "" {
		t.Errorf("INSERT with one node gone for good: %s", result)
	}
}
