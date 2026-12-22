//go:build linux

package gatewayruntime

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/rf3testfixture"
)

// buildFastCheckpointShard builds vibedb-shard with a checkpoint every 2 s
// instead of every 10 min.
func buildFastCheckpointShard(t *testing.T, output string) {
	t.Helper()
	source := filepath.Join(replicaProcessModuleRoot(t), "cmd", "vibedb-shard", "serve_rf3.go")
	raw, err := os.ReadFile(source)
	if err != nil {
		t.Fatal(err)
	}
	const slow, fast = "var rf3WALGenerationIntervalTicks = rf3DefaultWALGenerationIntervalTicks\n", "var rf3WALGenerationIntervalTicks = uint64(40)\n"
	if strings.Count(string(raw), slow) != 1 {
		t.Fatal("serve_rf3.go no longer declares the checkpoint interval as expected")
	}
	changed, overlay := filepath.Join(t.TempDir(), "serve_rf3.go"), filepath.Join(t.TempDir(), "overlay.json")
	if err := os.WriteFile(changed, []byte(strings.Replace(string(raw), slow, fast, 1)), 0o600); err != nil {
		t.Fatal(err)
	}
	replace, err := json.Marshal(map[string]map[string]string{"Replace": {source: changed}})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(overlay, replace, 0o600); err != nil {
		t.Fatal(err)
	}
	command := exec.CommandContext(t.Context(), "go", "build", "-trimpath", "-overlay", overlay, "-o", output, "./cmd/vibedb-shard")
	command.Dir = replicaProcessModuleRoot(t)
	if out, err := command.CombinedOutput(); err != nil {
		t.Fatalf("build vibedb-shard: %v\n%s", err, out)
	}
}

// Every checkpoint cuts the log of a group, which then starts at a certified
// base. Schema changes must go on working after that, and so must a restart.
func TestSchemaChangesAfterCheckpointOnLiveCluster(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	root, err := os.MkdirTemp("", "ckpt-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	state, bin := filepath.Join(root, "state"), t.TempDir()
	vibedb, shard := filepath.Join(bin, "vibedb"), filepath.Join(bin, "vibedb-shard")
	if prebuilt := os.Getenv("VIBEDB_TEST_FAST_CHECKPOINT_BIN"); prebuilt != "" {
		vibedb, shard = filepath.Join(prebuilt, "vibedb"), filepath.Join(prebuilt, "vibedb-shard")
	} else {
		replicaProcessBuild(t, ctx, vibedb, "./cmd/vibedb")
		buildFastCheckpointShard(t, shard)
	}
	reservation, err := rf3testfixture.ReserveLoopbackAddresses(6)
	if err != nil {
		t.Fatal(err)
	}
	pg, metrics := reservation.Addresses[:3], reservation.Addresses[3:]
	_ = reservation.Close()
	if err := writeSeamlessScaleSchemas(root); err != nil {
		t.Fatal(err)
	}
	ca, caKey, err := writeSeamlessScaleCA(root)
	if err != nil {
		t.Fatal(err)
	}
	args := []string{"cluster", "dev", "--replicas", "3", "--physical-nodes", "3", "--root", state,
		"--diagnostics-on-exit", "--shard-binary", shard, "--pg-listens", strings.Join(pg, ","),
		"--metrics-http-listens", strings.Join(metrics, ","), "--tls-ca-certificate", ca, "--tls-ca-key", caKey}
	for _, table := range seamlessScaleTables {
		args = append(args, "--table-schema", filepath.Join(root, table+".sql"))
	}
	bootstrap := startSeamlessScaleSupervisor(t, ctx, vibedb, args, "VibeDB development RF3 physical cluster ready:")
	cluster, _ := readSeamlessScaleCluster(t, state)
	if err := bootstrap.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err = reissueSeamlessScaleClusterCredentials(cluster, ca, caKey); err != nil {
		t.Fatal(err)
	}
	physical := startSeamlessScalePhysicalCluster(t, ctx, shard, cluster, metrics)
	t.Cleanup(func() {
		if t.Failed() {
			for i, n := range physical.nodes {
				t.Logf("node %d tail:\n%s", i, seamlessScaleProcessDiagnosticTail(n, 6<<10))
			}
		}
	})
	once := func(query string, limit time.Duration) (fusedPGResult, error) {
		callCtx, done := context.WithTimeout(ctx, limit)
		defer done()
		connection, err := fusedOpenDDLWire(callCtx, pg[1])
		if err != nil {
			return fusedPGResult{}, err
		}
		defer connection.Close()
		return fusedDDLWireQuery(callCtx, connection, query, false)
	}
	// try repeats a statement until it succeeds. done is the code that a repeat
	// answers when an earlier attempt took effect.
	try := func(query, done string, limit time.Duration) error {
		started := time.Now()
		for {
			result, err := once(query, limit)
			if err == nil && (result.code == "" || result.code == done) {
				t.Logf("%s: %v", query, time.Since(started).Round(time.Millisecond))
				return nil
			}
			if time.Since(started) > limit {
				return fmt.Errorf("%s: code=%q %.200s %v after %v", query, result.code, result.message, err, time.Since(started).Round(time.Second))
			}
			time.Sleep(200 * time.Millisecond)
		}
	}
	rows := make(map[string]int)
	write := func(limit time.Duration, tables ...string) error {
		for _, table := range tables {
			n := rows[table]
			if err := try(fmt.Sprintf("INSERT INTO %s (id, value, marker) VALUES ('row-%05d', %d, 'x')", table, n, n), "23505", limit); err != nil {
				return err
			}
			rows[table]++
		}
		return nil
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	verify := func(limit time.Duration, tables ...string) error {
		for _, table := range tables {
			n, started := rows[table], time.Now()
			want := fmt.Sprintf("[[%d %d]]", n, n*(n-1)/2)
			for {
				result, err := once("SELECT count(*), sum(value) FROM "+table, limit)
				if err == nil && result.code == "" {
					if got := fmt.Sprintf("%s", result.rows); got != want {
						return fmt.Errorf("%s holds %s, want %s", table, got, want)
					}
					break
				}
				if time.Since(started) > limit {
					return fmt.Errorf("read %s: code=%q %.200s %v", table, result.code, result.message, err)
				}
				time.Sleep(200 * time.Millisecond)
			}
		}
		return nil
	}
	alpha, beta, gamma := seamlessScaleTables[0], seamlessScaleTables[1], seamlessScaleTables[2]
	// Several checkpoints pass while rows arrive.
	for started := time.Now(); time.Since(started) < 10*time.Second; time.Sleep(100 * time.Millisecond) {
		must(write(time.Minute, seamlessScaleTables...))
	}
	for _, change := range []struct{ sql, done string }{
		{"ALTER TABLE " + alpha + " ADD COLUMN extra BIGINT", "42701"},
		{"CREATE INDEX beta_value ON " + beta + " (value)", "42P07"},
		{"CREATE UNIQUE INDEX gamma_value ON " + gamma + " (value)", "42P07"},
		{"DROP INDEX beta_value", "42704"},
		{"ALTER TABLE " + alpha + " DROP COLUMN extra", "42703"},
	} {
		must(try(change.sql, change.done, 2*time.Minute))
		must(write(time.Minute, seamlessScaleTables...))
		must(verify(time.Minute, seamlessScaleTables...))
		time.Sleep(3 * time.Second) // one more checkpoint
	}
	if result, err := once(fmt.Sprintf("INSERT INTO %s (id, value, marker) VALUES ('again', 0, 'x')", gamma), time.Minute); err != nil || result.code != "23505" {
		t.Fatalf("duplicate value: %+v %v", result, err)
	}
	for index := range physical.nodes {
		must(physical.StopAt(ctx, index))
	}
	restartAll(t, ctx, physical)
	must(verify(2*time.Minute, seamlessScaleTables...))
	must(write(2*time.Minute, seamlessScaleTables...))
	must(try("DROP TABLE "+beta, "42P01", 2*time.Minute))
	must(write(time.Minute, alpha, gamma))
	must(verify(time.Minute, alpha, gamma))
}

func restartAll(t *testing.T, ctx context.Context, physical *seamlessScalePhysicalCluster) {
	t.Helper()
	errs := make(chan error, len(physical.nodes))
	for index := range physical.nodes {
		go func() { errs <- physical.Restart(ctx, index) }()
	}
	for range physical.nodes {
		if err := <-errs; err != nil {
			t.Fatalf("restart: %.3000v", err)
		}
	}
}
