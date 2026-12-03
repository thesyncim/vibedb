package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// A server may close a session that stays idle between statements. A full run
// must not depend on any connection surviving a trial: the verification after
// each trial runs on a connection opened for it, so a server that refuses a
// statement after an idle gap longer than a trial never sees one.
func TestRunHoldsNoConnectionIdleAcrossATrial(t *testing.T) {
	const rows, idleLimit = 64, 150 * time.Millisecond
	var mu sync.Mutex
	stored := make([]int, rows)
	for id := range stored {
		stored[id] = id % 100
	}
	lastStatement := map[int]time.Time{}
	idleRefusals := 0
	endpoint := uniformTrialServer(t, func(connection int, sql string, params [][]byte) ([][][]byte, string, error) {
		mu.Lock()
		defer mu.Unlock()
		now := time.Now()
		if last, ok := lastStatement[connection]; ok && now.Sub(last) > idleLimit {
			idleRefusals++
			return nil, "", fmt.Errorf("terminating connection %d idle for %s", connection, now.Sub(last))
		}
		lastStatement[connection] = now
		cell := func(value string) []byte {
			encoded, _ := json.Marshal(value)
			return encoded
		}
		switch {
		case sql == "SELECT version()":
			return [][][]byte{{[]byte("fake")}}, "SELECT 1", nil
		case sql == "SELECT COUNT(*) FROM t":
			return [][][]byte{{[]byte(strconv.Itoa(rows))}}, "SELECT 1", nil
		case strings.HasPrefix(sql, "SELECT id,bucket,score,payload FROM t WHERE id >= $1"):
			result := make([][][]byte, rows)
			for id := range rows {
				result[id] = [][]byte{cell(key(id)), []byte(strconv.Itoa(id % 16)), []byte(strconv.Itoa(stored[id])), cell(payload)}
			}
			return result, "SELECT " + strconv.Itoa(rows), nil
		case sql == "UPDATE t SET score=score+1 WHERE id=$1" && len(params) == 1:
			id, err := strconv.Atoi(strings.TrimPrefix(string(params[0]), "key-"))
			if err != nil || id >= rows {
				return nil, "", fmt.Errorf("bad key %q", params[0])
			}
			// Each update takes long enough that a trial outlasts idleLimit.
			mu.Unlock()
			time.Sleep(2 * time.Millisecond)
			mu.Lock()
			lastStatement[connection] = time.Now()
			stored[id]++
			return nil, "UPDATE 1", nil
		}
		return nil, "", fmt.Errorf("unexpected statement %q", sql)
	})
	output := filepath.Join(t.TempDir(), "report.json")
	err := run(config{
		engine: "vibedb", url: endpoint, rows: rows, operations: 150, scans: 1, warmup: 0, repetitions: 2,
		clients: "1", workloads: "update_existing", tables: "t", phase: "run", output: output,
		timeout: time.Minute, seedBatch: 1, groupDistribution: "uniform", skewPercent: 51,
		verifyEveryTrial: true, cgroupRoot: filepath.Join(t.TempDir(), "no-cgroup"),
	})
	mu.Lock()
	defer mu.Unlock()
	if err != nil || idleRefusals != 0 {
		t.Fatalf("run err=%v idle refusals=%d", err, idleRefusals)
	}
	raw, err := os.ReadFile(output)
	if err != nil {
		t.Fatal(err)
	}
	var r report
	if err := json.Unmarshal(raw, &r); err != nil {
		t.Fatal(err)
	}
	if r.Status != "complete" || len(r.Results) != 2 {
		t.Fatalf("report status=%s results=%d", r.Status, len(r.Results))
	}
	for _, trial := range r.Results {
		if !trial.Verified || trial.HostContention == nil || trial.HostContention.Source != "unavailable" ||
			trial.HostContention.Unavailable == "" || trial.HostContention.Contended {
			t.Fatalf("trial verified=%v host_contention=%+v", trial.Verified, trial.HostContention)
		}
	}
}
