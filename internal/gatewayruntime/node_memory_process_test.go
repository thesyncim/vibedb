//go:build linux

package gatewayruntime

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/nodemem"
	"github.com/thesyncim/vibedb/internal/rf3testfixture"
)

const nodeMemoryProcessEnvironment = "VIBEDB_NODE_MEMORY_PROCESS_E2E"

// nodeMemoryFillTables are the tables the shed qualification fills to bring
// every node near its watermark.
const nodeMemoryFillTables = 8

// nodeMemoryLargeRows is the row count of nm01, which every large statement
// returns in full.
const nodeMemoryLargeRows = 250

// nodeMemoryTables is how many tables the qualification cluster hosts: each
// table is one RF3 group with its own tables on every physical node.
const nodeMemoryTables = 50

type nodeMemoryCluster struct {
	process  *fusedSupervisorProcess
	binary   string
	args     []string
	pg       []string
	metrics  []string
	stateDir string
}

func startNodeMemoryCluster(t *testing.T, ctx context.Context, nodeBound uint64, tables int) *nodeMemoryCluster {
	t.Helper()
	bin := t.TempDir()
	vibedbBinary := filepath.Join(bin, "vibedb")
	shardBinary := filepath.Join(bin, "vibedb-shard")
	replicaProcessBuild(t, ctx, vibedbBinary, "./cmd/vibedb")
	replicaProcessBuild(t, ctx, shardBinary, "./cmd/vibedb-shard")
	root, err := os.MkdirTemp("", "nm-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	reservation, err := rf3testfixture.ReserveLoopbackAddresses(6)
	if err != nil {
		t.Fatal(err)
	}
	cluster := &nodeMemoryCluster{
		binary:   vibedbBinary,
		pg:       append([]string(nil), reservation.Addresses[:3]...),
		metrics:  append([]string(nil), reservation.Addresses[3:]...),
		stateDir: filepath.Join(root, "state"),
	}
	if err := reservation.Close(); err != nil {
		t.Fatal(err)
	}
	cluster.args = []string{
		"cluster", "dev", "--replicas", "3", "--physical-nodes", "3", "--root", cluster.stateDir,
		"--diagnostics-on-exit", "--shard-binary", shardBinary,
		"--pg-listens", strings.Join(cluster.pg, ","),
		"--metrics-http-listens", strings.Join(cluster.metrics, ","),
	}
	t.Cleanup(func() {
		if cluster.process == nil {
			return
		}
		stopCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if err := cluster.process.Stop(stopCtx); err != nil {
			t.Errorf("supervisor cleanup: %v", err)
		}
		if t.Failed() {
			t.Logf("supervisor diagnostics:\n%s", cluster.process.Diagnostics())
		}
	})
	cluster.start(t, ctx, nodeBound)
	// Tables are created over PostgreSQL DDL after readiness: each is one RF3
	// group with its own tables on every physical node.
	for table := range tables {
		nodeMemoryExec(t, ctx, cluster.pg[0],
			fmt.Sprintf("CREATE TABLE nm%02d (id TEXT PRIMARY KEY, v TEXT NOT NULL)", table), "CREATE TABLE")
	}
	return cluster
}

// start boots the supervisor on the cluster's root with nodeBound as every
// node's -max-memory-bytes (0 derives it from a cgroup limit). The bound is
// not retained, so a restart on the same root may change it.
func (c *nodeMemoryCluster) start(t *testing.T, ctx context.Context, nodeBound uint64) {
	t.Helper()
	args := append([]string(nil), c.args...)
	if nodeBound != 0 {
		args = append(args, "--node-max-memory-bytes", strconv.FormatUint(nodeBound, 10))
	}
	process, err := startFusedSupervisor(c.binary, args)
	if err != nil {
		t.Fatal(err)
	}
	c.process = process
	if err := process.WaitReady(ctx, "VibeDB development RF3 physical cluster ready:"); err != nil {
		t.Fatalf("startup: %v\n%s", err, process.Diagnostics())
	}
}

// restart stops every node and boots them again on the same root.
func (c *nodeMemoryCluster) restart(t *testing.T, ctx context.Context, nodeBound uint64) {
	t.Helper()
	stopCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	err := c.process.Stop(stopCtx)
	cancel()
	if err != nil {
		t.Fatalf("stop for restart: %v\n%s", err, c.process.Diagnostics())
	}
	c.process = nil
	c.start(t, ctx, nodeBound)
}

// scrape returns every vibedb_* sample of one node's /metrics, keyed by the
// sample's full name including labels.
func (c *nodeMemoryCluster) scrape(t *testing.T, ctx context.Context, node int) map[string]float64 {
	t.Helper()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+c.metrics[node]+"/metrics", nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatalf("scrape node %d: %v", node+1, err)
	}
	defer response.Body.Close()
	samples := make(map[string]float64)
	scanner := bufio.NewScanner(io.LimitReader(response.Body, 8<<20))
	scanner.Buffer(make([]byte, 64<<10), 1<<20)
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "#") || !strings.HasPrefix(line, "vibedb_") {
			continue
		}
		cut := strings.LastIndexByte(line, ' ')
		if cut < 0 {
			continue
		}
		value, err := strconv.ParseFloat(line[cut+1:], 64)
		if err == nil {
			samples[line[:cut]] = value
		}
	}
	return samples
}

func (c *nodeMemoryCluster) sum(t *testing.T, ctx context.Context, name string) float64 {
	total := 0.0
	for node := range c.metrics {
		total += c.scrape(t, ctx, node)[name]
	}
	return total
}

func (c *nodeMemoryCluster) logPlan(t *testing.T, ctx context.Context, label string) {
	t.Helper()
	for node := range c.metrics {
		m := c.scrape(t, ctx, node)
		t.Logf("node memory %s node=%d bound=%.0f rss=%.0f page_cache_share=%.0f page_cache_charged=%.0f grants_over_share=%.0f query_share=%.0f query_charged=%.0f query_refusals=%.0f raft_charged=%.0f connections_charged=%.0f shed=%.0f trips=%.0f",
			label, node+1, m["vibedb_memory_plan_bound_bytes"], m["vibedb_resource_memory_bytes"],
			m[`vibedb_memory_share_bytes{share="page_cache",mode="enforced"}`],
			m[`vibedb_memory_share_charged_bytes{share="page_cache"}`],
			m["vibedb_memory_page_cache_grants_over_share_bytes"],
			m[`vibedb_memory_share_bytes{share="query",mode="enforced"}`],
			m[`vibedb_memory_share_charged_bytes{share="query"}`],
			m[`vibedb_memory_share_refusals_total{share="query"}`],
			m[`vibedb_memory_share_charged_bytes{share="raft"}`],
			m[`vibedb_memory_share_charged_bytes{share="connections"}`],
			m["vibedb_memory_shed_statements_total"], m["vibedb_memory_shed_trips_total"])
	}
}

func nodeMemoryQuery(ctx context.Context, address, sql string) (fusedPGResult, error) {
	connection, err := fusedOpenDDLWire(ctx, address)
	if err != nil {
		return fusedPGResult{}, err
	}
	defer connection.Close()
	return fusedDDLWireQuery(ctx, connection, sql, true)
}

func nodeMemoryExec(t *testing.T, ctx context.Context, address, sql, tag string) {
	t.Helper()
	var result fusedPGResult
	var err error
	for deadline := time.Now().Add(30 * time.Second); ; {
		result, err = nodeMemoryQuery(ctx, address, sql)
		if err == nil && result.code == "" && strings.HasPrefix(result.tag, tag) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%.80s: %+v %v", sql, result, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func cgroupMemoryLimitForTest() uint64 {
	raw, err := os.ReadFile("/sys/fs/cgroup/memory.max")
	if err != nil {
		return 0
	}
	value, err := strconv.ParseUint(strings.TrimSpace(string(raw)), 10, 64)
	if err != nil {
		return 0
	}
	return value
}

// TestNodeMemoryPlanDevClusterUnderCgroup boots the shipped physical cluster
// with 50 tables under a container memory limit and no explicit bound: every
// node derives its plan from the cgroup limit, opens every table, and
// serves.
func TestNodeMemoryPlanDevClusterUnderCgroup(t *testing.T) {
	if os.Getenv(nodeMemoryProcessEnvironment) != "1" {
		t.Skip("set " + nodeMemoryProcessEnvironment + "=1 for the Linux node memory process qualification")
	}
	if runtime.GOOS != "linux" {
		t.Fatal("node memory qualification requires Linux cgroups")
	}
	limit := cgroupMemoryLimitForTest()
	if limit == 0 {
		t.Fatal("node memory qualification requires a finite cgroup v2 memory.max (run under a container memory limit)")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	cluster := startNodeMemoryCluster(t, ctx, 0, nodeMemoryTables)
	cluster.logPlan(t, ctx, "boot")
	for node := range cluster.metrics {
		m := cluster.scrape(t, ctx, node)
		if bound := m["vibedb_memory_plan_bound_bytes"]; bound != float64(limit-limit/10) {
			t.Fatalf("node %d plan bound %.0f, want 90%% of cgroup limit %d", node+1, bound, limit)
		}
		if m[`vibedb_memory_share_charged_bytes{share="page_cache"}`] <= 0 || m[`vibedb_memory_share_charged_bytes{share="raft"}`] <= 0 {
			t.Fatalf("node %d has no page-cache or raft charge: %v", node+1, m)
		}
	}
	for table := range nodeMemoryTables {
		node := table % len(cluster.pg)
		nodeMemoryExec(t, ctx, cluster.pg[node], fmt.Sprintf("INSERT INTO nm%02d (id, v) VALUES ('k', 'v')", table), "INSERT")
		result, err := nodeMemoryQuery(ctx, cluster.pg[(node+1)%len(cluster.pg)], fmt.Sprintf("SELECT v FROM nm%02d WHERE id = 'k'", table))
		if err != nil || result.code != "" || len(result.rows) != 1 || strings.Trim(result.rows[0][0], `"`) != "v" {
			t.Fatalf("read nm%02d: %+v %v", table, result, err)
		}
	}
	cluster.logPlan(t, ctx, "served")
	overShare := cluster.sum(t, ctx, "vibedb_memory_page_cache_grants_over_share_bytes")
	logged := strings.Contains(cluster.process.Diagnostics(), "page-cache grants exceed the share")
	if overShare > 0 && !logged {
		t.Logf("grants over share %.0f bytes but no log line in the retained supervisor diagnostics", overShare)
	}
	t.Logf("node memory cgroup qualification: cgroup_limit=%d tables=%d open_failures=0 served=true page_cache_grants_over_share=%.0f over_share_logged=%t",
		limit, nodeMemoryTables, overShare, logged)
}

// TestNodeMemoryPlanEnforcesAndSheds derives its memory bound from what this
// machine does, then proves the bound is enforced against real memory.
//
// Calibration runs under calibrationBound (high enough that no load in this
// test trips it, yet with a SharePageCache below total table page-cache
// grants so restart exercises the same Open() clean-page reclamation path as
// enforcement). Written pages enter each node's resident page cache on demand,
// so after each restart settle() scans the fill tables' value column
// (bypassing the O(1) COUNT(*) metadata shortcut) before measuring idle RSS.
// Calibration measures live per-batch RSS growth across fill batches (matching
// enforcement's live writes, adding further rounds if memory stays lean), then
// restarts once more under calibrationBound to measure the post-restart idle
// and loaded baselines: large and point reads on every gateway plus full scans
// of the fill tables.
//
// Enforcement restarts the nodes on the same root with the bound set above
// both the loaded samples and 17/16 of the idle samples (so no node starts
// tripped and the load alone does not trip it) plus 30 batches at the
// measured slope. It runs the same load and writes one batch at a time
// between memory samples until a node trips; the statements running across
// the trip are shed.
//
// Both phases run with GOMEMLIMIT=256MiB. Without it each node derives its Go
// soft limit from its bound, and the calibration bound would let the heap
// grow far past what the same load holds under the enforced bound; the
// derived limit has its own unit tests.
//
// It requires that large statements were shed with SQLSTATE 53200 and point
// reads never were; that a session keeps working after its statement was
// shed; that the gateway retried nothing; that every node's query charge
// returns to zero; and that every outcome is a success or 53200. Every
// SQLSTATE a client saw is counted, and any XX000, transport failure or
// unexplained error fails the test.
func TestNodeMemoryPlanEnforcesAndSheds(t *testing.T) {
	if os.Getenv(nodeMemoryProcessEnvironment) != "1" {
		t.Skip("set " + nodeMemoryProcessEnvironment + "=1 for the Linux node memory process qualification")
	}
	if runtime.GOOS != "linux" {
		t.Fatal("node memory qualification requires Linux RssAnon sampling")
	}
	// calibrationBound keeps the plan and the memory sample on with a watermark
	// well above any load under GOMEMLIMIT=256MiB, while keeping SharePageCache
	// (30% = ~230 MiB) below the cluster's total page-cache grants (~600 MiB) so
	// restart runs the same Open() clean-page reclamation path as enforcement.
	const calibrationBound = 768 << 20
	// An explicit GOMEMLIMIT, honoured in place of the limit each node would
	// derive from its bound, gives both phases the same heap behaviour
	// (without it, calibration idle samples were near 1 GB against about
	// 450 MB under the enforced bound).
	t.Setenv("GOMEMLIMIT", "256MiB")
	cursorLog := filepath.Join(t.TempDir(), "cursor-loss.log")
	if err := os.WriteFile(cursorLog, nil, 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("VIBEDB_QUALIFICATION_CURSOR_DIAGNOSTICS", cursorLog)
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Minute)
	defer cancel()
	cluster := startNodeMemoryCluster(t, ctx, calibrationBound, nodeMemoryFillTables+2)

	// nm00 takes 45 batches of 300 KiB; nm01 holds the 250 rows (1.5 MiB of
	// payload) every large statement returns: under the 4 MiB shard and
	// session result bounds on every delivery path, and over the 1 MiB a
	// statement must hold to be shed.
	payload := strings.Repeat("x", 6<<10)
	batchValues := func(prefix string, batch int, suffix bool) string {
		var values strings.Builder
		for row := range 50 {
			if row > 0 {
				values.WriteByte(',')
			}
			if suffix {
				fmt.Fprintf(&values, "('%s%03d-%02d', '%s%03d%02d')", prefix, batch, row, payload, 999-batch, row)
			} else {
				fmt.Fprintf(&values, "('%s%05d-%02d', '%s')", prefix, batch, row, payload)
			}
		}
		return values.String()
	}
	for batch := 0; batch < 50; batch++ {
		table := "nm00"
		if batch >= 50-nodeMemoryLargeRows/50 {
			table = "nm01"
		}
		nodeMemoryExec(t, ctx, cluster.pg[batch%3], "INSERT INTO "+table+" (id, v) VALUES "+batchValues("", batch, true), "INSERT")
	}
	fillBatches := 0
	fill := func(batches int) {
		for range batches {
			table := fmt.Sprintf("nm%02d", 2+fillBatches%nodeMemoryFillTables)
			nodeMemoryExec(t, ctx, cluster.pg[fillBatches%3], "INSERT INTO "+table+" (id, v) VALUES "+batchValues("f", fillBatches, false), "INSERT")
			fillBatches++
		}
	}
	const largeSQL = "SELECT id, v FROM nm01 ORDER BY v DESC"
	const smallSQL = "SELECT id FROM nm00 WHERE id = '000-00'"
	// fillScanSQL forces a full value scan of the fill table so every row's
	// out-of-line 6 KiB payload is paged into resident PageCache memory rather
	// than answered by the O(1) COUNT(*) metadata fast path.
	fillScanSQL := func(table int) string {
		return fmt.Sprintf("SELECT count(*) FROM nm%02d WHERE v <> ''", 2+table%nodeMemoryFillTables)
	}

	var shedLarge, shedSmall, shedScans, shareRefusals, watermarkRefusals, shardWatermarkRefusals, otherErrors, largeOK, smallOK, scansOK, recovered atomic.Int64
	// messages keeps up to 32 distinct failure texts for the log.
	var messages sync.Map
	var distinctMessages atomic.Int64
	note := func(message string) {
		if _, loaded := messages.LoadOrStore(message, true); !loaded && distinctMessages.Add(1) > 32 {
			messages.Delete(message)
		}
	}
	var histogramMu sync.Mutex
	histogram := map[string]int64{}
	count := func(state string) {
		histogramMu.Lock()
		histogram[state]++
		histogramMu.Unlock()
	}
	const (
		kindSmall = iota
		kindLarge
		kindScan
	)
	// statement runs one statement on the worker's session and classifies
	// it. It reports whether the session is still usable.
	statement := func(connection net.Conn, kind, scan int) bool {
		sql, rows := smallSQL, 1
		switch kind {
		case kindLarge:
			sql, rows = largeSQL, nodeMemoryLargeRows
		case kindScan:
			sql = fillScanSQL(scan)
		}
		result, err := nodeMemoryWireQuery(ctx, connection, sql)
		switch {
		case err != nil:
			count("transport")
			note("transport " + err.Error())
			return false
		case result.code == "":
			count("ok")
		default:
			count(result.code)
		}
		switch {
		case result.code == "" && result.rows != rows:
			otherErrors.Add(1)
			note(fmt.Sprintf("short result: kind=%d rows=%d", kind, result.rows))
		case result.code == "":
			[]*atomic.Int64{&smallOK, &largeOK, &scansOK}[kind].Add(1)
		case result.code == "53200" && strings.Contains(result.message, "shed node memory"):
			[]*atomic.Int64{&shedSmall, &shedLarge, &shedScans}[kind].Add(1)
			// The session keeps working after its statement was shed.
			follow, followErr := nodeMemoryWireQuery(ctx, connection, "SELECT 1")
			if followErr == nil && follow.code == "" && follow.rows == 1 {
				recovered.Add(1)
			}
		case result.code == "53200" && strings.Contains(result.message, "node query memory share"):
			shareRefusals.Add(1)
		case result.code == "53200" && strings.Contains(result.message, "memory ceiling exceeded"):
			// The process watermark refused admission, at this gateway or at
			// a shard it dispatched to; nothing ran.
			watermarkRefusals.Add(1)
			if strings.Contains(result.message, "replicated shard refused the request") {
				shardWatermarkRefusals.Add(1)
			}
		default:
			otherErrors.Add(1)
			note(result.code + " " + result.message)
		}
		return true
	}
	// load runs the qualification load until the returned stop is called:
	// per gateway two large readers, one point reader and one scanner, each
	// on one session (reconnecting per statement would churn past the
	// endpoint's 16-session limit).
	load := func() (stop func()) {
		runCtx, cancel := context.WithCancel(ctx)
		var workers sync.WaitGroup
		for worker := range 4 * len(cluster.pg) {
			workers.Add(1)
			go func() {
				defer workers.Done()
				kind := []int{kindLarge, kindLarge, kindSmall, kindScan}[worker/len(cluster.pg)]
				connection, err := fusedOpenDDLWire(ctx, cluster.pg[worker%len(cluster.pg)])
				if err != nil {
					count("startup_failed")
					note("startup " + err.Error())
					return
				}
				defer func() { _ = connection.Close() }()
				for scan := worker; runCtx.Err() == nil && statement(connection, kind, scan); scan++ {
				}
			}()
		}
		return func() { cancel(); workers.Wait() }
	}
	// settle waits after a restart until every gateway serves each statement
	// kind: the first statements after a restart can still meet the routing
	// generation being republished (40001 after the gateway's own retries),
	// which is not what this test measures.
	settle := func() {
		probes := make([]string, 0, nodeMemoryFillTables+2)
		probes = append(probes, smallSQL, largeSQL)
		for table := range nodeMemoryFillTables {
			probes = append(probes, fillScanSQL(table))
		}
		for _, address := range cluster.pg {
			for _, sql := range probes {
				for attempt := 0; ; attempt++ {
					var result nodeMemoryWireResult
					connection, err := fusedOpenDDLWire(ctx, address)
					if err == nil {
						result, err = nodeMemoryWireQuery(ctx, connection, sql)
						_ = connection.Close()
					}
					if err == nil && result.code == "" {
						break
					}
					if attempt == 300 {
						t.Fatalf("%s on %s did not settle after restart: %+v %v", sql, address, result, err)
					}
					time.Sleep(100 * time.Millisecond)
				}
			}
		}
	}
	rss := func() []float64 {
		// Every scrape refreshes the node's memory sample (at most once per
		// 250 ms sample interval).
		samples := make([]float64, len(cluster.pg))
		for node := range cluster.pg {
			samples[node] = cluster.scrape(t, ctx, node)["vibedb_resource_memory_bytes"]
		}
		return samples
	}
	// steady samples every node until no node's highest sample has grown by
	// more than 2 MiB across 10 consecutive samples, and returns each node's
	// highest sample. It stops after 400 samples either way.
	steady := func(label string) []float64 {
		highest := rss()
		quiet := 0
		for samples := 1; quiet < 10 && samples < 400; samples++ {
			time.Sleep(300 * time.Millisecond)
			grew := false
			for node, sample := range rss() {
				if sample > highest[node]+2<<20 {
					grew = true
				}
				highest[node] = max(highest[node], sample)
			}
			if grew {
				quiet = 0
			} else {
				quiet++
			}
		}
		t.Logf("calibration %s: rss=%.0f", label, highest)
		return highest
	}

	// Calibration. First measure the live per-batch RSS slope (without an
	// intervening restart, matching how enforcement writes fill batches one at a
	// time). If 100 live fill batches do not yet raise max RSS by at least
	// 8 MiB, append additional rounds. Then restart once more under
	// calibrationBound to measure the exact post-restart idle and loaded
	// baselines (after Open() clean-page reclamation and settle()'s fillScanSQL
	// warmup) that enforcement starts from.
	fill(100)
	cluster.restart(t, ctx, calibrationBound)
	settle()
	idleBefore := steady(fmt.Sprintf("idle after %d fill batches", fillBatches))
	baseFillBatches := fillBatches
	const (
		slopeBatches    = 100
		maxSlopeRounds  = 3
		minPressureGain = 8 << 20
	)
	var (
		afterFill []float64
		slope     float64
		gain      float64
	)
	for round := range maxSlopeRounds {
		fill(slopeBatches)
		afterFill = steady(fmt.Sprintf("live after %d fill batches", fillBatches))
		measuredBatches := float64(fillBatches - baseFillBatches)
		gain = 0
		slope = 0
		for node := range afterFill {
			delta := afterFill[node] - idleBefore[node]
			if delta > gain {
				gain = delta
				slope = delta / measuredBatches
			}
		}
		if gain >= minPressureGain {
			break
		}
		if round+1 < maxSlopeRounds {
			t.Logf("calibration round %d/%d: %d live fill batches raised max memory by %.0f bytes (%.0f -> %.0f), adding %d more batches",
				round+1, maxSlopeRounds, fillBatches-baseFillBatches, gain, idleBefore, afterFill, slopeBatches)
		}
	}
	cluster.restart(t, ctx, calibrationBound)
	settle()
	cluster.logPlan(t, ctx, "calibration")
	idle := steady(fmt.Sprintf("post-restart idle after %d fill batches", fillBatches))
	stopCalibration := load()
	loaded := steady("loaded")
	stopCalibration()
	if trips := cluster.sum(t, ctx, "vibedb_memory_shed_trips_total"); trips != 0 {
		t.Fatalf("calibration bound %d tripped %.0f times during calibration (idle=%.0f loaded=%.0f)",
			calibrationBound, trips, idle, loaded)
	}
	if gain < minPressureGain {
		t.Fatalf("cannot create memory pressure on this machine: %d live fill batches raised memory from %.0f to %.0f",
			fillBatches-baseFillBatches, idleBefore, afterFill)
	}
	// The bound sits above everything the load alone reached and above every
	// idle sample by more than the 1/16 clear band, so no node starts tripped
	// and the load alone does not trip it; 30 more batches at the measured
	// slope cross it.
	const crossingBatches = 30
	bound := uint64(max(slices.Max(loaded), slices.Max(idle)*17/16) + crossingBatches*slope)
	plan := nodemem.PlanFor(bound)
	t.Logf("calibrated bound %d: idle=%.0f loaded=%.0f slope=%.0f bytes/batch, clear %d, fill batches %d",
		bound, idle, loaded, slope, plan.ClearBytes(), fillBatches)

	// Enforcement: the same root, the calibrated bound, the same load, and
	// one fill batch at a time between samples until a node trips and the
	// statements running across the trip are shed.
	cluster.restart(t, ctx, bound)
	settle()
	retryCounts := func() (total, cursor, fence float64) {
		for node := range cluster.metrics {
			m := cluster.scrape(t, ctx, node)
			total += m["vibedb_gateway_retries_total"]
			cursor += m["vibedb_gateway_cursor_retries_total"]
			fence += m["vibedb_gateway_fence_retries_total"]
		}
		return
	}
	retriesBefore, cursorBefore, fenceBefore := retryCounts()
	cluster.logPlan(t, ctx, "enforced")
	stop := load()
	// enforceFill writes one batch, once: a refusal is the watermark of the
	// leader it reached.
	enforceFill := func() {
		connection, err := fusedOpenDDLWire(ctx, cluster.pg[fillBatches%len(cluster.pg)])
		if err != nil {
			count("fill_startup_failed")
			note("fill startup " + err.Error())
			return
		}
		defer connection.Close()
		table := fmt.Sprintf("nm%02d", 2+fillBatches%nodeMemoryFillTables)
		result, err := nodeMemoryWireQuery(ctx, connection, "INSERT INTO "+table+" (id, v) VALUES "+batchValues("f", fillBatches, false))
		fillBatches++
		switch {
		case err != nil:
			count("fill_transport")
			note("fill transport " + err.Error())
		case result.code == "":
			count("ok")
		default:
			count(result.code)
			if result.code != "53200" ||
				(!strings.Contains(result.message, "memory ceiling exceeded") &&
					!strings.Contains(result.message, "node raft memory share")) {
				otherErrors.Add(1)
				note("fill " + result.code + " " + result.message)
			}
		}
	}
	enforceStart := fillBatches
	for samples := 0; ; samples++ {
		trips := cluster.sum(t, ctx, "vibedb_memory_shed_trips_total")
		sheds := cluster.sum(t, ctx, "vibedb_memory_shed_statements_total")
		if sheds != 0 && shedLarge.Load()+shedScans.Load() != 0 {
			t.Logf("shed after %d samples and %d enforcement fill batches (%d predicted): trips=%.0f node_sheds=%.0f",
				samples, fillBatches-enforceStart, crossingBatches, trips, sheds)
			cluster.logPlan(t, ctx, "shed")
			break
		}
		const maxEnforceBatches = 10 * crossingBatches
		if fillBatches-enforceStart > maxEnforceBatches && samples > 1000 {
			cluster.logPlan(t, ctx, "no-shed")
			t.Errorf("no statement was shed after %d enforcement fill batches, %dx the %d predicted (trips=%.0f)",
				fillBatches-enforceStart, maxEnforceBatches/crossingBatches, crossingBatches, trips)
			break
		}
		// Between batches every node samples twice more under the running
		// load, so a peak of that load crosses the watermark rather than a
		// batch alone; no batch is written while any node is shedding.
		if samples%3 == 2 {
			shedding := false
			for node := range cluster.pg {
				shedding = shedding || cluster.scrape(t, ctx, node)["vibedb_memory_shedding"] != 0
			}
			if !shedding {
				enforceFill()
			}
		}
		time.Sleep(300 * time.Millisecond)
	}
	stop()

	messages.Range(func(key, _ any) bool {
		t.Logf("other error: %v", key)
		return true
	})
	states := make([]string, 0, len(histogram))
	for state := range histogram {
		states = append(states, state)
	}
	slices.Sort(states)
	var line strings.Builder
	for _, state := range states {
		fmt.Fprintf(&line, " %s=%d", state, histogram[state])
	}
	t.Logf("node memory process SQLSTATE histogram:%s", line.String())
	cluster.logPlan(t, ctx, "after-load")
	// Charges return to zero once every statement has ended.
	deadline := time.Now().Add(30 * time.Second)
	for cluster.sum(t, ctx, `vibedb_memory_share_charged_bytes{share="query"}`) != 0 {
		if time.Now().After(deadline) {
			cluster.logPlan(t, ctx, "stuck")
			t.Fatal("query charge did not return to zero")
		}
		time.Sleep(200 * time.Millisecond)
	}
	nodeSheds := cluster.sum(t, ctx, "vibedb_memory_shed_statements_total")
	nodeTrips := cluster.sum(t, ctx, "vibedb_memory_shed_trips_total")
	nodeRefusals := cluster.sum(t, ctx, `vibedb_memory_share_refusals_total{share="query"}`)
	total, cursor, fence := retryCounts()
	retries := total - retriesBefore
	t.Logf("node memory process: bound=%d idle=%.0f loaded=%.0f slope=%.0f fill_batches=%d trips=%.0f large_ok=%d small_ok=%d scans_ok=%d shed_large=%d shed_scans=%d shed_small=%d share_refusals=%d watermark_refusals=%d shard_watermark_refusals=%d other_errors=%d recovered_sessions=%d node_sheds=%.0f node_query_refusals=%.0f gateway_retries=%.0f",
		bound, idle, loaded, slope, fillBatches, nodeTrips, largeOK.Load(), smallOK.Load(), scansOK.Load(), shedLarge.Load(), shedScans.Load(), shedSmall.Load(), shareRefusals.Load(),
		watermarkRefusals.Load(), shardWatermarkRefusals.Load(), otherErrors.Load(), recovered.Load(), nodeSheds, nodeRefusals, retries)
	for state, n := range histogram {
		if state != "ok" && state != "53200" {
			t.Errorf("%d statements ended %s", n, state)
		}
	}
	if otherErrors.Load() != 0 {
		t.Errorf("%d statements failed outside the expected classes", otherErrors.Load())
	}
	if nodeTrips == 0 {
		t.Error("no node tripped")
	}
	// At the trip the ledger sheds registered statements until the query
	// charge is at most half its charge at the trip, so at least one running
	// statement holding 1 MiB or more is shed whenever one is running; the
	// qualification keeps six large readers running on every trip.
	if shedLarge.Load()+shedScans.Load() < 1 {
		t.Error("no large statement was shed")
	}
	if shedSmall.Load() != 0 {
		t.Errorf("%d point reads were shed", shedSmall.Load())
	}
	if smallOK.Load() == 0 || largeOK.Load() == 0 {
		t.Errorf("small_ok=%d large_ok=%d: statements must complete below the watermark", smallOK.Load(), largeOK.Load())
	}
	// A statement can hold a gateway session reservation and a shard
	// reservation on the same node, and both can be shed; every shed a client
	// saw was shed by a node.
	if nodeSheds < float64(shedLarge.Load()+shedScans.Load()) {
		t.Errorf("clients saw %d sheds, nodes shed only %.0f statements", shedLarge.Load()+shedScans.Load(), nodeSheds)
	}
	// A shed or refused shard statement is not re-run on another replica.
	if retries != 0 {
		if samples, err := os.ReadFile(cursorLog); err != nil {
			t.Errorf("reading cursor diagnostics: %v", err)
		} else if len(samples) != 0 {
			t.Logf("cursor loss samples:\n%s", samples)
		}
		t.Errorf("gateway retried %.0f operations (lost cursor %.0f, serving fence %.0f, stale route %.0f)", retries, cursor-cursorBefore, fence-fenceBefore, retries-(cursor-cursorBefore)-(fence-fenceBefore))
	}
	if recovered.Load() != shedLarge.Load()+shedScans.Load() {
		t.Errorf("%d of %d shed sessions kept working", recovered.Load(), shedLarge.Load()+shedScans.Load())
	}
}

// nodeMemoryWireResult is one extended-protocol statement's outcome: its
// SQLSTATE and message on failure, else its command tag and DataRow count.
type nodeMemoryWireResult struct {
	tag, code, message string
	rows               int
}

// nodeMemoryWireQuery runs one statement and counts its rows without
// retaining them, so a large result is read to completion as a client would
// (the shared fixture reader caps results at 32 rows).
func nodeMemoryWireQuery(ctx context.Context, connection net.Conn, sql string) (nodeMemoryWireResult, error) {
	var result nodeMemoryWireResult
	stopCancellation := context.AfterFunc(ctx, func() { _ = connection.Close() })
	defer stopCancellation()
	if err := connection.SetDeadline(minFusedDeadline(ctx, time.Now().Add(30*time.Second))); err != nil {
		return result, err
	}
	var packet []byte
	frame := func(tag byte, payload []byte) {
		packet = append(packet, tag)
		packet = binary.BigEndian.AppendUint32(packet, uint32(len(payload)+4))
		packet = append(packet, payload...)
	}
	parse := append([]byte{0}, sql...)
	frame('P', append(parse, 0, 0, 0))
	frame('B', []byte{0, 0, 0, 0, 0, 0, 0, 0})
	frame('D', []byte{'P', 0})
	frame('E', []byte{0, 0, 0, 0, 0})
	frame('S', nil)
	if _, err := connection.Write(packet); err != nil {
		return result, err
	}
	reader := bufio.NewReader(connection)
	var payload []byte
	for {
		var header [5]byte
		if _, err := io.ReadFull(reader, header[:]); err != nil {
			return result, err
		}
		size := int(binary.BigEndian.Uint32(header[1:])) - 4
		if size < 0 || size > 64<<20 {
			return result, fmt.Errorf("invalid PostgreSQL message size %d", size)
		}
		if cap(payload) < size {
			payload = make([]byte, size)
		}
		payload = payload[:size]
		if _, err := io.ReadFull(reader, payload); err != nil {
			return result, err
		}
		switch header[0] {
		case 'Z':
			return result, nil
		case 'D':
			result.rows++
		case 'C':
			result.tag = strings.TrimSuffix(string(payload), "\x00")
		case 'E':
			for fields := payload; len(fields) > 1; {
				end := bytes.IndexByte(fields[1:], 0)
				if end < 0 {
					return result, errors.New("invalid PostgreSQL ErrorResponse")
				}
				switch fields[0] {
				case 'C':
					result.code = string(fields[1 : 1+end])
				case 'M':
					result.message = string(fields[1 : 1+end])
				}
				fields = fields[end+2:]
			}
		}
	}
}
