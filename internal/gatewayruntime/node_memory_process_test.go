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

	"github.com/thesyncim/vibedb/internal/rf3testfixture"
)

const nodeMemoryProcessEnvironment = "VIBEDB_NODE_MEMORY_PROCESS_E2E"

// nodeMemoryLargeRows is the row count of nm01, which every large statement
// returns in full.
const nodeMemoryLargeRows = 300

// nodeMemoryTables is how many tables the qualification cluster hosts: each
// table is one RF3 group with its own collections on every physical node.
const nodeMemoryTables = 50

type nodeMemoryCluster struct {
	process  *fusedSupervisorProcess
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
		pg:       append([]string(nil), reservation.Addresses[:3]...),
		metrics:  append([]string(nil), reservation.Addresses[3:]...),
		stateDir: filepath.Join(root, "state"),
	}
	if err := reservation.Close(); err != nil {
		t.Fatal(err)
	}
	args := []string{
		"cluster", "dev", "--replicas", "3", "--physical-nodes", "3", "--root", cluster.stateDir,
		"--diagnostics-on-exit", "--shard-binary", shardBinary,
		"--pg-listens", strings.Join(cluster.pg, ","),
		"--metrics-http-listens", strings.Join(cluster.metrics, ","),
	}
	if nodeBound != 0 {
		args = append(args, "--node-max-memory-bytes", strconv.FormatUint(nodeBound, 10))
	}
	cluster.process, err = startFusedSupervisor(vibedbBinary, args)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if err := cluster.process.Stop(stopCtx); err != nil {
			t.Errorf("supervisor cleanup: %v", err)
		}
		if t.Failed() {
			t.Logf("supervisor diagnostics:\n%s", cluster.process.Diagnostics())
		}
	})
	if err := cluster.process.WaitReady(ctx, "VibeDB development RF3 physical cluster ready:"); err != nil {
		t.Fatalf("startup: %v\n%s", err, cluster.process.Diagnostics())
	}
	// Tables are created over PostgreSQL DDL after readiness: each is one RF3
	// group with its own collections on every physical node.
	for table := range tables {
		nodeMemoryExec(t, ctx, cluster.pg[0],
			fmt.Sprintf("CREATE TABLE nm%02d (id TEXT PRIMARY KEY, v TEXT NOT NULL)", table), "CREATE TABLE")
	}
	return cluster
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
// node derives its plan from the cgroup limit, opens every collection, and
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

// TestNodeMemoryPlanEnforcesAndSheds runs concurrent large sorts against a
// cluster whose nodes have an explicit low bound. It requires that statements
// are shed with SQLSTATE 53200 and the shed message, that small statements are
// never shed, that every shed reached the client exactly once (the gateway did
// not retry it on another replica), that a session keeps working after its
// statement failed, and that every node's query charge returns to zero. It
// counts every SQLSTATE a client saw: memory pressure must reach clients only
// as resource states (53200 for a shed, a share refusal, or a tripped memory
// watermark, wherever in the cluster it tripped), never as XX000.
func TestNodeMemoryPlanEnforcesAndSheds(t *testing.T) {
	if os.Getenv(nodeMemoryProcessEnvironment) != "1" {
		t.Skip("set " + nodeMemoryProcessEnvironment + "=1 for the Linux node memory process qualification")
	}
	if runtime.GOOS != "linux" {
		t.Fatal("node memory qualification requires Linux RssAnon sampling")
	}
	bound := uint64(260_000_000)
	if raw := os.Getenv("VIBEDB_NODE_MEMORY_BOUND"); raw != "" {
		parsed, err := strconv.ParseUint(raw, 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		bound = parsed
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	cluster := startNodeMemoryCluster(t, ctx, bound, 2)
	cluster.logPlan(t, ctx, "boot")

	// nm00 takes 13 MiB of 300 KiB batches: its collections may hold only
	// their minimum page-cache grant, which must not change which batches
	// they accept. nm01 carries the 1.9 MiB every large statement returns.
	payload := strings.Repeat("x", 6<<10)
	for batch := 0; batch < 50; batch++ {
		var values strings.Builder
		for row := range 50 {
			if row > 0 {
				values.WriteByte(',')
			}
			fmt.Fprintf(&values, "('%03d-%02d', '%s%03d%02d')", batch, row, payload, 999-batch, row)
		}
		table := "nm00"
		if batch >= 44 {
			table = "nm01"
		}
		nodeMemoryExec(t, ctx, cluster.pg[batch%3], "INSERT INTO "+table+" (id, v) VALUES "+values.String(), "INSERT")
	}
	cluster.logPlan(t, ctx, "loaded")

	const largeWorkers, smallWorkers = 12, 4
	var shedLarge, shedSmall, shareRefusals, watermarkRefusals, shardWatermarkRefusals, otherErrors, largeOK, smallOK, recovered atomic.Int64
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
	runCtx, stop := context.WithTimeout(ctx, 90*time.Second)
	defer stop()
	var workers sync.WaitGroup
	for worker := range largeWorkers + smallWorkers {
		workers.Add(1)
		go func() {
			defer workers.Done()
			large := worker < largeWorkers
			address := cluster.pg[worker%3]
			for runCtx.Err() == nil {
				connection, err := fusedOpenDDLWire(ctx, address)
				if err != nil {
					// A failed session start is counted too, under its
					// startup SQLSTATE when the server sent one.
					state := "startup_transport"
					if _, rest, ok := strings.Cut(err.Error(), "PostgreSQL startup "); ok && len(rest) >= 5 {
						state = rest[:5]
					}
					histogramMu.Lock()
					histogram[state]++
					histogramMu.Unlock()
					if runCtx.Err() == nil {
						note("startup " + err.Error())
					}
					continue
				}
				sql := "SELECT id FROM nm00 WHERE id = '000-00'"
				if large {
					sql = "SELECT id, v FROM nm01 ORDER BY v DESC"
				}
				result, err := nodeMemoryWireQuery(ctx, connection, sql)
				state := result.code
				switch {
				case err != nil:
					state = "transport"
					if runCtx.Err() == nil {
						note("transport " + err.Error())
					}
				case state == "":
					state = "ok"
				}
				histogramMu.Lock()
				histogram[state]++
				histogramMu.Unlock()
				followUp := false
				switch {
				case err != nil:
				case result.code == "" && large && result.rows != nodeMemoryLargeRows,
					result.code == "" && !large && result.rows != 1:
					otherErrors.Add(1)
					note(fmt.Sprintf("short result: large=%t rows=%d", large, result.rows))
				case result.code == "":
					if large {
						largeOK.Add(1)
					} else {
						smallOK.Add(1)
					}
				case result.code == "53200" && strings.Contains(result.message, "shed node memory"):
					if large {
						shedLarge.Add(1)
					} else {
						shedSmall.Add(1)
					}
					followUp = true
				case result.code == "53200" && strings.Contains(result.message, "node query memory share"):
					shareRefusals.Add(1)
					followUp = true
				case result.code == "53200" && strings.Contains(result.message, "memory ceiling exceeded"):
					// The process watermark refused admission, at this gateway
					// or at a shard it dispatched to; nothing ran.
					watermarkRefusals.Add(1)
					if strings.Contains(result.message, "replicated shard refused the request") {
						// The typed refusal of a shard's dispatch gate, socket or
						// in process, not this gateway's own admission.
						shardWatermarkRefusals.Add(1)
					}
				default:
					otherErrors.Add(1)
					note(result.code + " " + result.message)
				}
				if followUp {
					// The session keeps working after its statement failed.
					follow, followErr := nodeMemoryWireQuery(ctx, connection, "SELECT 1")
					if followErr == nil && follow.code == "" && follow.rows == 1 {
						recovered.Add(1)
					}
				}
				_ = connection.Close()
			}
		}()
	}
	workers.Wait()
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
	if histogram["XX000"] != 0 {
		t.Fatalf("%d statements failed with XX000 under memory pressure", histogram["XX000"])
	}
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
	nodeRefusals := cluster.sum(t, ctx, `vibedb_memory_share_refusals_total{share="query"}`)
	retries := cluster.sum(t, ctx, "vibedb_gateway_retries_total")
	t.Logf("node memory process: bound=%d large_ok=%d small_ok=%d shed_large=%d shed_small=%d share_refusals=%d watermark_refusals=%d shard_watermark_refusals=%d other_errors=%d recovered_sessions=%d node_sheds=%.0f node_query_refusals=%.0f gateway_retries=%.0f",
		bound, largeOK.Load(), smallOK.Load(), shedLarge.Load(), shedSmall.Load(), shareRefusals.Load(),
		watermarkRefusals.Load(), shardWatermarkRefusals.Load(), otherErrors.Load(), recovered.Load(), nodeSheds, nodeRefusals, retries)
	if shedLarge.Load() == 0 {
		t.Fatal("no large statement was shed")
	}
	if shedSmall.Load() != 0 {
		t.Fatalf("%d small statements were shed", shedSmall.Load())
	}
	if smallOK.Load() == 0 {
		t.Fatal("no small statement completed")
	}
	// A statement can hold a gateway session reservation and a shard
	// reservation on the same node, and both can be shed; every shed a client
	// saw was shed by a node.
	if nodeSheds < float64(shedLarge.Load()) {
		t.Fatalf("clients saw %d sheds, nodes shed only %.0f statements", shedLarge.Load(), nodeSheds)
	}
	// A shed shard statement is not re-run on another replica: a re-run would
	// have succeeded or been shed again, and the gateway reports no retries.
	if retries != 0 {
		t.Fatalf("gateway retried %.0f operations", retries)
	}
	if recovered.Load() != shedLarge.Load()+shareRefusals.Load() {
		t.Fatalf("%d of %d failed sessions kept working", recovered.Load(), shedLarge.Load()+shareRefusals.Load())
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
