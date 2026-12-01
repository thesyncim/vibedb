//go:build linux

package gatewayruntime

import (
	"bufio"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicacontrol"
	"github.com/thesyncim/vibedb/internal/rf3testfixture"
	"github.com/thesyncim/vibedb/internal/servicetls"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson"
)

const staleReadProcessEnvironment = "VIBEDB_STALE_READ_RF3_PROCESS_E2E"

const (
	staleReadTable     = "stale_probe"
	staleReadStaleness = 2 * time.Second
	// staleReadFreshness is the documented ReadStale bound: a read is at
	// least as fresh as its cut, within staleness plus the maximum offset.
	staleReadFreshness = staleReadStaleness + hlc.DefaultMaxOffset
	// Two plain writers and one follower-policy read-your-write writer.
	staleReadWriters   = 3
	staleReadRYWWriter = 3
	staleReadIDBase    = 1_000_000
)

// TestStaleReadRF3ProcessQualification drives bounded-staleness and
// linearizable follower reads through the shipped `vibedb cluster dev`
// physical-node binary over PostgreSQL wire. Every stale result is checked
// against a freshness oracle built from client-observed invoke and
// acknowledgement times; served paths are proved by the frontend's
// /metrics counters, never by timing. The node that leads the table's group
// is SIGSTOPped while writers keep running, then SIGCONTed, and the cluster
// must converge to an exact final state.
func TestStaleReadRF3ProcessQualification(t *testing.T) {
	if os.Getenv(staleReadProcessEnvironment) != "1" {
		t.Skip("set " + staleReadProcessEnvironment + "=1 for the Linux bounded-staleness process qualification")
	}
	if runtime.GOOS != "linux" {
		t.Fatal("bounded-staleness process qualification requires Linux /proc and SIGSTOP")
	}
	if testing.Short() {
		t.Fatal("bounded-staleness process qualification cannot run in short mode")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Minute)
	defer cancel()
	bin := t.TempDir()
	vibedbBinary := filepath.Join(bin, "vibedb")
	shardBinary := filepath.Join(bin, "vibedb-shard")
	replicaProcessBuild(t, ctx, vibedbBinary, "./cmd/vibedb")
	replicaProcessBuild(t, ctx, shardBinary, "./cmd/vibedb-shard")

	// Short root: the persisted Unix DDL socket must fit sockaddr_un.
	root, err := os.MkdirTemp("", "sr-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(root); err != nil {
			t.Errorf("remove owned fixture root: %v", err)
		}
	})
	state := filepath.Join(root, "state")
	reservation, err := rf3testfixture.ReserveLoopbackAddresses(6)
	if err != nil {
		t.Fatalf("reserve endpoints: %v", err)
	}
	pgListens := append([]string(nil), reservation.Addresses[:3]...)
	metricsListens := append([]string(nil), reservation.Addresses[3:]...)
	if err := reservation.Close(); err != nil {
		t.Fatalf("release endpoints: %v", err)
	}
	process, err := startFusedSupervisor(vibedbBinary, []string{
		"cluster", "dev", "--replicas", "3", "--physical-nodes", "3", "--root", state,
		"--diagnostics-on-exit", "--shard-binary", shardBinary,
		"--pg-listens", strings.Join(pgListens, ","),
		"--metrics-http-listens", strings.Join(metricsListens, ","),
	})
	if err != nil {
		t.Fatalf("start supervisor: %v", err)
	}
	var thaw func() error
	t.Cleanup(func() {
		if thaw != nil {
			_ = thaw()
		}
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer stopCancel()
		if err := process.Stop(stopCtx); err != nil {
			t.Errorf("bounded supervisor cleanup: %v", err)
		}
		if t.Failed() {
			t.Logf("supervisor diagnostics:\n%s", process.Diagnostics())
		}
	})
	if err := process.WaitReady(ctx, "VibeDB development RF3 physical cluster ready:"); err != nil {
		t.Fatalf("startup: %v\n%s", err, process.Diagnostics())
	}
	cluster, _ := fusedReadProcessCluster(t, state)
	if cluster.PhysicalNodes != 3 || len(cluster.NodeManifests) != 3 {
		t.Fatalf("cluster manifest topology=%+v", cluster)
	}
	children := staleReadServingChildren(t, process, shardBinary, cluster, metricsListens)

	ddl, err := fusedOpenDDLWire(ctx, pgListens[0])
	if err != nil {
		t.Fatalf("open DDL frontend: %v", err)
	}
	result, queryErr := fusedDDLWireQuery(ctx, ddl,
		"CREATE TABLE "+staleReadTable+" (id INTEGER PRIMARY KEY, writer INTEGER NOT NULL)", true)
	closeErr := ddl.Close()
	if queryErr != nil || result.code != "" || result.tag != "CREATE TABLE" || closeErr != nil {
		t.Fatalf("CREATE TABLE: result=%+v query=%v close=%v", result, queryErr, closeErr)
	}
	// Each frontend must serve the empty table before the leader is probed:
	// the DDL supervisor publishes the inventory before every SIGHUP reload.
	empty := [staleReadWriters + 1]int{}
	for _, address := range pgListens {
		staleReadAwaitExact(t, ctx, address, "strong", empty)
	}

	// The test's sessions use a frontend that does not host the group's
	// leader, so freezing the leader's node never freezes the session.
	leader := staleReadGroupLeader(t, ctx, cluster, staleReadTable, -1)
	frontend := 0
	if leader == 0 {
		frontend = 1
	}
	t.Logf("stale read RF3: table group leader on physical node %d; sessions on node %d", leader+1, frontend+1)
	// Writers finish their in-flight row under ackCtx after runCtx stops, so
	// no outcome stays unknown; a failing test cancels both.
	ackCtx, cancelAck := context.WithCancel(ctx)
	defer cancelAck()
	h := &staleReadHarness{t: t, address: pgListens[frontend], metrics: metricsListens[frontend], ackCtx: ackCtx}
	baseline := h.scrape(ctx)

	runCtx, stopRun := context.WithCancel(ctx)
	var workers sync.WaitGroup
	defer func() {
		stopRun()
		if t.Failed() {
			cancelAck()
		}
		workers.Wait()
	}()
	for writer := 1; writer <= staleReadWriters; writer++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			h.write(runCtx, writer)
		}()
	}
	workers.Add(1)
	go func() {
		defer workers.Done()
		h.staleRead(runCtx)
	}()

	// Phase 1: concurrent writers. Follower-policy reads observe their own
	// writes and are served by a follower; stale reads hold the oracle.
	h.setPhase(staleReadPhaseWarm)
	h.await(ctx, 90*time.Second, "warm follower and stale reads", func(m gateway.ReplicatedReadServingSnapshot) (bool, string) {
		ryw, stale := h.stats[staleReadPhaseWarm].rywOK.Load(), h.stats[staleReadPhaseWarm].staleOK.Load()
		served := m.FollowerServedFollower - baseline.FollowerServedFollower
		return ryw >= 20 && stale >= 20 && served > 0, fmt.Sprintf("ryw=%d stale=%d follower_served=%d", ryw, stale, served)
	})
	warm := h.scrape(ctx)

	// Phase 2: writes quiesce. Stale reads are eventually served by a
	// follower at its closed timestamp, and soon return every acknowledged
	// row: the oracle forces it once staleness plus offset has elapsed.
	h.pause(ctx)
	quiesced := h.scrape(ctx)
	quiescedAt := time.Now()
	h.setPhase(staleReadPhaseQuiesce)
	h.await(ctx, 60*time.Second, "quiesced stale reads served by a follower and complete", func(m gateway.ReplicatedReadServingSnapshot) (bool, string) {
		closed := m.StaleFollowerClosed - quiesced.StaleFollowerClosed
		complete := h.completeAfter.Load() > quiescedAt.UnixNano()
		return closed > 0 && complete, fmt.Sprintf("follower_closed=%d complete=%t", closed, complete)
	})
	quiesceEnd := h.scrape(ctx)

	// Phase 3: writers resume and the leader's node is frozen.
	h.resume()
	h.setPhase(staleReadPhaseResumed)
	h.await(ctx, 60*time.Second, "writes resumed", func(gateway.ReplicatedReadServingSnapshot) (bool, string) {
		acks := h.stats[staleReadPhaseResumed].writeAcks.Load()
		return acks >= 10, fmt.Sprintf("acks=%d", acks)
	})
	if current := staleReadGroupLeader(t, ctx, cluster, staleReadTable, -1); current != leader {
		t.Fatalf("group leader moved from node %d to node %d before the freeze", leader+1, current+1)
	}
	victim := children[leader]
	if err := fusedSignalExact(victim, syscall.SIGSTOP); err != nil {
		t.Fatalf("SIGSTOP node %d: %v", leader+1, err)
	}
	thawed := false
	thaw = func() error {
		if thawed {
			return nil
		}
		thawed = true
		return fusedSignalExact(victim, syscall.SIGCONT)
	}
	if err := waitFusedProcessState(ctx, victim, 'T', nil); err != nil {
		t.Fatalf("node %d did not stop: %v", leader+1, err)
	}
	// Baseline and phase start only once the node is proved stopped, so no
	// read or write sent before the freeze counts toward it.
	frozenAt := time.Now()
	beforeFreeze := h.scrape(ctx)
	h.setPhase(staleReadPhaseFrozen)
	h.await(ctx, 120*time.Second, "stale reads while the leader's node is frozen", func(m gateway.ReplicatedReadServingSnapshot) (bool, string) {
		closed := m.StaleFollowerClosed - beforeFreeze.StaleFollowerClosed
		postWindow := h.lastStaleSend.Load() > frozenAt.Add(staleReadFreshness+time.Second).UnixNano() &&
			h.postWindowOK.Load()
		acks := h.stats[staleReadPhaseFrozen].writeAcks.Load()
		return closed > 0 && postWindow && acks > 0,
			fmt.Sprintf("follower_closed=%d post_window_read=%t write_acks=%d", closed, postWindow, acks)
	})
	if err := staleReadRequireState(victim, 'T'); err != nil {
		t.Fatalf("frozen node: %v", err)
	}
	frozen := h.scrape(ctx)

	// Phase 4: thaw. Follower-policy reads again read their own writes,
	// served by a follower, and stale reads are again served at a closed
	// timestamp.
	h.setPhase(staleReadPhaseThawed)
	frozenFor := time.Since(frozenAt)
	if err := thaw(); err != nil {
		t.Fatalf("SIGCONT node %d: %v", leader+1, err)
	}
	afterThaw := h.scrape(ctx)
	h.await(ctx, 120*time.Second, "follower and stale reads after thaw", func(m gateway.ReplicatedReadServingSnapshot) (bool, string) {
		ryw := h.stats[staleReadPhaseThawed].rywOK.Load()
		served := m.FollowerServedFollower - afterThaw.FollowerServedFollower
		closed := m.StaleFollowerClosed - afterThaw.StaleFollowerClosed
		return ryw >= 20 && served > 0 && closed > 0, fmt.Sprintf("ryw=%d follower_served=%d follower_closed=%d", ryw, served, closed)
	})
	for index, child := range children {
		if err := staleReadRequireState(child, 0); err != nil {
			t.Fatalf("node %d after thaw: %v", index+1, err)
		}
	}

	// Phase 5: stop writers once each has an exact acknowledged prefix, then
	// verify every frontend under every policy converges to exactly it.
	h.setPhase(staleReadPhaseFinal)
	stopRun()
	workers.Wait()
	h.failOnViolation()
	final := h.finalCounts()
	for _, address := range pgListens {
		staleReadAwaitExact(t, ctx, address, "strong", final)
	}
	staleReadAwaitExact(t, ctx, pgListens[leader], "follower", final)
	staleReadAwaitExact(t, ctx, pgListens[frontend], "stale", final)
	end := h.scrape(ctx)
	// Every successful read on the stale session took a ReadStale path, and
	// every follower-policy read a ReadFollower path: the serving counters,
	// which count only those paths, cover them.
	var staleOK, rywOK uint64
	for phase := range h.stats {
		staleOK += h.stats[phase].staleOK.Load()
		rywOK += h.stats[phase].rywOK.Load()
	}
	staleServed := end.StaleFollowerClosed + end.StaleLeaderClosed + end.StaleLeaderFallback -
		baseline.StaleFollowerClosed - baseline.StaleLeaderClosed - baseline.StaleLeaderFallback
	followerServed := end.FollowerServedFollower + end.FollowerServedLeader - baseline.FollowerServedFollower - baseline.FollowerServedLeader
	if staleServed < staleOK || followerServed < rywOK {
		t.Fatalf("serving counters stale=%d follower=%d below successful stale reads %d and follower reads %d",
			staleServed, followerServed, staleOK, rywOK)
	}

	acked := 0
	for writer := 1; writer <= staleReadWriters; writer++ {
		acked += final[writer]
	}
	t.Logf("stale read RF3 process: shipped_binary=true physical_nodes=3 frozen_node_led_group=true staleness=%s "+
		"oracle_violations=0 not_closed_surfaced=false "+
		"warm_follower_served=%d warm_stale_ok=%d quiesce_follower_closed=%d quiesce_complete=true "+
		"freeze_follower_closed=%d freeze_leader_closed=%d freeze_fallback=%d freeze_stale_ok=%d freeze_stale_errors=%d freeze_post_window_read=true freeze_write_acks=%d "+
		"thaw_follower_served=%d thaw_follower_closed=%d ryw_before=%d ryw_frozen=%d ryw_after=%d "+
		"frozen_for=%s stale_max_warm=%s stale_max_frozen=%s stale_max_thawed=%s ryw_max_warm=%s ryw_max_frozen=%s ryw_max_thawed=%s "+
		"error_codes=%s acked_rows=%d final_exact=true",
		staleReadStaleness,
		warm.FollowerServedFollower-baseline.FollowerServedFollower, h.stats[staleReadPhaseWarm].staleOK.Load(),
		quiesceEnd.StaleFollowerClosed-quiesced.StaleFollowerClosed,
		frozen.StaleFollowerClosed-beforeFreeze.StaleFollowerClosed, frozen.StaleLeaderClosed-beforeFreeze.StaleLeaderClosed,
		frozen.StaleLeaderFallback-beforeFreeze.StaleLeaderFallback,
		h.stats[staleReadPhaseFrozen].staleOK.Load(), h.stats[staleReadPhaseFrozen].staleErr.Load(),
		h.stats[staleReadPhaseFrozen].writeAcks.Load(),
		end.FollowerServedFollower-afterThaw.FollowerServedFollower, end.StaleFollowerClosed-afterThaw.StaleFollowerClosed,
		h.stats[staleReadPhaseWarm].rywOK.Load(), h.stats[staleReadPhaseFrozen].rywOK.Load(), h.stats[staleReadPhaseThawed].rywOK.Load(),
		frozenFor.Round(time.Millisecond),
		h.stats[staleReadPhaseWarm].maxStale(), h.stats[staleReadPhaseFrozen].maxStale(), h.stats[staleReadPhaseThawed].maxStale(),
		h.stats[staleReadPhaseWarm].maxRYW(), h.stats[staleReadPhaseFrozen].maxRYW(), h.stats[staleReadPhaseThawed].maxRYW(),
		h.errorCodes(), acked)
	h.mu.Lock()
	t.Logf("stale read RF3 frozen/thawed read trace:\n%s", strings.Join(h.trace, "\n"))
	h.mu.Unlock()
}

const (
	staleReadPhaseWarm = iota
	staleReadPhaseQuiesce
	staleReadPhaseResumed
	staleReadPhaseFrozen
	staleReadPhaseThawed
	staleReadPhaseFinal
	staleReadPhaseCount
)

type staleReadPhaseStats struct {
	staleOK, staleErr, rywOK, rywErr, writeAcks, writeErr atomic.Uint64
	// Worst observed latencies, in microseconds.
	staleMaxMicros, rywMaxMicros atomic.Uint64
}

func (stats *staleReadPhaseStats) maxStale() time.Duration {
	return time.Duration(stats.staleMaxMicros.Load()) * time.Microsecond
}

func (stats *staleReadPhaseStats) maxRYW() time.Duration {
	return time.Duration(stats.rywMaxMicros.Load()) * time.Microsecond
}

func staleReadObserveMax(target *atomic.Uint64, elapsed time.Duration) {
	value := uint64(elapsed / time.Microsecond)
	for {
		current := target.Load()
		if value <= current || target.CompareAndSwap(current, value) {
			return
		}
	}
}

func (h *staleReadHarness) traceRead(kind string, phase int32, sent time.Time, elapsed time.Duration, outcome string) {
	if phase != staleReadPhaseFrozen && phase != staleReadPhaseThawed {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.trace) < 256 {
		h.trace = append(h.trace, fmt.Sprintf("%s phase=%d sent=%s elapsed=%s %s", kind, phase,
			sent.Format("15:04:05.000"), elapsed.Round(time.Millisecond), outcome))
	}
}

// staleReadWriterLog records, per sequential writer, the time each sequence
// was first invoked and the time it was acknowledged. A writer invokes n+1
// only after n is acknowledged, so both series are nondecreasing and any
// state containing row n+1 contains rows 1..n.
type staleReadWriterLog struct {
	mu      sync.Mutex
	invoked []time.Time
	acked   []time.Time
}

func (log *staleReadWriterLog) invoke(at time.Time) int {
	log.mu.Lock()
	defer log.mu.Unlock()
	log.invoked = append(log.invoked, at)
	return len(log.invoked)
}

func (log *staleReadWriterLog) ack(at time.Time) {
	log.mu.Lock()
	defer log.mu.Unlock()
	log.acked = append(log.acked, at)
}

func (log *staleReadWriterLog) bounds(required, allowed time.Time) (int, int) {
	log.mu.Lock()
	defer log.mu.Unlock()
	return sort.Search(len(log.acked), func(i int) bool { return !log.acked[i].Before(required) }),
		sort.Search(len(log.invoked), func(i int) bool { return !log.invoked[i].Before(allowed) })
}

type staleReadHarness struct {
	t       *testing.T
	address string
	metrics string
	ackCtx  context.Context

	phase  atomic.Int32
	stats  [staleReadPhaseCount]staleReadPhaseStats
	logs   [staleReadWriters + 1]staleReadWriterLog
	paused atomic.Bool
	busy   atomic.Int32

	// lastStaleSend is the send time of the latest successful stale read;
	// postWindowOK records one served after the frozen window closed.
	lastStaleSend atomic.Int64
	postWindowOK  atomic.Bool
	// completeAfter is the send time of the latest stale read that returned
	// every acknowledged row while writers were paused.
	completeAfter atomic.Int64

	mu         sync.Mutex
	violations []string
	codes      map[string]int
	trace      []string
}

func (h *staleReadHarness) setPhase(phase int) { h.phase.Store(int32(phase)) }

func (h *staleReadHarness) violation(format string, args ...any) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.violations) < 16 {
		h.violations = append(h.violations, fmt.Sprintf(format, args...))
	}
}

func (h *staleReadHarness) failOnViolation() {
	h.t.Helper()
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.violations) != 0 {
		h.t.Fatalf("stale read RF3 violations:\n%s", strings.Join(h.violations, "\n"))
	}
}

func (h *staleReadHarness) recordCode(kind string, result fusedPGResult) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.codes == nil {
		h.codes = make(map[string]int)
	}
	h.codes[kind+":"+result.code]++
}

func (h *staleReadHarness) errorCodes() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.codes) == 0 {
		return "none"
	}
	keys := make([]string, 0, len(h.codes))
	for key, count := range h.codes {
		keys = append(keys, fmt.Sprintf("%s=%d", key, count))
	}
	sort.Strings(keys)
	return strings.Join(keys, ",")
}

// await polls cond against fresh /metrics until it holds. The deadline only
// bounds failure; it is never a correctness condition.
func (h *staleReadHarness) await(ctx context.Context, timeout time.Duration, what string,
	cond func(gateway.ReplicatedReadServingSnapshot) (bool, string)) {
	h.t.Helper()
	deadline := time.Now().Add(timeout)
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	last := ""
	for {
		h.failOnViolation()
		metrics, err := staleReadScrape(ctx, h.metrics)
		if err == nil {
			var done bool
			done, last = cond(metrics)
			if done {
				return
			}
		} else {
			last = err.Error()
		}
		if time.Now().After(deadline) {
			h.t.Fatalf("%s did not hold within %s: %s (errors %s)", what, timeout, last, h.errorCodes())
		}
		select {
		case <-ctx.Done():
			h.t.Fatalf("%s: %v", what, context.Cause(ctx))
		case <-ticker.C:
		}
	}
}

func (h *staleReadHarness) scrape(ctx context.Context) gateway.ReplicatedReadServingSnapshot {
	h.t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		metrics, err := staleReadScrape(ctx, h.metrics)
		if err == nil {
			return metrics
		}
		if time.Now().After(deadline) {
			h.t.Fatalf("scrape %s: %v", h.metrics, err)
		}
		if err := fusedWaitRetry(ctx, 50*time.Millisecond); err != nil {
			h.t.Fatalf("scrape %s: %v", h.metrics, err)
		}
	}
}

// pause stops writers at a sequence boundary and waits until none is in
// flight, so every invoked row is acknowledged.
func (h *staleReadHarness) pause(ctx context.Context) {
	h.t.Helper()
	h.paused.Store(true)
	for h.busy.Load() != 0 {
		if err := fusedWaitRetry(ctx, 10*time.Millisecond); err != nil {
			h.t.Fatalf("pause writers: %v", err)
		}
	}
}

func (h *staleReadHarness) resume() { h.paused.Store(false) }

func (h *staleReadHarness) finalCounts() [staleReadWriters + 1]int {
	var counts [staleReadWriters + 1]int
	for writer := 1; writer <= staleReadWriters; writer++ {
		log := &h.logs[writer]
		log.mu.Lock()
		if len(log.acked) != len(log.invoked) {
			h.t.Fatalf("writer %d stopped with %d invoked and %d acknowledged rows", writer, len(log.invoked), len(log.acked))
		}
		counts[writer] = len(log.acked)
		log.mu.Unlock()
	}
	return counts
}

// write runs one sequential writer. Each row is retried with ON CONFLICT DO
// NOTHING until acknowledged, which resolves unknown outcomes and keeps the
// final state exact. The follower-policy writer reads each acknowledged row
// back at once; a successful read without it violates linearizability.
func (h *staleReadHarness) write(ctx context.Context, writer int) {
	policy := "strong"
	if writer == staleReadRYWWriter {
		policy = "follower"
	}
	var connection net.Conn
	defer func() {
		if connection != nil {
			_ = connection.Close()
		}
	}()
	for ctx.Err() == nil {
		for h.paused.Load() {
			if fusedWaitRetry(ctx, 10*time.Millisecond) != nil {
				return
			}
		}
		h.busy.Add(1)
		if h.paused.Load() {
			h.busy.Add(-1)
			continue
		}
		phase := h.phase.Load()
		seq := h.logs[writer].invoke(time.Now())
		id := writer*staleReadIDBase + seq
		insert := fmt.Sprintf("INSERT INTO %s (id, writer) VALUES (%d, %d) ON CONFLICT DO NOTHING", staleReadTable, id, writer)
		// The row is retried to an acknowledgement even past cancellation,
		// bounded by the parent test context, so no outcome stays unknown.
		for {
			if connection == nil {
				var err error
				if connection, err = staleReadOpenSession(h.ackCtx, h.address, policy); err != nil {
					if fusedWaitRetry(h.ackCtx, 50*time.Millisecond) != nil {
						h.busy.Add(-1)
						return
					}
					continue
				}
			}
			result, err := fusedDDLWireQuery(h.ackCtx, connection, insert, false)
			if err == nil && result.code == "" && (result.tag == "INSERT 0 1" || result.tag == "INSERT 0 0") {
				break
			}
			h.stats[phase].writeErr.Add(1)
			if err != nil {
				_ = connection.Close()
				connection = nil
			} else {
				h.recordCode("write", result)
			}
			if fusedWaitRetry(h.ackCtx, 25*time.Millisecond) != nil {
				h.busy.Add(-1)
				return
			}
		}
		h.logs[writer].ack(time.Now())
		h.stats[phase].writeAcks.Add(1)
		if writer == staleReadRYWWriter {
			h.readOwnWrite(connection, id)
		}
		h.busy.Add(-1)
		// Pacing leaves gaps between proposals so a group's closed timestamp
		// can advance; it bounds load and is not a correctness condition.
		if fusedWaitRetry(ctx, 25*time.Millisecond) != nil {
			return
		}
	}
}

func (h *staleReadHarness) readOwnWrite(connection net.Conn, id int) {
	if connection == nil {
		return
	}
	phase := h.phase.Load()
	sent := time.Now()
	result, err := fusedDDLWireQuery(h.ackCtx, connection,
		fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE id = %d", staleReadTable, id), false)
	elapsed := time.Since(sent)
	staleReadObserveMax(&h.stats[phase].rywMaxMicros, elapsed)
	h.traceRead("follower", phase, sent, elapsed, result.code+result.message)
	switch {
	case err != nil:
		h.violation("follower read of acknowledged id %d: transport error %v", id, err)
	case result.code != "":
		h.stats[phase].rywErr.Add(1)
		h.recordCode("follower", result)
		if !staleReadAllowedError(result) {
			h.violation("follower read of acknowledged id %d: %s (%s)", id, result.message, result.code)
		}
	case len(result.rows) != 1 || len(result.rows[0]) != 1 || result.rows[0][0] != "1":
		h.violation("follower read missed its own acknowledged write id %d: rows=%v", id, result.rows)
	default:
		h.stats[phase].rywOK.Add(1)
	}
}

// staleRead issues back-to-back stale reads and checks each result against
// the writer logs: per writer the rows form a prefix 1..n with
//
//	acked before (send − staleness − max offset) ≤ n ≤ invoked before receive.
func (h *staleReadHarness) staleRead(ctx context.Context) {
	var connection net.Conn
	defer func() {
		if connection != nil {
			_ = connection.Close()
		}
	}()
	for ctx.Err() == nil {
		if connection == nil {
			var err error
			if connection, err = staleReadOpenSession(ctx, h.address, "stale"); err != nil {
				if ctx.Err() == nil {
					h.violation("open stale session: %v", err)
				}
				return
			}
		}
		phase := h.phase.Load()
		sent := time.Now()
		counts, result, err := staleReadQueryCounts(ctx, connection)
		received := time.Now()
		staleReadObserveMax(&h.stats[phase].staleMaxMicros, received.Sub(sent))
		h.traceRead("stale", phase, sent, received.Sub(sent), result.code+result.message)
		if err != nil {
			if ctx.Err() == nil {
				h.violation("stale read transport error: %v", err)
			}
			return
		}
		if result.code != "" {
			h.stats[phase].staleErr.Add(1)
			h.recordCode("stale", result)
			if !staleReadAllowedError(result) {
				h.violation("stale read error outside the documented class: %s (%s)", result.message, result.code)
			}
		} else {
			complete := true
			for writer := 1; writer <= staleReadWriters; writer++ {
				required, allowed := h.logs[writer].bounds(sent.Add(-staleReadFreshness), received)
				got := counts[writer]
				if got.count < required || got.count > allowed {
					h.violation("stale read sent %s writer %d rows=%d outside [%d,%d]",
						sent.Format(time.RFC3339Nano), writer, got.count, required, allowed)
				}
				if got.count != 0 && (got.min != writer*staleReadIDBase+1 || got.max != writer*staleReadIDBase+got.count) {
					h.violation("stale read writer %d is not a prefix: count=%d min=%d max=%d", writer, got.count, got.min, got.max)
				}
				log := &h.logs[writer]
				log.mu.Lock()
				complete = complete && len(log.acked) == len(log.invoked) && got.count == len(log.acked)
				log.mu.Unlock()
			}
			h.stats[phase].staleOK.Add(1)
			h.lastStaleSend.Store(sent.UnixNano())
			if phase == staleReadPhaseFrozen {
				h.postWindowOK.Store(true)
			}
			if complete && h.paused.Load() && h.busy.Load() == 0 {
				h.completeAfter.Store(sent.UnixNano())
			}
		}
		if fusedWaitRetry(ctx, 5*time.Millisecond) != nil {
			return
		}
	}
}

// staleReadAllowedError is the one failure a replica read may surface while
// its group has no reachable leader: XX000 carrying ErrReplicatedLeader
// (pinned by TestPostgreSQLReplicaReadWithoutLeaderSQLState). A
// read-cut-not-closed error is never surfaced.
func staleReadAllowedError(result fusedPGResult) bool {
	return result.code == "XX000" && strings.Contains(result.message, gateway.ErrReplicatedLeader.Error()) &&
		!strings.Contains(result.message, "not closed")
}

type staleReadWriterCount struct{ count, min, max int }

func staleReadQueryCounts(ctx context.Context, connection net.Conn) ([staleReadWriters + 1]staleReadWriterCount, fusedPGResult, error) {
	var counts [staleReadWriters + 1]staleReadWriterCount
	result, err := fusedDDLWireQuery(ctx, connection, fmt.Sprintf(
		"SELECT writer, COUNT(*), MIN(id), MAX(id) FROM %s GROUP BY writer ORDER BY writer", staleReadTable), false)
	if err != nil || result.code != "" {
		return counts, result, err
	}
	if len(result.columns) != 4 && len(result.rows) != 0 {
		return counts, result, fmt.Errorf("unexpected aggregate columns %v", result.columns)
	}
	for _, row := range result.rows {
		values := make([]int, len(row))
		for index, cell := range row {
			value, err := strconv.Atoi(cell)
			if err != nil || !fusedPGNumericOID(result.columns[index]) {
				return counts, result, fmt.Errorf("unexpected aggregate row %v columns %v", row, result.columns)
			}
			values[index] = value
		}
		if values[0] < 1 || values[0] > staleReadWriters || counts[values[0]].count != 0 {
			return counts, result, fmt.Errorf("unexpected writer row %v", row)
		}
		counts[values[0]] = staleReadWriterCount{count: values[1], min: values[2], max: values[3]}
	}
	return counts, result, nil
}

// staleReadOpenSession opens a PostgreSQL session and proves its read policy
// with SHOW, so a reconnect can never silently read strong.
func staleReadOpenSession(ctx context.Context, address, policy string) (net.Conn, error) {
	connection, err := fusedOpenDDLWire(ctx, address)
	if err != nil {
		return nil, err
	}
	statements := []string{"SET vibedb.read_policy = '" + policy + "'"}
	if policy == "stale" {
		statements = append(statements, "SET vibedb.read_staleness = '"+staleReadStaleness.String()+"'")
	}
	for _, statement := range statements {
		result, err := fusedDDLWireQuery(ctx, connection, statement, false)
		if err != nil || result.code != "" {
			_ = connection.Close()
			return nil, errors.Join(err, fmt.Errorf("%s: %s (%s)", statement, result.message, result.code))
		}
	}
	result, err := fusedDDLWireQuery(ctx, connection, "SHOW vibedb.read_policy", false)
	if err != nil || result.code != "" || len(result.rows) != 1 || len(result.rows[0]) != 1 || result.rows[0][0] != policy {
		_ = connection.Close()
		return nil, errors.Join(err, fmt.Errorf("SHOW vibedb.read_policy=%+v want %q", result, policy))
	}
	return connection, nil
}

// staleReadAwaitExact polls one frontend under policy until every writer's
// rows are exactly 1..want[writer].
func staleReadAwaitExact(t *testing.T, ctx context.Context, address, policy string, want [staleReadWriters + 1]int) {
	t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	last := ""
	for time.Now().Before(deadline) {
		connection, err := staleReadOpenSession(ctx, address, policy)
		if err == nil {
			counts, result, queryErr := staleReadQueryCounts(ctx, connection)
			_ = connection.Close()
			exact := queryErr == nil && result.code == ""
			for writer := 1; exact && writer <= staleReadWriters; writer++ {
				got := counts[writer]
				exact = got.count == want[writer] && (want[writer] == 0 ||
					got.min == writer*staleReadIDBase+1 && got.max == writer*staleReadIDBase+want[writer])
			}
			if exact {
				return
			}
			last = fmt.Sprintf("counts=%+v result=%s/%s err=%v", counts, result.code, result.message, queryErr)
		} else {
			last = err.Error()
		}
		if err := fusedWaitRetry(ctx, 100*time.Millisecond); err != nil {
			break
		}
	}
	t.Fatalf("%s %s reads did not converge to %v: %s", address, policy, want, last)
}

// staleReadScrape reads the replica-read serving counters from one node's
// Prometheus /metrics endpoint.
func staleReadScrape(ctx context.Context, address string) (gateway.ReplicatedReadServingSnapshot, error) {
	var snapshot gateway.ReplicatedReadServingSnapshot
	requestCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(requestCtx, http.MethodGet, "http://"+address+"/metrics", nil)
	if err != nil {
		return snapshot, err
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return snapshot, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return snapshot, fmt.Errorf("GET /metrics status %d", response.StatusCode)
	}
	targets := map[string]*uint64{
		`vibedb_gateway_stale_reads_total{served="follower_closed"}`: &snapshot.StaleFollowerClosed,
		`vibedb_gateway_stale_reads_total{served="leader_closed"}`:   &snapshot.StaleLeaderClosed,
		`vibedb_gateway_stale_reads_total{served="leader_fallback"}`: &snapshot.StaleLeaderFallback,
		`vibedb_gateway_follower_reads_total{served="follower"}`:     &snapshot.FollowerServedFollower,
		`vibedb_gateway_follower_reads_total{served="leader"}`:       &snapshot.FollowerServedLeader,
	}
	found := 0
	scanner := bufio.NewScanner(response.Body)
	scanner.Buffer(make([]byte, 64<<10), 1<<20)
	for scanner.Scan() {
		name, value, ok := strings.Cut(scanner.Text(), " ")
		target, wanted := targets[name]
		if !ok || !wanted {
			continue
		}
		parsed, err := strconv.ParseUint(value, 10, 64)
		if err != nil {
			return snapshot, fmt.Errorf("metric %s value %q: %w", name, value, err)
		}
		*target = parsed
		found++
	}
	if err := scanner.Err(); err != nil {
		return snapshot, err
	}
	if found != len(targets) {
		return snapshot, fmt.Errorf("/metrics exported %d of %d replica-read series", found, len(targets))
	}
	return snapshot, nil
}

// staleReadServingChildren maps each physical node index to its exact
// serving process and proves the supervisor passed its metrics endpoint.
func staleReadServingChildren(t *testing.T, process *fusedSupervisorProcess, shardBinary string,
	cluster fusedProcessClusterManifest, metricsListens []string) []fusedLinuxProcess {
	t.Helper()
	children, err := fusedDescendants(process.PID())
	if err != nil {
		t.Fatalf("inspect supervisor process tree: %v", err)
	}
	if len(children) != len(cluster.NodeManifests) {
		t.Fatalf("process tree children=%d want %d: %+v", len(children), len(cluster.NodeManifests), children)
	}
	result := make([]fusedLinuxProcess, len(cluster.NodeManifests))
	for _, child := range children {
		matched := false
		for index, node := range cluster.NodeManifests {
			want := []string{shardBinary, "serve-node", "-manifest", node.ServeManifest, "-reload-prepared-groups",
				"-metrics-http-listen", metricsListens[index]}
			if child.PPID == process.PID() && equalFusedArgv(child.Argv, want) {
				if result[index].PID != 0 {
					t.Fatalf("duplicate serving process for node %d", index+1)
				}
				result[index], matched = child, true
			}
		}
		if !matched {
			t.Fatalf("unexpected serving child: %+v", child)
		}
	}
	return result
}

// staleReadRequireState requires a live process in state want ('T' for
// stopped); want 0 accepts any running state other than stopped or dead.
func staleReadRequireState(process fusedLinuxProcess, want byte) error {
	current, err := fusedReadLinuxStat(process.PID)
	if err != nil {
		return err
	}
	if current.StartTime != process.StartTime {
		return fmt.Errorf("pid %d was reused", process.PID)
	}
	switch {
	case want != 0 && current.State != want:
		return fmt.Errorf("pid %d state %q want %q", process.PID, current.State, want)
	case want == 0 && (current.State == 'T' || current.State == 't' || current.State == 'Z' || current.State == 'X'):
		return fmt.Errorf("pid %d state %q is not running", process.PID, current.State)
	}
	return nil
}

// staleReadGroupLeader returns the physical node index whose member leads
// table's group, read through each node's authenticated shard-control
// observation. At least two members must agree on one leader.
func staleReadGroupLeader(t *testing.T, ctx context.Context, cluster fusedProcessClusterManifest, table string, excluded int) int {
	t.Helper()
	profile, err := servicetls.LoadProfile(cluster.GatewayCertificate, cluster.GatewayKey, cluster.Roots, fusedNodeProcessOID, time.Now)
	if err != nil {
		t.Fatalf("load shard-control profile: %v", err)
	}
	addresses := make(map[rafttransport.NodeID]string, len(cluster.NodeManifests))
	nodes := make([]rafttransport.NodeID, len(cluster.NodeManifests))
	var key raftmember.GroupKey
	members := make(map[uint64]int)
	for index, node := range cluster.NodeManifests {
		nodeID, err := fusedProcessNodeID(node.Node)
		if err != nil {
			t.Fatal(err)
		}
		nodes[index] = nodeID
		raw, err := os.ReadFile(node.ServeManifest)
		if err != nil {
			t.Fatal(err)
		}
		var manifest fusedProcessNodeManifest
		if err := vibejson.Unmarshal(raw, &manifest); err != nil {
			t.Fatal(err)
		}
		addresses[nodeID] = manifest.Listeners["control"]
		for _, group := range manifest.Groups {
			identityRaw, err := os.ReadFile(group.SQL.IdentityPath)
			if err != nil {
				t.Fatal(err)
			}
			var identity sqldriver.ReplicatedShardStoreIdentity
			if err := identity.UnmarshalJSON(identityRaw); err != nil {
				t.Fatal(err)
			}
			if identity.UserTable != table {
				continue
			}
			key = raftmember.GroupKey{ClusterID: identity.Binding.ClusterID, ClusterIncarnation: identity.Binding.ClusterIncarnation,
				TopologyRecoveryEpoch: identity.Binding.TopologyRecoveryEpoch, ShardIncarnation: identity.Binding.ShardIncarnation,
				GroupID: identity.Binding.GroupID}
			for _, member := range group.Members {
				for candidate, physical := range cluster.NodeManifests {
					if physical.Node == member.NodeID {
						members[member.MemberID] = candidate
					}
				}
			}
		}
	}
	if key == (raftmember.GroupKey{}) || len(members) != 3 {
		t.Fatalf("table %s group key=%+v members=%v", table, key, members)
	}
	client, err := replicacontrol.NewClient(replicacontrol.ClientOptions{
		Opener:        staleReadControlOpener{profile: profile, addresses: addresses},
		ReadDeadline:  func() time.Time { return time.Now().Add(2 * time.Second) },
		WriteDeadline: func() time.Time { return time.Now().Add(2 * time.Second) },
	})
	if err != nil {
		t.Fatal(err)
	}
	var target uint64
	for member := range members {
		target = max(target, member)
	}
	request := replicacontrol.Request{Operation: sha256.Sum256([]byte("vibedb/stale-read-process/operation")),
		Step: sha256.Sum256([]byte("vibedb/stale-read-process/step")), Group: key, TargetMember: target}
	deadline := time.Now().Add(30 * time.Second)
	last := ""
	for time.Now().Before(deadline) {
		votes := make(map[uint64]int)
		for index, node := range nodes {
			if index == excluded {
				continue
			}
			observeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			observation, err := client.Observe(observeCtx, node, request)
			cancel()
			if err != nil {
				last = err.Error()
				continue
			}
			if observation.Status.LeaderID != 0 {
				votes[observation.Status.LeaderID]++
			}
		}
		for leader, count := range votes {
			if node, ok := members[leader]; ok && count >= 2 {
				return node
			}
		}
		last = fmt.Sprintf("%s votes=%v", last, votes)
		if err := fusedWaitRetry(ctx, 50*time.Millisecond); err != nil {
			break
		}
	}
	t.Fatalf("table %s group has no agreed leader: %s", table, last)
	return -1
}

type staleReadControlOpener struct {
	profile   *rafttransport.PeerTLS
	addresses map[rafttransport.NodeID]string
}

func (opener staleReadControlOpener) OpenShardControl(ctx context.Context, node rafttransport.NodeID) (rafttransport.PeerConnection, error) {
	address := opener.addresses[node]
	if address == "" {
		return nil, fmt.Errorf("no shard-control address for node %x", node)
	}
	raw, err := (&net.Dialer{}).DialContext(ctx, "tcp", address)
	if err != nil {
		return nil, err
	}
	deadline := minFusedDeadline(ctx, time.Now().Add(2*time.Second))
	connection, err := opener.profile.Client(ctx, raw, node, rafttransport.TrafficShardControl, func() time.Time { return deadline })
	if err != nil {
		_ = raw.Close()
		return nil, err
	}
	if err := connection.SetDeadline(deadline); err != nil {
		_ = connection.Close()
		return nil, err
	}
	return connection, nil
}
