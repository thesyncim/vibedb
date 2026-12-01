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
	staleReadTable = "stale_probe"
	// The minimum servable bound: right after the leader's node freezes,
	// the remaining replicas' closed timestamp falls behind the cut within
	// it, so stale reads must also take the leader-barrier fallback.
	staleReadStaleness = gateway.MinReadStaleness
	// staleReadFreshness is the documented ReadStale bound: a read is at
	// least as fresh as its cut, within staleness plus the maximum offset.
	staleReadFreshness = staleReadStaleness + hlc.DefaultMaxOffset
	// Two plain writers and one follower-policy read-your-write writer.
	staleReadWriters   = 3
	staleReadRYWWriter = 3
	staleReadIDBase    = 1_000_000
	// staleReadLongStaleness is the frozen-phase reader's bound: far above
	// any freeze, so its cut stays closed on the remaining replicas.
	staleReadLongStaleness = 30 * time.Second
	// staleReadReplicaCeiling bounds a read that needs no leader while one
	// node is frozen. In eleven hedged runs on a loaded Linux VM such reads
	// took at most 473 ms during a freeze, except one 1.26 s outlier. The
	// probe attempt timeout a frozen member used to cost every read is 5 s,
	// so the bound still fails any read that waits on the frozen member.
	staleReadReplicaCeiling = 2 * time.Second
	// staleReadPastAgreementCeiling bounds how long a stale or follower read
	// may run past the moment the remaining replicas agree on a new leader.
	// What the system promises there is that no request waits out the 5 s
	// attempt timeout on the frozen member; it does not promise a latency
	// after an election, which includes discovery and the new leader's first
	// barrier on a loaded host. The bound sits well under the attempt
	// timeout: in nine Linux container runs the worst read was 1.89 s past
	// agreement, while the defect this guards against cost 4.6 s.
	staleReadPastAgreementCeiling = 3 * time.Second
	// staleReadLogLineLimit keeps every evidence log line, with its file and
	// line prefix, under the 1024 bytes test2json emits as one output event;
	// a longer line is split across events and the workflow's token check
	// cannot match it.
	staleReadLogLineLimit = 1000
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
	h := &staleReadHarness{t: t, ackCtx: ackCtx}
	h.frontend.Store(&staleReadFrontend{index: frontend, address: pgListens[frontend], metrics: metricsListens[frontend]})
	baseline := h.scrape(ctx)
	// carried holds the serving counters of a frontend the sessions left.
	var carried gateway.ReplicatedReadServingSnapshot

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
		h.staleRead(runCtx, staleReadStaleness, false)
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
	warmFollowerServed := warm.FollowerServedFollower - baseline.FollowerServedFollower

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
		// Leadership can move under load (observed once in seven runs, in
		// a fault-free phase). Freeze wherever it is now.
		t.Logf("stale read RF3: group leader moved from node %d to node %d before the freeze", leader+1, current+1)
		leader = current
	}
	sessionsMoved := false
	if leader == frontend {
		// The sessions' node now leads: move every session to another node
		// first. The old node's counters are carried once every session has
		// reopened elsewhere, so no read on it is lost.
		old := h.frontend.Load()
		frontend = (leader + 1) % len(pgListens)
		next := &staleReadFrontend{index: frontend, address: pgListens[frontend], metrics: metricsListens[frontend]}
		h.frontend.Store(next)
		const sessions = staleReadWriters + 1
		h.await(ctx, 60*time.Second, "sessions reopened on the new node", func(gateway.ReplicatedReadServingSnapshot) (bool, string) {
			joined := next.joined.Load()
			return joined >= sessions, fmt.Sprintf("joined=%d of %d", joined, sessions)
		})
		oldServed, err := staleReadScrape(ctx, old.metrics)
		if err != nil {
			t.Fatalf("scrape the node the sessions left: %v", err)
		}
		carried = staleReadAddServed(carried, staleReadSubServed(oldServed, baseline))
		baseline = h.scrape(ctx)
		sessionsMoved = true
		t.Logf("stale read RF3: sessions moved to node %d", frontend+1)
		if again := staleReadGroupLeader(t, ctx, cluster, staleReadTable, -1); again != leader {
			t.Fatalf("group leader moved again, from node %d to node %d", leader+1, again+1)
		}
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
	// Time the remaining replicas take to agree on a new leader, to tell a
	// read that waited for the election from one that waited on a probe.
	var newLeaderAfter atomic.Int64
	electionCtx, stopElection := context.WithCancel(ctx)
	electionDone := make(chan struct{})
	go func() {
		defer close(electionDone)
		if _, err := staleReadGroupLeaderWithin(electionCtx, cluster, staleReadTable, leader, 2*time.Minute); err == nil {
			newLeaderAfter.Store(int64(time.Since(frozenAt)))
		}
	}()
	defer func() {
		stopElection()
		<-electionDone
	}()
	longCtx, stopLong := context.WithCancel(runCtx)
	longDone := make(chan struct{})
	go func() {
		defer close(longDone)
		h.staleRead(longCtx, staleReadLongStaleness, true)
	}()
	stopLongReader := func() {
		stopLong()
		<-longDone
	}
	defer stopLongReader()
	h.await(ctx, 120*time.Second, "stale reads while the leader's node is frozen", func(m gateway.ReplicatedReadServingSnapshot) (bool, string) {
		closed := m.StaleFollowerClosed - beforeFreeze.StaleFollowerClosed
		postWindow := h.lastStaleSend.Load() > frozenAt.Add(staleReadFreshness+time.Second).UnixNano() &&
			h.postWindowOK.Load()
		acks := h.stats[staleReadPhaseFrozen].writeAcks.Load()
		// At the minimum staleness the cut passes the frozen leader's last
		// closed timestamp before a new leader emits, so some stale read
		// must take the leader-barrier fallback.
		fallback := m.StaleLeaderFallback - beforeFreeze.StaleLeaderFallback
		long := h.stats[staleReadPhaseFrozen].longOK.Load()
		// Leader-dependent reads must also run after the remaining replicas
		// agreed on a new leader, so their bound below is not vacuous.
		agreed := newLeaderAfter.Load()
		after := 0
		if agreed > 0 {
			after = h.countFrozenSentAfter("stale", frozenAt.Add(time.Duration(agreed)))
		}
		return closed > 0 && postWindow && acks > 0 && fallback > 0 && long >= 50 && after >= 5,
			fmt.Sprintf("follower_closed=%d post_window_read=%t write_acks=%d leader_fallback=%d long_reads=%d new_leader_after=%s stale_reads_after_agreement=%d",
				closed, postWindow, acks, fallback, long, time.Duration(agreed), after)
	})
	if err := staleReadRequireState(victim, 'T'); err != nil {
		t.Fatalf("frozen node: %v", err)
	}
	stopLongReader()
	frozen := h.scrape(ctx)
	// The long reader's cut stays closed on the remaining replicas, so its
	// reads need no leader: replica selection alone decides their latency,
	// and it must never wait on the frozen member. Reads that need the
	// leader (the 700 ms reader's fallback, follower-policy barriers) may
	// wait out the election and are reported, not bounded.
	frozenStats := &h.stats[staleReadPhaseFrozen]
	agreement := frozenAt.Add(time.Duration(newLeaderAfter.Load()))
	// A read may wait for the election, never on the frozen leader: past the
	// moment the remaining replicas agree on a new leader, no stale or
	// follower read (sent before or after it) may take longer than the
	// ceiling, because a leader request whose hint still names the frozen
	// member hedges to the new leader.
	postAgreement := h.frozenMaxSentAfter(agreement)
	pastAgreement := h.frozenMaxPast(agreement)
	if slow := pastAgreement["stale"] > staleReadPastAgreementCeiling || pastAgreement["follower"] > staleReadPastAgreementCeiling; slow {
		h.mu.Lock()
		trace := strings.Join(h.trace, "\n")
		h.mu.Unlock()
		t.Fatalf("reads ran past new-leader agreement (%s after the freeze) by more than %s: stale %s, follower %s; reads of 50 ms or more:\n%s",
			time.Duration(newLeaderAfter.Load()).Round(time.Millisecond), staleReadPastAgreementCeiling,
			pastAgreement["stale"], pastAgreement["follower"], trace)
	}
	// The leader watch never aborts a proposal: a write that may still
	// commit must not become an unknown outcome because another member was
	// seen leading a newer term.
	if frozen.LeaderAborts.Proposal != 0 {
		t.Fatalf("leader watch aborted %d proposals during the freeze", frozen.LeaderAborts.Proposal)
	}
	firstWrite := h.frozenFirst("write", frozenAt)
	if frozenStats.longSlow.Load() != 0 || frozenStats.longOK.Load() < 50 {
		h.mu.Lock()
		trace := strings.Join(h.trace, "\n")
		h.mu.Unlock()
		t.Fatalf("frozen-node replica reads: long-staleness ok=%d slower than %s=%d (max %s); frozen at %s, new leader %s later; reads of 50 ms or more:\n%s",
			frozenStats.longOK.Load(), staleReadReplicaCeiling, frozenStats.longSlow.Load(), frozenStats.maxLong(),
			frozenAt.Format("15:04:05.000"), time.Duration(newLeaderAfter.Load()).Round(time.Millisecond), trace)
	}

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
	served := staleReadAddServed(carried, staleReadSubServed(end, baseline))
	staleServed := served.StaleFollowerClosed + served.StaleLeaderClosed + served.StaleLeaderFallback
	followerServed := served.FollowerServedFollower + served.FollowerServedLeader
	if staleServed < staleOK || followerServed < rywOK {
		t.Fatalf("serving counters stale=%d follower=%d below successful stale reads %d and follower reads %d",
			staleServed, followerServed, staleOK, rywOK)
	}

	if end.LeaderAborts.Proposal != 0 {
		t.Fatalf("leader watch aborted %d proposals", end.LeaderAborts.Proposal)
	}

	acked := 0
	for writer := 1; writer <= staleReadWriters; writer++ {
		acked += final[writer]
	}
	// Two evidence lines, each kept under one test2json output event.
	staleReadLogLine(t, fmt.Sprintf("stale read RF3 process: shipped_binary=true physical_nodes=3 frozen_node_led_group=true staleness=%s "+
		"oracle_violations=0 not_closed_surfaced=false "+
		"warm_follower_served=%d warm_stale_ok=%d quiesce_follower_closed=%d quiesce_complete=true "+
		"freeze_follower_closed=%d freeze_leader_closed=%d freeze_fallback=%d freeze_stale_ok=%d freeze_stale_errors=%d freeze_post_window_read=true freeze_fallback_exercised=true freeze_write_acks=%d freeze_ryw_ok=%d "+
		"thaw_follower_served=%d thaw_follower_closed=%d ryw_before=%d ryw_frozen=%d ryw_after=%d "+
		"error_codes=%s acked_rows=%d final_exact=true",
		staleReadStaleness,
		warmFollowerServed, h.stats[staleReadPhaseWarm].staleOK.Load(),
		quiesceEnd.StaleFollowerClosed-quiesced.StaleFollowerClosed,
		frozen.StaleFollowerClosed-beforeFreeze.StaleFollowerClosed, frozen.StaleLeaderClosed-beforeFreeze.StaleLeaderClosed,
		frozen.StaleLeaderFallback-beforeFreeze.StaleLeaderFallback,
		h.stats[staleReadPhaseFrozen].staleOK.Load(), h.stats[staleReadPhaseFrozen].staleErr.Load(),
		h.stats[staleReadPhaseFrozen].writeAcks.Load(), h.stats[staleReadPhaseFrozen].rywOK.Load(),
		end.FollowerServedFollower-afterThaw.FollowerServedFollower, end.StaleFollowerClosed-afterThaw.StaleFollowerClosed,
		h.stats[staleReadPhaseWarm].rywOK.Load(), h.stats[staleReadPhaseFrozen].rywOK.Load(), h.stats[staleReadPhaseThawed].rywOK.Load(),
		h.errorCodes(), acked))
	staleReadLogLine(t, fmt.Sprintf("stale read RF3 freeze: "+
		"freeze_long_reads=%d freeze_long_max=%s new_leader_after=%s post_agreement_stale_max=%s post_agreement_follower_max=%s post_agreement_write_max=%s "+
		"past_agreement_stale_max=%s past_agreement_follower_max=%s past_agreement_write_max=%s first_write_after_freeze=%s first_write_sent_after=%s sessions_moved=%t "+
		"freeze_slow_reads=%d freeze_leader_hedges=%d/%d/%d freeze_leader_hedge_wins=%d/%d/%d freeze_leader_aborts=%d/%d/%d proposal_aborts=%d "+
		"freeze_stale_hedges=%d freeze_stale_hedge_wins=%d freeze_follower_hedges=%d freeze_follower_hedge_wins=%d "+
		"frozen_for=%s stale_max=%s/%s/%s ryw_max=%s/%s/%s",
		frozenStats.longOK.Load(), frozenStats.maxLong(), time.Duration(newLeaderAfter.Load()).Round(time.Millisecond),
		postAgreement["stale"].Round(time.Millisecond), postAgreement["follower"].Round(time.Millisecond), postAgreement["write"].Round(time.Millisecond),
		pastAgreement["stale"].Round(time.Millisecond), pastAgreement["follower"].Round(time.Millisecond), pastAgreement["write"].Round(time.Millisecond),
		firstWrite.elapsed.Round(time.Millisecond), firstWrite.sent.Sub(frozenAt).Round(time.Millisecond), sessionsMoved,
		frozenStats.staleSlow.Load(),
		frozen.LeaderHedges.Barrier-beforeFreeze.LeaderHedges.Barrier, frozen.LeaderHedges.Read-beforeFreeze.LeaderHedges.Read,
		frozen.LeaderHedges.Proposal-beforeFreeze.LeaderHedges.Proposal,
		frozen.LeaderHedgeWins.Barrier-beforeFreeze.LeaderHedgeWins.Barrier, frozen.LeaderHedgeWins.Read-beforeFreeze.LeaderHedgeWins.Read,
		frozen.LeaderHedgeWins.Proposal-beforeFreeze.LeaderHedgeWins.Proposal,
		frozen.LeaderAborts.Barrier-beforeFreeze.LeaderAborts.Barrier, frozen.LeaderAborts.Read-beforeFreeze.LeaderAborts.Read,
		frozen.LeaderAborts.Proposal-beforeFreeze.LeaderAborts.Proposal, end.LeaderAborts.Proposal,
		frozen.StaleProbeHedges-beforeFreeze.StaleProbeHedges, frozen.StaleProbeHedgeWins-beforeFreeze.StaleProbeHedgeWins,
		frozen.FollowerProbeHedges-beforeFreeze.FollowerProbeHedges, frozen.FollowerProbeHedgeWins-beforeFreeze.FollowerProbeHedgeWins,
		frozenFor.Round(time.Millisecond),
		h.stats[staleReadPhaseWarm].maxStale(), h.stats[staleReadPhaseFrozen].maxStale(), h.stats[staleReadPhaseThawed].maxStale(),
		h.stats[staleReadPhaseWarm].maxRYW(), h.stats[staleReadPhaseFrozen].maxRYW(), h.stats[staleReadPhaseThawed].maxRYW()))
	h.mu.Lock()
	t.Logf("stale read RF3 reads of 50 ms or more, frozen at %s, new leader %s later, thawed %s later:\n%s",
		frozenAt.Format("15:04:05.000"), time.Duration(newLeaderAfter.Load()).Round(time.Millisecond),
		frozenFor.Round(time.Millisecond), strings.Join(h.trace, "\n"))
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
	// Reads slower than staleReadReplicaCeiling.
	staleSlow, rywSlow atomic.Uint64
	// The long-staleness reader's successes, worst latency and slow reads.
	longOK, longMaxMicros, longSlow atomic.Uint64
}

func (stats *staleReadPhaseStats) maxStale() time.Duration {
	return time.Duration(stats.staleMaxMicros.Load()) * time.Microsecond
}

func (stats *staleReadPhaseStats) maxLong() time.Duration {
	return time.Duration(stats.longMaxMicros.Load()) * time.Microsecond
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

type staleReadEvent struct {
	kind    string
	sent    time.Time
	elapsed time.Duration
}

// countFrozenSentAfter counts frozen-phase operations of kind sent at or
// after at.
func (h *staleReadHarness) countFrozenSentAfter(kind string, at time.Time) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	count := 0
	for _, event := range h.events {
		if event.kind == kind && !event.sent.Before(at) {
			count++
		}
	}
	return count
}

// frozenMaxSentAfter reports, per kind, the worst latency of frozen-phase
// operations sent at or after at.
func (h *staleReadHarness) frozenMaxSentAfter(at time.Time) map[string]time.Duration {
	h.mu.Lock()
	defer h.mu.Unlock()
	worst := make(map[string]time.Duration)
	for _, event := range h.events {
		if !event.sent.Before(at) && event.elapsed > worst[event.kind] {
			worst[event.kind] = event.elapsed
		}
	}
	return worst
}

// frozenMaxPast reports, per kind, how far frozen-phase operations ran past
// max(their send time, at): the time spent after a moment they could no
// longer have been waiting for.
func (h *staleReadHarness) frozenMaxPast(at time.Time) map[string]time.Duration {
	h.mu.Lock()
	defer h.mu.Unlock()
	worst := make(map[string]time.Duration)
	for _, event := range h.events {
		from := at
		if event.sent.After(from) {
			from = event.sent
		}
		if past := event.sent.Add(event.elapsed).Sub(from); past > worst[event.kind] {
			worst[event.kind] = past
		}
	}
	return worst
}

// frozenFirst returns the first frozen-phase operation of kind sent at or
// after at.
func (h *staleReadHarness) frozenFirst(kind string, at time.Time) staleReadEvent {
	h.mu.Lock()
	defer h.mu.Unlock()
	var first staleReadEvent
	for _, event := range h.events {
		if event.kind == kind && !event.sent.Before(at) && (first.sent.IsZero() || event.sent.Before(first.sent)) {
			first = event
		}
	}
	return first
}

func (h *staleReadHarness) traceRead(kind string, phase int32, sent time.Time, elapsed time.Duration, outcome string) {
	if phase == staleReadPhaseFrozen {
		h.mu.Lock()
		if len(h.events) < 1<<18 {
			h.events = append(h.events, staleReadEvent{kind: kind, sent: sent, elapsed: elapsed})
		}
		h.mu.Unlock()
	}
	// Only reads slow enough to explain a latency bound are kept.
	if phase != staleReadPhaseFrozen && phase != staleReadPhaseThawed || elapsed < 50*time.Millisecond {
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

// staleReadFrontend is the node the test's sessions and scrapes use. It is
// replaced as a whole when the group leader moves onto it before the freeze.
type staleReadFrontend struct {
	index            int
	address, metrics string
	// joined counts sessions opened on this frontend.
	joined atomic.Int32
}

type staleReadHarness struct {
	t        *testing.T
	frontend atomic.Pointer[staleReadFrontend]
	ackCtx   context.Context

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
	// events records every frozen-phase operation: kind, send time, latency.
	events []staleReadEvent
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
		metrics, err := staleReadScrape(ctx, h.frontend.Load().metrics)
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
		metrics, err := staleReadScrape(ctx, h.frontend.Load().metrics)
		if err == nil {
			return metrics
		}
		if time.Now().After(deadline) {
			h.t.Fatalf("scrape %s: %v", h.frontend.Load().metrics, err)
		}
		if err := fusedWaitRetry(ctx, 50*time.Millisecond); err != nil {
			h.t.Fatalf("scrape %s: %v", h.frontend.Load().metrics, err)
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
	var connected *staleReadFrontend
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
		invoked := time.Now()
		seq := h.logs[writer].invoke(invoked)
		id := writer*staleReadIDBase + seq
		insert := fmt.Sprintf("INSERT INTO %s (id, writer) VALUES (%d, %d) ON CONFLICT DO NOTHING", staleReadTable, id, writer)
		// The row is retried to an acknowledgement even past cancellation,
		// bounded by the parent test context, so no outcome stays unknown.
		for {
			if front := h.frontend.Load(); connection != nil && front != connected {
				_ = connection.Close()
				connection = nil
			}
			if connection == nil {
				var err error
				connected = h.frontend.Load()
				if connection, err = staleReadOpenSession(h.ackCtx, connected.address, policy, 0); err != nil {
					if fusedWaitRetry(h.ackCtx, 50*time.Millisecond) != nil {
						h.busy.Add(-1)
						return
					}
					continue
				}
				connected.joined.Add(1)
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
		acked := time.Now()
		h.logs[writer].ack(acked)
		h.traceRead("write", phase, invoked, acked.Sub(invoked), "")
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
	if elapsed > staleReadReplicaCeiling {
		h.stats[phase].rywSlow.Add(1)
	}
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
//
// The long reader runs only while a node is frozen, with a staleness far
// above the freeze, so its cut stays closed on the remaining replicas and it
// never needs a leader: its latency is the replica-selection path alone.
func (h *staleReadHarness) staleRead(ctx context.Context, staleness time.Duration, long bool) {
	var connection net.Conn
	var connected *staleReadFrontend
	defer func() {
		if connection != nil {
			_ = connection.Close()
		}
	}()
	for ctx.Err() == nil {
		if front := h.frontend.Load(); connection != nil && front != connected {
			_ = connection.Close()
			connection = nil
		}
		if connection == nil {
			var err error
			connected = h.frontend.Load()
			if connection, err = staleReadOpenSession(ctx, connected.address, "stale", staleness); err != nil {
				if ctx.Err() == nil {
					h.violation("open stale session: %v", err)
				}
				return
			}
			connected.joined.Add(1)
		}
		phase := h.phase.Load()
		sent := time.Now()
		counts, result, err := staleReadQueryCounts(ctx, connection)
		received := time.Now()
		stats := &h.stats[phase]
		if long {
			staleReadObserveMax(&stats.longMaxMicros, received.Sub(sent))
			if received.Sub(sent) > staleReadReplicaCeiling {
				stats.longSlow.Add(1)
			}
			h.traceRead("stale-long", phase, sent, received.Sub(sent), result.code+result.message)
		} else {
			staleReadObserveMax(&stats.staleMaxMicros, received.Sub(sent))
			if received.Sub(sent) > staleReadReplicaCeiling {
				stats.staleSlow.Add(1)
			}
			h.traceRead("stale", phase, sent, received.Sub(sent), result.code+result.message)
		}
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
				required, allowed := h.logs[writer].bounds(sent.Add(-staleness-hlc.DefaultMaxOffset), received)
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
			if long {
				stats.longOK.Add(1)
			} else {
				stats.staleOK.Add(1)
				h.lastStaleSend.Store(sent.UnixNano())
				if phase == staleReadPhaseFrozen {
					h.postWindowOK.Store(true)
				}
				if complete && h.paused.Load() && h.busy.Load() == 0 {
					h.completeAfter.Store(sent.UnixNano())
				}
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
func staleReadOpenSession(ctx context.Context, address, policy string, staleness time.Duration) (net.Conn, error) {
	connection, err := fusedOpenDDLWire(ctx, address)
	if err != nil {
		return nil, err
	}
	statements := []string{"SET vibedb.read_policy = '" + policy + "'"}
	if policy == "stale" {
		statements = append(statements, "SET vibedb.read_staleness = '"+staleness.String()+"'")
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
		connection, err := staleReadOpenSession(ctx, address, policy, staleReadStaleness)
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

func staleReadSubServed(a, b gateway.ReplicatedReadServingSnapshot) gateway.ReplicatedReadServingSnapshot {
	return gateway.ReplicatedReadServingSnapshot{
		StaleFollowerClosed: a.StaleFollowerClosed - b.StaleFollowerClosed, StaleLeaderClosed: a.StaleLeaderClosed - b.StaleLeaderClosed,
		StaleLeaderFallback:    a.StaleLeaderFallback - b.StaleLeaderFallback,
		FollowerServedFollower: a.FollowerServedFollower - b.FollowerServedFollower, FollowerServedLeader: a.FollowerServedLeader - b.FollowerServedLeader,
	}
}

func staleReadAddServed(a, b gateway.ReplicatedReadServingSnapshot) gateway.ReplicatedReadServingSnapshot {
	return gateway.ReplicatedReadServingSnapshot{
		StaleFollowerClosed: a.StaleFollowerClosed + b.StaleFollowerClosed, StaleLeaderClosed: a.StaleLeaderClosed + b.StaleLeaderClosed,
		StaleLeaderFallback:    a.StaleLeaderFallback + b.StaleLeaderFallback,
		FollowerServedFollower: a.FollowerServedFollower + b.FollowerServedFollower, FollowerServedLeader: a.FollowerServedLeader + b.FollowerServedLeader,
	}
}

// staleReadLogLine logs one evidence line, failing if it could not reach
// the workflow's token check as one test2json output event.
func staleReadLogLine(t *testing.T, line string) {
	t.Helper()
	if len(line) > staleReadLogLineLimit-64 {
		t.Fatalf("evidence line of %d bytes would be split by test2json: %s", len(line), line)
	}
	t.Log(line)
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
		`vibedb_gateway_stale_reads_total{served="follower_closed"}`:       &snapshot.StaleFollowerClosed,
		`vibedb_gateway_stale_reads_total{served="leader_closed"}`:         &snapshot.StaleLeaderClosed,
		`vibedb_gateway_stale_reads_total{served="leader_fallback"}`:       &snapshot.StaleLeaderFallback,
		`vibedb_gateway_follower_reads_total{served="follower"}`:           &snapshot.FollowerServedFollower,
		`vibedb_gateway_follower_reads_total{served="leader"}`:             &snapshot.FollowerServedLeader,
		`vibedb_gateway_replica_probe_hedges_total{policy="stale"}`:        &snapshot.StaleProbeHedges,
		`vibedb_gateway_replica_probe_hedges_total{policy="follower"}`:     &snapshot.FollowerProbeHedges,
		`vibedb_gateway_replica_probe_hedge_wins_total{policy="stale"}`:    &snapshot.StaleProbeHedgeWins,
		`vibedb_gateway_replica_probe_hedge_wins_total{policy="follower"}`: &snapshot.FollowerProbeHedgeWins,
		`vibedb_gateway_leader_request_hedges_total{class="barrier"}`:      &snapshot.LeaderHedges.Barrier,
		`vibedb_gateway_leader_request_hedges_total{class="read"}`:         &snapshot.LeaderHedges.Read,
		`vibedb_gateway_leader_request_hedges_total{class="proposal"}`:     &snapshot.LeaderHedges.Proposal,
		`vibedb_gateway_leader_request_hedge_wins_total{class="barrier"}`:  &snapshot.LeaderHedgeWins.Barrier,
		`vibedb_gateway_leader_request_hedge_wins_total{class="read"}`:     &snapshot.LeaderHedgeWins.Read,
		`vibedb_gateway_leader_request_hedge_wins_total{class="proposal"}`: &snapshot.LeaderHedgeWins.Proposal,
		`vibedb_gateway_leader_request_aborts_total{class="barrier"}`:      &snapshot.LeaderAborts.Barrier,
		`vibedb_gateway_leader_request_aborts_total{class="read"}`:         &snapshot.LeaderAborts.Read,
		`vibedb_gateway_leader_request_aborts_total{class="proposal"}`:     &snapshot.LeaderAborts.Proposal,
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
	node, err := staleReadGroupLeaderWithin(ctx, cluster, table, excluded, 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	return node
}

// staleReadGroupLeaderWithin is staleReadGroupLeader without a testing.T:
// observations skip node excluded and the agreed leader is never on it.
func staleReadGroupLeaderWithin(ctx context.Context, cluster fusedProcessClusterManifest, table string, excluded int, timeout time.Duration) (int, error) {
	profile, err := servicetls.LoadProfile(cluster.GatewayCertificate, cluster.GatewayKey, cluster.Roots, fusedNodeProcessOID, time.Now)
	if err != nil {
		return -1, fmt.Errorf("load shard-control profile: %w", err)
	}
	addresses := make(map[rafttransport.NodeID]string, len(cluster.NodeManifests))
	nodes := make([]rafttransport.NodeID, len(cluster.NodeManifests))
	var key raftmember.GroupKey
	members := make(map[uint64]int)
	for index, node := range cluster.NodeManifests {
		nodeID, err := fusedProcessNodeID(node.Node)
		if err != nil {
			return -1, err
		}
		nodes[index] = nodeID
		raw, err := os.ReadFile(node.ServeManifest)
		if err != nil {
			return -1, err
		}
		var manifest fusedProcessNodeManifest
		if err := vibejson.Unmarshal(raw, &manifest); err != nil {
			return -1, err
		}
		addresses[nodeID] = manifest.Listeners["control"]
		for _, group := range manifest.Groups {
			identityRaw, err := os.ReadFile(group.SQL.IdentityPath)
			if err != nil {
				return -1, err
			}
			var identity sqldriver.ReplicatedShardStoreIdentity
			if err := identity.UnmarshalJSON(identityRaw); err != nil {
				return -1, err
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
		return -1, fmt.Errorf("table %s group key=%+v members=%v", table, key, members)
	}
	client, err := replicacontrol.NewClient(replicacontrol.ClientOptions{
		Opener:        staleReadControlOpener{profile: profile, addresses: addresses},
		ReadDeadline:  func() time.Time { return time.Now().Add(2 * time.Second) },
		WriteDeadline: func() time.Time { return time.Now().Add(2 * time.Second) },
	})
	if err != nil {
		return -1, err
	}
	var target uint64
	for member := range members {
		target = max(target, member)
	}
	request := replicacontrol.Request{Operation: sha256.Sum256([]byte("vibedb/stale-read-process/operation")),
		Step: sha256.Sum256([]byte("vibedb/stale-read-process/step")), Group: key, TargetMember: target}
	deadline := time.Now().Add(timeout)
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
			if node, ok := members[leader]; ok && count >= 2 && node != excluded {
				return node, nil
			}
		}
		last = fmt.Sprintf("%s votes=%v", last, votes)
		if err := fusedWaitRetry(ctx, 50*time.Millisecond); err != nil {
			break
		}
	}
	return -1, fmt.Errorf("table %s group has no agreed leader: %s", table, last)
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
