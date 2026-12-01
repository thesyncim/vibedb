package snapshotmodel

import (
	"bytes"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/histcheck"
)

// sweepEnvironment selects the long sweep: VIBEDB_SNAPSHOT_MODEL_SEEDS=<n>.
const sweepEnvironment = "VIBEDB_SNAPSHOT_MODEL_SEEDS"

// defaultSweepSeeds keeps the default go test run short.
const defaultSweepSeeds = 200

func check(t *testing.T, cfg Config, res Result) histcheck.Result {
	t.Helper()
	out, err := histcheck.CheckHistory(res.History, histcheck.Options{MaxSkew: cfg.MaxSkew, StrictRealTime: cfg.StrictOrder})
	if err != nil {
		t.Fatalf("seed %d: invalid history: %v", cfg.Seed, err)
	}
	return out
}

// clockStress widens the skew bound, puts every write of a group on one
// key, and moves leaders often: the regime where a missing clock handoff
// becomes visible.
func clockStress(c *Config) { c.MaxSkew, c.Keys, c.LeaderTransfers = 50*ms, 1, 40 }

// hugeSkew gives every clock a skew of up to two seconds across five
// gateways. Strong reads and writes must stay linearizable regardless.
func hugeSkew(c *Config) { c.MaxSkew, c.Gateways = 2000*ms, 5 }

// churn restarts nodes, moves leaders and runs transitions often, so floor
// resets happen in every run.
func churn(c *Config) { c.Restarts, c.Transitions, c.LeaderTransfers = 12, 12, 20 }

// reopenHeavy restarts nodes constantly and lets stale reads reach 400 ms
// back, past a restart's downtime: a reopened replica's lost window only
// matters to a read whose T precedes the replica's CommitClock at reopen.
func reopenHeavy(c *Config) { c.Restarts, c.StaleBound = 60, 400*ms }

// handoffStress moves leaders 150 times with 200 ms of skew and one key
// per group, so a new leader's clock often trails the last stamp when a
// write to the same key reaches it.
func handoffStress(c *Config) { c.MaxSkew, c.Keys, c.LeaderTransfers = 200*ms, 1, 150 }

type profile struct {
	name string
	tune func(*Config)
}

var profiles = []profile{
	{"default", func(*Config) {}},
	{"clock-stress", clockStress},
	{"huge-skew", hugeSkew},
	{"churn", churn},
	{"reopen-heavy", reopenHeavy},
	{"handoff-stress", handoffStress},
}

func sweepSeeds(t *testing.T) int {
	t.Helper()
	raw := os.Getenv(sweepEnvironment)
	if raw == "" {
		return defaultSweepSeeds
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		t.Fatalf("%s=%q", sweepEnvironment, raw)
	}
	return n
}

// TestModelSweepPassesChecker runs the unmutated model over a seed sweep in
// every profile. Every history must pass every check with no inconclusive
// result, the model must report no stall, no internal invariant failure
// and no CommitClock regression, and the sweep must exercise every fault
// and read path it claims to. Causal reversals are counted, not failed.
func TestModelSweepPassesChecker(t *testing.T) {
	seeds := sweepSeeds(t)
	for _, p := range profiles {
		t.Run(p.name, func(t *testing.T) {
			start := time.Now()
			var total Stats
			ops, writes, reversals, exposed := 0, 0, 0, 0
			var largest int64
			for seed := int64(1); seed <= int64(seeds); seed++ {
				cfg := DefaultConfig(seed)
				p.tune(&cfg)
				res := Run(cfg)
				if len(res.Invariants) != 0 {
					t.Fatalf("seed %d: model invariants: %v", seed, res.Invariants)
				}
				if len(res.Stalls) != 0 {
					t.Fatalf("seed %d: %v", seed, res.Stalls[0])
				}
				out := check(t, cfg, res)
				for _, v := range out.Violations {
					t.Fatalf("seed %d: %s", seed, res.History.Witness(v))
				}
				if len(out.Inconclusive) != 0 {
					t.Fatalf("seed %d: inconclusive %+v", seed, out.Inconclusive)
				}
				for _, n := range out.Notes {
					reversals++
					if n.Exposed != 0 {
						exposed++
					}
					a, b := opByID(res.History, n.Ops[0]), opByID(res.History, n.Ops[1])
					largest = max(largest, a.TS.WallTime-b.TS.WallTime)
				}
				for _, op := range res.History.Ops {
					if op.Kind == histcheck.KindWrite && op.Outcome == histcheck.OK {
						writes++
					}
				}
				total.Add(res.Stats)
				ops += len(res.History.Ops)
			}
			t.Logf("%d seeds, %d ops, %v: %+v", seeds, ops, time.Since(start), total)
			t.Logf("causal-reverse: %d of %d acknowledged writes (%.3f%%), %d exposed by a read, largest %v (bound 2*MaxSkew)",
				reversals, writes, 100*float64(reversals)/float64(max(writes, 1)), exposed, time.Duration(largest))
			if total.ClockRegressions != 0 {
				t.Fatalf("CommitClock regressed %d times", total.ClockRegressions)
			}
			checkCoverage(t, total)
		})
	}
}

// TestHugeSkewProducesCausalReversals proves the huge-skew profile really
// exercises the anomaly the default profiles barely reach, while every
// safety check still passes (TestModelSweepPassesChecker).
func TestHugeSkewProducesCausalReversals(t *testing.T) {
	reversals := 0
	for seed := int64(1); seed <= 20; seed++ {
		cfg := DefaultConfig(seed)
		hugeSkew(&cfg)
		reversals += check(t, cfg, Run(cfg)).Count(histcheck.CausalReverse)
	}
	if reversals == 0 {
		t.Fatal("no causal reversal in 20 huge-skew runs")
	}
}

// TestOneBadClockDragsTimeButBreaksNoCheck runs node 0 two seconds ahead of
// true time, outside MaxSkew. Leaders absorb every timestamp they receive,
// so its stamps spread to every group through ticks, commit timestamps and
// gateways. Linearizability, snapshot consistency, atomic visibility and
// the session checks hold. What it costs is measured and reported:
// entries stamped ahead of true time, stale reads that refuse because the
// before-image floors now lie in the future, and stale reads whose T is
// below the timestamp of a write acknowledged long before they began.
func TestOneBadClockDragsTimeButBreaksNoCheck(t *testing.T) {
	type cost struct {
		stats                        Stats
		staleOK, staleBeyond, refuse int
		orderViolations, staleness   int
	}
	measure := func(badClock int64) cost {
		var c cost
		for seed := int64(1); seed <= 40; seed++ {
			cfg := DefaultConfig(seed)
			cfg.BadClock = badClock
			res := Run(cfg)
			if len(res.Invariants) != 0 || len(res.Stalls) != 0 {
				t.Fatalf("bad clock %d seed %d: invariants %v stalls %v", badClock, seed, res.Invariants, res.Stalls)
			}
			out := check(t, cfg, res)
			for _, v := range out.Violations {
				switch v.Check {
				case histcheck.TimestampRealTimeOrder:
					// Promised only under MaxSkew, and only across scopes.
					if !strings.Contains(v.Message, "by more than 2*MaxSkew") {
						t.Fatalf("bad clock %d seed %d: in-scope reversal %s", badClock, seed, res.History.Witness(v))
					}
					c.orderViolations++
				case histcheck.StalenessBound:
					c.staleness++ // promised only under MaxSkew
				default:
					t.Fatalf("bad clock %d seed %d: %s", badClock, seed, res.History.Witness(v))
				}
			}
			c.stats.Add(res.Stats)
			ok, beyond, refused := staleCost(res.History, cfg)
			c.staleOK += ok
			c.staleBeyond += beyond
			c.refuse += refused
		}
		return c
	}
	good, bad := measure(0), measure(2000*ms)
	for name, c := range map[string]cost{"all clocks within MaxSkew": good, "node 0 two seconds ahead": bad} {
		t.Logf("%s: stamps ahead %d (max %v), stale reads ok %d, refused %d, below an old acknowledged write %d; skew-conditional violations: real-time order %d, staleness %d",
			name, c.stats.StampsAhead, time.Duration(c.stats.MaxStampAhead), c.staleOK, c.refuse, c.staleBeyond, c.orderViolations, c.staleness)
	}
	if good.stats.StampsAhead != 0 || bad.stats.StampsAhead == 0 {
		t.Fatalf("stamps ahead: good %d bad %d", good.stats.StampsAhead, bad.stats.StampsAhead)
	}
	if bad.refuse <= good.refuse {
		t.Fatalf("a bad clock did not raise history-unavailable refusals: good %d bad %d", good.refuse, bad.refuse)
	}
	if bad.staleBeyond <= good.staleBeyond {
		t.Fatalf("a bad clock did not make stale reads staler: good %d bad %d", good.staleBeyond, bad.staleBeyond)
	}
}

// staleCost counts OK and refused stale reads, and OK stale reads whose T
// is below the commit timestamp of a write on a key they read that was
// acknowledged more than bound + 2*MaxSkew before the read began: data the
// staleness bound promised and the timestamp order hides.
func staleCost(h *histcheck.History, cfg Config) (ok, beyond, refused int) {
	for _, r := range h.Ops {
		if r.Kind != histcheck.KindStaleRead {
			continue
		}
		if r.Outcome == histcheck.Refused {
			refused++
			continue
		}
		if r.Outcome != histcheck.OK {
			continue
		}
		ok++
		deadline := r.Invoke - r.Staleness - 2*cfg.MaxSkew
	scan:
		for _, w := range h.Ops {
			if w.Kind != histcheck.KindWrite || w.Outcome != histcheck.OK || w.Complete >= deadline || !r.TS.Less(w.TS) {
				continue
			}
			for _, m := range w.Writes {
				for _, o := range r.Reads {
					if m.Key == o.Key {
						beyond++
						break scan
					}
				}
			}
		}
	}
	return ok, beyond, refused
}

// smallRun is a short workload whose histories mostly stay within the
// default search budget once commit timestamps are removed. The default
// workload does not: with every write a variable, the search exhausts it.
func smallRun(c *Config) { c.Workload, c.Sessions = 1000*ms, 3 }

// TestModelSweepWithoutCommitTimestamps strips every write's commit
// timestamp, as a system that does not expose one would record it. Every
// write becomes a variable of the snapshot-consistency search. The checker
// must find no violation, and must decide at least 95% of histories within
// its budget; the rest are inconclusive, never passes.
func TestModelSweepWithoutCommitTimestamps(t *testing.T) {
	seeds := max(sweepSeeds(t)/4, 1)
	ops, undecided := 0, 0
	defer func() { t.Logf("%d seeds, %d ops, %d undecided", seeds, ops, undecided) }()
	for seed := int64(1); seed <= int64(seeds); seed++ {
		cfg := DefaultConfig(seed)
		smallRun(&cfg)
		res := Run(cfg)
		ops += len(res.History.Ops)
		for i := range res.History.Ops {
			if res.History.Ops[i].Kind == histcheck.KindWrite {
				res.History.Ops[i].HasTS = false
			}
		}
		out := check(t, cfg, res)
		for _, v := range out.Violations {
			t.Fatalf("seed %d: %s", seed, res.History.Witness(v))
		}
		if len(out.Inconclusive) != 0 {
			undecided++
		}
	}
	if undecided*20 > seeds {
		t.Fatalf("%d of %d histories undecided", undecided, seeds)
	}
}

// TestModelSweepWithoutAnyTimestamps strips commit timestamps and every
// read's T, turning stale and strong reads into plain multi-key reads: the
// shape of today's per-group-cut histories. Only unexplained-read,
// fractured-read and per-key linearizability apply, and none may fire.
func TestModelSweepWithoutAnyTimestamps(t *testing.T) {
	seeds := sweepSeeds(t)
	for seed := int64(1); seed <= int64(seeds); seed++ {
		cfg := DefaultConfig(seed)
		res := Run(cfg)
		for i := range res.History.Ops {
			op := &res.History.Ops[i]
			op.HasTS = false
			if op.Kind == histcheck.KindStaleRead || op.Kind == histcheck.KindStrongRead {
				op.Kind, op.Staleness = histcheck.KindSnapshotRead, 0
			}
		}
		out := check(t, cfg, res)
		for _, v := range out.Violations {
			t.Fatalf("seed %d: %s", seed, res.History.Witness(v))
		}
		if len(out.Inconclusive) != 0 {
			t.Fatalf("seed %d: inconclusive %+v", seed, out.Inconclusive)
		}
	}
}

// TestModelRunIsDeterministicAndEncodable requires byte-identical JSON
// lines from two runs of one seed, and that the encoding decodes, through
// the strict reader, to a history that still passes.
func TestModelRunIsDeterministicAndEncodable(t *testing.T) {
	cfg := DefaultConfig(7)
	encode := func() []byte {
		var buf bytes.Buffer
		if err := histcheck.WriteJSONLines(&buf, Run(cfg).History); err != nil {
			t.Fatal(err)
		}
		return buf.Bytes()
	}
	first, second := encode(), encode()
	if !bytes.Equal(first, second) {
		t.Fatal("two runs of one seed produced different histories")
	}
	decoded, err := histcheck.ReadJSONLines(bytes.NewReader(first))
	if err != nil {
		t.Fatal(err)
	}
	out, err := histcheck.CheckHistory(decoded, histcheck.Options{MaxSkew: cfg.MaxSkew})
	if err != nil || len(out.Violations) != 0 || len(out.Inconclusive) != 0 {
		t.Fatalf("decoded history: err=%v violations=%v inconclusive=%v", err, out.Violations, out.Inconclusive)
	}
}

func checkCoverage(t *testing.T, total Stats) {
	t.Helper()
	for name, n := range map[string]int{
		"cross-group strong reads": total.CrossGroupStrongReads, "stale reads": total.StaleReads,
		"history-unavailable refusals": total.HistoryUnavailable, "unknown writes": total.UnknownWrites,
		"coordinator deaths": total.CoordinatorDeaths, "recoveries": total.Recoveries,
		"snapshot installs": total.SnapshotInstalls, "leader changes": total.LeaderChanges,
		"reopens": total.Reopens, "transitions": total.Transitions, "ticks": total.Ticks,
		"not-closed retries": total.NotClosedRetries, "aborted transactions": total.AbortedTransactions,
		"window prunings": total.Prunings,
	} {
		if n == 0 {
			t.Errorf("sweep never exercised %s", name)
		}
	}
}

// mutationCase names the bug, the checks that exist for it, the profile it
// runs under, and the seeds on which every check must fire. The seeds are
// fixed, so the test is deterministic; TestMutationCatchRates measured
// them and the catch rate behind them.
type mutationCase struct {
	name     string
	mutation Mutation
	checks   []histcheck.Check // every one must fire; empty means a stall
	profile  profile
	seeds    []int64
}

var mutationCases = []mutationCase{
	{"commit at min of prepare ts", MutCommitAtMin, []histcheck.Check{histcheck.SnapshotInconsistent}, profiles[0], []int64{1, 2, 3}},
	{"closure ignores prepared", MutClosureIgnoresPrepared, []histcheck.Check{histcheck.SnapshotInconsistent}, profiles[0], []int64{1, 2, 3}},
	{"read fresher than T below floor", MutReadFresherBelowFloor, []histcheck.Check{histcheck.SnapshotInconsistent}, profiles[0], []int64{1, 2, 3}},
	{"floor not reset on snapshot install", MutFloorNotResetOnSnapshot, []histcheck.Check{histcheck.SnapshotInconsistent}, profiles[0], []int64{1, 23, 24}},
	{"floor not reset on reopen", MutFloorNotResetOnReopen, []histcheck.Check{histcheck.SnapshotInconsistent}, profiles[4], []int64{1, 2, 3}},
	{"floor not reset on transition", MutFloorNotResetOnTransition, []histcheck.Check{histcheck.SnapshotInconsistent}, profiles[3], []int64{1, 2, 5}},
	{"tick skipped", MutSkipTick, nil, profiles[0], []int64{1, 2, 3}},
	{"no clock handoff at leader change", MutNoClockHandoff, []histcheck.Check{histcheck.SnapshotInconsistent}, profiles[5], []int64{1, 2, 3}},
	{"participant visible early", MutParticipantVisibleEarly, []histcheck.Check{histcheck.FracturedRead}, profiles[0], []int64{1, 2, 3}},
	{"abort applies writes", MutAbortAppliesWrites, []histcheck.Check{histcheck.UnexplainedRead}, profiles[0], []int64{1, 2, 3}},
	{"leader read from follower", MutLeaderReadFromFollower, []histcheck.Check{histcheck.Nonlinearizable}, profiles[0], []int64{2, 4, 7}},
	{"session floor ignored", MutSessionFloorIgnored, []histcheck.Check{histcheck.SessionTimestampRegression, histcheck.ReadYourWrites}, profiles[2], []int64{1, 2, 3}},
	{"gateway does not propagate its observed max", MutNoGatewayPropagation, []histcheck.Check{histcheck.TimestampRealTimeOrder}, profiles[2], []int64{2, 7, 9}},
	{"stale read at replica closure", MutStaleReadAtClosed, []histcheck.Check{histcheck.StalenessBound}, profiles[0], []int64{1, 2, 3}},
	{"strong read takes T from the gateway clock", MutStrongReadGatewayClock, []histcheck.Check{histcheck.Nonlinearizable}, profiles[2], []int64{1, 2, 3}},
	{"strong read uses min of leader clocks", MutStrongReadMin, []histcheck.Check{histcheck.Nonlinearizable}, profiles[0], []int64{2, 3, 4}},
	{"strong read answers without closing T", MutStrongReadNoClose, []histcheck.Check{histcheck.SnapshotInconsistent}, profiles[0], []int64{1, 2, 3}},
	{"acknowledge at decision", MutAckAtDecision, []histcheck.Check{histcheck.Nonlinearizable}, profiles[2], []int64{4, 7, 16}},
	{"lease observer drops a holder early", MutLeaseObserverEarly, []histcheck.Check{histcheck.TimestampRealTimeOrder}, profile{"lease-adversarial", leaseAdversarial}, []int64{1, 11, 19}},
	{"lease holder stamps past expiry", MutHolderPastExpiry, []histcheck.Check{histcheck.TimestampRealTimeOrder}, profile{"lease-adversarial", leaseAdversarial}, []int64{6, 7, 9}},
	{"restarted node skips the handshake", MutSkipHandshake, []histcheck.Check{histcheck.TimestampRealTimeOrder}, profile{"rejoin-adversarial", rejoinAdversarial}, []int64{74, 107, 114}},
	{"rejoined node not added to must-ack sets", MutJoinerNotAdded, []histcheck.Check{histcheck.TimestampRealTimeOrder}, profile{"rejoin-adversarial", rejoinAdversarial}, []int64{17, 46, 86}},
	{"restarted peer confirms during its quarantine", MutNoRestartQuarantine, []histcheck.Check{histcheck.TimestampRealTimeOrder}, profile{"fast-restart", fastRestartAdversarial}, []int64{28}},
	{"acknowledge on the stamper's must-ack set only", MutStamperSetOnly, []histcheck.Check{histcheck.TimestampRealTimeOrder}, profile{"pinned-cut", pinnedCutAdversarial}, []int64{1, 3, 13}},
	{"stamp only with leases from every peer", MutAllPeerLeases, nil, profile{"dead-node", deadNode}, []int64{1, 2, 3}},
	{"restart without the persisted ceiling", MutNoCeiling, []histcheck.Check{histcheck.TimestampRealTimeOrder}, profile{"rejoin-adversarial", rejoinAdversarial}, []int64{1831}},
}

func runMutation(t *testing.T, mc mutationCase, seed int64) (Result, histcheck.Result, bool) {
	cfg := DefaultConfig(seed)
	mc.profile.tune(&cfg)
	cfg.Mutations |= mc.mutation
	res := Run(cfg)
	if len(mc.checks) == 0 {
		return res, histcheck.Result{}, len(res.Stalls) > 0
	}
	out := check(t, cfg, res)
	hit := true
	for _, c := range mc.checks {
		hit = hit && out.Has(c)
	}
	return res, out, hit
}

// TestMutationCatchRates measures, per mutation, the share of seeds whose
// history its checks catch, and lists the first catching seeds. It runs
// only when VIBEDB_SNAPSHOT_MODEL_RATES names a seed count.
func TestMutationCatchRates(t *testing.T) {
	raw := os.Getenv("VIBEDB_SNAPSHOT_MODEL_RATES")
	if raw == "" {
		t.Skip("set VIBEDB_SNAPSHOT_MODEL_RATES=<seeds> to measure catch rates")
	}
	seeds, err := strconv.Atoi(raw)
	if err != nil || seeds <= 0 {
		t.Fatalf("VIBEDB_SNAPSHOT_MODEL_RATES=%q", raw)
	}
	for _, mc := range mutationCases {
		caught := 0
		var first []int64
		for seed := int64(1); seed <= int64(seeds); seed++ {
			if _, _, hit := runMutation(t, mc, seed); hit {
				caught++
				if len(first) < 3 {
					first = append(first, seed)
				}
			}
		}
		t.Logf("%-46s %-12s caught %4d/%d, first %v", mc.name, mc.profile.name, caught, seeds, first)
	}
}

// TestMutationsAreCaught requires every listed seed of every mutation to
// trip all of its checks, and prints the first witness.
func TestMutationsAreCaught(t *testing.T) {
	for _, mc := range mutationCases {
		t.Run(mc.name, func(t *testing.T) {
			if len(mc.seeds) == 0 {
				t.Fatal("no seeds listed")
			}
			for i, seed := range mc.seeds {
				res, out, hit := runMutation(t, mc, seed)
				if !hit {
					t.Fatalf("seed %d (%s profile) did not trip %v", seed, mc.profile.name, mc.checks)
				}
				if i > 0 {
					continue
				}
				if len(mc.checks) == 0 {
					t.Logf("seed %d: %v", seed, res.Stalls[0])
					continue
				}
				for _, c := range mc.checks {
					v, _ := out.First(c)
					t.Logf("seed %d:\n%s", seed, res.History.Witness(v))
				}
			}
		})
	}
}

func opByID(h *histcheck.History, id uint64) histcheck.Op {
	for _, op := range h.Ops {
		if op.ID == id {
			return op
		}
	}
	return histcheck.Op{}
}
