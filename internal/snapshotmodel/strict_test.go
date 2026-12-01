package snapshotmodel

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/histcheck"
)

// strictChaos runs StrictOrder under every fault at once: two seconds of
// skew on nodes and gateways, five gateways, pair cuts, whole-node
// isolations, restarts with clock reset, a late joiner, leader transfers,
// drops, reordering and coordinator death. Clients wait two seconds, so
// writes stalled behind a cut still complete and are checked.
func strictChaos(c *Config) {
	c.StrictOrder = true
	c.MaxSkew, c.Gateways = 2000*ms, 5
	c.PairPartitions, c.Isolations, c.JoinNode, c.Restarts, c.LeaderTransfers = 6, 16, true, 4, 10
	c.WriteFraction, c.WriteTimeout = 0.8, 2000*ms
}

// leaseAdversarial isolates the slow node of three over and over with exact
// gateway clocks, and turns off gateway and session propagation, so
// nothing but the clock rounds carries time to an isolated leader. The
// session checks rely on that propagation and are not asserted here.
func leaseAdversarial(c *Config) {
	c.StrictOrder, c.GatewaysExact, c.WriteTimeout = true, true, 2000*ms
	c.MaxSkew, c.NodeSkews, c.TargetNode = 500*ms, []int64{500 * ms, -500 * ms, 0}, 2
	c.Isolations, c.LeaderTransfers, c.Restarts, c.WriteFraction = 40, 0, 0, 0.9
	c.Mutations |= MutNoGatewayPropagation | MutSessionFloorIgnored
}

// rejoinAdversarial restarts that slow node and moves leadership to it
// often, with pair cuts and a 40 ms heartbeat, so a rejoined node stamps
// while out of reach of some peers.
func rejoinAdversarial(c *Config) {
	leaseAdversarial(c)
	c.Isolations, c.Restarts, c.LeaderTransfers, c.PairPartitions = 10, 12, 40, 60
	c.Heartbeat, c.LeaseDuration = 40*ms, 120*ms
}

// pinnedCutAdversarial keeps nodes 0 and 1 cut apart for the whole faulty
// phase, each holding a group quorum through node 2.
func pinnedCutAdversarial(c *Config) {
	leaseAdversarial(c)
	c.PinnedCut, c.Isolations = true, 0
}

// fastRestartAdversarial adds to that cut: node 2, the only node both can
// reach, restarts 40 times, each time faster than a lease it granted can
// expire.
func fastRestartAdversarial(c *Config) {
	pinnedCutAdversarial(c)
	c.FastRestart, c.TargetNode, c.Restarts = true, 3, 40
}

// deadNode stops node 1 for good half-way through a fault-free run.
func deadNode(c *Config) {
	quiet(c)
	c.StrictOrder, c.KillNodeAt = true, 1500*ms
}

// TestStrictOrderIsExactUnderChaos requires, in StrictOrder mode, every
// check to pass with timestamp-realtime-order exact for every pair (no
// causal-reverse note) across the strict-chaos profile, and counts how
// many schedules exercised each fault.
func TestStrictOrderIsExactUnderChaos(t *testing.T) {
	seeds := sweepSeeds(t)
	exercised := map[string]int{}
	start := time.Now()
	for seed := int64(1); seed <= int64(seeds); seed++ {
		cfg := DefaultConfig(seed)
		strictChaos(&cfg)
		res := Run(cfg)
		if len(res.Invariants) != 0 || len(res.Stalls) != 0 {
			t.Fatalf("seed %d: invariants %v stalls %v", seed, res.Invariants, res.Stalls)
		}
		out := check(t, cfg, res)
		for _, v := range out.Violations {
			t.Fatalf("seed %d: %s", seed, res.History.Witness(v))
		}
		if len(out.Inconclusive) != 0 || len(out.Notes) != 0 {
			t.Fatalf("seed %d: inconclusive %v notes %v", seed, out.Inconclusive, out.Notes)
		}
		st := res.Stats
		for name, hit := range map[string]bool{
			"pair cut or isolation": st.PairCuts > 0, "restart with clock reset": st.Reopens > 0,
			"join or rejoin handshake": st.Handshakes > 0, "leader change": st.LeaderChanges > 0,
			"coordinator death": st.CoordinatorDeaths > 0, "stamp held for want of a lease": st.StampsHeld > 0,
			"unknown write": st.UnknownWrites > 0, "snapshot install": st.SnapshotInstalls > 0,
			"write acknowledged after its stamper lost the lease majority": st.AckedAfterLeaseLost > 0,
		} {
			if hit {
				exercised[name]++
			}
		}
		if st.StampsOutsideLease != 0 {
			t.Fatalf("seed %d: %d stamps outside the lease rules", seed, st.StampsOutsideLease)
		}
	}
	t.Logf("%d seeds in %v; schedules exercising each fault: %v", seeds, time.Since(start), exercised)
	if exercised["write acknowledged after its stamper lost the lease majority"] == 0 {
		t.Error("no write was acknowledged after its stamper lost its lease majority")
	}
	for name, n := range exercised {
		if n == 0 {
			t.Errorf("no schedule exercised %s", name)
		}
	}
}

// TestStrictOrderHoldsWithoutPropagation runs the adversarial profiles
// unmutated: timestamp order must be exact with nothing but clock rounds.
func TestStrictOrderHoldsWithoutPropagation(t *testing.T) {
	for _, p := range []profile{{"lease-adversarial", leaseAdversarial}, {"rejoin-adversarial", rejoinAdversarial},
		{"pinned-cut", pinnedCutAdversarial}, {"fast-restart", fastRestartAdversarial}} {
		for seed := int64(1); seed <= int64(sweepSeeds(t)); seed++ {
			cfg := DefaultConfig(seed)
			p.tune(&cfg)
			res := Run(cfg)
			if v, bad := check(t, cfg, res).First(histcheck.TimestampRealTimeOrder); bad {
				t.Fatalf("%s seed %d: %s", p.name, seed, res.History.Witness(v))
			}
		}
	}
}

// TestNonStrictModelFailsStrictOrder judges the non-strict model by the
// strict rule under strict-chaos: it must fail, or the strict sweep proves
// nothing.
func TestNonStrictModelFailsStrictOrder(t *testing.T) {
	failed := 0
	for seed := int64(1); seed <= 20; seed++ {
		cfg := DefaultConfig(seed)
		strictChaos(&cfg)
		cfg.StrictOrder = false
		res := Run(cfg)
		cfg.StrictOrder = true
		if check(t, cfg, res).Has(histcheck.TimestampRealTimeOrder) {
			failed++
		}
	}
	if failed == 0 {
		t.Fatal("the non-strict model never reversed real-time order under strict-chaos")
	}
	t.Logf("non-strict model reversed real-time order in %d of 20 strict-chaos schedules", failed)
}

func quantiles(xs []int64) string {
	if len(xs) == 0 {
		return "n=0"
	}
	ys := slices.Clone(xs)
	slices.Sort(ys)
	q := func(p float64) time.Duration { return time.Duration(ys[int(p*float64(len(ys)-1))]) }
	return fmt.Sprintf("n=%d p50=%v p90=%v p99=%v max=%v", len(ys), q(0.5), q(0.9), q(0.99), q(1))
}

// quiet turns every fault off: drops, restarts, transitions, transfers,
// partitions and coordinator death.
func quiet(c *Config) {
	c.DropRate, c.Restarts, c.Transitions, c.LeaderTransfers, c.CoordinatorDeath = 0, 0, 0, 0, 0
}

// TestStrictOrderCost reports what StrictOrder adds, in model time:
// acknowledgement latency of writes against the non-strict mode, the
// confirmation round alone, with all nodes healthy, with one slow node, and
// across the death of a node; and clock-protocol messages per acknowledged
// write as the node count grows. Bounds asserted are loose; the log is the
// measurement.
func TestStrictOrderCost(t *testing.T) {
	type outcome struct{ latency, confirm []int64 }
	measure := func(tune func(*Config)) (outcome, Stats, int) {
		var o outcome
		var st Stats
		acked := 0
		for seed := int64(1); seed <= 20; seed++ {
			cfg := DefaultConfig(seed)
			quiet(&cfg)
			tune(&cfg)
			res := Run(cfg)
			o.latency = append(o.latency, res.WriteLatencies...)
			o.confirm = append(o.confirm, res.ConfirmWaits...)
			st.Add(res.Stats)
			acked += len(res.WriteLatencies)
		}
		return o, st, acked
	}
	base, _, _ := measure(func(*Config) {})
	steady, _, _ := measure(func(c *Config) { c.StrictOrder = true })
	slow, _, _ := measure(func(c *Config) { c.StrictOrder, c.SlowNode, c.SlowDelay = true, 3, 20*ms })
	_, steadyStats, steadyAcked := measure(func(c *Config) { c.StrictOrder = true })
	t.Logf("persisted ceiling writes, healthy: %d for %d acknowledged writes", steadyStats.CeilingWrites, steadyAcked)
	death, deathStats, _ := measure(deadNode)
	t.Logf("longest proposal hold for want of a lease, one node dies: %v", time.Duration(deathStats.MaxStampHold))
	t.Logf("write latency, non-strict:        %s", quantiles(base.latency))
	t.Logf("write latency, strict, healthy:   %s", quantiles(steady.latency))
	t.Logf("confirmation round, healthy:      %s", quantiles(steady.confirm))
	t.Logf("confirmation round, one slow node (+20 ms): %s", quantiles(slow.confirm))
	t.Logf("confirmation round, one node dies: %s", quantiles(death.confirm))
	if p50 := func(xs []int64) int64 { ys := slices.Clone(xs); slices.Sort(ys); return ys[len(ys)/2] }; p50(steady.latency) <= p50(base.latency) {
		t.Fatal("StrictOrder acknowledged no slower than the default mode at the median")
	}
	if m := slices.Max(death.confirm); m > 4*DefaultConfig(0).LeaseDuration {
		t.Fatalf("confirmation stalled %v after a node died; lease is %v", time.Duration(m), time.Duration(DefaultConfig(0).LeaseDuration))
	}
	for _, n := range []int{3, 5, 7} {
		_, st, acked := measure(func(c *Config) { c.StrictOrder, c.Nodes = true, n })
		_, base, _ := measure(func(c *Config) { c.Nodes = n })
		t.Logf("%d nodes: per acknowledged write %.1f confirmation messages and %.1f lease heartbeat messages (%d writes; non-strict sends %d)",
			n, float64(st.ClockMessages-st.HeartbeatMessages)/float64(max(acked, 1)),
			float64(st.HeartbeatMessages)/float64(max(acked, 1)), acked, base.ClockMessages)
	}
}
