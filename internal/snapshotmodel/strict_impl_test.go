package snapshotmodel

import (
	"github.com/thesyncim/vibedb/internal/hlc"
)

// StrictOrder mode: clock rounds instead of commit wait.
//
// Every write acknowledged before another is invoked gets the smaller
// timestamp, for any two writes, with no assumption on clock offset; the
// only clock assumption is a bounded rate drift RateDrift of each node's
// elapsed clock. Rules (each is what a StrictOrder mutation breaks):
//
//   - Stamping lease. Node X sends each peer a heartbeat stamped with X's
//     elapsed clock at send; the peer acknowledges with its HLC, which X
//     absorbs. X holds a lease from that peer until send + LeaseDuration on
//     X's elapsed clock. X may stamp only while it holds leases from a
//     majority of nodes, itself included.
//   - Must-ack set. A peer q counts X in M(q) from the moment q
//     acknowledges X's heartbeat until LeaseDuration*(1+rho)/(1-rho) on q's
//     elapsed clock after the last one: by then X's lease from q has
//     expired in real time, whatever the rates within rho.
//   - Forward. To confirm a timestamp c, q absorbs c, pushes c to every
//     member of M(q), and confirms once every member still in M(q) has
//     absorbed it (a member that leaves M(q) no longer counts).
//   - Acknowledge. A write with timestamp ts is acknowledged when it is
//     durable and a majority of nodes confirmed ts. The confirmation starts
//     when ts is stamped, overlapping replication.
//   - Persisted ceiling. Before confirming c, a node durably raises a
//     persisted HLC ceiling to at least c (in steps of CeilingStep); a
//     restarted node's HLC starts at or above it. Without it, a node that
//     confirmed ts(A), restarted, and had not applied A grants a lease
//     carrying a clock below ts(A).
//   - Restart quarantine. A restarted node confirms nothing until the
//     observer wait has passed since it started: a lease it granted before
//     the restart may still be valid, and its must-ack set was lost.
//   - Restart and join. A restarted or joining node's HLC starts from its
//     physical clock raised to the largest stamp in its durable logs; its
//     leases are gone, so it may stamp only after a majority of nodes
//     acknowledged its heartbeats, each acknowledgement carrying that
//     node's clock. A peer resets what it knows a restarted node confirmed.
//
// Majorities are counted over the configured node set; changing that set
// would need every node to agree on it, which the model does not cover.
//
// Why it holds: let A be acknowledged with majority C of confirmers, and B
// stamped later by X holding leases from majority S. Some q is in both. If
// X's lease from q was granted before q confirmed ts(A), X was in M(q) at
// that confirmation (q keeps it there past the lease's real expiry), so q
// pushed ts(A) to X and waited; otherwise the lease grant carried q's HLC,
// already >= ts(A). Either way X's HLC >= ts(A) before X stamps B.

type strictWaiter struct {
	c     hlc.Timestamp
	done  func()
	since int64
}

type strictNode struct {
	rate        float64
	incarnation int
	leaseFrom   []int64 // holder: local elapsed expiry of the lease each peer granted
	leaseTrue   []int64 // the expiry the rules allow, kept to measure mutations
	lastHB      []int64 // observer: local elapsed when this node last granted each peer
	added       []bool  // observer: peer is in this node's must-ack set
	seenInc     []int   // observer: last incarnation heard from each peer
	notAdded    []bool  // MutJoinerNotAdded: a rejoined peer never enters M
	confirmedTo []hlc.Timestamp
	pushedTo    []hlc.Timestamp
	pushedAt    []int64
	waiters     []strictWaiter
	armed       bool
	skipLeases  bool // MutSkipHandshake after a restart
	// ceiling is the persisted HLC ceiling: durable, it survives restarts.
	ceiling hlc.Timestamp
	// quarantineUntil is the local elapsed time before which this node,
	// just restarted, confirms nothing: until then a lease it granted
	// before the restart may still be valid, and its must-ack set is gone.
	quarantineUntil int64
}

func (s *sim) strictInit() {
	n := len(s.nodes)
	s.strict = make([]strictNode, n)
	for i := range n {
		s.strict[i] = strictNode{rate: (s.rng.Float64()*2 - 1) * s.cfg.RateDrift, incarnation: 1}
		s.strictReset(i)
	}
	for i := range n {
		i := i
		s.after(s.rng.Int63n(s.cfg.Heartbeat), func() { s.heartbeat(i) })
	}
}

func (s *sim) strictReset(i int) {
	n := len(s.nodes)
	st := &s.strict[i]
	st.leaseFrom = make([]int64, n)
	st.leaseTrue = make([]int64, n)
	st.lastHB = make([]int64, n)
	st.added = make([]bool, n)
	st.seenInc = make([]int, n)
	st.notAdded = make([]bool, n)
	st.confirmedTo = make([]hlc.Timestamp, n)
	st.pushedTo = make([]hlc.Timestamp, n)
	st.pushedAt = make([]int64, n)
	st.waiters = nil
}

// strictStart runs when a node comes up: fresh leases and must-ack state,
// and an HLC raised to the largest stamp in its durable logs.
func (s *sim) strictStart(i int) {
	st := &s.strict[i]
	st.incarnation++
	s.strictReset(i)
	for gi := range s.groups {
		s.update(s.nodes[i].clockNode, s.groups[gi].replicas[i].commitClock)
	}
	if !s.has(MutNoCeiling) {
		s.update(s.nodes[i].clockNode, st.ceiling)
	}
	st.skipLeases = s.has(MutSkipHandshake)
	if !s.has(MutNoRestartQuarantine) {
		st.quarantineUntil = s.elapsed(i) + s.observerWait()
	}
	s.stats.Handshakes++
}

func (s *sim) elapsed(i int) int64 { return int64(float64(s.now) * (1 + s.strict[i].rate)) }

func (s *sim) observerWait() int64 {
	if s.has(MutLeaseObserverEarly) {
		return s.cfg.LeaseDuration / 2
	}
	rho := s.cfg.RateDrift
	return int64(float64(s.cfg.LeaseDuration)*(1+rho)/(1-rho)) + 1
}

func (s *sim) pairCut(a, b int) bool {
	return s.cuts[s.cutIndex(a, b)]
}

// sendPair delivers a clock-protocol message from node a to node b, or
// drops it: a dropped packet, a cut pair, or a node that is down.
func (s *sim) sendPair(a, b int, fn func()) {
	s.stats.ClockMessages++
	if s.faulty() && s.rng.Float64() < s.cfg.DropRate {
		return
	}
	if s.pairCut(a, b) {
		return
	}
	d := s.cfg.MinDelay + s.rng.Int63n(s.cfg.MaxDelay-s.cfg.MinDelay+1)
	if s.cfg.SlowNode > 0 && (a == s.cfg.SlowNode-1 || b == s.cfg.SlowNode-1) {
		d += s.cfg.SlowDelay
	}
	s.after(d, func() {
		if s.nodes[b].up && s.nodes[a].up {
			fn()
		}
	})
}

func (s *sim) heartbeat(i int) {
	if s.now > s.cfg.Drain {
		return
	}
	s.after(s.cfg.Heartbeat, func() { s.heartbeat(i) })
	if !s.nodes[i].up {
		return
	}
	st := &s.strict[i]
	sent, inc := s.elapsed(i), st.incarnation
	for p := range s.nodes {
		if p == i {
			continue
		}
		p := p
		s.stats.HeartbeatMessages += 2
		s.sendPair(i, p, func() {
			q := &s.strict[p]
			if q.seenInc[i] != inc {
				if q.seenInc[i] != 0 && s.has(MutJoinerNotAdded) {
					q.notAdded[i] = true
				}
				q.confirmedTo[i], q.pushedTo[i] = hlc.Timestamp{}, hlc.Timestamp{}
				q.added[i] = false
				q.seenInc[i] = inc
			}
			q.lastHB[i] = s.elapsed(p)
			if !q.notAdded[i] {
				q.added[i] = true
			}
			reply := s.nodes[p].clock.Now()
			s.sendPair(p, i, func() {
				if st.incarnation != inc {
					return
				}
				s.update(s.nodes[i].clockNode, reply)
				expiry := sent + s.cfg.LeaseDuration
				if s.has(MutHolderPastExpiry) {
					expiry = sent + 3*s.cfg.LeaseDuration
				}
				st.leaseFrom[p] = max(st.leaseFrom[p], expiry)
				st.leaseTrue[p] = max(st.leaseTrue[p], sent+s.cfg.LeaseDuration)
			})
		})
	}
}

// stampsWithinRules reports whether node i holds a majority of leases by
// the unmutated rules, and is not a restarted node that skipped them.
func (s *sim) stampsWithinRules(i int) bool {
	st := &s.strict[i]
	count, now := 1, s.elapsed(i)
	for p := range s.nodes {
		if p != i && now < st.leaseTrue[p] {
			count++
		}
	}
	return 2*count > len(s.nodes)
}

func (s *sim) canStamp(i int) bool {
	if !s.nodes[i].up {
		return false
	}
	st := &s.strict[i]
	if st.skipLeases {
		return true
	}
	count, now := 1, s.elapsed(i)
	for p := range s.nodes {
		if p != i && now < st.leaseFrom[p] {
			count++
		}
	}
	if s.has(MutAllPeerLeases) {
		return count == len(s.nodes)
	}
	return 2*count > len(s.nodes)
}

// members is M(q): peers it counts as possibly stamping on its lease.
func (s *sim) members(q int) []int {
	st := &s.strict[q]
	now, wait := s.elapsed(q), s.observerWait()
	var out []int
	for x := range s.nodes {
		if x == q || !st.added[x] {
			continue
		}
		if now >= st.lastHB[x]+wait {
			st.added[x] = false
			continue
		}
		out = append(out, x)
	}
	return out
}

// awaitForward has q absorb c and calls done once every member of M(q)
// absorbed it.
func (s *sim) awaitForward(q int, c hlc.Timestamp, done func()) {
	if !s.nodes[q].up {
		return
	}
	s.update(s.nodes[q].clockNode, c)
	st := &s.strict[q]
	// Before this node can confirm c, its persisted ceiling covers c, so a
	// restart cannot bring its HLC back below a timestamp it confirmed. The
	// ceiling moves in steps of CeilingStep to amortize the writes.
	if st.ceiling.Less(c) {
		st.ceiling = c.Add(s.cfg.CeilingStep, 0)
		s.stats.CeilingWrites++
	}
	st.waiters = append(st.waiters, strictWaiter{c: c, done: done, since: s.now})
	s.forwardRound(q)
}

func (s *sim) forwardRound(q int) {
	st := &s.strict[q]
	if !s.nodes[q].up {
		st.waiters = nil
		return
	}
	if s.elapsed(q) < st.quarantineUntil {
		if !st.armed {
			st.armed = true
			s.after(2*ms, func() {
				st.armed = false
				s.forwardRound(q)
			})
		}
		return
	}
	members := s.members(q)
	var cmax hlc.Timestamp
	kept := st.waiters[:0]
	var ready []func()
	for _, w := range st.waiters {
		if s.now-w.since > 2*s.cfg.StallBound {
			s.stats.ConfirmsAbandoned++
			continue
		}
		ok := true
		for _, x := range members {
			if st.confirmedTo[x].Less(w.c) {
				ok = false
				break
			}
		}
		if ok {
			ready = append(ready, w.done)
			continue
		}
		kept = append(kept, w)
		if cmax.Less(w.c) {
			cmax = w.c
		}
	}
	st.waiters = kept
	for _, f := range ready {
		f()
	}
	if len(st.waiters) == 0 {
		return
	}
	inc := st.incarnation
	for _, x := range members {
		if !st.confirmedTo[x].Less(cmax) {
			continue
		}
		if !st.pushedTo[x].Less(cmax) && s.now-st.pushedAt[x] < 10*ms {
			continue
		}
		x, v := x, cmax
		st.pushedTo[x], st.pushedAt[x] = v, s.now
		xinc := s.strict[x].incarnation
		s.sendPair(q, x, func() {
			s.update(s.nodes[x].clockNode, v)
			s.sendPair(x, q, func() {
				if st.incarnation != inc || s.strict[x].incarnation != xinc {
					return
				}
				if st.confirmedTo[x].Less(v) {
					st.confirmedTo[x] = v
				}
				s.forwardRound(q)
			})
		})
	}
	if !st.armed {
		st.armed = true
		s.after(2*ms, func() {
			st.armed = false
			s.forwardRound(q)
		})
	}
}

// strictConfirm starts a confirmation round for c from node from: every
// node absorbs c and forwards it to its must-ack set; done runs once a
// majority confirmed.
func (s *sim) strictConfirm(from int, c hlc.Timestamp, done func()) {
	if s.has(MutStamperSetOnly) {
		start := s.now
		s.awaitForward(from, c, func() {
			s.confirmWaits = append(s.confirmWaits, s.now-start)
			done()
		})
		return
	}
	got := make([]bool, len(s.nodes))
	gotCount := 0
	finished := false
	start := s.now
	confirm := func(q int) {
		if finished || got[q] {
			return
		}
		got[q] = true
		gotCount++
		if 2*gotCount > len(s.nodes) {
			finished = true
			s.confirmWaits = append(s.confirmWaits, s.now-start)
			done()
		}
	}
	var ask func()
	ask = func() {
		if finished || !s.nodes[from].up {
			return
		}
		if s.now-start > 2*s.cfg.StallBound {
			s.stats.ConfirmsAbandoned++
			return
		}
		for q := range s.nodes {
			if got[q] {
				continue
			}
			q := q
			if q == from {
				s.awaitForward(q, c, func() { confirm(q) })
				continue
			}
			s.sendPair(from, q, func() {
				s.awaitForward(q, c, func() { s.sendPair(q, from, func() { confirm(q) }) })
			})
		}
		s.after(30*ms, ask)
	}
	ask()
}

// noteLeaseLost counts a write acknowledged after the node that stamped it
// lost its lease majority: stamped under a valid lease, acknowledged after.
func (s *sim) noteLeaseLost(stamper int) {
	if !s.stampsWithinRules(stamper) {
		s.stats.AckedAfterLeaseLost++
	}
}
