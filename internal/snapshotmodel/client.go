package snapshotmodel

import (
	"fmt"
	"sort"

	"github.com/thesyncim/vibedb/internal/histcheck"
	"github.com/thesyncim/vibedb/internal/hlc"
)

const (
	ms             = int64(1e6)
	readTimeout    = 100 * ms
	attemptTimeout = 30 * ms
	retryInterval  = 10 * ms
	recoveryDelay  = 300 * ms
)

type session struct {
	name  string
	floor hlc.Timestamp // highest own commit ts and read T
	final bool
}

// gateway is a frontend. It keeps the highest timestamp it has observed
// (write acknowledgements and read timestamps) and sends it with every
// request; leaders absorb it into their HLC.
type gateway struct {
	*clockNode
	name     string
	observed hlc.Timestamp
}

// op tracks one client operation until it completes exactly once.
type op struct {
	s    *sim
	sess *session
	rec  histcheck.Op
	gw   *gateway
	done bool
	// carried is the causal timestamp the request carries: the gateway's
	// observed maximum and the session floor.
	carried hlc.Timestamp
}

func (s *sim) begin(sess *session, kind histcheck.Kind) *op {
	s.nextID++
	gw := s.gateways[s.rng.Intn(len(s.gateways))]
	o := &op{s: s, sess: sess, gw: gw,
		rec: histcheck.Op{ID: s.nextID, Session: sess.name, Kind: kind, Invoke: s.now, Gateway: gw.name}}
	if !s.has(MutNoGatewayPropagation) {
		o.carried = gw.observed
	}
	if !s.has(MutSessionFloorIgnored) && o.carried.Less(sess.floor) {
		o.carried = sess.floor
	}
	return o
}

// finish records the outcome and schedules the session's next operation.
// An unknown outcome never completes; the session moves on. An OK
// timestamp raises the session floor and the gateway's observed maximum.
func (o *op) finish(outcome histcheck.Outcome) {
	if o.done {
		return
	}
	o.done = true
	s := o.s
	o.rec.Outcome = outcome
	o.rec.Complete = s.now
	if outcome == histcheck.Unknown {
		o.rec.Complete = histcheck.Never
		o.rec.HasTS = false
	}
	if outcome != histcheck.OK && o.rec.Kind != histcheck.KindWrite {
		o.rec.HasTS = false
	}
	if outcome == histcheck.OK && o.rec.Kind == histcheck.KindWrite {
		s.latencies = append(s.latencies, s.now-o.rec.Invoke)
	}
	if outcome == histcheck.OK && o.rec.HasTS {
		if o.sess.floor.Less(o.rec.TS) {
			o.sess.floor = o.rec.TS
		}
		if o.gw.observed.Less(o.rec.TS) {
			o.gw.observed = o.rec.TS
		}
	}
	s.record(o.rec)
	s.after(1+s.rng.Int63n(20*ms), func() { s.nextOp(o.sess) })
}

func (o *op) ackWrite(ts hlc.Timestamp) {
	o.rec.TS, o.rec.HasTS = ts, true
	o.finish(histcheck.OK)
}

func (s *sim) key(g, k int) string { return fmt.Sprintf("g%dk%d", g, k) }

func groupName(g int) string { return fmt.Sprintf("g%d", g) }

func (s *sim) nextOp(sess *session) {
	if s.now >= s.cfg.Workload {
		if !sess.final {
			sess.final = true
			s.strongRead(sess, s.rng.Perm(len(s.groups)))
		}
		return
	}
	w := s.cfg.WriteFraction
	switch p := s.rng.Float64(); {
	case p < w/2:
		s.singleWrite(sess)
	case p < w:
		s.txnWrite(sess)
	case p < w+(1-w)*0.24:
		s.leaderRead(sess)
	case p < w+(1-w)*0.64:
		s.strongRead(sess, s.pickGroups(1+s.rng.Intn(3)))
	default:
		s.staleRead(sess, s.pickGroups(2+s.rng.Intn(2)))
	}
}

func (s *sim) pickGroups(n int) []int {
	if n > len(s.groups) {
		n = len(s.groups)
	}
	return s.rng.Perm(len(s.groups))[:n]
}

// toLeader delivers fn to the node leading g when the message was sent.
// fn learns whether that node still leads g on arrival. The request's
// causal timestamp is absorbed into the receiving leader's HLC first.
func (s *sim) toLeader(g *group, carried hlc.Timestamp, fn func(leads bool)) {
	target := g.leader
	s.send(func() {
		if target < 0 || !s.nodes[target].up {
			return
		}
		if g.leader == target && !carried.IsEmpty() {
			s.update(s.nodes[target].clockNode, carried)
		}
		fn(g.leader == target)
	})
}

func (s *sim) singleWrite(sess *session) {
	o := s.begin(sess, histcheck.KindWrite)
	g := s.groups[s.rng.Intn(len(s.groups))]
	m := mutation{key: s.key(g.id, s.rng.Intn(s.cfg.Keys)), value: fmt.Sprintf("v%d", o.rec.ID)}
	if s.rng.Float64() < 0.1 {
		m = mutation{key: m.key, delete: true}
	}
	o.rec.Writes = []histcheck.Mutation{{Key: m.key, Value: m.value, Delete: m.delete}}
	o.rec.Groups = []string{groupName(g.id)}
	s.stats.Writes++
	s.after(s.cfg.WriteTimeout, func() {
		if !o.done {
			s.stats.UnknownWrites++
			o.finish(histcheck.Unknown)
		}
	})
	s.toLeader(g, o.carried, func(leads bool) {
		reply := func(ok bool, ts hlc.Timestamp) {
			s.send(func() {
				if o.done {
					return
				}
				if ok {
					o.ackWrite(ts)
				} else {
					o.finish(histcheck.Fail)
				}
			})
		}
		if !leads {
			reply(false, hlc.Timestamp{})
			return
		}
		if g.leaderReplica().hasIntent(m.key) {
			reply(false, hlc.Timestamp{})
			return
		}
		// In StrictOrder mode the confirmation round starts at the stamp and
		// overlaps replication; the write is acknowledged when both are done.
		leaderNode, applied, confirmed, failed := g.leader, false, !s.cfg.StrictOrder, false
		var ts hlc.Timestamp
		s.proposeStamped(g, entry{kind: entryPut, muts: []mutation{m}}, func(stamp hlc.Timestamp) {
			if s.cfg.StrictOrder {
				s.strictConfirm(leaderNode, stamp, func() {
					confirmed = true
					if applied && !failed {
						s.noteLeaseLost(leaderNode)
						reply(true, ts)
					}
				})
			}
		}, func(res applyResult) {
			applied, ts = true, res.ts
			if !res.ok {
				failed = true
				reply(false, hlc.Timestamp{})
				return
			}
			if confirmed {
				if s.cfg.StrictOrder {
					s.noteLeaseLost(leaderNode)
				}
				reply(true, ts)
			}
		})
	})
}

type txn struct {
	id        uint64
	o         *op
	groups    []int
	muts      map[int][]mutation
	prepareTS map[int]hlc.Timestamp
	deciding  bool
	dead      bool
	dieAfter  int // prepares sent before the coordinator dies; -1 never
	resolved  map[int]bool
	// StrictOrder: the confirmation round for s started, and finished.
	confirming, confirmed bool
	commitTS              hlc.Timestamp
}

// maybeAck acknowledges a committed transaction once every participant
// applied it and, in StrictOrder mode, a majority confirmed s.
func (s *sim) maybeAck(t *txn) {
	if t.o.done || t.dead || len(t.resolved) < len(t.groups) || t.commitTS.IsEmpty() {
		return
	}
	if s.cfg.StrictOrder && !t.confirmed {
		return
	}
	t.o.ackWrite(t.commitTS)
}

func (s *sim) txnWrite(sess *session) {
	o := s.begin(sess, histcheck.KindWrite)
	s.nextTxn++
	t := &txn{id: s.nextTxn, o: o, muts: map[int][]mutation{}, prepareTS: map[int]hlc.Timestamp{},
		resolved: map[int]bool{}, dieAfter: -1}
	for _, g := range s.pickGroups(2 + s.rng.Intn(2)) {
		m := mutation{key: s.key(g, s.rng.Intn(s.cfg.Keys)), value: fmt.Sprintf("v%d", o.rec.ID)}
		if s.rng.Float64() < 0.1 {
			m = mutation{key: m.key, delete: true}
		}
		t.groups = append(t.groups, g)
		t.muts[g] = []mutation{m}
		o.rec.Writes = append(o.rec.Writes, histcheck.Mutation{Key: m.key, Value: m.value, Delete: m.delete})
	}
	sort.Ints(t.groups)
	for _, g := range t.groups {
		o.rec.Groups = append(o.rec.Groups, groupName(g))
	}
	s.txns[t.id] = t
	s.stats.Writes++
	s.stats.TxnWrites++
	if s.faulty() && s.rng.Float64() < s.cfg.CoordinatorDeath {
		t.dieAfter = 1 + s.rng.Intn(len(t.groups)) // len: dies right after deciding
	}
	s.after(2*s.cfg.WriteTimeout, func() {
		if !o.done {
			s.stats.UnknownWrites++
			o.finish(histcheck.Unknown)
		}
	})
	for i, g := range t.groups {
		if t.dieAfter == i {
			s.coordinatorDies(t)
			return
		}
		s.prepare(t, g, s.now+s.cfg.WriteTimeout)
	}
}

func (s *sim) coordinatorDies(t *txn) {
	t.dead = true
	s.stats.CoordinatorDeaths++
	s.after(recoveryDelay, func() { s.recover(t) })
}

// prepare stages one participant, retrying until it votes or the
// coordinator's prepare deadline passes, which aborts.
func (s *sim) prepare(t *txn, g int, deadline int64) {
	if t.dead || t.deciding {
		return
	}
	if s.now > deadline {
		s.decide(t, false, hlc.Timestamp{})
		return
	}
	grp := s.groups[g]
	answered := false
	s.toLeader(grp, t.o.carried, func(leads bool) {
		if !leads {
			return
		}
		s.propose(grp, entry{kind: entryPrepare, txn: t.id, muts: t.muts[g]}, func(res applyResult) {
			s.send(func() {
				if answered || t.dead || t.deciding {
					return
				}
				answered = true
				if !res.ok {
					s.decide(t, false, hlc.Timestamp{})
					return
				}
				t.prepareTS[g] = res.ts
				if len(t.prepareTS) == len(t.groups) {
					s.decide(t, true, s.commitTS(t.prepareTS))
				}
			})
		})
	})
	s.after(attemptTimeout*3, func() {
		if !answered {
			s.prepare(t, g, deadline)
		}
	})
}

// commitTS is the maximum of the participants' prepare timestamps.
func (s *sim) commitTS(prepares map[int]hlc.Timestamp) hlc.Timestamp {
	var out hlc.Timestamp
	first := true
	for _, g := range sortedInts(prepares) {
		p := prepares[g]
		if first || (s.has(MutCommitAtMin) && p.Less(out)) || (!s.has(MutCommitAtMin) && out.Less(p)) {
			out = p
		}
		first = false
	}
	return out
}

func sortedInts[V any](m map[int]V) []int {
	out := make([]int, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Ints(out)
	return out
}

// decide makes the decision durable in the coordinator group (the first
// participant). The first decision recorded for a transaction wins; the
// coordinator then follows the winner. An abort fails the client at once;
// a commit is acknowledged once every participant applied it.
func (s *sim) decide(t *txn, commit bool, ts hlc.Timestamp) {
	if t.dead {
		return
	}
	t.deciding = true
	s.proposeDecision(t, commit, ts, func(d decision) {
		if t.dead {
			return
		}
		if t.dieAfter == len(t.groups) {
			s.coordinatorDies(t)
			return
		}
		if !t.o.done {
			switch {
			case !d.commit:
				s.stats.AbortedTransactions++
				t.o.finish(histcheck.Fail)
			case s.has(MutAckAtDecision):
				t.o.ackWrite(d.s)
			}
		}
		s.resolve(t, d)
	})
}

func (s *sim) proposeDecision(t *txn, commit bool, ts hlc.Timestamp, done func(decision)) {
	cg := s.groups[t.groups[0]]
	answered := false
	s.toLeader(cg, ts, func(leads bool) {
		if !leads {
			return
		}
		onStamp := func(hlc.Timestamp) {
			if !s.cfg.StrictOrder || !commit || t.confirming || t.o.done {
				return
			}
			t.confirming = true
			s.strictConfirm(cg.leader, ts, func() {
				t.confirmed = true
				s.maybeAck(t)
			})
		}
		s.proposeStamped(cg, entry{kind: entryDecide, txn: t.id, commit: commit, s: ts}, onStamp, func(res applyResult) {
			s.send(func() {
				if !answered {
					answered = true
					done(res.decision)
				}
			})
		})
	})
	s.after(attemptTimeout*3, func() {
		if !answered && s.now < s.cfg.Drain {
			s.proposeDecision(t, commit, ts, done)
		}
	})
}

// resolve delivers the decision to every participant until each applied it.
func (s *sim) resolve(t *txn, d decision) {
	for _, g := range t.groups {
		s.resolveOne(t, g, d)
	}
}

func (s *sim) resolveOne(t *txn, g int, d decision) {
	if t.resolved[g] {
		return
	}
	grp := s.groups[g]
	carried := hlc.Timestamp{}
	if d.commit {
		carried = d.s
	}
	s.toLeader(grp, carried, func(leads bool) {
		if !leads {
			return
		}
		e := entry{kind: entryAbort, txn: t.id}
		if d.commit {
			e = entry{kind: entryCommit, txn: t.id, s: d.s, coordinatorGroup: t.groups[0]}
		}
		s.propose(grp, e, func(res applyResult) {
			s.send(func() {
				if t.resolved[g] {
					return
				}
				t.resolved[g] = true
				if d.commit {
					t.commitTS = d.s
					s.maybeAck(t)
				}
			})
		})
	})
	if s.now < s.cfg.Drain {
		s.after(attemptTimeout*3, func() { s.resolveOne(t, g, d) })
	}
}

// recover finishes a transaction whose coordinator died: it follows a
// recorded decision, or else commits at the maximum prepare timestamp if
// every participant is prepared and aborts otherwise. Abort tombstones make
// a late prepare fail.
func (s *sim) recover(t *txn) {
	s.stats.Recoveries++
	rec := &txn{id: t.id, groups: t.groups, muts: t.muts, prepareTS: map[int]hlc.Timestamp{},
		resolved: map[int]bool{}, dieAfter: -1, o: &op{done: true}}
	var query func()
	query = func() {
		replies := 0
		prepared := map[int]hlc.Timestamp{}
		missing := false
		finished := false
		for _, g := range t.groups {
			grp := s.groups[g]
			s.toLeader(grp, hlc.Timestamp{}, func(leads bool) {
				if !leads {
					return
				}
				p, ok := grp.leaderReplica().prepared[t.id]
				committed := grp.leaderReplica().committed[t.id]
				s.send(func() {
					if finished {
						return
					}
					replies++
					switch {
					case ok:
						prepared[g] = p.ts
					case !committed:
						missing = true
					}
					if replies < len(t.groups) {
						return
					}
					finished = true
					if missing {
						s.proposeDecision(rec, false, hlc.Timestamp{}, func(d decision) { s.resolve(rec, d) })
						return
					}
					// Every participant is prepared or already committed; a
					// recorded decision wins over this proposal anyway.
					s.proposeDecision(rec, true, s.commitTS(prepared), func(d decision) { s.resolve(rec, d) })
				})
			})
		}
		s.after(attemptTimeout*4, func() {
			if !finished && s.now < s.cfg.Drain {
				finished = true
				query()
			}
		})
	}
	query()
}

func (s *sim) leaderRead(sess *session) {
	o := s.begin(sess, histcheck.KindLeaderRead)
	g := s.groups[s.rng.Intn(len(s.groups))]
	k := s.key(g.id, s.rng.Intn(s.cfg.Keys))
	o.rec.Reads = []histcheck.Observation{{Key: k, Absent: true}}
	s.stats.LeaderReads++
	s.after(readTimeout, func() { o.finish(histcheck.Unknown) })
	target := g.leader
	if s.has(MutLeaderReadFromFollower) {
		target = s.rng.Intn(len(s.nodes))
	}
	s.send(func() {
		if target < 0 || !s.nodes[target].up {
			return
		}
		r := g.replicas[target]
		held := r.hasIntent(k)
		refused := held || (g.leader != target && !s.has(MutLeaderReadFromFollower))
		v, present := r.getValue(k)
		s.send(func() {
			if o.done {
				return
			}
			if refused {
				o.finish(histcheck.Refused)
				return
			}
			if present {
				o.rec.Reads[0] = histcheck.Observation{Key: k, Value: v}
			}
			o.finish(histcheck.OK)
		})
	})
}

// strongRead is a linearizable read across groups. Step 1 sends the
// barrier the gateway already makes to each group's leader; the leader
// absorbs the request's causal timestamp and returns its applied
// CommitClock. T is the maximum of those and of the causal timestamp, so it
// is at least the timestamp of every write acknowledged on any of these
// groups before the read began, whatever the clocks. Step 2 reads every
// group as of T.
func (s *sim) strongRead(sess *session, groups []int) {
	o := s.begin(sess, histcheck.KindStrongRead)
	s.stats.StrongReads++
	if len(groups) > 1 {
		s.stats.CrossGroupStrongReads++
	}
	if s.has(MutStrongReadGatewayClock) {
		T := o.gw.clock.Now()
		if T.Less(o.carried) {
			T = o.carried
		}
		s.readAsOf(o, groups, T)
		return
	}
	clocks := map[int]hlc.Timestamp{}
	var barrier func(g int)
	barrier = func(g int) {
		if o.done {
			return
		}
		if s.now-o.rec.Invoke > s.cfg.StallBound {
			o.finish(histcheck.Unknown)
			return
		}
		grp := s.groups[g]
		answered := false
		s.toLeader(grp, o.carried, func(leads bool) {
			if !leads {
				return
			}
			c := grp.leaderReplica().commitClock
			s.send(func() {
				if answered || o.done {
					return
				}
				answered = true
				clocks[g] = c
				if len(clocks) < len(groups) {
					return
				}
				T, first := hlc.Timestamp{}, true
				for _, g := range sortedInts(clocks) {
					c := clocks[g]
					if first || (s.has(MutStrongReadMin) && c.Less(T)) || (!s.has(MutStrongReadMin) && T.Less(c)) {
						T = c
					}
					first = false
				}
				if T.Less(o.carried) {
					T = o.carried
				}
				s.readAsOf(o, groups, T)
			})
		})
		s.after(attemptTimeout, func() {
			if !answered {
				barrier(g)
			}
		})
	}
	for _, g := range groups {
		barrier(g)
	}
}

// staleRead is a bounded-staleness read: T is the gateway's physical clock
// minus the bound, raised to the session floor.
func (s *sim) staleRead(sess *session, groups []int) {
	o := s.begin(sess, histcheck.KindStaleRead)
	s.stats.StaleReads++
	o.rec.Staleness = s.cfg.StaleBound
	T := hlc.Timestamp{WallTime: o.gw.phys(s) - s.cfg.StaleBound}
	if s.has(MutStaleReadAtClosed) {
		g := s.groups[groups[0]]
		T = s.closed(g.replicas[s.rng.Intn(len(g.replicas))])
	}
	if !s.has(MutSessionFloorIgnored) && T.Less(sess.floor) {
		T = sess.floor
	}
	s.readAsOf(o, groups, T)
}

// readAsOf reads one key from each of groups at T. A replica below its
// floor refuses (history-unavailable); one that has not closed T makes the
// gateway ask the leader for a tick carrying T and retry. A read that
// cannot close within StallBound is a closure stall.
func (s *sim) readAsOf(o *op, groups []int, T hlc.Timestamp) {
	o.rec.TS, o.rec.HasTS = T, true
	keys := make([]string, len(groups))
	results := make([]kvReadResult, len(groups))
	slotByGroup := make(map[int]int, len(groups))
	for i, g := range groups {
		k := s.key(g, s.rng.Intn(s.cfg.Keys))
		keys[i] = k
		slotByGroup[g] = i
		o.rec.Reads = append(o.rec.Reads, histcheck.Observation{Key: k, Absent: true})
	}
	pending := map[int]bool{}
	notClosed := map[int]hlc.Timestamp{}
	for _, g := range groups {
		pending[g] = true
	}
	ignoreClosure := o.rec.Kind == histcheck.KindStrongRead && s.has(MutStrongReadNoClose)
	complete := func() {
		for i, res := range results {
			if res.present {
				o.rec.Reads[i] = histcheck.Observation{Key: o.rec.Reads[i].Key, Value: res.value}
			}
		}
		o.finish(histcheck.OK)
	}
	var leg func(g int)
	leg = func(g int) {
		if o.done || !pending[g] {
			return
		}
		if s.now-o.rec.Invoke > s.cfg.StallBound {
			if c, ok := notClosed[g]; ok {
				s.stalls = append(s.stalls, Stall{Op: o.rec.ID, Group: g, T: T, Closed: c})
			}
			o.finish(histcheck.Unknown)
			return
		}
		slot := slotByGroup[g]
		k := keys[slot]
		grp := s.groups[g]
		r := grp.replicas[s.rng.Intn(len(grp.replicas))]
		attempt := new(bool)
		s.send(func() {
			if !s.nodes[r.node].up {
				return
			}
			status, val, present := s.readAtKey(r, T, k, ignoreClosure)
			closed := s.closed(r)
			s.send(func() {
				if o.done || *attempt {
					return
				}
				*attempt = true
				switch status {
				case readOK:
					delete(notClosed, g)
					delete(pending, g)
					if present {
						results[slot] = kvReadResult{key: k, value: val, present: true}
					}
					if len(pending) == 0 {
						complete()
					}
				case readHistoryUnavailable:
					s.stats.HistoryUnavailable++
					o.finish(histcheck.Refused)
				case readNotClosed:
					s.stats.NotClosedRetries++
					notClosed[g] = closed
					s.toLeader(grp, hlc.Timestamp{}, func(leads bool) {
						if leads {
							s.tick(grp, T)
						}
					})
					s.after(retryInterval, func() { leg(g) })
				}
			})
		})
		s.after(attemptTimeout, func() {
			if !*attempt {
				*attempt = true
				leg(g)
			}
		})
	}
	for _, g := range groups {
		leg(g)
	}
}
