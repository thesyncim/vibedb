package snapshotmodel

import (
	"slices"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/hlc"
)

type node struct {
	*clockNode
	up   bool
	dead bool // stopped for good: never restarts
}

type entryKind uint8

const (
	entryPut entryKind = iota
	entryPrepare
	entryDecide
	entryCommit
	entryAbort
	entryTick
	entryTransition
)

type mutation struct {
	key    string
	value  string
	delete bool
}

// entry is one Raft log entry. stamp is the HLC timestamp the proposing
// leader assigned: max(leader HLC now, CommitClock.Next()).
type entry struct {
	kind   entryKind
	stamp  hlc.Timestamp
	muts   []mutation
	txn    uint64
	commit bool          // entryDecide: commit or abort
	s      hlc.Timestamp // entryDecide/entryCommit: the commit timestamp
	// coordinatorGroup is the group whose participant versions at s even
	// under MutParticipantVisibleEarly.
	coordinatorGroup int
}

type undoRecord struct {
	key     string
	ts      hlc.Timestamp
	prev    string
	present bool
}

type prepared struct {
	ts   hlc.Timestamp
	muts []mutation
}

type decision struct {
	commit bool
	s      hlc.Timestamp
}

const slotEntryAlive uint8 = 1 << 0

type slotEntry[V any] struct {
	val   V
	flags uint8
}

// strTable is a lazy pointer-free-index string map backed by bytemap.Table[uint32]
// and a contiguous value slice with bitflags and free-slot recycling.
type strTable[V any] struct {
	idx     bytemap.Table[uint32]
	entries []slotEntry[V]
	free    []uint32
}

func (t *strTable[V]) get(key string) (V, bool) {
	pos, ok := t.idx.GetString(key)
	if !ok {
		var zero V
		return zero, false
	}
	e := &t.entries[pos]
	return e.val, e.flags&slotEntryAlive != 0
}

func (t *strTable[V]) has(key string) bool {
	return t.idx.HasString(key)
}

func (t *strTable[V]) set(key string, val V) {
	if pos, ok := t.idx.GetString(key); ok {
		t.entries[pos] = slotEntry[V]{val: val, flags: slotEntryAlive}
		return
	}
	var pos uint32
	e := slotEntry[V]{val: val, flags: slotEntryAlive}
	if n := len(t.free); n > 0 {
		pos = t.free[n-1]
		t.free = t.free[:n-1]
		t.entries[pos] = e
	} else {
		pos = uint32(len(t.entries))
		t.entries = append(t.entries, e)
	}
	t.idx.PutString(key, pos)
}

func (t *strTable[V]) del(key string) {
	if pos, ok := t.idx.DeleteString(key); ok {
		t.entries[pos] = slotEntry[V]{}
		t.free = append(t.free, pos)
	}
}

func (t *strTable[V]) clone() strTable[V] {
	var out strTable[V]
	n := t.idx.Len()
	if n == 0 {
		return out
	}
	out.idx.Reserve(n)
	out.entries = make([]slotEntry[V], 0, n)
	t.idx.Iterate(func(key []byte, pos uint32) bool {
		newPos := uint32(len(out.entries))
		out.entries = append(out.entries, t.entries[pos])
		out.idx.Put(key, newPos)
		return true
	})
	return out
}

type preparedEntry struct {
	id uint64
	p  prepared
}

type preparedList []preparedEntry

func (l preparedList) get(id uint64) (prepared, bool) {
	for _, e := range l {
		if e.id == id {
			return e.p, true
		}
	}
	return prepared{}, false
}

func (l *preparedList) set(id uint64, p prepared) {
	s := *l
	for i := range s {
		if s[i].id == id {
			s[i].p = p
			return
		}
	}
	*l = append(s, preparedEntry{id: id, p: p})
}

func (l *preparedList) del(id uint64) {
	s := *l
	for i := range s {
		if s[i].id == id {
			last := len(s) - 1
			s[i] = s[last]
			s[last] = preparedEntry{}
			*l = s[:last]
			return
		}
	}
}

func (l preparedList) clone() preparedList {
	if len(l) == 0 {
		return nil
	}
	return append(preparedList(nil), l...)
}

type u64Set []uint64

func (s u64Set) has(id uint64) bool {
	if n := len(s); n == 0 || id > s[n-1] {
		return false
	} else if id == s[n-1] {
		return true
	}
	_, ok := slices.BinarySearch(s, id)
	return ok
}

func (s *u64Set) add(id uint64) {
	cur := *s
	if n := len(cur); n == 0 || id > cur[n-1] {
		*s = append(cur, id)
		return
	} else if id == cur[n-1] {
		return
	}
	i, ok := slices.BinarySearch(cur, id)
	if ok {
		return
	}
	*s = slices.Insert(cur, i, id)
}

func (s u64Set) clone() u64Set {
	if len(s) == 0 {
		return nil
	}
	return append(u64Set(nil), s...)
}

type decisionEntry struct {
	id uint64
	d  decision
}

type decisionList []decisionEntry

func (l decisionList) get(id uint64) (decision, bool) {
	if n := len(l); n == 0 || id > l[n-1].id {
		return decision{}, false
	} else if id == l[n-1].id {
		return l[n-1].d, true
	}
	lo, hi := 0, len(l)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if l[mid].id < id {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo < len(l) && l[lo].id == id {
		return l[lo].d, true
	}
	return decision{}, false
}

func (l *decisionList) set(id uint64, d decision) {
	cur := *l
	if n := len(cur); n == 0 || id > cur[n-1].id {
		*l = append(cur, decisionEntry{id: id, d: d})
		return
	} else if id == cur[n-1].id {
		cur[n-1].d = d
		return
	}
	lo, hi := 0, len(cur)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if cur[mid].id < id {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo < len(cur) && cur[lo].id == id {
		cur[lo].d = d
		return
	}
	*l = slices.Insert(cur, lo, decisionEntry{id: id, d: d})
}

func (l decisionList) clone() decisionList {
	if len(l) == 0 {
		return nil
	}
	return append(decisionList(nil), l...)
}

// replica is one member's replicated state machine plus its in-memory
// before-image window.
type replica struct {
	group, node int
	applied     int // entries of group.log applied
	applyAt     int64
	cut         bool

	values      strTable[string]
	commitClock hlc.Timestamp
	prepared    preparedList
	intents     strTable[uint64]
	aborted     u64Set
	committed   u64Set
	decisions   decisionList

	undo  []undoRecord
	floor hlc.Timestamp
}

func (r *replica) getValue(key string) (string, bool) {
	return r.values.get(key)
}

func (r *replica) hasIntent(key string) bool {
	return r.intents.has(key)
}

type group struct {
	id        int
	leader    int
	term      int
	log       []entry
	commitAt  int64
	replicas  []replica
	tickFloor hlc.Timestamp // highest T a pending tick was proposed for
	tickTerm  int           // the term of that tick; a later term drops it
}

type applyResult struct {
	ok bool
	ts hlc.Timestamp
	// decision is the winning decision of an entryDecide.
	decision decision
}

func (s *sim) newGroup(id int) group {
	// The last node leads nothing at first, so its HLC sees no group's
	// stamps until a leader moves to it: the case the clock handoff covers.
	g := group{id: id, leader: id % max(1, len(s.nodes)-1), replicas: make([]replica, len(s.nodes))}
	for n := range s.nodes {
		g.replicas[n] = replica{group: id, node: n}
	}
	return g
}

func (g *group) leaderReplica() *replica { return &g.replicas[g.leader] }

func (s *sim) leaderUp(g *group) bool { return g.leader >= 0 && s.nodes[g.leader].up }

// closed is min(CommitClock, MinPreparedTS.Prev()).
func (s *sim) closed(r *replica) hlc.Timestamp {
	c := r.commitClock
	if s.has(MutClosureIgnoresPrepared) {
		return c
	}
	for _, entry := range r.prepared {
		if prev := entry.p.ts.Prev(); prev.Less(c) {
			c = prev
		}
	}
	return c
}

// propose stamps e on the current leader and commits it after a
// replication delay, FIFO per group. A leader change before commit drops
// the proposal: done never runs.
//
// The stamp is max(leader HLC, CommitClock.Next()), taken by absorbing the
// leader's applied CommitClock into its HLC: the result exceeds the
// CommitClock and every stamp this leader assigned before, including
// proposals still in flight. That absorption is the clock handoff a new
// leader needs; MutNoClockHandoff stamps from the leader's HLC alone.
func (s *sim) propose(g *group, e entry, done func(applyResult)) {
	s.proposeStamped(g, e, nil, done)
}

// proposeStamped is propose with a callback that learns the stamp as soon
// as it is assigned, before replication. In StrictOrder mode a leader that
// may not stamp holds the proposal until it may, or until it loses the term.
func (s *sim) proposeStamped(g *group, e entry, onStamp func(hlc.Timestamp), done func(applyResult)) {
	s.proposeHeld(g, e, onStamp, done, s.now)
}

// proposeHeld holds a StrictOrder proposal while its leader may not stamp,
// for at most StallBound; the proposal is then dropped, as on a leader
// change, and counted.
func (s *sim) proposeHeld(g *group, e entry, onStamp func(hlc.Timestamp), done func(applyResult), since int64) {
	if !s.leaderUp(g) {
		return
	}
	if s.cfg.StrictOrder && !s.canStamp(g.leader) {
		if s.now-since > s.cfg.StallBound {
			s.stats.StampHoldsAbandoned++
			return
		}
		term := g.term
		s.stats.StampsHeld++
		s.after(5*ms, func() {
			if g.term == term {
				s.proposeHeld(g, e, onStamp, done, since)
			}
		})
		return
	}
	if held := s.now - since; held > s.stats.MaxStampHold {
		s.stats.MaxStampHold = held
	}
	if s.cfg.StrictOrder && !s.stampsWithinRules(g.leader) {
		s.stats.StampsOutsideLease++
	}
	leader := s.nodes[g.leader]
	if s.has(MutNoClockHandoff) {
		e.stamp = leader.clock.Now()
	} else {
		var err error
		if e.stamp, err = leader.clock.Update(g.leaderReplica().commitClock); err != nil {
			s.invariant("hlc update: %v", err)
		}
	}
	if ahead := e.stamp.WallTime - s.now; ahead > s.cfg.MaxSkew {
		s.stats.StampsAhead++
		s.stats.MaxStampAhead = max(s.stats.MaxStampAhead, ahead)
	}
	if onStamp != nil {
		onStamp(e.stamp)
	}
	term := g.term
	at := s.now + s.cfg.MinDelay + s.rng.Int63n(s.cfg.MaxDelay)
	if at < g.commitAt {
		at = g.commitAt
	}
	g.commitAt = at
	s.at(at, func() {
		if g.term != term || !s.leaderUp(g) {
			return
		}
		g.log = append(g.log, e)
		res := s.applyThrough(g, g.leaderReplica(), len(g.log))
		for i := range g.replicas {
			r := &g.replicas[i]
			if r != g.leaderReplica() {
				s.scheduleApply(g, r)
			}
		}
		if done != nil {
			done(res)
		}
	})
}

func (s *sim) scheduleApply(g *group, r *replica) {
	if r.cut || !s.nodes[r.node].up {
		return
	}
	at := s.now + s.rng.Int63n(4*s.cfg.MaxDelay)
	if at < r.applyAt {
		at = r.applyAt
	}
	r.applyAt = at
	target := len(g.log)
	s.at(at, func() {
		if !r.cut && s.nodes[r.node].up {
			s.applyThrough(g, r, target)
		}
	})
}

func (s *sim) applyThrough(g *group, r *replica, target int) applyResult {
	var res applyResult
	for r.applied < target {
		res = s.apply(g, r, g.log[r.applied])
		r.applied++
	}
	return res
}

func (s *sim) version(r *replica, m mutation, ts hlc.Timestamp) {
	prev, present := r.values.get(m.key)
	r.undo = append(r.undo, undoRecord{key: m.key, ts: ts, prev: prev, present: present})
	if m.delete {
		r.values.del(m.key)
	} else {
		r.values.set(m.key, m.value)
	}
	for len(r.undo) > s.cfg.Window {
		if r.floor.Less(r.undo[0].ts) {
			r.floor = r.undo[0].ts
		}
		r.undo = r.undo[1:]
		s.stats.Prunings++
	}
}

func (s *sim) apply(g *group, r *replica, e entry) applyResult {
	if !r.commitClock.Less(e.stamp) {
		s.stats.ClockRegressions++
	}
	r.commitClock = e.stamp
	switch e.kind {
	case entryPut:
		for _, m := range e.muts {
			if r.intents.has(m.key) {
				return applyResult{}
			}
		}
		for _, m := range e.muts {
			s.version(r, m, e.stamp)
		}
		return applyResult{ok: true, ts: e.stamp}
	case entryPrepare:
		if p, ok := r.prepared.get(e.txn); ok {
			return applyResult{ok: true, ts: p.ts}
		}
		if r.aborted.has(e.txn) || r.committed.has(e.txn) {
			return applyResult{}
		}
		for _, m := range e.muts {
			if r.intents.has(m.key) {
				return applyResult{}
			}
		}
		for _, m := range e.muts {
			r.intents.set(m.key, e.txn)
		}
		r.prepared.set(e.txn, prepared{ts: e.stamp, muts: e.muts})
		return applyResult{ok: true, ts: e.stamp}
	case entryDecide:
		d, ok := r.decisions.get(e.txn)
		if !ok {
			d = decision{commit: e.commit, s: e.s}
			r.decisions.set(e.txn, d)
		}
		return applyResult{ok: true, decision: d}
	case entryCommit:
		if r.committed.has(e.txn) {
			return applyResult{ok: true}
		}
		p, ok := r.prepared.get(e.txn)
		if !ok {
			s.invariant("group %d replica %d: commit of unprepared txn %d", g.id, r.node, e.txn)
			return applyResult{}
		}
		if e.s.Less(p.ts) && !s.has(MutCommitAtMin) {
			s.invariant("group %d: txn %d commit ts %s below prepare ts %s", g.id, e.txn, e.s, p.ts)
			return applyResult{}
		}
		if e.stamp.Less(e.s) {
			s.invariant("group %d: txn %d commit ts %s above its entry stamp %s", g.id, e.txn, e.s, e.stamp)
		}
		vts := e.s
		if s.has(MutParticipantVisibleEarly) && g.id != e.coordinatorGroup {
			vts = e.stamp
		}
		for _, m := range p.muts {
			r.intents.del(m.key)
			s.version(r, m, vts)
		}
		r.prepared.del(e.txn)
		r.committed.add(e.txn)
		return applyResult{ok: true}
	case entryAbort:
		if p, ok := r.prepared.get(e.txn); ok {
			for _, m := range p.muts {
				r.intents.del(m.key)
				if s.has(MutAbortAppliesWrites) {
					s.version(r, m, e.stamp)
				}
			}
			r.prepared.del(e.txn)
		}
		r.aborted.add(e.txn)
		return applyResult{ok: true}
	case entryTick:
		return applyResult{ok: true}
	case entryTransition:
		r.undo = nil
		if !s.has(MutFloorNotResetOnTransition) {
			r.floor = e.stamp
		}
		return applyResult{ok: true}
	}
	return applyResult{}
}

type readStatus uint8

const (
	readOK readStatus = iota
	readHistoryUnavailable
	readNotClosed
)

type kvReadResult struct {
	key     string
	value   string
	present bool
}

// readAtKey answers a single key as of T from the replica's current state and
// its before-images, or refuses, without allocating.
func (s *sim) readAtKey(r *replica, T hlc.Timestamp, key string, ignoreClosure bool) (readStatus, string, bool) {
	if T.Less(r.floor) && !s.has(MutReadFresherBelowFloor) {
		return readHistoryUnavailable, "", false
	}
	if s.closed(r).Less(T) && !ignoreClosure {
		return readNotClosed, "", false
	}
	v, present := r.values.get(key)
	for i := len(r.undo) - 1; i >= 0; i-- {
		if u := r.undo[i]; u.key == key && T.Less(u.ts) {
			v, present = u.prev, u.present
		}
	}
	return readOK, v, present
}

// readAtInto answers keys as of T from the replica's current state and its
// before-images, appending present values into dst, or refuses.
func (s *sim) readAtInto(r *replica, T hlc.Timestamp, keys []string, ignoreClosure bool, dst []kvReadResult) (readStatus, []kvReadResult) {
	if T.Less(r.floor) && !s.has(MutReadFresherBelowFloor) {
		return readHistoryUnavailable, dst
	}
	if s.closed(r).Less(T) && !ignoreClosure {
		return readNotClosed, dst
	}
	for _, k := range keys {
		v, present := r.values.get(k)
		for i := len(r.undo) - 1; i >= 0; i-- {
			if u := r.undo[i]; u.key == k && T.Less(u.ts) {
				v, present = u.prev, u.present
			}
		}
		if present {
			dst = append(dst, kvReadResult{key: k, value: v, present: true})
		}
	}
	return readOK, dst
}

// tick asks the leader to close T: the request carries T, the leader's HLC
// absorbs it, and an empty entry stamped above T is proposed unless the
// leader already closed T or has a tick for it in flight.
func (s *sim) tick(g *group, T hlc.Timestamp) {
	if !s.leaderUp(g) {
		return
	}
	s.update(s.nodes[g.leader].clockNode, T)
	pending := g.tickTerm == g.term && !g.tickFloor.Less(T)
	if s.has(MutSkipTick) || !g.leaderReplica().commitClock.Less(T) || pending {
		return
	}
	g.tickFloor, g.tickTerm = T, g.term
	s.stats.Ticks++
	s.propose(g, entry{kind: entryTick}, func(applyResult) { g.tickFloor = hlc.Timestamp{} })
}

func (s *sim) changeLeader(g *group, to int) {
	if !s.nodes[to].up || to == g.leader {
		return
	}
	g.term++
	g.leader = to
	g.tickFloor = hlc.Timestamp{}
	s.stats.LeaderChanges++
	r := g.leaderReplica()
	r.cut = false
	s.catchUp(g, r)
}

// catchUp brings a replica to the commit index: by replaying entries, or by
// installing the leader's state when it is far behind.
func (s *sim) catchUp(g *group, r *replica) {
	const snapshotThreshold = 4
	if len(g.log)-r.applied > snapshotThreshold && g.leader != r.node && s.leaderUp(g) {
		s.installSnapshot(r, g.leaderReplica())
		return
	}
	s.applyThrough(g, r, len(g.log))
}

func (s *sim) installSnapshot(r, from *replica) {
	s.stats.SnapshotInstalls++
	r.applied = from.applied
	r.commitClock = from.commitClock
	r.values = from.values.clone()
	r.intents = from.intents.clone()
	r.prepared = from.prepared.clone()
	r.aborted = from.aborted.clone()
	r.committed = from.committed.clone()
	r.decisions = from.decisions.clone()
	r.undo = nil
	if !s.has(MutFloorNotResetOnSnapshot) {
		r.floor = r.commitClock
	}
}

func (s *sim) heal(g *group, r *replica) {
	r.cut = false
	if s.nodes[r.node].up {
		s.catchUp(g, r)
	}
}

// restartNode stops a node for a while. Groups it leads elect another
// leader; on restart its HLC is fresh and every replica it hosts reopens:
// the in-memory before-images are gone and the floor resets to the
// replica's CommitClock.
func (s *sim) restartNode(n int) {
	if !s.nodes[n].up {
		return
	}
	s.stopNode(n)
	down := 100*ms + s.rng.Int63n(200*ms)
	if s.cfg.FastRestart {
		down = 5*ms + s.rng.Int63n(30*ms)
	}
	s.after(down, func() { s.startNode(n) })
}

// stopNode takes a node down; groups it leads elect another leader.
func (s *sim) stopNode(n int) {
	nd := &s.nodes[n]
	nd.up = false
	s.stats.Reopens++
	for i := range s.groups {
		g := &s.groups[i]
		if g.leader == n {
			g.term++
			g.leader = -1
			s.after(50_000_000+s.rng.Int63n(100_000_000), func() {
				for _, cand := range s.rng.Perm(len(s.nodes)) {
					if s.nodes[cand].up && g.leader < 0 {
						g.leader = cand
						g.term++
						s.stats.LeaderChanges++
						s.catchUp(g, g.leaderReplica())
					}
				}
			})
		}
	}
}

// startNode brings a node up with a fresh HLC; every replica it hosts
// reopens and catches up. In StrictOrder mode it must then reacquire its
// stamping leases before it stamps.
func (s *sim) startNode(n int) {
	nd := &s.nodes[n]
	if nd.dead {
		return
	}
	nd.up = true
	nd.reset(s)
	if s.cfg.StrictOrder {
		// Before catch-up: only what the node's own durable logs held.
		s.strictStart(n)
	}
	for i := range s.groups {
		g := &s.groups[i]
		r := &g.replicas[n]
		r.undo = nil
		if !s.has(MutFloorNotResetOnReopen) {
			r.floor = r.commitClock
		}
		r.cut = false
		if g.leader < 0 {
			g.leader = n
			g.term++
			s.stats.LeaderChanges++
		}
		s.catchUp(g, r)
	}
}
