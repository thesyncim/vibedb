package raftservice

import (
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/raftmember"
)

// LeaderWatch reports, while it is armed, that a group of this node has a
// leader it did not have before. Work that needs a leader arms it before it
// tries, so an election during the attempt is not missed. An unarmed watch
// costs an owner turn one atomic load; steady-state observations of an
// unchanged leader/term read the immutable RCU snapshot without taking mu.
type LeaderWatch struct {
	armed  atomic.Bool
	snap   atomic.Pointer[leaderWatchSnapshot]
	mu     sync.Mutex
	notify func()
	seen   map[raftmember.GroupKey]leaderSeen
}

type leaderSeen struct{ leader, term uint64 }

type leaderWatchSnapshot struct {
	notify func()
	seen   map[raftmember.GroupKey]leaderSeen
}

// Arm starts reporting to notify, which must not block. The first leader seen
// of each group counts as new.
func (w *LeaderWatch) Arm(notify func()) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.armed.Load() || w.seen == nil {
		w.seen = make(map[raftmember.GroupKey]leaderSeen)
	}
	w.notify = notify
	next := make(map[raftmember.GroupKey]leaderSeen, len(w.seen))
	for k, v := range w.seen {
		next[k] = v
	}
	w.snap.Store(&leaderWatchSnapshot{notify: notify, seen: next})
	w.armed.Store(true)
}

func (w *LeaderWatch) Disarm() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.armed.Store(false)
	w.snap.Store(nil)
	w.notify, w.seen = nil, nil
}

func (w *LeaderWatch) active() bool { return w != nil && w.armed.Load() }

func (w *LeaderWatch) observe(status raftmember.RuntimeStatus, group raftmember.GroupKey) {
	if status.LeaderID == 0 {
		return
	}
	now := leaderSeen{status.LeaderID, status.Term}
	if snap := w.snap.Load(); snap == nil || snap.notify == nil || snap.seen[group] == now {
		return
	}
	w.mu.Lock()
	notify := w.notify
	if notify == nil || w.seen[group] == now {
		w.mu.Unlock()
		return
	}
	w.seen[group] = now
	next := make(map[raftmember.GroupKey]leaderSeen, len(w.seen))
	for k, v := range w.seen {
		next[k] = v
	}
	w.snap.Store(&leaderWatchSnapshot{notify: notify, seen: next})
	w.mu.Unlock()
	notify()
}
