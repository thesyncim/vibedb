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
	seen   []leaderWatchEntry
}

type leaderSeen struct{ leader, term uint64 }

type leaderWatchEntry struct {
	group raftmember.GroupKey
	seen  leaderSeen
}

type leaderWatchSnapshot struct {
	notify func()
	seen   []leaderWatchEntry
}

func (s *leaderWatchSnapshot) lookup(group raftmember.GroupKey) leaderSeen {
	for i := range s.seen {
		if s.seen[i].group == group {
			return s.seen[i].seen
		}
	}
	return leaderSeen{}
}

func findLeaderWatchEntry(entries []leaderWatchEntry, group raftmember.GroupKey) int {
	for i := range entries {
		if entries[i].group == group {
			return i
		}
	}
	return -1
}

func cloneLeaderWatchEntries(entries []leaderWatchEntry) []leaderWatchEntry {
	if len(entries) == 0 {
		return nil
	}
	next := make([]leaderWatchEntry, len(entries))
	copy(next, entries)
	return next
}

// Arm starts reporting to notify, which must not block. The first leader seen
// of each group counts as new.
func (w *LeaderWatch) Arm(notify func()) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.armed.Load() {
		w.seen = w.seen[:0]
	}
	w.notify = notify
	w.snap.Store(&leaderWatchSnapshot{notify: notify, seen: cloneLeaderWatchEntries(w.seen)})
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
	if snap := w.snap.Load(); snap == nil || snap.notify == nil || snap.lookup(group) == now {
		return
	}
	w.mu.Lock()
	notify := w.notify
	if notify == nil {
		w.mu.Unlock()
		return
	}
	if idx := findLeaderWatchEntry(w.seen, group); idx >= 0 {
		if w.seen[idx].seen == now {
			w.mu.Unlock()
			return
		}
		w.seen[idx].seen = now
	} else {
		w.seen = append(w.seen, leaderWatchEntry{group: group, seen: now})
	}
	w.snap.Store(&leaderWatchSnapshot{notify: notify, seen: cloneLeaderWatchEntries(w.seen)})
	w.mu.Unlock()
	notify()
}
