package statstatements

import (
	"cmp"
	"context"
	"slices"
	"strings"
	"sync"
	"time"
)

// ActivityEntry describes one live database session (pg_stat_activity) on a
// gateway node.
type ActivityEntry struct {
	PID             int64     `json:"pid"`
	Node            string    `json:"node"`
	DBName          string    `json:"db_name,omitempty"`
	User            string    `json:"user"`
	ApplicationName string    `json:"application_name,omitempty"`
	ClientAddr      string    `json:"client_addr,omitempty"`
	State           string    `json:"state"`
	Query           string    `json:"query"`
	QueryStart      time.Time `json:"query_start,omitempty"`
	TxStart         time.Time `json:"tx_start,omitempty"`
	TxAgeMs         int64     `json:"tx_age_ms"`
	QueryAgeMs      int64     `json:"query_age_ms,omitempty"`
	WaitEvent       string    `json:"wait_event,omitempty"`
}

// ActivityProvider supplies live local session activity entries.
type ActivityProvider interface {
	ActivitySnapshot(ctx context.Context) ([]ActivityEntry, error)
}

// ActivityProviderFunc adapts a plain function to ActivityProvider.
type ActivityProviderFunc func(ctx context.Context) ([]ActivityEntry, error)

func (f ActivityProviderFunc) ActivitySnapshot(ctx context.Context) ([]ActivityEntry, error) {
	if f == nil {
		return nil, nil
	}
	return f(ctx)
}

type activitySlot struct {
	pid      int64
	occupied bool
	entry    ActivityEntry
}

// ActivityTracker is a thread-safe in-memory tracker for live sessions on a
// gateway node, implementing ActivityProvider.
type ActivityTracker struct {
	node  string
	clock func() time.Time

	mu         sync.RWMutex
	sessions   []activitySlot
	sessionLen int
}

// NewActivityTracker creates a new ActivityTracker bound to node.
func NewActivityTracker(node string) *ActivityTracker {
	return &ActivityTracker{
		node:  node,
		clock: time.Now,
	}
}

func (t *ActivityTracker) growLocked(newCap int) {
	if newCap < 16 {
		newCap = 16
	}
	old := t.sessions
	t.sessions = make([]activitySlot, newCap)
	mask := uint64(newCap - 1)
	for _, sl := range old {
		if !sl.occupied {
			continue
		}
		i := mixStatHash(uint64(sl.pid)) & mask
		for t.sessions[i].occupied {
			i = (i + 1) & mask
		}
		t.sessions[i] = sl
	}
}

// Upsert registers or updates a live session entry.
func (t *ActivityTracker) Upsert(entry ActivityEntry) {
	if t == nil {
		return
	}
	if entry.Node == "" {
		entry.Node = t.node
	}
	t.mu.Lock()
	if len(t.sessions) == 0 {
		t.growLocked(16)
	} else if (t.sessionLen+1)*5 > len(t.sessions)*4 {
		t.growLocked(len(t.sessions) << 1)
	}
	mask := uint64(len(t.sessions) - 1)
	i := mixStatHash(uint64(entry.PID)) & mask
	for {
		sl := t.sessions[i]
		if !sl.occupied {
			t.sessions[i] = activitySlot{pid: entry.PID, occupied: true, entry: entry}
			t.sessionLen++
			t.mu.Unlock()
			return
		}
		if sl.pid == entry.PID {
			t.sessions[i].entry = entry
			t.mu.Unlock()
			return
		}
		i = (i + 1) & mask
	}
}

// Remove removes a disconnected session by PID.
func (t *ActivityTracker) Remove(pid int64) {
	if t == nil {
		return
	}
	t.mu.Lock()
	if t.sessionLen == 0 {
		t.mu.Unlock()
		return
	}
	mask := uint64(len(t.sessions) - 1)
	hole := mixStatHash(uint64(pid)) & mask
	for {
		sl := t.sessions[hole]
		if !sl.occupied {
			t.mu.Unlock()
			return
		}
		if sl.pid == pid {
			break
		}
		hole = (hole + 1) & mask
	}
	t.sessionLen--
	i := hole
	for {
		i = (i + 1) & mask
		sl := t.sessions[i]
		if !sl.occupied {
			t.sessions[hole] = activitySlot{}
			t.mu.Unlock()
			return
		}
		home := mixStatHash(uint64(sl.pid)) & mask
		if (i-home)&mask >= (i-hole)&mask {
			t.sessions[hole] = sl
			hole = i
		}
	}
}

// ActivitySnapshot returns all tracked sessions with live TxAgeMs/QueryAgeMs
// derived from TxStart/QueryStart when timestamps are populated.
func (t *ActivityTracker) ActivitySnapshot(ctx context.Context) ([]ActivityEntry, error) {
	if t == nil {
		return nil, nil
	}
	now := t.clock()
	t.mu.RLock()
	out := make([]ActivityEntry, 0, t.sessionLen)
	for _, sl := range t.sessions {
		if !sl.occupied {
			continue
		}
		e := sl.entry
		if e.Node == "" {
			e.Node = t.node
		}
		if e.TxAgeMs == 0 && !e.TxStart.IsZero() {
			e.TxAgeMs = max(now.Sub(e.TxStart).Milliseconds(), 0)
		}
		if e.QueryAgeMs == 0 && !e.QueryStart.IsZero() && e.State == "active" {
			e.QueryAgeMs = max(now.Sub(e.QueryStart).Milliseconds(), 0)
		}
		out = append(out, e)
	}
	t.mu.RUnlock()
	sortActivity(out)
	return out, nil
}

func sortActivity(entries []ActivityEntry) {
	slices.SortFunc(entries, func(a, b ActivityEntry) int {
		return cmp.Or(
			cmp.Compare(b.TxAgeMs, a.TxAgeMs),
			cmp.Compare(b.QueryAgeMs, a.QueryAgeMs),
			strings.Compare(a.Node, b.Node),
			cmp.Compare(a.PID, b.PID),
		)
	})
}
