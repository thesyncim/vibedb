package statstatements

import (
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

// ActivityTracker is a thread-safe in-memory tracker for live sessions on a
// gateway node, implementing ActivityProvider.
type ActivityTracker struct {
	node  string
	clock func() time.Time

	mu       sync.RWMutex
	sessions map[int64]ActivityEntry
}

// NewActivityTracker creates a new ActivityTracker bound to node.
func NewActivityTracker(node string) *ActivityTracker {
	return &ActivityTracker{
		node:     node,
		clock:    time.Now,
		sessions: make(map[int64]ActivityEntry),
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
	t.sessions[entry.PID] = entry
	t.mu.Unlock()
}

// Remove removes a disconnected session by PID.
func (t *ActivityTracker) Remove(pid int64) {
	if t == nil {
		return
	}
	t.mu.Lock()
	delete(t.sessions, pid)
	t.mu.Unlock()
}

// ActivitySnapshot returns all tracked sessions with live TxAgeMs/QueryAgeMs
// derived from TxStart/QueryStart when timestamps are populated.
func (t *ActivityTracker) ActivitySnapshot(ctx context.Context) ([]ActivityEntry, error) {
	if t == nil {
		return nil, nil
	}
	now := t.clock()
	t.mu.RLock()
	out := make([]ActivityEntry, 0, len(t.sessions))
	for _, e := range t.sessions {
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
		if c := cmpInt64Desc(a.TxAgeMs, b.TxAgeMs); c != 0 {
			return c
		}
		if c := cmpInt64Desc(a.QueryAgeMs, b.QueryAgeMs); c != 0 {
			return c
		}
		if c := strings.Compare(a.Node, b.Node); c != 0 {
			return c
		}
		if a.PID < b.PID {
			return -1
		}
		if a.PID > b.PID {
			return 1
		}
		return 0
	})
}
