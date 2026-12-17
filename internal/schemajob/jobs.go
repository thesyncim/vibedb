// Package schemajob tracks synchronous schema statements. The caller runs the
// work. No worker, timer or retained SQL text is needed.
package schemajob

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"slices"
	"strings"
	"sync"

	sqlast "github.com/thesyncim/vibedb/sql"
)

type Info struct {
	ID                      uint64
	Table, Operation, State string
}

const historyLimit = 32

type Registry struct {
	mu      sync.Mutex
	active  []*Job
	history []entry
	next    int
}
type entry struct {
	Info
	owner string
}
type Job struct {
	entry
	registry *Registry
	cancel   context.CancelFunc
	ready    chan struct{}
}
type key struct{}

func Target(s *sqlast.Statement) (string, string) {
	if s != nil {
		switch s.Kind {
		case sqlast.KindCreateTable:
			if s.CreateTable != nil {
				return s.CreateTable.Table, "CREATE TABLE"
			}
		case sqlast.KindDropTable:
			if s.DropTable != nil {
				return s.DropTable.Table, "DROP TABLE"
			}
		case sqlast.KindAlterTable:
			if s.AlterTable != nil {
				return s.AlterTable.Table, "ALTER TABLE"
			}
		case sqlast.KindTruncate:
			if s.Truncate != nil && len(s.Truncate.Tables) <= 1 {
				table := s.Truncate.Table
				if len(s.Truncate.Tables) == 1 {
					table = s.Truncate.Tables[0]
				}
				return table, "TRUNCATE"
			}
		case sqlast.KindCreateIndex:
			if s.CreateIndex != nil {
				return s.CreateIndex.Table, "CREATE INDEX"
			}
		case sqlast.KindDropIndex:
			if s.DropIndex != nil {
				return s.DropIndex.Table, "DROP INDEX"
			}
		}
	}
	return "", ""
}

// Committing reports whether this statement is part of an already sealed
// operation on this table, such as the CREATE inside CREATE TABLE AS SELECT.
func (r *Registry) Committing(ctx context.Context, owner, table string) bool {
	j, _ := ctx.Value(key{}).(*Job)
	if j == nil || j.registry != r {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return j.owner == owner && j.Table == table && j.State == "committing"
}

func newID() uint64 {
	var id [8]byte
	rand.Read(id[:])
	return binary.LittleEndian.Uint64(id[:]) >> 1
}

// TryStartSealed admits an immediately committing operation using caller-owned
// storage. On contention the caller must use Start to respect the queue.
func (r *Registry) TryStartSealed(ctx context.Context, j *Job, owner, table, op string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.active) != 0 || ctx.Err() != nil {
		return false
	}
	if j.Table != table {
		j.Table = strings.Clone(table)
	}
	if j.owner != owner {
		j.owner = strings.Clone(owner)
	}
	// Reserve the journal only when the reusable path is needed, so later
	// executions cannot allocate at a slice growth boundary.
	if cap(r.history) < historyLimit {
		h := make([]entry, len(r.history), historyLimit)
		copy(h, r.history)
		r.history = h
	}
	j.ID, j.Operation, j.State, j.registry = newID(), op, "committing", r
	r.active = append(r.active, j)
	return true
}

// Start queues same-table requests in admission order. Only waiters need a channel.
func (r *Registry) Start(ctx context.Context, owner, table, op string) (context.Context, *Job) {
	ctx, cancel := context.WithCancel(ctx)
	j := &Job{registry: r, cancel: cancel, entry: entry{Info{newID(), strings.Clone(table), op, "queued"}, strings.Clone(owner)}}
	r.mu.Lock()
	for _, other := range r.active {
		if other.Table == table {
			j.ready = make(chan struct{})
			break
		}
	}
	r.active = append(r.active, j)
	r.mu.Unlock()
	if j.ready != nil {
		select {
		case <-j.ready:
		case <-ctx.Done():
		}
	}
	r.mu.Lock()
	if j.State == "queued" && ctx.Err() == nil {
		j.State = "running"
	}
	r.mu.Unlock()
	return context.WithValue(ctx, key{}, j), j
}

// Seal orders the last cancellation check with the first irreversible action.
func Seal(ctx context.Context) error {
	if j, _ := ctx.Value(key{}).(*Job); j != nil {
		r := j.registry
		r.mu.Lock()
		defer r.mu.Unlock()
		if err := ctx.Err(); err != nil {
			return err
		}
		j.State = "committing"
	}
	return ctx.Err()
}

func (j *Job) Finish(err error) {
	r := j.registry
	r.mu.Lock()
	defer r.mu.Unlock()
	if j.cancel != nil {
		j.cancel()
	}
	switch {
	case j.State == "cancelling":
		j.State = "cancelled"
	case err != nil:
		j.State = "failed"
	default:
		j.State = "succeeded"
	}
	if len(r.history) < historyLimit {
		r.history = append(r.history, j.entry)
	} else {
		r.history[r.next] = j.entry
		r.next = (r.next + 1) % historyLimit
	}
	first := true
	for i, a := range r.active {
		if a == j {
			r.active = slices.Delete(r.active, i, i+1)
			if first {
				for _, b := range r.active[i:] {
					if b.Table == j.Table {
						close(b.ready)
						break
					}
				}
			}
			break
		}
		if a.Table == j.Table {
			first = false
		}
	}
}

func (r *Registry) List(owner string) []Info {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []Info
	for _, j := range r.active {
		if j.owner == owner {
			out = append(out, j.Info)
		}
	}
	for i := range r.history {
		e := r.history[(r.next+i)%len(r.history)]
		if e.owner == owner {
			out = append(out, e.Info)
		}
	}
	return out
}

func (r *Registry) Cancel(owner string, id uint64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, j := range r.active {
		if j.ID == id && j.owner == owner && (j.State == "running" || j.State == "queued") {
			j.State = "cancelling"
			j.cancel()
			return true
		}
	}
	return false
}
