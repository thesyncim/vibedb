// Package dbjob tracks database work. The caller runs the
// work. Only active resumable builds retain their canonical schema plan.
package dbjob

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
)

type Info struct {
	ID                            uint64
	Kind, Table, Operation, State string
	Progress                      uint64
}

type Registry struct {
	Store       Store
	Coordinator string
	// Settle, when set, lets a job queued behind a failed predecessor that
	// this coordinator left in a cleaning state settle it inline instead of
	// waiting for a monitor tick: the next DDL on a table resumes the
	// previous one's cleanup itself.
	Settle  Settle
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
	stop     *atomic.Bool
	ready    chan struct{}
	attempt  uint64
}
type key struct{}

// Keep the durable handle and its context in one allocation. The context
// can outlive statement execution and must never be recycled.
type jobContext struct {
	context.Context
	job Job
}

func (c *jobContext) Value(k any) any {
	if _, ok := k.(key); ok {
		return &c.job
	}
	return c.Context.Value(k)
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
	return r.tryStart(ctx, j, owner, table, op, nil)
}

// TryStartRunning borrows a stop flag until Finish. A caller must poll it
// during work and seal the job before publishing any result.
func (r *Registry) TryStartRunning(ctx context.Context, j *Job, owner, table, op string, stop *atomic.Bool) bool {
	return stop != nil && r.tryStart(ctx, j, owner, table, op, stop)
}

func (r *Registry) tryStart(ctx context.Context, j *Job, owner, table, op string, stop *atomic.Bool) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.Store != nil || len(r.active) != 0 || ctx.Err() != nil {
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
	j.Progress = 0
	j.stop = stop
	j.Kind = Schema
	j.ID, j.Operation, j.State, j.registry = newID(), op, "committing", r
	if stop != nil {
		stop.Store(false)
		j.State = "running"
	}
	r.active = append(r.active, j)
	return true
}

// Start queues same-table requests in admission order. Only waiters need a channel.
func (r *Registry) Start(ctx context.Context, owner, table, op string) (context.Context, *Job) {
	return r.start(ctx, owner, Schema, table, op)
}
func (r *Registry) start(ctx context.Context, owner, kind, table, op string) (context.Context, *Job) {
	ctx, cancel := context.WithCancel(ctx)
	j := &Job{registry: r, cancel: cancel, entry: entry{Info{ID: newID(), Kind: kind, Table: strings.Clone(table), Operation: op, State: "queued"}, strings.Clone(owner)}}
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
		return j.Seal(ctx)
	}
	return ctx.Err()
}
func (j *Job) Seal(ctx context.Context) error {
	if j.registry.Store != nil {
		err := transition(ctx, j, "", true)
		if err == nil {
			j.State = "committing"
		}
		return err
	}
	r := j.registry
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if j.State == "cancelling" {
		return context.Canceled
	}
	j.State = "committing"
	return ctx.Err()
}

func (j *Job) Finish(err error) {
	r := j.registry
	r.mu.Lock()
	defer r.mu.Unlock()
	j.stop = nil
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
			if j.stop != nil {
				j.stop.Store(true)
			} else {
				j.cancel()
			}
			return true
		}
	}
	return false
}

// Handle is caller-owned. Memory jobs use the pointer already registered
// for immediate cancellation. Durable jobs only need a numeric ID and
// their local progress, and need no context wrapper on direct calls.
type Handle struct {
	durable Job
	memory  *Job
}

func (h *Handle) Job() *Job {
	if h.memory != nil {
		return h.memory
	}
	return &h.durable
}
func (r *Registry) BeginDirect(ctx context.Context, user string, spec Spec) (context.Context, Handle, error) {
	if r.Store != nil {
		j, err := r.BeginDurable(ctx, user, spec, false)
		return ctx, Handle{durable: j}, err
	}
	c, j, err := r.Admit(ctx, user, spec)
	return c, Handle{memory: j}, err
}
