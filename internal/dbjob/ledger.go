package dbjob

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// Store swaps the whole bounded directory at one linearization point. Load
// must see committed writes, including those from other coordinators.
// SwapJobs must consume next synchronously or copy it before returning.
type Store interface {
	LoadJobs(context.Context) ([]byte, error)
	SwapJobs(ctx context.Context, old, next []byte) (bool, error)
}

const MaxBytes = 256 << 10
const historyLimit = 32

type Record struct {
	Info
	Owner       string
	Coordinator string
	Checkpoint  string
	Pulse       uint64
	Attempt     uint64
	Plan        string
}
type directory struct {
	Revision uint64
	Active   []Record
	History  []Record
}

var ErrJobLost = errors.New("database job no longer active")
var ErrJobDirectory = errors.New("invalid or full database job directory")

func load(ctx context.Context, s Store) (directory, []byte, error) {
	raw, err := s.LoadJobs(ctx)
	var d directory
	if err != nil {
		return d, nil, err
	}
	if len(raw) > MaxBytes || len(raw) > 0 && (decode(raw, &d) != nil || d.Revision == 0 || len(d.History) > historyLimit) {
		return d, nil, ErrJobDirectory
	}
	return d, raw, nil
}
func (d *directory) index(id uint64) int {
	return slices.IndexFunc(d.Active, func(a Record) bool { return a.ID == id })
}
func (d *directory) finish(i int, state string) {
	rec := d.Active[i]
	rec.State = state
	rec.Checkpoint = ""
	rec.Plan = ""
	d.Active = slices.Delete(d.Active, i, i+1)
	if len(d.History) == historyLimit {
		d.History = slices.Delete(d.History, 0, 1)
	}
	d.History = append(d.History, rec)
}
func update(ctx context.Context, s Store, change func(*directory) (bool, error)) error {
	return apply(ctx, s, false, change)
}
func apply(ctx context.Context, s Store, stage bool, change func(*directory) (bool, error)) error {
	if f, ok := s.(*FileStore); ok {
		return f.apply(ctx, stage, change)
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		d, raw, err := load(ctx, s)
		if err != nil {
			return err
		}
		changed, err := change(&d)
		if err != nil || !changed {
			return err
		}
		d.Revision++
		next, err := encode(&d)
		if err != nil || len(next) > MaxBytes {
			return errors.Join(ErrJobDirectory, err)
		}
		swapped, err := s.SwapJobs(ctx, raw, next)
		if err != nil || swapped {
			return err
		}
	}
}

func (r *Registry) Inspect(ctx context.Context, user string) ([]Info, error) {
	return r.InspectWithBackups(ctx, user, false)
}
func (r *Registry) InspectWithBackups(ctx context.Context, user string, backups bool) ([]Info, error) {
	if r.Store == nil {
		return r.List(user), nil
	}
	d, _, err := load(ctx, r.Store)
	if err != nil {
		return nil, err
	}
	var out []Info
	for _, records := range [][]Record{d.Active, d.History} {
		for _, rec := range records {
			if (rec.Kind == Backup && backups) || (rec.Kind != Backup && rec.Owner == user) {
				out = append(out, rec.Info)
			}
		}
	}
	return out, nil
}
func (r *Registry) RequestCancel(ctx context.Context, user string, id uint64) (bool, error) {
	return r.CancelWithBackups(ctx, user, id, false)
}
func (r *Registry) CancelWithBackups(ctx context.Context, user string, id uint64, backups bool) (bool, error) {
	if r.Store == nil {
		return r.Cancel(user, id), nil
	}
	accepted := false
	err := update(ctx, r.Store, func(d *directory) (bool, error) {
		accepted = false
		i := d.index(id)
		if i < 0 || (d.Active[i].Kind == Backup && !backups) || (d.Active[i].Kind != Backup && d.Active[i].Owner != user) {
			return false, nil
		}
		a := &d.Active[i]
		switch a.State {
		case "queued":
			d.finish(i, "cancelled")
		case "resume_pending":
			a.State = "recovering_cancel"
		case "running":
			a.State = "cancelling"
		default:
			return false, nil
		}
		accepted = true
		return true, nil
	})
	return accepted && err == nil, err
}

const (
	Schema = "schema"
	Import = "import"
	Backup = "backup"
)

type Spec struct{ Kind, Table, Operation string }

func (r *Registry) Begin(ctx context.Context, user, table, op string) (context.Context, *Job, error) {
	return r.Admit(ctx, user, Spec{Schema, table, op})
}
func (r *Registry) Admit(ctx context.Context, user string, spec Spec) (context.Context, *Job, error) {
	table, op := spec.Table, spec.Operation
	if spec.Kind == "" || op == "" {
		return ctx, nil, ErrJobDirectory
	}
	if r.Store == nil {
		c, j := r.start(ctx, user, spec.Kind, table, op)
		if err := c.Err(); err != nil {
			j.Finish(err)
			return ctx, nil, err
		}
		return c, j, nil
	}
	job, err := r.BeginDurable(ctx, user, spec, false)
	if err != nil {
		return ctx, nil, err
	}
	jc := &jobContext{Context: ctx, job: job}
	return jc, &jc.job, nil
}

// BeginDurable returns a caller-owned handle for operations that do not
// propagate jobs through context. Immediate DDL can seal on admission.
// Contended jobs stay cancellable until they reach the head of the queue.
func (r *Registry) BeginDurable(ctx context.Context, user string, spec Spec, sealed bool) (Job, error) {
	return r.beginDurable(ctx, user, spec, sealed, false)
}

// BeginCatalog stages immediate DDL in the live queue. Its first durable
// effect must be the catalog commit, or an explicit Flush before external IO.
func (r *Registry) BeginCatalog(ctx context.Context, user string, spec Spec) (Job, error) {
	return r.beginDurable(ctx, user, spec, true, true)
}
func (r *Registry) beginDurable(ctx context.Context, user string, spec Spec, sealed, stage bool) (Job, error) {
	if r.Store == nil || spec.Kind == "" || spec.Operation == "" {
		return Job{}, ErrJobDirectory
	}
	table, op := spec.Table, spec.Operation
	var b [8]byte
	rand.Read(b[:])
	id := binary.BigEndian.Uint64(b[:])>>1 | 1
	a := Record{Info: Info{ID: id, Kind: spec.Kind, Table: table, Operation: op}, Owner: user, Coordinator: r.Coordinator}
	first := true
	var settled Record
	for {
		var predecessor Record
		err := apply(ctx, r.Store, stage, func(d *directory) (bool, error) {
			predecessor = Record{}
			i := d.index(id)
			if first {
				if i >= 0 {
					return false, ErrJobDirectory
				}
				i = len(d.Active)
			} else if i < 0 || d.Active[i].Coordinator != r.Coordinator || d.Active[i].State != "queued" {
				return false, context.Canceled
			}
			a.State = "running"
			if sealed {
				a.State = "committing"
			}
			for _, prev := range d.Active[:i] {
				if prev.Table == table {
					a.State = "queued"
					if cleaning(prev.State) && prev.Coordinator == r.Coordinator {
						// The decoded record aliases the directory buffer.
						predecessor = prev.clone()
					}
					break
				}
			}
			if first {
				// Leave enough space for every admitted job to persist a checkpoint ID
				// and a terminal outcome even when the directory is under pressure.
				if len(d.Active) >= maxActive {
					return false, ErrJobDirectory
				}
				d.Active = append(d.Active, a)
			} else if a.State == "queued" {
				return false, nil
			} else {
				a.Pulse = d.Active[i].Pulse
				d.Active[i] = a
			}
			return true, nil
		})
		if err != nil {
			if !first {
				err = errors.Join(err, (&Job{entry: entry{Info: a.Info}, registry: r}).Complete(ctx, err))
			}
			return Job{}, err
		}
		if a.State != "queued" {
			return Job{entry: entry{Info: a.Info, owner: user}, registry: r}, nil
		}
		first = false
		// A cleaning predecessor is settled here, once per observed record:
		// the claim is a compare-and-swap, so a concurrent monitor or peer
		// settles it at most once, and a failed settlement is reported to
		// this statement rather than retried in a loop behind it.
		if predecessor.ID != 0 && r.Settle != nil && predecessor != settled {
			settled = predecessor
			if err := r.RecoverOne(ctx, predecessor, r.Settle); err != nil {
				err = fmt.Errorf("settle failed predecessor job %d on %s: %w", predecessor.ID, table, err)
				return Job{}, (&Job{entry: entry{Info: a.Info}, registry: r}).Complete(ctx, err)
			}
			continue
		}
		select {
		case <-ctx.Done():
		case <-time.After(25 * time.Millisecond):
		}
	}
}

func (j *Job) Complete(ctx context.Context, result error) error {
	if j.registry.Store == nil {
		j.Finish(result)
		return result
	}
	var finish context.Context = context.Background()
	if _, local := j.registry.Store.(*FileStore); !local {
		var cancel context.CancelFunc
		finish, cancel = context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
	}
	err := update(finish, j.registry.Store, func(d *directory) (bool, error) {
		i := d.index(j.ID)
		if i < 0 {
			return false, nil
		}
		if d.Active[i].Attempt != j.attempt || recoveryOwned(d.Active[i].State) {
			return false, ErrJobLost
		}
		d.Active[i].Progress = max(j.Progress, d.Active[i].Progress)
		rec := d.Active[i]
		// A failed job whose checkpoint still names private state stays
		// active, holding its table's place in the queue, until a monitor
		// settles it. That includes a sealed job that failed before its
		// change took effect: sealing closes cancellation, not cleanup.
		if rec.Checkpoint != "" && (rec.State != "committing" || result != nil) {
			switch rec.State {
			case "cancelling":
				d.Active[i].State = "recovering_cancel"
			case "committing":
				d.Active[i].State = "cleaning_commit"
			default:
				d.Active[i].State = "cleaning"
			}
			return true, nil
		}
		state := "succeeded"
		if rec.State == "cancelling" || errors.Is(result, context.Canceled) && rec.State != "committing" {
			state = "cancelled"
		} else if result != nil {
			state = "failed"
		}
		d.finish(i, state)
		return true, nil
	})
	if err != nil {
		return errors.Join(result, fmt.Errorf("record database job outcome: %w", err))
	}
	return result
}

func ID(ctx context.Context) uint64 {
	if j, _ := ctx.Value(key{}).(*Job); j != nil && j.registry.Store != nil && j.State != "committing" {
		return j.ID
	}
	return 0
}
func (r *Registry) Attach(ctx context.Context, id uint64, sender string) (context.Context, error) {
	if id == 0 {
		return ctx, nil
	}
	if r.Store == nil {
		return ctx, ErrJobLost
	}
	var info Info
	err := update(ctx, r.Store, func(d *directory) (bool, error) {
		i := d.index(id)
		if i < 0 || d.Active[i].State != "running" {
			return false, context.Canceled
		}
		info = d.Active[i].Info
		if d.Active[i].Attempt != 0 || d.Active[i].Coordinator != sender || sender == r.Coordinator {
			return false, ErrJobLost
		}
		d.Active[i].Coordinator = r.Coordinator
		return true, nil
	})
	if err != nil {
		return ctx, err
	}
	return &jobContext{Context: ctx, job: Job{entry: entry{Info: info}, registry: r}}, nil
}

func transition(ctx context.Context, j *Job, checkpoint string, seal bool) error {
	return update(ctx, j.registry.Store, func(d *directory) (bool, error) {
		i := d.index(j.ID)
		if i < 0 {
			return false, ErrJobLost
		}
		rec := &d.Active[i]
		if rec.Attempt != j.attempt || rec.Coordinator != j.registry.Coordinator {
			return false, ErrJobLost
		}
		if rec.State == "committing" {
			return false, nil
		}
		if rec.State != "running" {
			return false, context.Canceled
		}
		if seal {
			rec.Progress = max(j.Progress, rec.Progress)
			rec.State = "committing"
		} else if rec.Checkpoint == checkpoint {
			return false, nil
		} else {
			rec.Checkpoint = checkpoint
		}
		return true, nil
	})
}

func Tracking(ctx context.Context) bool {
	j, _ := ctx.Value(key{}).(*Job)
	return j != nil && j.registry.Store != nil && j.State != "committing"
}
func TrackCheckpoint(ctx context.Context, operation string) error {
	j, _ := ctx.Value(key{}).(*Job)
	if j == nil || j.registry.Store == nil {
		return ctx.Err()
	}
	return transition(ctx, j, operation, false)
}

func Cleared(ctx context.Context) error {
	j, _ := ctx.Value(key{}).(*Job)
	if j == nil || j.registry.Store == nil {
		return nil
	}
	id, r := j.ID, j.registry
	return update(ctx, r.Store, func(d *directory) (bool, error) {
		i := d.index(id)
		if i < 0 {
			return false, nil
		}
		if d.Active[i].Attempt != j.attempt || d.Active[i].Coordinator != r.Coordinator || recoveryOwned(d.Active[i].State) || d.Active[i].State == "committing" {
			return false, ErrJobLost
		}
		d.Active[i].Checkpoint = ""
		return true, nil
	})
}

// Recover hands the jobs a previous run of this coordinator left active to the
// monitor, and ends those that left nothing behind. It reads and writes only
// the job directory: settling a job can need every replica of its table, which
// a starting node must not wait for.
func (r *Registry) Recover(ctx context.Context) error {
	if r.Store == nil {
		return nil
	}
	return update(ctx, r.Store, func(d *directory) (bool, error) {
		changed := false
		for i := 0; i < len(d.Active); i++ {
			a := &d.Active[i]
			if a.Coordinator != r.Coordinator {
				continue
			}
			state := a.State
			switch {
			case a.Resumable():
				state = "resume_pending"
			case a.Checkpoint == "" && a.State == "committing":
				d.finish(i, "unknown")
				i, changed = i-1, true
				continue
			case a.Checkpoint == "" && (a.State == "cancelling" || a.State == "recovering_cancel"):
				d.finish(i, "cancelled")
				i, changed = i-1, true
				continue
			case a.Checkpoint == "":
				d.finish(i, "interrupted")
				i, changed = i-1, true
				continue
			case a.State == "committing" || a.State == "recovering_commit":
				state = "cleaning_commit"
			case a.State == "cancelling":
				state = "recovering_cancel"
			case a.State == "running" || a.State == "recovering":
				state = "cleaning"
			}
			if state != a.State {
				// The new attempt fences the old one before this node renews jobs.
				a.State, a.Attempt = state, d.Revision+1
				changed = true
			}
		}
		return changed, nil
	})
}

// Report records monotonic progress at an operation-selected batch boundary.
// The final value is always included in the terminal record.
func (j *Job) Report(ctx context.Context, n uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if j.registry.Store == nil {
		j.registry.mu.Lock()
		defer j.registry.mu.Unlock()
		j.Progress = max(n, j.Progress)
		return ctx.Err()
	}
	j.Progress = max(j.Progress, n)
	return update(ctx, j.registry.Store, func(d *directory) (bool, error) {
		i := d.index(j.ID)
		if i < 0 {
			return false, ErrJobLost
		}
		a := &d.Active[i]
		if a.Attempt != j.attempt || a.Coordinator != j.registry.Coordinator || recoveryOwned(a.State) {
			return false, ErrJobLost
		}
		if a.State == "cancelling" {
			return false, context.Canceled
		}
		if n <= a.Progress {
			return false, nil
		}
		a.Progress = n
		return true, nil
	})
}

func Report(ctx context.Context, n uint64) error {
	if j, _ := ctx.Value(key{}).(*Job); j != nil {
		return j.Report(ctx, n)
	}
	return ctx.Err()
}

// Child keeps cancellation and authority but isolates the commit boundary
// of a private physical change from its parent job.
func Child(ctx context.Context) context.Context {
	return context.WithValue(ctx, key{}, (*Job)(nil))
}

// Publish closes cancellation and records the final count in one write.
func Publish(ctx context.Context, n uint64) error {
	if j, _ := ctx.Value(key{}).(*Job); j != nil {
		return j.Publish(ctx, n)
	}
	return ctx.Err()
}
func (j *Job) Publish(ctx context.Context, n uint64) error {
	if j.registry.Store != nil {
		j.Progress = max(j.Progress, n)
	} else if err := j.Report(ctx, n); err != nil {
		return err
	}
	return j.Seal(ctx)
}

// clone detaches a decoded record from the directory buffer it aliases.
func (a Record) clone() Record {
	a.Kind, a.Table, a.Operation, a.State = strings.Clone(a.Kind), strings.Clone(a.Table), strings.Clone(a.Operation), strings.Clone(a.State)
	a.Owner, a.Coordinator = strings.Clone(a.Owner), strings.Clone(a.Coordinator)
	a.Checkpoint, a.Plan = strings.Clone(a.Checkpoint), strings.Clone(a.Plan)
	return a
}
