//go:build !norepl

package main

import (
	"context"
	"errors"
	"io"
	"net"
	"time"

	"github.com/thesyncim/vibedb"
	"github.com/thesyncim/vibedb/internal/dbimage"
	"github.com/thesyncim/vibedb/snapshot"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// The ledger can disconnect during a long seed, or after accepting the
// ownership CAS but before its acknowledgement reaches the candidate.
type promotionLedger struct {
	dial func(context.Context) (net.Conn, error)
	conn net.Conn
}

func (l *promotionLedger) connect(ctx context.Context, h *snapshot.Handoff) error {
	conn, err := l.dial(ctx)
	if err != nil {
		return err
	}
	if err = setLedgerDeadline(ctx, conn, 10*time.Second); err != nil {
		conn.Close()
		return err
	}
	db, err := vibedb.OpenRemote(ctx, conn)
	if err != nil {
		return err
	}
	l.conn, h.Ledger = conn, db
	return nil
}

func setLedgerDeadline(ctx context.Context, conn net.Conn, budget time.Duration) error {
	deadline := time.Now().Add(budget)
	if until, ok := ctx.Deadline(); ok && until.Before(deadline) {
		deadline = until
	}
	return conn.SetDeadline(deadline)
}

// Never retry a raw mutation. Read the original ticket on the replacement
// session and reconcile it with the same durable owner and exact cut.
func (l *promotionLedger) claim(ctx context.Context, poll *snapshot.ClaimPoll, h *snapshot.Handoff, pos snapshot.Position, owner string) error {
	if l == nil {
		return poll.TryClaim(ctx, *h, pos, owner)
	}
	var err error
	for attempt := 0; attempt < 5; attempt++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if attempt > 0 || l.conn == nil {
			if attempt > 1 {
				timer := time.NewTimer(100 * time.Millisecond << (attempt - 2))
				select {
				case <-ctx.Done():
					timer.Stop()
					return ctx.Err()
				case <-timer.C:
				}
			}
			if err = l.connect(ctx, h); err != nil {
				continue
			}
		}
		if err = l.conn.SetDeadline(time.Now().Add(10 * time.Second)); err == nil {
			err = poll.TryClaim(ctx, *h, pos, owner)
			if err == nil || h.Ledger.State() != sqldriver.SessionClosed || errors.Is(err, vibedb.ErrRemoteProtocol) {
				return err
			}
		}
		h.Ledger.Close()
	}
	return err
}

type voterRecovery struct {
	serve, standby bool
	addr, name     string
}

// A standby owns at most one authenticated session while waiting. Only a
// clean not-ready result permits reuse. No ownership decision is cached.
type voterProbe struct {
	retry      *time.Timer
	ledger     promotionLedger
	handoff    snapshot.Handoff
	standby    bool
	poll       snapshot.ClaimPoll
	checkpoint snapshot.Position
	cut        string
}

func (r voterRecovery) newProbe() voterProbe {
	return voterProbe{ledger: promotionLedger{dial: promotionLedgerDialer(r.addr)}, handoff: snapshot.Handoff{Name: r.name}, standby: r.standby}
}

func (r *voterProbe) wait(ctx context.Context, delay time.Duration) error {
	if r.retry == nil {
		r.retry = time.NewTimer(delay)
	} else {
		r.retry.Reset(delay)
	}
	select {
	case <-ctx.Done():
		r.retry.Stop()
		return ctx.Err()
	case <-r.retry.C:
		return nil
	}
}

// Stay responsive during an active handoff. Bound idle ledger traffic
// once the operator has left a prepared source waiting for release.
func releasePollDelay(elapsed time.Duration) time.Duration {
	if elapsed < 15*time.Second {
		return 100 * time.Millisecond
	}
	if elapsed < time.Minute {
		return 500 * time.Millisecond
	}
	return 2 * time.Second
}

func (r *voterProbe) close() {
	r.poll.Close()
	if r.handoff.Ledger != nil {
		r.handoff.Ledger.Close()
		r.handoff.Ledger = nil
		r.ledger.conn = nil
	}
}

// A prepared standby may outlive the supervisor before source release.
// Keep checking while the exact local checkpoint is registered and ready.
// A missing registration still frees the workspace for supervisor recovery.
func (r *voterProbe) recover(ctx context.Context, job dbimage.Job) (dbimage.Job, error) {
	attempts := 5
	start := time.Now()
	for {
		active, err := r.activation(ctx, job, attempts)
		if err == nil || !r.standby || errors.Is(err, snapshot.ErrSuperseded) || errors.Is(err, vibedb.ErrRemoteProtocol) {
			return active, err
		}
		if ctx.Err() != nil {
			return dbimage.Job{}, ctx.Err()
		}
		delay := 2 * time.Second
		if errors.Is(err, snapshot.ErrNotReady) && r.poll.AwaitingRelease() {
			delay = releasePollDelay(time.Since(start))
			attempts = 1
		} else {
			var op *net.OpError
			if !errors.As(err, &op) && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
				return active, err
			}
			attempts = 5
		}
		if err := r.wait(ctx, delay); err != nil {
			return dbimage.Job{}, err
		}
	}
}

// On a connected probe the socket deadline bounds the entire exchange.
// Keep the receiver context for cancellation. Only dialing needs a timer.
func (r *voterProbe) idle(ctx context.Context, job dbimage.Job, checkpoint snapshot.Position) (dbimage.Job, error) {
	if r.checkpoint != checkpoint || r.cut == "" {
		r.checkpoint, r.cut = checkpoint, checkpoint.String()
	}
	if r.cut != job.Online {
		job.CaughtUp = r.cut
	}
	if r.ledger.conn == nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
	}
	return r.activation(ctx, job, 1)
}

func (r *voterProbe) activation(ctx context.Context, job dbimage.Job, attempts int) (dbimage.Job, error) {
	l, h := &r.ledger, &r.handoff
	compete := r.standby && job.Phase == "prepared" && job.Pending == "" && job.RaftTail && job.Completed == 3*len(job.Schemas)
	var minimum snapshot.Position
	if compete {
		var e error
		minimum, e = snapshot.ParsePosition(job.Online)
		if e != nil {
			return dbimage.Job{}, e
		}
		if job.CaughtUp != "" {
			prior, e := snapshot.ParsePosition(job.CaughtUp)
			if e != nil {
				return dbimage.Job{}, e
			}
			if prior.Base != minimum.Base || prior.End < minimum.End || prior.End == minimum.End && prior != minimum {
				return dbimage.Job{}, errors.New("claimed position outside voter seed")
			}
			minimum = prior
		}
	}
	var err error
	for attempt := 0; attempt < attempts; attempt++ {
		if attempt > 0 {
			delay := 100 * time.Millisecond << (attempt - 1)
			if r.standby && err == snapshot.ErrNotReady && r.poll.AwaitingRelease() {
				delay = 100 * time.Millisecond
			}
			if e := r.wait(ctx, delay); e != nil {
				return dbimage.Job{}, e
			}
		}
		if l.conn != nil {
			budget := 10 * time.Second
			if attempts == 1 {
				budget = 2 * time.Second
			}
			if err = setLedgerDeadline(ctx, l.conn, budget); err != nil {
				r.close()
				if attempts == 1 {
					return dbimage.Job{}, err
				}
			}
		}
		if l.conn == nil {
			if err = l.connect(ctx, h); err != nil {
				continue
			}
		}
		var pos snapshot.Position
		if compete {
			pos, err = r.poll.ResumeClaim(ctx, *h, job.ID, minimum)
		} else {
			pos, err = h.ClaimedPosition(ctx, job.ID)
		}
		if err != snapshot.ErrNotReady || h.Ledger.State() != sqldriver.SessionIdle {
			r.close()
		}
		if err == nil {
			return voterActivationAt(job, pos)
		}
		if errors.Is(err, snapshot.ErrSuperseded) || errors.Is(err, vibedb.ErrRemoteProtocol) {
			break
		}
	}
	if attempts == 1 && err == snapshot.ErrNotReady {
		return dbimage.Job{}, err
	}
	return dbimage.Job{}, errors.Join(errors.New("cannot verify voter activation"), err)
}

func voterActivationAt(job dbimage.Job, pos snapshot.Position) (dbimage.Job, error) {
	seed, err := snapshot.ParsePosition(job.Online)
	if err != nil || seed.Base != pos.Base || pos.End < seed.End || pos.End == seed.End && pos != seed {
		return dbimage.Job{}, errors.New("claimed position outside voter seed")
	}
	if job.CaughtUp != "" {
		prior, e := snapshot.ParsePosition(job.CaughtUp)
		if e != nil || prior.Base != pos.Base || prior.End > pos.End || prior.End == pos.End && prior != pos {
			return dbimage.Job{}, errors.New("claimed position behind voter")
		}
	}
	if pos != seed {
		job.CaughtUp = pos.String()
	}
	job.Pending = ""
	job.Phase = "active"
	return job, nil
}
