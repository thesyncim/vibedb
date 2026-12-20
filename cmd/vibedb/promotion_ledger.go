package main

import (
	"context"
	"errors"
	"net"
	"time"

	"github.com/thesyncim/vibedb"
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
	if err = conn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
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
