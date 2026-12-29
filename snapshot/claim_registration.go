package snapshot

import (
	"context"
	"errors"

	"github.com/thesyncim/vibedb"
	"github.com/thesyncim/vibejson/x/byteview"
)

const retireReadySQL = "DELETE FROM vibedb_handoffs WHERE ticket = ? AND holder = 'ready'"
const insertReadySQL = "INSERT INTO vibedb_handoffs (ticket,holder) VALUES (?, 'ready')"
const advancePositionSQL = "UPDATE vibedb_handoffs SET holder = ? WHERE ticket = ? AND holder = ?"

// One set of write plans per live session. Reads still go through the
// session's reusable SELECT and always observe the ledger.
type claimRegistration struct {
	db                               vibedb.DB
	insert, advance, retire          *vibedb.Prepared
	args                             [3]any
	prior                            handoffRead
	name, owner                      string
	next, previous, priorTicket, key string
	// Only native synchronous calls borrow these buffers. Keep current
	// and prior values disjoint until the conditional update succeeds.
	ticketBuf, priorBuf  [64]byte
	nextBuf, previousBuf [positionSize]byte
	last                 Position
}

// Close releases any prepared registration plans. Call after the final
// poll when using RecordPosition. A closed poll can be reused.
func (poll *ClaimPoll) Close() error {
	r := poll.registration
	*poll = ClaimPoll{RecordPosition: poll.RecordPosition, RetireReady: poll.RetireReady}
	if r == nil {
		return nil
	}
	return errors.Join(r.insert.Close(), r.advance.Close(), r.retire.Close())
}

func (poll *ClaimPoll) register(ctx context.Context, h Handoff, owner string, p Position) error {
	// Custom DB adapters may intercept Exec, or have no comparable identity.
	// Preserve those semantics rather than bypassing them through Prepare.
	switch h.Ledger.(type) {
	case *vibedb.Session, *vibedb.Remote:
		if poll.registration == nil {
			poll.registration = &claimRegistration{db: h.Ledger}
		}
	}
	r := poll.registration
	if r == nil {
		return h.recordPosition(ctx, owner, p, poll.RetireReady)
	}
	// Reuse only the expected value of the next conditional update. Never
	// cache a ticket's state. An intervening writer must cause a mismatch.
	if r.owner == owner && r.name == h.Name && r.last.Base == p.Base && r.last.End < p.End {
		if err := h.checkPriorState(ctx, r, &r.prior, poll.RetireReady); err != nil {
			return err
		}
		r.next = ""
		r.next = byteview.String(p.appendTo(r.nextBuf[:0]))
		result, err := r.exec(ctx, &r.advance, advancePositionSQL, r.args[:])
		if err := h.confirmPosition(ctx, r.key, r.next, result.RowsAffected, err); err != nil {
			return err
		}
	} else {
		if err := h.recordPosition(ctx, owner, p, poll.RetireReady); err != nil {
			return err
		}
		r.next, r.key = p.String(), "rf3/"+owner
		r.args = [3]any{&r.next, &r.key, &r.previous}
		r.prior.args[0] = &r.priorTicket
	}
	r.previous, r.priorTicket = "", ""
	n := copy(r.previousBuf[:], r.next)
	r.previous = byteview.String(r.previousBuf[:n])
	copy(r.priorBuf[:], poll.ticket)
	r.priorTicket = byteview.String(r.priorBuf[:])
	r.last, r.owner, r.name = p, owner, h.Name
	return nil
}

func (poll *ClaimPoll) insertReady(ctx context.Context, h Handoff, ticket string) (vibedb.Result, error) {
	r := poll.registration
	if r == nil {
		return h.Ledger.Exec(ctx, insertReadySQL, ticket)
	}
	return r.exec(ctx, &r.insert, insertReadySQL, poll.read.args[:])
}

func (r *claimRegistration) exec(ctx context.Context, plan **vibedb.Prepared, sql string, args []any) (vibedb.Result, error) {
	if *plan == nil {
		p, err := r.db.Prepare(ctx, sql)
		if err != nil {
			return vibedb.Result{}, err
		}
		*plan = p
	}
	return (*plan).Exec(ctx, args)
}

func (h Handoff) checkPriorState(ctx context.Context, r *claimRegistration, read *handoffRead, retire bool) error {
	state, err := h.previousState(ctx, r, read, retire)
	if err != nil {
		return err
	}
	if state != "ready" && state != "" {
		return errors.New("cannot advance a released RF3 position")
	}
	return nil
}

// The predicate protects a concurrent release. If nothing was deleted,
// distinguish a missing ticket (including a lost DELETE reply) from a
// fence or an existing claim. Never infer ownership from a deletion.
func (h Handoff) previousState(ctx context.Context, r *claimRegistration, read *handoffRead, retire bool) (string, error) {
	if retire {
		var result vibedb.Result
		var err error
		if r == nil {
			result, err = h.Ledger.Exec(ctx, retireReadySQL, read.args[:]...)
		} else {
			result, err = r.exec(ctx, &r.retire, retireReadySQL, read.args[:])
		}
		if err != nil {
			return "", err
		}
		if result.RowsAffected == 1 {
			return "", nil
		}
	}
	return read.read(ctx, h.Ledger)
}
