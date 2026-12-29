package snapshot

import (
	"context"
	"errors"
)

// The prefix cannot collide with a hex handoff ticket. This row can
// outlive a losing candidate. It is never authority to serve.
func (h Handoff) recordPosition(ctx context.Context, owner string, p Position, retire bool) error {
	key, value := "rf3/"+owner, p.String()
	old, err := h.state(ctx, key)
	if err != nil || old == value {
		return err
	}
	return h.storePosition(ctx, key, old, value, p, retire)
}

// Recovery passes a nonempty expected value so a standby can only
// advance an existing registration, never create one.
func (h Handoff) storePosition(ctx context.Context, key, old, value string, p Position, retire bool) error {
	var err error
	var changed int64
	if old == "" {
		result, e := h.Ledger.Exec(ctx, "INSERT INTO vibedb_handoffs (ticket,holder) VALUES (?, ?)", key, value)
		changed, err = result.RowsAffected, e
	} else {
		prior, e := ParsePosition(old)
		if e != nil || prior.Base != p.Base || prior.End >= p.End {
			return errors.New("invalid RF3 claim progression")
		}
		ticket, e := h.ticket(prior)
		if e != nil {
			return e
		}
		// A fresh session has no previous plan or ticket buffer. Recover
		// the prior ticket from the durable position before replacing it.
		read := handoffRead{args: [1]any{ticket}}
		if err = h.checkPriorState(ctx, nil, &read, retire); err != nil {
			return err
		}
		result, e := h.Ledger.Exec(ctx, advancePositionSQL, value, key, old)
		changed, err = result.RowsAffected, e
	}
	return h.confirmPosition(ctx, key, value, changed, err)
}

func (h Handoff) confirmPosition(ctx context.Context, key, value string, changed int64, err error) error {
	if err == nil && changed == 1 {
		return nil
	}
	got, readErr := h.state(ctx, key)
	if readErr == nil && got == value {
		return nil
	}
	return errors.Join(err, readErr, errors.New("cannot establish RF3 claim position"))
}

// ClaimedPosition only observes an existing claim. In particular it cannot
// claim an unowned release on behalf of an interrupted supervisor.
func (h Handoff) ClaimedPosition(ctx context.Context, owner string) (Position, error) {
	return h.lookupPosition(ctx, owner, nil)
}

// ResumeClaim lets a prepared RF3 voter finish the same owner's interrupted
// claim. The caller must supply the seed or latest checkpoint it has already
// verified. A newer quorum checkpoint can repair a missed
// registration only when the source has independently fenced its exact
// ticket. This never registers readiness or releases a source.
func (h Handoff) ResumeClaim(ctx context.Context, owner string, minimum Position) (Position, error) {
	var poll ClaimPoll
	return poll.ResumeClaim(ctx, h, owner, minimum)
}

type claimLookup struct {
	// prior is the last validated earlier registration. Reuse its
	// encoding only after reading an exact match from the ledger.
	prior                    string
	awaiting                 bool
	name, owner, raw, ticket string
	minimum                  Position
	positionRead, ticketRead handoffRead
}

// AwaitingRelease reports whether the last ResumeClaim found a ready
// ticket at the exact local checkpoint. This is a polling hint only.
// It never grants ownership or permits a receiver to serve.
func (poll *ClaimPoll) AwaitingRelease() bool {
	return poll.lookup != nil && poll.lookup.awaiting
}

// ResumeClaim performs Handoff.ResumeClaim using reusable lookup storage.
// It reads both the registration and its holder on every poll. Close the
// poll after the final check to release the scratch.
func (poll *ClaimPoll) ResumeClaim(ctx context.Context, h Handoff, owner string, minimum Position) (Position, error) {
	r := poll.lookup
	if r != nil {
		r.awaiting = false
	}
	if r == nil || r.name != h.Name || r.owner != owner || r.minimum != minimum || h.Ledger == nil {
		ticket, err := h.ticket(minimum)
		if err != nil {
			return Position{}, err
		}
		if !validSnapshotID(owner) {
			return Position{}, ErrNotReady
		}
		r = &claimLookup{name: h.Name, owner: owner, minimum: minimum, raw: minimum.String(), ticket: ticket}
		r.positionRead.args[0] = "rf3/" + owner
		r.ticketRead.args[0] = ticket
		poll.lookup = r
	}
	return h.lookupPosition(ctx, owner, r)
}

func (h Handoff) lookupPosition(ctx context.Context, owner string, lookup *claimLookup) (Position, error) {
	if !validSnapshotID(owner) || h.Ledger == nil || h.Name == "" {
		return Position{}, ErrNotReady
	}
	var raw string
	var err error
	if lookup != nil {
		expected := lookup.raw
		if lookup.prior != "" {
			expected = lookup.prior
		}
		raw, err = lookup.positionRead.readMatching(ctx, h.Ledger, expected)
	} else {
		raw, err = h.state(ctx, "rf3/"+owner)
	}
	if err != nil {
		return Position{}, err
	}
	if raw == "" {
		return Position{}, ErrNotReady
	}
	if lookup != nil {
		if raw == lookup.raw {
			lookup.prior = ""
			return h.resolvePosition(ctx, owner, lookup.minimum, lookup.ticket, &lookup.ticketRead, true, lookup)
		}
		if raw == lookup.prior {
			return h.repairPosition(ctx, owner, raw, lookup)
		}
	}
	pos, err := ParsePosition(raw)
	if err != nil {
		return Position{}, err
	}
	if lookup != nil {
		minimum := lookup.minimum
		if pos.Base != minimum.Base || pos.End == minimum.End && pos != minimum {
			return Position{}, errWAL
		}
		if pos.End < minimum.End {
			lookup.prior = raw
			return h.repairPosition(ctx, owner, raw, lookup)
		}
	}
	ticket, err := h.ticket(pos)
	if err != nil {
		return Position{}, err
	}
	read := handoffRead{args: [1]any{ticket}}
	return h.resolvePosition(ctx, owner, pos, ticket, &read, lookup != nil, nil)
}

// A ready ticket at the local checkpoint justifies waiting, never a
// registration change. Recheck the holder after the conditional repair.
func (h Handoff) repairPosition(ctx context.Context, owner, old string, r *claimLookup) (Position, error) {
	state, err := r.ticketRead.readMatching(ctx, h.Ledger, owner)
	if err != nil {
		return Position{}, err
	}
	r.awaiting = state == "ready"
	if state != "released" && state != "fenced" && state != owner {
		return Position{}, checkClaimHolder(state, owner)
	}
	if err = h.storePosition(ctx, "rf3/"+owner, old, r.raw, r.minimum, false); err != nil {
		return Position{}, err
	}
	r.prior = ""
	return h.resolvePosition(ctx, owner, r.minimum, r.ticket, &r.ticketRead, true, r)
}

func (h Handoff) resolvePosition(ctx context.Context, owner string, pos Position, ticket string, read *handoffRead, claim bool, lookup *claimLookup) (Position, error) {
	holder, err := read.readMatching(ctx, h.Ledger, owner)
	if err != nil {
		return Position{}, err
	}
	if lookup != nil {
		lookup.awaiting = holder == "ready"
	}
	if claim && (holder == "released" || holder == "fenced") {
		err = h.claimReleased(ctx, read, ticket, holder, owner)
	} else {
		err = checkClaimHolder(holder, owner)
	}
	if err != nil {
		return Position{}, err
	}
	return pos, nil
}
