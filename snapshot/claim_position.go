package snapshot

import (
	"context"
	"errors"
)

// The prefix cannot collide with a hex handoff ticket. This row can
// outlive a losing candidate. It is never authority to serve.
func (h Handoff) recordPosition(ctx context.Context, owner string, p Position) error {
	key, value := "rf3/"+owner, p.String()
	result, err := h.Ledger.Exec(ctx, "INSERT INTO vibedb_handoffs (ticket,holder) VALUES (?, ?)", key, value)
	if err == nil && result.RowsAffected == 1 {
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
	if !validSnapshotID(owner) || h.Ledger == nil || h.Name == "" {
		return Position{}, ErrNotReady
	}
	raw, err := h.state(ctx, "rf3/"+owner)
	if err != nil {
		return Position{}, err
	}
	if raw == "" {
		return Position{}, ErrNotReady
	}
	pos, err := ParsePosition(raw)
	if err != nil {
		return Position{}, err
	}
	ticket, err := h.ticket(pos)
	if err != nil {
		return Position{}, err
	}
	holder, err := h.state(ctx, ticket)
	if err != nil {
		return Position{}, err
	}
	if holder != owner {
		if validSnapshotID(holder) {
			return Position{}, ErrSuperseded
		}
		return Position{}, ErrNotReady
	}
	return pos, nil
}
