package snapshot

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/thesyncim/vibedb"
	"github.com/thesyncim/vibedb/internal/dbimage"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/sql/driver"
)

// Handoff coordinates a planned transfer between independent disks. Use a
// unique Name per transfer and a separate quorum-backed, linearizable Ledger.
// Each participant uses its own session. Never copy a candidate directory.
type Handoff struct {
	Name   string
	Ledger vibedb.DB
}

var (
	ErrNotReady   = errors.New("no standby staged at this position")
	ErrSuperseded = errors.New("another standby owns the handoff")
)

func (h Handoff) ticket(p Position) (string, error) {
	if h.Ledger == nil || h.Name == "" {
		return "", errors.New("expected a named handoff and ledger")
	}
	if v, err := ParsePosition(p.String()); err != nil || v != p {
		return "", errWAL
	}
	return fmt.Sprintf("%x", sha256.Sum256([]byte(h.Name+"\x00"+p.String()))), nil
}

func (h Handoff) state(ctx context.Context, ticket string) (string, error) {
	rows, err := h.Ledger.Query(ctx, "SELECT holder FROM vibedb_handoffs WHERE ticket = ?", ticket)
	if err != nil {
		return "", err
	}
	if !rows.Next() {
		return "", rows.Close()
	}
	value, ok := rows.Cell(0).Text()
	if !ok || value == "" {
		return "", errors.Join(rows.Close(), errors.New("invalid handoff state"))
	}
	return strings.Clone(value), rows.Close()
}

// Release checks for a verified candidate, fences and closes the source
// session, then lets the waiting candidates elect exactly one writer.
func (h Handoff) Release(ctx context.Context, c *Cursor) error {
	c.step.Lock()
	defer c.step.Unlock()
	if c.local == nil || c.unlock == nil || c.fault != nil {
		return errors.New("expected a live publisher")
	}
	ticket, err := h.ticket(c.log.pos)
	if err != nil {
		return err
	}
	state, err := h.state(ctx, ticket)
	if err != nil {
		return err
	}
	if state != "ready" {
		return ErrNotReady
	}
	if err = c.tail.Fence(ctx, c.local, ticket); err != nil {
		return err
	}
	c.fault = os.ErrClosed
	c.publish(true)
	return h.release(ctx, ticket)
}

// Resume finishes a release interrupted between the disk fence and ledger
// acknowledgement. It requires the original source catalog, never a timeout.
func (h Handoff) Resume(ctx context.Context, path string, p Position) error {
	ticket, err := h.ticket(p)
	if err != nil {
		return err
	}
	got, err := driver.HandoffTicket(path)
	if err != nil {
		return err
	}
	if got != ticket {
		return errors.New("handoff fence mismatch")
	}
	return h.release(ctx, ticket)
}

func (h Handoff) release(ctx context.Context, ticket string) error {
	_, err := h.Ledger.Exec(ctx, "UPDATE vibedb_handoffs SET holder = 'released' WHERE ticket = ? AND holder = 'ready'", ticket)
	state, e := h.state(ctx, ticket)
	if e == nil && (state == "released" || validSnapshotID(state)) {
		return nil
	}
	return errors.Join(err, e, ErrNotReady)
}

// Promote restores a private candidate while the publisher remains online.
// It waits for Release, then competes to publish dst. Retry with the same
// paths after interruption. Only the winner may resume after election.
func (h Handoff) Promote(ctx context.Context, root string, p Position, dst string) error {
	ticket, err := h.ticket(p)
	if err != nil {
		return err
	}
	dst, err = filepath.Abs(dst)
	if err != nil {
		return err
	}
	// Bind a persisted claim to one destination, even when several
	// candidates use the same parent directory.
	work := filepath.Join(filepath.Dir(dst), fmt.Sprintf(".handoff-%x", sha256.Sum256([]byte(ticket+dst))))
	unlock, err := dbimage.LockRoot(work)
	if err != nil {
		return err
	}
	defer unlock()
	if err = dbimage.SyncDir(filepath.Dir(dst)); err != nil {
		return err
	}
	stage := filepath.Join(work, "candidate")
	marker := ".owner-" + ticket
	if _, e := os.Lstat(dst); e == nil {
		b, e := dbimage.ReadFile(filepath.Join(dst, marker), 64)
		if e != nil || !validSnapshotID(string(b)) {
			return os.ErrExist
		}
		state, e := h.state(ctx, ticket)
		if e != nil {
			return e
		}
		if state != string(b) {
			return ErrSuperseded
		}
		return dbimage.SyncDir(filepath.Dir(dst))
	} else if !errors.Is(e, os.ErrNotExist) {
		return e
	}
	if _, e := os.Lstat(stage); errors.Is(e, os.ErrNotExist) {
		if err = Restore(root, p.String(), stage); err != nil {
			return err
		}
	} else if e != nil {
		return e
	}
	path := filepath.Join(stage, marker)
	b, err := dbimage.ReadFile(path, 64)
	if errors.Is(err, os.ErrNotExist) {
		var nonce [32]byte
		rand.Read(nonce[:])
		b = fmt.Appendf(nil, "%x", nonce)
		err = dbimage.Replace(path, b)
	}
	if err != nil || !validSnapshotID(string(b)) {
		return errors.Join(err, errWAL)
	}
	owner := string(b)
	delay := time.Millisecond
	for {
		err = h.TryClaim(ctx, p, owner)
		if err == nil {
			break
		}
		if errors.Is(err, ErrSuperseded) {
			return errors.Join(err, os.RemoveAll(stage))
		}
		if err != ErrNotReady {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
		delay = min(delay*2, 100*time.Millisecond)
	}
	if err = os.Rename(stage, dst); err != nil {
		return err
	}
	return errors.Join(dbimage.SyncDir(filepath.Dir(dst)), dbimage.SyncDir(work))
}

// TryClaim registers a fully verified, non-serving candidate. Its owner
// must be a random, durable 32-byte hex ID unique to that candidate.
// Retry ErrNotReady with the same ID. Only a successful claim permits
// serving writes. A partition or an ambiguous write never grants ownership.
func (h Handoff) TryClaim(ctx context.Context, p Position, owner string) error {
	if !validSnapshotID(owner) {
		return errors.New("invalid candidate ID")
	}
	ticket, err := h.ticket(p)
	if err != nil {
		return err
	}
	state, err := h.state(ctx, ticket)
	if err != nil {
		return err
	}
	if state == "" {
		_, insertErr := h.Ledger.Exec(ctx, "INSERT INTO vibedb_handoffs (ticket,holder) VALUES (?, 'ready')", ticket)
		state, err = h.state(ctx, ticket)
		if err != nil || state == "" {
			return errors.Join(err, insertErr, ErrNotReady)
		}
	}
	if state == "ready" {
		return ErrNotReady
	}
	if state == "released" {
		_, claimErr := h.Ledger.Exec(ctx, "UPDATE vibedb_handoffs SET holder = ? WHERE ticket = ? AND holder = 'released'", owner, ticket)
		state, err = h.state(ctx, ticket)
		if err != nil || state == "released" {
			return errors.Join(err, claimErr, ErrNotReady)
		}
	}
	if state != owner {
		if !validSnapshotID(state) {
			return ErrNotReady
		}
		return ErrSuperseded
	}
	return nil
}

// Cutover runs on the publisher instead of Follow. It keeps capturing writes
// until an independent candidate reports readiness. drain is called once to
// stop admission and close other source sessions. Any writes that raced the
// drain must reach a verified candidate before the source can retire.
func (h Handoff) Cutover(ctx context.Context, pub *Cursor, idle time.Duration, drain func(context.Context) error) error {
	if pub.local == nil || idle <= 0 {
		return errors.New("expected local publisher and positive poll interval")
	}
	// Keep each advertised cut stable until a candidate proves it has
	// finished seeding. If writes raced the seed, catch up while the
	// source is still serving, before asking the application to drain.
	retried := false
	tick := time.NewTicker(idle)
	defer tick.Stop()
	if _, e := pub.advance(ctx, false, true); e != nil {
		return e
	}
	for {
		ticket, err := h.ticket(pub.Position())
		if err != nil {
			return err
		}
		for {
			state, e := h.state(ctx, ticket)
			if e != nil {
				return e
			}
			if state == "ready" {
				break
			}
			if state != "" {
				return ErrSuperseded
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-tick.C:
			}
		}
		changed, e := pub.advance(ctx, false, true)
		if e != nil {
			return e
		}
		// Under continuous load, give the candidate one catch-up pass
		// before requesting a drain. Otherwise an uninterrupted stream
		// could prevent a planned transfer from ever making progress.
		if changed && (!retried || drain == nil) {
			retried = true
			continue
		}
		if drain != nil {
			if err = drain(ctx); err != nil {
				return err
			}
			drain = nil
		}
		if changed {
			continue
		}
		e = h.Release(ctx, pub)
		if !errors.Is(e, storeio.ErrJournalGap) {
			return e
		}
		if _, e = pub.advance(ctx, false, true); e != nil {
			return e
		}
	}
}
