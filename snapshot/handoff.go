package snapshot

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/thesyncim/vibedb"
	"github.com/thesyncim/vibedb/internal/dbimage"
	"github.com/thesyncim/vibejson/x/byteview"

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

func (h Handoff) ticket(p Position) (string, error) { return h.encodeTicket(p, nil) }

func (h Handoff) encodeTicket(p Position, r *claimRegistration) (string, error) {
	if h.Ledger == nil || h.Name == "" {
		return "", errors.New("expected a named handoff and ledger")
	}
	if !validSnapshotID(p.Base) || p.End < 0 {
		return "", errWAL
	}
	var buf [positionSize]byte
	if p.End == 0 {
		hex.Encode(buf[:64], p.Digest[:])
		if string(buf[:64]) != p.Base {
			return "", errWAL
		}
	}
	// Preserve the on-disk ticket exactly, without formatting the same
	// position three times or constructing an unbounded name+position.
	var keyStack [256]byte
	keyBuf := append(keyStack[:0], h.Name...)
	keyBuf = append(keyBuf, 0)
	keyBuf = p.appendTo(keyBuf)
	sum := sha256.Sum256(keyBuf)
	if r != nil {
		hex.Encode(r.ticketBuf[:], sum[:])
		return byteview.String(r.ticketBuf[:]), nil
	}
	hex.Encode(buf[:64], sum[:])
	return string(buf[:64]), nil
}

// Keep the argument and destination alive across repeated reads of the
// same ticket. Cursor cells are borrowed until Close.
type handoffRead struct {
	args [1]any
	rows vibedb.Cursor
}

func (h Handoff) state(ctx context.Context, ticket string) (string, error) {
	r := handoffRead{args: [1]any{ticket}}
	return r.read(ctx, h.Ledger)
}

func (r *handoffRead) read(ctx context.Context, ledger vibedb.DB) (string, error) {
	return r.readMatching(ctx, ledger, "")
}

// Reuse an owned string only after comparing the complete borrowed cell.
func (r *handoffRead) readMatching(ctx context.Context, ledger vibedb.DB, expected string) (string, error) {
	if err := ledger.QueryInto(ctx, "SELECT holder FROM vibedb_handoffs WHERE ticket = ?", r.args[:], &r.rows); err != nil {
		return "", err
	}
	if !r.rows.Next() {
		return "", r.rows.Close()
	}
	value, ok := r.rows.Cell(0).Text()
	if !ok || value == "" {
		return "", errors.Join(r.rows.Close(), errors.New("invalid handoff state"))
	}
	if value == expected {
		return expected, r.rows.Close()
	}
	switch value {
	case "ready":
		return "ready", r.rows.Close()
	case "fenced":
		return "fenced", r.rows.Close()
	case "released":
		return "released", r.rows.Close()
	default:
		return strings.Clone(value), r.rows.Close()
	}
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
	result, err := h.Ledger.Exec(ctx, "UPDATE vibedb_handoffs SET holder = 'released' WHERE ticket = ? AND holder = 'ready'", ticket)
	if err == nil && result.RowsAffected == 1 {
		return nil
	}
	// An ambiguous reply or a concurrent release needs a linearizable read.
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
	digest := sha256.New()
	_, _ = io.WriteString(digest, ticket)
	_, _ = io.WriteString(digest, dst)
	var sum [32]byte
	var nameBuf [len(".handoff-") + 64]byte
	name := append(nameBuf[:0], ".handoff-"...)
	name = hex.AppendEncode(name, digest.Sum(sum[:0]))
	work := filepath.Join(filepath.Dir(dst), string(name))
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
	var poll ClaimPoll
	var timer *time.Timer
	for {
		err = poll.TryClaim(ctx, h, p, owner)
		if err == nil {
			break
		}
		if errors.Is(err, ErrSuperseded) {
			return errors.Join(err, os.RemoveAll(stage))
		}
		if err != ErrNotReady {
			return err
		}
		if timer == nil {
			timer = time.NewTimer(delay)
			defer timer.Stop()
		} else {
			timer.Reset(delay)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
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
	var poll ClaimPoll
	return poll.TryClaim(ctx, h, p, owner)
}

// ClaimPoll reuses one candidate's SQL cursor and ticket encoding across
// polls. It never caches a decision. A new session after a disconnect must
// address the same linearizable ledger. Use from one goroutine at a time.
type ClaimPoll struct {
	// RecordPosition publishes this candidate's quorum-verified cut before
	// advertising readiness. Only use with a unique, durable RF3 owner.
	RecordPosition bool
	// RetireReady removes the prior ready ticket when this RF3 candidate
	// verifies a newer cut from the same monotonic publisher. Enable only
	// with RecordPosition and a publisher that cannot return to an older cut.
	RetireReady   bool
	recordedOwner string
	registration  *claimRegistration
	lookup        *claimLookup
	name          string
	pos           Position
	ticket        string
	read          handoffRead
}

// TryClaim performs the same conditional handoff as Handoff.TryClaim.
func (poll *ClaimPoll) TryClaim(ctx context.Context, h Handoff, p Position, owner string) error {
	if !validSnapshotID(owner) {
		return errors.New("invalid candidate ID")
	}
	if r := poll.registration; r != nil && (r.db != h.Ledger || !poll.RecordPosition) {
		// The old connection may have failed. Never reuse its handles.
		_ = poll.Close()
	}
	if poll.name != h.Name || poll.pos != p || poll.ticket == "" || h.Ledger == nil {
		poll.ticket = ""
		ticket, err := h.encodeTicket(p, poll.registration)
		if err != nil {
			return err
		}
		poll.name, poll.pos, poll.ticket = h.Name, p, ticket
		poll.recordedOwner = ""
		if poll.registration != nil {
			poll.read.args[0] = &poll.ticket
		} else {
			poll.read.args[0] = ticket
		}
	}
	ticket := poll.ticket
	if poll.RecordPosition && (poll.registration == nil || poll.recordedOwner != owner) {
		if err := poll.register(ctx, h, owner, p); err != nil {
			return err
		}
		poll.recordedOwner = owner
	}
	state, err := poll.read.read(ctx, h.Ledger)
	if err != nil {
		return err
	}
	if state == "" {
		result, insertErr := poll.insertReady(ctx, h, ticket)
		if insertErr == nil && result.RowsAffected == 1 {
			return ErrNotReady
		}
		state, err = poll.read.read(ctx, h.Ledger)
		if err != nil || state == "" {
			return errors.Join(err, insertErr, ErrNotReady)
		}
	}
	if state == "ready" {
		return ErrNotReady
	}
	if state == "released" || state == "fenced" {
		return h.claimReleased(ctx, &poll.read, ticket, state, owner)
	}
	return checkClaimHolder(state, owner)
}

// Both paths use the same conditional ownership transition. A lost
// acknowledgement always requires another authoritative read.
func (h Handoff) claimReleased(ctx context.Context, read *handoffRead, ticket, state, owner string) error {
	result, claimErr := h.Ledger.Exec(ctx, "UPDATE vibedb_handoffs SET holder = ? WHERE ticket = ? AND holder = ?", owner, ticket, state)
	if claimErr == nil && result.RowsAffected == 1 {
		return nil
	}
	state, err := read.read(ctx, h.Ledger)
	if err != nil || state == "released" || state == "fenced" {
		return errors.Join(err, claimErr, ErrNotReady)
	}
	return checkClaimHolder(state, owner)
}

func checkClaimHolder(state, owner string) error {
	if state != owner {
		if !validSnapshotID(state) {
			return ErrNotReady
		}
		return ErrSuperseded
	}
	return nil
}

func (h Handoff) pollState(ctx context.Context, ticket string, idle time.Duration, check func(state string) (done bool, err error), wrapReadErr error) error {
	timer := time.NewTicker(idle)
	defer timer.Stop()
	r := handoffRead{args: [1]any{ticket}}
	for {
		state, err := r.read(ctx, h.Ledger)
		if err != nil {
			return errors.Join(wrapReadErr, err)
		}
		if done, err := check(state); done || err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
		}
	}
}

// Cutover keeps the original connections open during catch-up. Once a
// candidate has verified the seed and caught up, fence the remaining writes
// and publish their exact final position. The handler must remain available
// until the candidate acknowledges that position. No session drain is needed.
func (h Handoff) Cutover(ctx context.Context, pub *Cursor, idle time.Duration) error {
	if pub.local == nil || idle <= 0 {
		return errors.New("expected local publisher and positive poll interval")
	}
	wait := func(ticket string) error {
		return h.pollState(ctx, ticket, idle, func(state string) (bool, error) {
			if state == "ready" {
				return true, nil
			}
			if state != "" {
				return false, ErrSuperseded
			}
			return false, nil
		}, nil)
	}
retry:
	// Bound catch-up under sustained row traffic. The second pass covers
	// changes made while the three voters were provisioned.
	for i := 0; i < 2; i++ {
		changed, e := pub.advance(ctx, false, captureHandoff)
		if e != nil {
			return e
		}
		if i != 0 && !changed {
			break
		}
		ticket, e := h.ticket(pub.Position())
		if e != nil {
			return e
		}
		if e = wait(ticket); e != nil {
			return e
		}
	}
	pub.step.Lock()
	if pub.unlock == nil || pub.fault != nil {
		pub.step.Unlock()
		return os.ErrClosed
	}
	var ticket string
	previous := pub.log.pos
	err := pub.tail.Seal(ctx, pub.local, func(delta []byte) (string, error) {
		if len(delta) != 0 || pub.log.staging() {
			if e := pub.log.appendRecord("", 0, delta); e != nil {
				return "", e
			}
			// The journal suffix is durable and immutable under the source
			// writer gates. Let mirrors fetch it while the catalog fence
			// syncs. Publication conveys no ownership. Only a successful
			// Seal below may release this ticket on the independent ledger.
			pub.publish(false)
		}
		var e error
		ticket, e = h.ticket(pub.log.pos)
		return ticket, e
	})
	if err != nil && pub.log.staging() {
		err = pub.log.abortGroup(err)
	}
	// The physical image can change between the last ready signal and
	// acquiring the writer gates. Retry only before persist ran. A failed
	// fence, even an ambiguous one, must never be retried this way.
	if err == driver.ErrColumnarImageChanged {
		pub.step.Unlock()
		goto retry
	}
	if err == nil {
		pub.fault = os.ErrClosed
		pub.publish(false)
	} else {
		pub.fault = err
	}
	changed := previous != pub.log.pos
	pub.step.Unlock()
	if err != nil {
		return err
	}
	if !changed {
		// The last live pass already observed a ready candidate.
		return h.release(ctx, ticket)
	}
	return h.releaseSuffix(ctx, ticket, idle)
}

// The source fence is already durable. Overlap recording it with the
// candidate's final journal download and quorum commit. Only TryClaim with
// this exact verified position can consume the fence. Unlike "released",
// "fenced" alone is not evidence that the publisher may stop serving.
// Resume therefore returns ErrNotReady until a candidate has won the CAS.
func (h Handoff) releaseSuffix(ctx context.Context, ticket string, idle time.Duration) error {
	_, insertErr := h.Ledger.Exec(ctx, "INSERT INTO vibedb_handoffs (ticket,holder) VALUES (?, 'fenced')", ticket)
	return h.pollState(ctx, ticket, idle, func(state string) (bool, error) {
		switch {
		case state == "ready":
			// A fast candidate registered before the insert.
			return true, h.release(ctx, ticket)
		case state == "released" || validSnapshotID(state):
			return true, nil
		case state != "fenced":
			return false, errors.Join(insertErr, ErrNotReady)
		}
		return false, nil
	}, insertErr)
}

// OpenFencedCursor serves the last synced journal after a publisher exit.
// It cannot capture new writes. The original source catalog must authenticate
// the exact end of this repository, including any final cutover suffix.
func (h Handoff) OpenFencedCursor(path, root string) (*Cursor, error) {
	proof, err := driver.HandoffTicket(path)
	if err != nil {
		return nil, err
	}
	abs, err := filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	unlock, err := dbimage.LockRoot(abs)
	if err != nil {
		return nil, err
	}
	c := &Cursor{root: abs, unlock: unlock, fault: os.ErrClosed}
	defer func() {
		if err != nil {
			c.Close()
		}
	}()
	raw, err := dbimage.ReadFile(filepath.Join(abs, "CURRENT"), 64)
	if err != nil {
		return nil, err
	}
	id := string(raw)
	if !validSnapshotID(id) {
		err = errWAL
		return nil, err
	}
	c.log.pos, err = ParsePosition(id)
	if err != nil {
		return nil, err
	}
	f, err := openSnapshotObject(filepath.Join(abs, id+".wal"))
	if err != nil {
		return nil, err
	}
	defer f.Close()
	for {
		err = c.log.readFrame(f, walVerify)
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		c.log.advance()
	}
	ticket, err := h.ticket(c.log.pos)
	if err != nil || ticket != proof {
		err = errors.Join(err, errors.New("handoff fence mismatch"))
		return nil, err
	}
	c.log.buf = nil
	c.publish(false)
	return c, nil
}
