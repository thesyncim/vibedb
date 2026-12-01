package gateway

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/requestledger"
)

// DefaultInteractiveCommitLanes is the number of request-ledger issuer lanes
// one gateway process commits interactive transactions on. A lane is held
// only across one ledger Create (and, every DefaultInteractiveLaneReclaimEvery
// admissions, one reclamation pass), so this bounds concurrent admissions,
// not concurrent transactions.
const DefaultInteractiveCommitLanes = 8

const (
	interactiveLaneRequestDomain = "vibedb/interactive-commit/request-id/1\x00"
	// interactiveCommitBeginAttempts bounds how often COMMIT retries an
	// ambiguous ledger Create under the same request key before it reports an
	// unknown outcome.
	interactiveCommitBeginAttempts = 4
	interactiveCommitBeginBackoff  = 25 * time.Millisecond
	// interactiveCommitSequenceAttempts bounds how often one COMMIT moves to
	// the lane's next sequence after the ledger definitely refused its Create
	// because that sequence was no longer the lane's next one.
	interactiveCommitSequenceAttempts = 3
	// DefaultInteractiveLaneReclaimEvery is how many admissions a lane
	// accumulates before it returns their ledger residue to its high-water
	// row.
	DefaultInteractiveLaneReclaimEvery = 16
	// interactiveLaneReclaimBudget bounds one reclamation pass, in ledger
	// steps, and interactiveLaneReclaimTimeout its duration.
	interactiveLaneReclaimBudget  = 4 * DefaultInteractiveLaneReclaimEvery
	interactiveLaneReclaimTimeout = 10 * time.Second
	// interactiveCommitAckTimeout bounds the ACK after a COMMIT's terminal.
	interactiveCommitAckTimeout = 2 * time.Second
	// DefaultInteractiveLanePinnedTail bounds a lane's unreclaimed tail: the
	// sequences admitted past its high-water. Behind a request that never
	// finishes, every later admission leaves its 393-byte sequence row and
	// 706-byte ACK tombstone (its body is collected); at 1024 per lane the
	// eight lanes hold at most about 9 MiB, a sixth of the development
	// ledger range's 56 MiB ordinary budget. A lane past the bound admits
	// nothing new until its pin clears; COMMITs use the other lanes.
	DefaultInteractiveLanePinnedTail = 1024
)

// ErrInteractiveLanesPinned refuses a COMMIT when every issuer lane is
// pinned behind a request that has not reached its terminal and has reached
// its unreclaimed-tail bound. Nothing was admitted. PostgreSQL clients see
// SQLSTATE 53000 (insufficient_resources).
var ErrInteractiveLanesPinned error = &durableSQLStateError{
	message: "gateway: every interactive commit lane is pinned behind an unfinished request; nothing was written",
	state:   "53000",
}

// InteractiveCommitLaneIdentity is one opened request-ledger issuer lane and
// the secret its request IDs are derived from. The identity and the secret
// are persisted by the gateway, so a restarted process reopens the same lane
// and can name every request it ever admitted on it.
type InteractiveCommitLaneIdentity struct {
	Scope         requestledger.ScopeKind
	TenantDigest  requestledger.Digest
	Principal     requestledger.PrincipalID
	IssuerEpoch   uint64
	IssuerLane    requestledger.IssuerLane
	RequestSecret [32]byte
}

// InteractiveCommitLaneOpener opens the issuer lane of one pool slot. It must
// be idempotent per slot: every call for a slot opens the same persisted
// installation, so a failed or repeated open never creates a new lane.
type InteractiveCommitLaneOpener func(ctx context.Context, slot int) (InteractiveCommitLaneIdentity, error)

// interactiveCommitLane is one pool slot. Its next sequence is read from the
// lane's high-water row when the lane is opened and whenever an ambiguous
// Create leaves it unknown; it is never guessed.
type interactiveCommitLane struct {
	slot     int
	opened   bool
	identity InteractiveCommitLaneIdentity
	next     uint64
	known    bool
	// sinceReclaim counts admissions since the lane's last reclamation pass
	// that made progress.
	sinceReclaim uint64
	// tail is the lane's unreclaimed tail as of its last pass, plus its
	// admissions since; pinned is set while a pass found the high-water
	// held by an unfinished request and the tail at its bound.
	tail   uint64
	pinned bool
	// beyond is where the next reclamation pass behind a pinned high-water
	// continues its walk past the pin.
	beyond uint64
}

// keyFor is the lane's request key of sequence. Its request ID is a keyed
// hash of the sequence, so the issuer can rebuild the key of any sequence it
// admitted, after a restart included, to reclaim it.
func (lane *interactiveCommitLane) keyFor(sequence uint64) requestledger.RequestKey {
	return lane.identity.Key(sequence)
}

// Key is the lane's request key of sequence: its request ID is a keyed hash
// of the sequence under the lane's secret.
func (identity InteractiveCommitLaneIdentity) Key(sequence uint64) requestledger.RequestKey {
	key := requestledger.RequestKey{
		Scope: identity.Scope, Principal: identity.Principal,
		TenantDigest: identity.TenantDigest, IssuerEpoch: identity.IssuerEpoch,
		IssuerSequence: sequence, IssuerLane: identity.IssuerLane,
	}
	mac := hmac.New(sha256.New, identity.RequestSecret[:])
	_, _ = mac.Write([]byte(interactiveLaneRequestDomain))
	var scratch [8]byte
	binary.LittleEndian.PutUint64(scratch[:], sequence)
	_, _ = mac.Write(scratch[:])
	var sum [sha256.Size]byte
	copy(key.Request[:], mac.Sum(sum[:0]))
	if key.Request == (requestledger.RequestID{}) {
		key.Request[0] = 1
	}
	return key
}

// interactiveCommitLanes is the fixed pool of lane slots. A slot is idle or
// held by exactly one COMMIT or reclamation pass.
type interactiveCommitLanes struct {
	open         InteractiveCommitLaneOpener
	idle         chan *interactiveCommitLane
	reclaimEvery uint64
	pinnedTail   uint64
	background   sync.WaitGroup
	logf         func(string, ...any)
	// pinnedCount and unreclaimed mirror the lanes' state for observers.
	pinnedCount atomic.Int64
	unreclaimed []atomic.Uint64
}

func newInteractiveCommitLanes(count int, open InteractiveCommitLaneOpener, reclaimEvery int) *interactiveCommitLanes {
	if reclaimEvery <= 0 || reclaimEvery > DefaultInteractiveLaneReclaimEvery {
		reclaimEvery = DefaultInteractiveLaneReclaimEvery
	}
	lanes := &interactiveCommitLanes{
		open: open, idle: make(chan *interactiveCommitLane, count), reclaimEvery: uint64(reclaimEvery),
		pinnedTail: DefaultInteractiveLanePinnedTail, unreclaimed: make([]atomic.Uint64, count),
	}
	for slot := range count {
		lanes.idle <- &interactiveCommitLane{slot: slot}
	}
	return lanes
}

func (lanes *interactiveCommitLanes) acquire(ctx context.Context) (*interactiveCommitLane, error) {
	select {
	case lane := <-lanes.idle:
		return lane, nil
	case <-ctx.Done():
		return nil, context.Cause(ctx)
	}
}

func (lanes *interactiveCommitLanes) release(lane *interactiveCommitLane) {
	lanes.idle <- lane
}

// errInteractiveLaneUnavailable wraps a failure to open a lane or read its
// status. No Create was issued.
var errInteractiveLaneUnavailable = errors.New("gateway: interactive commit issuer lane unavailable")

// ErrInteractiveLaneUnusable refuses a COMMIT whose issuer lane can never
// admit it: the lane store returned an invalid identity, or the lane spent
// its sequence space. Nothing was written, and retrying cannot succeed, so
// it is not a serialization failure: PostgreSQL clients see SQLSTATE XX000
// (internal_error).
var ErrInteractiveLaneUnusable error = &durableSQLStateError{
	message: "gateway: the interactive commit issuer lane cannot admit requests; nothing was written",
	state:   "XX000",
}

// prepareLane opens lane's slot if it is not open yet and reads its next
// sequence from the ledger if it is not known.
func (c *InteractiveCommitter) prepareLane(ctx context.Context, lane *interactiveCommitLane) error {
	if !lane.opened {
		identity, err := c.lanes.open(ctx, lane.slot)
		if err != nil {
			return errors.Join(errInteractiveLaneUnavailable, err)
		}
		lane.identity, lane.opened, lane.known = identity, true, false
		if !lane.keyFor(1).Valid() || identity.IssuerEpoch == 0 {
			lane.opened = false
			return fmt.Errorf("%w: invalid lane identity", ErrInteractiveLaneUnusable)
		}
	}
	if lane.known {
		return nil
	}
	status, err := c.executor.requests.IssuerLaneStatus(ctx, lane.keyFor(1))
	if err != nil {
		return errors.Join(errInteractiveLaneUnavailable, err)
	}
	if status.AdmittedSequence == ^uint64(0) {
		return fmt.Errorf("%w: lane sequence exhausted", ErrInteractiveLaneUnusable)
	}
	lane.next, lane.known = status.AdmittedSequence+1, true
	lane.sinceReclaim = status.AdmittedSequence - status.HighwaterSequence
	c.lanes.setTail(lane, lane.sinceReclaim)
	return nil
}

func (lanes *interactiveCommitLanes) setTail(lane *interactiveCommitLane, tail uint64) {
	lane.tail = tail
	lanes.unreclaimed[lane.slot].Store(tail)
}

func (lanes *interactiveCommitLanes) setPinned(lane *interactiveCommitLane, pinned bool) {
	if lane.pinned != pinned {
		lane.pinned = pinned
		if pinned {
			lanes.pinnedCount.Add(1)
		} else {
			lanes.pinnedCount.Add(-1)
		}
	}
}

// InteractiveLaneStats is the issuer lanes' reclamation state.
type InteractiveLaneStats struct {
	// Pinned counts lanes that admit nothing new because their high-water
	// is held by an unfinished request and their tail reached its bound.
	Pinned int
	// Unreclaimed counts sequences admitted past the lanes' high-water rows.
	Unreclaimed uint64
}

// LaneStats reports the lanes' reclamation state.
func (c *InteractiveCommitter) LaneStats() InteractiveLaneStats {
	if c == nil || c.lanes == nil {
		return InteractiveLaneStats{}
	}
	stats := InteractiveLaneStats{Pinned: int(c.lanes.pinnedCount.Load())}
	for slot := range c.lanes.unreclaimed {
		stats.Unreclaimed += c.lanes.unreclaimed[slot].Load()
	}
	return stats
}

// acquireUnpinned takes a lane that may admit a new sequence. A pinned lane
// met on the way gets a background reclamation pass (which may clear its
// pin) and is passed over; the COMMIT is refused only once every distinct
// lane was found pinned. A lane held by another COMMIT is waited for, not
// counted.
func (c *InteractiveCommitter) acquireUnpinned(ctx context.Context) (*interactiveCommitLane, error) {
	pinned := make([]bool, cap(c.lanes.idle))
	for seen := 0; seen < len(pinned); {
		lane, err := c.lanes.acquire(ctx)
		if err != nil {
			return nil, err
		}
		if c.laneAdmits(lane) {
			return lane, nil
		}
		if pinned[lane.slot] {
			// Already passed over, with its one reclamation pass started:
			// give it back and wait for a held lane rather than spinning
			// passes over it.
			c.lanes.release(lane)
			timer := time.NewTimer(interactiveCommitBeginBackoff)
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil, context.Cause(ctx)
			case <-timer.C:
			}
			continue
		}
		pinned[lane.slot] = true
		seen++
		c.reclaimInBackground(lane)
	}
	return nil, ErrInteractiveLanesPinned
}

// laneAdmits reports whether lane, which the caller holds, may admit a new
// sequence: it is not pinned and its unreclaimed tail is under the bound.
func (c *InteractiveCommitter) laneAdmits(lane *interactiveCommitLane) bool {
	return !lane.pinned && lane.tail < c.lanes.pinnedTail
}

// releaseLane returns lane to the pool. When it has accumulated enough
// admissions, or reclaim is set (the ledger reported capacity pressure), it
// first runs one bounded reclamation pass in the background, holding the
// lane so no Create on it races the high-water advance.
func (c *InteractiveCommitter) releaseLane(lane *interactiveCommitLane, reclaim bool) {
	if !lane.opened || !lane.known || lane.sinceReclaim == 0 ||
		lane.sinceReclaim < c.lanes.reclaimEvery && !reclaim {
		c.lanes.release(lane)
		return
	}
	c.reclaimInBackground(lane)
}

// reclaimInBackground runs one bounded pass over lane, which the caller
// holds, and then returns it to the pool.
func (c *InteractiveCommitter) reclaimInBackground(lane *interactiveCommitLane) {
	if !lane.opened {
		c.lanes.release(lane)
		return
	}
	c.lanes.background.Add(1)
	go func() {
		defer c.lanes.background.Done()
		ctx, cancel := context.WithTimeout(context.Background(), interactiveLaneReclaimTimeout)
		defer cancel()
		_ = c.reclaimLane(ctx, lane)
		c.lanes.release(lane)
	}()
}

// reclaimLane runs one bounded reclamation pass over lane, which the caller
// holds.
func (c *InteractiveCommitter) reclaimLane(ctx context.Context, lane *interactiveCommitLane) error {
	if !lane.opened || c.executor == nil || c.executor.requests == nil {
		return nil
	}
	result, err := c.executor.requests.ReclaimIssuerLane(
		ctx, lane.keyFor, c.isLive, interactiveLaneReclaimBudget, lane.beyond,
	)
	lane.beyond = 0
	if result.Waiting {
		lane.beyond = result.BeyondNext
	}
	switch {
	case result.Advances > 0 || result.Acknowledged > 0:
		lane.sinceReclaim = 0
	case result.Waiting && c.isLive(result.Pin):
		// The pin is a COMMIT still running here; it acknowledges its own
		// terminal when it returns. Passes until then would re-read the same
		// pin, so the trigger waits for the next window.
		lane.sinceReclaim = 0
	default:
		// A pass that made no progress for another reason leaves the
		// trigger armed: the next release tries again rather than waiting a
		// full window.
	}
	if result.Status.Found {
		c.lanes.setTail(lane, result.Status.AdmittedSequence-result.Status.HighwaterSequence)
		if lane.known && result.Status.AdmittedSequence+1 != lane.next {
			lane.known = false
		}
	}
	pinned := result.Waiting && lane.tail >= c.lanes.pinnedTail
	if pinned && !lane.pinned && c.lanes.logf != nil {
		c.lanes.logf("interactive commit lane %d pinned: request sequence %d has not reached its terminal; "+
			"%d sequences past the lane's high-water; new COMMITs use the other lanes",
			lane.slot, result.Pin.IssuerSequence, lane.tail)
	}
	c.lanes.setPinned(lane, pinned)
	return err
}

// isLive reports whether key's COMMIT is past admission and still running.
func (c *InteractiveCommitter) isLive(key requestledger.RequestKey) bool {
	_, ok := c.live.Load(key)
	return ok
}

// ReclaimLanes runs one reclamation pass over every lane this committer has
// opened, waiting for lanes held by in-flight COMMITs or background passes
// (a background pass holds its lane until it ends). It returns the first
// error; a lane whose next request is not yet terminal is not an error.
func (c *InteractiveCommitter) ReclaimLanes(ctx context.Context) error {
	if c == nil || c.lanes == nil {
		return nil
	}
	held := make([]*interactiveCommitLane, 0, cap(c.lanes.idle))
	defer func() {
		for _, lane := range held {
			c.lanes.release(lane)
		}
	}()
	var first error
	for range cap(c.lanes.idle) {
		lane, err := c.lanes.acquire(ctx)
		if err != nil {
			return err
		}
		held = append(held, lane)
		if err := c.reclaimLane(ctx, lane); err != nil && first == nil {
			first = err
		}
	}
	return first
}

// Close waits for background reclamation passes, then runs one bounded pass
// over every opened lane, so a quiet gateway leaves at most the requests
// still unfinished in the ledger. Call it after the last COMMIT returned.
func (c *InteractiveCommitter) Close() {
	if c == nil || c.lanes == nil {
		return
	}
	c.lanes.background.Wait()
	ctx, cancel := context.WithTimeout(context.Background(), interactiveLaneReclaimTimeout)
	defer cancel()
	_ = c.ReclaimLanes(ctx)
}
