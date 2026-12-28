package gateway

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/shardservice"
)

// DefaultInteractiveRecoveryInterval is the least time between two
// foreground recovery passes that intent conflicts trigger on one gateway.
const DefaultInteractiveRecoveryInterval = time.Second

// InteractiveRecoveryReport counts one recovery pass.
type InteractiveRecoveryReport struct {
	Groups    int
	Records   int
	Live      int
	Pushed    int
	Committed int
	Aborted   int
	Retired   int
}

// interactiveRecovery is the reusable state of recovery passes: buffers
// survive across pages, records, and passes.
type interactiveRecovery struct {
	groups       []uint64
	participants []uint64
	ids          []distributedtxn.ID
	counts       []int
}

// RecoverInteractiveRecords settles every interactive transaction record in
// every replica group of the current catalog:
//   - Staging and still renewed by this gateway: skipped.
//   - Staging otherwise: push-aborted once its lease expired at the anchor
//     leader's clock; a live lease is skipped until a later pass.
//   - Committed or Aborted: every participant target is released at the
//     decision (resolveTargetByID), then the record retires.
//   - Retired: skipped.
//
// The record is the durable watermark. A pass that dies midway resumes
// from the record's state on the next pass, by this or another gateway; a
// target already released settles as an exact duplicate. One group's
// failure does not stop the others: the errors are joined.
func (s *ReplicatedShardParticipantStore) RecoverInteractiveRecords(ctx context.Context) (InteractiveRecoveryReport, error) {
	var state interactiveRecovery
	return s.recoverInteractiveRecords(ctx, &state)
}

func (s *ReplicatedShardParticipantStore) recoverInteractiveRecords(
	ctx context.Context,
	state *interactiveRecovery,
) (InteractiveRecoveryReport, error) {
	var report InteractiveRecoveryReport
	snap := s.catalog.Current()
	if snap == nil {
		return report, ErrNoCatalog
	}
	index := s.catalogIndexFor(snap)
	state.groups = state.groups[:0]
	for _, slot := range index.routes.slots {
		if slot.slot != 0 {
			state.groups = append(state.groups, slot.id)
		}
	}
	slices.Sort(state.groups)
	var joined error
	for _, group := range state.groups {
		if err := ctx.Err(); err != nil {
			return report, errors.Join(joined, err)
		}
		report.Groups++
		if err := s.recoverGroupRecords(ctx, state, group, &report); err != nil {
			joined = errors.Join(joined, err)
		}
	}
	return report, joined
}

// recoverGroupRecords follows one group's coordinator scan to its end. The
// IDs of a page are collected first and settled after, so no record
// command runs inside the scan callback.
func (s *ReplicatedShardParticipantStore) recoverGroupRecords(
	ctx context.Context,
	state *interactiveRecovery,
	group uint64,
	report *InteractiveRecoveryReport,
) error {
	var (
		cursor distributedtxn.ID
		joined error
	)
	for complete := false; !complete; {
		state.ids, state.counts = state.ids[:0], state.counts[:0]
		next, done, err := s.scanTxnRecords(ctx, group, cursor, func(record replicatedstate.TransactionRecoveryRecord) error {
			if distributedtxn.CoordinatorState(record.State) == distributedtxn.CoordinatorRetired {
				return nil
			}
			state.ids = append(state.ids, record.ID)
			state.counts = append(state.counts, int(record.PayloadCount))
			return nil
		})
		if err != nil {
			return errors.Join(joined, err)
		}
		for i, id := range state.ids {
			report.Records++
			if err := s.recoverRecord(ctx, state, group, id, state.counts[i], report); err != nil {
				joined = errors.Join(joined, err)
			}
		}
		cursor, complete = next, done
	}
	return joined
}

// recoverRecord settles one interactive record of anchor group anchor.
func (s *ReplicatedShardParticipantStore) recoverRecord(
	ctx context.Context,
	state *interactiveRecovery,
	anchor uint64,
	id distributedtxn.ID,
	participants int,
	report *InteractiveRecoveryReport,
) error {
	records := s.txnRecords.Load()
	if records != nil && records.ownsLive(id) {
		return nil
	}
	record, err := s.lookupTxnRecord(ctx, anchor, id, participants, state.participants)
	if err != nil || !record.Found {
		return err
	}
	return s.settleRecord(ctx, state, anchor, id, participants, record, report)
}

// settleRecord settles one interactive record of anchor group anchor from
// its read state record (recoverRecord).
func (s *ReplicatedShardParticipantStore) settleRecord(
	ctx context.Context,
	state *interactiveRecovery,
	anchor uint64,
	id distributedtxn.ID,
	participants int,
	record txnRecordState,
	report *InteractiveRecoveryReport,
) error {
	records := s.txnRecords.Load()
	state.participants = record.Participants[:0]
	if record.Status == txnRecordPending {
		aborted, live, err := s.pushAbortTxnRecord(ctx, anchor, id, record.Revision, participants)
		if err != nil {
			return err
		}
		if live {
			report.Live++
			return nil
		}
		if aborted {
			report.Pushed++
		}
		// Not aborted and not live: its owner decided it between the read
		// and the push. Settle it from a fresh read either way.
		if record, err = s.lookupTxnRecord(ctx, anchor, id, participants, state.participants); err != nil || !record.Found {
			return err
		}
		state.participants = record.Participants[:0]
	}
	switch record.Status {
	case txnRecordCommitted, txnRecordAborted:
	default:
		return nil
	}
	commit := record.Status == txnRecordCommitted
	var joined error
	for _, group := range record.Participants {
		if err := s.resolveTargetByID(ctx, group, id, record.CommitTS, commit, record.BeginWall); err != nil {
			joined = errors.Join(joined, err)
		}
	}
	if joined != nil {
		// The record stays decided: the next pass resumes from it.
		return joined
	}
	if commit {
		report.Committed++
	} else {
		report.Aborted++
	}
	if err := s.retireTxnRecord(ctx, anchor, id, record.Revision, participants, commit); err != nil {
		return err
	}
	report.Retired++
	if records != nil {
		records.forget(id)
	}
	return nil
}

// interactiveRecoveryGate rate-limits the foreground recovery passes that
// intent conflicts trigger: at most one pass per interval per gateway, run
// by the one request that wins the gate, never by a daemon.
type interactiveRecoveryGate struct {
	mu    sync.Mutex
	last  atomic.Int64
	state interactiveRecovery
}

// noteIntentConflict runs a recovery pass inline when a read or write met
// an active intent and no pass ran within the recovery interval. The
// intent may belong to a lost gateway's transaction; the pass pushes its
// record once the lease expired and releases its targets, so the caller's
// retry finds the key free. Requests that lose the gate return at once.
func (s *ReplicatedShardParticipantStore) noteIntentConflict(ctx context.Context) {
	if s.txnRecords.Load() == nil {
		return
	}
	gate := &s.recoveryGate
	now := s.nowNano()
	last := gate.last.Load()
	if last != 0 && now-last < int64(s.recoveryInterval) {
		return
	}
	if !gate.mu.TryLock() {
		return
	}
	defer gate.mu.Unlock()
	if !gate.last.CompareAndSwap(last, now) {
		return
	}
	_, _ = s.recoverInteractiveRecords(ctx, &gate.state)
}

// settleIntentOwner settles the one transaction whose intent refused a read
// or write on group, going straight to its record:
//   - The intent's target on group names the coordinator (anchor) group.
//   - The anchor's interactive record is settled as a recovery pass would
//     (settleRecord): pushed once its lease expired, its targets released
//     at the decision, then retired.
//
// A live record is not looked at again before its lease expiry, and a
// non-interactive owner (its request runner recovers it) not before the
// recovery interval passes. Errors are dropped: the caller reports the
// conflict either way, and its retry reaches this again.
func (s *ReplicatedShardParticipantStore) settleIntentOwner(ctx context.Context, group uint64, owner distributedtxn.ID) {
	_ = s.settleOwner(ctx, group, owner)
}

// ownerSettle is what settleOwner found: settled when it settled owner's
// record; otherwise retryAt (unix nanoseconds) is when a settle could next
// succeed, or zero when owner holds no target on the group.
type ownerSettle struct {
	settled bool
	retryAt int64
}

// settleOwner is settleIntentOwner reporting its outcome.
func (s *ReplicatedShardParticipantStore) settleOwner(ctx context.Context, group uint64, owner distributedtxn.ID) ownerSettle {
	records := s.txnRecords.Load()
	if records == nil || owner == (distributedtxn.ID{}) || records.ownsLive(owner) {
		return ownerSettle{}
	}
	now := s.nowNano()
	if ok, until := s.ownerBackoff.claim(owner, now, int64(s.recoveryInterval)); !ok {
		return ownerSettle{retryAt: until}
	}
	snap := s.catalog.Current()
	if snap == nil {
		return ownerSettle{}
	}
	target, found, err := s.readTargetRecovery(ctx, snap, group, owner)
	if err != nil || !found {
		// Released between the refusal and this read: the retry finds the
		// key free. A failed read holds the claim for the interval.
		if err == nil {
			s.ownerBackoff.release(owner)
			return ownerSettle{}
		}
		return ownerSettle{retryAt: now + int64(s.recoveryInterval)}
	}
	retry := now + int64(s.recoveryInterval)
	anchor, ok := s.catalogIndexFor(snap).groups.Get(target.CoordinatorGroup[:])
	if !ok {
		s.ownerBackoff.wait(owner, now, retry)
		return ownerSettle{retryAt: retry}
	}
	record, err := s.lookupTxnRecord(ctx, anchor, owner, 0, nil)
	if err != nil || !record.Found {
		s.ownerBackoff.wait(owner, now, retry)
		return ownerSettle{retryAt: retry}
	}
	if record.Status == txnRecordPending && now < record.ExpiryWall {
		// The push would only meet the live lease.
		s.ownerBackoff.wait(owner, now, record.ExpiryWall)
		return ownerSettle{retryAt: record.ExpiryWall}
	}
	var (
		state  interactiveRecovery
		report InteractiveRecoveryReport
	)
	if err := s.settleRecord(ctx, &state, anchor, owner, len(record.Participants), record, &report); err != nil || report.Live != 0 {
		// The claim's hold stands: retry after the interval.
		return ownerSettle{retryAt: retry}
	}
	s.ownerBackoff.release(owner)
	return ownerSettle{settled: true}
}

// SettleRowLockHolder settles holder, a row-lock holder another gateway
// owns that refused an acquire on groupID, through its replicated record:
// once the record's recovery lease runs out it is pushed and its targets
// released, then holder's row locks on groupID are released, since a
// settled transaction never uses them again. A holder with no target on
// the group (it only locked rows) is left to its lock lease, which the
// shard reaps inline. Implements distributedtxn.RowLockHolderSettler.
func (s *ReplicatedShardParticipantStore) SettleRowLockHolder(
	ctx context.Context,
	groupID uint64,
	holder distributedtxn.ID,
) (bool, time.Time) {
	out := s.settleOwner(ctx, groupID, holder)
	if !out.settled {
		if out.retryAt == 0 {
			return false, time.Time{}
		}
		return false, time.Unix(0, out.retryAt)
	}
	if err := s.releaseRowLockOwner(ctx, groupID, shardservice.RowLockOwnerID(holder)); err != nil {
		return false, time.Unix(0, s.nowNano()+int64(s.recoveryInterval))
	}
	return true, time.Time{}
}

// settleIntentConflict settles the owner a read refusal err names, or runs
// the rate-limited recovery pass when the refusal names none.
func (s *ReplicatedShardParticipantStore) settleIntentConflict(ctx context.Context, group uint64, err error) {
	if owner, ok := replicatedIntentOwner(err); ok {
		s.settleIntentOwner(ctx, group, owner)
		return
	}
	s.noteIntentConflict(ctx)
}

// intentOwnerBackoff holds, per intent owner, the earliest time a conflict
// should read that owner's record again. Entries past their time are
// pruned inline whenever the map doubles since the last prune, so the map
// holds at most about twice the owners still being waited on.
type intentOwnerBackoff struct {
	mu      sync.Mutex
	until   bytemap.Table[int64]
	pruneAt int
}

// claim reports whether this request may read owner's record at now. A
// claim holds the owner for one recovery interval, so of many requests
// blocked by one owner only one settles it at a time; wait replaces the
// hold with the owner's next useful time.
// A refused claim returns the time the current hold ends.
func (b *intentOwnerBackoff) claim(owner distributedtxn.ID, now, hold int64) (bool, int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if until, ok := b.until.Get(owner[:]); ok && now < until {
		return false, until
	}
	b.storeLocked(owner, now, now+hold)
	return true, 0
}

// release ends a claim early: owner may be read again at once.
func (b *intentOwnerBackoff) release(owner distributedtxn.ID) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.until.Delete(owner[:])
}

// wait defers owner's next record read from now until until.
func (b *intentOwnerBackoff) wait(owner distributedtxn.ID, now, until int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.storeLocked(owner, now, until)
}

func (b *intentOwnerBackoff) storeLocked(owner distributedtxn.ID, now, until int64) {
	if b.until.Len() >= b.pruneAt {
		var next bytemap.Table[int64]
		if b.until.Len() > 0 {
			next.Reserve(b.until.Len())
			b.until.Iterate(func(k []byte, at int64) bool {
				if at > now {
					next.Put(k, at)
				}
				return true
			})
		}
		b.until = next
		b.pruneAt = max(2*b.until.Len(), 64)
	}
	b.until.Put(owner[:], until)
}

// anchorTouch is one anchor group's share of the settling that rides on
// this gateway's own record traffic: at most one page of the group's
// coordinator records per recovery interval, from a cursor that walks the
// whole group across touches.
type anchorTouch struct {
	mu     sync.Mutex
	last   atomic.Int64
	cursor distributedtxn.ID
	ids    []distributedtxn.ID
	counts []int
	state  interactiveRecovery
}

type anchorTouchSlot struct {
	id    uint64
	touch *anchorTouch
}

type anchorTouchTable struct {
	slots []anchorTouchSlot
}

func (t *anchorTouchTable) lookup(anchor uint64) *anchorTouch {
	if t == nil || len(t.slots) == 0 {
		return nil
	}
	mask := uint64(len(t.slots) - 1)
	for at := participantHashU64(anchor) & mask; ; at = (at + 1) & mask {
		s := t.slots[at]
		if s.touch == nil {
			return nil
		}
		if s.id == anchor {
			return s.touch
		}
	}
}

func buildAnchorTouchTable(entries []anchorTouchSlot) *anchorTouchTable {
	size := 16
	for size < len(entries)*2 {
		size <<= 1
	}
	slots := make([]anchorTouchSlot, size)
	mask := uint64(size - 1)
	for _, e := range entries {
		at := participantHashU64(e.id) & mask
		for slots[at].touch != nil {
			at = (at + 1) & mask
		}
		slots[at] = e
	}
	return &anchorTouchTable{slots: slots}
}

// anchorTouches holds the touch state of every anchor group this gateway
// has retired a record on. Reads use an immutable RCU snapshot so steady-state
// record traffic takes no lock.
type anchorTouches struct {
	snap   atomic.Pointer[anchorTouchTable]
	mu     sync.Mutex
	groups []anchorTouchSlot
}

func (t *anchorTouches) group(anchor uint64) *anchorTouch {
	if snap := t.snap.Load(); snap != nil {
		if touch := snap.lookup(anchor); touch != nil {
			return touch
		}
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for i := range t.groups {
		if t.groups[i].id == anchor {
			return t.groups[i].touch
		}
	}
	touch := &anchorTouch{}
	t.groups = append(t.groups, anchorTouchSlot{id: anchor, touch: touch})
	t.snap.Store(buildAnchorTouchTable(t.groups))
	return touch
}

// settleOnAnchorTouch settles records a lost gateway left on anchor, riding
// on a record command this gateway just ran there. Without it such a
// record waits for a conflicting reader or a gateway start. Once per
// recovery interval per group, the request that wins the touch reads one
// page of the group's coordinator records and settles each record whose
// lease expired, or that is decided, exactly as a recovery pass would
// (settleRecord). Records still live, or owned live by this gateway, are
// left. Errors are dropped; the next touch resumes from the cursor.
func (s *ReplicatedShardParticipantStore) settleOnAnchorTouch(ctx context.Context, anchor uint64) {
	records := s.txnRecords.Load()
	if records == nil {
		return
	}
	touch := s.anchorTouches.group(anchor)
	now := s.nowNano()
	last := touch.last.Load()
	if last != 0 && now-last < int64(s.recoveryInterval) {
		return
	}
	if !touch.mu.TryLock() {
		return
	}
	defer touch.mu.Unlock()
	if !touch.last.CompareAndSwap(last, now) {
		return
	}
	touch.ids, touch.counts = touch.ids[:0], touch.counts[:0]
	next, done, err := s.scanTxnRecords(ctx, anchor, touch.cursor, func(record replicatedstate.TransactionRecoveryRecord) error {
		if distributedtxn.CoordinatorState(record.State) == distributedtxn.CoordinatorRetired ||
			records.ownsLive(record.ID) {
			return nil
		}
		if state, err := decodeTxnRecord(record, touch.state.participants[:0]); err == nil &&
			state.Status == txnRecordPending && now < state.ExpiryWall {
			return nil
		}
		touch.ids = append(touch.ids, record.ID)
		touch.counts = append(touch.counts, int(record.PayloadCount))
		return nil
	})
	if err != nil {
		return
	}
	if done {
		next = distributedtxn.ID{}
	}
	touch.cursor = next
	var report InteractiveRecoveryReport
	for i, id := range touch.ids {
		_ = s.recoverRecord(ctx, &touch.state, anchor, id, touch.counts[i], &report)
	}
}
