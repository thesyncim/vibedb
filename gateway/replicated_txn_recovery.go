package gateway

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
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
	for group := range index.routes {
		state.groups = append(state.groups, group)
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
		if err := s.resolveTargetByID(ctx, group, id, record.CommitTS, commit); err != nil {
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
	records := s.txnRecords.Load()
	if records == nil || owner == (distributedtxn.ID{}) || records.ownsLive(owner) {
		return
	}
	now := s.nowNano()
	if !s.ownerBackoff.due(owner, now) {
		return
	}
	snap := s.catalog.Current()
	if snap == nil {
		return
	}
	target, found, err := s.readTargetRecovery(ctx, snap, group, owner)
	if err != nil || !found {
		// Released between the refusal and this read: the retry finds the
		// key free.
		return
	}
	anchor, ok := s.catalogIndexFor(snap).groups[target.CoordinatorGroup]
	if !ok {
		s.ownerBackoff.wait(owner, now, now+int64(s.recoveryInterval))
		return
	}
	record, err := s.lookupTxnRecord(ctx, anchor, owner, 0, nil)
	if err != nil || !record.Found {
		s.ownerBackoff.wait(owner, now, now+int64(s.recoveryInterval))
		return
	}
	if record.Status == txnRecordPending && now < record.ExpiryWall {
		// The push would only meet the live lease.
		s.ownerBackoff.wait(owner, now, record.ExpiryWall)
		return
	}
	var (
		state  interactiveRecovery
		report InteractiveRecoveryReport
	)
	if err := s.settleRecord(ctx, &state, anchor, owner, len(record.Participants), record, &report); err != nil || report.Live != 0 {
		s.ownerBackoff.wait(owner, now, now+int64(s.recoveryInterval))
	}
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
	until   map[distributedtxn.ID]int64
	pruneAt int
}

// due reports whether owner's record may be read at now.
func (b *intentOwnerBackoff) due(owner distributedtxn.ID, now int64) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	until, ok := b.until[owner]
	if !ok {
		return true
	}
	if now < until {
		return false
	}
	delete(b.until, owner)
	return true
}

// wait defers owner's next record read from now until until.
func (b *intentOwnerBackoff) wait(owner distributedtxn.ID, now, until int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.until == nil {
		b.until = make(map[distributedtxn.ID]int64)
	}
	if len(b.until) >= b.pruneAt {
		for id, at := range b.until {
			if at <= now {
				delete(b.until, id)
			}
		}
		b.pruneAt = max(2*len(b.until), 64)
	}
	b.until[owner] = until
}
