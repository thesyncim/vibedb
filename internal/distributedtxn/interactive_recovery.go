package distributedtxn

import (
	"cmp"
	"context"
	"errors"
	"slices"

	"github.com/thesyncim/vibedb/internal/hlc"
)

func compareDecisions(a, b DecisionRecord) int {
	return cmp.Compare(a.TxnID, b.TxnID)
}

// recoveryDecisions prefers the unresolved index when the store has one.
// Enumerating all decisions is only necessary for stores without that index.
func (c *InteractiveCoordinator) recoveryDecisions(ctx context.Context) ([]DecisionRecord, DecisionResolutionStore, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	switch store := c.cfg.Decisions.(type) {
	case DecisionResolutionStore:
		decisions, err := store.ListUnresolvedDecisions(ctx)
		return decisions, store, err
	case DecisionEnumerator:
		decisions, err := store.ListDecisions(ctx)
		return decisions, nil, err
	default:
		return nil, nil, nil
	}
}

// Recover scans all unresolved durable coordinator decisions left behind by a
// previous process incarnation and resolves their participant intents:
//   - PENDING (in-doubt): transitions to ABORTED and aborts intents on all participants.
//   - COMMITTED: rolls forward intents on all participants at CommitTS.
//   - ABORTED: rolls back intents on all participants.
//
// When the DecisionStore implements DecisionResolutionStore, successfully
// resolved transactions are durably marked resolved so subsequent restarts
// do not re-drive them.
func (c *InteractiveCoordinator) Recover(ctx context.Context) error {
	decisions, resStore, err := c.recoveryDecisions(ctx)
	if err != nil {
		return err
	}
	slices.SortFunc(decisions, compareDecisions)
	var recoverErr error
	for _, rec := range decisions {
		c.advanceNextTxnID(rec.TxnID)
		if _, err := c.RecoverTransaction(ctx, rec.TxnID); err != nil {
			recoverErr = errors.Join(recoverErr, err)
			continue
		}
		if resStore != nil {
			if err := resStore.MarkDecisionResolved(ctx, rec.TxnID); err != nil {
				recoverErr = errors.Join(recoverErr, err)
			}
		}
	}
	return recoverErr
}

// ResolveIntent resolves all write intents for txnID on groupID either forward
// (commit=true) or backward (commit=false).
func (c *InteractiveCoordinator) ResolveIntent(ctx context.Context, groupID uint64, txnID uint64, commitTS hlc.Timestamp, commit bool) error {
	return c.cfg.Participants.ResolveIntent(ctx, groupID, txnID, commitTS, commit)
}

// RecoverTransaction performs dead-coordinator recovery for txnID:
//   - If PENDING: atomically transitions PENDING -> ABORTED in DecisionStore, then
//     aborts intents on all participants (or rolls forward if a concurrent commit won).
//   - If COMMITTED: rolls forward intents on all participants at CommitTS.
//   - If ABORTED: rolls back intents on all participants.
//   - If not found: returns TxnDecisionUnknown, nil.
func (c *InteractiveCoordinator) RecoverTransaction(ctx context.Context, txnID uint64) (TxnDecisionStatus, error) {
	return c.recoverTransaction(ctx, txnID, nil)
}

// An observed intent can live outside the recorded participant list after
// routing changes. Release it using the winning decision before marking
// the record resolved, even when a commit races an attempted abort.
type observedIntent struct {
	group uint64
	ts    hlc.Timestamp
}

func (c *InteractiveCoordinator) recoverTransaction(ctx context.Context, txnID uint64, observed *observedIntent) (TxnDecisionStatus, error) {
	if err := ctx.Err(); err != nil {
		return TxnDecisionUnknown, err
	}
	rec, found, err := c.cfg.Decisions.GetDecision(ctx, txnID)
	if err != nil {
		return TxnDecisionUnknown, err
	}
	if !found {
		return TxnDecisionUnknown, nil
	}

	if rec.Status == TxnDecisionPending {
		abortRec := DecisionRecord{
			TxnID:        rec.TxnID,
			Status:       TxnDecisionAborted,
			CommitTS:     rec.CommitTS,
			Participants: rec.Participants,
		}
		if putErr := c.cfg.Decisions.PutDecision(ctx, abortRec); putErr != nil {
			if !errors.Is(putErr, ErrDecisionConflict) {
				return TxnDecisionUnknown, putErr
			}
			// Another coordinator or recovery won the race; re-read authoritative state.
			rec, found, err = c.cfg.Decisions.GetDecision(ctx, txnID)
			if err != nil {
				return TxnDecisionUnknown, err
			}
			if !found {
				return TxnDecisionUnknown, nil
			}
		} else {
			rec.Status = TxnDecisionAborted
		}
	}

	if err := c.resolveDecision(ctx, rec, observed); err != nil {
		return rec.Status, err
	}
	if rec.Status == TxnDecisionCommitted && !rec.CommitTS.IsEmpty() {
		c.cfg.Clock.Absorb(rec.CommitTS)
	}
	return rec.Status, nil
}

func (c *InteractiveCoordinator) resolveDecision(ctx context.Context, rec DecisionRecord, observed *observedIntent) error {
	if rec.Status != TxnDecisionCommitted && rec.Status != TxnDecisionAborted {
		return ErrCommitOutcomeUnknown
	}
	commit := rec.Status == TxnDecisionCommitted
	ts := c.releaseTimestamp(rec)
	if err := c.resolveAllParticipants(ctx, rec.Participants, rec.TxnID, ts, commit); err != nil {
		return err
	}
	if observed != nil && !slices.Contains(rec.Participants, observed.group) {
		if rec.CommitTS.IsEmpty() {
			ts = observed.ts
		}
		if err := c.cfg.Participants.ResolveIntent(ctx, observed.group, rec.TxnID, ts, commit); err != nil {
			return err
		}
	}
	c.markDecisionResolvedBestEffort(ctx, rec.TxnID)
	return nil
}

// A pre-upgrade RF3 commit used an unstamped release. Replay the exact
// command even when the journal's provisional clock predates the vote.
func (c *InteractiveCoordinator) releaseTimestamp(rec DecisionRecord) hlc.Timestamp {
	if !rec.SharedClock && rec.Status == TxnDecisionCommitted {
		if _, replicated := c.cfg.Participants.(preparedClock); replicated {
			return hlc.Timestamp{}
		}
	}
	return rec.CommitTS
}

func (c *InteractiveCoordinator) isPendingDecisionExpired(rec DecisionRecord) bool {
	if rec.Status != TxnDecisionPending || c.cfg.PendingTxnTTL <= 0 || rec.CommitTS.IsEmpty() {
		return false
	}
	now := c.cfg.Clock.PeekNow()
	if now.WallTime <= rec.CommitTS.WallTime {
		return false
	}
	return uint64(now.WallTime)-uint64(rec.CommitTS.WallTime) >= uint64(c.cfg.PendingTxnTTL)
}

// ReapExpiredDecisions scans unresolved coordinator decisions and:
//   - deterministically aborts PENDING decisions older than PendingTxnTTL and
//     cleans up all participant intents;
//   - finishes resolving leftover COMMITTED or ABORTED decisions whose intents
//     were stranded by a crash or transient Phase 3 failure.
func (c *InteractiveCoordinator) ReapExpiredDecisions(ctx context.Context) (ReapReport, error) {
	decisions, _, err := c.recoveryDecisions(ctx)
	if err != nil {
		return ReapReport{}, err
	}
	var (
		report  ReapReport
		reapErr error
	)
	for _, rec := range decisions {
		if err := ctx.Err(); err != nil {
			return report, errors.Join(reapErr, err)
		}
		report.Scanned++
		switch rec.Status {
		case TxnDecisionPending:
			if !c.isPendingDecisionExpired(rec) {
				continue
			}
		case TxnDecisionCommitted, TxnDecisionAborted:
			// Let a live local Phase 3 finish naturally without racing it.
			if c.isInFlightCommit(rec.TxnID) {
				continue
			}
		default:
			continue
		}
		status, err := c.RecoverTransaction(ctx, rec.TxnID)
		if err != nil {
			reapErr = errors.Join(reapErr, err)
			continue
		}
		switch status {
		case TxnDecisionCommitted:
			report.RolledForward++
		case TxnDecisionAborted:
			if rec.Status == TxnDecisionPending {
				report.ExpiredPendingAborted++
			} else {
				report.RolledBack++
			}
		}
	}
	return report, reapErr
}

func (c *InteractiveCoordinator) resolveAllParticipants(ctx context.Context, groups []uint64, txnID uint64, commitTS hlc.Timestamp, commit bool) error {
	if len(groups) == 0 {
		return nil
	}
	if len(groups) == 1 {
		return c.cfg.Participants.ResolveIntent(ctx, groups[0], txnID, commitTS, commit)
	}
	var w participantWindow
	var first error
	// Once a decision is durable, try every participant, even after errors.
	for i, group := range groups {
		err := w.enqueue(participantTask{ctx: ctx, participants: c.cfg.Participants, group: group, id: txnID, ts: commitTS, commit: commit}, i+1 == len(groups))
		first = participantError(first, err)
	}
	return first
}
