package gateway

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/shardservice"
)

// ResolveIntent implements distributedtxn.ParticipantStore by proposing
// ReplicatedApplyReleaseTarget (commit=true) or ReplicatedAbortReleaseTarget
// (commit=false) over real RF3 shardservice RPCs and updating local MVCC state.
func (s *ReplicatedShardParticipantStore) ResolveIntent(
	ctx context.Context,
	groupID uint64,
	txnID uint64,
	commitTS hlc.Timestamp,
	commit bool,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	authCtx, err := s.withAuthority(ctx)
	if err != nil {
		return err
	}
	g := s.getOrCreateGroup(groupID)

	g.mu.RLock()
	if prevCommit, resolved := g.resolvedTxns.get(txnID); resolved && prevCommit == commit {
		g.mu.RUnlock()
		return nil
	}
	staged := g.stagedTxns[txnID]
	g.mu.RUnlock()

	if staged != nil && !staged.stagedRPC {
		// StageIntents was deterministically rejected before/at Propose on this
		// shard, so no durable RF3 intent was created.
		if !commit {
			g.mu.Lock()
			delete(g.stagedTxns, txnID)
			s.recordResolvedLocked(g, txnID, false)
			g.clearTxnReadsLocked(txnID)
			g.mu.Unlock()
			return nil
		}
	}

	// A fence for an absent target needs a begin wall no lower than any
	// creation of the transaction carried: the staged or decided commit
	// timestamp, or the record's begin when a reclaim floor raised it.
	id := s.deriveTxnID(txnID)
	fenceBegin := max(cmp.Or(staged.effectiveCommitTS(), commitTS).WallTime, s.txnCreationBegin(id, hlc.Timestamp{}))
	return s.resolveTarget(authCtx, g, groupID, txnID, true, staged, id, commitTS, commit, fenceBegin)
}

// resolveTargetByID releases the target id on groupID from a durable
// decision, on a gateway that may not have staged it: the recovery of
// another gateway's interactive record. It keeps no per-transaction local
// state; a commit raises the group's local commit floor instead.
//
// A target in any state is handled:
//   - Prepared, paged or not: released from its durable counters.
//   - Absent on abort (never prepared, a stage still in flight, or
//     reclaimed): the abort-release at revision zero is a creation that
//     fences the ID, so a late prepare meets a released target and stages
//     nothing (resolvePagedTarget's fence).
//   - Absent on commit: a committed record proves every participant voted
//     yes first, and a prepared target leaves only by its release, so an
//     absent target was released and then reclaimed. A target found
//     released by an abort under a committed record is corruption.
func (s *ReplicatedShardParticipantStore) resolveTargetByID(
	ctx context.Context,
	groupID uint64,
	id distributedtxn.ID,
	commitTS hlc.Timestamp,
	commit bool,
	beginWall int64,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	authCtx, err := s.withAuthority(ctx)
	if err != nil {
		return err
	}
	return s.resolveTarget(authCtx, s.getOrCreateGroup(groupID), groupID, 0, false, nil, id, commitTS, commit, beginWall)
}

// resolveTarget releases target id on groupID. local reports that txnID is
// this gateway's transaction, whose local MVCC state is published; staged
// is its local stage, nil for a cold resolver.
func (s *ReplicatedShardParticipantStore) resolveTarget(
	authCtx context.Context,
	g *replicatedParticipantGroup,
	groupID uint64,
	txnID uint64,
	local bool,
	staged *replicatedStagedTxn,
	id distributedtxn.ID,
	commitTS hlc.Timestamp,
	commit bool,
	fenceBegin int64,
) error {
	if staged != nil {
		return s.resolveTargetOnce(authCtx, g, groupID, txnID, local, staged, id, commitTS, commit, fenceBegin)
	}
	// A replacement gateway knows the decision but has no local stage.
	// Retry from a fresh durable target read, never from an assumed page.
	return s.executor.retryDecidedRelease(authCtx, func(ctx context.Context) error {
		return s.resolveTargetOnce(ctx, g, groupID, txnID, local, nil, id, commitTS, commit, fenceBegin)
	})
}

// A recovery read can exhaust its immediate RPC attempts before an election
// settles. Only wait on explicit unavailability. Unknown outcomes, authority
// failures and stale or malformed evidence must still reach the caller.
func (executor *ReplicatedExecutor) retryDecidedRelease(ctx context.Context, release func(context.Context) error) error {
	err := release(ctx)
	if !transientReleaseFailure(err) {
		return err
	}
	retryCtx, cancel := executor.failoverContext(ctx)
	defer cancel()
	for attempt := 0; ; attempt++ {
		if waitErr := waitReplicatedFailoverRetry(retryCtx, attempt); waitErr != nil {
			return errors.Join(err, waitErr)
		}
		if cause := context.Cause(retryCtx); cause != nil {
			return errors.Join(err, cause)
		}
		err = release(retryCtx)
		if !transientReleaseFailure(err) {
			return err
		}
	}
}

func transientReleaseFailure(err error) bool {
	switch e := err.(type) {
	case *ReplicatedRefusalError:
		return e.Code == shardservice.ReplicatedRefusalUnavailable && e.Outcome == (raftserve.Outcome{})
	case interface{ Unwrap() []error }:
		children := e.Unwrap()
		for _, child := range children {
			if !transientReleaseFailure(child) {
				return false
			}
		}
		return len(children) > 0
	default:
		return err == ErrReplicatedLeader
	}
}

func (s *ReplicatedShardParticipantStore) resolveTargetOnce(
	authCtx context.Context,
	g *replicatedParticipantGroup,
	groupID uint64,
	txnID uint64,
	local bool,
	staged *replicatedStagedTxn,
	id distributedtxn.ID,
	commitTS hlc.Timestamp,
	commit bool,
	fenceBegin int64,
) error {
	op := distributedtxn.ReplicatedApplyReleaseTarget
	if !commit {
		op = distributedtxn.ReplicatedAbortReleaseTarget
	}
	pinDigest := s.deriveExecutionPinDigest(id)
	finish := func(raiseFloor bool) {
		if raiseFloor && commit {
			// No per-key state was kept for this target.
			g.mu.Lock()
			g.raiseCommitFloorLocked(cmp.Or(commitTS, staged.effectiveCommitTS()))
			g.mu.Unlock()
		}
		if local {
			s.finishResolvedLocal(g, txnID, commitTS, commit)
		}
	}

	snap := s.catalog.Current()
	if snap == nil {
		return ErrNoCatalog
	}
	if staged == nil || staged.paged {
		// A paged target, or one this gateway did not stage (a cold
		// resolver), is resolved from its durable counters.
		base := distributedtxn.ReplicatedCommand{
			Role: distributedtxn.ReplicatedRoleTarget, ID: id,
			ControllerEpoch: 1, ExecutionPinDigest: pinDigest,
			BeginWall: max(fenceBegin, 0),
		}
		if commit {
			base.CommitTimestamp = commitTS
		}
		var progress pagedTargetProgress
		if staged != nil {
			progress = staged.progress
		}
		paged, pagedErr := s.resolvePagedTarget(authCtx, snap, groupID, base, commit, &progress)
		if staged != nil {
			g.mu.Lock()
			staged.progress = progress
			g.mu.Unlock()
		}
		if pagedErr != nil {
			return pagedErr
		}
		if paged {
			finish(staged == nil || staged.streamed)
			return nil
		}
	}
	for attempt := 0; attempt <= defaultMaxRetries; attempt++ {
		route, routeErr := s.resolveRoute(snap, groupID)
		if routeErr != nil {
			return routeErr
		}
		control := distributedtxn.ReplicatedCommand{
			Role:               distributedtxn.ReplicatedRoleTarget,
			Operation:          op,
			ID:                 id,
			ExpectedRevision:   2,
			PayloadKind:        distributedtxn.ReplicatedPayloadNone,
			ControllerEpoch:    1,
			ExecutionPinDigest: pinDigest,
		}
		if commit {
			// Recovery uses the same durable decision even with a cold gateway.
			control.CommitTimestamp = commitTS
		}
		cmd, encErr := s.encodeTargetCommand(route, control, nil)
		if encErr != nil {
			return encErr
		}
		s.invokeBeforePropose(control.Operation, groupID, cmd)
		proposal, propErr := s.executor.Propose(authCtx, route, cmd)
		var code uint32
		if propErr != nil {
			if next, ok := s.maybeRefresh(authCtx, snap, propErr); ok {
				snap = next
				continue
			}
			if !commit && isReplicatedWriteConflictRefusal(propErr) {
				// Already aborted or never staged on the RF3 shard; treat as idempotent abort.
				code = replicatedstate.ResultApplied
			} else if staged == nil && commit {
				if released, readErr := s.coldCommitReleased(authCtx, snap, groupID, id); readErr != nil || !released {
					return errors.Join(propErr, readErr)
				}
				code = replicatedstate.ResultApplied
			} else {
				return propErr
			}
		} else {
			var compErr error
			code, _, compErr = durableDistributedCompletion(cmd, control, proposal.Completion)
			if compErr != nil {
				return compErr
			}
			if code != replicatedstate.ResultApplied &&
				(!commit && code == replicatedstate.ResultTransactionConflict) {
				code = replicatedstate.ResultApplied
			}
		}
		if code != replicatedstate.ResultApplied && staged == nil && commit {
			released, readErr := s.coldCommitReleased(authCtx, snap, groupID, id)
			if readErr != nil {
				return readErr
			}
			if released {
				code = replicatedstate.ResultApplied
			}
		}
		if code != replicatedstate.ResultApplied {
			return fmt.Errorf("%w: unexpected resolve result code %d", ErrReplicatedTransaction, code)
		}

		finish(staged == nil)
		return nil
	}
	return ErrStaleGeneration
}

// coldCommitReleased reports whether a target a cold commit-release could
// not release is already released by a commit: found released with valid
// affected rows, or absent (released and reclaimed; see resolveTargetByID).
func (s *ReplicatedShardParticipantStore) coldCommitReleased(
	ctx context.Context,
	snap *Snapshot,
	groupID uint64,
	id distributedtxn.ID,
) (bool, error) {
	record, found, err := s.readTargetRecovery(ctx, snap, groupID, id)
	switch {
	case err != nil:
		return false, err
	case !found:
		return true, nil
	case record.State != uint8(distributedtxn.TargetReleased):
		return false, nil
	case !record.AffectedRowsValid:
		return false, fmt.Errorf("%w: target released by an abort under a commit decision", ErrReplicatedTransaction)
	default:
		return true, nil
	}
}

func (staged *replicatedStagedTxn) effectiveCommitTS() hlc.Timestamp {
	if staged == nil {
		return hlc.Timestamp{}
	}
	return staged.commitTS
}

// finishResolvedLocal publishes a resolved target into the local MVCC
// tracker and clears the transaction's local state.
func (s *ReplicatedShardParticipantStore) finishResolvedLocal(
	g *replicatedParticipantGroup,
	txnID uint64,
	commitTS hlc.Timestamp,
	commit bool,
) {
	g.mu.Lock()
	if staged := g.stagedTxns[txnID]; staged != nil {
		ts := commitTS
		if ts.IsEmpty() {
			ts = staged.commitTS
		}
		for _, intent := range staged.intents {
			ks := g.getOrCreateKey(intent.Key)
			if commit {
				if !ks.seeded {
					if pre, hasPre := staged.preImages.get(intent.Key); hasPre {
						if pre.found {
							ks.chain.Put(hlc.Timestamp{WallTime: 1}, bytes.Clone(pre.value))
						} else {
							ks.chain.Delete(hlc.Timestamp{WallTime: 1})
						}
						ks.seeded = true
					}
				}
				if intent.Op == distributedtxn.WriteOpPut {
					ks.chain.Put(ts, bytes.Clone(intent.Value))
				} else {
					ks.chain.Delete(ts)
				}
				g.pruneChainLocked(ks)
				g.indexHistory(ks, true)
				if ks.latestCommitted.Less(ts) {
					ks.latestCommitted = ts
				}
			}
			if ks.activeIntentTxn == txnID {
				g.indexHistory(ks, ks.chain.Len() > 0)
				ks.activeIntentTxn = 0
				ks.activeIntentTS = hlc.Timestamp{}
			}
		}
		delete(g.stagedTxns, txnID)
	}
	s.recordResolvedLocked(g, txnID, commit)
	g.clearTxnReadsLocked(txnID)
	g.mu.Unlock()
}
