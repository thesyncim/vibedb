package gateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
)

// CommitSingleGroup implements distributedtxn.SingleGroupCommitter by
// validating conflicts and proposing ReplicatedApplySingleTarget (1PC) in a
// single RF3 Raft consensus round over shardservice RPC.
func (s *ReplicatedShardParticipantStore) CommitSingleGroup(
	ctx context.Context,
	groupID uint64,
	txnID uint64,
	readTS hlc.Timestamp,
	commitTS hlc.Timestamp,
	readKeys [][]byte,
	intents []distributedtxn.WriteIntent,
) error {
	return s.commitSingleGroup(ctx, groupID, txnID, readTS, commitTS, readKeys, nil, intents)
}

// commitSingleGroup is the one-phase commit, with the range checks of spans
// in its command when spans is not nil.
func (s *ReplicatedShardParticipantStore) commitSingleGroup(
	ctx context.Context,
	groupID uint64,
	txnID uint64,
	readTS hlc.Timestamp,
	commitTS hlc.Timestamp,
	readKeys [][]byte,
	spans distributedtxn.ReadSpanSet,
	intents []distributedtxn.WriteIntent,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(intents) == 0 {
		return nil
	}
	if len(intents)+len(readKeys) > replicatedstate.MaxDistinctMutations {
		// More rows than one command page holds: the paged two-phase path
		// commits it. Deciding before any reservation or pre-image read keeps
		// a large write set from paying for both paths.
		return distributedtxn.ErrSingleGroupNeedsTwoPhase
	}
	authCtx, err := s.withAuthority(ctx)
	if err != nil {
		return err
	}
	g := s.getOrCreateGroup(groupID)
	snap := s.catalog.Current()

	// Atomically validate local MVCC conflicts and reserve local in-flight
	// intents before network round-trips to eliminate TOCTOU lost-update races.
	if err := snap.reserveLocalIntents(g, groupID, txnID, readTS, commitTS, readKeys, intents); err != nil {
		return err
	}
	committed := false
	handOff := false
	var txnReads *txnReadLog
	readsTaken := false
	defer func() {
		if !committed {
			g.releaseLocalIntents(txnID, intents)
		}
		if handOff {
			// The two-phase path validates the same reads.
			g.mu.Lock()
			g.restoreTxnReadsLocked(txnID, txnReads)
			g.mu.Unlock()
			return
		}
		if readsTaken {
			txnReads.release()
			return
		}
		g.mu.Lock()
		g.clearTxnReadsLocked(txnID)
		g.mu.Unlock()
	}()

	preImages := s.capturePreImages(authCtx, groupID, txnID, g, intents)
	g.mu.Lock()
	txnReads = g.takeTxnReadsLocked(txnID)
	readsTaken = true
	g.mu.Unlock()
	for _, intent := range intents {
		if obs, hasObs := txnReads.lookup(intent.Key); hasObs {
			if pre, hasPre := preImages.get(intent.Key); hasPre && !obs.matches(pre.found, pre.value) {
				if uqErr := snap.checkPreImageUniqueGlobalIndexConflict(intent, obs, pre); uqErr != nil {
					return uqErr
				}
				if len(readKeys) > 0 {
					return distributedtxn.ErrSerializationFailure
				}
				return &distributedtxn.WriteConflictError{
					GroupID:    groupID,
					Key:        bytes.Clone(intent.Key),
					ConflictTS: commitTS,
				}
			}
		}
	}

	if snap == nil {
		return ErrNoCatalog
	}
	id := s.deriveTxnID(txnID)
	pinDigest := s.deriveExecutionPinDigest(id)

	mutScratch := targetMutationScratchPool.Get()
	defer targetMutationScratchPool.Put(mutScratch)

	priorUnknown := false
	for attempt := 0; attempt <= defaultMaxRetries; attempt++ {
		route, routeErr := s.resolveRoute(snap, groupID)
		if routeErr != nil {
			return routeErr
		}
		batches, scopes, bucketBits, meta, buildErr := s.buildTargetMutations(snap, intents, readKeys, txnReads, preImages, mutScratch)
		if buildErr != nil {
			return buildErr
		}
		if len(meta.fallbackReadKeys) > 0 {
			if fbErr := s.validateFallbackReadKeys(authCtx, groupID, meta.fallbackReadKeys, txnReads); fbErr != nil {
				return fbErr
			}
		}
		var rangeChecks []byte
		if spans != nil && spans.Len() != 0 {
			var writes bytemap.Set
			if len(intents) > 8 {
				writes.Reserve(len(intents))
				for i := range intents {
					writes.Add(intents[i].Key)
				}
			}
			var onePhase rangeCheckOnePhase
			checkErr := s.streamRangeChecks(snap, txnReads, spans, id,
				func(key []byte, _ observedKeySnapshot) bool {
					if writes.Len() != 0 {
						return writes.Has(key)
					}
					for i := range intents {
						if bytes.Equal(intents[i].Key, key) {
							return true
						}
					}
					return false
				}, &onePhase)
			if errors.Is(checkErr, errRangeChecksStop) {
				// The checks exceed one command's work: they cannot all
				// apply atomically with the commit.
				handOff = true
				return distributedtxn.ErrSingleGroupNeedsTwoPhase
			}
			if checkErr != nil {
				return checkErr
			}
			if rangeChecks, checkErr = onePhase.batch.encode(); checkErr != nil {
				return checkErr
			}
			// A failed range check is a read conflict.
			meta.hasReadChecks = true
		}
		if !fitsSingleTargetPage(batches) {
			// A one-round apply is one command; a larger write set goes
			// through the paged two-phase path.
			handOff = true
			return distributedtxn.ErrSingleGroupNeedsTwoPhase
		}
		mutationDigest, digErr := replication.TransactionMutationDigest(batches)
		if digErr != nil {
			return digErr
		}
		control := distributedtxn.ReplicatedCommand{
			Role:               distributedtxn.ReplicatedRoleTarget,
			Operation:          distributedtxn.ReplicatedApplySingleTarget,
			ID:                 id,
			ExpectedRevision:   1,
			PayloadKind:        distributedtxn.ReplicatedPayloadTargetStage,
			ControllerEpoch:    1,
			ExecutionPinDigest: pinDigest,
			// A single-group commit writes no record: its begin is its
			// commit timestamp's wall, fixed for every retry at that
			// timestamp.
			BeginWall: s.txnCreationBegin(id, commitTS),
			Target: distributedtxn.TransactionTargetStage{
				CoordinatorGroup:            distributedtxn.ID(route.Group.GroupID),
				CoordinatorShardIncarnation: distributedtxn.ID(route.Group.ShardIncarnation),
				CoordinatorAllocation:       route.AllocationGeneration,
				BucketBits:                  bucketBits,
				IntentScopes:                scopes,
				MutationDigest:              mutationDigest,
			},
			Payload: rangeChecks,
		}
		cmd, encErr := s.encodeTargetCommand(route, control, batches)
		if encErr != nil {
			return encErr
		}
		s.invokeBeforePropose(control.Operation, groupID, cmd)
		proposal, propErr := s.executor.Propose(authCtx, route, cmd)
		if propErr != nil {
			if errors.Is(propErr, raftservice.ErrOutcomeUnknown) {
				priorUnknown = true
			}
			if next, ok := s.maybeRefresh(authCtx, snap, propErr); ok {
				snap = next
				continue
			}
			if isReplicatedRowLockRefusal(propErr) {
				return mapReplicatedRowLockError(propErr)
			}
			if isReplicatedWriteConflictRefusal(propErr) {
				if meta.hasReadChecks || (len(readKeys) > 0 && meta.hasObservedWriteChecks) {
					return distributedtxn.ErrSerializationFailure
				}
				return &distributedtxn.WriteConflictError{
					GroupID:    groupID,
					Key:        bytes.Clone(intents[0].Key),
					ConflictTS: commitTS,
				}
			}
			if priorUnknown {
				return errors.Join(distributedtxn.ErrCommitOutcomeUnknown, propErr)
			}
			if !errors.Is(propErr, ErrReplicatedUnauthorized) &&
				!errors.Is(propErr, ErrUnauthorized) &&
				!errors.Is(propErr, ErrReplicatedRoute) &&
				!errors.Is(propErr, ErrStaleGeneration) &&
				!errors.Is(propErr, ErrReplicatedRouteGateDraining) &&
				!isReplicatedResourceRefusal(propErr) {
				return errors.Join(distributedtxn.ErrCommitOutcomeUnknown, propErr)
			}
			return propErr
		}
		code, result, compErr := durableDistributedCompletion(cmd, control, proposal.Completion)
		if compErr != nil {
			return errors.Join(distributedtxn.ErrCommitOutcomeUnknown, compErr)
		}
		switch code {
		case replicatedstate.ResultApplied:
			g.mu.Lock()
			for _, intent := range intents {
				ks := g.getOrCreateKey(intent.Key)
				if !ks.seeded {
					if pre, hasPre := preImages.get(intent.Key); hasPre {
						if pre.found {
							ks.chain.Put(hlc.Timestamp{WallTime: 1}, bytes.Clone(pre.value))
						} else {
							ks.chain.Delete(hlc.Timestamp{WallTime: 1})
						}
						ks.seeded = true
					}
				}
				if intent.Op == distributedtxn.WriteOpPut {
					ks.chain.Put(commitTS, bytes.Clone(intent.Value))
				} else {
					ks.chain.Delete(commitTS)
				}
				g.pruneChainLocked(ks)
				g.indexHistory(ks, true)
				if ks.latestCommitted.Less(commitTS) {
					ks.latestCommitted = commitTS
				}
				if ks.activeIntentTxn == txnID {
					g.indexHistory(ks, ks.chain.Len() > 0)
					ks.activeIntentTxn = 0
					ks.activeIntentTS = hlc.Timestamp{}
				}
			}
			committed = true
			s.maybeAmortizedGCLocked(g)
			g.mu.Unlock()
			return nil
		case replicatedstate.ResultIntentBusy,
			replicatedstate.ResultIndexConflict,
			replicatedstate.ResultTransactionConflict:
			if meta.hasReadChecks || (len(readKeys) > 0 && meta.hasObservedWriteChecks) {
				return distributedtxn.ErrSerializationFailure
			}
			return &distributedtxn.WriteConflictError{
				GroupID:    groupID,
				Key:        bytes.Clone(intents[0].Key),
				ConflictTS: commitTS,
			}
		case replicatedstate.ResultKeyExists:
			if meta.hasObservedAbsentPut {
				if len(readKeys) > 0 {
					return distributedtxn.ErrSerializationFailure
				}
				return &distributedtxn.WriteConflictError{
					GroupID:    groupID,
					Key:        bytes.Clone(intents[0].Key),
					ConflictTS: commitTS,
				}
			}
			return replicatedParticipantDataRefusal(code)
		case replicatedstate.ResultUniqueIndexViolation,
			replicatedstate.ResultNotNullViolation, replicatedstate.ResultTypeViolation:
			return replicatedParticipantDataRefusalForIntents(code, snap, intents)
		case replicatedstate.ResultTransactionReclaimed:
			if priorUnknown || proposal.Retries > 0 {
				// An earlier attempt may have applied and been reclaimed
				// since: the outcome is unknown.
				return errors.Join(distributedtxn.ErrCommitOutcomeUnknown, ErrReplicatedTransaction)
			}
			// The only attempt was refused and recorded nothing: retry at a
			// commit timestamp above the floor, whose begin clears it.
			s.observeReclaimFloor(result.Timestamp.WallTime)
			return &distributedtxn.WriteConflictError{
				GroupID: groupID, Key: bytes.Clone(intents[0].Key),
				ConflictTS: hlc.Timestamp{WallTime: result.Timestamp.WallTime}, ReadTimestampOnly: true,
			}
		default:
			return errors.Join(
				distributedtxn.ErrCommitOutcomeUnknown,
				fmt.Errorf("%w: unexpected single-group commit result code %d", ErrReplicatedTransaction, code),
			)
		}
	}
	return ErrStaleGeneration
}
