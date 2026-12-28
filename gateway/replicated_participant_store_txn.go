package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
)

func (snap *Snapshot) reserveLocalIntents(
	g *replicatedParticipantGroup,
	groupID uint64,
	txnID uint64,
	readTS hlc.Timestamp,
	commitTS hlc.Timestamp,
	readKeys [][]byte,
	intents []distributedtxn.WriteIntent,
) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if readTS.Less(g.commitFloor) {
		if len(readKeys) > 0 {
			return distributedtxn.ErrSerializationFailure
		}
		return &distributedtxn.WriteConflictError{
			GroupID: groupID, Key: bytes.Clone(intents[0].Key), ConflictTS: g.commitFloor,
		}
	}
	for _, rk := range readKeys {
		if ks := g.lookupKey(rk); ks != nil {
			if ks.activeIntentTxn != 0 && ks.activeIntentTxn != txnID {
				return distributedtxn.ErrSerializationFailure
			}
			if !ks.latestCommitted.IsEmpty() && readTS.Less(ks.latestCommitted) {
				if uqErr := snap.checkLocalUniqueGlobalIndexConflictForIntents(g, ks, txnID, rk, intents); uqErr != nil {
					return uqErr
				}
				return distributedtxn.ErrSerializationFailure
			}
		}
	}
	for _, intent := range intents {
		if ks := g.lookupKey(intent.Key); ks != nil {
			if ks.activeIntentTxn != 0 && ks.activeIntentTxn != txnID {
				return &distributedtxn.WriteConflictError{
					GroupID:       groupID,
					Key:           bytes.Clone(intent.Key),
					ConflictTxnID: ks.activeIntentTxn,
					ConflictTS:    ks.activeIntentTS,
				}
			}
			if !ks.latestCommitted.IsEmpty() && readTS.Less(ks.latestCommitted) {
				if uqErr := snap.checkLocalUniqueGlobalIndexConflict(g, ks, txnID, intent); uqErr != nil {
					return uqErr
				}
				return &distributedtxn.WriteConflictError{
					GroupID:    groupID,
					Key:        bytes.Clone(intent.Key),
					ConflictTS: ks.latestCommitted,
				}
			}
		}
	}
	for _, intent := range intents {
		ks := g.getOrCreateKey(intent.Key)
		g.indexHistory(ks, true)
		ks.activeIntentTxn = txnID
		ks.activeIntentTS = commitTS
	}
	return nil
}

func (g *replicatedParticipantGroup) releaseLocalIntents(txnID uint64, intents []distributedtxn.WriteIntent) {
	g.mu.Lock()
	for _, intent := range intents {
		if ks := g.lookupKey(intent.Key); ks != nil && ks.activeIntentTxn == txnID {
			g.indexHistory(ks, ks.chain.Len() > 0)
			ks.activeIntentTxn = 0
			ks.activeIntentTS = hlc.Timestamp{}
		}
	}
	g.mu.Unlock()
}

// StageIntents implements distributedtxn.ParticipantStore by validating
// write-write conflicts and proposing ReplicatedStagePrepareTarget over real
// RF3 shardservice RPCs.
func (s *ReplicatedShardParticipantStore) StageIntents(
	ctx context.Context,
	groupID uint64,
	txnID uint64,
	readTS hlc.Timestamp,
	commitTS hlc.Timestamp,
	intents []distributedtxn.WriteIntent,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(intents) == 0 {
		return nil
	}
	authCtx, err := s.withAuthority(ctx)
	if err != nil {
		return err
	}
	g := s.getOrCreateGroup(groupID)
	snap := s.catalog.Current()

	// Atomically validate local MVCC write-write conflicts and reserve local
	// in-flight intents before network round-trips to eliminate TOCTOU races.
	if err := snap.reserveLocalIntents(g, groupID, txnID, readTS, commitTS, nil, intents); err != nil {
		g.mu.Lock()
		g.stagedTxns[txnID] = &replicatedStagedTxn{txnID: txnID, stagedRPC: false}
		g.mu.Unlock()
		return err
	}

	abortLocalStage := func() {
		g.releaseLocalIntents(txnID, intents)
		g.mu.Lock()
		g.stagedTxns[txnID] = &replicatedStagedTxn{txnID: txnID, stagedRPC: false}
		g.mu.Unlock()
	}

	// Pre-image map keys share these bytes. Take ownership
	// once, outside the group lock, before building the map.
	intents = cloneWriteIntents(intents)
	preImages := s.capturePreImages(authCtx, groupID, txnID, g, intents)
	// Detect external writes (e.g., from another gateway or autocommit) that
	// modified a key between this transaction's read and its write stage.
	g.mu.RLock()
	for _, intent := range intents {
		if obs, hasObs := g.txnReadLocked(txnID, intent.Key); hasObs {
			if pre, hasPre := preImages.get(intent.Key); hasPre && !obs.matches(pre.found, pre.value) {
				g.mu.RUnlock()
				abortLocalStage()
				if uqErr := snap.checkPreImageUniqueGlobalIndexConflict(intent, obs, pre); uqErr != nil {
					return uqErr
				}
				return &distributedtxn.WriteConflictError{
					GroupID:    groupID,
					Key:        bytes.Clone(intent.Key),
					ConflictTS: commitTS,
				}
			}
		}
	}
	txnReads := g.cloneTxnReadsLocked(txnID)
	g.mu.RUnlock()
	defer txnReads.release()
	g.mu.Lock()
	g.markTxnWritesLocked(txnID, intents)
	g.mu.Unlock()

	if snap == nil {
		abortLocalStage()
		return ErrNoCatalog
	}
	id := s.deriveTxnID(txnID)
	pinDigest := s.deriveExecutionPinDigest(id)
	s.RenewTxnRecordIfDue(ctx, id)

	mutScratch := targetMutationScratchPool.Get()
	defer targetMutationScratchPool.Put(mutScratch)

	priorUnknown := false
	for attempt := 0; attempt <= defaultMaxRetries; attempt++ {
		route, routeErr := s.resolveRoute(snap, groupID)
		if routeErr != nil {
			abortLocalStage()
			return routeErr
		}
		batches, scopes, bucketBits, meta, buildErr := s.buildTargetMutations(snap, intents, nil, txnReads, preImages, mutScratch)
		if buildErr != nil {
			abortLocalStage()
			return buildErr
		}
		if len(meta.fallbackReadKeys) > 0 {
			if fbErr := s.validateFallbackReadKeys(authCtx, groupID, meta.fallbackReadKeys, txnReads); fbErr != nil {
				abortLocalStage()
				return fbErr
			}
		}
		mutationDigest, digErr := replication.TransactionMutationDigest(batches)
		if digErr != nil {
			abortLocalStage()
			return digErr
		}
		coordinator, coordErr := s.targetCoordinator(snap, id, route, groupID)
		if coordErr != nil {
			abortLocalStage()
			return coordErr
		}
		control := distributedtxn.ReplicatedCommand{
			Role:               distributedtxn.ReplicatedRoleTarget,
			Operation:          distributedtxn.ReplicatedStagePrepareTarget,
			ID:                 id,
			ExpectedRevision:   0,
			PayloadKind:        distributedtxn.ReplicatedPayloadTargetStage,
			ControllerEpoch:    1,
			ExecutionPinDigest: pinDigest,
			BeginWall:          s.txnCreationBegin(id, commitTS),
			Target: distributedtxn.TransactionTargetStage{
				CoordinatorGroup:            distributedtxn.ID(coordinator.Group.GroupID),
				CoordinatorShardIncarnation: distributedtxn.ID(coordinator.Group.ShardIncarnation),
				CoordinatorAllocation:       coordinator.AllocationGeneration,
				BucketBits:                  bucketBits,
				IntentScopes:                scopes,
				MutationDigest:              mutationDigest,
			},
		}
		pages, splitErr := splitTargetPages(batches)
		if splitErr != nil {
			abortLocalStage()
			return splitErr
		}
		var (
			code     uint32
			vote     replicatedstate.TransactionCompletionResult
			stageErr error
		)
		var progress pagedTargetProgress
		retainStaged := func() {
			g.mu.Lock()
			g.stagedTxns[txnID] = &replicatedStagedTxn{
				txnID:     txnID,
				commitTS:  commitTS,
				stagedRPC: true,
				paged:     len(pages) > 1,
				progress:  progress,
				intents:   intents,
				preImages: preImages,
			}
			g.mu.Unlock()
		}
		if len(pages) > 1 {
			// The write set exceeds one command: stage it page by page. Every
			// command binds the page chain's root, not one page's digest.
			root, rootErr := targetPageRoot(id, pages)
			if rootErr != nil {
				abortLocalStage()
				return rootErr
			}
			control.Target.MutationDigest = root
			code, vote, progress, stageErr = s.stagePagedTarget(authCtx, snap, groupID, control, uint64(len(pages)), func(i uint64) ([]replication.RelationMutationBatch, error) { return pages[i], nil })
			if stageErr != nil {
				if isReplicatedRowLockRefusal(stageErr) || isReplicatedWriteConflictRefusal(stageErr) {
					// Earlier pages may be durable: remove them before the
					// local stage is dropped.
					if _, abortErr := s.resolvePagedTarget(authCtx, snap, groupID, pagedResolveBase(control), false, &progress); abortErr != nil {
						retainStaged()
						return errors.Join(stageErr, abortErr)
					}
					abortLocalStage()
					if isReplicatedRowLockRefusal(stageErr) {
						return mapReplicatedRowLockError(stageErr)
					}
					return &distributedtxn.WriteConflictError{
						GroupID: groupID, Key: bytes.Clone(intents[0].Key), ConflictTS: commitTS,
					}
				}
				// Ambiguous: pages may be durable, so ResolveIntent(abort)
				// must run the paged abort.
				retainStaged()
				return stageErr
			}
			if code != replicatedstate.ResultApplied {
				// A no vote after page 0 leaves the earlier pages staged.
				if _, abortErr := s.resolvePagedTarget(authCtx, snap, groupID, pagedResolveBase(control), false, &progress); abortErr != nil {
					retainStaged()
					return abortErr
				}
			}
		} else {
			cmd, encErr := s.encodeTargetCommand(route, control, batches)
			if encErr != nil {
				abortLocalStage()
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
					if priorUnknown {
						g.mu.Lock()
						g.stagedTxns[txnID] = &replicatedStagedTxn{
							txnID:     txnID,
							commitTS:  commitTS,
							stagedRPC: true,
							intents:   intents,
							preImages: preImages,
						}
						g.mu.Unlock()
					} else {
						abortLocalStage()
					}
					return mapReplicatedRowLockError(propErr)
				}
				if isReplicatedWriteConflictRefusal(propErr) {
					if priorUnknown {
						g.mu.Lock()
						g.stagedTxns[txnID] = &replicatedStagedTxn{
							txnID:     txnID,
							commitTS:  commitTS,
							stagedRPC: true,
							intents:   intents,
							preImages: preImages,
						}
						g.mu.Unlock()
					} else {
						abortLocalStage()
					}
					s.settleWriteIntentConflict(ctx, groupID, intents)
					return &distributedtxn.WriteConflictError{
						GroupID:    groupID,
						Key:        bytes.Clone(intents[0].Key),
						ConflictTS: commitTS,
					}
				}
				// Ambiguous RPC failure (e.g., timeout or transport reset): the RF3
				// shard may have durably staged the intent, so retain stagedRPC=true
				// so ResolveIntent(abort) sends ReplicatedAbortReleaseTarget.
				g.mu.Lock()
				g.stagedTxns[txnID] = &replicatedStagedTxn{
					txnID:     txnID,
					commitTS:  commitTS,
					stagedRPC: true,
					intents:   intents,
					preImages: preImages,
				}
				g.mu.Unlock()
				return propErr
			}
			var compErr error
			code, vote, compErr = durableDistributedCompletion(cmd, control, proposal.Completion)
			if compErr != nil {
				g.mu.Lock()
				g.stagedTxns[txnID] = &replicatedStagedTxn{
					txnID:     txnID,
					commitTS:  commitTS,
					stagedRPC: true,
					intents:   intents,
					preImages: preImages,
				}
				g.mu.Unlock()
				return compErr
			}
		}
		switch code {
		case replicatedstate.ResultApplied:
			// Record active intent in local MVCC tracker.
			g.mu.Lock()

			for _, intent := range intents {
				ks := g.getOrCreateKey(intent.Key)
				g.indexHistory(ks, true)
				ks.activeIntentTxn = txnID
				ks.activeIntentTS = commitTS
			}
			g.stagedTxns[txnID] = &replicatedStagedTxn{
				txnID:     txnID,
				commitTS:  commitTS,
				stagedRPC: true,
				paged:     len(pages) > 1,
				progress:  progress,
				prepareTS: vote.Timestamp,
				intents:   intents,
				preImages: preImages,
			}
			g.mu.Unlock()
			return nil
		case replicatedstate.ResultIntentBusy,
			replicatedstate.ResultIndexConflict,
			replicatedstate.ResultTransactionConflict:
			if priorUnknown {
				retainStaged()
			} else {
				abortLocalStage()
			}
			if code != replicatedstate.ResultTransactionConflict {
				// Busy, or a no vote that a foreign intent may have cast.
				s.settleWriteIntentConflict(ctx, groupID, intents)
			}
			return &distributedtxn.WriteConflictError{
				GroupID:    groupID,
				Key:        bytes.Clone(intents[0].Key),
				ConflictTS: commitTS,
			}
		case replicatedstate.ResultTransactionReclaimed:
			// The group reclaimed controls newer than this transaction's
			// creation begin and wrote nothing. A transaction whose record
			// is still staging moves its begin past the floor and stages
			// again: a live transaction is never refused for its age.
			raised, raiseErr := s.raiseTxnCreationBegin(ctx, id, vote.Timestamp.WallTime)
			if raiseErr == nil && raised {
				continue
			}
			if priorUnknown {
				retainStaged()
			} else {
				abortLocalStage()
			}
			return errors.Join(distributedtxn.ErrSerializationFailure, raiseErr)
		case replicatedstate.ResultKeyExists:
			if priorUnknown {
				retainStaged()
			} else {
				abortLocalStage()
			}
			if meta.hasObservedAbsentPut {
				return &distributedtxn.WriteConflictError{
					GroupID:    groupID,
					Key:        bytes.Clone(intents[0].Key),
					ConflictTS: commitTS,
				}
			}
			return replicatedParticipantDataRefusal(code)
		case replicatedstate.ResultUniqueIndexViolation,
			replicatedstate.ResultNotNullViolation, replicatedstate.ResultTypeViolation:
			if priorUnknown {
				retainStaged()
			} else {
				abortLocalStage()
			}
			return replicatedParticipantDataRefusalForIntents(code, snap, intents)
		default:
			if priorUnknown {
				retainStaged()
			} else {
				abortLocalStage()
			}
			return fmt.Errorf("%w: unexpected stage result code %d", ErrReplicatedTransaction, code)
		}
	}
	abortLocalStage()
	return ErrStaleGeneration
}

// ValidateReads implements distributedtxn.ParticipantStore by verifying that no
// read key in groupID was modified or intent-locked by another transaction
// after readTS. For observed serializable read keys that fit within the shard
// mutation limits, assertions (MutationCheckDigestEqual / MutationCheckAbsent)
// are evaluated atomically inside Raft Apply via a check-only
// ReplicatedApplySingleTarget command; uncovered or overflow keys fall back to
// linearizable point-batch validation.
func (s *ReplicatedShardParticipantStore) ValidateReads(
	ctx context.Context,
	groupID uint64,
	txnID uint64,
	readTS hlc.Timestamp,
	commitTS hlc.Timestamp,
	readKeys [][]byte,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(readKeys) == 0 {
		return nil
	}
	g := s.getOrCreateGroup(groupID)
	var txnReads *txnReadLog
	readsTaken := false
	defer func() {
		if readsTaken {
			txnReads.release()
			return
		}
		g.mu.Lock()
		g.clearTxnReadsLocked(txnID)
		g.mu.Unlock()
	}()

	var remoteCheck [][]byte
	g.mu.Lock()
	if readTS.Less(g.commitFloor) {
		g.clearTxnReadsLocked(txnID)
		readsTaken = true
		g.mu.Unlock()
		return distributedtxn.ErrSerializationFailure
	}
	for _, key := range readKeys {
		ks := g.lookupKey(key)
		if ks != nil {
			if ks.activeIntentTxn != 0 && ks.activeIntentTxn != txnID {
				g.clearTxnReadsLocked(txnID)
				readsTaken = true
				g.mu.Unlock()
				return distributedtxn.ErrSerializationFailure
			}
			if !ks.latestCommitted.IsEmpty() && readTS.Less(ks.latestCommitted) {
				g.clearTxnReadsLocked(txnID)
				readsTaken = true
				g.mu.Unlock()
				return distributedtxn.ErrSerializationFailure
			}
			if ks.activeIntentTxn == txnID {
				// Already intent-locked and CAS-verified by this transaction on the RF3 shard.
				continue
			}
		}
		remoteCheck = append(remoteCheck, key)
	}
	txnReads = g.takeTxnReadsLocked(txnID)
	readsTaken = true
	g.mu.Unlock()

	if len(remoteCheck) == 0 {
		return nil
	}

	authCtx, err := s.withAuthority(ctx)
	if err != nil {
		return err
	}
	snap := s.catalog.Current()
	if snap == nil {
		return ErrNoCatalog
	}
	baseID := s.deriveReadValidateTxnID(txnID)
	// Check-only validation has no writes to keep atomic with, so a read set
	// larger than one command validates as a sequence of check-only
	// commands, each under its own derived identity. validated counts the
	// commands already applied, so a refresh retry resumes after them.
	validated := 0

	mutScratch := targetMutationScratchPool.Get()
	defer targetMutationScratchPool.Put(mutScratch)

	for attempt := 0; attempt <= defaultMaxRetries; attempt++ {
		route, routeErr := s.resolveRoute(snap, groupID)
		if routeErr != nil {
			return routeErr
		}
		batches, scopes, bucketBits, meta, buildErr := s.buildTargetMutations(snap, nil, remoteCheck, txnReads, nil, mutScratch)
		if buildErr != nil {
			return buildErr
		}
		if len(meta.fallbackReadKeys) > 0 {
			if fbErr := s.validateFallbackReadKeys(authCtx, groupID, meta.fallbackReadKeys, txnReads); fbErr != nil {
				return fbErr
			}
		}
		if len(batches) == 0 {
			return nil
		}
		pages, splitErr := splitTargetPages(batches)
		if splitErr != nil {
			return splitErr
		}
		refreshed := false
		for ; validated < len(pages); validated++ {
			retry, pageErr := s.validateReadPage(authCtx, &snap, groupID, route, s.deriveTxnID(txnID), baseID, validated, commitTS, scopes, bucketBits, pages[validated], nil)
			if pageErr != nil {
				return pageErr
			}
			if retry {
				refreshed = true
				break
			}
		}
		if !refreshed {
			return nil
		}
	}
	return ErrStaleGeneration
}

// readValidatePageID is the identity of check-only validation command
// index; command 0 keeps the transaction's read-validation identity.
func readValidatePageID(base distributedtxn.ID, begin int64, index int) distributedtxn.ID {
	var buf [len(base) + 16]byte
	copy(buf[:], base[:])
	binary.BigEndian.PutUint64(buf[len(base):], uint64(begin))
	binary.BigEndian.PutUint64(buf[len(base)+8:], uint64(index))
	sum := sha256.Sum256(buf[:])
	var id distributedtxn.ID
	copy(id[:], sum[:])
	if id.IsZero() {
		id[0] = 1
	}
	return id
}

// settleReclaimedCreation handles a creation of transaction owner that a
// reclaim floor refused. It reports true when the creation is reissued
// with a raised creation begin (the transaction holds a staging record).
// Otherwise it returns the error to surface: a read-timestamp-only conflict
// at the floor for a transaction without a record, so its single-group
// commit retries at a commit timestamp above the floor, or a serialization
// failure when the record has left staging.
func (s *ReplicatedShardParticipantStore) settleReclaimedCreation(
	ctx context.Context,
	owner distributedtxn.ID,
	floor int64,
	groupID uint64,
	key []byte,
) (bool, error) {
	raised, err := s.raiseTxnCreationBegin(ctx, owner, floor)
	switch {
	case err != nil:
		return false, errors.Join(distributedtxn.ErrSerializationFailure, err)
	case raised:
		return true, nil
	}
	return false, &distributedtxn.WriteConflictError{
		GroupID: groupID, Key: bytes.Clone(key),
		ConflictTS: hlc.Timestamp{WallTime: floor}, ReadTimestampOnly: true,
	}
}

// validateReadPage applies one check-only command. It reports retry when
// the catalog refreshed and the caller must rebuild against the new route.
func (s *ReplicatedShardParticipantStore) validateReadPage(
	authCtx context.Context,
	snapRef **Snapshot,
	groupID uint64,
	route ReplicatedRoute,
	owner distributedtxn.ID,
	base distributedtxn.ID,
	index int,
	commitTS hlc.Timestamp,
	scopes []distributedtxn.IntentScope,
	bucketBits uint8,
	batches []replication.RelationMutationBatch,
	rangeChecks []byte,
) (bool, error) {
	// The page carries the transaction's creation begin, which is also in
	// its identity: a page reissued under a raised begin is a new command.
	beginWall := s.txnCreationBegin(owner, commitTS)
	id := readValidatePageID(base, beginWall, index)
	pinDigest := s.deriveExecutionPinDigest(id)
	{
		mutationDigest := replication.TransactionEmptyMutationDigest()
		if len(batches) != 0 {
			var digErr error
			if mutationDigest, digErr = replication.TransactionMutationDigest(batches); digErr != nil {
				return false, digErr
			}
		}
		control := distributedtxn.ReplicatedCommand{
			Role:               distributedtxn.ReplicatedRoleTarget,
			Operation:          distributedtxn.ReplicatedApplySingleTarget,
			ID:                 id,
			ExpectedRevision:   1,
			PayloadKind:        distributedtxn.ReplicatedPayloadTargetStage,
			ControllerEpoch:    1,
			ExecutionPinDigest: pinDigest,
			BeginWall:          beginWall,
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
			return false, encErr
		}
		s.invokeBeforePropose(control.Operation, groupID, cmd)
		proposal, propErr := s.executor.Propose(authCtx, route, cmd)
		if propErr != nil {
			if next, ok := s.maybeRefresh(authCtx, *snapRef, propErr); ok {
				*snapRef = next
				return true, nil
			}
			if isReplicatedWriteConflictRefusal(propErr) {
				return false, distributedtxn.ErrSerializationFailure
			}
			return false, propErr
		}
		code, result, compErr := durableDistributedCompletion(cmd, control, proposal.Completion)
		if compErr != nil {
			return false, compErr
		}
		switch code {
		case replicatedstate.ResultApplied:
			return false, nil
		case replicatedstate.ResultTransactionReclaimed:
			// A check-only page writes nothing, so it is reissued under a
			// raised begin regardless of earlier attempts.
			return s.settleReclaimedCreation(authCtx, owner, result.Timestamp.WallTime, groupID, nil)
		case replicatedstate.ResultIntentBusy,
			replicatedstate.ResultIndexConflict,
			replicatedstate.ResultTransactionConflict,
			replicatedstate.ResultWrongShard:
			return false, distributedtxn.ErrSerializationFailure
		default:
			return false, fmt.Errorf("%w: unexpected read-validation result code %d", ErrReplicatedTransaction, code)
		}
	}
}

// PreparedTimestamp returns the validated Raft prepare vote without another RPC.
func (s *ReplicatedShardParticipantStore) PreparedTimestamp(groupID, txnID uint64) (hlc.Timestamp, error) {
	g := s.getOrCreateGroup(groupID)
	g.mu.RLock()
	defer g.mu.RUnlock()
	stage := g.stagedTxns[txnID]
	if stage == nil || stage.prepareTS.IsEmpty() {
		return hlc.Timestamp{}, ErrReplicatedTransaction
	}
	return stage.prepareTS, nil
}
