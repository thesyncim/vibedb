package gateway

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/shardservice"
)

func reserveLocalIntents(
	snap *Snapshot,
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
				if uqErr := checkLocalUniqueGlobalIndexConflictForIntents(snap, g, ks, txnID, rk, intents); uqErr != nil {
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
				if uqErr := checkLocalUniqueGlobalIndexConflict(snap, g, ks, txnID, intent); uqErr != nil {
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

func releaseLocalIntents(g *replicatedParticipantGroup, txnID uint64, intents []distributedtxn.WriteIntent) {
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
	if err := reserveLocalIntents(snap, g, groupID, txnID, readTS, commitTS, nil, intents); err != nil {
		g.mu.Lock()
		g.stagedTxns[txnID] = &replicatedStagedTxn{txnID: txnID, stagedRPC: false}
		g.mu.Unlock()
		return err
	}

	abortLocalStage := func() {
		releaseLocalIntents(g, txnID, intents)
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
				if uqErr := checkPreImageUniqueGlobalIndexConflict(snap, intent, obs, pre); uqErr != nil {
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
	defer releaseTxnReadLog(txnReads)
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

	priorUnknown := false
	for attempt := 0; attempt <= defaultMaxRetries; attempt++ {
		route, routeErr := s.resolveRoute(snap, groupID)
		if routeErr != nil {
			abortLocalStage()
			return routeErr
		}
		batches, scopes, bucketBits, meta, buildErr := s.buildTargetMutations(snap, intents, nil, txnReads, preImages)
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
			releaseTxnReadLog(txnReads)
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

	for attempt := 0; attempt <= defaultMaxRetries; attempt++ {
		route, routeErr := s.resolveRoute(snap, groupID)
		if routeErr != nil {
			return routeErr
		}
		batches, scopes, bucketBits, meta, buildErr := s.buildTargetMutations(snap, nil, remoteCheck, txnReads, nil)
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
	if prevCommit, resolved := g.resolvedTxns[txnID]; resolved && prevCommit == commit {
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
	fenceBegin := max(cmp.Or(stagedCommitTS(staged), commitTS).WallTime, s.txnCreationBegin(id, hlc.Timestamp{}))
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
			g.raiseCommitFloorLocked(cmp.Or(commitTS, stagedCommitTS(staged)))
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

func stagedCommitTS(staged *replicatedStagedTxn) hlc.Timestamp {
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
	if err := reserveLocalIntents(snap, g, groupID, txnID, readTS, commitTS, readKeys, intents); err != nil {
		return err
	}
	committed := false
	handOff := false
	var txnReads *txnReadLog
	readsTaken := false
	defer func() {
		if !committed {
			releaseLocalIntents(g, txnID, intents)
		}
		if handOff {
			// The two-phase path validates the same reads.
			g.mu.Lock()
			g.restoreTxnReadsLocked(txnID, txnReads)
			g.mu.Unlock()
			return
		}
		if readsTaken {
			releaseTxnReadLog(txnReads)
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
				if uqErr := checkPreImageUniqueGlobalIndexConflict(snap, intent, obs, pre); uqErr != nil {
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

	priorUnknown := false
	for attempt := 0; attempt <= defaultMaxRetries; attempt++ {
		route, routeErr := s.resolveRoute(snap, groupID)
		if routeErr != nil {
			return routeErr
		}
		batches, scopes, bucketBits, meta, buildErr := s.buildTargetMutations(snap, intents, readKeys, txnReads, preImages)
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
		if pages, splitErr := splitTargetPages(batches); splitErr != nil {
			return splitErr
		} else if len(pages) > 1 {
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
