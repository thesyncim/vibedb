package shardservice

import (
	"bytes"
	"context"
	"errors"
	"math"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
)

// transaction executes the durable subset of the transaction protocol. Stage
// and lookup are safe independently of SQL publication. State transitions stay
// closed until commit proof and target apply are joined to the local SQL
// transaction boundary; accepting them earlier would permit partial commit.
func (c *shardConn) transaction(req *ShardRequest) *ShardResponse {
	tx := req.Transaction
	allowAccess := tx.Operation == TransactionAcquireReadFence
	if req.SQL != "" || len(req.Params) != 0 || req.GlobalIndexLookup.present() ||
		req.PrimaryKeyRead.present() || req.mutationCapturePresent() || req.DocumentScan.present() ||
		(!allowAccess && len(req.AccessScopes) != 0) ||
		(!allowAccess && req.BucketBits != 0) {
		return NewErrorResponse(ErrorMalformedRequest,
			"shardservice: a transaction command cannot also carry SQL or parameters")
	}
	if tx.Operation != TransactionLookupCoordinator &&
		tx.Operation != TransactionLookupTarget &&
		tx.Operation != TransactionReadTarget &&
		tx.Operation != TransactionReadManifestSegment &&
		tx.Operation != TransactionScanCoordinator &&
		req.ExecutionMode != ExecutionReadWrite {
		return NewErrorResponse(ErrorReadOnly,
			"shardservice: a transaction mutation requires read-write execution authority")
	}
	var (
		status distributedtxn.Status
		err    error
	)
	switch tx.Operation {
	case TransactionAcquireReadFence:
		if err := c.server.readFences.acquire(
			tx.ID, req.Deadline, req.BucketBits, req.AccessScopes,
		); err != nil {
			return transactionError(err)
		}
		conflict, err := c.server.journal.TargetBarrierConflict(
			req.BucketBits, req.AccessScopes,
		)
		if err != nil || conflict {
			_ = c.server.readFences.release(tx.ID)
			if err != nil {
				return transactionError(err)
			}
			return transactionError(errReadFenceBusy)
		}
		return CompletionResponse(0)
	case TransactionReleaseReadFence:
		if err := c.server.readFences.release(tx.ID); err != nil {
			return transactionError(err)
		}
		return CompletionResponse(0)
	case TransactionStageCoordinator:
		var targets [distributedtxn.MaxInlineTargets]distributedtxn.TransactionTargetRef
		record, openErr := distributedtxn.OpenCoordinatorInto(tx.Record, targets[:])
		if openErr != nil {
			return transactionError(openErr)
		}
		// The fixed-set protocol designates the first sorted participant as
		// coordinator, avoiding another identity field in every record.
		first := record.Targets[0]
		if string(first.Distribution) != string(req.Distribution) ||
			string(first.Shard) != string(req.Shard) ||
			first.RoutingVersion != uint64(req.RoutingVersion) ||
			first.AllocationGeneration != uint64(req.AllocationGeneration) ||
			first.OwnershipEpoch != uint64(req.OwnershipEpoch) {
			return transactionError(distributedtxn.ErrJournalConflict)
		}
		status, err = c.server.journal.StageCoordinator(tx.Record)
	case TransactionStageTarget:
		var scopes [distributedtxn.MaxIntentScopes]distributedtxn.IntentScope
		record, openErr := distributedtxn.OpenTargetInto(tx.Record, scopes[:])
		if openErr != nil {
			return transactionError(openErr)
		}
		if record.RoutingVersion != uint64(req.RoutingVersion) ||
			record.AllocationGeneration != uint64(req.AllocationGeneration) ||
			record.OwnershipEpoch != uint64(req.OwnershipEpoch) {
			return transactionError(distributedtxn.ErrJournalConflict)
		}
		writeCtx, writeCancel := c.server.requestContext(req)
		writeToken, waitErr := c.server.readFences.enterTarget(
			writeCtx, record.BucketBits, record.IntentScopes,
		)
		if waitErr != nil {
			writeCancel()
			return classifyError(waitErr)
		}
		defer writeCancel()
		defer c.server.readFences.leaveTarget(writeToken)
		status, err = c.server.journal.StageTarget(tx.Record)
	case TransactionStageManifestCoordinator:
		return c.stageManifestCoordinator(req)
	case TransactionStageManifestSegment:
		return c.stageManifestSegment(req)
	case TransactionReadManifestSegment:
		return c.readManifestSegment(tx.ID, tx.SegmentIndex)
	case TransactionLookupCoordinator:
		return c.lookupCoordinator(tx.ID)
	case TransactionScanCoordinator:
		return c.scanCoordinator(tx.ID)
	case TransactionLookupTarget:
		return c.lookupTarget(tx.ID)
	case TransactionReadTarget:
		return c.readTarget(tx.ID)
	case TransactionPrepareTarget:
		return c.prepareTarget(req)
	case TransactionApplyTarget:
		return c.applyTarget(req)
	case TransactionCommitCoordinator:
		status, err = c.transitionCoordinator(
			tx.ID, tx.Revision, distributedtxn.CoordinatorCommitted)
	case TransactionAbortCoordinator:
		status, err = c.transitionCoordinator(
			tx.ID, tx.Revision, distributedtxn.CoordinatorAborted)
	case TransactionRecoveryLeaseCoordinator:
		var expired bool
		if status, expired, err = c.server.journal.RecoveryExpired(tx.ID, tx.Revision); err == nil {
			resp := transactionStatusResponse(status)
			resp.Transaction.RecoveryExpired = expired
			return resp
		}
	case TransactionAbortTarget:
		status, err = c.server.journal.AbortTarget(tx.ID, tx.Revision)
	case TransactionReleaseTarget:
		status, err = c.server.journal.TransitionTarget(
			tx.ID, tx.Revision, distributedtxn.TargetReleased,
		)
	case TransactionRetireCoordinator:
		status, err = c.server.journal.TransitionCoordinator(
			tx.ID, tx.Revision, distributedtxn.CoordinatorRetired,
		)
	default:
		return NewErrorResponse(ErrorMalformedRequest,
			"shardservice: transaction operation is not recognized")
	}
	if err != nil {
		return transactionError(err)
	}
	if status.CoordinatorState == distributedtxn.CoordinatorRetired ||
		status.TargetState == distributedtxn.TargetReleased {
		c.server.scheduleJournalCompaction()
	}
	return transactionStatusResponse(status)
}

func (c *shardConn) lookupCoordinator(id distributedtxn.ID) *ShardResponse {
	status, ok := c.server.journal.CoordinatorStatus(id)
	if !ok {
		return transactionError(distributedtxn.ErrJournalNotFound)
	}
	record, err := c.server.journal.CoordinatorStage(id)
	if err != nil {
		return transactionError(err)
	}
	return c.coordinatorResponse(id, status, record)
}

func (c *shardConn) scanCoordinator(after distributedtxn.ID) *ShardResponse {
	status, record, ok := c.server.journal.NextCoordinator(after)
	if !ok {
		return CompletionResponse(0)
	}
	return c.coordinatorResponse(status.ID, status, record)
}

func (c *shardConn) coordinatorResponse(id distributedtxn.ID, status distributedtxn.Status, record []byte) *ShardResponse {
	response := transactionStatusResponse(status)
	response.Transaction.Record = record
	if _, manifestErr := c.server.journal.ManifestCoordinator(id); manifestErr == nil {
		response.Transaction.RecordKind = TransactionRecordManifestCoordinator
	} else if errors.Is(manifestErr, distributedtxn.ErrJournalNotFound) {
		response.Transaction.RecordKind = TransactionRecordInlineCoordinator
	} else {
		return transactionError(manifestErr)
	}
	return response
}

func (c *shardConn) lookupTarget(id distributedtxn.ID) *ShardResponse {
	status, ok := c.server.journal.TargetStatus(id)
	if !ok {
		return transactionError(distributedtxn.ErrJournalNotFound)
	}
	revision, rowsAffected, applied, err := clusterdriver.DistributedTargetStatus(c.server.db.Core(), id)
	if err != nil {
		return transactionError(err)
	}
	if applied {
		if status.TargetState == distributedtxn.TargetPrepared && revision == status.Revision+1 {
			if repaired, transitionErr := c.server.journal.TransitionTarget(
				id, status.Revision, distributedtxn.TargetApplied,
			); transitionErr == nil {
				status = repaired
			}
		}
		validApplied := status.TargetState == distributedtxn.TargetApplied &&
			status.Revision == revision
		validReleased := status.TargetState == distributedtxn.TargetReleased &&
			status.Revision == revision+1
		if !validApplied && !validReleased {
			return transactionError(clusterdriver.ErrDistributedTransactionConflict)
		}
		resp := transactionStatusResponse(status)
		resp.RowsAffected = rowsAffected
		return resp
	}
	return transactionStatusResponse(status)
}

func (c *shardConn) readTarget(id distributedtxn.ID) *ShardResponse {
	response := c.lookupTarget(id)
	if response.Kind == ResponseError {
		return response
	}
	record, err := c.server.journal.TransactionTargetStage(id)
	if err != nil {
		return transactionError(err)
	}
	response.Transaction.Record = record
	response.Transaction.RecordKind = TransactionRecordTarget
	return response
}

func (c *shardConn) stageManifestSegment(req *ShardRequest) *ShardResponse {
	tx := req.Transaction
	if tx.manifestMeta == nil || !tx.manifestMeta.valid {
		meta, err := inspectTransactionManifestSegment(tx.ManifestSegment)
		if err != nil {
			return transactionError(err)
		}
		tx.manifestMeta = &meta
	}
	if tx.manifestMeta.index == 0 {
		return transactionError(distributedtxn.ErrJournalConflict)
	}
	scratch := transactionManifestScratchPool.Get()
	defer transactionManifestScratchPool.Put(scratch)
	if _, err := c.server.journal.StageManifestSegment(
		tx.ID, tx.ManifestSegment, scratch.targets[:], scratch.identities[:],
	); err != nil {
		return transactionError(err)
	}
	status, ok := c.server.journal.CoordinatorStatus(tx.ID)
	if !ok {
		return transactionError(distributedtxn.ErrJournalNotFound)
	}
	return transactionStatusResponse(status)
}

func (c *shardConn) stageManifestCoordinator(req *ShardRequest) *ShardResponse {
	tx := req.Transaction
	record, err := distributedtxn.OpenManifestCoordinator(tx.Record)
	if err != nil {
		return transactionError(err)
	}
	if tx.manifestMeta == nil || !tx.manifestMeta.valid {
		meta, inspectErr := inspectTransactionManifestFirstSegment(
			tx.ManifestSegment, record.Manifest)
		if inspectErr != nil {
			return transactionError(inspectErr)
		}
		tx.manifestMeta = &meta
	}
	meta := *tx.manifestMeta
	if string(meta.distribution[:meta.distributionLen]) != string(req.Distribution) ||
		string(meta.shard[:meta.shardLen]) != string(req.Shard) ||
		meta.routingVersion != uint64(req.RoutingVersion) ||
		meta.allocation != uint64(req.AllocationGeneration) ||
		meta.ownershipEpoch != uint64(req.OwnershipEpoch) {
		return transactionError(distributedtxn.ErrJournalConflict)
	}
	// Both records were fully authenticated above. The two fsyncs intentionally
	// leave a restart-safe incomplete staging coordinator if page-zero durability
	// has an outcome-unknown failure; exact retries converge through the journal.
	status, err := c.server.journal.StageManifestCoordinator(tx.Record)
	if err != nil {
		return transactionError(err)
	}
	scratch := transactionManifestScratchPool.Get()
	defer transactionManifestScratchPool.Put(scratch)
	if status.CoordinatorState != distributedtxn.CoordinatorStaging {
		page, pageErr := c.server.journal.ManifestPage(
			record.ID, 0, scratch.targets[:], scratch.identities[:])
		if pageErr == nil {
			if !bytes.Equal(page.Segment.Raw, tx.ManifestSegment) {
				return transactionError(distributedtxn.ErrJournalConflict)
			}
			return transactionStatusResponse(status)
		}
		// An incomplete segmented coordinator may be aborted before page zero is
		// durable. That terminal exact-stage retry converges to the abort; a
		// committed coordinator can never be missing its descriptor-bound page.
		if errors.Is(pageErr, distributedtxn.ErrJournalNotFound) &&
			status.CoordinatorState != distributedtxn.CoordinatorCommitted {
			return transactionStatusResponse(status)
		}
		return transactionError(pageErr)
	}
	if _, err = c.server.journal.StageManifestSegment(
		record.ID, tx.ManifestSegment, scratch.targets[:], scratch.identities[:],
	); err != nil {
		return transactionError(err)
	}
	return transactionStatusResponse(status)
}

func (c *shardConn) readManifestSegment(id distributedtxn.ID, index uint32) *ShardResponse {
	status, ok := c.server.journal.CoordinatorStatus(id)
	if !ok {
		return transactionError(distributedtxn.ErrJournalNotFound)
	}
	scratch := transactionManifestScratchPool.Get()
	defer transactionManifestScratchPool.Put(scratch)
	page, err := c.server.journal.ManifestPage(
		id, index, scratch.targets[:], scratch.identities[:])
	if err != nil {
		return transactionError(err)
	}
	response := transactionStatusResponse(status)
	response.Transaction.RecordKind = TransactionRecordManifestSegment
	response.Transaction.SegmentIndex = page.Segment.Index
	response.Transaction.Record = page.Segment.Raw
	return response
}

func (c *shardConn) transitionCoordinator(
	id distributedtxn.ID,
	expected uint64,
	next distributedtxn.CoordinatorState,
) (distributedtxn.Status, error) {
	if _, err := c.server.journal.ManifestCoordinator(id); err == nil {
		return c.server.journal.SealManifestCoordinator(id, expected, next)
	} else if !errors.Is(err, distributedtxn.ErrJournalNotFound) {
		return distributedtxn.Status{}, err
	}
	return c.server.journal.TransitionCoordinator(id, expected, next)
}

func (c *shardConn) applyTarget(req *ShardRequest) *ShardResponse {
	tx := req.Transaction
	status, ok := c.server.journal.TargetStatus(tx.ID)
	if !ok {
		return transactionError(distributedtxn.ErrJournalNotFound)
	}
	if (status.TargetState == distributedtxn.TargetApplied && status.Revision == tx.Revision+1) ||
		(status.TargetState == distributedtxn.TargetReleased && status.Revision == tx.Revision+2) {
		return c.lookupTarget(tx.ID)
	}
	if status.TargetState != distributedtxn.TargetPrepared || status.Revision != tx.Revision {
		return transactionError(distributedtxn.ErrJournalConflict)
	}
	if revision, rowsAffected, found, err := clusterdriver.DistributedTargetStatus(c.server.db.Core(), tx.ID); err != nil {
		return transactionError(err)
	} else if found {
		if revision != tx.Revision+1 {
			return transactionError(clusterdriver.ErrDistributedTransactionConflict)
		}
		_, _ = c.server.journal.TransitionTarget(
			tx.ID, tx.Revision, distributedtxn.TargetApplied,
		)
		status.Revision = revision
		status.TargetState = distributedtxn.TargetApplied
		resp := transactionStatusResponse(status)
		resp.RowsAffected = rowsAffected
		return resp
	}
	batch, err := c.targetBatch(tx.ID)
	if err != nil {
		return transactionError(err)
	}
	return c.executeTargetMutation(req, batch)
}

func (c *shardConn) prepareTarget(req *ShardRequest) *ShardResponse {
	tx := req.Transaction
	status, ok := c.server.journal.TargetStatus(tx.ID)
	if !ok {
		return transactionError(distributedtxn.ErrJournalNotFound)
	}
	if status.TargetState == distributedtxn.TargetPrepared && status.Revision == tx.Revision+1 {
		return transactionStatusResponse(status)
	}
	if status.TargetState != distributedtxn.TargetStaged || status.Revision != tx.Revision {
		return transactionError(distributedtxn.ErrJournalConflict)
	}
	batch, err := c.targetBatch(tx.ID)
	if err != nil {
		return transactionError(err)
	}
	if err := c.setExecutionLimits(c.server.resultLimits(req)); err != nil {
		return classifyError(err)
	}
	ctx, cancel := c.server.requestContext(req)
	defer cancel()
	if err := c.sess.Begin(ctx, sqldriver.TxOptions{Isolation: sqldriver.IsolationSerializable}); err != nil {
		return classifyError(err)
	}
	defer c.sess.Rollback(context.Background())
	if _, _, response := c.executeTargetStatements(ctx, batch); response != nil {
		return response
	}
	if err := c.sess.Rollback(ctx); err != nil {
		return classifyError(err)
	}
	status, err = c.server.journal.TransitionTarget(
		tx.ID, tx.Revision, distributedtxn.TargetPrepared,
	)
	if err != nil {
		return transactionError(err)
	}
	return transactionStatusResponse(status)
}

func (c *shardConn) targetBatch(id distributedtxn.ID) (MutationBatch, error) {
	raw, err := c.server.journal.TransactionTargetStage(id)
	if err != nil {
		return MutationBatch{}, err
	}
	var scopes [distributedtxn.MaxIntentScopes]distributedtxn.IntentScope
	record, err := distributedtxn.OpenTargetInto(raw, scopes[:])
	if err != nil {
		return MutationBatch{}, err
	}
	if distributedtxn.TargetDigest(
		record.BucketBits, record.IntentScopes, record.Mutation,
	) != record.MutationDigest {
		return MutationBatch{}, distributedtxn.ErrCorrupt
	}
	return OpenMutationBatch(record.Mutation)
}

func (c *shardConn) executeTargetMutation(
	outer *ShardRequest,
	batch MutationBatch,
) *ShardResponse {
	if err := c.setExecutionLimits(c.server.resultLimits(outer)); err != nil {
		return classifyError(err)
	}
	ctx, cancel := c.server.requestContext(outer)
	defer cancel()
	if err := c.sess.Begin(ctx, sqldriver.TxOptions{Isolation: sqldriver.IsolationSerializable}); err != nil {
		return classifyError(err)
	}
	defer c.sess.Rollback(context.Background())
	rowsAffected, invalidation, response := c.executeTargetStatements(ctx, batch)
	if response != nil {
		return response
	}
	affected, err := clusterdriver.CommitDistributedTarget(c.sess,
		ctx, outer.Transaction.ID, outer.Transaction.Revision, rowsAffected,
	)
	invalidation.apply(c.server)
	if err != nil {
		return classifyError(err)
	}
	status, err := c.server.journal.TransitionTarget(
		outer.Transaction.ID, outer.Transaction.Revision, distributedtxn.TargetApplied,
	)
	if err != nil {
		// SQL participant state is the atomic authority. A journal delta is a
		// compact recovery index and lookup repairs it after reopen.
		status = distributedtxn.Status{
			Role: distributedtxn.RoleTarget, ID: outer.Transaction.ID,
			Revision:    outer.Transaction.Revision + 1,
			TargetState: distributedtxn.TargetApplied,
		}
	}
	resp := transactionStatusResponse(status)
	resp.RowsAffected = affected
	return resp
}

func (c *shardConn) executeTargetStatements(
	ctx context.Context,
	batch MutationBatch,
) (int64, ftsInvalidationSet, *ShardResponse) {
	var rowsAffected int64
	var invalidation ftsInvalidationSet
	guardPending := false
	for {
		mutation, ok, err := batch.Next()
		if err != nil {
			return 0, ftsInvalidationSet{}, transactionError(err)
		}
		if !ok {
			break
		}
		if guardPending && mutation.Kind != MutationSQL {
			return 0, ftsInvalidationSet{}, transactionError(ErrMutationBatch)
		}
		if mutation.Kind == MutationPrimaryPrecondition {
			if err := c.sess.ValidatePrimaryDocumentDigests(
				ctx, mutation.Relation, mutation.PrimaryPath,
				mutation.ExpectedKeys, mutation.ExpectedDigests,
			); err != nil {
				return 0, ftsInvalidationSet{}, transactionError(err)
			}
			guardPending = true
			continue
		}
		if mutation.Kind == MutationPrimaryCheck {
			if err := c.sess.CheckPrimaryDocumentDigests(
				ctx, mutation.Relation, mutation.PrimaryPath,
				mutation.ExpectedKeys, mutation.ExpectedDigests,
			); err != nil {
				return 0, ftsInvalidationSet{}, transactionError(err)
			}
			continue
		}
		if mutation.Kind != MutationSQL {
			_, mutationErr := clusterdriver.ApplyGlobalIndexMutation(c.sess,
				ctx, mutation.Relation, mutation.IndexID, mutation.Incarnation,
				mutation.EntryKey, mutation.Value, mutation.LocatorCount,
				mutation.Unique, mutation.Kind == MutationGlobalIndexDelete,
			)
			if mutationErr != nil {
				return 0, ftsInvalidationSet{}, transactionError(mutationErr)
			}
			invalidation.addTable(mutation.Relation)
			continue
		}
		prep, _, release, err := c.prepareCached(
			ctx, mutation.SQL, mutation.ParamTypes, false,
		)
		if err != nil {
			return 0, ftsInvalidationSet{}, classifyError(err)
		}
		prepKind := prep.Kind()
		if prepKind == sqlast.KindSelect || prep.ReturnsRows() ||
			(guardPending && prepKind != sqlast.KindUpdate && prepKind != sqlast.KindDelete) {
			release()
			return 0, ftsInvalidationSet{}, NewErrorResponse(ErrorMalformedRequest,
				"shardservice: a distributed participant mutation must be non-row-returning DML")
		}
		result, execErr := prep.Exec(ctx, runtimeArgs(mutation.Params))
		release()
		if execErr != nil {
			return 0, ftsInvalidationSet{}, classifyError(execErr)
		}
		if table, ok := ftsMutationTargetTable(prepKind, mutation.SQL); ok {
			invalidation.addTable(table)
		} else {
			invalidation.markAll()
		}
		if result.RowsAffected < 0 || result.RowsAffected > math.MaxInt64-rowsAffected {
			return 0, ftsInvalidationSet{}, NewErrorResponse(ErrorResourceLimit,
				"shardservice: participant affected-row count overflow")
		}
		rowsAffected += result.RowsAffected
		guardPending = false
	}
	if guardPending {
		return 0, ftsInvalidationSet{}, transactionError(ErrMutationBatch)
	}
	return rowsAffected, invalidation, nil
}

func transactionStatusResponse(status distributedtxn.Status) *ShardResponse {
	resp := CompletionResponse(0)
	resp.Transaction.ID = status.ID
	resp.Transaction.Revision = status.Revision
	switch status.Role {
	case distributedtxn.RoleCoordinator:
		resp.Transaction.Role = TransactionRoleCoordinator
		resp.Transaction.CoordinatorState = status.CoordinatorState
	case distributedtxn.RoleTarget:
		resp.Transaction.Role = TransactionRoleTarget
		resp.Transaction.TargetState = status.TargetState
	}
	return resp
}

func transactionError(err error) *ShardResponse {
	if errors.Is(err, distributedtxn.ErrOutcomeUnknown) {
		return NewErrorResponse(ErrorCommitOutcomeUnknown, err.Error())
	}
	if errors.Is(err, distributedtxn.ErrJournalNotFound) {
		return NewErrorResponse(ErrorTransactionNotFound, err.Error())
	}
	if errors.Is(err, errReadFenceBusy) {
		return NewErrorResponse(ErrorReadFenceBusy, err.Error())
	}
	if errors.Is(err, errReadFenceCapacity) {
		return NewErrorResponse(ErrorResourceLimit, err.Error())
	}
	if errors.Is(err, durable.ErrBatchTooLarge) ||
		errors.Is(err, durable.ErrKeyTooLarge) ||
		errors.Is(err, durable.ErrDocumentTooLarge) ||
		errors.Is(err, sqldriver.ErrTransactionTooLarge) {
		return NewErrorResponse(ErrorResourceLimit, err.Error())
	}
	if errors.Is(err, distributedtxn.ErrJournalConflict) ||
		errors.Is(err, distributedtxn.ErrJournalBusy) ||
		errors.Is(err, distributedtxn.ErrInvalidState) ||
		errors.Is(err, sqldriver.ErrTransactionConflict) ||
		errors.Is(err, clusterdriver.ErrDistributedTransactionConflict) {
		return NewErrorResponse(ErrorTransactionConflict, err.Error())
	}
	return NewErrorResponse(ErrorMalformedRequest, err.Error())
}
