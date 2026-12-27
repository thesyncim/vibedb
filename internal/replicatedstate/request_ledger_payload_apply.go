package replicatedstate

import (
	"bytes"
	"errors"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"math"
)

func planRequestLedgerPutPending(plan requestLedgerCommandPlan, command requestledger.CommandView, rows requestLedgerRows) (requestLedgerCommandPlan, error) {
	pendingView, _ := command.Pending()
	pending := pendingView.Record()
	if rows.head.Revision == command.Revision && rows.pendingFound && bytes.Equal(rows.pendingRaw, pendingView.Bytes()) {
		return witnessedRequestLedgerApplied(plan, rows.head.Revision, rows.head.Phase, rows.pendingRaw, true), nil
	}
	if rows.head.Revision != command.ExpectedRevision || rows.pendingFound || rows.head.Phase != requestledger.PhaseSealed {
		return witnessedRequestLedgerConflict(plan, rows.head.Revision, rows.head.Phase, rows.headRaw), nil
	}
	if pending.PayloadBuildDigest == (requestledger.Digest{}) {
		if rows.payloadBuildFound {
			return witnessedRequestLedgerConflict(plan, rows.head.Revision, rows.head.Phase, rows.headRaw), nil
		}
	} else if !rows.payloadBuildFound || rows.payloadBuild.Phase != requestledger.PayloadBuildSealed ||
		rows.payloadBuild.BuildDigest != pending.PayloadBuildDigest ||
		rows.payloadBuild.KeyDigest != rows.head.KeyDigest ||
		rows.payloadBuild.RequestDigest != rows.head.RequestDigest ||
		rows.payloadBuild.PlanRoot != rows.head.PlanRoot ||
		rows.payloadBuild.PriorContinuationDigest != rows.head.ContinuationDigest ||
		rows.payloadBuild.WaveOrdinal != rows.head.NextStepOrdinal ||
		!requestLedgerPendingDynamicBounds(pending, rows.payloadBuild) {
		return witnessedRequestLedgerConflict(plan, rows.head.Revision, rows.head.Phase, rows.headRaw), nil
	}
	next, err := requestledger.InstallPendingWave(rows.head, pending, rows.payloadBuild)
	if err != nil {
		return witnessedRequestLedgerConflict(plan, rows.head.Revision, rows.head.Phase, rows.headRaw), nil
	}
	materialized := requestLedgerMaterialized{continuationBytes: len(rows.continuationRaw)}
	beforeReserved, ok := requestLedgerReservedBytes(rows.head, materialized)
	if !ok {
		return plan, ErrStateCorrupt
	}
	materialized.pendingBytes = len(pendingView.Bytes())
	afterReserved, ok := requestLedgerReservedBytes(next, materialized)
	if !ok {
		return plan, ErrStateCorrupt
	}
	key := requestledger.AppendPendingKey(nil, command.Home, pending.KeyDigest)
	plan.rows = append(plan.rows, newTransactionPut(key, pendingView.Bytes()))
	plan.delta.rows++
	plan.delta.residentBytes += int64(len(key) + len(pendingView.Bytes()))
	plan.delta.reservedBytes += int64(afterReserved) - int64(beforeReserved)
	return replaceRequestLedgerHead(plan, rows, next)
}

func planRequestLedgerBeginPayload(plan requestLedgerCommandPlan, command requestledger.CommandView, rows requestLedgerRows) (requestLedgerCommandPlan, error) {
	build, _ := command.PayloadBuild()
	if rows.payloadBuildFound {
		if bytes.Equal(rows.payloadBuildRaw, command.Payload) {
			return witnessedRequestLedgerApplied(plan, rows.payloadBuild.Revision, rows.head.Phase, rows.payloadBuildRaw, true), nil
		}
		return witnessedRequestLedgerConflict(plan, rows.payloadBuild.Revision, rows.head.Phase, rows.payloadBuildRaw), nil
	}
	if rows.head.Phase != requestledger.PhaseSealed || rows.pendingFound ||
		build.KeyDigest != rows.head.KeyDigest || build.RequestDigest != rows.head.RequestDigest ||
		build.PlanRoot != rows.head.PlanRoot || build.PriorContinuationDigest != rows.head.ContinuationDigest ||
		build.WaveOrdinal != rows.head.NextStepOrdinal || build.Phase != requestledger.PayloadBuildStaging ||
		build.Revision != command.Revision || build.TotalBytes > rows.head.MaxActivePayloadBytes ||
		build.ChunkCount > rows.head.MaxActivePayloadChunks {
		return witnessedRequestLedgerConflict(plan, rows.head.Revision, rows.head.Phase, rows.headRaw), nil
	}
	key := requestledger.AppendPayloadBuildKey(nil, command.Home, command.KeyDigest)
	rowBytes := len(key) + len(command.Payload)
	plan.rows = append(plan.rows, newTransactionPut(key, command.Payload))
	plan.delta.rows++
	plan.delta.residentBytes += int64(rowBytes)
	plan.delta.reservedBytes -= int64(rowBytes)
	return witnessedRequestLedgerApplied(plan, build.Revision, rows.head.Phase, command.Payload, false), nil
}

func planRequestLedgerStagePayload(plan requestLedgerCommandPlan, command requestledger.CommandView, rows requestLedgerRows, snapshot pointSnapshot) (requestLedgerCommandPlan, error) {
	chunk, _ := command.PayloadChunk()
	chunkKey := requestledger.AppendPayloadChunkKey(nil, command.Home, command.KeyDigest, chunk.ContentRoot, chunk.Ordinal)
	storedChunk, chunkFound, err := snapshot.appendRaw(nil, chunkKey)
	if err != nil {
		return plan, err
	}
	if rows.payloadBuildFound && rows.payloadBuild.Revision == command.Revision {
		if chunkFound && bytes.Equal(storedChunk, command.Payload) &&
			rows.payloadBuild.BuildDigest == chunk.BuildDigest &&
			rows.payloadBuild.NextChunkOrdinal == chunk.Ordinal+1 && rows.payloadBuild.Chain == chunk.Chain {
			return witnessedRequestLedgerApplied(plan, rows.payloadBuild.Revision, rows.head.Phase, rows.payloadBuildRaw, true), nil
		}
		return witnessedRequestLedgerConflict(plan, rows.payloadBuild.Revision, rows.head.Phase, rows.payloadBuildRaw), nil
	}
	if !rows.payloadBuildFound || chunkFound || rows.payloadBuild.Revision != command.ExpectedRevision ||
		rows.payloadBuild.BuildDigest != command.SubjectDigest {
		if rows.payloadBuildFound {
			return witnessedRequestLedgerConflict(plan, rows.payloadBuild.Revision, rows.head.Phase, rows.payloadBuildRaw), nil
		}
		return witnessedRequestLedgerConflict(plan, rows.head.Revision, rows.head.Phase, rows.headRaw), nil
	}
	next, err := requestledger.AdvancePayloadBuild(rows.payloadBuild, chunk, command.Revision)
	if err != nil {
		return witnessedRequestLedgerConflict(plan, rows.payloadBuild.Revision, rows.head.Phase, rows.payloadBuildRaw), nil
	}
	nextRaw, err := requestledger.AppendPayloadBuild(nil, next)
	if err != nil {
		return plan, err
	}
	buildKey := requestledger.AppendPayloadBuildKey(nil, command.Home, command.KeyDigest)
	rowBytes := len(chunkKey) + len(command.Payload)
	plan.rows = append(plan.rows, newTransactionPut(chunkKey, command.Payload), newTransactionPut(buildKey, nextRaw))
	plan.delta.rows++
	plan.delta.residentBytes += int64(rowBytes + len(nextRaw) - len(rows.payloadBuildRaw))
	plan.delta.reservedBytes -= int64(rowBytes)
	return witnessedRequestLedgerApplied(plan, next.Revision, rows.head.Phase, nextRaw, false), nil
}

func planRequestLedgerSealPayload(plan requestLedgerCommandPlan, command requestledger.CommandView, rows requestLedgerRows) (requestLedgerCommandPlan, error) {
	desired, _ := command.PayloadBuild()
	if rows.payloadBuildFound && rows.payloadBuild.Revision == command.Revision {
		if bytes.Equal(rows.payloadBuildRaw, command.Payload) {
			return witnessedRequestLedgerApplied(plan, rows.payloadBuild.Revision, rows.head.Phase, rows.payloadBuildRaw, true), nil
		}
		return witnessedRequestLedgerConflict(plan, rows.payloadBuild.Revision, rows.head.Phase, rows.payloadBuildRaw), nil
	}
	if !rows.payloadBuildFound || rows.payloadBuild.Revision != command.ExpectedRevision ||
		rows.payloadBuild.BuildDigest != command.SubjectDigest {
		if rows.payloadBuildFound {
			return witnessedRequestLedgerConflict(plan, rows.payloadBuild.Revision, rows.head.Phase, rows.payloadBuildRaw), nil
		}
		return witnessedRequestLedgerConflict(plan, rows.head.Revision, rows.head.Phase, rows.headRaw), nil
	}
	next, err := requestledger.SealPayloadBuild(rows.payloadBuild, command.Revision)
	if err != nil || next != desired {
		return witnessedRequestLedgerConflict(plan, rows.payloadBuild.Revision, rows.head.Phase, rows.payloadBuildRaw), nil
	}
	key := requestledger.AppendPayloadBuildKey(nil, command.Home, command.KeyDigest)
	plan.rows = append(plan.rows, newTransactionPut(key, command.Payload))
	plan.delta.residentBytes += int64(len(command.Payload) - len(rows.payloadBuildRaw))
	return witnessedRequestLedgerApplied(plan, next.Revision, rows.head.Phase, command.Payload, false), nil
}

func requestLedgerPendingDynamicBounds(pending requestledger.PendingWaveRecord, build requestledger.PayloadBuildRecord) bool {
	for i := range pending.Steps {
		step := &pending.Steps[i]
		if step.TargetSource == requestledger.PayloadSourceDynamic &&
			(step.TargetOffset >= build.TotalBytes || step.TargetLength > build.TotalBytes-step.TargetOffset) {
			return false
		}
		if step.CommandSource == requestledger.PayloadSourceDynamic &&
			(step.CommandOffset >= build.TotalBytes || step.CommandLength > build.TotalBytes-step.CommandOffset) {
			return false
		}
	}
	return true
}

func planRequestLedgerAdvance(plan requestLedgerCommandPlan, command requestledger.CommandView, rows requestLedgerRows) (requestLedgerCommandPlan, error) {
	continuation, _ := command.Continuation()
	if rows.head.Revision == command.Revision && !rows.pendingFound && rows.continuationFound &&
		requestledger.SameContinuation(rows.continuation, continuation) {
		return witnessedRequestLedgerApplied(plan, rows.head.Revision, rows.head.Phase, rows.continuationRaw, true), nil
	}
	if rows.head.Revision != command.ExpectedRevision || !rows.pendingFound {
		return witnessedRequestLedgerConflict(plan, rows.head.Revision, rows.head.Phase, rows.headRaw), nil
	}
	var next requestledger.HeadRecord
	var err error
	if rows.pending.PayloadBuildDigest != (requestledger.Digest{}) {
		if !rows.payloadBuildFound || rows.payloadBuild.BuildDigest != rows.pending.PayloadBuildDigest {
			return witnessedRequestLedgerConflict(plan, rows.head.Revision, rows.head.Phase, rows.headRaw), nil
		}
		next, err = requestledger.AdvancePendingWithBuild(
			rows.head, rows.pending, continuation, rows.payloadBuild,
		)
	} else {
		if rows.payloadBuildFound {
			return witnessedRequestLedgerConflict(plan, rows.head.Revision, rows.head.Phase, rows.headRaw), nil
		}
		next, err = requestledger.AdvancePending(rows.head, rows.pending, continuation)
	}
	if err != nil {
		return witnessedRequestLedgerConflict(plan, rows.head.Revision, rows.head.Phase, rows.headRaw), nil
	}
	payloadResident := next.CleanupPayloadBytes
	materialized := requestLedgerMaterialized{
		pendingBytes: len(rows.pendingRaw), continuationBytes: len(rows.continuationRaw),
		payloadResident: payloadResident,
	}
	beforeReserved, ok := requestLedgerReservedBytes(rows.head, materialized)
	if !ok {
		return plan, ErrStateCorrupt
	}
	materialized.pendingBytes = 0
	materialized.continuationBytes = len(command.Payload)
	afterReserved, ok := requestLedgerReservedBytes(next, materialized)
	if !ok {
		return plan, ErrStateCorrupt
	}
	pendingKey := requestledger.AppendPendingKey(nil, command.Home, command.KeyDigest)
	continuationKey := requestledger.AppendContinuationKey(nil, command.Home, command.KeyDigest)
	plan.rows = append(plan.rows, newTransactionDelete(pendingKey), newTransactionPut(continuationKey, command.Payload))
	plan.delta.rows--
	plan.delta.residentBytes -= int64(len(pendingKey) + len(rows.pendingRaw))
	if rows.continuationFound {
		plan.delta.residentBytes += int64(len(command.Payload) - len(rows.continuationRaw))
	} else {
		plan.delta.rows++
		plan.delta.residentBytes += int64(len(continuationKey) + len(command.Payload))
	}
	plan.delta.reservedBytes += int64(afterReserved) - int64(beforeReserved)
	return replaceRequestLedgerHead(plan, rows, next)
}

func planRequestLedgerCleanupPayload(
	plan requestLedgerCommandPlan,
	command requestledger.CommandView,
	rows requestLedgerRows,
	snapshot pointSnapshot,
) (requestLedgerCommandPlan, error) {
	request, _ := command.PayloadCleanup()
	if rows.head.Revision != command.ExpectedRevision || rows.pendingFound ||
		!rows.payloadBuildFound || rows.head.CleanupBuildDigest == (requestledger.Digest{}) ||
		rows.head.CleanupBuildDigest != request.BuildDigest ||
		rows.payloadBuild.BuildDigest != request.BuildDigest {
		return witnessedRequestLedgerConflict(plan, rows.head.Revision, rows.head.Phase, rows.headRaw), nil
	}
	chunk, err := requestledger.PlanPayloadCleanup(rows.head, request)
	if err != nil {
		return witnessedRequestLedgerConflict(plan, rows.head.Revision, rows.head.Phase, rows.headRaw), nil
	}
	var reclaimed uint64
	for offset := uint64(0); offset < chunk.ChunkCount; offset++ {
		ordinal := chunk.FirstOrdinal + offset
		key := requestledger.AppendPayloadChunkKey(
			nil, command.Home, command.KeyDigest, rows.payloadBuild.ContentRoot, ordinal,
		)
		raw, found, readErr := snapshot.appendRaw(nil, key)
		if readErr != nil {
			return plan, readErr
		}
		payload, openErr := requestledger.OpenPayloadChunk(raw)
		if !found || openErr != nil || payload.KeyDigest != command.KeyDigest ||
			payload.ContentRoot != rows.payloadBuild.ContentRoot ||
			payload.BuildDigest != rows.payloadBuild.BuildDigest || payload.Ordinal != ordinal {
			return plan, errors.Join(openErr, ErrStateCorrupt)
		}
		rowBytes := uint64(len(key) + len(raw))
		if reclaimed > math.MaxUint64-rowBytes {
			return plan, ErrStateCorrupt
		}
		reclaimed += rowBytes
		plan.rows = append(plan.rows, newTransactionDelete(key))
		plan.delta.rows--
	}
	if chunk.Final {
		key := requestledger.AppendPayloadBuildKey(nil, command.Home, command.KeyDigest)
		rowBytes := uint64(len(key) + len(rows.payloadBuildRaw))
		if reclaimed > math.MaxUint64-rowBytes {
			return plan, ErrStateCorrupt
		}
		reclaimed += rowBytes
		plan.rows = append(plan.rows, newTransactionDelete(key))
		plan.delta.rows--
	}
	if reclaimed != chunk.ReclaimedBytes || reclaimed > rows.head.CleanupPayloadBytes {
		return plan, ErrStateCorrupt
	}
	next, err := requestledger.AdvancePayloadCleanup(
		rows.head, request, chunk, command.Revision,
	)
	if err != nil {
		return witnessedRequestLedgerConflict(plan, rows.head.Revision, rows.head.Phase, rows.headRaw), nil
	}
	materialized := requestLedgerMaterialized{
		continuationBytes: len(rows.continuationRaw),
		payloadResident:   rows.head.CleanupPayloadBytes,
	}
	beforeReserved, ok := requestLedgerReservedBytes(rows.head, materialized)
	if !ok {
		return plan, ErrStateCorrupt
	}
	materialized.payloadResident = next.CleanupPayloadBytes
	afterReserved, ok := requestLedgerReservedBytes(next, materialized)
	if !ok {
		return plan, ErrStateCorrupt
	}
	plan.delta.residentBytes -= int64(reclaimed)
	plan.delta.reservedBytes += int64(afterReserved) - int64(beforeReserved)
	return replaceRequestLedgerHead(plan, rows, next)
}
