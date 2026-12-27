package replicatedstate

import (
	"bytes"
	"errors"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"math"
)

func planRequestLedgerExpirePlanning(
	plan requestLedgerCommandPlan,
	command requestledger.CommandView,
	rows requestLedgerRows,
	state State,
	clock hlc.Timestamp,
	snapshot pointSnapshot,
) (requestLedgerCommandPlan, error) {
	request, _ := command.PlanningExpiry()
	if rows.head.Revision == command.Revision && rows.head.Phase == requestledger.PhaseExpired &&
		rows.head.PlanBuildID == request.PlanBuildID &&
		rows.head.PlanBuildGeneration == request.BuildGeneration {
		return witnessedRequestLedgerApplied(plan, rows.head.Revision, rows.head.Phase, rows.headRaw, true), nil
	}
	if rows.head.Revision != command.ExpectedRevision || rows.head.Phase != requestledger.PhasePlanning ||
		state.Applied == math.MaxUint64 || request.ObservedAppliedIndex > state.Applied+1 {
		return witnessedRequestLedgerConflict(plan, rows.head.Revision, rows.head.Phase, rows.headRaw), nil
	}
	commitNanos := requestLedgerCommitClockNanos(clock)
	indexExpired := state.Applied+1 >= rows.head.PlanningLeaseExpiryIndex &&
		request.ObservedAppliedIndex >= rows.head.PlanningLeaseExpiryIndex
	clockExpired := rows.head.PlanningLeaseExpiryNanos != 0 &&
		commitNanos != 0 &&
		request.ObservedClockNanos >= rows.head.PlanningLeaseExpiryNanos &&
		request.ObservedClockNanos <= commitNanos
	if !indexExpired && !clockExpired {
		return witnessedRequestLedgerConflict(plan, rows.head.Revision, rows.head.Phase, rows.headRaw), nil
	}
	next, err := requestledger.MarkPlanningExpired(rows.head, request, command.Revision)
	if err != nil {
		return witnessedRequestLedgerConflict(plan, rows.head.Revision, rows.head.Phase, rows.headRaw), nil
	}
	materialized := materializedRequestLedgerRows(rows)
	beforeReserved, ok := requestLedgerReservedBytes(rows.head, materialized)
	if !ok {
		return plan, ErrStateCorrupt
	}
	afterReserved, ok := requestLedgerReservedBytes(next, materialized)
	if !ok {
		return plan, ErrStateCorrupt
	}
	plan.delta.reservedBytes += int64(afterReserved) - int64(beforeReserved)
	plan, err = deleteRequestLedgerPlanningExpiry(plan, rows.head, rows.home, snapshot)
	if err != nil {
		return plan, err
	}
	return replaceRequestLedgerHead(plan, rows, next)
}

// planRequestLedgerRetireExpiredPlanning settles a cleaned Expired head as
// not executed, leaving nothing to reclaim. In one batch it deletes the head
// row and the open-request row, releases every byte the head reserves, marks
// a sequenced request's issuer sequence GC-complete, and installs the
// request's prepaid ACK tombstone already collected (AckGCComplete, the head
// row's bytes reclaimed). Until this batch applies, the head is Expired and
// indexed, so a recovery driver that fails at any earlier step finds it again.
// From this apply on every command for the identity meets the tombstone, so
// RestartPlanning, a client ACK and a second Create are conflicts.
func planRequestLedgerRetireExpiredPlanning(
	plan requestLedgerCommandPlan,
	command requestledger.CommandView,
	rows requestLedgerRows,
	snapshot pointSnapshot,
) (requestLedgerCommandPlan, error) {
	if rows.head.Revision != command.ExpectedRevision || command.SubjectDigest != rows.head.PlanBuildID ||
		requestledger.ValidateRetireExpired(rows.head) != nil ||
		rows.pendingFound || rows.continuationFound || rows.terminalFound || rows.payloadBuildFound ||
		rows.preparedFound || rows.schemaPinFound {
		return witnessedRequestLedgerConflict(plan, rows.head.Revision, rows.head.Phase, rows.headRaw), nil
	}
	headKey := requestledger.AppendHeadKey(nil, rows.home, rows.head.KeyDigest)
	headBytes := uint64(len(headKey) + len(rows.headRaw))
	if prior, err := requestLedgerPriorBytes(snapshot, rows); err != nil || prior != headBytes {
		// A cleaned Expired head owns no row but itself.
		return plan, errors.Join(err, ErrStateCorrupt)
	}
	ack, err := requestledger.NewNotExecutedTombstone(rows.head, command.Revision, headBytes)
	if err != nil {
		return witnessedRequestLedgerConflict(plan, rows.head.Revision, rows.head.Phase, rows.headRaw), nil
	}
	encoded, err := requestledger.AppendAck(nil, ack)
	if err != nil {
		return plan, err
	}
	reserved, ok := requestLedgerReservedBytes(rows.head, materializedRequestLedgerRows(rows))
	ackKey := requestledger.AppendAckKey(nil, command.Home, command.KeyDigest)
	ackBytes := uint64(len(ackKey) + len(encoded))
	if !ok || reserved < ackBytes || reserved > math.MaxInt64 || headBytes > math.MaxInt64 {
		return plan, ErrStateCorrupt
	}
	openKey, err := requestledger.AppendOpenRequestKey(nil, rows.head.Key)
	if err != nil {
		return plan, errors.Join(err, ErrStateCorrupt)
	}
	if _, found, readErr := snapshot.appendRaw(nil, openKey); readErr != nil || !found {
		return plan, errors.Join(readErr, ErrStateCorrupt)
	}
	plan, err = planRequestLedgerSequencedAckGCComplete(plan, rows, ack, snapshot)
	if err != nil {
		return plan, err
	}
	plan.rows = append(plan.rows, newTransactionDelete(headKey), newTransactionDelete(openKey),
		newTransactionPut(ackKey, encoded))
	plan.delta.rows--
	plan.delta.residentBytes += int64(ackBytes) - int64(headBytes) - requestledger.OpenRequestResidentBytes
	plan.delta.ackRows++
	plan.delta.ackBytes += int64(ackBytes)
	plan.delta.reservedBytes -= int64(reserved)
	return witnessedRequestLedgerApplied(plan, ack.Revision, requestledger.PhaseAcked, encoded, false), nil
}

func (m *Machine) planRequestLedgerRestartPlanning(
	plan requestLedgerCommandPlan,
	command requestledger.CommandView,
	rows requestLedgerRows,
	state State,
	clock hlc.Timestamp,
	snapshot pointSnapshot,
) (requestLedgerCommandPlan, error) {
	request, _ := command.PlanningRestart()
	if rows.head.Revision == command.Revision && rows.head.Phase == requestledger.PhasePlanning &&
		rows.head.PlanBuildGeneration == request.NextGeneration &&
		rows.head.PlanBuildID == request.NextPlanBuildID &&
		rows.head.PlanningLeaseExpiryIndex == request.NextLeaseExpiryIndex {
		return witnessedRequestLedgerApplied(plan, rows.head.Revision, rows.head.Phase, rows.headRaw, true), nil
	}
	if rows.head.Revision != command.ExpectedRevision || rows.head.Phase != requestledger.PhaseExpired ||
		state.Applied >= math.MaxUint64-rows.head.PlanningLeaseSpan-1 ||
		request.ObservedAppliedIndex > state.Applied+1 ||
		request.NextLeaseExpiryIndex != state.Applied+1+rows.head.PlanningLeaseSpan {
		return witnessedRequestLedgerConflict(plan, rows.head.Revision, rows.head.Phase, rows.headRaw), nil
	}
	next, err := requestledger.RestartPlanningAt(rows.head, request, command.Revision, requestLedgerCommitClockNanos(clock))
	if err != nil {
		return witnessedRequestLedgerConflict(plan, rows.head.Revision, rows.head.Phase, rows.headRaw), nil
	}
	materialized := materializedRequestLedgerRows(rows)
	beforeReserved, ok := requestLedgerReservedBytes(rows.head, materialized)
	if !ok {
		return plan, ErrStateCorrupt
	}
	afterReserved, ok := requestLedgerReservedBytes(next, materialized)
	if !ok || afterReserved < beforeReserved {
		return plan, ErrStateCorrupt
	}
	additional := afterReserved - beforeReserved
	// Restart re-inserts the planning-expiry row that ExpirePlanning deleted,
	// so its bytes are new resident state admitted under the same ordinary
	// capacity as the restored page reservation.
	consumed, ok := checkedRequestLedgerConsumption(
		state.RequestLedgerResidentBytes, state.RequestLedgerReservedBytes,
		additional+requestledger.PlanningExpiryReservationBytes,
	)
	ordinaryCapacity := m.options.RequestLedgerCapacityBytes - m.options.RequestLedgerCleanupReserveBytes
	if !ok || consumed > ordinaryCapacity {
		// Restart is a durable-state CAS, not a stateless Create. Leave the
		// compact expired fence intact and let the controller retry after
		// capacity is reclaimed.
		return witnessedRequestLedgerConflict(plan, rows.head.Revision, rows.head.Phase, rows.headRaw), nil
	}
	plan.delta.reservedBytes += int64(additional)
	plan, err = putRequestLedgerPlanningExpiry(plan, next, rows.home, snapshot, false)
	if err != nil {
		return plan, err
	}
	return replaceRequestLedgerHead(plan, rows, next)
}

func planRequestLedgerCleanupPlanning(
	plan requestLedgerCommandPlan,
	command requestledger.CommandView,
	rows requestLedgerRows,
	snapshot pointSnapshot,
) (requestLedgerCommandPlan, error) {
	request, _ := command.PlanningCleanup()
	if rows.head.Revision == command.Revision && rows.head.Phase == requestledger.PhaseExpired &&
		rows.head.PlanBuildGeneration == request.BuildGeneration && rows.head.PlanBuildID == request.PlanBuildID {
		return witnessedRequestLedgerApplied(plan, rows.head.Revision, rows.head.Phase, rows.headRaw, true), nil
	}
	if rows.head.Revision != command.ExpectedRevision || rows.head.Phase != requestledger.PhaseExpired {
		return witnessedRequestLedgerConflict(plan, rows.head.Revision, rows.head.Phase, rows.headRaw), nil
	}
	chunk, err := requestledger.PlanPlanningCleanup(rows.head, request)
	if err != nil {
		return witnessedRequestLedgerConflict(plan, rows.head.Revision, rows.head.Phase, rows.headRaw), nil
	}
	var reclaimed uint64
	for offset := uint64(0); offset < chunk.PageCount; offset++ {
		ordinal := chunk.FirstOrdinal + offset
		key := requestledger.AppendPlanPageKey(nil, command.Home, command.KeyDigest, ordinal)
		raw, found, readErr := snapshot.appendRaw(nil, key)
		if readErr != nil {
			return plan, readErr
		}
		page, openErr := requestledger.OpenPlanPage(raw)
		if !found || openErr != nil || page.KeyDigest != command.KeyDigest ||
			page.PlanRoot != rows.head.PlanRoot || page.Ordinal != ordinal ||
			page.Count != rows.head.PlanPageCount {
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
	if reclaimed != chunk.ReclaimedBytes {
		return plan, ErrStateCorrupt
	}
	next, err := requestledger.AdvancePlanningCleanup(rows.head, request, chunk, command.Revision)
	if err != nil {
		return witnessedRequestLedgerConflict(plan, rows.head.Revision, rows.head.Phase, rows.headRaw), nil
	}
	plan.delta.residentBytes -= int64(reclaimed)
	return replaceRequestLedgerHead(plan, rows, next)
}

func (m *Machine) planRequestLedgerCreate(
	plan requestLedgerCommandPlan,
	command requestledger.CommandView,
	state State,
	clock hlc.Timestamp,
	rows requestLedgerRows,
	snapshot pointSnapshot,
) (requestLedgerCommandPlan, error) {
	head, _ := command.Head()
	if rows.headFound {
		if rows.head.Revision == 1 && requestledger.SameCreateBytes(rows.headRaw, command.Payload) {
			plan.completion.PlanningLeaseExpiryIndex = rows.head.PlanningLeaseExpiryIndex
			return witnessedRequestLedgerApplied(plan, rows.head.Revision, rows.head.Phase, rows.headRaw, true), nil
		}
		return witnessedRequestLedgerConflict(plan, rows.head.Revision, rows.head.Phase, rows.headRaw), nil
	}
	if rows.pendingFound || rows.continuationFound || rows.terminalFound {
		return plan, ErrStateCorrupt
	}
	if state.Applied == math.MaxUint64 {
		plan.completion.ResultCode = ResultRequestLedgerCapacity
		plan.completion.Phase = requestledger.PhaseInvalid
		return plan, nil
	}
	materialized, materializeErr := requestledger.MaterializeCreateAt(head, state.Applied+1, requestLedgerCommitClockNanos(clock))
	if materializeErr != nil || materialized.PlanningLeaseGeneration != materialized.PlanBuildGeneration {
		plan.completion.ResultCode = ResultRequestLedgerCapacity
		plan.completion.Phase = requestledger.PhaseInvalid
		return plan, nil
	}
	head = materialized
	encoded, err := requestledger.AppendHead(nil, head)
	if err != nil {
		return plan, err
	}
	key := requestledger.AppendHeadKey(nil, command.Home, head.KeyDigest)
	resident := uint64(len(key) + len(encoded))
	var expiryKey, expiryRaw []byte
	if head.Phase == requestledger.PhasePlanning {
		expiry, expiryErr := requestledger.NewPlanningExpiryIndexRecord(head)
		if expiryErr != nil {
			return plan, errors.Join(expiryErr, ErrStateCorrupt)
		}
		expiryKey = requestledger.AppendPlanningExpiryKey(nil, expiry.ExpiryAppliedIndex, command.Home, head.KeyDigest)
		expiryRaw, expiryErr = requestledger.AppendPlanningExpiryIndex(nil, expiry)
		if expiryErr != nil || resident > math.MaxUint64-uint64(len(expiryKey)+len(expiryRaw)) {
			return plan, errors.Join(expiryErr, ErrAdmissionBound)
		}
		resident += uint64(len(expiryKey) + len(expiryRaw))
	}
	if !requestledger.PhaseOpen(head.Phase) {
		return plan, ErrStateCorrupt
	}
	openKey, openErr := requestledger.AppendOpenRequestKey(nil, head.Key)
	if openErr != nil || resident > math.MaxUint64-requestledger.OpenRequestResidentBytes {
		return plan, errors.Join(openErr, ErrStateCorrupt)
	}
	resident += requestledger.OpenRequestResidentBytes
	_, reserved, reservationErr := requestledger.Reservation(head)
	if reservationErr != nil || resident > math.MaxUint64-reserved {
		return plan, ErrAdmissionBound
	}
	consumed, ok := checkedRequestLedgerConsumption(state.RequestLedgerResidentBytes,
		state.RequestLedgerReservedBytes, resident+reserved)
	ordinaryCapacity := m.options.RequestLedgerCapacityBytes - m.options.RequestLedgerCleanupReserveBytes
	if !ok || consumed > ordinaryCapacity {
		plan.completion.ResultCode = ResultRequestLedgerCapacity
		plan.completion.Phase = requestledger.PhaseInvalid
		return plan, nil
	}
	plan.rows = append(plan.rows, newTransactionPut(key, encoded))
	if len(expiryKey) != 0 {
		plan.rows = append(plan.rows, newTransactionPut(expiryKey, expiryRaw))
	}
	plan.rows = append(plan.rows, newTransactionPut(openKey, requestLedgerOpenRequestValue[:]))
	plan.delta = requestLedgerStateDelta{rows: int64(len(plan.rows)), residentBytes: int64(resident), reservedBytes: int64(reserved)}
	plan = witnessedRequestLedgerApplied(plan, head.Revision, head.Phase, encoded, false)
	plan.completion.PlanningLeaseExpiryIndex = head.PlanningLeaseExpiryIndex
	return m.planRequestLedgerSequencedCreate(plan, command, head, state, snapshot)
}

func planRequestLedgerAppendPages(
	plan requestLedgerCommandPlan,
	command requestledger.CommandView,
	rows requestLedgerRows,
	applied uint64,
	clock hlc.Timestamp,
	snapshot pointSnapshot,
) (requestLedgerCommandPlan, error) {
	pages, _ := command.Pages()
	if rows.head.Revision == command.Revision {
		// Exact duplicate proof is the already-published head chain plus every
		// immutable page byte in this batch. A changed page at one revision is a
		// conflict, never a silent duplicate.
		iter := pages.Iter()
		for {
			page, _, present := iter.Next()
			if !present {
				break
			}
			encoded, err := requestledger.AppendPlanPage(nil, page)
			if err != nil {
				return plan, err
			}
			key := requestledger.AppendPlanPageKey(nil, command.Home, command.KeyDigest, page.Ordinal)
			stored, found, err := snapshot.appendRaw(nil, key)
			if err != nil {
				return plan, err
			}
			if !found || !bytes.Equal(stored, encoded) {
				return witnessedRequestLedgerConflict(plan, rows.head.Revision, rows.head.Phase, rows.headRaw), nil
			}
		}
		if command.Seal != (rows.head.Phase == requestledger.PhaseSealed) {
			return witnessedRequestLedgerConflict(plan, rows.head.Revision, rows.head.Phase, rows.headRaw), nil
		}
		return witnessedRequestLedgerApplied(plan, rows.head.Revision, rows.head.Phase, rows.headRaw, true), nil
	}
	if rows.head.Revision != command.ExpectedRevision || rows.head.Phase != requestledger.PhasePlanning {
		return witnessedRequestLedgerConflict(plan, rows.head.Revision, rows.head.Phase, rows.headRaw), nil
	}
	next, err := requestledger.AdvanceHeadPageBatchWithLease(
		rows.head, pages, command.Revision, command.Seal, applied, requestLedgerCommitClockNanos(clock),
	)
	if err != nil {
		return witnessedRequestLedgerConflict(plan, rows.head.Revision, rows.head.Phase, rows.headRaw), nil
	}
	beforeReserved, ok := requestLedgerReservedBytes(rows.head, requestLedgerMaterialized{})
	if !ok {
		return plan, ErrStateCorrupt
	}
	afterReserved, ok := requestLedgerReservedBytes(next, requestLedgerMaterialized{})
	if !ok {
		return plan, ErrStateCorrupt
	}
	iter := pages.Iter()
	for added := uint64(0); added < pages.Count(); added++ {
		page, _, present := iter.Next()
		if !present {
			return plan, ErrStateCorrupt
		}
		encoded, err := requestledger.AppendPlanPage(nil, page)
		if err != nil {
			return plan, err
		}
		key := requestledger.AppendPlanPageKey(nil, command.Home, command.KeyDigest, page.Ordinal)
		_, found, err := snapshot.appendRaw(nil, key)
		if err != nil {
			return plan, err
		}
		if found {
			return plan, ErrStateCorrupt
		}
		plan.rows = append(plan.rows, newTransactionPut(key, encoded))
		plan.delta.rows++
		plan.delta.residentBytes += int64(len(key) + len(encoded))
	}
	plan.delta.reservedBytes += int64(afterReserved) - int64(beforeReserved)
	if command.Seal {
		plan, err = deleteRequestLedgerPlanningExpiry(plan, rows.head, rows.home, snapshot)
		if err != nil {
			return plan, err
		}
	} else if next.PlanningLeaseExpiryIndex != rows.head.PlanningLeaseExpiryIndex {
		plan, err = deleteRequestLedgerPlanningExpiry(plan, rows.head, rows.home, snapshot)
		if err != nil {
			return plan, err
		}
		plan, err = putRequestLedgerPlanningExpiry(plan, next, rows.home, snapshot, false)
		if err != nil {
			return plan, err
		}
	}
	return replaceRequestLedgerHead(plan, rows, next)
}

func planRequestLedgerSeal(plan requestLedgerCommandPlan, command requestledger.CommandView, rows requestLedgerRows, snapshot pointSnapshot) (requestLedgerCommandPlan, error) {
	if rows.head.Revision == command.Revision && rows.head.Phase == requestledger.PhaseSealed {
		return witnessedRequestLedgerApplied(plan, rows.head.Revision, rows.head.Phase, rows.headRaw, true), nil
	}
	if rows.head.Revision != command.ExpectedRevision {
		return witnessedRequestLedgerConflict(plan, rows.head.Revision, rows.head.Phase, rows.headRaw), nil
	}
	next, err := requestledger.SealHead(rows.head, command.Revision)
	if err != nil {
		return witnessedRequestLedgerConflict(plan, rows.head.Revision, rows.head.Phase, rows.headRaw), nil
	}
	plan, err = deleteRequestLedgerPlanningExpiry(plan, rows.head, rows.home, snapshot)
	if err != nil {
		return plan, err
	}
	return replaceRequestLedgerHead(plan, rows, next)
}

func deleteRequestLedgerPlanningExpiry(
	plan requestLedgerCommandPlan,
	head requestledger.HeadRecord,
	home requestledger.LedgerHome,
	snapshot pointSnapshot,
) (requestLedgerCommandPlan, error) {
	record, err := requestledger.NewPlanningExpiryIndexRecord(head)
	if err != nil {
		return plan, errors.Join(err, ErrStateCorrupt)
	}
	key := requestledger.AppendPlanningExpiryKey(nil, record.ExpiryAppliedIndex, home, head.KeyDigest)
	raw, found, err := snapshot.appendRaw(nil, key)
	if err != nil || !found {
		return plan, errors.Join(err, ErrStateCorrupt)
	}
	stored, openErr := requestledger.OpenPlanningExpiryIndex(raw)
	if openErr != nil || stored != record {
		return plan, errors.Join(openErr, ErrStateCorrupt)
	}
	plan.rows = append(plan.rows, newTransactionDelete(key))
	plan.delta.rows--
	plan.delta.residentBytes -= int64(len(key) + len(raw))
	return plan, nil
}

func putRequestLedgerPlanningExpiry(
	plan requestLedgerCommandPlan,
	head requestledger.HeadRecord,
	home requestledger.LedgerHome,
	snapshot pointSnapshot,
	exactDuplicate bool,
) (requestLedgerCommandPlan, error) {
	record, err := requestledger.NewPlanningExpiryIndexRecord(head)
	if err != nil {
		return plan, errors.Join(err, ErrStateCorrupt)
	}
	key := requestledger.AppendPlanningExpiryKey(nil, record.ExpiryAppliedIndex, home, head.KeyDigest)
	if _, found, readErr := snapshot.appendRaw(nil, key); readErr != nil || found != exactDuplicate {
		return plan, errors.Join(readErr, ErrStateCorrupt)
	}
	raw, err := requestledger.AppendPlanningExpiryIndex(nil, record)
	if err != nil {
		return plan, err
	}
	plan.rows = append(plan.rows, newTransactionPut(key, raw))
	plan.delta.rows++
	plan.delta.residentBytes += int64(len(key) + len(raw))
	return plan, nil
}
