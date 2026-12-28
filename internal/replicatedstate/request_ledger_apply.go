package replicatedstate

import (
	"crypto/sha256"
	"errors"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"math"
)

var requestLedgerStateDigestDomain = []byte("vibedb/replicated-state/request-ledger-state\x00")
var errStopRequestLedgerGCScan = errors.New("replicatedstate: stop request-ledger GC scan")

type requestLedgerStateDelta struct {
	rows          int64
	residentBytes int64
	reservedBytes int64
	ackRows       int64
	ackBytes      int64
}

type requestLedgerCommandPlan struct {
	rows       []transactionRowMutation
	delta      requestLedgerStateDelta
	completion RequestLedgerCompletionResult
	pinDelta   executionPinStateDelta
	// sessions and sessionFence account the execution session a released
	// pin's holder used, which the release reclaims in the same entry.
	sessions     sessionReclaimCounts
	sessionFence sessionFenceDelta
}

// applyRequestLedgerSessionReclaim applies a ledger entry's session reclaim to
// next.
func (next *State) applyRequestLedgerSessionReclaim(plan requestLedgerCommandPlan) error {
	if err := next.applySessionReclaimCounts(plan.sessions); err != nil {
		return err
	}
	return next.applySessionFenceDelta(plan.sessionFence)
}

type requestLedgerRows struct {
	home              requestledger.LedgerHome
	headRaw           []byte
	pendingRaw        []byte
	continuationRaw   []byte
	terminalRaw       []byte
	ackRaw            []byte
	payloadBuildRaw   []byte
	preparedRaw       []byte
	schemaPinRaw      []byte
	head              requestledger.HeadRecord
	pending           requestledger.PendingWaveRecord
	continuation      requestledger.ContinuationRecord
	terminal          requestledger.TerminalRecord
	ack               requestledger.AckRecord
	payloadBuild      requestledger.PayloadBuildRecord
	prepared          requestledger.PreparedTerminalRecord
	schemaPin         requestledger.SchemaPinReleaseRecord
	headFound         bool
	pendingFound      bool
	continuationFound bool
	terminalFound     bool
	ackFound          bool
	payloadBuildFound bool
	preparedFound     bool
	schemaPinFound    bool
}

// clock is the commit clock after the applying entry; only the fused
// Create-and-Acquire reads it, for its pin lease.
func (m *Machine) planRequestLedgerCommand(
	outer replication.CommandView,
	applied uint64,
	clock hlc.Timestamp,
	state State,
	snapshot pointSnapshot,
) (requestLedgerCommandPlan, error) {
	plan := requestLedgerCommandPlan{}
	if outer.Kind() != replication.CommandRequestLedger ||
		!m.options.RequestLedgerRange.enabled() {
		return plan, ErrAdmissionBound
	}
	var stepScratch []requestledger.StepRef
	ledgerBytes := outer.RequestLedgerBytes()
	if len(ledgerBytes) > 8 && requestledger.Operation(ledgerBytes[8]) == requestledger.OperationPutPending {
		stepScratch = m.requestLedgerSteps[:]
	}
	command, err := outer.OpenRequestLedgerInto(stepScratch)
	if err != nil {
		return plan, err
	}
	plan.completion = RequestLedgerCompletionResult{
		Operation: command.Operation, ResultCode: ResultRequestLedgerConflict,
		KeyDigest: command.KeyDigest, RequestDigest: command.RequestDigest,
		PlanRoot: command.PlanRoot, RangeIdentity: command.ExpectedRangeIdentity,
	}
	if m.ledgerFrozen() || command.ExpectedRangeIdentity != m.options.RequestLedgerRange.Identity ||
		!m.options.RequestLedgerRange.contains(command.Home) {
		plan.completion.ResultCode = ResultRequestLedgerWrongRange
		return plan, nil
	}
	if command.Operation == requestledger.OperationAdvanceIssuerHighwater {
		return planRequestLedgerIssuerAdvance(plan, command, snapshot)
	}
	if command.Operation == requestledger.OperationOpenIssuerLane {
		return m.planRequestLedgerIssuerOpen(plan, command, state, snapshot)
	}
	storedPendingScratch := m.requestLedgerSteps[:]
	if command.Operation == requestledger.OperationPutPending {
		storedPendingScratch = nil
	}
	rows, err := readRequestLedgerRows(snapshot, command.Home, command.KeyDigest, storedPendingScratch)
	if err != nil {
		return plan, err
	}
	var key requestledger.RequestKey
	if command.Operation == requestledger.OperationCreate {
		head, ok := command.Head()
		if !ok {
			return plan, ErrStateCorrupt
		}
		key = head.Key
	} else if command.Operation == requestledger.OperationCreateAcquireExecutionPin {
		fused, _ := command.CreateAcquire()
		key = fused.Head.Key
	} else if rows.ackFound {
		key = rows.ack.Key
	} else if rows.headFound {
		key = rows.head.Key
	} else {
		// Absence is a normal CAS conflict. There is no full authenticated key
		// from which to manufacture range authority.
		plan.completion.ResultCode = ResultRequestLedgerNotFound
		return plan, nil
	}
	home, err := requestledger.Home(key)
	if err != nil {
		return plan, ErrStateCorrupt
	}
	if home != command.Home {
		plan.completion.ResultCode = ResultRequestLedgerWrongRange
		return plan, nil
	}
	if rows.ackFound {
		if rows.ack.KeyDigest != command.KeyDigest || rows.ack.RequestDigest != command.RequestDigest ||
			rows.ack.PlanRoot != command.PlanRoot {
			return ackConflict(plan, rows), nil
		}
		if command.Operation == requestledger.OperationGC {
			return planRequestLedgerGC(plan, command, rows, snapshot)
		}
		if command.Operation == requestledger.OperationRetireExpiredPlanning &&
			command.ExpectedRevision == rows.ack.TerminalRevision && command.Revision == rows.ack.Revision &&
			requestledger.ValidNotExecutedTombstone(rows.ack) {
			return witnessedRequestLedgerApplied(
				plan, rows.ack.Revision, requestledger.PhaseAcked, rows.ackRaw, true,
			), nil
		}
		if command.Operation == requestledger.OperationAck {
			request, ok := command.AckRequest()
			if ok && command.Revision == rows.ack.Revision &&
				request.TerminalRevision == rows.ack.TerminalRevision &&
				request.ResultDigest == rows.ack.ResultDigest &&
				requestledger.AckTokenDigest(request.AckToken) == rows.ack.AckTokenDigest {
				return witnessedRequestLedgerApplied(
					plan, rows.ack.Revision, requestledger.PhaseAcked, rows.ackRaw, true,
				), nil
			}
		}
		return ackConflict(plan, rows), nil
	}
	if command.Operation == requestledger.OperationCreate {
		return m.planRequestLedgerCreate(plan, command, state, clock, rows, snapshot)
	}
	if command.Operation == requestledger.OperationCreateAcquireExecutionPin {
		return m.planRequestLedgerCreateAcquire(plan, outer, command, state, rows, snapshot, applied, clock)
	}
	if !rows.headFound || rows.head.KeyDigest != command.KeyDigest ||
		rows.head.RequestDigest != command.RequestDigest || rows.head.PlanRoot != command.PlanRoot {
		if rows.headFound {
			return headConflict(plan, rows), nil
		}
		return plan, nil
	}

	switch command.Operation {
	case requestledger.OperationAppendPages:
		return planRequestLedgerAppendPages(plan, command, rows, applied, clock, snapshot)
	case requestledger.OperationSeal:
		return planRequestLedgerSeal(plan, command, rows, snapshot)
	case requestledger.OperationPutPending:
		return planRequestLedgerPutPending(plan, command, rows)
	case requestledger.OperationAdvance:
		return planRequestLedgerAdvance(plan, command, rows)
	case requestledger.OperationComplete:
		return planRequestLedgerComplete(plan, command, rows)
	case requestledger.OperationAck:
		return planRequestLedgerAck(plan, command, rows, snapshot)
	case requestledger.OperationGC:
		return planRequestLedgerGC(plan, command, rows, snapshot)
	case requestledger.OperationBeginPayloadBuild:
		return planRequestLedgerBeginPayload(plan, command, rows)
	case requestledger.OperationStagePayloadChunk:
		return planRequestLedgerStagePayload(plan, command, rows, snapshot)
	case requestledger.OperationSealPayload:
		return planRequestLedgerSealPayload(plan, command, rows)
	case requestledger.OperationCleanupPayload:
		return planRequestLedgerCleanupPayload(plan, command, rows, snapshot)
	case requestledger.OperationPrepareTerminal:
		return planRequestLedgerPrepareTerminal(plan, command, rows)
	case requestledger.OperationReleaseSchemaPin:
		return planRequestLedgerReleaseSchemaPin(plan, outer, command, rows, state, snapshot, applied)
	case requestledger.OperationExpirePlanning:
		return planRequestLedgerExpirePlanning(plan, command, rows, state, clock, snapshot)
	case requestledger.OperationRestartPlanning:
		return m.planRequestLedgerRestartPlanning(plan, command, rows, state, clock, snapshot)
	case requestledger.OperationCleanupPlanning:
		return planRequestLedgerCleanupPlanning(plan, command, rows, snapshot)
	case requestledger.OperationRetireExpiredPlanning:
		return planRequestLedgerRetireExpiredPlanning(plan, command, rows, snapshot)
	case requestledger.OperationStageSinglePayload:
		return planRequestLedgerFused(plan, command, rows, snapshot)
	case requestledger.OperationPrepareReleaseComplete:
		return planRequestLedgerPrepareReleaseComplete(plan, outer, command, rows, state, snapshot, applied)
	default:
		// The inner decoder has already accepted the canonical operation. A
		// newer-but-not-yet-integrated lifecycle operation must fail closed as
		// a durable CAS conflict; it must never poison every replica merely by
		// reaching the apply switch.
		return witnessedRequestLedgerConflict(
			plan, rows.head.Revision, rows.head.Phase, rows.headRaw,
		), nil
	}
}

func requestLedgerCommitClockNanos(clock hlc.Timestamp) uint64 {
	if clock.WallTime <= 0 {
		return 0
	}
	return uint64(clock.WallTime)
}

// requestLedgerOpenRequestValue is the constant open-request index value.
var requestLedgerOpenRequestValue = [requestledger.OpenRequestValueBytes]byte{requestledger.OpenRequestValueMarker}

// replaceRequestLedgerHead is the sole writer of an existing head. It keeps
// the open-request index exact in the same batch: the head leaving the open
// set (Complete, into PhaseTerminal) loses its row. No transition re-enters
// the open set; only Create inserts the row.
func replaceRequestLedgerHead(plan requestLedgerCommandPlan, rows requestLedgerRows, next requestledger.HeadRecord) (requestLedgerCommandPlan, error) {
	encoded, err := requestledger.AppendHead(nil, next)
	if err != nil {
		return plan, err
	}
	if wasOpen, isOpen := requestledger.PhaseOpen(rows.head.Phase), requestledger.PhaseOpen(next.Phase); wasOpen != isOpen {
		if next.Key != rows.head.Key {
			return plan, ErrStateCorrupt
		}
		openKey, keyErr := requestledger.AppendOpenRequestKey(nil, next.Key)
		if keyErr != nil {
			return plan, errors.Join(keyErr, ErrStateCorrupt)
		}
		if isOpen {
			// The phase grammar has no edge from Terminal or Acked back to an
			// open phase.
			return plan, ErrStateCorrupt
		}
		plan.rows = append(plan.rows, newTransactionDelete(openKey))
		plan.delta.rows--
		plan.delta.residentBytes -= requestledger.OpenRequestResidentBytes
	}
	key := requestledger.AppendHeadKey(nil, rows.home, next.KeyDigest)
	plan.rows = append(plan.rows, newTransactionPut(key, encoded))
	plan.delta.residentBytes += int64(len(encoded) - len(rows.headRaw))
	return witnessedRequestLedgerApplied(plan, next.Revision, next.Phase, encoded, false), nil
}

func witnessedRequestLedgerApplied(plan requestLedgerCommandPlan, revision uint64, phase requestledger.Phase, raw []byte, duplicate bool) requestLedgerCommandPlan {
	plan.completion.ResultCode = ResultApplied
	plan.completion.Revision = revision
	plan.completion.Phase = phase
	plan.completion.StateDigest = RequestLedgerStateDigest(raw)
	plan.completion.ExactDuplicate = duplicate
	return plan
}

func witnessedRequestLedgerConflict(plan requestLedgerCommandPlan, revision uint64, phase requestledger.Phase, raw []byte) requestLedgerCommandPlan {
	plan.completion.ResultCode = ResultRequestLedgerConflict
	plan.completion.Revision = revision
	plan.completion.Phase = phase
	plan.completion.StateDigest = RequestLedgerStateDigest(raw)
	return plan
}

// RequestLedgerStateDigest is the digest a ledger completion carries for the
// durable record its operation selected. A gateway that derived the same
// post-apply record recomputes it to learn that record without a read.
func RequestLedgerStateDigest(raw []byte) requestledger.Digest {
	hash := sha256.New()
	_, _ = hash.Write(requestLedgerStateDigestDomain)
	_, _ = hash.Write(raw)
	var digest requestledger.Digest
	_ = hash.Sum(digest[:0])
	return digest
}

func ackConflict(plan requestLedgerCommandPlan, rows requestLedgerRows) requestLedgerCommandPlan {
	return witnessedRequestLedgerConflict(plan, rows.ack.Revision, requestledger.PhaseAcked, rows.ackRaw)
}

func payloadBuildConflict(plan requestLedgerCommandPlan, rows requestLedgerRows) requestLedgerCommandPlan {
	return witnessedRequestLedgerConflict(plan, rows.payloadBuild.Revision, rows.head.Phase, rows.payloadBuildRaw)
}

func capacityRefusal(plan requestLedgerCommandPlan) requestLedgerCommandPlan {
	plan.completion.ResultCode = ResultRequestLedgerCapacity
	plan.completion.Phase = requestledger.PhaseInvalid
	return plan
}

func headConflict(plan requestLedgerCommandPlan, rows requestLedgerRows) requestLedgerCommandPlan {
	return witnessedRequestLedgerConflict(plan, rows.head.Revision, rows.head.Phase, rows.headRaw)
}

func applyReservedDelta(
	plan *requestLedgerCommandPlan,
	before, after requestledger.HeadRecord,
	matBefore, matAfter requestLedgerMaterialized,
) bool {
	beforeReserved, ok := requestLedgerReservedBytes(before, matBefore)
	if !ok {
		return false
	}
	afterReserved, ok := requestLedgerReservedBytes(after, matAfter)
	if !ok {
		return false
	}
	plan.delta.reservedBytes += int64(afterReserved) - int64(beforeReserved)
	return true
}

func readLedgerRow[T any](
	snapshot pointSnapshot, key []byte, open func([]byte) (T, error),
	keyOf func(T) requestledger.Digest, want requestledger.Digest,
) (T, []byte, bool, error) {
	var zero T
	raw, found, err := snapshot.appendRaw(nil, key)
	if err != nil || !found {
		return zero, raw, found, err
	}
	val, err := open(raw)
	if err != nil || keyOf(val) != want {
		return zero, nil, false, errors.Join(err, ErrStateCorrupt)
	}
	return val, raw, true, nil
}

func readRequestLedgerRows(snapshot pointSnapshot, home requestledger.LedgerHome, key requestledger.Digest, pendingScratch []requestledger.StepRef) (requestLedgerRows, error) {
	rows := requestLedgerRows{home: home}
	var err error
	if rows.ack, rows.ackRaw, rows.ackFound, err = readLedgerRow(snapshot, requestledger.AppendAckKey(nil, home, key), requestledger.OpenAck, func(r requestledger.AckRecord) requestledger.Digest { return r.KeyDigest }, key); err != nil {
		return rows, err
	}
	if rows.head, rows.headRaw, rows.headFound, err = readLedgerRow(snapshot, requestledger.AppendHeadKey(nil, home, key), requestledger.OpenHead, func(r requestledger.HeadRecord) requestledger.Digest { return r.KeyDigest }, key); err != nil {
		return rows, err
	}
	if rows.pendingRaw, rows.pendingFound, err = snapshot.appendRaw(nil, requestledger.AppendPendingKey(nil, home, key)); err != nil {
		return rows, err
	}
	if rows.pendingFound {
		if len(pendingScratch) == 0 {
			if openErr := requestledger.ValidatePendingWaveBytes(rows.pendingRaw); openErr != nil {
				return rows, errors.Join(openErr, ErrStateCorrupt)
			}
		} else {
			view, openErr := requestledger.OpenPendingWaveInto(rows.pendingRaw, pendingScratch)
			if openErr != nil || view.Key() != key {
				return rows, errors.Join(openErr, ErrStateCorrupt)
			}
			rows.pending = view.Record()
		}
	}
	if rows.continuation, rows.continuationRaw, rows.continuationFound, err = readLedgerRow(snapshot, requestledger.AppendContinuationKey(nil, home, key), requestledger.OpenContinuation, func(r requestledger.ContinuationRecord) requestledger.Digest { return r.KeyDigest }, key); err != nil {
		return rows, err
	}
	if rows.terminal, rows.terminalRaw, rows.terminalFound, err = readLedgerRow(snapshot, requestledger.AppendTerminalKey(nil, home, key), requestledger.OpenTerminal, func(r requestledger.TerminalRecord) requestledger.Digest { return r.KeyDigest }, key); err != nil {
		return rows, err
	}
	if rows.payloadBuild, rows.payloadBuildRaw, rows.payloadBuildFound, err = readLedgerRow(snapshot, requestledger.AppendPayloadBuildKey(nil, home, key), requestledger.OpenPayloadBuild, func(r requestledger.PayloadBuildRecord) requestledger.Digest { return r.KeyDigest }, key); err != nil {
		return rows, err
	}
	if rows.prepared, rows.preparedRaw, rows.preparedFound, err = readLedgerRow(snapshot, requestledger.AppendPreparedTerminalKey(nil, home, key), requestledger.OpenPreparedTerminal, func(r requestledger.PreparedTerminalRecord) requestledger.Digest { return r.KeyDigest }, key); err != nil {
		return rows, err
	}
	if rows.schemaPin, rows.schemaPinRaw, rows.schemaPinFound, err = readLedgerRow(snapshot, requestledger.AppendSchemaPinReleaseKey(nil, home, key), requestledger.OpenSchemaPinRelease, func(r requestledger.SchemaPinReleaseRecord) requestledger.Digest { return r.KeyDigest }, key); err != nil {
		return rows, err
	}
	return rows, nil
}

func reclaimLedgerRows(
	plan *requestLedgerCommandPlan,
	snapshot pointSnapshot,
	firstOrdinal, count uint64,
	keyFn func(ordinal uint64) []byte,
	validFn func(ordinal uint64, raw []byte) error,
) (uint64, error) {
	var reclaimed uint64
	for offset := uint64(0); offset < count; offset++ {
		ordinal := firstOrdinal + offset
		key := keyFn(ordinal)
		raw, found, readErr := snapshot.appendRaw(nil, key)
		if readErr != nil {
			return 0, readErr
		}
		if !found {
			return 0, ErrStateCorrupt
		}
		if err := validFn(ordinal, raw); err != nil {
			return 0, errors.Join(err, ErrStateCorrupt)
		}
		rowBytes := uint64(len(key) + len(raw))
		if reclaimed > math.MaxUint64-rowBytes {
			return 0, ErrStateCorrupt
		}
		reclaimed += rowBytes
		plan.rows = append(plan.rows, newTransactionDelete(key))
		plan.delta.rows--
	}
	return reclaimed, nil
}

type requestLedgerMaterialized struct {
	pendingBytes, continuationBytes int
	preparedBytes, schemaPinBytes   int
	payloadResident                 uint64
}

func materializedRequestLedgerRows(rows requestLedgerRows) requestLedgerMaterialized {
	return requestLedgerMaterialized{
		pendingBytes: len(rows.pendingRaw), continuationBytes: len(rows.continuationRaw),
		preparedBytes: len(rows.preparedRaw), schemaPinBytes: len(rows.schemaPinRaw),
	}
}

func requestLedgerReservedBytes(head requestledger.HeadRecord, rows requestLedgerMaterialized) (uint64, bool) {
	// Every admitted request prepays its permanent ACK tombstone. Cleanup
	// reserve is never needed to make terminal requests acknowledgeable.
	reserved := uint64(requestledger.FixedStorageKeyBytes + requestledger.AckRecordBytes)
	if head.Phase == requestledger.PhasePlanning && head.PlanPageCount != 0 {
		remainingPlan := head.TotalPlanBytes - head.AppendedPlanBytes
		remainingPages := head.PlanPageCount - head.AppendedPageCount
		pageOverhead := uint64(requestledger.PageStorageKeyBytes + requestledger.PlanPageRecordOverheadBytes)
		if remainingPages > math.MaxUint64/pageOverhead {
			return 0, false
		}
		pages := remainingPlan + remainingPages*pageOverhead
		if reserved > math.MaxUint64-pages {
			return 0, false
		}
		reserved += pages
	}
	if head.Phase == requestledger.PhaseTerminal {
		return reserved, true
	}
	for _, pair := range []struct {
		maximum  uint64
		resident int
	}{
		{head.MaxPendingWaveBytes, rows.pendingBytes},
		{head.MaxContinuationBytes, rows.continuationBytes},
		{head.MaxTerminalBytes, 0},
		{requestledger.MaxSchemaPinReleaseRecordBytes, rows.schemaPinBytes},
		// PreparedTerminal owns the result before pin release; Terminal then
		// copies it after the authenticated release certificate.
		{head.MaxTerminalBytes, rows.preparedBytes},
	} {
		if pair.resident < 0 || uint64(pair.resident) > pair.maximum {
			return 0, false
		}
		remaining := pair.maximum - uint64(pair.resident)
		if pair.resident == 0 {
			remaining += requestledger.FixedStorageKeyBytes
		}
		if reserved > math.MaxUint64-remaining {
			return 0, false
		}
		reserved += remaining
	}
	ready := uint64(requestledger.ReadyStorageKeyBytes + requestledger.ReadyRecordBytes)
	if reserved > math.MaxUint64-ready {
		return 0, false
	}
	reserved += ready
	if head.MaxActivePayloadBytes != 0 {
		payloadMaximum, err := requestledger.PayloadReservation(head)
		if err != nil {
			return 0, false
		}
		if rows.payloadResident > payloadMaximum || reserved > math.MaxUint64-(payloadMaximum-rows.payloadResident) {
			return 0, false
		}
		reserved += payloadMaximum - rows.payloadResident
	}
	return reserved, true
}

func checkedRequestLedgerConsumption(resident, reserved, add uint64) (uint64, bool) {
	if resident > math.MaxUint64-reserved || resident+reserved > math.MaxUint64-add {
		return 0, false
	}
	return resident + reserved + add, true
}

func requestLedgerPriorBytes(snapshot pointSnapshot, rows requestLedgerRows) (uint64, error) {
	total := uint64(0)
	for _, row := range []struct {
		keyBytes int
		raw      []byte
		found    bool
	}{
		{requestledger.FixedStorageKeyBytes, rows.headRaw, rows.headFound},
		{requestledger.FixedStorageKeyBytes, rows.pendingRaw, rows.pendingFound},
		{requestledger.FixedStorageKeyBytes, rows.continuationRaw, rows.continuationFound},
		{requestledger.FixedStorageKeyBytes, rows.terminalRaw, rows.terminalFound},
	} {
		if row.found {
			value := uint64(row.keyBytes + len(row.raw))
			if total > math.MaxUint64-value {
				return 0, ErrStateCorrupt
			}
			total += value
		}
	}
	if rows.payloadBuildFound {
		return 0, ErrStateCorrupt
	}
	if rows.headFound && rows.head.PlanPageCount != 0 {
		var chain requestledger.Digest
		var planBytes uint64
		for ordinal := uint64(0); ordinal < rows.head.AppendedPageCount; ordinal++ {
			key := requestledger.AppendPlanPageKey(nil, rows.home, rows.head.KeyDigest, ordinal)
			raw, found, err := snapshot.appendRaw(nil, key)
			if err != nil || !found {
				return 0, errors.Join(err, ErrStateCorrupt)
			}
			page, err := requestledger.OpenPlanPage(raw)
			if err != nil || page.KeyDigest != rows.head.KeyDigest || page.PlanRoot != rows.head.PlanRoot ||
				page.Ordinal != ordinal || page.PreviousChain != chain || planBytes > math.MaxUint64-uint64(len(page.Data)) {
				return 0, errors.Join(err, ErrStateCorrupt)
			}
			rowBytes := uint64(len(key) + len(raw))
			if total > math.MaxUint64-rowBytes {
				return 0, ErrStateCorrupt
			}
			total += rowBytes
			planBytes += uint64(len(page.Data))
			chain = page.Chain
		}
		if planBytes != rows.head.AppendedPlanBytes || chain != rows.head.PageChain {
			return 0, ErrStateCorrupt
		}
	}
	return total, nil
}

func (state *State) applyRequestLedgerDelta(delta requestLedgerStateDelta) error {
	if state == nil || !applySignedUint64(&state.RequestLedgerRows, delta.rows) ||
		!applySignedUint64(&state.RequestLedgerResidentBytes, delta.residentBytes) ||
		!applySignedUint64(&state.RequestLedgerReservedBytes, delta.reservedBytes) ||
		!applySignedUint64(&state.RequestLedgerAckRows, delta.ackRows) ||
		!applySignedUint64(&state.RequestLedgerAckBytes, delta.ackBytes) {
		return ErrStateCorrupt
	}
	return nil
}

func applySignedUint64(target *uint64, delta int64) bool {
	if target == nil {
		return false
	}
	if delta >= 0 {
		value := uint64(delta)
		if *target > math.MaxUint64-value {
			return false
		}
		*target += value
		return true
	}
	value := uint64(-(delta + 1)) + 1
	if *target < value {
		return false
	}
	*target -= value
	return true
}
