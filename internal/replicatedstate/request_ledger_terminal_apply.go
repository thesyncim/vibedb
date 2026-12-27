package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
)

func planRequestLedgerComplete(plan requestLedgerCommandPlan, command requestledger.CommandView, rows requestLedgerRows) (requestLedgerCommandPlan, error) {
	terminal, _ := command.Terminal()
	if rows.head.Revision == command.Revision && rows.terminalFound &&
		bytes.Equal(rows.terminalRaw, command.Payload) {
		return witnessedRequestLedgerApplied(plan, rows.head.Revision, rows.head.Phase, rows.terminalRaw, true), nil
	}
	if rows.head.Revision != command.ExpectedRevision || rows.pendingFound || !rows.continuationFound ||
		rows.terminalFound || rows.payloadBuildFound || !rows.preparedFound || !rows.schemaPinFound ||
		rows.schemaPin.Phase != requestledger.SchemaPinReleased {
		return witnessedRequestLedgerConflict(plan, rows.head.Revision, rows.head.Phase, rows.headRaw), nil
	}
	expected, err := requestledger.NewTerminal(
		rows.head, rows.prepared, rows.schemaPin, command.Revision,
	)
	if err != nil {
		return witnessedRequestLedgerConflict(plan, rows.head.Revision, rows.head.Phase, rows.headRaw), nil
	}
	expectedRaw, err := requestledger.AppendTerminal(nil, expected)
	if err != nil || !bytes.Equal(expectedRaw, command.Payload) {
		return witnessedRequestLedgerConflict(plan, rows.head.Revision, rows.head.Phase, rows.headRaw), nil
	}
	next, err := requestledger.MarkTerminal(rows.head, rows.prepared, rows.schemaPin, terminal)
	if err != nil {
		return witnessedRequestLedgerConflict(plan, rows.head.Revision, rows.head.Phase, rows.headRaw), nil
	}
	materialized := materializedRequestLedgerRows(rows)
	beforeReserved, ok := requestLedgerReservedBytes(rows.head, materialized)
	if !ok {
		return plan, ErrStateCorrupt
	}
	materialized.preparedBytes, materialized.schemaPinBytes = 0, 0
	afterReserved, ok := requestLedgerReservedBytes(next, materialized)
	if !ok {
		return plan, ErrStateCorrupt
	}
	key := requestledger.AppendTerminalKey(nil, command.Home, command.KeyDigest)
	preparedKey := requestledger.AppendPreparedTerminalKey(nil, command.Home, command.KeyDigest)
	schemaKey := requestledger.AppendSchemaPinReleaseKey(nil, command.Home, command.KeyDigest)
	plan.rows = append(plan.rows, newTransactionPut(key, command.Payload),
		newTransactionDelete(preparedKey), newTransactionDelete(schemaKey))
	plan.delta.rows--
	plan.delta.residentBytes += int64(len(key)+len(command.Payload)) -
		int64(len(preparedKey)+len(rows.preparedRaw)+len(schemaKey)+len(rows.schemaPinRaw))
	plan.delta.reservedBytes += int64(afterReserved) - int64(beforeReserved)
	return replaceRequestLedgerHead(plan, rows, next)
}

func planRequestLedgerPrepareTerminal(
	plan requestLedgerCommandPlan,
	command requestledger.CommandView,
	rows requestLedgerRows,
) (requestLedgerCommandPlan, error) {
	prepared, _ := command.PreparedTerminal()
	if rows.head.Revision == command.Revision && rows.preparedFound &&
		bytes.Equal(rows.preparedRaw, command.Payload) {
		return witnessedRequestLedgerApplied(plan, rows.head.Revision, rows.head.Phase, rows.preparedRaw, true), nil
	}
	if rows.head.Revision != command.ExpectedRevision || rows.head.Phase != requestledger.PhaseSealed ||
		rows.pendingFound || !rows.continuationFound || rows.payloadBuildFound ||
		rows.preparedFound || rows.schemaPinFound || rows.head.CleanupBuildDigest != (requestledger.Digest{}) {
		return witnessedRequestLedgerConflict(plan, rows.head.Revision, rows.head.Phase, rows.headRaw), nil
	}
	next, err := requestledger.MarkTerminalPrepared(rows.head, rows.continuation, prepared)
	if err != nil {
		return witnessedRequestLedgerConflict(plan, rows.head.Revision, rows.head.Phase, rows.headRaw), nil
	}
	materialized := materializedRequestLedgerRows(rows)
	beforeReserved, ok := requestLedgerReservedBytes(rows.head, materialized)
	if !ok {
		return plan, ErrStateCorrupt
	}
	materialized.preparedBytes = len(command.Payload)
	afterReserved, ok := requestLedgerReservedBytes(next, materialized)
	if !ok {
		return plan, ErrStateCorrupt
	}
	preparedKey := requestledger.AppendPreparedTerminalKey(nil, command.Home, command.KeyDigest)
	plan.rows = append(plan.rows, newTransactionPut(preparedKey, command.Payload))
	plan.delta.residentBytes += int64(len(preparedKey) + len(command.Payload))
	plan.delta.rows++
	plan.delta.reservedBytes += int64(afterReserved) - int64(beforeReserved)
	return replaceRequestLedgerHead(plan, rows, next)
}

func planRequestLedgerReleaseSchemaPin(
	plan requestLedgerCommandPlan,
	outer replication.CommandView,
	command requestledger.CommandView,
	rows requestLedgerRows,
	state State,
	snapshot pointSnapshot,
	applied uint64,
) (requestLedgerCommandPlan, error) {
	intent, _ := command.SchemaPinRelease()
	if rows.head.Revision == command.Revision && rows.schemaPinFound &&
		rows.schemaPin.Phase == requestledger.SchemaPinReleased &&
		rows.schemaPin.PriorRecordDigest == intent.RecordDigest {
		return witnessedRequestLedgerApplied(plan, rows.head.Revision, rows.head.Phase, rows.schemaPinRaw, true), nil
	}
	if rows.head.Revision != command.ExpectedRevision || rows.head.Phase != requestledger.PhasePrepared ||
		!rows.preparedFound || rows.schemaPinFound {
		return witnessedRequestLedgerConflict(plan, rows.head.Revision, rows.head.Phase, rows.headRaw), nil
	}
	expected, err := requestledger.NewSchemaPinRelease(rows.head, rows.prepared, command.Revision, intent.Command)
	if err != nil || expected.RecordDigest != intent.RecordDigest || !requestLedgerSchemaReleaseCommandAvailable(intent) {
		return witnessedRequestLedgerConflict(plan, rows.head.Revision, rows.head.Phase, rows.headRaw), nil
	}
	nested, err := executionpin.OpenCommand(intent.Command)
	if err != nil || applied == 0 || nested.AuthorityNode != executionpin.ID(outer.ClientID) ||
		nested.Binding.LedgerHomeGroup != executionpin.ID(outer.GroupID) {
		return witnessedRequestLedgerConflict(plan, rows.head.Revision, rows.head.Phase, rows.headRaw), nil
	}
	pin, found, err := executionPinRecordAt(snapshot, nested.PinID)
	if err != nil {
		return plan, err
	}
	// Release and receipt are one RF3 apply. A concurrent Recover either wins
	// first and invalidates this lease, or observes its terminal release. There
	// is no pending native command for another gateway to replay.
	if !found || pin.Status != executionpin.StatusActive {
		return witnessedRequestLedgerConflict(plan, rows.head.Revision, rows.head.Phase, rows.headRaw), nil
	}
	authority, err := executionpin.ReleaseAuthorityDigest(intent.Command)
	if err != nil {
		return plan, err
	}
	// Release never consults the lease clock: it matches the exact current
	// lease certificate, live or expired.
	transition := executionpin.Apply(pin, true, nested, applied, hlc.Timestamp{}, authority, executionpin.Digest(sha256.Sum256(intent.Command)))
	if transition.Reason != executionpin.ReasonApplied || !transition.Mutated || transition.Record.Status != executionpin.StatusReleased {
		return witnessedRequestLedgerConflict(plan, rows.head.Revision, rows.head.Phase, rows.headRaw), nil
	}
	proof, err := executionpin.CompletionFromRecord(executionpin.OperationRelease, transition.Record)
	if err != nil {
		return plan, err
	}
	proofBytes, err := executionpin.AppendCompletion(nil, proof)
	if err != nil {
		return plan, err
	}
	next, released, err := requestledger.CompleteSchemaPinRelease(rows.head, rows.prepared, intent, proofBytes)
	if err != nil {
		return plan, err
	}
	encodedRelease, err := requestledger.AppendSchemaPinRelease(nil, released)
	if err != nil {
		return plan, err
	}
	materialized := materializedRequestLedgerRows(rows)
	beforeReserved, ok := requestLedgerReservedBytes(rows.head, materialized)
	if !ok {
		return plan, ErrStateCorrupt
	}
	materialized.schemaPinBytes = len(encodedRelease)
	afterReserved, ok := requestLedgerReservedBytes(next, materialized)
	if !ok {
		return plan, ErrStateCorrupt
	}
	key := requestledger.AppendSchemaPinReleaseKey(nil, command.Home, command.KeyDigest)
	// The release proof above is the pin's last use: the schema-pin release
	// row keeps it, and the pin record and its active row end here. A later
	// command for this pin finds no record and no Sealed head, so it is
	// refused (see planExecutionPinCommand).
	pinKey, activeKey := executionPinRecordStorageKey(pin.PinID), executionPinActiveStorageKey(pin)
	plan.rows = append(plan.rows, newTransactionPut(key, encodedRelease), newTransactionDelete(pinKey[:]), newTransactionDelete(activeKey[:]))
	// The released pin no longer needs the session its lease was installed
	// through; reclaim it in this entry.
	plan.rows, err = appendReleasedPinHolderReclaim(
		state, snapshot, pin.HolderSession, pin.HolderEpoch, plan.rows, &plan.sessions, &plan.sessionFence,
	)
	if err != nil {
		return plan, err
	}
	plan.pinDelta.records = -1
	plan.pinDelta.active = -1
	plan.pinDelta.resident = -int64(executionPinRecordStorageKeyBytes+executionpin.RecordBytes) -
		int64(executionPinActiveStorageKeyBytes+executionPinActiveValueBytes)
	plan.delta.rows++
	plan.delta.residentBytes += int64(len(key) + len(encodedRelease))
	plan.delta.reservedBytes += int64(afterReserved) - int64(beforeReserved)
	return replaceRequestLedgerHead(plan, rows, next)
}

func planRequestLedgerAck(plan requestLedgerCommandPlan, command requestledger.CommandView, rows requestLedgerRows, snapshot pointSnapshot) (requestLedgerCommandPlan, error) {
	request, _ := command.AckRequest()
	if !rows.headFound || !rows.terminalFound || rows.head.Phase != requestledger.PhaseTerminal ||
		rows.head.Revision != command.ExpectedRevision || request.TerminalRevision != rows.terminal.Revision ||
		request.ResultDigest != rows.terminal.ResultDigest || request.AckToken != rows.terminal.AckToken {
		return witnessedRequestLedgerConflict(plan, rows.head.Revision, rows.head.Phase, rows.headRaw), nil
	}
	prior, err := requestLedgerPriorBytes(snapshot, rows)
	if err != nil {
		return plan, err
	}
	ack, err := requestledger.NewAck(rows.head, rows.terminal, command.Revision, prior)
	if err != nil {
		return plan, err
	}
	encoded, err := requestledger.AppendAck(nil, ack)
	if err != nil {
		return plan, err
	}
	key := requestledger.AppendAckKey(nil, command.Home, command.KeyDigest)
	plan.rows = append(plan.rows, newTransactionPut(key, encoded))
	plan.delta.rows++
	plan.delta.residentBytes += int64(len(key) + len(encoded))
	plan.delta.ackRows++
	plan.delta.ackBytes += int64(len(key) + len(encoded))
	plan.delta.reservedBytes -= int64(len(key) + len(encoded))
	return witnessedRequestLedgerApplied(plan, ack.Revision, requestledger.PhaseAcked, encoded, false), nil
}

func planRequestLedgerGC(plan requestLedgerCommandPlan, command requestledger.CommandView, rows requestLedgerRows, snapshot pointSnapshot) (requestLedgerCommandPlan, error) {
	if !rows.ackFound {
		return plan, nil
	}
	request, ok := command.GCRequest()
	if !ok {
		return witnessedRequestLedgerConflict(plan, rows.ack.Revision, requestledger.PhaseAcked, rows.ackRaw), nil
	}
	if command.Revision == rows.ack.Revision && requestledger.SameAckGCTransition(rows.ack, request) {
		return witnessedRequestLedgerApplied(
			plan, rows.ack.Revision, requestledger.PhaseAcked, rows.ackRaw, true,
		), nil
	}
	if request.ExpectedAckDigest != rows.ack.AckDigest {
		return witnessedRequestLedgerConflict(plan, rows.ack.Revision, requestledger.PhaseAcked, rows.ackRaw), nil
	}
	if rows.ack.GCPhase != requestledger.AckGCCollecting ||
		command.ExpectedRevision != rows.ack.Revision || snapshot.overlay != nil || snapshot.value == nil && snapshot.live == nil {
		return witnessedRequestLedgerConflict(plan, rows.ack.Revision, requestledger.PhaseAcked, rows.ackRaw), nil
	}
	prefix := requestledger.AppendHeadKey(nil, command.Home, command.KeyDigest)
	prefix = prefix[:1+len(command.Home)+len(command.KeyDigest)]
	var reclaimed uint64
	var selected uint16
	more := false
	err := snapshot.rangePrefixRaw(prefix, func(key, value []byte) error {
		view, openErr := requestledger.OpenStorageKey(key)
		if openErr != nil || view.Home != command.Home || view.Key != command.KeyDigest {
			return errors.Join(openErr, ErrStateCorrupt)
		}
		if view.Kind == requestledger.StorageAck {
			return nil
		}
		if validateErr := validateSnapshotRequestLedgerRow(key, value); validateErr != nil {
			return validateErr
		}
		rowBytes := uint64(len(key) + len(value))
		if selected == request.MaxRows || rowBytes > uint64(request.MaxBytes)-reclaimed {
			more = true
			return errStopRequestLedgerGCScan
		}
		plan.rows = append(plan.rows, newTransactionDelete(key))
		selected++
		reclaimed += rowBytes
		return nil
	})
	if err != nil && !errors.Is(err, errStopRequestLedgerGCScan) {
		return plan, err
	}
	if selected == 0 || reclaimed == 0 || reclaimed > rows.ack.PriorEncodedBytes-rows.ack.ReclaimedBytes {
		return witnessedRequestLedgerConflict(plan, rows.ack.Revision, requestledger.PhaseAcked, rows.ackRaw), nil
	}
	final := !more && reclaimed == rows.ack.PriorEncodedBytes-rows.ack.ReclaimedBytes
	next, err := requestledger.AdvanceAckGC(
		rows.ack, request, command.Revision, rows.ack.GCCursor+uint64(selected), reclaimed, final,
	)
	if err != nil {
		return witnessedRequestLedgerConflict(plan, rows.ack.Revision, requestledger.PhaseAcked, rows.ackRaw), nil
	}
	plan, err = planRequestLedgerSequencedAckGCComplete(plan, rows, next, snapshot)
	if err != nil {
		return plan, err
	}
	nextRaw, err := requestledger.AppendAck(nil, next)
	if err != nil {
		return plan, err
	}
	ackKey := requestledger.AppendAckKey(nil, command.Home, command.KeyDigest)
	plan.rows = append(plan.rows, newTransactionPut(ackKey, nextRaw))
	plan.delta.rows -= int64(selected)
	plan.delta.residentBytes -= int64(reclaimed)
	plan.delta.residentBytes += int64(len(nextRaw) - len(rows.ackRaw))
	plan.delta.ackBytes += int64(len(nextRaw) - len(rows.ackRaw))
	return witnessedRequestLedgerApplied(plan, next.Revision, requestledger.PhaseAcked, nextRaw, false), nil
}
