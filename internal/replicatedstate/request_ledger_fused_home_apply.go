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

// planRequestLedgerCreateAcquire applies a fused Create and execution-pin
// Acquire: Create through its own apply function, then the pin Acquire as the
// execution-pin kernel applies it, in one batch. A Create that does not apply
// reports its own refusal; an Acquire that does not apply leaves nothing and
// reports a CAS loss, so the gateway proposes the two steps separately.
func (m *Machine) planRequestLedgerCreateAcquire(
	plan requestLedgerCommandPlan,
	outer replication.CommandView,
	command requestledger.CommandView,
	state State,
	rows requestLedgerRows,
	snapshot pointSnapshot,
	applied uint64,
	clock hlc.Timestamp,
) (requestLedgerCommandPlan, error) {
	fused, _ := command.CreateAcquire()
	create, ok := command.CreateStep()
	if !ok {
		return plan, ErrStateCorrupt
	}
	// A refused Acquire writes nothing. With no head the refusal says so,
	// as a missing head does; over an existing head it is that head's CAS
	// loss.
	refused := plan
	if rows.headFound {
		refused = witnessedRequestLedgerConflict(plan, rows.head.Revision, rows.head.Phase, rows.headRaw)
	} else {
		refused.completion.ResultCode = ResultRequestLedgerNotFound
		refused.completion.Phase = requestledger.PhaseInvalid
	}
	nested, err := executionpin.OpenCommand(fused.PinCommand)
	if err != nil || nested.Operation != executionpin.OperationAcquire ||
		nested.AuthorityNode != executionpin.ID(outer.ClientID) ||
		nested.NextController != nested.AuthorityNode ||
		nested.Binding.LedgerHomeGroup != executionpin.ID(outer.GroupID) ||
		nested.Binding.RequestDigest != executionpin.Digest(fused.Head.RequestDigest) {
		return refused, nil
	}
	requestKey, err := replication.EncodeExecutionPinRequestKey(fused.Head.Key)
	if err != nil || nested.Binding.RequestKey != requestKey {
		return refused, nil
	}
	commandDigest := executionpin.Digest(sha256.Sum256(fused.PinCommand))
	current, found, err := executionPinRecordAt(snapshot, nested.PinID)
	if err != nil {
		return plan, err
	}
	start := plan
	plan, err = m.planRequestLedgerCreate(plan, create, state, rows, snapshot)
	if err != nil {
		return start, err
	}
	createResult := plan
	if plan.completion.ResultCode != ResultApplied {
		// Create's own refusal, such as the ledger byte budget, is the
		// fused command's answer: nothing was written.
		return plan, nil
	}
	if plan.completion.ExactDuplicate {
		// An exact replay of this fused command finds both its head and the
		// pin this exact Acquire installed; anything else is a CAS loss.
		if found && current.LastOperation == executionpin.OperationAcquire &&
			current.LastCommandDigest == commandDigest {
			return createResult, nil
		}
		return witnessedRequestLedgerConflict(start, rows.head.Revision, rows.head.Phase, rows.headRaw), nil
	}
	if found || state.ExecutionPinRecordCount >= MaxRetainedExecutionPins {
		return refused, nil
	}
	authority, err := executionpin.LedgerAcquireAuthorityDigest(fused.PinCommand)
	if err != nil {
		return refused, nil
	}
	transition := executionpin.Apply(current, false, nested, applied, clock, authority, commandDigest)
	if transition.Reason != executionpin.ReasonApplied || !transition.Mutated ||
		transition.Record.Status != executionpin.StatusActive {
		return refused, nil
	}
	encoded, err := executionpin.AppendRecord(nil, transition.Record)
	if err != nil {
		return start, errors.Join(err, ErrExecutionPinStateCorrupt)
	}
	recordKey := executionPinRecordStorageKey(nested.PinID)
	activeKey := executionPinActiveStorageKey(transition.Record)
	activeValue := sha256.Sum256(encoded)
	plan.rows = append(plan.rows, newTransactionPut(recordKey[:], encoded),
		newTransactionPut(activeKey[:], activeValue[:]))
	plan.pinDelta.records = 1
	plan.pinDelta.active = 1
	plan.pinDelta.resident = int64(executionPinRecordStorageKeyBytes+executionpin.RecordBytes) +
		int64(executionPinActiveStorageKeyBytes+executionPinActiveValueBytes)
	return plan, nil
}

// planRequestLedgerPrepareReleaseComplete applies a fused terminal command
// as PrepareTerminal, ReleaseSchemaPin and Complete, each through its own
// apply function and against the rows the previous step left. Complete
// carries the terminal record its unfused proposal would, derived from the
// release proof this batch installs. A step that does not apply leaves
// nothing: the command reports one CAS loss against the original rows.
func planRequestLedgerPrepareReleaseComplete(
	plan requestLedgerCommandPlan,
	outer replication.CommandView,
	command requestledger.CommandView,
	rows requestLedgerRows,
	snapshot pointSnapshot,
	applied uint64,
) (requestLedgerCommandPlan, error) {
	fused, _ := command.PrepareReleaseComplete()
	prepare, release, ok := command.TerminalSteps()
	if !ok {
		return plan, ErrStateCorrupt
	}
	if rows.head.Revision == command.Revision && rows.terminalFound &&
		rows.terminal.PreparedTerminalDigest == fused.Prepared.PreparedDigest {
		return witnessedRequestLedgerApplied(plan, rows.head.Revision, rows.head.Phase, rows.terminalRaw, true), nil
	}
	start := plan
	conflict := witnessedRequestLedgerConflict(start, rows.head.Revision, rows.head.Phase, rows.headRaw)
	plan, err := planRequestLedgerPrepareTerminal(plan, prepare, rows)
	if err != nil {
		return start, err
	}
	if plan.completion.ResultCode != ResultApplied || plan.completion.ExactDuplicate {
		return conflict, nil
	}
	current, err := requestLedgerRowsAfterWrites(rows, plan.rows)
	if err != nil {
		return start, err
	}
	plan, err = planRequestLedgerReleaseSchemaPin(plan, outer, release, current, snapshot, applied)
	if err != nil {
		return start, err
	}
	if plan.completion.ResultCode != ResultApplied || plan.completion.ExactDuplicate {
		return conflict, nil
	}
	if current, err = requestLedgerRowsAfterWrites(current, plan.rows); err != nil {
		return start, err
	}
	terminal, err := requestledger.NewTerminal(current.head, current.prepared, current.schemaPin, command.Revision)
	if err != nil {
		return conflict, nil
	}
	terminalRaw, err := requestledger.AppendTerminal(nil, terminal)
	if err != nil {
		return conflict, nil
	}
	complete, ok := command.CompleteStep(terminal, terminalRaw)
	if !ok {
		return start, ErrStateCorrupt
	}
	plan, err = planRequestLedgerComplete(plan, complete, current)
	if err != nil {
		return start, err
	}
	if plan.completion.ResultCode != ResultApplied || plan.completion.ExactDuplicate {
		return conflict, nil
	}
	plan.rows = requestLedgerLastWrites(plan.rows)
	return plan, nil
}

// requestLedgerRowsAfterWrites returns rows as the given row writes leave
// them: each lifecycle row a write names takes its last written value, or
// becomes absent when deleted.
func requestLedgerRowsAfterWrites(rows requestLedgerRows, writes []transactionRowMutation) (requestLedgerRows, error) {
	home, key := rows.home, rows.head.KeyDigest
	headKey := requestledger.AppendHeadKey(nil, home, key)
	routeKey := requestledger.AppendRoutePinKey(nil, home, key)
	preparedKey := requestledger.AppendPreparedTerminalKey(nil, home, key)
	schemaKey := requestledger.AppendSchemaPinReleaseKey(nil, home, key)
	terminalKey := requestledger.AppendTerminalKey(nil, home, key)
	var err error
	for _, write := range writes {
		switch {
		case bytes.Equal(write.key, headKey):
			if write.delete {
				return rows, ErrStateCorrupt
			}
			rows.headRaw = write.value
			rows.head, err = requestledger.OpenHead(write.value)
		case bytes.Equal(write.key, routeKey):
			rows.routePinFound = !write.delete
			rows.routePinRaw, rows.routePin = nil, requestledger.RoutePinRecord{}
			if !write.delete {
				rows.routePinRaw = write.value
				rows.routePin, err = requestledger.OpenRoutePin(write.value)
			}
		case bytes.Equal(write.key, preparedKey):
			rows.preparedFound = !write.delete
			rows.preparedRaw, rows.prepared = nil, requestledger.PreparedTerminalRecord{}
			if !write.delete {
				rows.preparedRaw = write.value
				rows.prepared, err = requestledger.OpenPreparedTerminal(write.value)
			}
		case bytes.Equal(write.key, schemaKey):
			rows.schemaPinFound = !write.delete
			rows.schemaPinRaw, rows.schemaPin = nil, requestledger.SchemaPinReleaseRecord{}
			if !write.delete {
				rows.schemaPinRaw = write.value
				rows.schemaPin, err = requestledger.OpenSchemaPinRelease(write.value)
			}
		case bytes.Equal(write.key, terminalKey):
			rows.terminalFound = !write.delete
			rows.terminalRaw, rows.terminal = nil, requestledger.TerminalRecord{}
			if !write.delete {
				rows.terminalRaw = write.value
				rows.terminal, err = requestledger.OpenTerminal(write.value)
			}
		}
		if err != nil {
			return rows, errors.Join(err, ErrStateCorrupt)
		}
	}
	return rows, nil
}
