package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"math"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/systemkey"
)

const (
	executionPinRecordPrefix          = systemkey.ExecutionPinFirst
	executionPinActivePrefix          = systemkey.ExecutionPinFirst + 1
	executionPinRecordStorageKeyBytes = 1 + sha256.Size
	executionPinActiveStorageKeyBytes = 1 + 16 + sha256.Size
	executionPinActiveValueBytes      = sha256.Size
)

var ErrExecutionPinStateCorrupt = errors.New("replicatedstate: corrupt execution-pin state")

type executionPinStateDelta struct {
	records  int64
	active   int64
	resident int64
}

func executionPinRecordStorageKey(pin executionpin.PinID) [executionPinRecordStorageKeyBytes]byte {
	var key [executionPinRecordStorageKeyBytes]byte
	key[0] = executionPinRecordPrefix
	copy(key[1:], pin[:])
	return key
}

func executionPinActiveStorageKey(record executionpin.Record) [executionPinActiveStorageKeyBytes]byte {
	var key [executionPinActiveStorageKeyBytes]byte
	key[0] = executionPinActivePrefix
	copy(key[1:17], record.Binding.LedgerHomeGroup[:])
	copy(key[17:], record.PinID[:])
	return key
}

func executionPinRecordAt(snapshot pointSnapshot, pin executionpin.PinID) (executionpin.Record, bool, error) {
	key := executionPinRecordStorageKey(pin)
	raw, found, err := snapshot.appendRaw(nil, key[:])
	if err != nil || !found {
		return executionpin.Record{}, found, err
	}
	record, err := executionpin.OpenRecord(raw)
	if err != nil || record.PinID != pin {
		return executionpin.Record{}, false, errors.Join(err, ErrExecutionPinStateCorrupt)
	}
	return record, true, nil
}

func (m *Machine) planExecutionPinCommand(
	plan commandPlan,
	command replication.CommandView,
	applied uint64,
	clock hlc.Timestamp,
	state State,
	systemSnapshot pointSnapshot,
	sessionHoldsPin bool,
) (commandPlan, error) {
	if command.Kind() != replication.CommandExecutionPin ||
		!replication.IsExecutionPinAuthority(command.AuthorityClass) {
		return commandPlan{}, ErrExecutionPinStateCorrupt
	}
	if m.ledgerFrozen() {
		plan.resultCode = ResultIndexConflict
		return plan, nil
	}
	nested, err := command.OpenExecutionPin()
	if err != nil {
		return commandPlan{}, err
	}
	// A pin session only acquires, renews and recovers. A pin is released by
	// its request's terminal ledger entry, which also deletes it.
	switch nested.Operation {
	case executionpin.OperationAcquire, executionpin.OperationRenew, executionpin.OperationRecover:
	default:
		plan.resultCode = ResultIndexConflict
		return plan, nil
	}
	current, found, err := executionPinRecordAt(systemSnapshot, nested.PinID)
	if err != nil {
		return commandPlan{}, err
	}
	// An execution session holds at most one pin: a session that holds one
	// commands only the pin that names it as holder.
	if sessionHoldsPin && (!found || [sha256.Size]byte(current.HolderSession) != plan.sessionDigest ||
		current.HolderEpoch != command.ClientEpoch) {
		plan.resultCode = ResultIndexConflict
		return plan, nil
	}
	if !found && nested.Operation == executionpin.OperationAcquire {
		// A pin record exists only while its request holds it, so an absent
		// pin is acquired only for a request that is open here and seals
		// exactly this binding. A late or replayed Acquire of a pin whose
		// request has ended, or of a binding no request seals, finds no such
		// head and is refused; it never installs a lease afresh.
		open, openErr := m.executionPinRequestSealed(systemSnapshot, command, nested.Binding)
		if openErr != nil {
			return commandPlan{}, openErr
		}
		if !open {
			plan.resultCode = ResultIndexConflict
			return plan, nil
		}
		if state.ExecutionPinRecordCount >= m.executionPinBound() {
			plan.resultCode = ResultTargetBound
			return plan, nil
		}
	}
	if !executionSessionNamesItsPrincipal(nested, current, found) {
		plan.resultCode = ResultIndexConflict
		return plan, nil
	}
	authority := executionPinAuthorityDigest(command)
	commandDigest := executionpin.Digest(LogicalCommandDigest(command))
	transition := executionpin.Apply(current, found, nested, applied, clock, authority, commandDigest)
	switch transition.Reason {
	case executionpin.ReasonApplied:
		// A transition that changes nothing applies only as a replay of the
		// command that last wrote the record, whose proof the record still
		// rebuilds. An Acquire that merely matches a lease another command
		// installed (a Create-and-Acquire's, say) neither installed it nor
		// names its session as holder: it is refused, so no applied slot
		// ever points at a proof the record cannot rebuild.
		if !transition.Mutated && current.LastCommandDigest != commandDigest {
			plan.resultCode = ResultIndexConflict
			return plan, nil
		}
		plan.resultCode = ResultApplied
	case executionpin.ReasonConflict:
		plan.resultCode = ResultIndexConflict
		return plan, nil
	case executionpin.ReasonLeaseMismatch, executionpin.ReasonTooEarly,
		executionpin.ReasonTerminal, executionpin.ReasonLeaseBound:
		plan.resultCode = ResultIntentBusy
		return plan, nil
	default:
		return commandPlan{}, ErrExecutionPinStateCorrupt
	}
	if !transition.Mutated {
		return plan, nil
	}
	plan, err = planExecutionPinHolder(systemSnapshot, plan, command, current, found, &transition.Record)
	if err != nil {
		return commandPlan{}, err
	}
	encoded, err := executionpin.AppendRecord(nil, transition.Record)
	if err != nil {
		return commandPlan{}, errors.Join(err, ErrExecutionPinStateCorrupt)
	}
	recordKey := executionPinRecordStorageKey(nested.PinID)
	plan.systemRows = append(plan.systemRows, newTransactionPut(recordKey[:], encoded))
	// Acquire, Renew and Recover leave the pin active: every stored record
	// is active and has its active row.
	if transition.Record.Status != executionpin.StatusActive || found && current.Status != executionpin.StatusActive {
		return commandPlan{}, ErrExecutionPinStateCorrupt
	}
	if !found {
		plan.executionPinDelta.records = 1
		plan.executionPinDelta.active = 1
		plan.executionPinDelta.resident = int64(executionPinRecordStorageKeyBytes+executionpin.RecordBytes) +
			int64(executionPinActiveStorageKeyBytes+executionPinActiveValueBytes)
	}
	activeKey := executionPinActiveStorageKey(transition.Record)
	digest := sha256.Sum256(encoded)
	plan.systemRows = append(plan.systemRows, newTransactionPut(activeKey[:], digest[:]))
	return plan, nil
}

// executionPinRequestSealed reports whether the request a pin binding names
// has a Sealed head on this ledger-home group whose request and pin digests
// are the binding's.
func (m *Machine) executionPinRequestSealed(
	snapshot pointSnapshot,
	command replication.CommandView,
	binding executionpin.Binding,
) (bool, error) {
	if binding.LedgerHomeGroup != executionpin.ID(command.GroupID) || !m.options.RequestLedgerRange.enabled() {
		return false, nil
	}
	key, keyDigest, err := replication.ExecutionPinRequestKey(binding)
	if err != nil {
		return false, nil
	}
	home, err := requestledger.Home(key)
	if err != nil || !m.options.RequestLedgerRange.contains(home) {
		return false, nil
	}
	pinDigest, err := executionpin.BindingDigest(binding)
	if err != nil {
		return false, nil
	}
	raw, found, err := snapshot.appendRaw(nil, requestledger.AppendHeadKey(nil, home, keyDigest))
	if err != nil || !found {
		return false, err
	}
	head, err := requestledger.OpenHead(raw)
	if err != nil || head.KeyDigest != keyDigest {
		return false, errors.Join(err, ErrStateCorrupt)
	}
	return head.Phase == requestledger.PhaseSealed &&
		head.RequestDigest == requestledger.Digest(binding.RequestDigest) &&
		head.PinDigest == requestledger.Digest(pinDigest), nil
}

// executionPinBound is the number of active pins at which an Acquire of a
// new pin is refused.
func (m *Machine) executionPinBound() uint64 {
	if m.options.executionPinBound != 0 {
		return m.options.executionPinBound
	}
	return MaxActiveExecutionPins
}

// executionSessionNamesItsPrincipal reports whether a pin transition names
// its proposer as the controller. The session rows bind no principal; the
// command's AuthorityNode is the node the shard service validated for the
// command's authority, and the pin record names the session that proposed
// its lease as holder. So an Acquire or Recover must install AuthorityNode as
// controller, and a Renew must renew a lease whose recorded controller is
// AuthorityNode; otherwise the command is refused before the pin kernel sees
// it, and moves neither the lease nor its holder.
func executionSessionNamesItsPrincipal(
	nested executionpin.Command,
	current executionpin.Record,
	found bool,
) bool {
	switch nested.Operation {
	case executionpin.OperationAcquire, executionpin.OperationRecover:
		return nested.NextController == nested.AuthorityNode
	case executionpin.OperationRenew:
		return nested.ExpectedController == nested.AuthorityNode &&
			(!found || current.Controller == nested.AuthorityNode)
	default:
		return false
	}
}

func executionPinAuthorityDigest(command replication.CommandView) executionpin.Digest {
	digest, ok := replication.ExecutionPinAuthorityDigest(command)
	if !ok {
		return executionpin.Digest{}
	}
	return executionpin.Digest(digest)
}

func applyExecutionPinStateDelta(state *State, delta executionPinStateDelta) error {
	if state == nil {
		return ErrExecutionPinStateCorrupt
	}
	apply := func(value *uint64, change int64) bool {
		if change < 0 {
			magnitude := uint64(-change)
			if *value < magnitude {
				return false
			}
			*value -= magnitude
			return true
		}
		increase := uint64(change)
		if *value > math.MaxUint64-increase {
			return false
		}
		*value += increase
		return true
	}
	if !apply(&state.ExecutionPinRecordCount, delta.records) ||
		!apply(&state.ActiveExecutionPinCount, delta.active) ||
		!apply(&state.ExecutionPinResidentBytes, delta.resident) ||
		!validStateExecutionPinCounters(*state) {
		return ErrExecutionPinStateCorrupt
	}
	return nil
}

func validateExecutionPinActiveRow(key, value []byte, record executionpin.Record, encoded []byte) bool {
	wantKey := executionPinActiveStorageKey(record)
	wantValue := sha256.Sum256(encoded)
	return record.Status == executionpin.StatusActive && bytes.Equal(key, wantKey[:]) &&
		bytes.Equal(value, wantValue[:])
}
