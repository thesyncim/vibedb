package executionpin

import (
	"math"

	"github.com/thesyncim/vibedb/internal/hlc"
)

// Reason is the closed semantic result mapped by the replicated-state adapter
// to stable result codes. Rejections are deterministic outcomes, not errors.
type Reason uint8

const (
	ReasonInvalid Reason = iota
	ReasonApplied
	ReasonConflict
	ReasonLeaseMismatch
	ReasonTooEarly
	ReasonTerminal
	// ReasonLeaseBound refuses a requested expiry that is not strictly after
	// the applying entry's commit clock or lies more than MaxLeaseTermNanos
	// past it.
	ReasonLeaseBound
)

type Transition struct {
	Reason  Reason
	Mutated bool
	Record  Record
	Found   bool
}

// Apply derives one transition from the current row. applied, clock,
// authority, and commandDigest are ordered outer-Raft witnesses supplied by
// the adapter: clock is the ledger-home group's replicated commit clock after
// the applying entry. Release does not consult the clock; every other
// operation requires it.
func Apply(
	current Record,
	found bool,
	command Command,
	applied uint64,
	clock hlc.Timestamp,
	authority Digest,
	commandDigest Digest,
) Transition {
	if applied == 0 || authority == (Digest{}) || commandDigest == (Digest{}) ||
		!command.validFields() ||
		(command.Operation != OperationRelease && (clock.IsEmpty() || clock.WallTime < 0)) {
		return Transition{Reason: ReasonInvalid}
	}
	if found && !current.validFields() {
		return Transition{Reason: ReasonInvalid}
	}
	// Derive command PinID once; when found and Binding+PinID match, current's
	// PinID binding is proved by the exact same derivation.
	derived, err := DerivePinID(command.Binding)
	if err != nil || command.PinID != derived {
		return Transition{Reason: ReasonInvalid}
	}
	if found && (current.PinID != command.PinID || current.Binding != command.Binding) {
		curDerived, curErr := DerivePinID(current.Binding)
		if curErr != nil || current.PinID != curDerived {
			return Transition{Reason: ReasonInvalid}
		}
		return Transition{Reason: ReasonConflict, Record: current, Found: true}
	}
	if found && current.LastOperation == command.Operation &&
		current.LastCommandDigest == commandDigest {
		return Transition{Reason: ReasonApplied, Record: current, Found: true}
	}
	switch command.Operation {
	case OperationAcquire:
		if found {
			if current.Status != StatusActive || current.Controller != command.NextController ||
				current.ControllerEpoch != command.NextControllerEpoch ||
				current.LeaseExpiry != command.NextLeaseExpiry {
				return Transition{Reason: ReasonConflict, Record: current, Found: true}
			}
			return Transition{Reason: ReasonApplied, Record: current, Found: true}
		}
		if !admitLeaseExpiry(clock, command.NextLeaseExpiry) {
			return Transition{Reason: ReasonLeaseBound}
		}
		leaseThrough := command.NextLeaseExpiry
		record := Record{
			Status: StatusActive, LastOperation: OperationAcquire,
			PinID: command.PinID, Binding: command.Binding,
			AcquireAuthorityDigest: authority, CurrentAuthorityDigest: authority,
			AcquireApplied: applied, AcquireController: command.NextController,
			AcquireControllerEpoch: command.NextControllerEpoch,
			AcquireLeaseExpiry:     leaseThrough,
			Controller:             command.NextController, ControllerEpoch: command.NextControllerEpoch,
			LeaseExpiry: leaseThrough, LeaseRevision: 1, LeaseApplied: applied,
			LastCommandDigest: commandDigest, LastApplied: applied,
		}
		return Transition{Reason: ReasonApplied, Mutated: true, Record: record, Found: true}

	case OperationRenew:
		if !found {
			return Transition{Reason: ReasonConflict}
		}
		if current.Status != StatusActive {
			return Transition{Reason: ReasonTerminal, Record: current, Found: true}
		}
		if !matchesAcquireCertificateValidated(current, command.AcquireCertificateDigest) {
			return Transition{Reason: ReasonConflict, Record: current, Found: true}
		}
		if !matchesExpectedLease(current, command) {
			return Transition{Reason: ReasonLeaseMismatch, Record: current, Found: true}
		}
		// Renewal is itself an ordered side effect and must land while the
		// current certificate is still live on the replicated commit clock. A
		// delayed controller cannot resurrect its authority after expiry; it
		// must Recover, which bumps the epoch.
		if !LeaseLive(clock, current.LeaseExpiry) {
			return Transition{Reason: ReasonTooEarly, Record: current, Found: true}
		}
		if current.LeaseRevision == math.MaxUint64 {
			return Transition{Reason: ReasonConflict, Record: current, Found: true}
		}
		if !admitLeaseExpiry(clock, command.NextLeaseExpiry) {
			return Transition{Reason: ReasonLeaseBound, Record: current, Found: true}
		}
		leaseThrough := command.NextLeaseExpiry
		current.CurrentAuthorityDigest = authority
		current.LeaseExpiry = leaseThrough
		current.LeaseRevision++
		current.LeaseApplied = applied
		current.LastOperation = OperationRenew
		current.LastCommandDigest, current.LastApplied = commandDigest, applied
		return Transition{Reason: ReasonApplied, Mutated: true, Record: current, Found: true}

	case OperationRecover:
		if !found {
			return Transition{Reason: ReasonConflict}
		}
		if current.Status != StatusActive {
			return Transition{Reason: ReasonTerminal, Record: current, Found: true}
		}
		if !matchesAcquireCertificateValidated(current, command.AcquireCertificateDigest) {
			return Transition{Reason: ReasonConflict, Record: current, Found: true}
		}
		if !matchesExpectedLease(current, command) {
			return Transition{Reason: ReasonLeaseMismatch, Record: current, Found: true}
		}
		// A new holder waits out the certified expiry on the same replicated
		// clock; the epoch bump then fences every command of the old holder.
		if LeaseLive(clock, current.LeaseExpiry) {
			return Transition{Reason: ReasonTooEarly, Record: current, Found: true}
		}
		if current.LeaseRevision == math.MaxUint64 {
			return Transition{Reason: ReasonConflict, Record: current, Found: true}
		}
		if !admitLeaseExpiry(clock, command.NextLeaseExpiry) {
			return Transition{Reason: ReasonLeaseBound, Record: current, Found: true}
		}
		leaseThrough := command.NextLeaseExpiry
		current.CurrentAuthorityDigest = authority
		current.Controller = command.NextController
		current.ControllerEpoch = command.NextControllerEpoch
		current.LeaseExpiry = leaseThrough
		current.LeaseRevision++
		current.LeaseApplied = applied
		current.LastOperation = OperationRecover
		// The new holder's session is named by the replicated state machine
		// that applies the command; the kernel knows no sessions.
		current.HolderSession, current.HolderEpoch = Digest{}, 0
		current.LastCommandDigest, current.LastApplied = commandDigest, applied
		return Transition{Reason: ReasonApplied, Mutated: true, Record: current, Found: true}

	case OperationRelease:
		if !found {
			return Transition{Reason: ReasonConflict}
		}
		if current.Status == StatusReleased {
			if current.PrepareTerminalDigest == command.PrepareTerminalDigest &&
				matchesAcquireCertificateValidated(current, command.AcquireCertificateDigest) {
				return Transition{Reason: ReasonApplied, Record: current, Found: true}
			}
			return Transition{Reason: ReasonConflict, Record: current, Found: true}
		}
		if current.Status != StatusActive {
			return Transition{Reason: ReasonTerminal, Record: current, Found: true}
		}
		if !matchesAcquireCertificateValidated(current, command.AcquireCertificateDigest) {
			return Transition{Reason: ReasonConflict, Record: current, Found: true}
		}
		if !matchesExpectedLease(current, command) {
			return Transition{Reason: ReasonLeaseMismatch, Record: current, Found: true}
		}
		current.Status = StatusReleased
		current.TerminalAuthorityDigest = authority
		current.TerminalApplied = applied
		current.PrepareTerminalDigest = command.PrepareTerminalDigest
		current.LastOperation = OperationRelease
		current.HolderSession, current.HolderEpoch = Digest{}, 0
		current.LastCommandDigest, current.LastApplied = commandDigest, applied
		return Transition{Reason: ReasonApplied, Mutated: true, Record: current, Found: true}

	case OperationExpire:
		if !found {
			record := Record{
				Status: StatusExpired, LastOperation: OperationExpire,
				PinID: command.PinID, Binding: command.Binding,
				AcquireAuthorityDigest: authority, CurrentAuthorityDigest: authority,
				TerminalAuthorityDigest: authority,
				Controller:              command.ExpectedController,
				ControllerEpoch:         command.ExpectedControllerEpoch,
				LeaseExpiry:             command.ExpectedLeaseExpiry,
				TerminalApplied:         applied,
				LastCommandDigest:       commandDigest, LastApplied: applied,
			}
			return Transition{Reason: ReasonApplied, Mutated: true, Record: record, Found: true}
		}
		if current.Status == StatusExpired {
			if current.Controller == command.ExpectedController &&
				current.ControllerEpoch == command.ExpectedControllerEpoch &&
				current.LeaseExpiry == command.ExpectedLeaseExpiry &&
				current.TerminalApplied == applied {
				return Transition{Reason: ReasonApplied, Record: current, Found: true}
			}
			return Transition{Reason: ReasonConflict, Record: current, Found: true}
		}
		if current.Status != StatusActive {
			return Transition{Reason: ReasonTerminal, Record: current, Found: true}
		}
		if !matchesExpectedLease(current, command) {
			return Transition{Reason: ReasonLeaseMismatch, Record: current, Found: true}
		}
		if LeaseLive(clock, current.LeaseExpiry) {
			return Transition{Reason: ReasonTooEarly, Record: current, Found: true}
		}
		current.Status = StatusExpired
		current.TerminalAuthorityDigest = authority
		current.TerminalApplied = applied
		current.LastOperation = OperationExpire
		current.HolderSession, current.HolderEpoch = Digest{}, 0
		current.LastCommandDigest, current.LastApplied = commandDigest, applied
		return Transition{Reason: ReasonApplied, Mutated: true, Record: current, Found: true}
	default:
		return Transition{Reason: ReasonInvalid}
	}
}

func matchesExpectedLease(record Record, command Command) bool {
	return record.Controller == command.ExpectedController &&
		record.ControllerEpoch == command.ExpectedControllerEpoch &&
		record.LeaseExpiry == command.ExpectedLeaseExpiry &&
		record.LeaseRevision == command.ExpectedLeaseRevision
}

func matchesAcquireCertificateValidated(record Record, expected Digest) bool {
	certificate, ok := record.acquireCertificateUnchecked()
	if !ok {
		return false
	}
	return acquireCertificateDigestUnchecked(certificate) == expected
}
