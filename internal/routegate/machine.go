package routegate

import (
	"encoding/binary"
	"math"
)

const (
	// MaxSnapshotBytes is the hard encoded-state admission ceiling used to
	// derive the maximum retained record count of one shard's gate image.
	MaxSnapshotBytes = uint64(64 << 20)

	// SnapshotHeaderBytes, SnapshotRecordBytes, and SnapshotChecksumBytes are
	// the exact canonical snapshot geometry.
	SnapshotHeaderBytes   = 136
	SnapshotRecordBytes   = 80
	SnapshotChecksumBytes = 4

	// MaxRetainedRecords is the derived per-shard state bound.
	MaxRetainedRecords = (MaxSnapshotBytes - SnapshotHeaderBytes -
		SnapshotChecksumBytes) / SnapshotRecordBytes
)

// PinState is the state of one retained pin record. No route-gate command
// creates a pin: the pin counters, the pin rows, and the snapshot's record
// section are part of the stored gate image and are always empty, so the
// stored image and every status read report zero pins.
type PinState uint8

const (
	PinInvalid PinState = iota
	PinHeld
	PinReleased
)

// DrainState is the durable state of the sole exclusive topology drain.
type DrainState uint8

const (
	DrainNone DrainState = iota
	DrainPending
	DrainActive
	DrainReleased
)

// Reason explains a deterministic transition result. Rejections are normal
// replicated outcomes rather than Go errors.
type Reason uint8

const (
	ReasonInvalid Reason = iota
	ReasonDrainPending
	ReasonDrainAcquired
	ReasonDrainReleased
	ReasonCompacted
	ReasonIdempotent
	ReasonIdentityConflict
	ReasonStaleEpoch
	ReasonNotFound
	ReasonDrainBusy
	ReasonExhausted
)

// PinRecord is a fixed semantic record of the stored gate image.
type PinRecord struct {
	Identity Identity
	Binding  Binding
	Epoch    uint64
	State    PinState
}

// storedPin deliberately omits Identity because it is already the hash-table
// key. Keeping the duplicate out of every live record saves 32 bytes per pin.
type storedPin struct {
	Binding Binding
	Epoch   uint64
	State   PinState
}

// DrainRecord is the one pending, active, or released exclusive operation.
type DrainRecord struct {
	Identity Identity
	Binding  Binding
	Epoch    uint64
	State    DrainState
}

// Status is a constant-size state cut returned after every transition.
// HeldTransactions is the owning group's count of active transactions
// (prepared participants and unretired coordinators); Drain.State reports a
// stored active drain as pending while it is nonzero, so a drain is active
// only once pins and holds are both zero.
// ActivePins, ReleasedPins, and RetainedRecords are fixed fields of the
// status, outcome, and head formats; no command creates a pin, so they are
// zero.
type Status struct {
	Revision         uint64
	Epoch            uint64
	ActivePins       uint64
	ReleasedPins     uint64
	RetainedRecords  uint64
	HeldTransactions uint64
	Drain            DrainRecord
}

// Outcome is the deterministic result of one replicated transition. Mutated
// is false for idempotent and rejected commands.
type Outcome struct {
	Reason  Reason
	Mutated bool
	Status  Status
}

// Machine is one shard-local gate. It is intentionally not synchronized:
// callers apply commands on the owning Raft state-machine lane. maxRecords is
// the total retained-record bound of the stored image.
//
// The stored drain record tracks pins alone: it is pending while a pin is
// held and active once none is, and since no command creates a pin a stored
// drain is active from BeginExclusive on. held is the owner's count of active
// transactions, which the owner derives from its own replicated
// state and keeps current with SetHeldTransactions; it is never stored here.
// A stored active drain is reported, and behaves, as pending while held is
// nonzero, so the entry that releases the last hold activates the drain
// without writing a gate row. A held drain can still be released by its
// owner.
type Machine struct {
	revision     uint64
	epoch        uint64
	activePins   uint64
	releasedPins uint64
	retainedPins uint64
	held         uint64
	maxRecords   uint64
	pins         map[Identity]storedPin // nil when empty to avoid eager map allocations
	drain        DrainRecord
}

// NewMachine constructs an empty gate. initialEpoch and maxRecords must be
// nonzero; maxRecords is bounded by the exact 64 MiB snapshot geometry.
func NewMachine(initialEpoch, maxRecords uint64) (*Machine, bool) {
	if initialEpoch == 0 || maxRecords == 0 || maxRecords > MaxRetainedRecords {
		return nil, false
	}
	return &Machine{
		epoch:      initialEpoch,
		maxRecords: maxRecords,
	}, true
}

// Status returns the current constant-size counters and the drain record as
// it is in effect: a stored active drain is pending while transactions hold
// the gate.
func (machine *Machine) Status() Status {
	if machine == nil {
		return Status{}
	}
	drain := machine.drain
	if drain.State == DrainActive && machine.held != 0 {
		drain.State = DrainPending
	}
	return Status{
		Revision: machine.revision, Epoch: machine.epoch,
		ActivePins: machine.activePins, ReleasedPins: machine.releasedPins,
		RetainedRecords: machine.retainedPins, HeldTransactions: machine.held,
		Drain: drain,
	}
}

// SetHeldTransactions records the owner's current count of active
// transactions. The owner calls it whenever that count changes
// and after every open, so the gate is a function of replicated state alone.
// It writes nothing the gate stores.
func (machine *Machine) SetHeldTransactions(held uint64) {
	if machine != nil {
		machine.held = held
	}
}

// Draining reports whether a drain is pending or active, during which the
// owner refuses every command that would add a held transaction.
func (machine *Machine) Draining() bool {
	return machine != nil &&
		(machine.drain.State == DrainPending || machine.drain.State == DrainActive)
}

// Apply performs one deterministic replicated transition.
func (machine *Machine) Apply(command Command) Outcome {
	return machine.apply(&command, true)
}

// Preview returns the exact next outcome without mutating the gate. It reads
// the fixed head and allocates no memory. A
// state-machine adapter can therefore persist the derived rows atomically and
// invoke Apply only after durable commit, without cloning the retained map.
func (machine *Machine) Preview(command Command) Outcome {
	if machine == nil {
		return Outcome{Reason: ReasonInvalid}
	}
	preview := *machine
	return preview.apply(&command, false)
}

func (machine *Machine) apply(command *Command, writePins bool) Outcome {
	if machine == nil || !validCommandPtr(command) {
		return Outcome{Reason: ReasonInvalid}
	}
	var reason Reason
	var mutated bool
	switch command.Operation {
	case OperationBeginExclusive:
		reason, mutated = machine.beginDrain(command)
	case OperationReleaseExclusive:
		reason, mutated = machine.releaseDrain(command)
	case OperationCompactReleased:
		reason, mutated = machine.compact(command, writePins)
	default:
		reason = ReasonInvalid
	}
	return Outcome{Reason: reason, Mutated: mutated, Status: machine.Status()}
}

func (machine *Machine) beginDrain(command *Command) (Reason, bool) {
	if command.Epoch != machine.epoch {
		return ReasonStaleEpoch, false
	}
	if machine.drain.State == DrainPending || machine.drain.State == DrainActive {
		if machine.drain.Identity == command.Identity &&
			machine.drain.Binding == command.Binding && machine.drain.Epoch == command.Epoch {
			return ReasonIdempotent, false
		}
		return ReasonIdentityConflict, false
	}
	if !machine.canMutate() {
		return ReasonExhausted, false
	}
	state, reason := DrainActive, ReasonDrainAcquired
	if machine.activePins != 0 {
		state, reason = DrainPending, ReasonDrainPending
	} else if machine.held != 0 {
		reason = ReasonDrainPending
	}
	machine.drain = DrainRecord{
		Identity: command.Identity, Binding: command.Binding,
		Epoch: command.Epoch, State: state,
	}
	machine.revision++
	return reason, true
}

func (machine *Machine) releaseDrain(command *Command) (Reason, bool) {
	if machine.drain.Identity == command.Identity &&
		machine.drain.Binding == command.Binding && machine.drain.Epoch == command.Epoch &&
		machine.drain.State == DrainReleased {
		return ReasonIdempotent, false
	}
	if command.Epoch != machine.epoch {
		return ReasonStaleEpoch, false
	}
	if machine.drain.State == DrainNone {
		return ReasonNotFound, false
	}
	if machine.drain.Identity != command.Identity || machine.drain.Binding != command.Binding ||
		machine.drain.Epoch != command.Epoch {
		return ReasonIdentityConflict, false
	}
	// A drain held only by the owner's active transactions is still released:
	// its operation abandons it before it was ever reported active, so nothing
	// relied on it, and keeping it would refuse the group's prepares until the
	// operation came back.
	if machine.drain.State != DrainActive || machine.activePins != 0 {
		return ReasonDrainBusy, false
	}
	if !machine.canAdvanceEpoch() {
		return ReasonExhausted, false
	}
	machine.drain.State = DrainReleased
	machine.epoch++
	machine.revision++
	return ReasonDrainReleased, true
}

func (machine *Machine) compact(command *Command, writePin bool) (Reason, bool) {
	if command.Epoch != machine.epoch {
		return ReasonStaleEpoch, false
	}
	if machine.drain.State == DrainPending || machine.drain.State == DrainActive {
		return ReasonDrainBusy, false
	}
	if !machine.canAdvanceEpoch() {
		return ReasonExhausted, false
	}
	identity, found := machine.CompactCandidate()
	if found {
		if writePin {
			delete(machine.pins, identity)
		}
		machine.releasedPins--
		machine.retainedPins--
	}
	if machine.drain.State == DrainReleased {
		machine.drain = DrainRecord{}
	}
	machine.epoch++
	machine.revision++
	return ReasonCompacted, true
}

// CompactCandidate returns the deterministic single tombstone reclaimed by
// the next successful compaction. One-record compaction keeps every replicated
// transition constant-write.
func (machine *Machine) CompactCandidate() (Identity, bool) {
	if machine == nil || len(machine.pins) == 0 {
		return Identity{}, false
	}
	var candidate Identity
	found := false
	for identity, record := range machine.pins {
		if record.State != PinReleased || found && compareIdentity(&identity, &candidate) >= 0 {
			continue
		}
		candidate, found = identity, true
	}
	return candidate, found
}

// compareIdentity compares two 32-byte identities in lexicographic byte order
// using 4 big-endian uint64 word loads instead of byte-by-byte iteration.
func compareIdentity(left, right *Identity) int {
	if a, b := binary.BigEndian.Uint64(left[0:8]), binary.BigEndian.Uint64(right[0:8]); a != b {
		if a < b {
			return -1
		}
		return 1
	}
	if a, b := binary.BigEndian.Uint64(left[8:16]), binary.BigEndian.Uint64(right[8:16]); a != b {
		if a < b {
			return -1
		}
		return 1
	}
	if a, b := binary.BigEndian.Uint64(left[16:24]), binary.BigEndian.Uint64(right[16:24]); a != b {
		if a < b {
			return -1
		}
		return 1
	}
	if a, b := binary.BigEndian.Uint64(left[24:32]), binary.BigEndian.Uint64(right[24:32]); a != b {
		if a < b {
			return -1
		}
		return 1
	}
	return 0
}

func (machine *Machine) canMutate() bool { return machine.revision != math.MaxUint64 }

func (machine *Machine) canAdvanceEpoch() bool {
	return machine.revision != math.MaxUint64 && machine.epoch != math.MaxUint64
}
