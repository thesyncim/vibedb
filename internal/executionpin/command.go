package executionpin

import (
	"encoding/binary"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
)

// commandBindingEnd follows the 4-byte magic, operation byte, and 3 zero bytes.
const (
	commandBindingEnd = 8 + bindingBytes
	CommandBytes      = commandBindingEnd + 204
)

var (
	commandMagic = [4]byte{'V', 'E', 'L', 'P'}
	castagnoli   = crc32c.Table
)

type Operation uint8

const (
	OperationAcquire Operation = iota + 1
	OperationRenew
	OperationRecover
	OperationRelease
	OperationExpire
)

// Command is one fixed logical pin transition. A lease is (ControllerEpoch,
// LeaseExpiry): the expiry is a wall-time value, in nanoseconds, on the
// ledger-home group's replicated commit clock. The proposer names the next
// expiry in NextLeaseExpiry so every proof stays a pure function of the
// command; apply admits it only when it lies within MaxLeaseTermNanos past the
// applying entry's commit clock. Recovery and expiry are authorized only by
// that same replicated clock reaching the certified expiry, never by a local
// clock.
type Command struct {
	Operation Operation
	Binding   Binding
	PinID     PinID
	// AuthorityNode and AuthorityGeneration are the exact authenticated
	// service principal copied into the command at admission. The shard wire
	// rejects a mismatch before Raft proposal, so replicated certificates attest
	// the admitted principal rather than a caller-declared hint.
	AuthorityNode       ID
	AuthorityGeneration uint64

	ExpectedController      ID
	ExpectedControllerEpoch uint64
	NextController          ID
	NextControllerEpoch     uint64
	ExpectedLeaseExpiry     uint64
	ExpectedLeaseRevision   uint64
	NextLeaseExpiry         uint64

	PrepareTerminalDigest    Digest
	AcquireCertificateDigest Digest
}

func (command Command) validFields() bool {
	if !command.Binding.Valid() || command.PinID == (PinID{}) ||
		command.AuthorityNode == (ID{}) || command.AuthorityGeneration == 0 {
		return false
	}
	expected := command.ExpectedController != (ID{}) &&
		command.ExpectedControllerEpoch != 0 && command.ExpectedLeaseExpiry != 0
	next := command.NextController != (ID{}) &&
		command.NextControllerEpoch != 0 && command.NextLeaseExpiry != 0
	switch command.Operation {
	case OperationAcquire:
		return !expected && command.ExpectedLeaseRevision == 0 && next &&
			command.PrepareTerminalDigest == (Digest{}) &&
			command.AcquireCertificateDigest == (Digest{})
	case OperationRenew:
		return expected && command.ExpectedLeaseRevision != 0 && next && command.ExpectedController == command.NextController &&
			command.ExpectedControllerEpoch == command.NextControllerEpoch &&
			command.PrepareTerminalDigest == (Digest{}) &&
			command.AcquireCertificateDigest != (Digest{})
	case OperationRecover:
		return expected && command.ExpectedLeaseRevision != 0 && next && command.NextControllerEpoch > command.ExpectedControllerEpoch &&
			command.PrepareTerminalDigest == (Digest{}) &&
			command.AcquireCertificateDigest != (Digest{})
	case OperationRelease:
		return expected && command.ExpectedLeaseRevision != 0 && !next &&
			command.PrepareTerminalDigest != (Digest{}) &&
			command.AcquireCertificateDigest != (Digest{})
	case OperationExpire:
		return expected && command.ExpectedLeaseRevision != 0 && !next &&
			command.PrepareTerminalDigest == (Digest{}) &&
			command.AcquireCertificateDigest == (Digest{})
	default:
		return false
	}
}

func (command Command) Valid() bool {
	if !command.validFields() {
		return false
	}
	derived, err := DerivePinID(command.Binding)
	return err == nil && command.PinID == derived
}

func AppendCommand(dst []byte, command Command) ([]byte, error) {
	if !command.Valid() {
		return dst, ErrCorrupt
	}
	start := len(dst)
	dst = growZero(dst, CommandBytes)
	frame := dst[start:]
	copy(frame[0:4], commandMagic[:])
	frame[4] = byte(command.Operation)
	encodedBinding := appendBinding(frame[8:8], command.Binding)
	tail := frame[commandBindingEnd:]
	copy(tail[0:32], command.PinID[:])
	copy(tail[32:48], command.AuthorityNode[:])
	binary.LittleEndian.PutUint64(tail[48:56], command.AuthorityGeneration)
	copy(tail[56:72], command.ExpectedController[:])
	binary.LittleEndian.PutUint64(tail[72:80], command.ExpectedControllerEpoch)
	copy(tail[80:96], command.NextController[:])
	binary.LittleEndian.PutUint64(tail[96:104], command.NextControllerEpoch)
	binary.LittleEndian.PutUint64(tail[104:112], command.ExpectedLeaseExpiry)
	binary.LittleEndian.PutUint64(tail[112:120], command.NextLeaseExpiry)
	copy(tail[128:160], command.PrepareTerminalDigest[:])
	copy(tail[160:192], command.AcquireCertificateDigest[:])
	binary.LittleEndian.PutUint64(tail[192:200], command.ExpectedLeaseRevision)
	if len(encodedBinding) != bindingBytes {
		panic("executionpin: impossible binding geometry")
	}
	binary.LittleEndian.PutUint32(frame[CommandBytes-4:], crc32.Checksum(frame[:CommandBytes-4], castagnoli))
	return dst, nil
}

func OpenCommand(raw []byte) (Command, error) {
	if len(raw) != CommandBytes || raw[0] != commandMagic[0] || raw[1] != commandMagic[1] ||
		raw[2] != commandMagic[2] || raw[3] != commandMagic[3] || !allZero(raw[5:8]) ||
		binary.LittleEndian.Uint32(raw[CommandBytes-4:]) !=
			crc32.Checksum(raw[:CommandBytes-4], castagnoli) {
		return Command{}, ErrCorrupt
	}
	binding, ok := openBinding(raw[8:commandBindingEnd])
	if !ok {
		return Command{}, ErrCorrupt
	}
	command := Command{Operation: Operation(raw[4]), Binding: binding}
	tail := raw[commandBindingEnd:]
	copy(command.PinID[:], tail[0:32])
	copy(command.AuthorityNode[:], tail[32:48])
	command.AuthorityGeneration = binary.LittleEndian.Uint64(tail[48:56])
	copy(command.ExpectedController[:], tail[56:72])
	command.ExpectedControllerEpoch = binary.LittleEndian.Uint64(tail[72:80])
	copy(command.NextController[:], tail[80:96])
	command.NextControllerEpoch = binary.LittleEndian.Uint64(tail[96:104])
	command.ExpectedLeaseExpiry = binary.LittleEndian.Uint64(tail[104:112])
	command.NextLeaseExpiry = binary.LittleEndian.Uint64(tail[112:120])
	if !allZero(tail[120:128]) {
		return Command{}, ErrCorrupt
	}
	copy(command.PrepareTerminalDigest[:], tail[128:160])
	copy(command.AcquireCertificateDigest[:], tail[160:192])
	command.ExpectedLeaseRevision = binary.LittleEndian.Uint64(tail[192:200])
	if !command.Valid() {
		return Command{}, ErrCorrupt
	}
	return command, nil
}
