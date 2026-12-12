package executionpin

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"slices"
)

// recordBindingEnd follows the 8-byte magic, status, operation, 6 zero bytes,
// and the 32-byte PinID.
const (
	recordBindingEnd = 48 + bindingBytes
	RecordBytes      = recordBindingEnd + 352
)

var (
	recordMagic          = [8]byte{'V', 'E', 'L', 'R', 'E', 'C', 0, 0}
	recordChecksumDomain = []byte("vibedb/logical-execution-pin/record-checksum\x00")
)

type Status uint8

const (
	StatusActive Status = iota + 1
	StatusReleased
	StatusExpired
)

// Record is the compact durable lifecycle. Immutable acquisition facts and
// the latest lease/terminal facts are sufficient to reconstruct transferable
// certificates without retaining their larger encoded forms.
type Record struct {
	Status                 Status
	LastOperation          Operation
	PinID                  PinID
	Binding                Binding
	AcquireAuthorityDigest Digest
	CurrentAuthorityDigest Digest

	AcquireApplied         uint64
	AcquireController      ID
	AcquireControllerEpoch uint64
	// AcquireLeaseExpiry and LeaseExpiry are wall-time nanoseconds on the
	// ledger-home group's replicated commit clock (see LeaseLive).
	AcquireLeaseExpiry uint64

	Controller      ID
	ControllerEpoch uint64
	LeaseExpiry     uint64
	LeaseRevision   uint64
	LeaseApplied    uint64

	TerminalApplied         uint64
	TerminalAuthorityDigest Digest
	PrepareTerminalDigest   Digest

	LastCommandDigest Digest
	LastApplied       uint64

	// HolderSession and HolderEpoch name the execution session whose
	// command installed the current lease of an active pin: the session's
	// replicated digest and its epoch. Both are zero when the lease came
	// from a sessionless ledger-borne Acquire and on every terminal record.
	// The ledger-home group reclaims the named session in the entry that
	// moves the lease to another session or releases the pin.
	HolderSession Digest
	HolderEpoch   uint64
}

// validFields checks every non-cryptographic invariant of record. Callers that
// also verify record.PinID == DerivePinID(record.Binding) get the full Valid
// guarantee without repeating SHA-256 hashing.
func (record Record) validFields() bool {
	if !record.Binding.Valid() || record.PinID == (PinID{}) ||
		record.AcquireAuthorityDigest == (Digest{}) ||
		record.CurrentAuthorityDigest == (Digest{}) ||
		record.Status < StatusActive || record.Status > StatusExpired ||
		record.LastOperation < OperationAcquire || record.LastOperation > OperationExpire ||
		record.Controller == (ID{}) || record.ControllerEpoch == 0 || record.LeaseExpiry == 0 ||
		record.LastCommandDigest == (Digest{}) || record.LastApplied == 0 ||
		(record.HolderSession == (Digest{})) != (record.HolderEpoch == 0) ||
		record.Status != StatusActive && record.HolderEpoch != 0 {
		return false
	}
	acquired := record.AcquireApplied != 0
	if acquired {
		if record.AcquireController == (ID{}) || record.AcquireControllerEpoch == 0 ||
			record.AcquireLeaseExpiry == 0 || record.LeaseRevision == 0 ||
			record.LeaseApplied < record.AcquireApplied {
			return false
		}
	} else if record.AcquireController != (ID{}) || record.AcquireControllerEpoch != 0 ||
		record.AcquireLeaseExpiry != 0 || record.LeaseRevision != 0 || record.LeaseApplied != 0 {
		return false
	}
	switch record.Status {
	case StatusActive:
		if !acquired || record.TerminalApplied != 0 ||
			record.TerminalAuthorityDigest != (Digest{}) || record.PrepareTerminalDigest != (Digest{}) {
			return false
		}
		if record.LastOperation == OperationAcquire {
			return record.LastApplied == record.AcquireApplied
		}
		return (record.LastOperation == OperationRenew || record.LastOperation == OperationRecover) &&
			record.LastApplied == record.LeaseApplied
	case StatusReleased:
		return acquired && record.TerminalApplied >= record.AcquireApplied &&
			record.TerminalAuthorityDigest != (Digest{}) &&
			record.PrepareTerminalDigest != (Digest{}) &&
			record.LastOperation == OperationRelease && record.LastApplied == record.TerminalApplied
	case StatusExpired:
		return record.TerminalApplied != 0 && record.PrepareTerminalDigest == (Digest{}) &&
			record.TerminalAuthorityDigest != (Digest{}) &&
			record.TerminalApplied > record.LeaseApplied &&
			record.LastOperation == OperationExpire && record.LastApplied == record.TerminalApplied
	default:
		return false
	}
}

func (record Record) Valid() bool {
	if !record.validFields() {
		return false
	}
	derived, err := DerivePinID(record.Binding)
	return err == nil && record.PinID == derived
}

func growZero(dst []byte, n int) []byte {
	start := len(dst)
	dst = slices.Grow(dst, n)[:start+n]
	clear(dst[start:])
	return dst
}

func AppendRecord(dst []byte, record Record) ([]byte, error) {
	if !record.Valid() {
		return dst, ErrCorrupt
	}
	start := len(dst)
	dst = growZero(dst, RecordBytes)
	frame := dst[start:]
	copy(frame[0:8], recordMagic[:])
	frame[8], frame[9] = byte(record.Status), byte(record.LastOperation)
	copy(frame[16:48], record.PinID[:])
	encodedBinding := appendBinding(frame[48:48], record.Binding)
	if len(encodedBinding) != bindingBytes {
		panic("executionpin: impossible binding geometry")
	}
	tail := frame[recordBindingEnd:]
	copy(tail[0:32], record.AcquireAuthorityDigest[:])
	copy(tail[32:64], record.CurrentAuthorityDigest[:])
	binary.LittleEndian.PutUint64(tail[64:72], record.AcquireApplied)
	copy(tail[72:88], record.AcquireController[:])
	binary.LittleEndian.PutUint64(tail[88:96], record.AcquireControllerEpoch)
	binary.LittleEndian.PutUint64(tail[96:104], record.AcquireLeaseExpiry)
	copy(tail[104:120], record.Controller[:])
	binary.LittleEndian.PutUint64(tail[120:128], record.ControllerEpoch)
	binary.LittleEndian.PutUint64(tail[128:136], record.LeaseExpiry)
	binary.LittleEndian.PutUint64(tail[136:144], record.LeaseRevision)
	binary.LittleEndian.PutUint64(tail[144:152], record.LeaseApplied)
	binary.LittleEndian.PutUint64(tail[152:160], record.TerminalApplied)
	copy(tail[160:192], record.PrepareTerminalDigest[:])
	binary.LittleEndian.PutUint64(tail[192:200], record.HolderEpoch)
	copy(tail[200:232], record.LastCommandDigest[:])
	binary.LittleEndian.PutUint64(tail[232:240], record.LastApplied)
	copy(tail[240:272], record.TerminalAuthorityDigest[:])
	copy(tail[272:304], record.HolderSession[:])
	sealSHA(frame, recordChecksumDomain)
	return dst, nil
}

func OpenRecord(raw []byte) (Record, error) {
	if len(raw) != RecordBytes || !bytes.Equal(raw[0:8], recordMagic[:]) ||
		!allZero(raw[10:16]) || !allZero(raw[recordBindingEnd+304:recordBindingEnd+320]) ||
		!verifySHA(raw, recordChecksumDomain) {
		return Record{}, ErrCorrupt
	}
	binding, ok := openBinding(raw[48:recordBindingEnd])
	if !ok {
		return Record{}, ErrCorrupt
	}
	record := Record{Status: Status(raw[8]), LastOperation: Operation(raw[9]), Binding: binding}
	copy(record.PinID[:], raw[16:48])
	tail := raw[recordBindingEnd:]
	copy(record.AcquireAuthorityDigest[:], tail[0:32])
	copy(record.CurrentAuthorityDigest[:], tail[32:64])
	record.AcquireApplied = binary.LittleEndian.Uint64(tail[64:72])
	copy(record.AcquireController[:], tail[72:88])
	record.AcquireControllerEpoch = binary.LittleEndian.Uint64(tail[88:96])
	record.AcquireLeaseExpiry = binary.LittleEndian.Uint64(tail[96:104])
	copy(record.Controller[:], tail[104:120])
	record.ControllerEpoch = binary.LittleEndian.Uint64(tail[120:128])
	record.LeaseExpiry = binary.LittleEndian.Uint64(tail[128:136])
	record.LeaseRevision = binary.LittleEndian.Uint64(tail[136:144])
	record.LeaseApplied = binary.LittleEndian.Uint64(tail[144:152])
	record.TerminalApplied = binary.LittleEndian.Uint64(tail[152:160])
	copy(record.PrepareTerminalDigest[:], tail[160:192])
	record.HolderEpoch = binary.LittleEndian.Uint64(tail[192:200])
	copy(record.LastCommandDigest[:], tail[200:232])
	record.LastApplied = binary.LittleEndian.Uint64(tail[232:240])
	copy(record.TerminalAuthorityDigest[:], tail[240:272])
	copy(record.HolderSession[:], tail[272:304])
	if !record.Valid() {
		return Record{}, ErrCorrupt
	}
	return record, nil
}

func sealSHA(frame []byte, domain []byte) {
	hash := sha256.New()
	_, _ = hash.Write(domain)
	_, _ = hash.Write(frame[:len(frame)-sha256.Size])
	_ = hash.Sum(frame[len(frame)-sha256.Size : len(frame)-sha256.Size])
}

func verifySHA(frame []byte, domain []byte) bool {
	if len(frame) < sha256.Size {
		return false
	}
	var digest [sha256.Size]byte
	hash := sha256.New()
	_, _ = hash.Write(domain)
	_, _ = hash.Write(frame[:len(frame)-sha256.Size])
	_ = hash.Sum(digest[:0])
	return bytes.Equal(digest[:], frame[len(frame)-sha256.Size:])
}
