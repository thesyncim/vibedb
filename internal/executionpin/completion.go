package executionpin

import (
	"bytes"
	"crypto/sha256"
)

// CompletionBytes is a 16-byte header, the acquire, lease, and terminal
// certificate slots, and a 32-byte checksum.
const CompletionBytes = 16 + AcquireCertificateBytes + LeaseCertificateBytes + TerminalCertificateBytes + 32

var (
	completionMagic          = [8]byte{'V', 'E', 'L', 'C', 'P', 'L', 0, 0}
	completionChecksumDomain = []byte("vibedb/logical-execution-pin/completion-checksum\x00")
)

// Completion is the exact transferable proof set. Active results carry the
// immutable acquisition and current lease certificates. Released results add
// the PrepareTerminal-bound terminal certificate. An expiry tombstone created
// before acquire canonically carries only its terminal certificate.
type Completion struct {
	Operation Operation
	Status    Status
	Found     bool
	Acquire   AcquireCertificate
	Lease     LeaseCertificate
	Terminal  TerminalCertificate
}

// validStructure validates all non-cryptographic fields and cross-field
// invariants of completion, reporting whether Acquire and Lease are present.
func (completion Completion) validStructure() (ok, hasAcquire, hasLease, hasTerminal bool) {
	if completion.Operation < OperationAcquire || completion.Operation > OperationExpire {
		return false, false, false, false
	}
	if !completion.Found {
		ok = completion.Status == 0 && completion.Acquire == (AcquireCertificate{}) &&
			completion.Lease == (LeaseCertificate{}) &&
			completion.Terminal == (TerminalCertificate{})
		return ok, false, false, false
	}
	if completion.Status < StatusActive || completion.Status > StatusExpired {
		return false, false, false, false
	}
	if completion.Status == StatusActive {
		ok = completion.Acquire.validFields() && completion.Lease.Valid() &&
			completion.Terminal == (TerminalCertificate{}) &&
			completion.Acquire.PinID == completion.Lease.PinID
		return ok, ok, ok, false
	}
	if !completion.Terminal.Valid() || completion.Terminal.Status != completion.Status {
		return false, false, false, false
	}
	if completion.Acquire == (AcquireCertificate{}) && completion.Lease == (LeaseCertificate{}) {
		ok = completion.Status == StatusExpired &&
			completion.Terminal.AcquireCertificateDigest == (Digest{}) &&
			completion.Terminal.LeaseCertificateDigest == (Digest{})
		return ok, false, false, ok
	}
	ok = completion.Acquire.validFields() && completion.Lease.Valid() &&
		completion.Acquire.PinID == completion.Lease.PinID &&
		completion.Acquire.PinID == completion.Terminal.PinID
	return ok, ok, ok, ok
}

func (completion Completion) Valid() bool {
	ok, hasAcquire, hasLease, hasTerminal := completion.validStructure()
	if !ok {
		return false
	}
	if !hasAcquire {
		return true
	}
	derived, err := DerivePinID(completion.Acquire.Binding)
	if err != nil || derived != completion.Acquire.PinID {
		return false
	}
	acquireDigest := acquireCertificateDigestUnchecked(completion.Acquire)
	if acquireDigest != completion.Lease.AcquireCertificateDigest {
		return false
	}
	if !hasTerminal {
		return true
	}
	if acquireDigest != completion.Terminal.AcquireCertificateDigest {
		return false
	}
	if hasLease {
		leaseDigest := leaseCertificateDigestUnchecked(completion.Lease)
		if leaseDigest != completion.Terminal.LeaseCertificateDigest {
			return false
		}
	}
	return true
}

func AppendCompletion(dst []byte, completion Completion) ([]byte, error) {
	ok, hasAcquire, hasLease, hasTerminal := completion.validStructure()
	if !ok {
		return dst, ErrCorrupt
	}
	if hasAcquire {
		derived, err := DerivePinID(completion.Acquire.Binding)
		if err != nil || derived != completion.Acquire.PinID {
			return dst, ErrCorrupt
		}
	}
	start := len(dst)
	dst = growZero(dst, CompletionBytes)
	frame := dst[start:]
	copy(frame[0:8], completionMagic[:])
	frame[8], frame[9] = byte(completion.Operation), byte(completion.Status)
	if completion.Found {
		frame[10] = 1
	}
	if hasAcquire {
		acquireSlice := appendAcquireCertificateUnchecked(frame[16:16], completion.Acquire)
		acquireDigest := Digest(sha256.Sum256(acquireSlice))
		if acquireDigest != completion.Lease.AcquireCertificateDigest ||
			(hasTerminal && acquireDigest != completion.Terminal.AcquireCertificateDigest) {
			return dst[:start], ErrCorrupt
		}
	}
	if hasLease {
		leaseStart := 16 + AcquireCertificateBytes
		leaseSlice := appendLeaseCertificateUnchecked(frame[leaseStart:leaseStart], completion.Lease)
		if hasTerminal {
			leaseDigest := Digest(sha256.Sum256(leaseSlice))
			if leaseDigest != completion.Terminal.LeaseCertificateDigest {
				return dst[:start], ErrCorrupt
			}
		}
	}
	if hasTerminal {
		termStart := 16 + AcquireCertificateBytes + LeaseCertificateBytes
		appendTerminalCertificateUnchecked(frame[termStart:termStart], completion.Terminal)
	}
	sealSHA(frame, completionChecksumDomain)
	return dst, nil
}

func OpenCompletion(raw []byte) (Completion, error) {
	if len(raw) != CompletionBytes || !bytes.Equal(raw[0:8], completionMagic[:]) ||
		raw[10] > 1 || !allZero(raw[11:16]) || !verifySHA(raw, completionChecksumDomain) {
		return Completion{}, ErrCorrupt
	}
	completion := Completion{
		Operation: Operation(raw[8]), Status: Status(raw[9]), Found: raw[10] == 1,
	}
	acquireRaw := raw[16 : 16+AcquireCertificateBytes]
	leaseStart := 16 + AcquireCertificateBytes
	leaseRaw := raw[leaseStart : leaseStart+LeaseCertificateBytes]
	terminalStart := leaseStart + LeaseCertificateBytes
	terminalRaw := raw[terminalStart : terminalStart+TerminalCertificateBytes]
	var err error
	hasAcquireRaw := !allZero(acquireRaw)
	if hasAcquireRaw {
		completion.Acquire, err = OpenAcquireCertificate(acquireRaw)
		if err != nil {
			return Completion{}, err
		}
	}
	hasLeaseRaw := !allZero(leaseRaw)
	if hasLeaseRaw {
		completion.Lease, err = OpenLeaseCertificate(leaseRaw)
		if err != nil {
			return Completion{}, err
		}
	}
	if !allZero(terminalRaw) {
		completion.Terminal, err = OpenTerminalCertificate(terminalRaw)
		if err != nil {
			return Completion{}, err
		}
	}
	ok, hasAcquire, hasLease, hasTerminal := completion.validStructure()
	if !ok {
		return Completion{}, ErrCorrupt
	}
	// Each present certificate already passed canonical Open* validation, so
	// its raw slice in raw IS its canonical encoding: hash directly without
	// re-encoding or re-deriving PinID.
	if hasAcquire {
		if !hasAcquireRaw {
			return Completion{}, ErrCorrupt
		}
		acquireDigest := Digest(sha256.Sum256(acquireRaw))
		if acquireDigest != completion.Lease.AcquireCertificateDigest ||
			(hasTerminal && acquireDigest != completion.Terminal.AcquireCertificateDigest) {
			return Completion{}, ErrCorrupt
		}
	}
	if hasLease && hasTerminal {
		if !hasLeaseRaw {
			return Completion{}, ErrCorrupt
		}
		leaseDigest := Digest(sha256.Sum256(leaseRaw))
		if leaseDigest != completion.Terminal.LeaseCertificateDigest {
			return Completion{}, ErrCorrupt
		}
	}
	return completion, nil
}

func CompletionFromRecord(operation Operation, record Record) (Completion, error) {
	if operation < OperationAcquire || operation > OperationExpire || !record.validFields() {
		return Completion{}, ErrCorrupt
	}
	bindingDigest, err := BindingDigest(record.Binding)
	if err != nil {
		return Completion{}, ErrCorrupt
	}
	derived, err := DerivePinIDFromBindingDigest(bindingDigest)
	if err != nil || derived != record.PinID {
		return Completion{}, ErrCorrupt
	}
	completion := Completion{Operation: operation, Status: record.Status, Found: true}
	var acquireDigest, leaseDigest Digest
	if acquire, ok := record.acquireCertificateUnchecked(); ok {
		if record.LeaseRevision == 0 || record.LeaseApplied == 0 {
			return Completion{}, ErrCorrupt
		}
		acquireDigest = acquireCertificateDigestUnchecked(acquire)
		lease := LeaseCertificate{
			PinID:                    record.PinID,
			AcquireCertificateDigest: acquireDigest,
			AuthorityDigest:          record.CurrentAuthorityDigest,
			Controller:               record.Controller,
			ControllerEpoch:          record.ControllerEpoch,
			LeaseExpiry:              record.LeaseExpiry,
			Revision:                 record.LeaseRevision,
			Applied:                  record.LeaseApplied,
		}
		if !lease.Valid() {
			return Completion{}, ErrCorrupt
		}
		completion.Acquire = acquire
		completion.Lease = lease
		if record.Status != StatusActive && record.TerminalApplied != 0 {
			leaseDigest = leaseCertificateDigestUnchecked(lease)
		}
	}
	if record.Status != StatusActive && record.TerminalApplied != 0 {
		completion.Terminal = TerminalCertificate{
			Status:                   record.Status,
			PinID:                    record.PinID,
			BindingDigest:            bindingDigest,
			AcquireCertificateDigest: acquireDigest,
			LeaseCertificateDigest:   leaseDigest,
			AuthorityDigest:          record.TerminalAuthorityDigest,
			PrepareTerminalDigest:    record.PrepareTerminalDigest,
			Controller:               record.Controller,
			ControllerEpoch:          record.ControllerEpoch,
			ExpectedLeaseExpiry:      record.LeaseExpiry,
			Applied:                  record.TerminalApplied,
		}
	}
	if ok, _, _, _ := completion.validStructure(); !ok {
		return Completion{}, ErrCorrupt
	}
	return completion, nil
}

// CompletionFromApplied reconstructs the exact proof emitted when command was
// applied. A later lease or terminal transition may have advanced record; the
// caller-supplied applied index and authority are authenticated by the same
// replicated session slot that retains the command identity.
func CompletionFromApplied(
	command Command,
	record Record,
	authority Digest,
	applied uint64,
) (Completion, error) {
	if authority == (Digest{}) || applied == 0 ||
		command.PinID != record.PinID || command.Binding != record.Binding ||
		!command.validFields() || !record.validFields() {
		return Completion{}, ErrCorrupt
	}
	if command.Operation == OperationRelease || command.Operation == OperationExpire {
		if record.TerminalApplied != applied {
			return Completion{}, ErrCorrupt
		}
		return CompletionFromRecord(command.Operation, record)
	}
	derived, err := DerivePinID(command.Binding)
	if err != nil || derived != command.PinID {
		return Completion{}, ErrCorrupt
	}
	acquire, acquired := record.acquireCertificateUnchecked()
	switch command.Operation {
	case OperationAcquire:
		if !acquired || record.AcquireApplied != applied ||
			record.AcquireAuthorityDigest != authority ||
			record.AcquireController != command.NextController ||
			record.AcquireControllerEpoch != command.NextControllerEpoch ||
			record.AcquireLeaseExpiry != command.NextLeaseExpiry {
			return Completion{}, ErrCorrupt
		}
		digest := acquireCertificateDigestUnchecked(acquire)
		completion := Completion{
			Operation: OperationAcquire, Status: StatusActive, Found: true,
			Acquire: acquire,
			Lease: LeaseCertificate{
				PinID: command.PinID, AcquireCertificateDigest: digest,
				AuthorityDigest: authority, Controller: command.NextController,
				ControllerEpoch: command.NextControllerEpoch,
				LeaseExpiry:     record.AcquireLeaseExpiry, Revision: 1, Applied: applied,
			},
		}
		if ok, _, _, _ := completion.validStructure(); !ok {
			return Completion{}, ErrCorrupt
		}
		return completion, nil
	case OperationRenew, OperationRecover:
		if !acquired || command.ExpectedLeaseRevision == ^uint64(0) ||
			record.LeaseRevision < command.ExpectedLeaseRevision+1 {
			return Completion{}, ErrCorrupt
		}
		if record.LeaseRevision == command.ExpectedLeaseRevision+1 &&
			(record.LeaseApplied != applied || record.CurrentAuthorityDigest != authority ||
				record.Controller != command.NextController ||
				record.ControllerEpoch != command.NextControllerEpoch ||
				record.LeaseExpiry != command.NextLeaseExpiry) {
			return Completion{}, ErrCorrupt
		}
		digest := acquireCertificateDigestUnchecked(acquire)
		if digest != command.AcquireCertificateDigest {
			return Completion{}, ErrCorrupt
		}
		completion := Completion{
			Operation: command.Operation, Status: StatusActive, Found: true,
			Acquire: acquire,
			Lease: LeaseCertificate{
				PinID: command.PinID, AcquireCertificateDigest: digest,
				AuthorityDigest: authority, Controller: command.NextController,
				ControllerEpoch: command.NextControllerEpoch,
				LeaseExpiry:     command.NextLeaseExpiry,
				Revision:        command.ExpectedLeaseRevision + 1, Applied: applied,
			},
		}
		if ok, _, _, _ := completion.validStructure(); !ok {
			return Completion{}, ErrCorrupt
		}
		return completion, nil
	default:
		return Completion{}, ErrCorrupt
	}
}

// RefusalCompletion is the sole fixed-width negative result body. ResultCode
// remains in the outer completion envelope; no mutable record facts are
// claimed for a rejected transition.
func RefusalCompletion(operation Operation) (Completion, error) {
	completion := Completion{Operation: operation}
	if !completion.Valid() {
		return Completion{}, ErrCorrupt
	}
	return completion, nil
}
