package executionpin

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
)

const (
	// acquireBindingEnd follows the 8-byte magic and 32-byte PinID.
	acquireBindingEnd        = 40 + bindingBytes
	AcquireCertificateBytes  = acquireBindingEnd + 104
	LeaseCertificateBytes    = 184
	TerminalCertificateBytes = 288
)

var (
	acquireCertificateMagic  = [8]byte{'V', 'E', 'L', 'A', 'C', 'Q', 0, 0}
	leaseCertificateMagic    = [8]byte{'V', 'E', 'L', 'L', 'E', 'A', 0, 0}
	terminalCertificateMagic = [8]byte{'V', 'E', 'L', 'T', 'E', 'R', 0, 0}

	acquireCertificateDomain  = []byte("vibedb/logical-execution-pin/acquire-certificate\x00")
	leaseCertificateDomain    = []byte("vibedb/logical-execution-pin/lease-certificate\x00")
	terminalCertificateDomain = []byte("vibedb/logical-execution-pin/terminal-certificate\x00")
)

type AcquireCertificate struct {
	PinID           PinID
	Binding         Binding
	AuthorityDigest Digest
	Applied         uint64
	Controller      ID
	ControllerEpoch uint64
	LeaseExpiry     uint64
}

func (certificate AcquireCertificate) validFields() bool {
	return certificate.Binding.Valid() && certificate.PinID != (PinID{}) &&
		certificate.AuthorityDigest != (Digest{}) && certificate.Applied != 0 &&
		certificate.Controller != (ID{}) && certificate.ControllerEpoch != 0 &&
		certificate.LeaseExpiry != 0
}

func (certificate AcquireCertificate) Valid() bool {
	if !certificate.validFields() {
		return false
	}
	derived, err := DerivePinID(certificate.Binding)
	return err == nil && certificate.PinID == derived
}

type LeaseCertificate struct {
	PinID                    PinID
	AcquireCertificateDigest Digest
	AuthorityDigest          Digest
	Controller               ID
	ControllerEpoch          uint64
	LeaseExpiry              uint64
	Revision                 uint64
	Applied                  uint64
}

func (certificate LeaseCertificate) Valid() bool {
	return certificate.PinID != (PinID{}) &&
		certificate.AcquireCertificateDigest != (Digest{}) &&
		certificate.AuthorityDigest != (Digest{}) && certificate.Controller != (ID{}) &&
		certificate.ControllerEpoch != 0 && certificate.LeaseExpiry != 0 &&
		certificate.Revision != 0 && certificate.Applied != 0
}

type TerminalCertificate struct {
	Status Status
	PinID  PinID
	// BindingDigest is BindingDigest of the terminated pin's binding, which
	// includes its request key; it ties the terminal proof to that request.
	BindingDigest            Digest
	AcquireCertificateDigest Digest
	LeaseCertificateDigest   Digest
	AuthorityDigest          Digest
	PrepareTerminalDigest    Digest
	Controller               ID
	ControllerEpoch          uint64
	ExpectedLeaseExpiry      uint64
	Applied                  uint64
}

func (certificate TerminalCertificate) Valid() bool {
	if certificate.PinID == (PinID{}) || certificate.BindingDigest == (Digest{}) ||
		certificate.AuthorityDigest == (Digest{}) || certificate.Controller == (ID{}) ||
		certificate.ControllerEpoch == 0 || certificate.ExpectedLeaseExpiry == 0 ||
		certificate.Applied == 0 {
		return false
	}
	switch certificate.Status {
	case StatusReleased:
		return certificate.AcquireCertificateDigest != (Digest{}) &&
			certificate.LeaseCertificateDigest != (Digest{}) &&
			certificate.PrepareTerminalDigest != (Digest{})
	case StatusExpired:
		return certificate.PrepareTerminalDigest == (Digest{}) &&
			((certificate.AcquireCertificateDigest == (Digest{}) &&
				certificate.LeaseCertificateDigest == (Digest{})) ||
				(certificate.AcquireCertificateDigest != (Digest{}) &&
					certificate.LeaseCertificateDigest != (Digest{})))
	default:
		return false
	}
}

func appendAcquireCertificateUnchecked(dst []byte, certificate AcquireCertificate) []byte {
	start := len(dst)
	dst = growZero(dst, AcquireCertificateBytes)
	frame := dst[start:]
	copy(frame[0:8], acquireCertificateMagic[:])
	copy(frame[8:40], certificate.PinID[:])
	encodedBinding := appendBinding(frame[40:40], certificate.Binding)
	if len(encodedBinding) != bindingBytes {
		panic("executionpin: impossible acquire binding geometry")
	}
	tail := frame[acquireBindingEnd:]
	copy(tail[0:32], certificate.AuthorityDigest[:])
	binary.LittleEndian.PutUint64(tail[32:40], certificate.Applied)
	copy(tail[40:56], certificate.Controller[:])
	binary.LittleEndian.PutUint64(tail[56:64], certificate.ControllerEpoch)
	binary.LittleEndian.PutUint64(tail[64:72], certificate.LeaseExpiry)
	sealSHA(frame, acquireCertificateDomain)
	return dst
}

func AppendAcquireCertificate(dst []byte, certificate AcquireCertificate) ([]byte, error) {
	if !certificate.Valid() {
		return dst, ErrCorrupt
	}
	return appendAcquireCertificateUnchecked(dst, certificate), nil
}

func OpenAcquireCertificate(raw []byte) (AcquireCertificate, error) {
	if len(raw) != AcquireCertificateBytes || !bytes.Equal(raw[0:8], acquireCertificateMagic[:]) ||
		!verifySHA(raw, acquireCertificateDomain) {
		return AcquireCertificate{}, ErrCorrupt
	}
	binding, ok := openBinding(raw[40:acquireBindingEnd])
	if !ok {
		return AcquireCertificate{}, ErrCorrupt
	}
	certificate := AcquireCertificate{Binding: binding}
	copy(certificate.PinID[:], raw[8:40])
	tail := raw[acquireBindingEnd:]
	copy(certificate.AuthorityDigest[:], tail[0:32])
	certificate.Applied = binary.LittleEndian.Uint64(tail[32:40])
	copy(certificate.Controller[:], tail[40:56])
	certificate.ControllerEpoch = binary.LittleEndian.Uint64(tail[56:64])
	certificate.LeaseExpiry = binary.LittleEndian.Uint64(tail[64:72])
	if !certificate.Valid() {
		return AcquireCertificate{}, ErrCorrupt
	}
	return certificate, nil
}

func appendLeaseCertificateUnchecked(dst []byte, certificate LeaseCertificate) []byte {
	start := len(dst)
	dst = growZero(dst, LeaseCertificateBytes)
	frame := dst[start:]
	copy(frame[0:8], leaseCertificateMagic[:])
	copy(frame[8:40], certificate.PinID[:])
	copy(frame[40:72], certificate.AcquireCertificateDigest[:])
	copy(frame[72:104], certificate.AuthorityDigest[:])
	copy(frame[104:120], certificate.Controller[:])
	binary.LittleEndian.PutUint64(frame[120:128], certificate.ControllerEpoch)
	binary.LittleEndian.PutUint64(frame[128:136], certificate.LeaseExpiry)
	binary.LittleEndian.PutUint64(frame[136:144], certificate.Revision)
	binary.LittleEndian.PutUint64(frame[144:152], certificate.Applied)
	sealSHA(frame, leaseCertificateDomain)
	return dst
}

func AppendLeaseCertificate(dst []byte, certificate LeaseCertificate) ([]byte, error) {
	if !certificate.Valid() {
		return dst, ErrCorrupt
	}
	return appendLeaseCertificateUnchecked(dst, certificate), nil
}

func OpenLeaseCertificate(raw []byte) (LeaseCertificate, error) {
	if len(raw) != LeaseCertificateBytes || !bytes.Equal(raw[0:8], leaseCertificateMagic[:]) ||
		!verifySHA(raw, leaseCertificateDomain) {
		return LeaseCertificate{}, ErrCorrupt
	}
	var certificate LeaseCertificate
	copy(certificate.PinID[:], raw[8:40])
	copy(certificate.AcquireCertificateDigest[:], raw[40:72])
	copy(certificate.AuthorityDigest[:], raw[72:104])
	copy(certificate.Controller[:], raw[104:120])
	certificate.ControllerEpoch = binary.LittleEndian.Uint64(raw[120:128])
	certificate.LeaseExpiry = binary.LittleEndian.Uint64(raw[128:136])
	certificate.Revision = binary.LittleEndian.Uint64(raw[136:144])
	certificate.Applied = binary.LittleEndian.Uint64(raw[144:152])
	if !certificate.Valid() {
		return LeaseCertificate{}, ErrCorrupt
	}
	return certificate, nil
}

func appendTerminalCertificateUnchecked(dst []byte, certificate TerminalCertificate) []byte {
	start := len(dst)
	dst = growZero(dst, TerminalCertificateBytes)
	frame := dst[start:]
	copy(frame[0:8], terminalCertificateMagic[:])
	frame[8] = byte(certificate.Status)
	copy(frame[16:48], certificate.PinID[:])
	copy(frame[48:80], certificate.BindingDigest[:])
	copy(frame[80:112], certificate.AcquireCertificateDigest[:])
	copy(frame[112:144], certificate.LeaseCertificateDigest[:])
	copy(frame[144:176], certificate.AuthorityDigest[:])
	copy(frame[176:208], certificate.PrepareTerminalDigest[:])
	copy(frame[208:224], certificate.Controller[:])
	binary.LittleEndian.PutUint64(frame[224:232], certificate.ControllerEpoch)
	binary.LittleEndian.PutUint64(frame[232:240], certificate.ExpectedLeaseExpiry)
	binary.LittleEndian.PutUint64(frame[248:256], certificate.Applied)
	sealSHA(frame, terminalCertificateDomain)
	return dst
}

func AppendTerminalCertificate(dst []byte, certificate TerminalCertificate) ([]byte, error) {
	if !certificate.Valid() {
		return dst, ErrCorrupt
	}
	return appendTerminalCertificateUnchecked(dst, certificate), nil
}

func OpenTerminalCertificate(raw []byte) (TerminalCertificate, error) {
	if len(raw) != TerminalCertificateBytes ||
		!bytes.Equal(raw[0:8], terminalCertificateMagic[:]) || !allZero(raw[9:16]) ||
		!verifySHA(raw, terminalCertificateDomain) {
		return TerminalCertificate{}, ErrCorrupt
	}
	certificate := TerminalCertificate{Status: Status(raw[8])}
	copy(certificate.PinID[:], raw[16:48])
	copy(certificate.BindingDigest[:], raw[48:80])
	copy(certificate.AcquireCertificateDigest[:], raw[80:112])
	copy(certificate.LeaseCertificateDigest[:], raw[112:144])
	copy(certificate.AuthorityDigest[:], raw[144:176])
	copy(certificate.PrepareTerminalDigest[:], raw[176:208])
	copy(certificate.Controller[:], raw[208:224])
	certificate.ControllerEpoch = binary.LittleEndian.Uint64(raw[224:232])
	certificate.ExpectedLeaseExpiry = binary.LittleEndian.Uint64(raw[232:240])
	if !allZero(raw[240:248]) {
		return TerminalCertificate{}, ErrCorrupt
	}
	certificate.Applied = binary.LittleEndian.Uint64(raw[248:256])
	if !certificate.Valid() {
		return TerminalCertificate{}, ErrCorrupt
	}
	return certificate, nil
}

func acquireCertificateDigestUnchecked(certificate AcquireCertificate) Digest {
	var storage [AcquireCertificateBytes]byte
	encoded := appendAcquireCertificateUnchecked(storage[:0], certificate)
	return Digest(sha256.Sum256(encoded))
}

func AcquireCertificateDigest(certificate AcquireCertificate) (Digest, error) {
	if !certificate.Valid() {
		return Digest{}, ErrCorrupt
	}
	return acquireCertificateDigestUnchecked(certificate), nil
}

func leaseCertificateDigestUnchecked(certificate LeaseCertificate) Digest {
	var storage [LeaseCertificateBytes]byte
	encoded := appendLeaseCertificateUnchecked(storage[:0], certificate)
	return Digest(sha256.Sum256(encoded))
}

func LeaseCertificateDigest(certificate LeaseCertificate) (Digest, error) {
	if !certificate.Valid() {
		return Digest{}, ErrCorrupt
	}
	return leaseCertificateDigestUnchecked(certificate), nil
}

func (record Record) acquireCertificateUnchecked() (AcquireCertificate, bool) {
	if record.AcquireApplied == 0 {
		return AcquireCertificate{}, false
	}
	return AcquireCertificate{
		PinID: record.PinID, Binding: record.Binding,
		AuthorityDigest: record.AcquireAuthorityDigest,
		Applied:         record.AcquireApplied, Controller: record.AcquireController,
		ControllerEpoch: record.AcquireControllerEpoch,
		LeaseExpiry:     record.AcquireLeaseExpiry,
	}, true
}

func (record Record) AcquireCertificate() (AcquireCertificate, bool) {
	if !record.Valid() {
		return AcquireCertificate{}, false
	}
	return record.acquireCertificateUnchecked()
}

func (record Record) LeaseCertificate() (LeaseCertificate, bool) {
	if record.AcquireApplied == 0 || record.LeaseRevision == 0 || record.LeaseApplied == 0 || !record.Valid() {
		return LeaseCertificate{}, false
	}
	acquire, _ := record.acquireCertificateUnchecked()
	return LeaseCertificate{
		PinID:                    record.PinID,
		AcquireCertificateDigest: acquireCertificateDigestUnchecked(acquire),
		AuthorityDigest:          record.CurrentAuthorityDigest,
		Controller:               record.Controller,
		ControllerEpoch:          record.ControllerEpoch,
		LeaseExpiry:              record.LeaseExpiry,
		Revision:                 record.LeaseRevision,
		Applied:                  record.LeaseApplied,
	}, true
}

func (record Record) TerminalCertificate() (TerminalCertificate, bool) {
	if record.Status == StatusActive || record.TerminalApplied == 0 || !record.validFields() {
		return TerminalCertificate{}, false
	}
	bindingDigest, err := BindingDigest(record.Binding)
	if err != nil {
		return TerminalCertificate{}, false
	}
	derived, err := DerivePinIDFromBindingDigest(bindingDigest)
	if err != nil || derived != record.PinID {
		return TerminalCertificate{}, false
	}
	var acquireDigest, leaseDigest Digest
	if acquire, ok := record.acquireCertificateUnchecked(); ok {
		if record.LeaseRevision == 0 || record.LeaseApplied == 0 {
			return TerminalCertificate{}, false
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
			return TerminalCertificate{}, false
		}
		leaseDigest = leaseCertificateDigestUnchecked(lease)
	}
	return TerminalCertificate{
		Status: record.Status, PinID: record.PinID,
		BindingDigest:            bindingDigest,
		AcquireCertificateDigest: acquireDigest, LeaseCertificateDigest: leaseDigest,
		AuthorityDigest:       record.TerminalAuthorityDigest,
		PrepareTerminalDigest: record.PrepareTerminalDigest,
		Controller:            record.Controller, ControllerEpoch: record.ControllerEpoch,
		ExpectedLeaseExpiry: record.LeaseExpiry,
		Applied:             record.TerminalApplied,
	}, true
}
