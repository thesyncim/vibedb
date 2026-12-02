// Package executionpin defines the string-free logical catalog/schema pin
// contract used by durable requests. It owns no transport or storage;
// replicas apply its fixed commands in their existing ledger-home Raft group.
//
// A lease is (ControllerEpoch, LeaseExpiry). The expiry is measured on the
// ledger-home group's replicated commit clock, which every replica computes
// identically from the leader's entry stamps; no local clock is consulted at
// apply. An unrelated write never ends a lease. A new controller can take
// over only by a Recover that applies once that clock has reached the
// certified expiry, and the Recover bumps the epoch that every pin-guarded
// command carries.
package executionpin

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
)

const MaxRetainedRecords = uint64(1 << 20)

var (
	ErrCorrupt = errors.New("executionpin: corrupt canonical record")
	ErrBound   = errors.New("executionpin: bounded state exhausted")

	pinIdentityDomain = []byte("vibedb/logical-execution-pin/identity\x00")
	bindingDomain     = []byte("vibedb/logical-execution-pin/binding\x00")
)

type ID [16]byte
type Digest [32]byte
type PinID [32]byte

// RequestKeyBytes is the width of the canonical request-ledger RequestKey
// encoding (requestledger.RequestKeyBytes). This package carries those bytes
// opaquely and does not import requestledger; a compile-time assertion in a
// package that imports both keeps the two widths equal.
const RequestKeyBytes = 89

// RequestKey is one canonical encoded request-ledger key. A pin record that
// carries it is sufficient to read its request's durable ledger head.
type RequestKey [RequestKeyBytes]byte

// Binding is the immutable logical program authority. It intentionally omits
// physical placement: short-lived route gates bind those attempts separately.
type Binding struct {
	RequestKey                RequestKey
	RequestDigest             Digest
	CatalogGeneration         uint64
	SchemaManifestDigest      Digest
	TransactionManifestDigest Digest
	TargetAuthorityRoot       Digest
	TargetCount               uint64
	ExecutionContractDigest   Digest
	LedgerHomeGroup           ID
}

func (binding Binding) Valid() bool {
	return binding.RequestKey != (RequestKey{}) && binding.RequestDigest != (Digest{}) &&
		binding.CatalogGeneration != 0 &&
		binding.SchemaManifestDigest != (Digest{}) &&
		binding.TransactionManifestDigest != (Digest{}) &&
		binding.TargetAuthorityRoot != (Digest{}) && binding.TargetCount != 0 &&
		binding.ExecutionContractDigest != (Digest{}) && binding.LedgerHomeGroup != (ID{})
}

// DerivePinID returns the sole deterministic PinID grammar. Controller and
// lease fields are excluded so a recovery controller can rederive the same
// identity from the durable logical pin intent.
func DerivePinID(binding Binding) (PinID, error) {
	digest, err := BindingDigest(binding)
	if err != nil {
		return PinID{}, err
	}
	return DerivePinIDFromBindingDigest(digest)
}

// DerivePinIDFromBindingDigest reconstructs the exact full pin identity from
// the authenticated digest retained by request-ledger terminal and ACK rows.
// This keeps post-GC cleanup bounded without storing a second 32-byte identity.
func DerivePinIDFromBindingDigest(digest Digest) (PinID, error) {
	if digest == (Digest{}) {
		return PinID{}, ErrCorrupt
	}
	var material [len("vibedb/logical-execution-pin/identity\x00") + len(Digest{})]byte
	cursor := copy(material[:], pinIdentityDomain)
	copy(material[cursor:], digest[:])
	return PinID(sha256.Sum256(material[:])), nil
}

// BindingDigest is the compact contract digest fed into short-lived physical
// route-gate bindings and the durable request recipe.
func BindingDigest(binding Binding) (Digest, error) {
	if !binding.Valid() {
		return Digest{}, ErrCorrupt
	}
	var material [len("vibedb/logical-execution-pin/binding\x00") + bindingBytes]byte
	cursor := copy(material[:], bindingDomain)
	appendBinding(material[cursor:cursor], binding)
	return Digest(sha256.Sum256(material[:])), nil
}

const bindingBytes = RequestKeyBytes + 192

func appendBinding(dst []byte, binding Binding) []byte {
	dst = append(dst, binding.RequestKey[:]...)
	dst = append(dst, binding.RequestDigest[:]...)
	dst = binary.LittleEndian.AppendUint64(dst, binding.CatalogGeneration)
	dst = append(dst, binding.SchemaManifestDigest[:]...)
	dst = append(dst, binding.TransactionManifestDigest[:]...)
	dst = append(dst, binding.TargetAuthorityRoot[:]...)
	dst = binary.LittleEndian.AppendUint64(dst, binding.TargetCount)
	dst = append(dst, binding.ExecutionContractDigest[:]...)
	return append(dst, binding.LedgerHomeGroup[:]...)
}

func openBinding(raw []byte) (Binding, bool) {
	if len(raw) != bindingBytes {
		return Binding{}, false
	}
	var binding Binding
	at := copy(binding.RequestKey[:], raw)
	at += copy(binding.RequestDigest[:], raw[at:])
	binding.CatalogGeneration = binary.LittleEndian.Uint64(raw[at : at+8])
	at += 8
	at += copy(binding.SchemaManifestDigest[:], raw[at:])
	at += copy(binding.TransactionManifestDigest[:], raw[at:])
	at += copy(binding.TargetAuthorityRoot[:], raw[at:])
	binding.TargetCount = binary.LittleEndian.Uint64(raw[at : at+8])
	at += 8
	at += copy(binding.ExecutionContractDigest[:], raw[at:])
	copy(binding.LedgerHomeGroup[:], raw[at:])
	return binding, binding.Valid()
}

func allZero(raw []byte) bool {
	for _, value := range raw {
		if value != 0 {
			return false
		}
	}
	return true
}
