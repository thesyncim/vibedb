package executionpin

import "github.com/thesyncim/vibedb/internal/hlc"

// ValidateSideEffectFence proves that expected is still the exact active
// controller certificate at a linearizable ledger-home read position, and
// that its lease is live on the replicated commit clock observed at that same
// cut. Callers must perform this check immediately before every externally
// visible side effect. The replicated clock, not a local clock, decides lease
// liveness; the controller epoch carried by every pin-guarded command is what
// refuses a holder whose lease was taken over after this check.
func ValidateSideEffectFence(
	expected LeaseCertificate,
	current Record,
	observedApplied uint64,
	observedClock hlc.Timestamp,
) error {
	// Fast-fail all cheap scalar/field comparisons before any SHA-256 hashing.
	if current.Status != StatusActive ||
		current.PrepareTerminalDigest != (Digest{}) ||
		observedApplied < current.LeaseApplied ||
		!LeaseLive(observedClock, current.LeaseExpiry) ||
		current.PinID != expected.PinID ||
		current.Controller != expected.Controller ||
		current.ControllerEpoch != expected.ControllerEpoch ||
		current.LeaseExpiry != expected.LeaseExpiry ||
		current.LeaseRevision != expected.Revision ||
		current.LeaseApplied != expected.Applied ||
		current.CurrentAuthorityDigest != expected.AuthorityDigest ||
		!expected.Valid() || !current.validFields() {
		return ErrCorrupt
	}
	derived, err := DerivePinID(current.Binding)
	if err != nil || derived != current.PinID {
		return ErrCorrupt
	}
	acquire, ok := current.acquireCertificateUnchecked()
	if !ok {
		return ErrCorrupt
	}
	if acquireCertificateDigestUnchecked(acquire) != expected.AcquireCertificateDigest {
		return ErrCorrupt
	}
	return nil
}
